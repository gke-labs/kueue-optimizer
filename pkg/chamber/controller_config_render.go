// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package chamber

import (
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"

	"go.yaml.in/yaml/v3"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// ParsedKueueConfiguration holds a validated Kueue Configuration statement extracted
// from a test scenario (infra.json or kueue-config.json).
type ParsedKueueConfiguration struct {
	FairSharingEnabled         bool
	FairSharingStrategies      []string
	AFSRaw                     map[string]any
	WFPRRaw                    map[string]any
	MultiKueueRaw              map[string]any
	FeatureGates               map[string]bool
	RawFeatureGates            map[string]bool
	FeatureGateWarnings        []string
	ResourcesBlock             map[string]any
	ManageJobsWithoutQueueName *bool
	RawDoc                     map[string]any
}

// ParseKueueConfigurationPayload validates and parses a Kueue config.kueue.x-k8s.io/v1beta2
// (or v1beta1) Configuration object payload.
func ParseKueueConfigurationPayload(doc map[string]any, sourceDesc string) (*ParsedKueueConfiguration, error) {
	if sourceDesc == "" {
		sourceDesc = "Configuration"
	}
	if doc == nil {
		return nil, fmt.Errorf("%s: expected object map for Kueue Configuration", sourceDesc)
	}
	apiVer := strVal(doc["apiVersion"])
	kind := strVal(doc["kind"])
	if kind != "Configuration" || (apiVer != "config.kueue.x-k8s.io/v1beta2" && apiVer != "config.kueue.x-k8s.io/v1beta1") {
		return nil, fmt.Errorf(
			"%s: expected apiVersion 'config.kueue.x-k8s.io/v1beta2' (or v1beta1) and kind 'Configuration', got (%q, %q)",
			sourceDesc, apiVer, kind,
		)
	}

	fsEnabled := false
	fsStrategies := slices.Clone(schema.DefaultFairSharingPreemptionStrategies)
	if fsRaw, exists := doc["fairSharing"]; exists && fsRaw != nil {
		fsMap := mapVal(fsRaw)
		if fsMap == nil {
			return nil, fmt.Errorf("%s: fairSharing must be a mapping or null, got %T", sourceDesc, fsRaw)
		}
		if enVal, hasEn := fsMap["enable"]; hasEn {
			if b, ok := boolVal(enVal); ok && !b {
				fsEnabled = false
			} else {
				fsEnabled = true
			}
		} else {
			fsEnabled = true
		}
		if fsEnabled {
			if rawStrats, hasStrats := fsMap["preemptionStrategies"]; hasStrats {
				stratSlice := sliceVal(rawStrats)
				if stratSlice == nil {
					if s, ok := rawStrats.(string); ok {
						parsed, err := ParseFairSharingStrategiesArg(s, sourceDesc+" fairSharing.preemptionStrategies")
						if err != nil {
							return nil, err
						}
						fsStrategies = parsed
					} else {
						return nil, fmt.Errorf("%s: fairSharing.preemptionStrategies must be a list of strategy names", sourceDesc)
					}
				} else {
					rawStrs := make([]string, 0, len(stratSlice))
					for _, item := range stratSlice {
						rawStrs = append(rawStrs, strVal(item))
					}
					parsed, err := ParseFairSharingStrategies(rawStrs, sourceDesc+" fairSharing.preemptionStrategies")
					if err != nil {
						return nil, err
					}
					fsStrategies = parsed
				}
			}
		}
	}

	var afsRaw map[string]any
	if raw, exists := doc["admissionFairSharing"]; exists && raw != nil {
		m := mapVal(raw)
		if m == nil {
			return nil, fmt.Errorf("%s: admissionFairSharing must be a mapping or null, got %T", sourceDesc, raw)
		}
		if _, err := ResolveAdmissionFairSharingConfig(ResolveAdmissionFairSharingOptions{
			ScenarioAFS: m,
			Speedup:     1.0,
		}); err != nil {
			return nil, err
		}
		if len(m) > 0 {
			afsRaw = deepCopyMap(m)
		}
	}

	fgParsed := make(map[string]bool)
	if rawFG, exists := doc["featureGates"]; exists && rawFG != nil {
		m := mapVal(rawFG)
		if m == nil {
			return nil, fmt.Errorf("%s: featureGates must be a mapping of bools", sourceDesc)
		}
		for k, v := range m {
			b, ok := boolVal(v)
			if !ok {
				return nil, fmt.Errorf("%s: featureGates[%q] must be a boolean, got %v", sourceDesc, k, v)
			}
			fgParsed[k] = b
		}
	}

	var wfprClean map[string]any
	if rawWFPR, exists := doc["waitForPodsReady"]; exists && rawWFPR != nil {
		m := mapVal(rawWFPR)
		if m == nil {
			return nil, fmt.Errorf("%s: waitForPodsReady must be a mapping or null, got %T", sourceDesc, rawWFPR)
		}
		if enVal, hasEn := m["enable"]; hasEn {
			if b, ok := boolVal(enVal); ok && !b {
				if val, present := fgParsed["DisableWaitForPodsReady"]; present && !val {
					return nil, fmt.Errorf("%s: waitForPodsReady.enable=false conflicts with featureGates.DisableWaitForPodsReady=false", sourceDesc)
				}
				fgParsed["DisableWaitForPodsReady"] = true
				wfprClean = nil
				goto afterWFPR
			}
		}
		wfprClean = make(map[string]any, len(m))
		for k, v := range m {
			if k != "enable" {
				wfprClean[k] = v
			}
		}
		var reqStrat map[string]any
		if rawReq, hasReq := wfprClean["requeuingStrategy"]; hasReq && rawReq != nil {
			reqStrat = mapVal(rawReq)
			if reqStrat == nil {
				return nil, fmt.Errorf("%s: waitForPodsReady.requeuingStrategy must be a mapping", sourceDesc)
			}
		}
		var blockAdm *bool
		if rawBA, hasBA := wfprClean["blockAdmission"]; hasBA && rawBA != nil {
			b, ok := boolVal(rawBA)
			if !ok {
				return nil, fmt.Errorf("%s: waitForPodsReady.blockAdmission must be a boolean", sourceDesc)
			}
			blockAdm = &b
		}
		var blc *int
		if reqStrat != nil {
			if rawBLC, hasBLC := reqStrat["backoffLimitCount"]; hasBLC && rawBLC != nil {
				if _, isBool := rawBLC.(bool); isBool {
					return nil, fmt.Errorf("%s: waitForPodsReady.requeuingStrategy.backoffLimitCount must be an integer", sourceDesc)
				}
				iv, ok := intVal(rawBLC)
				if !ok {
					return nil, fmt.Errorf("%s: waitForPodsReady.requeuingStrategy.backoffLimitCount must be an integer", sourceDesc)
				}
				blc = &iv
			}
		}
		enTrue := true
		var reqTS string
		var rawBB, rawBM any
		if reqStrat != nil {
			reqTS = strVal(reqStrat["timestamp"])
			rawBB = reqStrat["backoffBaseSeconds"]
			rawBM = reqStrat["backoffMaxSeconds"]
		}
		validatedWFPR, err := ResolveWaitForPodsReadyConfig(ResolveWaitForPodsReadyOptions{
			Enabled:               &enTrue,
			RawTimeout:            wfprClean["timeout"],
			RawRecoveryTimeout:    wfprClean["recoveryTimeout"],
			RawUnscheduledTimeout: wfprClean["unscheduledTimeout"],
			BlockAdmission:        blockAdm,
			RequeuingTimestamp:    reqTS,
			BackoffLimitCount:     blc,
			RawBackoffBase:        rawBB,
			RawBackoffMax:         rawBM,
			Speedup:               1.0,
		})
		if err != nil {
			return nil, err
		}
		_, fgParsed, err = ReconcileWaitForPodsReadyFeatureGates(validatedWFPR, fgParsed, nil, nil)
		if err != nil {
			return nil, err
		}
	} else {
		var err error
		_, fgParsed, err = ReconcileWaitForPodsReadyFeatureGates(nil, fgParsed, nil, nil)
		if err != nil {
			return nil, err
		}
	}

afterWFPR:
	rawFGCopy := maps.Clone(fgParsed)
	fgSanitized, fgWarnings := SanitizeKueueFeatureGates(fgParsed, "", false)

	var resBlock map[string]any
	if rawRes, exists := doc["resources"]; exists && rawRes != nil {
		m := mapVal(rawRes)
		if m == nil {
			return nil, fmt.Errorf("%s: resources must be a mapping or null", sourceDesc)
		}
		if len(m) > 0 {
			resBlock = deepCopyMap(m)
		}
	}

	var mjwqn *bool
	if rawMJ, exists := doc["manageJobsWithoutQueueName"]; exists && rawMJ != nil {
		b, ok := boolVal(rawMJ)
		if !ok {
			return nil, fmt.Errorf("%s: manageJobsWithoutQueueName must be a boolean", sourceDesc)
		}
		mjwqn = &b
	}

	var mkRaw map[string]any
	if rawMK, exists := doc["multiKueue"]; exists && rawMK != nil {
		m := mapVal(rawMK)
		if m == nil {
			return nil, fmt.Errorf("%s: multiKueue must be a mapping or null", sourceDesc)
		}
		if _, err := ResolveMultiKueueConfig(ResolveMultiKueueConfigOptions{
			ScenarioMultiKueue: m,
			Speedup:            1.0,
		}); err != nil {
			return nil, err
		}
		if len(m) > 0 {
			mkRaw = deepCopyMap(m)
		}
	}

	return &ParsedKueueConfiguration{
		FairSharingEnabled:         fsEnabled,
		FairSharingStrategies:      fsStrategies,
		AFSRaw:                     afsRaw,
		WFPRRaw:                    wfprClean,
		MultiKueueRaw:              mkRaw,
		FeatureGates:               fgSanitized,
		RawFeatureGates:            rawFGCopy,
		FeatureGateWarnings:        fgWarnings,
		ResourcesBlock:             resBlock,
		ManageJobsWithoutQueueName: mjwqn,
		RawDoc:                     deepCopyMap(doc),
	}, nil
}

// RenderKueueControllerConfigOptions configures a single-pass update to
// `<baseDst>/config/controller_manager_config.yaml`. Only sections marked as Set
// (via pointer/bool flags) are modified; sibling keys and leading comments are preserved.
type RenderKueueControllerConfigOptions struct {
	EnableFairSharing          *bool
	FairSharingStrategies      []string
	SetAFS                     bool
	AFSConfig                  *AdmissionFairSharingConfig
	SetWFPR                    bool
	WFPRConfig                 *WaitForPodsReadyConfig
	SetMultiKueue              bool
	MultiKueueConfig           *MultiKueueConfigSettings
	SetFeatureGates            bool
	FeatureGates               map[string]bool
	KueueBuildDir              string
	AllowUnknownFeatureGates   bool
	EmitFeatureGateWarnings    bool
	SetResources               bool
	ResourcesBlock             map[string]any
	SetManageJobsWithoutQueue  bool
	ManageJobsWithoutQueueName *bool
	IntegrationsFrameworks     []string
}

// RenderKueueControllerConfig renders `<baseDst>/config/controller_manager_config.yaml`
// in a single structured YAML pass preserving sibling keys (e.g. integrations.podOptions),
// extra YAML documents, leading Apache comment headers, and keeping internalCertManagement at bottom.
func RenderKueueControllerConfig(
	baseDst string,
	opts RenderKueueControllerConfigOptions,
) (rendered string, sanitizedFG map[string]bool, warnings []string, err error) {
	sanitizedFG = map[string]bool{}
	if opts.SetFeatureGates {
		sanitizedFG, warnings = SanitizeKueueFeatureGates(
			opts.FeatureGates,
			opts.KueueBuildDir,
			opts.AllowUnknownFeatureGates,
		)
		if opts.EmitFeatureGateWarnings {
			for _, w := range warnings {
				fmt.Printf("WARN: %s\n", w)
			}
		}
	}

	cfgYAMLPath := filepath.Join(baseDst, "config", "controller_manager_config.yaml")
	rawBytes, err := os.ReadFile(cfgYAMLPath)
	if err != nil {
		if os.IsNotExist(err) {
			return "", sanitizedFG, warnings, nil
		}
		return "", nil, warnings, fmt.Errorf("read %q: %w", cfgYAMLPath, err)
	}
	rawText := string(rawBytes)
	header := LeadingYAMLHeader(rawText)

	docs, err := decodeYAMLNodeDocs(rawText)
	if err != nil {
		return "", nil, warnings, fmt.Errorf("parse %q: %w", cfgYAMLPath, err)
	}
	if len(docs) == 0 {
		docs = []*yaml.Node{{Kind: yaml.DocumentNode, Content: []*yaml.Node{{Kind: yaml.MappingNode, Tag: "!!map"}}}}
	}

	targetIdx := 0
	for i, d := range docs {
		root := unwrapDocNode(d)
		if root != nil && root.Kind == yaml.MappingNode {
			if kNode, idx := mappingGet(root, "kind"); idx >= 0 && kNode.Value == "Configuration" {
				targetIdx = i
				break
			}
		}
	}

	cfgNode := unwrapDocNode(docs[targetIdx])
	if cfgNode == nil || cfgNode.Kind != yaml.MappingNode {
		cfgNode = &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
		docs[targetIdx] = &yaml.Node{Kind: yaml.DocumentNode, Content: []*yaml.Node{cfgNode}}
	}

	// Keep internalCertManagement at the bottom if present, matching the default file layout.
	internalCertNode, hasInternalCert := mappingDelete(cfgNode, "internalCertManagement")

	if opts.EnableFairSharing != nil {
		mappingDelete(cfgNode, "fairSharing")
		if *opts.EnableFairSharing {
			resolvedStrats, stratErr := ParseFairSharingStrategies(opts.FairSharingStrategies, "fairSharing.preemptionStrategies")
			if stratErr != nil {
				return "", nil, warnings, stratErr
			}
			fsNode, encErr := encodeValueToNode(map[string]any{"preemptionStrategies": resolvedStrats})
			if encErr != nil {
				return "", nil, warnings, encErr
			}
			mappingSet(cfgNode, "fairSharing", fsNode)
		}
	}

	if opts.SetAFS {
		mappingDelete(cfgNode, "admissionFairSharing")
		if afsMap := opts.AFSConfig.ToKueueMap(); len(afsMap) > 0 {
			afsNode, encErr := encodeValueToNode(afsMap)
			if encErr != nil {
				return "", nil, warnings, encErr
			}
			mappingSet(cfgNode, "admissionFairSharing", afsNode)
		}
	}

	if opts.SetWFPR {
		mappingDelete(cfgNode, "waitForPodsReady")
		if wfprMap := opts.WFPRConfig.ToKueueMap(); len(wfprMap) > 0 {
			wfprNode, encErr := encodeValueToNode(wfprMap)
			if encErr != nil {
				return "", nil, warnings, encErr
			}
			mappingSet(cfgNode, "waitForPodsReady", wfprNode)
		}
	}

	if opts.SetMultiKueue {
		mappingDelete(cfgNode, "multiKueue")
		if mkMap := opts.MultiKueueConfig.ToKueueMap(); len(mkMap) > 0 {
			mkNode, encErr := encodeValueToNode(mkMap)
			if encErr != nil {
				return "", nil, warnings, encErr
			}
			mappingSet(cfgNode, "multiKueue", mkNode)
		}
	}

	if opts.SetFeatureGates {
		mappingDelete(cfgNode, "featureGates")
		if len(sanitizedFG) > 0 {
			fgMapNode := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
			keys := make([]string, 0, len(sanitizedFG))
			for k := range sanitizedFG {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			for _, k := range keys {
				vStr := "false"
				if sanitizedFG[k] {
					vStr = "true"
				}
				fgMapNode.Content = append(fgMapNode.Content,
					&yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: k},
					&yaml.Node{Kind: yaml.ScalarNode, Tag: "!!bool", Value: vStr},
				)
			}
			mappingSet(cfgNode, "featureGates", fgMapNode)
		}
	}

	if opts.SetResources {
		mappingDelete(cfgNode, "resources")
		if len(opts.ResourcesBlock) > 0 {
			resNode, encErr := encodeValueToNode(opts.ResourcesBlock)
			if encErr != nil {
				return "", nil, warnings, encErr
			}
			mappingSet(cfgNode, "resources", resNode)
		}
	}

	if opts.SetManageJobsWithoutQueue {
		mappingDelete(cfgNode, "manageJobsWithoutQueueName")
		if opts.ManageJobsWithoutQueueName != nil {
			vStr := "false"
			if *opts.ManageJobsWithoutQueueName {
				vStr = "true"
			}
			mappingSet(cfgNode, "manageJobsWithoutQueueName", &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!bool", Value: vStr})
		}
	}

	if len(opts.IntegrationsFrameworks) > 0 {
		cleanFws := make([]string, 0, len(opts.IntegrationsFrameworks))
		for _, fw := range opts.IntegrationsFrameworks {
			if s := strings.TrimSpace(fw); s != "" {
				cleanFws = append(cleanFws, s)
			}
		}
		if len(cleanFws) > 0 {
			intNode := mappingEnsureMap(cfgNode, "integrations")
			fwSeq, encErr := encodeValueToNode(cleanFws)
			if encErr != nil {
				return "", nil, warnings, encErr
			}
			mappingSet(intNode, "frameworks", fwSeq)
		}
	}

	if hasInternalCert {
		mappingSet(cfgNode, "internalCertManagement", internalCertNode)
	}

	body, err := encodeYAMLNodeDocs(docs)
	if err != nil {
		return "", nil, warnings, fmt.Errorf("encode %q: %w", cfgYAMLPath, err)
	}
	rendered = header + body
	if err := os.WriteFile(cfgYAMLPath, []byte(rendered), 0o644); err != nil {
		return "", nil, warnings, fmt.Errorf("write %q: %w", cfgYAMLPath, err)
	}
	return rendered, sanitizedFG, warnings, nil
}

// PatchKueueFairSharingConfig enables or disables fairSharing in controller_manager_config.yaml.
func PatchKueueFairSharingConfig(baseDst string, enableFairSharing bool, strategies []string) error {
	_, _, _, err := RenderKueueControllerConfig(baseDst, RenderKueueControllerConfigOptions{
		EnableFairSharing:     &enableFairSharing,
		FairSharingStrategies: strategies,
	})
	return err
}

// PatchKueueFeatureGatesConfig sanitizes and writes featureGates in controller_manager_config.yaml.
func PatchKueueFeatureGatesConfig(baseDst string, featureGates map[string]bool, kueueBuildDir string, allowUnknown, emitWarnings bool) (map[string]bool, error) {
	_, sanitized, _, err := RenderKueueControllerConfig(baseDst, RenderKueueControllerConfigOptions{
		SetFeatureGates:          true,
		FeatureGates:             featureGates,
		KueueBuildDir:            kueueBuildDir,
		AllowUnknownFeatureGates: allowUnknown,
		EmitFeatureGateWarnings:  emitWarnings,
	})
	return sanitized, err
}

// PatchKueueIntegrationsFrameworksConfig replaces integrations.frameworks preserving sibling keys.
func PatchKueueIntegrationsFrameworksConfig(baseDst string, frameworks []string) error {
	if len(frameworks) == 0 {
		return nil
	}
	_, _, _, err := RenderKueueControllerConfig(baseDst, RenderKueueControllerConfigOptions{
		IntegrationsFrameworks: frameworks,
	})
	return err
}

// PatchKueueAdmissionFairSharingConfig configures or removes admissionFairSharing in controller_manager_config.yaml.
func PatchKueueAdmissionFairSharingConfig(baseDst string, afsCfg *AdmissionFairSharingConfig) error {
	_, _, _, err := RenderKueueControllerConfig(baseDst, RenderKueueControllerConfigOptions{
		SetAFS:    true,
		AFSConfig: afsCfg,
	})
	return err
}

// PatchKueueWaitForPodsReadyConfig configures or removes waitForPodsReady in controller_manager_config.yaml.
func PatchKueueWaitForPodsReadyConfig(baseDst string, wfprCfg *WaitForPodsReadyConfig) error {
	_, _, _, err := RenderKueueControllerConfig(baseDst, RenderKueueControllerConfigOptions{
		SetWFPR:    true,
		WFPRConfig: wfprCfg,
	})
	return err
}

// PatchKueueMultiKueueConfig configures or removes multiKueue in controller_manager_config.yaml.
func PatchKueueMultiKueueConfig(baseDst string, mkCfg *MultiKueueConfigSettings) error {
	_, _, _, err := RenderKueueControllerConfig(baseDst, RenderKueueControllerConfigOptions{
		SetMultiKueue:    true,
		MultiKueueConfig: mkCfg,
	})
	return err
}

// PatchKueueExtraConfigurationFields configures resources and manageJobsWithoutQueueName in controller_manager_config.yaml.
func PatchKueueExtraConfigurationFields(baseDst string, resourcesBlock map[string]any, manageJobsWithoutQueueName *bool) error {
	_, _, _, err := RenderKueueControllerConfig(baseDst, RenderKueueControllerConfigOptions{
		SetResources:               true,
		ResourcesBlock:             resourcesBlock,
		SetManageJobsWithoutQueue:  true,
		ManageJobsWithoutQueueName: manageJobsWithoutQueueName,
	})
	return err
}
