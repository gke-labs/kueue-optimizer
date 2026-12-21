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
	"path/filepath"
	"slices"
	"strings"

	"go.yaml.in/yaml/v3"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// ParsedKueueConfiguration holds a validated Kueue Configuration statement extracted
// from a test scenario (infra.json or kueue-config.json).
type ParsedKueueConfiguration struct {
	FairSharingEnabled           bool
	FairSharingStrategies        []string
	AFSRaw                       map[string]any
	WFPRRaw                      map[string]any
	MultiKueueRaw                map[string]any
	FeatureGates                 map[string]bool
	RawFeatureGates              map[string]bool
	FeatureGateWarnings          []string
	ResourcesBlock               map[string]any
	ManageJobsWithoutQueueName   *bool
	ManagedJobsNamespaceSelector map[string]any
	RawDoc                       map[string]any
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
	apiVer := schema.FormatScalar(doc["apiVersion"])
	kind := schema.FormatScalar(doc["kind"])
	if kind != "Configuration" || (apiVer != "config.kueue.x-k8s.io/v1beta2" && apiVer != "config.kueue.x-k8s.io/v1beta1") {
		return nil, fmt.Errorf(
			"%s: expected apiVersion 'config.kueue.x-k8s.io/v1beta2' (or v1beta1) and kind 'Configuration', got (%q, %q)",
			sourceDesc, apiVer, kind,
		)
	}

	fsEnabled := false
	fsStrategies := slices.Clone(schema.DefaultFairSharingPreemptionStrategies)
	if fsRaw, exists := doc["fairSharing"]; exists && fsRaw != nil {
		fsMap := schema.AsMap(fsRaw)
		if fsMap == nil {
			return nil, fmt.Errorf("%s: fairSharing must be a mapping or null, got %T", sourceDesc, fsRaw)
		}
		fsEnabled = true
		if enVal, hasEn := fsMap["enable"]; hasEn && enVal != nil {
			b, ok := schema.AsBool(enVal)
			if !ok {
				return nil, fmt.Errorf("%s: fairSharing.enable must be a boolean, got %T", sourceDesc, enVal)
			}
			fsEnabled = b
		}
		if fsEnabled {
			if rawStrats, hasStrats := fsMap["preemptionStrategies"]; hasStrats && rawStrats != nil {
				stratSlice := schema.AsSlice(rawStrats)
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
						rawStrs = append(rawStrs, schema.FormatScalar(item))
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
		m := schema.AsMap(raw)
		if m == nil {
			return nil, fmt.Errorf("%s: admissionFairSharing must be a mapping or null, got %T", sourceDesc, raw)
		}
		if _, err := ResolveAdmissionFairSharingConfig(ResolveAdmissionFairSharingOptions{
			ScenarioAFS: m,
			Speedup:     1.0,
		}); err != nil {
			return nil, err
		}
		// Preserve an explicit empty admissionFairSharing: {} mapping (non-nil) so AFS stays enabled with Kueue defaults.
		afsRaw = schema.DeepCopyMap(m)
	}

	fgParsed := make(map[string]bool)
	if rawFG, exists := doc["featureGates"]; exists && rawFG != nil {
		m := schema.AsMap(rawFG)
		if m == nil {
			return nil, fmt.Errorf("%s: featureGates must be a mapping of bools", sourceDesc)
		}
		for k, v := range m {
			b, ok := schema.AsBool(v)
			if !ok {
				return nil, fmt.Errorf("%s: featureGates[%q] must be a boolean, got %v", sourceDesc, k, v)
			}
			fgParsed[k] = b
		}
	}

	var wfprClean map[string]any
	var validatedWFPR *WaitForPodsReadyConfig
	if rawWFPR, exists := doc["waitForPodsReady"]; exists && rawWFPR != nil {
		m := schema.AsMap(rawWFPR)
		if m == nil {
			return nil, fmt.Errorf("%s: waitForPodsReady must be a mapping or null, got %T", sourceDesc, rawWFPR)
		}
		if enVal, hasEn := m["enable"]; hasEn && enVal != nil {
			b, ok := schema.AsBool(enVal)
			if !ok {
				return nil, fmt.Errorf("%s: waitForPodsReady.enable must be a boolean, got %T", sourceDesc, enVal)
			}
			if !b {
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
			reqStrat = schema.AsMap(rawReq)
			if reqStrat == nil {
				return nil, fmt.Errorf("%s: waitForPodsReady.requeuingStrategy must be a mapping", sourceDesc)
			}
		}
		var blockAdm *bool
		if rawBA, hasBA := wfprClean["blockAdmission"]; hasBA && rawBA != nil {
			b, ok := schema.AsBool(rawBA)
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
				iv, ok := schema.AsIntExact(rawBLC)
				if !ok || iv < 0 {
					return nil, fmt.Errorf("%s: waitForPodsReady.requeuingStrategy.backoffLimitCount must be a non-negative integer", sourceDesc)
				}
				blc = &iv
			}
		}
		enTrue := true
		var reqTS string
		var rawBB, rawBM any
		if reqStrat != nil {
			reqTS = schema.FormatScalar(reqStrat["timestamp"])
			rawBB = reqStrat["backoffBaseSeconds"]
			rawBM = reqStrat["backoffMaxSeconds"]
		}
		var err error
		validatedWFPR, err = ResolveWaitForPodsReadyConfig(ResolveWaitForPodsReadyOptions{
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
	}

afterWFPR:
	{
		var err error
		_, fgParsed, err = ReconcileWaitForPodsReadyFeatureGates(validatedWFPR, fgParsed, nil, nil)
		if err != nil {
			return nil, err
		}
	}
	rawFGCopy := maps.Clone(fgParsed)
	fgSanitized, fgWarnings := SanitizeKueueFeatureGates(fgParsed, "", false)

	var resBlock map[string]any
	if rawRes, exists := doc["resources"]; exists && rawRes != nil {
		m := schema.AsMap(rawRes)
		if m == nil {
			return nil, fmt.Errorf("%s: resources must be a mapping or null", sourceDesc)
		}
		if len(m) > 0 {
			resBlock = schema.DeepCopyMap(m)
		}
	}

	var mjwqn *bool
	if rawMJ, exists := doc["manageJobsWithoutQueueName"]; exists && rawMJ != nil {
		b, ok := schema.AsBool(rawMJ)
		if !ok {
			return nil, fmt.Errorf("%s: manageJobsWithoutQueueName must be a boolean", sourceDesc)
		}
		mjwqn = &b
	}

	var mjnsSel map[string]any
	if rawSel, exists := doc["managedJobsNamespaceSelector"]; exists && rawSel != nil {
		m := schema.AsMap(rawSel)
		if m == nil {
			return nil, fmt.Errorf("%s: managedJobsNamespaceSelector must be a mapping or null", sourceDesc)
		}
		// Preserve an explicit empty managedJobsNamespaceSelector: {} mapping (non-nil),
		// which selects all namespaces in Kueue; null and omitted remain nil.
		mjnsSel = schema.DeepCopyMap(m)
	}

	var mkRaw map[string]any
	if rawMK, exists := doc["multiKueue"]; exists && rawMK != nil {
		m := schema.AsMap(rawMK)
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
			mkRaw = schema.DeepCopyMap(m)
		}
	}

	return &ParsedKueueConfiguration{
		FairSharingEnabled:           fsEnabled,
		FairSharingStrategies:        fsStrategies,
		AFSRaw:                       afsRaw,
		WFPRRaw:                      wfprClean,
		MultiKueueRaw:                mkRaw,
		FeatureGates:                 fgSanitized,
		RawFeatureGates:              rawFGCopy,
		FeatureGateWarnings:          fgWarnings,
		ResourcesBlock:               resBlock,
		ManageJobsWithoutQueueName:   mjwqn,
		ManagedJobsNamespaceSelector: mjnsSel,
		RawDoc:                       schema.DeepCopyMap(doc),
	}, nil
}

// RenderKueueControllerConfigOptions configures a single-pass update to
// `<baseDst>/config/controller_manager_config.yaml`. Only sections marked as Set
// (via pointer/bool flags) are modified; sibling keys and leading comments are preserved.
type RenderKueueControllerConfigOptions struct {
	EnableFairSharing               *bool
	FairSharingStrategies           []string
	SetAFS                          bool
	AFSConfig                       *AdmissionFairSharingConfig
	SetWFPR                         bool
	WFPRConfig                      *WaitForPodsReadyConfig
	SetMultiKueue                   bool
	MultiKueueConfig                *MultiKueueConfigSettings
	SetFeatureGates                 bool
	FeatureGates                    map[string]bool
	KueueBuildDir                   string
	AllowUnknownFeatureGates        bool
	StrictFeatureGates              bool
	EmitFeatureGateWarnings         bool
	SetPprofBindAddress             bool
	PprofBindAddress                string
	SetResources                    bool
	ResourcesBlock                  map[string]any
	SetManageJobsWithoutQueue       bool
	ManageJobsWithoutQueueName      *bool
	SetManagedJobsNamespaceSelector bool
	ManagedJobsNamespaceSelector    map[string]any
	IntegrationsFrameworks          []string
	DryRun                          bool
}

func setOrDeleteYAMLSection(cfgNode *yaml.Node, key string, section map[string]any) error {
	return setOrDeleteYAMLSectionWithEmpty(cfgNode, key, section, false)
}

func setOrDeleteYAMLSectionKeepEmpty(cfgNode *yaml.Node, key string, section map[string]any) error {
	return setOrDeleteYAMLSectionWithEmpty(cfgNode, key, section, true)
}

func setOrDeleteYAMLSectionWithEmpty(cfgNode *yaml.Node, key string, section map[string]any, keepEmpty bool) error {
	mappingDelete(cfgNode, key)
	if section == nil || (!keepEmpty && len(section) == 0) {
		return nil
	}
	node, err := encodeValueToNode(section)
	if err != nil {
		return err
	}
	mappingSet(cfgNode, key, node)
	return nil
}

// RenderKueueControllerConfig renders `<baseDst>/config/controller_manager_config.yaml`
// in a single structured YAML pass preserving sibling keys (e.g. integrations.podOptions),
// extra YAML documents, leading Apache comment headers, and keeping internalCertManagement at bottom.
func RenderKueueControllerConfig(
	baseDst string,
	opts RenderKueueControllerConfigOptions,
) (rendered string, sanitizedFG map[string]bool, warnings []string, err error) {
	rendered, sanitizedFG, warnings, _, err = RenderKueueControllerConfigDetailed(baseDst, opts)
	return rendered, sanitizedFG, warnings, err
}

// RenderKueueControllerConfigDetailed behaves like RenderKueueControllerConfig and also
// returns concise stripped feature-gate descriptions for report headers.
func RenderKueueControllerConfigDetailed(
	baseDst string,
	opts RenderKueueControllerConfigOptions,
) (rendered string, sanitizedFG map[string]bool, warnings []string, stripped []string, err error) {
	sanitizedFG = map[string]bool{}
	if opts.SetFeatureGates {
		fgRes := SanitizeKueueFeatureGatesDetailed(
			opts.FeatureGates,
			opts.KueueBuildDir,
			opts.AllowUnknownFeatureGates,
		)
		sanitizedFG = fgRes.Cleaned
		warnings = append([]string(nil), fgRes.Warnings...)
		stripped = append([]string(nil), fgRes.Stripped...)
		strictViolations := append([]string(nil), fgRes.StrictViolations...)
		if availableCRDs := DiscoverBundledCRDNames(baseDst); len(availableCRDs) > 0 {
			var crdWarnings, crdStripped []string
			sanitizedFG, crdWarnings, crdStripped = filterFeatureGatesByAvailableCRDs(sanitizedFG, availableCRDs, fgRes.AutoEnabled)
			warnings = append(warnings, crdWarnings...)
			stripped = append(stripped, crdStripped...)
			strictViolations = append(strictViolations, crdWarnings...)
		}
		if opts.StrictFeatureGates && len(strictViolations) > 0 {
			return "", nil, warnings, stripped, fmt.Errorf(
				"%w: %s (re-run without --strict-feature-gates to strip incompatible gates automatically)",
				ErrStrictFeatureGateRejected, strings.Join(strictViolations, "; "),
			)
		}
		if opts.EmitFeatureGateWarnings {
			for _, w := range warnings {
				chamberPrintf(nil, "WARN: %s\n", w)
			}
		}
	}

	cfgYAMLPath := filepath.Join(baseDst, "config", "controller_manager_config.yaml")
	rendered, err = transformYAMLFile(cfgYAMLPath, true, "", !opts.DryRun, func(docs []*yaml.Node) ([]*yaml.Node, bool, error) {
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
			var fsMap map[string]any
			if *opts.EnableFairSharing {
				resolvedStrats, stratErr := ParseFairSharingStrategies(opts.FairSharingStrategies, "fairSharing.preemptionStrategies")
				if stratErr != nil {
					return nil, false, stratErr
				}
				fsMap = map[string]any{"preemptionStrategies": resolvedStrats}
			}
			if err := setOrDeleteYAMLSection(cfgNode, "fairSharing", fsMap); err != nil {
				return nil, false, err
			}
		}
		if opts.SetAFS {
			if err := setOrDeleteYAMLSection(cfgNode, "admissionFairSharing", opts.AFSConfig.ToKueueMap()); err != nil {
				return nil, false, err
			}
		}
		if opts.SetWFPR {
			if err := setOrDeleteYAMLSection(cfgNode, "waitForPodsReady", opts.WFPRConfig.ToKueueMap()); err != nil {
				return nil, false, err
			}
		}
		if opts.SetMultiKueue {
			if err := setOrDeleteYAMLSection(cfgNode, "multiKueue", opts.MultiKueueConfig.ToKueueMap()); err != nil {
				return nil, false, err
			}
		}
		if opts.SetPprofBindAddress {
			mappingDelete(cfgNode, "pprofBindAddress")
			if addr := strings.TrimSpace(opts.PprofBindAddress); addr != "" {
				mappingSet(cfgNode, "pprofBindAddress", scalarStrNode(addr))
			}
		}
		if opts.SetFeatureGates {
			mappingDelete(cfgNode, "featureGates")
			if len(sanitizedFG) > 0 {
				fgMapNode := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
				for _, k := range schema.SortedKeys(sanitizedFG) {
					fgMapNode.Content = append(fgMapNode.Content,
						scalarStrNode(k),
						scalarBoolNode(sanitizedFG[k]),
					)
				}
				mappingSet(cfgNode, "featureGates", fgMapNode)
			}
		}
		if opts.SetResources {
			if err := setOrDeleteYAMLSection(cfgNode, "resources", opts.ResourcesBlock); err != nil {
				return nil, false, err
			}
		}
		if opts.SetManageJobsWithoutQueue {
			mappingDelete(cfgNode, "manageJobsWithoutQueueName")
			if opts.ManageJobsWithoutQueueName != nil {
				mappingSet(cfgNode, "manageJobsWithoutQueueName", scalarBoolNode(*opts.ManageJobsWithoutQueueName))
			}
		}
		if opts.SetManagedJobsNamespaceSelector {
			if err := setOrDeleteYAMLSectionKeepEmpty(cfgNode, "managedJobsNamespaceSelector", opts.ManagedJobsNamespaceSelector); err != nil {
				return nil, false, err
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
					return nil, false, encErr
				}
				mappingSet(intNode, "frameworks", fwSeq)
			}
		}

		if hasInternalCert {
			mappingSet(cfgNode, "internalCertManagement", internalCertNode)
		}
		return docs, true, nil
	})
	if err != nil {
		return "", nil, warnings, stripped, err
	}
	return rendered, sanitizedFG, warnings, stripped, nil
}
