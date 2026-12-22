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

package runner

import (
	"maps"
	"slices"
	"strings"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// ResolvedChamberControllerConfig holds the effective Kueue controller settings for one chamber.
type ResolvedChamberControllerConfig struct {
	EnableFairSharing            bool
	FairSharingStrategies        []string
	AdmissionFairSharing         *chamber.AdmissionFairSharingConfig
	WaitForPodsReady             *chamber.WaitForPodsReadyConfig
	KueueFeatureGates            map[string]bool
	KueueResourcesConfig         map[string]any
	ManageJobsWithoutQueueName   *bool
	ManagedJobsNamespaceSelector map[string]any
	MultiKueueConfig             *chamber.MultiKueueConfigSettings
}

// ApplyToChamberOptions copies resolved controller settings onto chamber.ChamberOptions.
func (c *ResolvedChamberControllerConfig) ApplyToChamberOptions(opts *chamber.ChamberOptions) {
	if c == nil || opts == nil {
		return
	}
	fs := c.EnableFairSharing
	opts.EnableFairSharing = &fs
	opts.FairSharingStrategies = slices.Clone(c.FairSharingStrategies)
	opts.AdmissionFairSharing = c.AdmissionFairSharing
	opts.WaitForPodsReady = c.WaitForPodsReady
	opts.KueueFeatureGates = maps.Clone(c.KueueFeatureGates)
	opts.KueueResourcesConfig = schema.DeepCopyMap(c.KueueResourcesConfig)
	if c.ManageJobsWithoutQueueName != nil {
		v := *c.ManageJobsWithoutQueueName
		opts.ManageJobsWithoutQueueName = &v
	}
	if c.ManagedJobsNamespaceSelector != nil {
		opts.ManagedJobsNamespaceSelector = schema.DeepCopyMap(c.ManagedJobsNamespaceSelector)
	}
	if c.MultiKueueConfig != nil {
		opts.MultiKueueConfig = c.MultiKueueConfig
	}
}

func normStrOpt(s string) any {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" {
		return nil
	}
	return trimmed
}

func isNonDefaultRequeueTimestamp(raw string) bool {
	ts := strings.TrimSpace(raw)
	return ts != "" && ts != "Eviction"
}

func scaledDefaultWaitForPodsReady(speedup float64, minWallTimeout any) (*chamber.WaitForPodsReadyConfig, error) {
	enabled := true
	capToDuration := false
	cfg, err := chamber.ResolveWaitForPodsReadyConfig(chamber.ResolveWaitForPodsReadyOptions{
		Enabled:        &enabled,
		Speedup:        speedup,
		MaxRunSeconds:  nil,
		MinWallTimeout: minWallTimeout,
		CapToDuration:  &capToDuration,
	})
	if err != nil {
		return nil, err
	}
	cfg.ImplicitDefaultScaled = true
	return cfg, nil
}

// HasCLIControllerOverride returns true when any controller-configuration flag/env override
// other than `--fair-sharing` (or the FAIR_SHARING env var) is set.
func HasCLIControllerOverride(opts TestrunnerOptions, includeMultiKueue bool) bool {
	if normStrOpt(opts.FairSharingStrategies) != nil ||
		opts.AdmissionFairSharing != nil ||
		normStrOpt(opts.AFSUsageHalfLife) != nil ||
		normStrOpt(opts.AFSSamplingInterval) != nil ||
		normStrOpt(opts.AFSResourceWeights) != nil ||
		opts.WaitForPodsReady != nil ||
		normStrOpt(opts.WaitForPodsReadyTimeout) != nil ||
		normStrOpt(opts.WaitForPodsReadyRecoveryTimeout) != nil ||
		normStrOpt(opts.WaitForPodsReadyUnscheduledTimeout) != nil ||
		opts.WaitForPodsReadyBlockAdmission != nil ||
		isNonDefaultRequeueTimestamp(opts.WaitForPodsReadyRequeueTimestamp) ||
		opts.WaitForPodsReadyBackoffLimit != nil ||
		normStrOpt(opts.WaitForPodsReadyBackoffBase) != nil ||
		normStrOpt(opts.WaitForPodsReadyBackoffMax) != nil ||
		normStrOpt(opts.KueueFeatureGates) != nil {
		return true
	}
	if includeMultiKueue {
		if normStrOpt(opts.WorkerLostTimeout) != nil || normStrOpt(opts.MultiKueueGCInterval) != nil {
			return true
		}
	}
	return false
}

// ResolveChamberControllerConfig resolves one chamber's controller settings from CLI flags
// and its scenario Configuration, enforcing precedence:
// CLI flags/env > FAIR_SHARING env > scenario Configuration > chamber default.
func ResolveChamberControllerConfig(
	opts TestrunnerOptions,
	scCfg *chamber.ParsedKueueConfiguration,
	maxRunSeconds *float64,
	multikueueManager bool,
) (*ResolvedChamberControllerConfig, error) {
	var scenarioFS *bool
	if scCfg != nil {
		v := scCfg.FairSharingEnabled
		scenarioFS = &v
	}
	enableFS, err := schema.ResolveFairSharingSetting(
		opts.FairSharing,
		opts.SkipChamberDeploy && !opts.CleanupWorkloads,
		scenarioFS,
	)
	if err != nil {
		return nil, err
	}

	var fsStrategies []string
	if rawFS := strings.TrimSpace(opts.FairSharingStrategies); rawFS != "" {
		fsStrategies, err = chamber.ParseFairSharingStrategiesArg(rawFS, "--fair-sharing-strategies")
		if err != nil {
			return nil, err
		}
	} else if scCfg != nil && len(scCfg.FairSharingStrategies) > 0 {
		fsStrategies = slices.Clone(scCfg.FairSharingStrategies)
	} else {
		fsStrategies = slices.Clone(schema.DefaultFairSharingPreemptionStrategies)
	}

	var scAFSRaw map[string]any
	if scCfg != nil {
		scAFSRaw = scCfg.AFSRaw
	}
	afsCfg, err := chamber.ResolveAdmissionFairSharingConfig(chamber.ResolveAdmissionFairSharingOptions{
		Enabled:                  opts.AdmissionFairSharing,
		RawUsageHalfLife:         normStrOpt(opts.AFSUsageHalfLife),
		RawUsageSamplingInterval: normStrOpt(opts.AFSSamplingInterval),
		ResourceWeights:          normStrOpt(opts.AFSResourceWeights),
		ScenarioAFS:              scAFSRaw,
		Speedup:                  opts.Speedup,
		MaxRunSeconds:            maxRunSeconds,
	})
	if err != nil {
		return nil, err
	}

	cliFeatureGates, err := chamber.ParseFeatureGatesArg(strings.TrimSpace(opts.KueueFeatureGates))
	if err != nil {
		return nil, err
	}
	if cliFeatureGates == nil {
		cliFeatureGates = map[string]bool{}
	}

	var scWFPR map[string]any
	if scCfg != nil {
		scWFPR = scCfg.WFPRRaw
	}
	scRequeue := schema.AsMap(scWFPR["requeuingStrategy"])

	cliTimeout := normStrOpt(opts.WaitForPodsReadyTimeout)
	cliRecovery := normStrOpt(opts.WaitForPodsReadyRecoveryTimeout)
	cliUnsched := normStrOpt(opts.WaitForPodsReadyUnscheduledTimeout)
	cliBlockAdm := opts.WaitForPodsReadyBlockAdmission
	cliRequeueTS := strings.TrimSpace(opts.WaitForPodsReadyRequeueTimestamp)
	cliBackoffLim := opts.WaitForPodsReadyBackoffLimit
	cliBackoffBase := normStrOpt(opts.WaitForPodsReadyBackoffBase)
	cliBackoffMax := normStrOpt(opts.WaitForPodsReadyBackoffMax)

	hasCLIWFPRSubflag := cliTimeout != nil ||
		cliRecovery != nil ||
		cliUnsched != nil ||
		cliBlockAdm != nil ||
		isNonDefaultRequeueTimestamp(cliRequeueTS) ||
		cliBackoffLim != nil ||
		cliBackoffBase != nil ||
		cliBackoffMax != nil

	cliDisablesWFPR := (opts.WaitForPodsReady != nil && !*opts.WaitForPodsReady) ||
		(opts.WaitForPodsReady == nil && !hasCLIWFPRSubflag && cliFeatureGates["DisableWaitForPodsReady"])

	pickAny := func(cliVal any, scSrc map[string]any, key string) any {
		if cliDisablesWFPR {
			return cliVal
		}
		if cliVal != nil {
			return cliVal
		}
		if scSrc != nil {
			return scSrc[key]
		}
		return nil
	}
	pickBool := func(cliVal *bool, scSrc map[string]any, key string) *bool {
		if cliDisablesWFPR {
			return cliVal
		}
		if cliVal != nil {
			return cliVal
		}
		if scSrc != nil {
			if b, ok := schema.AsBool(scSrc[key]); ok {
				return &b
			}
		}
		return nil
	}
	pickInt := func(cliVal *int, scSrc map[string]any, key string) *int {
		if cliDisablesWFPR {
			return cliVal
		}
		if cliVal != nil {
			return cliVal
		}
		if scSrc != nil {
			if iv, ok := schema.AsIntExact(scSrc[key]); ok {
				return &iv
			}
		}
		return nil
	}
	pickStr := func(cliVal string, scSrc map[string]any, key string) string {
		if cliDisablesWFPR {
			return cliVal
		}
		if cliVal != "" {
			return cliVal
		}
		if scSrc != nil {
			return strings.TrimSpace(schema.FormatScalar(scSrc[key]))
		}
		return ""
	}

	var wfprEnabled *bool
	if cliDisablesWFPR {
		f := false
		wfprEnabled = &f
	} else if opts.WaitForPodsReady != nil {
		v := *opts.WaitForPodsReady
		wfprEnabled = &v
	} else if scWFPR != nil || hasCLIWFPRSubflag {
		t := true
		wfprEnabled = &t
	}

	minWallTimeout := normStrOpt(opts.WaitForPodsReadyMinTimeout)
	if minWallTimeout == nil {
		minWallTimeout = chamber.DefaultWaitForPodsReadyMinWallSec
	}

	wfprCfg, err := chamber.ResolveWaitForPodsReadyConfig(chamber.ResolveWaitForPodsReadyOptions{
		Enabled:               wfprEnabled,
		RawTimeout:            pickAny(cliTimeout, scWFPR, "timeout"),
		RawRecoveryTimeout:    pickAny(cliRecovery, scWFPR, "recoveryTimeout"),
		RawUnscheduledTimeout: pickAny(cliUnsched, scWFPR, "unscheduledTimeout"),
		BlockAdmission:        pickBool(cliBlockAdm, scWFPR, "blockAdmission"),
		RequeuingTimestamp:    pickStr(cliRequeueTS, scRequeue, "timestamp"),
		BackoffLimitCount:     pickInt(cliBackoffLim, scRequeue, "backoffLimitCount"),
		RawBackoffBase:        pickAny(cliBackoffBase, scRequeue, "backoffBaseSeconds"),
		RawBackoffMax:         pickAny(cliBackoffMax, scRequeue, "backoffMaxSeconds"),
		Speedup:               opts.Speedup,
		MaxRunSeconds:         maxRunSeconds,
		MinWallTimeout:        minWallTimeout,
		CapToDuration:         opts.WaitForPodsReadyCapToDuration,
	})
	if err != nil {
		return nil, err
	}

	featureGates := map[string]bool{}
	if scCfg != nil {
		if len(scCfg.RawFeatureGates) > 0 {
			maps.Copy(featureGates, scCfg.RawFeatureGates)
		} else {
			maps.Copy(featureGates, scCfg.FeatureGates)
		}
	}
	if cliDisablesWFPR {
		if _, explicit := cliFeatureGates["WaitForPodsReadyUnscheduledTimeout"]; !explicit {
			delete(featureGates, "WaitForPodsReadyUnscheduledTimeout")
		}
	}
	if cliUnsched != nil {
		if _, explicit := cliFeatureGates["WaitForPodsReadyUnscheduledTimeout"]; !explicit {
			if val, exists := featureGates["WaitForPodsReadyUnscheduledTimeout"]; exists && !val {
				delete(featureGates, "WaitForPodsReadyUnscheduledTimeout")
			}
		}
	}
	maps.Copy(featureGates, cliFeatureGates)

	var effCLIWFPROverride *bool
	if opts.WaitForPodsReady != nil {
		v := *opts.WaitForPodsReady
		effCLIWFPROverride = &v
	} else if hasCLIWFPRSubflag {
		t := true
		effCLIWFPROverride = &t
	} else if cliDisablesWFPR {
		f := false
		effCLIWFPROverride = &f
	}

	wfprCfg, featureGates, err = chamber.ReconcileWaitForPodsReadyFeatureGates(
		wfprCfg,
		featureGates,
		effCLIWFPROverride,
		cliFeatureGates,
	)
	if err != nil {
		return nil, err
	}
	if wfprCfg != nil && wfprCfg.Enabled && !wfprCfg.Configured && opts.Speedup > 1.0 && !opts.SkipChamberDeploy {
		wfprCfg, err = scaledDefaultWaitForPodsReady(opts.Speedup, minWallTimeout)
		if err != nil {
			return nil, err
		}
	}

	var mkCfg *chamber.MultiKueueConfigSettings
	rawWorkerLost := normStrOpt(opts.WorkerLostTimeout)
	rawGCInterval := normStrOpt(opts.MultiKueueGCInterval)
	if multikueueManager {
		var scMK map[string]any
		if scCfg != nil {
			scMK = scCfg.MultiKueueRaw
		}
		resolvedMK, err := chamber.ResolveMultiKueueConfig(chamber.ResolveMultiKueueConfigOptions{
			ScenarioMultiKueue:   scMK,
			RawWorkerLostTimeout: rawWorkerLost,
			RawGCInterval:        rawGCInterval,
			Speedup:              opts.Speedup,
		})
		if err != nil {
			return nil, err
		}
		if resolvedMK != nil && resolvedMK.Configured {
			mkCfg = resolvedMK
		}
	} else if rawWorkerLost != nil || rawGCInterval != nil {
		if _, err := chamber.ResolveMultiKueueConfig(chamber.ResolveMultiKueueConfigOptions{
			RawWorkerLostTimeout: rawWorkerLost,
			RawGCInterval:        rawGCInterval,
			Speedup:              opts.Speedup,
		}); err != nil {
			return nil, err
		}
	}

	var resBlock map[string]any
	var manageWithoutQueue *bool
	var managedNSSelector map[string]any
	if scCfg != nil {
		resBlock = scCfg.ResourcesBlock
		manageWithoutQueue = scCfg.ManageJobsWithoutQueueName
		managedNSSelector = scCfg.ManagedJobsNamespaceSelector
	}

	return &ResolvedChamberControllerConfig{
		EnableFairSharing:            enableFS,
		FairSharingStrategies:        fsStrategies,
		AdmissionFairSharing:         afsCfg,
		WaitForPodsReady:             wfprCfg,
		KueueFeatureGates:            featureGates,
		KueueResourcesConfig:         resBlock,
		ManageJobsWithoutQueueName:   manageWithoutQueue,
		ManagedJobsNamespaceSelector: managedNSSelector,
		MultiKueueConfig:             mkCfg,
	}, nil
}
