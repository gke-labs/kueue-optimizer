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
	"math"
	"sort"
	"strings"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// AdmissionFairSharingConfig holds resolved Kueue admissionFairSharing settings adjusted for --speedup and --duration.
type AdmissionFairSharingConfig struct {
	Enabled                           bool
	RawUsageHalfLifeSec               float64
	EffectiveUsageHalfLifeSec         float64
	RawUsageSamplingIntervalSec       float64
	EffectiveUsageSamplingIntervalSec float64
	ResourceWeights                   map[string]float64
}

// SummaryString renders a concise human-readable summary of AdmissionFairSharingConfig.
func (c *AdmissionFairSharingConfig) SummaryString() string {
	if c == nil || !c.Enabled {
		return "disabled"
	}
	parts := []string{
		fmt.Sprintf("usageHalfLifeTime=%s (raw %s)", FormatGoDurationSeconds(c.EffectiveUsageHalfLifeSec), FormatGoDurationSeconds(c.RawUsageHalfLifeSec)),
		fmt.Sprintf("usageSamplingInterval=%s (raw %s)", FormatGoDurationSeconds(c.EffectiveUsageSamplingIntervalSec), FormatGoDurationSeconds(c.RawUsageSamplingIntervalSec)),
	}
	if len(c.ResourceWeights) > 0 {
		keys := make([]string, 0, len(c.ResourceWeights))
		for k := range c.ResourceWeights {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		rwParts := make([]string, 0, len(keys))
		for _, k := range keys {
			rwParts = append(rwParts, fmt.Sprintf("%s=%g", k, c.ResourceWeights[k]))
		}
		parts = append(parts, "resourceWeights={"+strings.Join(rwParts, ", ")+"}")
	}
	return strings.Join(parts, ", ")
}

// ToKueueMap renders the admissionFairSharing Kueue Configuration mapping, or nil when disabled.
func (c *AdmissionFairSharingConfig) ToKueueMap() map[string]any {
	if c == nil || !c.Enabled {
		return nil
	}
	out := map[string]any{
		"usageHalfLifeTime":     FormatGoDurationSeconds(c.EffectiveUsageHalfLifeSec),
		"usageSamplingInterval": FormatGoDurationSeconds(c.EffectiveUsageSamplingIntervalSec),
	}
	if len(c.ResourceWeights) > 0 {
		weights := make(map[string]any, len(c.ResourceWeights))
		for rk, rv := range c.ResourceWeights {
			if math.Abs(rv-math.Round(rv)) < 1e-9 {
				weights[rk] = int(math.Round(rv))
			} else {
				weights[rk] = rv
			}
		}
		out["resourceWeights"] = weights
	}
	return out
}

// ResolveAdmissionFairSharingOptions configures ResolveAdmissionFairSharingConfig.
type ResolveAdmissionFairSharingOptions struct {
	Enabled                  *bool
	RawUsageHalfLife         any
	RawUsageSamplingInterval any
	ResourceWeights          any
	ScenarioAFS              map[string]any
	Speedup                  float64
	MaxRunSeconds            *float64
}

// ResolveAdmissionFairSharingConfig resolves Kueue admissionFairSharing (CLI > scenario > disabled).
func ResolveAdmissionFairSharingConfig(opts ResolveAdmissionFairSharingOptions) (*AdmissionFairSharingConfig, error) {
	hasCLISubflag := opts.RawUsageHalfLife != nil || opts.RawUsageSamplingInterval != nil || opts.ResourceWeights != nil
	effEnabled := false
	switch {
	case opts.Enabled != nil:
		effEnabled = *opts.Enabled
	case hasCLISubflag:
		effEnabled = true
	case opts.ScenarioAFS != nil:
		effEnabled = true
	default:
		return &AdmissionFairSharingConfig{
			Enabled:                           false,
			RawUsageSamplingIntervalSec:       DefaultAFSSamplingIntervalSec,
			EffectiveUsageSamplingIntervalSec: DefaultAFSSamplingIntervalSec,
		}, nil
	}
	if !effEnabled {
		return &AdmissionFairSharingConfig{
			Enabled:                           false,
			RawUsageSamplingIntervalSec:       DefaultAFSSamplingIntervalSec,
			EffectiveUsageSamplingIntervalSec: DefaultAFSSamplingIntervalSec,
		}, nil
	}

	hlSrc := opts.RawUsageHalfLife
	if hlSrc == nil {
		if v, ok := opts.ScenarioAFS["usageHalfLifeTime"]; ok {
			hlSrc = v
		} else {
			hlSrc = "0s"
		}
	}
	siSrc := opts.RawUsageSamplingInterval
	if siSrc == nil {
		if v, ok := opts.ScenarioAFS["usageSamplingInterval"]; ok {
			siSrc = v
		} else {
			siSrc = "5m"
		}
	}
	rwSrc := opts.ResourceWeights
	if rwSrc == nil && opts.ScenarioAFS != nil {
		rwSrc = opts.ScenarioAFS["resourceWeights"]
	}

	parsedHL, err := parseDurationField(hlSrc, "admissionFairSharing.usageHalfLifeTime", true, true)
	if err != nil {
		return nil, err
	}
	rawHL := 0.0
	if parsedHL != nil {
		rawHL = *parsedHL
	}

	rawSIPtr, err := parseDurationField(siSrc, "admissionFairSharing.usageSamplingInterval", false, false)
	if err != nil {
		return nil, err
	}
	if rawSIPtr == nil {
		return nil, fmt.Errorf("invalid admissionFairSharing.usageSamplingInterval %v", siSrc)
	}
	rawSI := *rawSIPtr

	weights, err := ParseAFSResourceWeights(rwSrc, "admissionFairSharing.resourceWeights")
	if err != nil {
		return nil, err
	}

	speedup := opts.Speedup
	if speedup <= 0 {
		speedup = 1.0
	}
	effSpeedup := math.Max(1e-6, speedup)

	effHLOpt, _, _ := scaleWallDuration(&rawHL, effSpeedup, DefaultAFSMinSamplingWallSec, nil, true)
	var siCap *float64
	if opts.MaxRunSeconds != nil && *opts.MaxRunSeconds > 0 {
		c := math.Max(DefaultAFSMinSamplingWallSec, *opts.MaxRunSeconds*0.25)
		siCap = &c
	}
	effSIOpt, _, _ := scaleWallDuration(&rawSI, effSpeedup, DefaultAFSMinSamplingWallSec, siCap, false)

	return &AdmissionFairSharingConfig{
		Enabled:                           true,
		RawUsageHalfLifeSec:               rawHL,
		EffectiveUsageHalfLifeSec:         *effHLOpt,
		RawUsageSamplingIntervalSec:       rawSI,
		EffectiveUsageSamplingIntervalSec: *effSIOpt,
		ResourceWeights:                   weights,
	}, nil
}

// MultiKueueConfigSettings holds resolved Kueue multiKueue Configuration settings adjusted for --speedup.
type MultiKueueConfigSettings struct {
	Configured                  bool
	Origin                      string
	RawGCIntervalSec            *float64
	EffectiveGCIntervalSec      *float64
	RawWorkerLostTimeoutSec     *float64
	EffectiveWorkerLostTimeout  *float64
	DispatcherName              string
	ExternalFrameworks          []map[string]any
	IncrementalDispatcherConfig map[string]any
}

// SummaryString renders a concise human-readable summary of MultiKueueConfigSettings.
func (c *MultiKueueConfigSettings) SummaryString() string {
	if c == nil || !c.Configured {
		return "default"
	}
	var parts []string
	if c.EffectiveWorkerLostTimeout != nil {
		s := "workerLostTimeout=" + FormatGoDurationSeconds(*c.EffectiveWorkerLostTimeout)
		if c.RawWorkerLostTimeoutSec != nil {
			s += fmt.Sprintf(" (raw %s)", FormatGoDurationSeconds(*c.RawWorkerLostTimeoutSec))
		}
		parts = append(parts, s)
	}
	if c.EffectiveGCIntervalSec != nil {
		s := "gcInterval=" + FormatGoDurationSeconds(*c.EffectiveGCIntervalSec)
		if c.RawGCIntervalSec != nil {
			s += fmt.Sprintf(" (raw %s)", FormatGoDurationSeconds(*c.RawGCIntervalSec))
		}
		parts = append(parts, s)
	}
	if c.Origin != "" {
		parts = append(parts, "origin="+c.Origin)
	}
	if c.DispatcherName != "" {
		parts = append(parts, "dispatcher="+c.DispatcherName)
	}
	if c.IncrementalDispatcherConfig != nil {
		if stepSize, ok := c.IncrementalDispatcherConfig["stepSize"]; ok && stepSize != nil {
			parts = append(parts, fmt.Sprintf("incrementalStepSize=%v", stepSize))
		}
	}
	if len(parts) == 0 {
		return "default"
	}
	return strings.Join(parts, ", ")
}

// ToKueueMap renders the multiKueue Kueue Configuration mapping, or nil when unconfigured/empty.
func (c *MultiKueueConfigSettings) ToKueueMap() map[string]any {
	if c == nil || !c.Configured {
		return nil
	}
	out := make(map[string]any)
	if c.EffectiveGCIntervalSec != nil {
		out["gcInterval"] = FormatGoDurationSeconds(*c.EffectiveGCIntervalSec)
	}
	if c.Origin != "" {
		out["origin"] = c.Origin
	}
	if c.EffectiveWorkerLostTimeout != nil {
		out["workerLostTimeout"] = FormatGoDurationSeconds(*c.EffectiveWorkerLostTimeout)
	}
	if c.DispatcherName != "" {
		out["dispatcherName"] = c.DispatcherName
	}
	if len(c.ExternalFrameworks) > 0 {
		copied := make([]any, len(c.ExternalFrameworks))
		for i, fw := range c.ExternalFrameworks {
			copied[i] = deepCopyMap(fw)
		}
		out["externalFrameworks"] = copied
	}
	if len(c.IncrementalDispatcherConfig) > 0 {
		out["incrementalDispatcherConfig"] = deepCopyMap(c.IncrementalDispatcherConfig)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// ResolveMultiKueueConfigOptions configures ResolveMultiKueueConfig.
type ResolveMultiKueueConfigOptions struct {
	ScenarioMultiKueue   map[string]any
	RawWorkerLostTimeout any
	RawGCInterval        any
	Origin               string
	DispatcherName       string
	Speedup              float64
	MinWorkerLostWallSec float64
	MinGCIntervalWallSec float64
}

// ResolveMultiKueueConfig resolves Configuration.multiKueue with --speedup scaling for timeouts/intervals.
func ResolveMultiKueueConfig(opts ResolveMultiKueueConfigOptions) (*MultiKueueConfigSettings, error) {
	hasAny := opts.RawWorkerLostTimeout != nil ||
		opts.RawGCInterval != nil ||
		strings.TrimSpace(opts.Origin) != "" ||
		strings.TrimSpace(opts.DispatcherName) != "" ||
		len(opts.ScenarioMultiKueue) > 0
	if !hasAny {
		return &MultiKueueConfigSettings{Configured: false}, nil
	}

	speedup := opts.Speedup
	if speedup <= 0 {
		speedup = 1.0
	}
	effSpeedup := math.Max(1e-6, speedup)

	minWLT := opts.MinWorkerLostWallSec
	if minWLT <= 0 {
		minWLT = schema.DefaultMultiKueueMinWorkerLostWallSec
	}
	minGC := opts.MinGCIntervalWallSec
	if minGC <= 0 {
		minGC = schema.DefaultMultiKueueMinGCIntervalWallSec
	}

	wltSrc := opts.RawWorkerLostTimeout
	if wltSrc == nil && opts.ScenarioMultiKueue != nil {
		wltSrc = opts.ScenarioMultiKueue["workerLostTimeout"]
	}
	rawWLT, err := parseDurationField(wltSrc, "multiKueue.workerLostTimeout", true, false)
	if err != nil {
		return nil, err
	}
	effWLT, _, _ := scaleWallDuration(rawWLT, effSpeedup, minWLT, nil, true)

	gcSrc := opts.RawGCInterval
	if gcSrc == nil && opts.ScenarioMultiKueue != nil {
		gcSrc = opts.ScenarioMultiKueue["gcInterval"]
	}
	rawGC, err := parseDurationField(gcSrc, "multiKueue.gcInterval", true, false)
	if err != nil {
		return nil, err
	}
	effGC, _, _ := scaleWallDuration(rawGC, effSpeedup, minGC, nil, true)

	effOrigin := strings.TrimSpace(opts.Origin)
	if effOrigin == "" && opts.ScenarioMultiKueue != nil {
		effOrigin = strings.TrimSpace(strVal(opts.ScenarioMultiKueue["origin"]))
	}
	effDisp := strings.TrimSpace(opts.DispatcherName)
	if effDisp == "" && opts.ScenarioMultiKueue != nil {
		effDisp = strings.TrimSpace(strVal(opts.ScenarioMultiKueue["dispatcherName"]))
	}

	var parsedExtFws []map[string]any
	if opts.ScenarioMultiKueue != nil {
		if rawFws, exists := opts.ScenarioMultiKueue["externalFrameworks"]; exists && rawFws != nil {
			items := sliceVal(rawFws)
			if items == nil {
				return nil, fmt.Errorf("multiKueue.externalFrameworks must be a list of objects")
			}
			for idx, item := range items {
				m := mapVal(item)
				if m == nil {
					return nil, fmt.Errorf("multiKueue.externalFrameworks[%d] must be a mapping/object, got %T", idx, item)
				}
				parsedExtFws = append(parsedExtFws, deepCopyMap(m))
			}
		}
	}

	var parsedIncDisp map[string]any
	if opts.ScenarioMultiKueue != nil {
		if rawInc, exists := opts.ScenarioMultiKueue["incrementalDispatcherConfig"]; exists && rawInc != nil {
			m := mapVal(rawInc)
			if m == nil {
				return nil, fmt.Errorf("multiKueue.incrementalDispatcherConfig must be a mapping, got %T", rawInc)
			}
			if ss, hasSS := m["stepSize"]; hasSS && ss != nil {
				if _, isBool := ss.(bool); isBool {
					return nil, fmt.Errorf("multiKueue.incrementalDispatcherConfig.stepSize must be an integer >= 1, got %v", ss)
				}
				iv, ok := intVal(ss)
				if !ok || iv < 1 {
					return nil, fmt.Errorf("multiKueue.incrementalDispatcherConfig.stepSize must be an integer >= 1, got %v", ss)
				}
			}
			if len(m) > 0 {
				parsedIncDisp = deepCopyMap(m)
			}
		}
	}

	return &MultiKueueConfigSettings{
		Configured:                  true,
		Origin:                      effOrigin,
		RawGCIntervalSec:            rawGC,
		EffectiveGCIntervalSec:      effGC,
		RawWorkerLostTimeoutSec:     rawWLT,
		EffectiveWorkerLostTimeout:  effWLT,
		DispatcherName:              effDisp,
		ExternalFrameworks:          parsedExtFws,
		IncrementalDispatcherConfig: parsedIncDisp,
	}, nil
}
