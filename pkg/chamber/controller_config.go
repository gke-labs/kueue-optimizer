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
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// Controller config duration defaults matching Kueue > v0.19 and Python chamber/manifests.py.
const (
	DefaultWaitForPodsReadyTimeoutSec          = 1800.0
	DefaultWaitForPodsReadyMinWallSec          = 2.0
	DefaultWaitForPodsReadyMaxDurationFraction = 0.5
	DefaultAFSSamplingIntervalSec              = 300.0
	DefaultAFSMinSamplingWallSec               = 0.5
)

// ValidFairSharingStrategySets lists the three legal preemptionStrategies sequences accepted by Kueue.
var ValidFairSharingStrategySets = [][]string{
	{"LessThanOrEqualToFinalShare"},
	{"LessThanInitialShare"},
	{"LessThanOrEqualToFinalShare", "LessThanInitialShare"},
}

// FormatGoDurationSeconds formats a non-negative duration in seconds as a Go time.ParseDuration string.
func FormatGoDurationSeconds(seconds float64) string {
	if seconds <= 0 {
		return "0s"
	}
	rounded := math.Round(seconds)
	if math.Abs(seconds-rounded) < 1e-3 {
		return fmt.Sprintf("%ds", int(rounded))
	}
	ms := int(math.Round(seconds * 1000.0))
	if ms < 100 {
		ms = 100
	}
	return fmt.Sprintf("%dms", ms)
}

func parseDurationField(val any, fieldName string, allowZero, blankAsNone bool) (*float64, error) {
	if val == nil {
		return nil, nil
	}
	if _, isBool := val.(bool); isBool {
		return nil, fmt.Errorf("invalid %s: boolean %v is not a duration", fieldName, val)
	}
	if s, isStr := val.(string); isStr {
		if strings.TrimSpace(s) == "" {
			if blankAsNone {
				return nil, nil
			}
			return nil, fmt.Errorf("invalid %s: %q", fieldName, s)
		}
	}
	fval, ok, err := schema.ParseDurationSeconds(val)
	if err != nil {
		return nil, fmt.Errorf("invalid %s: %w", fieldName, err)
	}
	if !ok {
		if blankAsNone {
			return nil, nil
		}
		return nil, fmt.Errorf("invalid %s: %v", fieldName, val)
	}
	if math.IsNaN(fval) || math.IsInf(fval, 0) || (allowZero && fval < 0) || (!allowZero && fval <= 0) {
		cmpStr := ">= 0"
		if !allowZero {
			cmpStr = "> 0"
		}
		return nil, fmt.Errorf("%s must be a finite duration %s (got %v)", fieldName, cmpStr, val)
	}
	return &fval, nil
}

func scaleWallDuration(
	rawSec *float64,
	speedup float64,
	minWallSec float64,
	maxWallSec *float64,
	preserveZero bool,
) (eff *float64, wasFloored, wasClamped bool) {
	if rawSec == nil {
		return nil, false, false
	}
	if preserveZero && *rawSec == 0.0 {
		z := 0.0
		return &z, false, false
	}
	v := *rawSec / speedup
	if v < minWallSec {
		v = minWallSec
		wasFloored = true
	}
	if maxWallSec != nil && v > *maxWallSec {
		v = *maxWallSec
		wasClamped = true
		wasFloored = false
	}
	return &v, wasFloored, wasClamped
}

// ParseFairSharingStrategies validates and normalizes Kueue fairSharing.preemptionStrategies.
// Passing nil returns DefaultFairSharingPreemptionStrategies.
func ParseFairSharingStrategies(raw []string, fieldDesc string) ([]string, error) {
	if fieldDesc == "" {
		fieldDesc = "fairSharing.preemptionStrategies"
	}
	if raw == nil {
		return slices.Clone(schema.DefaultFairSharingPreemptionStrategies), nil
	}
	var items []string
	for _, tok := range raw {
		if s := strings.TrimSpace(tok); s != "" {
			items = append(items, s)
		}
	}
	if len(items) == 0 {
		return nil, fmt.Errorf("%s: must specify at least one PreemptionStrategy when fairSharing is enabled", fieldDesc)
	}
	for _, allowed := range ValidFairSharingStrategySets {
		if slices.Equal(items, allowed) {
			return items, nil
		}
	}
	allowedParts := make([]string, len(ValidFairSharingStrategySets))
	for i, s := range ValidFairSharingStrategySets {
		allowedParts[i] = "[" + strings.Join(s, ", ") + "]"
	}
	return nil, fmt.Errorf("unsupported %s %v; Kueue only supports: %s", fieldDesc, items, strings.Join(allowedParts, " | "))
}

// ParseFairSharingStrategiesArg splits a comma-separated string and validates preemptionStrategies.
func ParseFairSharingStrategiesArg(raw string, fieldDesc string) ([]string, error) {
	if strings.TrimSpace(raw) == "" {
		return ParseFairSharingStrategies(nil, fieldDesc)
	}
	return ParseFairSharingStrategies(strings.Split(raw, ","), fieldDesc)
}

// ParseAFSResourceWeights parses "resA=1,resB=0" or a map into validated non-negative resource weights.
func ParseAFSResourceWeights(raw any, fieldDesc string) (map[string]float64, error) {
	if fieldDesc == "" {
		fieldDesc = "admissionFairSharing.resourceWeights"
	}
	if raw == nil {
		return map[string]float64{}, nil
	}
	out := make(map[string]float64)
	switch tv := raw.(type) {
	case map[string]float64:
		for k, v := range tv {
			rk := strings.TrimSpace(k)
			if rk == "" {
				return nil, fmt.Errorf("invalid empty resource key in %s", fieldDesc)
			}
			if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
				return nil, fmt.Errorf("invalid weight in %s[%q]=%v: must be a finite number >= 0", fieldDesc, rk, v)
			}
			out[rk] = v
		}
		return out, nil
	case map[string]any:
		for k, v := range tv {
			rk := strings.TrimSpace(k)
			if rk == "" {
				return nil, fmt.Errorf("invalid empty resource key in %s", fieldDesc)
			}
			if _, isBool := v.(bool); isBool {
				return nil, fmt.Errorf("invalid boolean weight in %s[%q]=%v", fieldDesc, rk, v)
			}
			fval, ok := anyToFloat(v)
			if !ok {
				return nil, fmt.Errorf("invalid numeric weight in %s[%q]=%v", fieldDesc, rk, v)
			}
			if math.IsNaN(fval) || math.IsInf(fval, 0) || fval < 0 {
				return nil, fmt.Errorf("invalid weight in %s[%q]=%v: must be a finite number >= 0", fieldDesc, rk, fval)
			}
			out[rk] = fval
		}
		return out, nil
	case string:
		for _, tok := range strings.Split(tv, ",") {
			item := strings.TrimSpace(tok)
			if item == "" {
				continue
			}
			rk, rv, hasEq := strings.Cut(item, "=")
			if !hasEq {
				return nil, fmt.Errorf("invalid %s entry %q: expected <resource>=<non-negative-float>", fieldDesc, item)
			}
			rkClean := strings.TrimSpace(rk)
			if rkClean == "" {
				return nil, fmt.Errorf("invalid %s entry %q: empty resource name", fieldDesc, item)
			}
			fval, err := strconv.ParseFloat(strings.TrimSpace(rv), 64)
			if err != nil {
				return nil, fmt.Errorf("invalid numeric weight in %s entry %q: %w", fieldDesc, item, err)
			}
			if math.IsNaN(fval) || math.IsInf(fval, 0) || fval < 0 {
				return nil, fmt.Errorf("invalid weight in %s entry %q: must be a finite number >= 0", fieldDesc, item)
			}
			out[rkClean] = fval
		}
		return out, nil
	default:
		return nil, fmt.Errorf("invalid %s: expected string or map, got %T", fieldDesc, raw)
	}
}

func anyToFloat(v any) (float64, bool) {
	switch tv := v.(type) {
	case int:
		return float64(tv), true
	case int32:
		return float64(tv), true
	case int64:
		return float64(tv), true
	case uint:
		return float64(tv), true
	case uint64:
		return float64(tv), true
	case float32:
		return float64(tv), true
	case float64:
		return tv, true
	case string:
		f, err := strconv.ParseFloat(strings.TrimSpace(tv), 64)
		return f, err == nil
	default:
		return 0, false
	}
}

// WaitForPodsReadyConfig holds resolved Kueue waitForPodsReady settings adjusted for --speedup and --duration.
type WaitForPodsReadyConfig struct {
	Enabled                      bool
	Configured                   bool
	RawTimeoutSec                float64
	EffectiveTimeoutSec          float64
	ClampedTimeoutToDuration     bool
	FlooredTimeoutToMin          bool
	RawRecoveryTimeoutSec        *float64
	EffectiveRecoveryTimeoutSec  *float64
	ClampedRecoveryToDuration    bool
	RawUnscheduledTimeoutSec     *float64
	EffectiveUnscheduledTimeout  *float64
	ClampedUnscheduledToDuration bool
	ClampedUnscheduledToTimeout  bool
	BlockAdmission               *bool
	RequeuingTimestamp           string
	BackoffLimitCount            *int
	RawBackoffBaseSec            *float64
	EffectiveBackoffBaseSec      *int
	RawBackoffMaxSec             *float64
	EffectiveBackoffMaxSec       *int
}

// RequiredFeatureGates returns Kueue feature gates required to realize this WaitForPodsReadyConfig.
func (c *WaitForPodsReadyConfig) RequiredFeatureGates() map[string]bool {
	if c == nil {
		return map[string]bool{}
	}
	if !c.Enabled {
		return map[string]bool{"DisableWaitForPodsReady": true}
	}
	if c.Configured && c.EffectiveUnscheduledTimeout != nil {
		return map[string]bool{"WaitForPodsReadyUnscheduledTimeout": true}
	}
	return map[string]bool{}
}

// SummaryString renders a concise human-readable summary of WaitForPodsReadyConfig.
func (c *WaitForPodsReadyConfig) SummaryString() string {
	if c == nil {
		return "default (enabled in Kueue, timeout=30m)"
	}
	if !c.Enabled {
		return "disabled (DisableWaitForPodsReady=true)"
	}
	if !c.Configured {
		return "default (enabled in Kueue, timeout=30m)"
	}
	notes := []string{
		fmt.Sprintf("timeout=%s (raw %s)", FormatGoDurationSeconds(c.EffectiveTimeoutSec), FormatGoDurationSeconds(c.RawTimeoutSec)),
	}
	if c.ClampedTimeoutToDuration {
		notes = append(notes, "clamped-to-duration")
	} else if c.FlooredTimeoutToMin {
		notes = append(notes, "floored-to-min")
	}
	if c.EffectiveRecoveryTimeoutSec != nil {
		s := "recoveryTimeout=" + FormatGoDurationSeconds(*c.EffectiveRecoveryTimeoutSec)
		if c.RawRecoveryTimeoutSec != nil {
			s += fmt.Sprintf(" (raw %s)", FormatGoDurationSeconds(*c.RawRecoveryTimeoutSec))
		}
		notes = append(notes, s)
	}
	if c.EffectiveUnscheduledTimeout != nil {
		s := "unscheduledTimeout=" + FormatGoDurationSeconds(*c.EffectiveUnscheduledTimeout)
		if c.RawUnscheduledTimeoutSec != nil {
			s += fmt.Sprintf(" (raw %s)", FormatGoDurationSeconds(*c.RawUnscheduledTimeoutSec))
		}
		if c.ClampedUnscheduledToTimeout {
			s += " [clamped-to-timeout]"
		} else if c.ClampedUnscheduledToDuration {
			s += " [clamped-to-duration]"
		}
		notes = append(notes, s)
	}
	if c.BlockAdmission != nil {
		notes = append(notes, fmt.Sprintf("blockAdmission=%t", *c.BlockAdmission))
	}
	if c.EffectiveBackoffBaseSec != nil {
		notes = append(notes, fmt.Sprintf("backoffBase=%ds", *c.EffectiveBackoffBaseSec))
	}
	if c.EffectiveBackoffMaxSec != nil {
		notes = append(notes, fmt.Sprintf("backoffMax=%ds", *c.EffectiveBackoffMaxSec))
	}
	if c.BackoffLimitCount != nil {
		notes = append(notes, fmt.Sprintf("backoffLimit=%d", *c.BackoffLimitCount))
	}
	return strings.Join(notes, ", ")
}

// ToKueueMap renders the waitForPodsReady Kueue Configuration mapping, or nil when inactive/default.
func (c *WaitForPodsReadyConfig) ToKueueMap() map[string]any {
	if c == nil || !c.Enabled || !c.Configured {
		return nil
	}
	out := map[string]any{
		"timeout": FormatGoDurationSeconds(c.EffectiveTimeoutSec),
	}
	if c.EffectiveRecoveryTimeoutSec != nil {
		out["recoveryTimeout"] = FormatGoDurationSeconds(*c.EffectiveRecoveryTimeoutSec)
	}
	if c.EffectiveUnscheduledTimeout != nil {
		out["unscheduledTimeout"] = FormatGoDurationSeconds(*c.EffectiveUnscheduledTimeout)
	}
	if c.BlockAdmission != nil {
		out["blockAdmission"] = *c.BlockAdmission
	}
	ts := c.RequeuingTimestamp
	if ts == "" {
		ts = "Eviction"
	}
	hasReq := ts != "Eviction" || c.BackoffLimitCount != nil || c.EffectiveBackoffBaseSec != nil || c.EffectiveBackoffMaxSec != nil
	if hasReq {
		req := map[string]any{"timestamp": ts}
		if c.BackoffLimitCount != nil {
			req["backoffLimitCount"] = *c.BackoffLimitCount
		}
		if c.EffectiveBackoffBaseSec != nil {
			req["backoffBaseSeconds"] = *c.EffectiveBackoffBaseSec
		}
		if c.EffectiveBackoffMaxSec != nil {
			req["backoffMaxSeconds"] = *c.EffectiveBackoffMaxSec
		}
		out["requeuingStrategy"] = req
	}
	return out
}

// ResolveWaitForPodsReadyOptions configures ResolveWaitForPodsReadyConfig.
type ResolveWaitForPodsReadyOptions struct {
	Enabled               *bool
	RawTimeout            any
	RawRecoveryTimeout    any
	RawUnscheduledTimeout any
	BlockAdmission        *bool
	RequeuingTimestamp    string
	BackoffLimitCount     *int
	RawBackoffBase        any
	RawBackoffMax         any
	Speedup               float64
	MaxRunSeconds         *float64
	MinWallTimeout        any
	CapToDuration         *bool
	MaxDurationFraction   float64
}

// ResolveWaitForPodsReadyConfig adjusts Kueue waitForPodsReady timeouts and backoffs to --speedup and --duration.
func ResolveWaitForPodsReadyConfig(opts ResolveWaitForPodsReadyOptions) (*WaitForPodsReadyConfig, error) {
	reqTSClean := strings.TrimSpace(opts.RequeuingTimestamp)
	hasExplicitSubflag := opts.RawTimeout != nil ||
		opts.RawRecoveryTimeout != nil ||
		opts.RawUnscheduledTimeout != nil ||
		opts.BlockAdmission != nil ||
		opts.BackoffLimitCount != nil ||
		opts.RawBackoffBase != nil ||
		opts.RawBackoffMax != nil ||
		(reqTSClean != "" && reqTSClean != "Eviction")

	if opts.Enabled != nil && !*opts.Enabled {
		if hasExplicitSubflag {
			return nil, fmt.Errorf(
				"cannot combine --no-wait-for-pods-ready / DisableWaitForPodsReady with " +
					"waitForPodsReady timeout, unscheduledTimeout, recoveryTimeout, or backoff settings",
			)
		}
		return &WaitForPodsReadyConfig{
			Enabled:             false,
			Configured:          false,
			RawTimeoutSec:       DefaultWaitForPodsReadyTimeoutSec,
			EffectiveTimeoutSec: DefaultWaitForPodsReadyTimeoutSec,
			RequeuingTimestamp:  "Eviction",
		}, nil
	}

	if opts.Enabled == nil && !hasExplicitSubflag {
		return &WaitForPodsReadyConfig{
			Enabled:             true,
			Configured:          false,
			RawTimeoutSec:       DefaultWaitForPodsReadyTimeoutSec,
			EffectiveTimeoutSec: DefaultWaitForPodsReadyTimeoutSec,
			RequeuingTimestamp:  "Eviction",
		}, nil
	}

	speedup := opts.Speedup
	if speedup <= 0 {
		speedup = 1.0
	}
	effSpeedup := math.Max(1e-6, speedup)

	minWallArg := opts.MinWallTimeout
	if minWallArg == nil {
		minWallArg = DefaultWaitForPodsReadyMinWallSec
	}
	parsedFloor, err := parseDurationField(minWallArg, "min_wall_timeout", true, true)
	if err != nil {
		return nil, err
	}
	floorVal := DefaultWaitForPodsReadyMinWallSec
	if parsedFloor != nil && *parsedFloor > 0 {
		floorVal = *parsedFloor
	}
	minFloor := math.Max(0.5, floorVal)

	parsedT, err := parseDurationField(opts.RawTimeout, "--wait-for-pods-ready-timeout", false, true)
	if err != nil {
		return nil, err
	}
	rawT := DefaultWaitForPodsReadyTimeoutSec
	if parsedT != nil {
		rawT = *parsedT
	}

	capToDuration := true
	if opts.CapToDuration != nil {
		capToDuration = *opts.CapToDuration
	}
	maxDurFrac := opts.MaxDurationFraction
	if maxDurFrac <= 0 {
		maxDurFrac = DefaultWaitForPodsReadyMaxDurationFraction
	}

	var durationCap *float64
	if capToDuration && opts.MaxRunSeconds != nil && *opts.MaxRunSeconds > 0 {
		frac := math.Max(0.1, math.Min(0.9, maxDurFrac))
		c := math.Max(math.Min(minFloor, *opts.MaxRunSeconds*0.8), *opts.MaxRunSeconds*frac)
		durationCap = &c
	}

	scaledTOpt, flooredT, clampedT := scaleWallDuration(&rawT, effSpeedup, minFloor, durationCap, false)
	scaledT := *scaledTOpt

	rawRecSec, err := parseDurationField(opts.RawRecoveryTimeout, "--wait-for-pods-ready-recovery-timeout", true, true)
	if err != nil {
		return nil, err
	}
	effRecSec, _, clampedRec := scaleWallDuration(rawRecSec, effSpeedup, minFloor, durationCap, true)

	rawUnschSec, err := parseDurationField(opts.RawUnscheduledTimeout, "--wait-for-pods-ready-unscheduled-timeout", true, true)
	if err != nil {
		return nil, err
	}
	if rawUnschSec != nil && *rawUnschSec > rawT+1e-6 {
		return nil, fmt.Errorf(
			"waitForPodsReady.unscheduledTimeout (%v) must not exceed waitForPodsReady.timeout (%s)",
			opts.RawUnscheduledTimeout, FormatGoDurationSeconds(rawT),
		)
	}
	effUnschSec, _, clampedUnschDur := scaleWallDuration(rawUnschSec, effSpeedup, minFloor, durationCap, true)
	clampedUnschTimeout := false
	if effUnschSec != nil && *effUnschSec > scaledT {
		v := scaledT
		effUnschSec = &v
		clampedUnschTimeout = true
	}

	rawBBSec, err := parseDurationField(opts.RawBackoffBase, "--wait-for-pods-ready-backoff-base", false, true)
	if err != nil {
		return nil, err
	}
	var effBBSec *int
	if rawBBSec != nil {
		scaledBB := max(1, int(math.Round(*rawBBSec/effSpeedup)))
		if capToDuration && opts.MaxRunSeconds != nil && *opts.MaxRunSeconds > 0 {
			scaledBB = min(scaledBB, max(1, int(*opts.MaxRunSeconds*0.25)))
		}
		effBBSec = &scaledBB
	} else if effSpeedup > 1.0 || (capToDuration && opts.MaxRunSeconds != nil && *opts.MaxRunSeconds > 0) {
		scaledBB := max(1, int(math.Round(60.0/effSpeedup)))
		if capToDuration && opts.MaxRunSeconds != nil && *opts.MaxRunSeconds > 0 {
			scaledBB = min(scaledBB, max(1, int(*opts.MaxRunSeconds*0.25)))
		}
		effBBSec = &scaledBB
	}

	rawBMSec, err := parseDurationField(opts.RawBackoffMax, "--wait-for-pods-ready-backoff-max", false, true)
	if err != nil {
		return nil, err
	}
	var effBMSec *int
	if rawBMSec != nil {
		scaledBM := max(1, int(math.Round(*rawBMSec/effSpeedup)))
		if capToDuration && opts.MaxRunSeconds != nil && *opts.MaxRunSeconds > 0 {
			scaledBM = min(scaledBM, max(1, int(*opts.MaxRunSeconds*0.5)))
		}
		if effBBSec != nil && scaledBM < *effBBSec {
			scaledBM = *effBBSec
		}
		effBMSec = &scaledBM
	} else if effBBSec != nil {
		defaultBM := max(*effBBSec, int(math.Round(3600.0/effSpeedup)))
		if capToDuration && opts.MaxRunSeconds != nil && *opts.MaxRunSeconds > 0 {
			defaultBM = max(*effBBSec, min(defaultBM, max(1, int(*opts.MaxRunSeconds*0.5))))
		}
		effBMSec = &defaultBM
	}

	reqTS := reqTSClean
	if reqTS == "" {
		reqTS = "Eviction"
	}
	if reqTS != "Eviction" && reqTS != "Creation" {
		return nil, fmt.Errorf("--wait-for-pods-ready-requeue-timestamp must be 'Eviction' or 'Creation' (got %q)", opts.RequeuingTimestamp)
	}

	return &WaitForPodsReadyConfig{
		Enabled:                      true,
		Configured:                   true,
		RawTimeoutSec:                rawT,
		EffectiveTimeoutSec:          scaledT,
		ClampedTimeoutToDuration:     clampedT,
		FlooredTimeoutToMin:          flooredT,
		RawRecoveryTimeoutSec:        rawRecSec,
		EffectiveRecoveryTimeoutSec:  effRecSec,
		ClampedRecoveryToDuration:    clampedRec,
		RawUnscheduledTimeoutSec:     rawUnschSec,
		EffectiveUnscheduledTimeout:  effUnschSec,
		ClampedUnscheduledToDuration: clampedUnschDur,
		ClampedUnscheduledToTimeout:  clampedUnschTimeout,
		BlockAdmission:               opts.BlockAdmission,
		RequeuingTimestamp:           reqTS,
		BackoffLimitCount:            opts.BackoffLimitCount,
		RawBackoffBaseSec:            rawBBSec,
		EffectiveBackoffBaseSec:      effBBSec,
		RawBackoffMaxSec:             rawBMSec,
		EffectiveBackoffMaxSec:       effBMSec,
	}, nil
}

// ReconcileWaitForPodsReadyFeatureGates synchronizes WaitForPodsReadyConfig with
// DisableWaitForPodsReady and WaitForPodsReadyUnscheduledTimeout feature gates.
func ReconcileWaitForPodsReadyFeatureGates(
	wfprCfg *WaitForPodsReadyConfig,
	featureGates map[string]bool,
	cliWFPROverride *bool,
	cliFeatureGates map[string]bool,
) (*WaitForPodsReadyConfig, map[string]bool, error) {
	fg := make(map[string]bool, len(featureGates))
	maps.Copy(fg, featureGates)

	if cliWFPROverride != nil && *cliWFPROverride {
		if cliFeatureGates["DisableWaitForPodsReady"] {
			return nil, nil, fmt.Errorf("cannot combine --wait-for-pods-ready with featureGates.DisableWaitForPodsReady=true")
		}
		if fg["DisableWaitForPodsReady"] {
			delete(fg, "DisableWaitForPodsReady")
		}
	}

	if fg["DisableWaitForPodsReady"] {
		if wfprCfg != nil && wfprCfg.Configured {
			return nil, nil, fmt.Errorf("cannot combine waitForPodsReady configuration with featureGates.DisableWaitForPodsReady=true")
		}
		if fg["WaitForPodsReadyUnscheduledTimeout"] {
			return nil, nil, fmt.Errorf("enabling WaitForPodsReadyUnscheduledTimeout together with DisableWaitForPodsReady is rejected by Kueue")
		}
		wfprCfg = &WaitForPodsReadyConfig{
			Enabled:             false,
			Configured:          false,
			RawTimeoutSec:       DefaultWaitForPodsReadyTimeoutSec,
			EffectiveTimeoutSec: DefaultWaitForPodsReadyTimeoutSec,
			RequeuingTimestamp:  "Eviction",
		}
	}

	if wfprCfg != nil {
		if !wfprCfg.Enabled {
			if val, present := cliFeatureGates["DisableWaitForPodsReady"]; present && !val {
				return nil, nil, fmt.Errorf("cannot combine --no-wait-for-pods-ready with featureGates.DisableWaitForPodsReady=false")
			}
			if fg["WaitForPodsReadyUnscheduledTimeout"] {
				return nil, nil, fmt.Errorf("enabling WaitForPodsReadyUnscheduledTimeout together with DisableWaitForPodsReady is rejected by Kueue")
			}
			fg["DisableWaitForPodsReady"] = true
		} else if wfprCfg.Configured && wfprCfg.EffectiveUnscheduledTimeout != nil {
			if val, present := fg["WaitForPodsReadyUnscheduledTimeout"]; present && !val {
				return nil, nil, fmt.Errorf("waitForPodsReady.unscheduledTimeout requires featureGates.WaitForPodsReadyUnscheduledTimeout=true")
			}
			fg["WaitForPodsReadyUnscheduledTimeout"] = true
		}
	}

	return wfprCfg, fg, nil
}
