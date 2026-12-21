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
	"math"
	"strings"
	"testing"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
)

func TestResolveChamberControllerConfigPrecedenceAndScaling(t *testing.T) {
	t.Setenv("FAIR_SHARING", "  ") // blank env must be ignored
	t.Setenv("FAIR_SHARING_STRATEGIES", "")

	opts := DefaultTestrunnerOptions()
	opts.RootDir = "."
	opts.Speedup = 10.0

	// HasCLIControllerOverride must NOT treat FAIR_SHARING env as a non-fair-sharing controller override.
	t.Setenv("FAIR_SHARING", "true")
	if HasCLIControllerOverride(opts, false) {
		t.Fatalf("HasCLIControllerOverride should be false when only FAIR_SHARING env is set")
	}
	t.Setenv("FAIR_SHARING", "  ")

	scCfg := &chamber.ParsedKueueConfiguration{
		FairSharingEnabled: true,
		FeatureGates: map[string]bool{
			"DisableWaitForPodsReady": true,
		},
		AFSRaw: map[string]any{
			"usageHalfLifeTime":     "1000s",
			"usageSamplingInterval": "60s",
		},
		MultiKueueRaw: map[string]any{
			"origin":            "custom-origin",
			"workerLostTimeout": "300s",
			"gcInterval":        "60s",
		},
	}

	// Default resolution from scenario Configuration: WFPR disabled, AFS scaled by 1/10, MK scaled by 1/10.
	cfg, err := ResolveChamberControllerConfig(opts, scCfg, nil, true)
	if err != nil {
		t.Fatalf("ResolveChamberControllerConfig: %v", err)
	}
	if !cfg.EnableFairSharing {
		t.Fatalf("expected FairSharing enabled from scenario config")
	}
	if cfg.WaitForPodsReady != nil && cfg.WaitForPodsReady.Enabled {
		t.Fatalf("expected WFPR disabled from scenario config, got %+v", cfg.WaitForPodsReady)
	}
	if cfg.AdmissionFairSharing == nil || math.Abs(cfg.AdmissionFairSharing.EffectiveUsageHalfLifeSec-100.0) > 1e-6 {
		t.Fatalf("expected AFS half-life scaled to 100s, got %+v", cfg.AdmissionFairSharing)
	}
	if cfg.MultiKueueConfig == nil || cfg.MultiKueueConfig.EffectiveWorkerLostTimeout == nil || math.Abs(*cfg.MultiKueueConfig.EffectiveWorkerLostTimeout-30.0) > 1e-6 {
		t.Fatalf("expected MK workerLostTimeout scaled to 30s, got %+v", cfg.MultiKueueConfig)
	}

	// CLI WFPR subflag overrides scenario enable:false!
	optsWFPR := opts
	optsWFPR.WaitForPodsReadyTimeout = "50s"
	cfg2, err := ResolveChamberControllerConfig(optsWFPR, scCfg, nil, false)
	if err != nil {
		t.Fatalf("CLI WFPR subflag override failed: %v", err)
	}
	if cfg2.WaitForPodsReady == nil || !cfg2.WaitForPodsReady.Enabled {
		t.Fatalf("expected CLI WFPR timeout to re-enable WFPR, got %+v", cfg2.WaitForPodsReady)
	}
	if math.Abs(cfg2.WaitForPodsReady.EffectiveTimeoutSec-5.0) > 1e-6 {
		t.Fatalf("expected WFPR timeout 50s / 10x = 5s, got %v", cfg2.WaitForPodsReady.EffectiveTimeoutSec)
	}
}

func TestHasCLIControllerOverride(t *testing.T) {
	base := DefaultTestrunnerOptions()
	base.RootDir = "."
	if HasCLIControllerOverride(base, false) {
		t.Fatalf("expected false for default options")
	}
	if HasCLIControllerOverride(base, true) {
		t.Fatalf("expected false for default options with includeMultiKueue=true")
	}

	mkOnly := base
	mkOnly.WorkerLostTimeout = "10s"
	if HasCLIControllerOverride(mkOnly, false) {
		t.Fatalf("expected false when includeMultiKueue=false for worker-lost-timeout")
	}
	if !HasCLIControllerOverride(mkOnly, true) {
		t.Fatalf("expected true when includeMultiKueue=true for worker-lost-timeout")
	}

	fsCLI := base
	fsCLI.FairSharingStrategies = "LessThanOrEqualToFinalShare"
	if !HasCLIControllerOverride(fsCLI, false) {
		t.Fatalf("expected true when fair-sharing-strategies is set")
	}
}

func TestUnconfiguredWaitForPodsReadyDefaultsScaleWithSpeedup(t *testing.T) {
	t.Setenv("FAIR_SHARING", "")
	t.Setenv("FAIR_SHARING_STRATEGIES", "")

	newBase := func(speedup float64) TestrunnerOptions {
		o := DefaultTestrunnerOptions()
		o.RootDir = "."
		o.Speedup = speedup
		return o
	}

	// 1x: stays unconfigured (Kueue built-in defaults).
	cfg1x, err := ResolveChamberControllerConfig(newBase(1.0), nil, nil, false)
	if err != nil {
		t.Fatalf("1x failed: %v", err)
	}
	if cfg1x.WaitForPodsReady == nil || !cfg1x.WaitForPodsReady.Enabled || cfg1x.WaitForPodsReady.Configured || cfg1x.WaitForPodsReady.ImplicitDefaultScaled {
		t.Fatalf("expected unconfigured default WFPR at 1x, got %+v", cfg1x.WaitForPodsReady)
	}

	// 36x with short maxRun=60s: scales built-in defaults without clamping to --duration.
	maxRun := 60.0
	cfg36x, err := ResolveChamberControllerConfig(newBase(36.0), nil, &maxRun, false)
	if err != nil {
		t.Fatalf("36x failed: %v", err)
	}
	w := cfg36x.WaitForPodsReady
	if w == nil || !w.Enabled || !w.Configured || !w.ImplicitDefaultScaled {
		t.Fatalf("expected scaled implicit default WFPR at 36x, got %+v", w)
	}
	if w.EffectiveTimeoutSec != 50.0 {
		t.Errorf("EffectiveTimeoutSec = %v, want 50.0", w.EffectiveTimeoutSec)
	}
	if w.EffectiveRecoveryTimeoutSec != nil {
		t.Errorf("EffectiveRecoveryTimeoutSec = %v, want nil", *w.EffectiveRecoveryTimeoutSec)
	}
	if w.EffectiveBackoffBaseSec == nil || *w.EffectiveBackoffBaseSec != 2 {
		t.Errorf("EffectiveBackoffBaseSec = %v, want 2", w.EffectiveBackoffBaseSec)
	}
	if w.EffectiveBackoffMaxSec == nil || *w.EffectiveBackoffMaxSec != 100 {
		t.Errorf("EffectiveBackoffMaxSec = %v, want 100", w.EffectiveBackoffMaxSec)
	}
	if w.ClampedTimeoutToDuration {
		t.Errorf("expected ClampedTimeoutToDuration=false for implicit scaled default")
	}
	if len(cfg36x.KueueFeatureGates) != 0 {
		t.Errorf("expected empty KueueFeatureGates, got %v", cfg36x.KueueFeatureGates)
	}
	km := w.ToKueueMap()
	if km["timeout"] != "50s" {
		t.Errorf("ToKueueMap()[timeout] = %v, want 50s", km["timeout"])
	}
	req, _ := km["requeuingStrategy"].(map[string]any)
	if req["backoffBaseSeconds"] != 2 || req["backoffMaxSeconds"] != 100 {
		t.Errorf("ToKueueMap()[requeuingStrategy] = %v, want backoff 2..100", req)
	}
	if !strings.HasPrefix(w.SummaryString(), "Kueue defaults scaled by 1/--speedup: ") {
		t.Errorf("SummaryString() missing prefix: %q", w.SummaryString())
	}

	// Explicit CLI timeout: configured directly (not ImplicitDefaultScaled), clamped to duration.
	optsExplicit := newBase(36.0)
	optsExplicit.WaitForPodsReadyTimeout = "10m"
	cfgExp, err := ResolveChamberControllerConfig(optsExplicit, nil, &maxRun, false)
	if err != nil {
		t.Fatalf("explicit timeout failed: %v", err)
	}
	if cfgExp.WaitForPodsReady.ImplicitDefaultScaled {
		t.Errorf("explicit CLI timeout must not set ImplicitDefaultScaled")
	}
	if cfgExp.WaitForPodsReady.EffectiveTimeoutSec != 10.0*60.0/36.0 {
		t.Errorf("explicit timeout = %v, want %v", cfgExp.WaitForPodsReady.EffectiveTimeoutSec, 600.0/36.0)
	}

	// Explicit scenario WFPRRaw: not ImplicitDefaultScaled, clamped to duration (30m/36 = 50s > 30s cap).
	scWFPR := &chamber.ParsedKueueConfiguration{
		FairSharingEnabled: true,
		WFPRRaw:            map[string]any{"timeout": "30m"},
	}
	cfgScWFPR, err := ResolveChamberControllerConfig(newBase(36.0), scWFPR, &maxRun, false)
	if err != nil {
		t.Fatalf("scenario WFPRRaw failed: %v", err)
	}
	if cfgScWFPR.WaitForPodsReady.ImplicitDefaultScaled {
		t.Errorf("scenario WFPRRaw must not set ImplicitDefaultScaled")
	}
	if !cfgScWFPR.WaitForPodsReady.Configured || !cfgScWFPR.WaitForPodsReady.ClampedTimeoutToDuration || cfgScWFPR.WaitForPodsReady.EffectiveTimeoutSec != 30.0 {
		t.Errorf("expected configured and clamped (30s) scenario WFPRRaw, got %+v", cfgScWFPR.WaitForPodsReady)
	}

	// --no-wait-for-pods-ready: stays disabled.
	disabled := false
	optsDis := newBase(36.0)
	optsDis.WaitForPodsReady = &disabled
	cfgDis, err := ResolveChamberControllerConfig(optsDis, nil, nil, false)
	if err != nil {
		t.Fatalf("disabled failed: %v", err)
	}
	if cfgDis.WaitForPodsReady.Enabled || cfgDis.WaitForPodsReady.ImplicitDefaultScaled {
		t.Errorf("expected disabled WFPR, got %+v", cfgDis.WaitForPodsReady)
	}

	// Scenario DisableWaitForPodsReady gate: stays disabled.
	scDis := &chamber.ParsedKueueConfiguration{
		FairSharingEnabled: true,
		FeatureGates:       map[string]bool{"DisableWaitForPodsReady": true},
	}
	cfgScDis, err := ResolveChamberControllerConfig(newBase(36.0), scDis, nil, false)
	if err != nil {
		t.Fatalf("scenario disabled gate failed: %v", err)
	}
	if cfgScDis.WaitForPodsReady.Enabled || cfgScDis.WaitForPodsReady.ImplicitDefaultScaled {
		t.Errorf("expected disabled WFPR from scenario gate, got %+v", cfgScDis.WaitForPodsReady)
	}

	// --skip-chamber-deploy: stays unconfigured (reused chamber keeps deployed timers).
	optsSkip := newBase(36.0)
	optsSkip.SkipChamberDeploy = true
	cfgSkip, err := ResolveChamberControllerConfig(optsSkip, nil, nil, false)
	if err != nil {
		t.Fatalf("skip deploy failed: %v", err)
	}
	if cfgSkip.WaitForPodsReady.Configured || cfgSkip.WaitForPodsReady.ImplicitDefaultScaled {
		t.Errorf("expected unconfigured WFPR with --skip-chamber-deploy, got %+v", cfgSkip.WaitForPodsReady)
	}
}
