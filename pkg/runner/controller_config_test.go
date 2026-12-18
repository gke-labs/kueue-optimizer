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
