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

package selftestverify

import "strings"

// PairExpectations returns controlled A/B paired cross-examination checks spanning
// both single-cluster (stXX:stYY) and MultiKueue (mkXX:mkYY) scenario twins.
func PairExpectations() []PairExpectation {
	return []PairExpectation{
		{
			ID:          "st01:st02",
			ScenarioA:   "st01",
			ScenarioB:   "st02",
			Description: "Linear saturation scaling: 50% CQ quota cap (st01) vs. 100% full cluster (st02)",
			Deltas: []PairDeltaCheck{
				{Kind: "sat_eff_ratio_b_over_a", Range: Between(1.70, 2.30), Desc: "st02/st01 saturation ratio ~2.0x"},
				{Kind: "wait_avg_a_minus_b", Priority: "ALL", Range: AtLeast(5.0), Desc: "st01 wave-2 wait exceeds st02 immediate admission"},
			},
		},
		{
			ID:          "st01:st16",
			ScenarioA:   "st01",
			ScenarioB:   "st16",
			Description: "Quota equivalence: single 16-TPU CQ (st01) vs. two isolated 16-TPU CQs without cohort (st16)",
			Deltas: []PairDeltaCheck{
				{Kind: "sat_eff_parity", Range: AtMost(6.0), Desc: "st01 and st16 achieve equivalent ~50% saturation"},
			},
		},
		{
			ID:          "st06:st07",
			ScenarioA:   "st06",
			ScenarioB:   "st07",
			Description: "Queueing strategy: StrictFIFO HoL blocking (st06) vs. BestEffortFIFO backfill (st07)",
			Deltas: []PairDeltaCheck{
				{Kind: "sat_eff_b_minus_a", Range: AtLeast(10.0), Desc: "BestEffortFIFO lifts effective saturation >= +10pp over StrictFIFO"},
				{Kind: "wait_p50_a_minus_b", Priority: "ALL", Range: AtLeast(15.0), Desc: "BestEffortFIFO cuts P50 wait by >= 15s"},
			},
		},
		{
			ID:          "st11:st12",
			ScenarioA:   "st11",
			ScenarioB:   "st12",
			Description: "Intra-CQ preemption: withinClusterQueue=Never (st11) vs. LowerPriority (st12)",
			Deltas: []PairDeltaCheck{
				{Kind: "evictions_b_minus_a", Range: Between(4, 4), Desc: "st12 adds exactly +4 intra-CQ preemptions"},
				{Kind: "wait_avg_a_minus_b", Priority: "p-high", Range: AtLeast(12.0), Desc: "st12 slashes p-high wait by >= 12s"},
				{Kind: "sat_eff_b_minus_a", Range: AtMost(-4.0), Desc: "st12 reflects preemption badput drop vs uninterrupted st11"},
			},
		},
		{
			ID:          "st16:st17",
			ScenarioA:   "st16",
			ScenarioB:   "st17",
			Description: "Cohort borrowing: isolated CQs (st16) vs. cohort-shared borrowing (st17)",
			Deltas: []PairDeltaCheck{
				{Kind: "sat_eff_ratio_b_over_a", Range: Between(1.70, 2.30), Desc: "Cohort borrowing doubles saturation (~50% -> ~100%)"},
				{Kind: "quota_max_b_minus_a", Entity: "ClusterQueue: cq-alpha", Range: AtLeast(90.0), Desc: "cq-alpha peak quota doubles (100% -> 200%)"},
			},
		},
		{
			ID:          "st18:st19",
			ScenarioA:   "st18",
			ScenarioB:   "st19",
			Description: "Cohort reclaim: reclaimWithinCohort=Any (st18) vs. Never (st19)",
			Deltas: []PairDeltaCheck{
				{Kind: "evictions_b_minus_a", Range: Between(-4, -4), Desc: "st19 eliminates all 4 cohort reclaims vs st18"},
				{Kind: "sat_eff_b_minus_a", Range: AtLeast(3.0), Desc: "Uninterrupted st19 recovers badput lost to st18 reclaims"},
			},
		},
		{
			ID:          "st21:st22",
			ScenarioA:   "st21",
			ScenarioB:   "st22",
			Description: "Fair Sharing: disabled FCFS hogging (st21) vs. 50/50 DRF fair sharing (st22)",
			Deltas: []PairDeltaCheck{
				{Kind: "sat_eff_b_minus_a", Range: AtLeast(4.0), Desc: "Balanced multi-wave fair sharing sustains higher saturation"},
			},
		},
		{
			ID:          "st36:st37",
			ScenarioA:   "st36",
			ScenarioB:   "st37",
			Description: "t0 intra-CQ preemption: withinClusterQueue=Never (st36) vs. LowerPriority + resubmit (st37)",
			Deltas: []PairDeltaCheck{
				{Kind: "evictions_b_minus_a", Range: Between(4, 4), Desc: "st37 evicts exactly +4 t0 p-low PodGroups"},
				{Kind: "wait_avg_a_minus_b", Priority: "p-high", Range: AtLeast(12.0), Desc: "st37 slashes p-high wait by >= 12s"},
			},
		},
		{
			ID:          "st41:st42",
			ScenarioA:   "st41",
			ScenarioB:   "st42",
			Description: "t0 cohort reclaim: reclaimWithinCohort=Any (st41) vs. Never (st42)",
			Deltas: []PairDeltaCheck{
				{Kind: "evictions_b_minus_a", Range: Between(-4, -4), Desc: "st42 eliminates all 4 t0 cohort reclaims"},
				{Kind: "sat_eff_b_minus_a", Range: AtLeast(2.0), Desc: "Uninterrupted st42 avoids t0 reclaim badput"},
			},
		},
		{
			ID:          "st44:st45",
			ScenarioA:   "st44",
			ScenarioB:   "st45",
			Description: "t0 Fair Sharing preemption (st44) vs. no-FS monopolizer control (st45)",
			Deltas: []PairDeltaCheck{
				{Kind: "evictions_b_minus_a", Range: Between(-4, -4), Desc: "st45 eliminates all 4 FairSharing evictions vs st44"},
			},
		},
		{
			ID:          "st61:st63",
			ScenarioA:   "st61",
			ScenarioB:   "st63",
			Description: "TAS node failure: same-rack spare hot-swap (st61, 0 evictions) vs. 0-spare FailFast (st63, 1 eviction)",
			Deltas: []PairDeltaCheck{
				{Kind: "evictions_b_minus_a", Range: Between(1, 1), Desc: "st63 triggers +1 NodeFailures eviction vs st61 hot-swap"},
			},
		},
		{
			ID:          "st66:st67",
			ScenarioA:   "st66",
			ScenarioB:   "st67",
			Description: "WFPR timeout speedup scaling: native 1x (st66) vs. 5x compressed (st67) parity",
			Deltas: []PairDeltaCheck{
				{Kind: "evictions_b_minus_a", Range: Between(0, 0), Desc: "Both native and 5x compressed runs record 1 WFPR eviction"},
				{Kind: "sat_eff_parity", Range: AtMost(10.0), Desc: "5x compressed WFPR saturation matches native st66 within 10pp"},
			},
		},
		{
			ID:          "st76:st77",
			ScenarioA:   "st76",
			ScenarioB:   "st77",
			Description: "Declarative Configuration Fair Sharing enabled (st76) vs. disabled globally (st77)",
			Deltas: []PairDeltaCheck{
				{Kind: "evictions_b_minus_a", Range: Between(-3, -3), Desc: "Omitting fairSharing eliminates all 3 FairSharing evictions"},
				{Kind: "wait_avg_a_minus_b", Priority: "p-alpha", Range: AtMost(-10.0), Desc: "Disabling Fair Sharing increases p-alpha wait by >= 10s"},
			},
		},
		{
			ID:          "st76:st78",
			ScenarioA:   "st76",
			ScenarioB:   "st78",
			Description: "Declarative Configuration S2-a+S2-b (st76, 3 evictions) vs. S2-a only (st78, 2 evictions)",
			Deltas: []PairDeltaCheck{
				{Kind: "evictions_b_minus_a", Range: Between(-1, -1), Desc: "Restricting to S2-a protects the 24-TPU job (-1 eviction)"},
				{Kind: "wait_avg_a_minus_b", Priority: "p-alpha", Range: AtMost(-4.0), Desc: "S2-a-only raises p-alpha AVG wait by >= 4s (bimodal)"},
			},
		},
		{
			ID:          "st79:st80",
			ScenarioA:   "st79",
			ScenarioB:   "st80",
			Description: "Declarative Configuration Admission Fair Sharing enabled (st79) vs. disabled FIFO control (st80)",
			Deltas: []PairDeltaCheck{
				{Kind: "wait_avg_a_minus_b", Priority: "p-light", Range: AtMost(-10.0), Desc: "Disabling AFS increases p-light wait by >= 10s"},
				{Kind: "sat_eff_parity", Range: AtMost(10.0), Desc: "AFS changes queue ordering while preserving overall throughput"},
			},
		},
		{
			ID:          "st81:st82",
			ScenarioA:   "st81",
			ScenarioB:   "st82",
			Description: "Deployment ScaleUp 2->6: full headroom (st81) vs. 8-TPU CQ cap (st82)",
			Deltas: []PairDeltaCheck{
				{Kind: "sat_eff_b_minus_a", Range: AtMost(-8.0), Desc: "Quota cap reduces physical cluster saturation by >= 8pp"},
				{Kind: "quota_max_b_minus_a", Entity: "ClusterQueue Quotas (All)", Range: AtLeast(18.0), Desc: "Quota-capped st82 saturates 100% of its 8-TPU CQ vs 75% in st81"},
			},
		},
		{
			ID:          "st83:st84",
			ScenarioA:   "st83",
			ScenarioB:   "st84",
			Description: "Deployment ScaleDown unblocking batch (st83) vs. unscaled Deployment control (st84)",
			Deltas: []PairDeltaCheck{
				{Kind: "sat_eff_b_minus_a", Range: AtLeast(3.0), Desc: "Unscaled st84 stays continuously saturated across the full window"},
			},
		},
		{
			ID:          "st85:st86",
			ScenarioA:   "st85",
			ScenarioB:   "st86",
			Description: "Deployment rolling Upgrade: maxUnavailable=1 clean rollout (st85) vs. maxSurge=2 deadlock (st86)",
			Deltas: []PairDeltaCheck{
				{Kind: "sat_eff_parity", Range: AtMost(10.0), Desc: "Both hold ~50% physical TPU saturation while st85 rolls v1->v2 and st86 deadlocks"},
			},
		},
		{
			ID:          "st87:st88",
			ScenarioA:   "st87",
			ScenarioB:   "st88",
			Description: "Deployment Paused/Resumed deferred upgrade (st87) vs. unpaused immediate rollout (st88)",
			Deltas: []PairDeltaCheck{
				{Kind: "sat_eff_b_minus_a", Range: AtLeast(10.0), Desc: "Unpaused st88 rolls out 13s earlier, lifting saturation >= +10pp"},
			},
		},
		{
			ID:          "st91:st92",
			ScenarioA:   "st91",
			ScenarioB:   "st92",
			Description: "Anonymization parity: pre-hashed --hash-names (st91) vs. plaintext control (st92)",
			Deltas: []PairDeltaCheck{
				{Kind: "evictions_b_minus_a", Range: Between(0, 0), Desc: "Both hashed and plaintext replays record 0 evictions"},
				{Kind: "sat_eff_parity", Range: AtMost(8.0), Desc: "Hashed and plaintext saturation match within 8pp"},
			},
		},
		{
			ID:           "mk04:mk05",
			ScenarioA:    "mk04",
			ScenarioB:    "mk05",
			IsMultiKueue: true,
			Description:  "MultiKueue queueing strategy: StrictFIFO HoL (mk04) vs. BestEffortFIFO mixed APIs (mk05)",
			Deltas: []PairDeltaCheck{
				// Exact theoretical AVG wait delta: only 2 of 9 workloads (q-small-bf-00/01 at t=2s)
				// backfill ahead of Wave 1 completion (t=12s), yielding 2*(12-2)/9 = 2.22s ideal savings.
				{Kind: "wait_avg_a_minus_b", Priority: "p-standard", Range: AtLeast(1.5), Desc: "BestEffortFIFO lowers manager AVG wait by >= 1.5s vs StrictFIFO"},
			},
		},
		{
			ID:           "mk11:mk12",
			ScenarioA:    "mk11",
			ScenarioB:    "mk12",
			IsMultiKueue: true,
			Description:  "MultiKueue worker preemption: disabled control (mk11) vs. local evicts MultiKueue (mk12)",
			Deltas: []PairDeltaCheck{
				{Kind: "worker_evictions_b_minus_a", Range: Between(2, 2), Desc: "mk12 adds exactly +2 worker-01 evictions vs mk11"},
			},
		},
		{
			ID:           "mk16:mk17",
			ScenarioA:    "mk16",
			ScenarioB:    "mk17",
			IsMultiKueue: true,
			Description:  "MultiKueue management preemption: disabled control (mk16) vs. intra-CQ LowerPriority (mk17)",
			Deltas: []PairDeltaCheck{
				{Kind: "mgr_evictions_b_minus_a", Range: Between(4, 4), Desc: "mk17 adds exactly +4 management InClusterQueue evictions"},
				{Kind: "wait_avg_a_minus_b", Priority: "p-high", Range: AtLeast(6.0), Desc: "mk17 slashes management p-high wait by >= 6s"},
			},
		},
		{
			ID:           "mk20:mk21",
			ScenarioA:    "mk20",
			ScenarioB:    "mk21",
			IsMultiKueue: true,
			Description:  "MultiKueue TAS enforcement: No-TAS quota-only control (mk20) vs. 7-level TAS rack packing (mk21)",
			Deltas: []PairDeltaCheck{
				{Kind: "wait_avg_a_minus_b", Priority: "p-low", Range: AtMost(-5.0), Desc: "TAS rack packing delays p-low by >= 5s vs No-TAS control"},
			},
		},
		{
			ID:           "mk24:mk25",
			ScenarioA:    "mk24",
			ScenarioB:    "mk25",
			IsMultiKueue: true,
			Description:  "MultiKueue management Fair Sharing: disabled control (mk24) vs. 50/50 PBS rebalance (mk25)",
			Deltas: []PairDeltaCheck{
				{Kind: "mgr_evictions_b_minus_a", Range: Between(4, 4), Desc: "mk25 adds exactly +4 management FairSharing preemptions"},
				{Kind: "wait_avg_a_minus_b", Priority: "p-victim", Range: AtLeast(7.0), Desc: "mk25 slashes p-victim wait by >= 7s"},
			},
		},
	}
}

// PairExpectationByID looks up a registered pair by canonical "<idA>:<idB>" (also accepting reversed order or full directory names).
func PairExpectationByID(raw string) (PairExpectation, bool) {
	parts := strings.Split(strings.TrimSpace(raw), ":")
	if len(parts) != 2 {
		return PairExpectation{}, false
	}
	a := NormalizeScenarioID(parts[0])
	b := NormalizeScenarioID(parts[1])
	for _, p := range PairExpectations() {
		if p.ScenarioA == a && p.ScenarioB == b {
			return p, true
		}
	}
	return PairExpectation{}, false
}
