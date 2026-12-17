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

package selftests

import (
	"fmt"

	"github.com/gke-labs/kueue-optimizer/internal/scenariogen/common"
)

func buildCat01To03Scenarios() []*ScenarioSpec {
	var scenarios []*ScenarioSpec

	// =========================================================================
	// CATEGORY 1 (st01 - st05): Baseline Saturation, Quota Caps & Multi-Pod Math
	// =========================================================================

	// st01: 50% Cluster Saturation via Single ClusterQueue Quota Cap
	inf := baseClusterInfra(baseInfraOpts{numNodes: 8})
	var wf, ex []common.OrderedObj
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-half", cqOpts{tpuQuota: 16, cpuQuota: common.IntPtr(64), memGiQuota: common.IntPtr(256)})))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-half", "cq-half")))
	for i := 0; i < 8; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("js-half-%02d", i), arrivalSec: 0.0, durationSec: 20.0, lq: "lq-half", cq: "cq-half"})
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st01",
		Slug:             "50pct-single-cq-quota-cap",
		Category:         "1. Baseline Saturation & Accounting",
		Title:            "50% Cluster Saturation Limited by Single ClusterQueue Quota",
		FeatureFocus:     "Single CQ quota ceiling (`16/32` TPUs = 50% of physical cluster) across 2 back-to-back waves",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st01-50pct-single-cq-quota-cap",
		SetupSummary:     "8-node cluster (`32` TPUs total). Single `ClusterQueue` `cq-half` configured with `nominalQuota = 16` TPUs (`50%` of cluster) and no cohort. 8 single-node (`4`-TPU, `20s`) jobs arrive simultaneously at `t=0s`.",
		ExpectedBehavior: "Wave 1 (4 jobs = `16` TPUs) admits at `t=0s` and runs from `0s` to `20s` while 4 physical nodes sit completely idle due to the CQ quota ceiling. Wave 2 (remaining 4 jobs = `16` TPUs) waits `20s` in queue, admits at `t=20s`, and finishes at `t=40s`.",
		ExpectedMetrics: []string{
			"`Execution Summary`: `Workflows Submitted: 8/8`, `Workloads Status: ... finished=8`, `KWOK Pods Status: ... succeeded=8, failed=0`.",
			"`Section 5.1 (ClusterQueue: cq-half / All)`: `P50 = P90 = P99 = 100.00%`, `AVG ≈ 94%–100%` (`16 / 16` TPUs) because the CQ's own `16`-TPU quota is 100% full across both waves.",
			"`Section 5.2 (Wait Time)`: Exact 4+4 bimodal wave split (`<=1s: 4` from Wave 1, `~T_wave` for Wave 2 where `T_wave = 20s / speedup`): Prometheus `P50 <= 1.00s` (exact `4/8 = 50%` cumulative count at `le=\"1.0\"`), while `AVG ≈ 0.5 * T_wave` (`~10s` at `1.0x`) and `P90 ≈ 0.9 * T_wave` (`~19s` at `1.0x`).",
			"`Section 5.3 (Evictions)`: `0` total evictions, `0` unique workloads evicted.",
			"`Section 5.4 (Effective Saturation)`: `8 jobs × 4 TPUs × T_wave` divided by `32 cluster TPUs × 2 * T_wave` → **`EFFECTIVE SAT ≈ 47%–50%`** (`50.0%` zero-overhead ceiling; ~`45.5%` in a `45s` run because wave-transition latency is a larger share of a short chamber), proving `Sec 5.1` (quota-relative = `100%`) and `Sec 5.4` (cluster-relative = `50%`) use their distinct denominators accurately.",
		},
		MustNotHappen: []string{
			"`Section 5.4 EFFECTIVE SAT` MUST NOT report `100%` (which would mean dividing by CQ quota `16` instead of physical cluster capacity `32`).",
			"`Section 5.1 AVG` MUST NOT report `50%` (which would mean dividing CQ usage `16` by cluster capacity `32` instead of `cq-half` nominal quota `16`).",
			"Zero workloads may be preempted or fail (`Evictions == 0`, `failed == 0`).",
		},
		Sec51Target:    "94%–100% (16/16 TPUs)",
		Sec52Target:    "P50 <=1s, AVG ~0.5*T_wave (~10s @1x)",
		Sec53Target:    "0 evictions",
		Sec54Target:    "~47%–50% (50.0% theoretical: 640 / 1,280 TPU-s)",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	// st02: 100% Full Cluster Saturation (Zero Queueing)
	inf, wf, ex = baseClusterInfra(baseInfraOpts{numNodes: 8}), nil, nil
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-full", cqOpts{tpuQuota: 32, cpuQuota: common.IntPtr(128), memGiQuota: common.IntPtr(512)})))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-full", "cq-full")))
	for i := 0; i < 8; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("js-full-%02d", i), arrivalSec: 0.0, durationSec: 35.0, lq: "lq-full", cq: "cq-full"})
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st02",
		Slug:             "100pct-full-cluster-saturation",
		Category:         "1. Baseline Saturation & Accounting",
		Title:            "100% Full Cluster Saturation in a Single Immediate Wave",
		FeatureFocus:     "Full `32/32` TPU saturation with zero queueing delay and zero evictions",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st02-100pct-full-cluster-saturation",
		SetupSummary:     "8-node cluster (`32` TPUs). Single `ClusterQueue` `cq-full` with full `32`-TPU quota. 8 single-node (`4`-TPU, `35s`) workloads submitted at `t=0s`.",
		ExpectedBehavior: "All 8 workloads admit immediately at `t=0s`, occupy all 8 nodes (`32/32` TPUs) continuously for `35s`, and finish together at `t=35s`.",
		ExpectedMetrics: []string{
			"`Section 5.1 (cq-full)`: `P50 = P90 = P99 = 100%` and `AVG ≈ 94%–100%` (`32 / 32` TPUs; the first `~2s` of the run are sampled before Kueue has published the first admissions).",
			"`Section 5.2 (Wait Time)`: `P50 < 0.5s`, `P99 < 1.5s` (pure controller admission latency).",
			"`Section 5.3 (Evictions)`: `0`.",
			"`Section 5.4 (Effective Saturation)`: `8 × 4 × 35 = 1,120 TPU-s` over `~35s` → **`EFFECTIVE SAT ≈ 93%–100%`** (`COMPLETED ONLY ≈ 93%–100%`, `ACTIVE AT END = 0.00%`).",
		},
		MustNotHappen: []string{
			"`EFFECTIVE SAT` exceeding `100.00%` (would indicate wall-clock evaluation window under-measurement or duplicate pod counting).",
			"Any workload waiting in `kueue_pending_workloads` after initial admission cycle.",
		},
		Sec51Target:    "94%–100% (32/32 TPUs)",
		Sec52Target:    "< 1.0s (immediate)",
		Sec53Target:    "0 evictions",
		Sec54Target:    "93%–100%",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	// st03: 25% Light Underloaded Cluster
	inf, wf, ex = baseClusterInfra(baseInfraOpts{numNodes: 8}), nil, nil
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-light", cqOpts{tpuQuota: 32, cpuQuota: common.IntPtr(128), memGiQuota: common.IntPtr(512)})))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-light", "cq-light")))
	for i := 0; i < 2; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("js-light-%02d", i), arrivalSec: 0.0, durationSec: 35.0, lq: "lq-light", cq: "cq-light"})
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st03",
		Slug:             "25pct-light-underloaded-cluster",
		Category:         "1. Baseline Saturation & Accounting",
		Title:            "25% Under-Saturated Cluster with Unrestricted Queue Quota",
		FeatureFocus:     "Demand-limited (not quota-limited) 25% cluster utilization (`8/32` TPUs)",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st03-25pct-light-underloaded-cluster",
		SetupSummary:     "8-node cluster (`32` TPUs) and unrestricted `cq-light` (`32`-TPU quota), but only 2 single-node (`4`-TPU, `35s`) workloads submitted at `t=0s`.",
		ExpectedBehavior: "Both jobs admit immediately (`8/32` TPUs used) while 6 nodes (`24` TPUs) remain idle throughout the `35s` run.",
		ExpectedMetrics: []string{
			"`Section 5.1 (cq-light)`: `AVG ≈ 23%–26%` (`8 / 32` TPUs).",
			"`Section 5.2 (Wait Time)`: `< 1.0s`.",
			"`Section 5.3 (Evictions)`: `0`.",
			"`Section 5.4 (Effective Saturation)`: **`EFFECTIVE SAT ≈ 23%–25%`** (`280 / 1,120 TPU-s`), matching `Section 5.1` within `~2%`.",
		},
		MustNotHappen: []string{
			"Discrepancy `|Sec 5.1 AVG - Sec 5.4 EFFECTIVE SAT| > 3%` when CQ quota equals full cluster capacity and zero evictions occurred.",
		},
		Sec51Target:    "23%–26% (8/32 TPUs)",
		Sec52Target:    "< 1.0s",
		Sec53Target:    "0 evictions",
		Sec54Target:    "23%–25%",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	// st04: Multi-Pod Per-Pod Resource Multiplication (2 pods x 4 TPU + 4 pods x 4 TPU)
	inf, wf, ex = baseClusterInfra(baseInfraOpts{numNodes: 8}), nil, nil
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-mpod", cqOpts{tpuQuota: 32, cpuQuota: common.IntPtr(128), memGiQuota: common.IntPtr(512)})))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-mpod", "cq-mpod")))
	addJob(&wf, &ex, jobOpts{name: "js-2pod-a", arrivalSec: 0.0, durationSec: 35.0, lq: "lq-mpod", cq: "cq-mpod", numPods: 2, tpuPerPod: common.IntPtr(4)})
	addJob(&wf, &ex, jobOpts{name: "js-2pod-b", arrivalSec: 0.0, durationSec: 35.0, lq: "lq-mpod", cq: "cq-mpod", numPods: 2, tpuPerPod: common.IntPtr(4)})
	addJob(&wf, &ex, jobOpts{name: "js-4pod-c", arrivalSec: 0.0, durationSec: 35.0, lq: "lq-mpod", cq: "cq-mpod", numPods: 4, tpuPerPod: common.IntPtr(4)})
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st04",
		Slug:             "multipod-4tpu-per-pod-saturation",
		Category:         "1. Baseline Saturation & Accounting",
		Title:            "Multi-Pod Per-Pod Resource Scaling Verification (2-Pod & 4-Pod JobSets)",
		FeatureFocus:     "Exact `num_pods × per_pod_tpu` accounting in `Section 5.4` + child Job/JobSet deduplication",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st04-multipod-4tpu-per-pod-saturation",
		SetupSummary:     "8-node cluster (`32` TPUs = `8 × 4` TPUs). Only 3 `JobSet` objects submitted at `t=0s`: two 2-pod JobSets (`2 pods × 4 TPUs = 8 TPUs` each) and one 4-pod JobSet (`4 pods × 4 TPUs = 16 TPUs`), totaling `8 + 8 + 16 = 32 TPUs` (`8` pods across `3` workloads) for `35s`.",
		ExpectedBehavior: "All 3 multi-pod JobSets admit together at `t=0s`, launching `2 + 2 + 4 = 8` pods that fill all 8 nodes (`32/32` TPUs) at 100% saturation.",
		ExpectedMetrics: []string{
			"`Execution Summary`: `Workflows Submitted: 3/3`, `Workloads Status: ... finished=3`, `KWOK Pods Status: ... succeeded=8`.",
			"`Section 5.1 (cq-mpod)`: `P50 = P90 = P99 = 100%` and `AVG ≈ 94%–100%` (`32 / 32` TPUs; the first `~2s` of the run are sampled before Kueue has published the first admissions).",
			"`Section 5.4 (Effective Saturation)`: Subtitle reports `Qualifying Workloads: 3 (completed=3 [8 pods] ...)`. `EFFECTIVE SAT` for `google.com/tpu` MUST be **`93%–100%`** (`1,120 / 1,120 TPU-s`).",
		},
		MustNotHappen: []string{
			"`Section 5.4` reporting `37.5%` (`12/32` TPUs — classic bug of counting 1 pod per JobSet instead of `num_pods × per_pod_tpu`).",
			"`Section 5.4` reporting `>100%` / `200%` (classic bug of double-counting both parent `JobSet` Workload and child `batch/v1 Job` Workload).",
		},
		Sec51Target:    "94%–100% (32/32 TPUs)",
		Sec52Target:    "< 1.0s",
		Sec53Target:    "0 evictions",
		Sec54Target:    "93%–100% (3 workloads, 8 pods)",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	// st05: Mixed Completed Only + Active At End Split
	inf, wf, ex = baseClusterInfra(baseInfraOpts{numNodes: 8}), nil, nil
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-split", cqOpts{tpuQuota: 32, cpuQuota: common.IntPtr(128), memGiQuota: common.IntPtr(512)})))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-split", "cq-split")))
	for i := 0; i < 4; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("js-short-w1-%d", i), arrivalSec: 0.0, durationSec: 20.0, lq: "lq-split", cq: "cq-split"})
	}
	for i := 0; i < 4; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("js-short-w2-%d", i), arrivalSec: 20.0, durationSec: 18.0, lq: "lq-split", cq: "cq-split"})
	}
	for i := 0; i < 4; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("js-long-active-%d", i), arrivalSec: 0.0, durationSec: 120.0, lq: "lq-split", cq: "cq-split"})
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st05",
		Slug:             "mixed-completed-and-active-at-end",
		Category:         "1. Baseline Saturation & Accounting",
		Title:            "50% Completed Workloads + 50% Active-at-End Workloads Decomposition",
		FeatureFocus:     "Exact additive split `COMPLETED ONLY (~48%) + ACTIVE AT END (~50%) = EFFECTIVE SAT (~98%)` in Section 5.4",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st05-mixed-completed-and-active-at-end --duration 42s",
		SetupSummary:     "8-node cluster (`32` TPUs). Half the cluster (`4` nodes = `16` TPUs) runs two waves of short completed jobs (`20s` + `18s`); the other half (`4` nodes = `16` TPUs) runs 4 long `120s` jobs that are still actively running when `--duration 42s` ends the evaluation window.",
		ExpectedBehavior: "8 short jobs complete cleanly before `t=42s` (`completed=8 [8 pods]`), while all 4 long jobs remain actively running at the exact end of the test (`active_at_end=4 [4 pods]`). Both groups contribute to `EFFECTIVE SAT`.",
		ExpectedMetrics: []string{
			"`Section 5.4` columns for `google.com/tpu`: `COMPLETED ONLY ≈ 44%–50%`, `ACTIVE AT END ≈ 47%–50%`, and `EFFECTIVE SAT = COMPLETED ONLY + ACTIVE AT END ≈ 92%–100%`.",
			"`Section 5.4` subtitle: `Qualifying Workloads: 12 (completed=8 [8 pods], active_at_end=4 [4 pods]) | Excluded (preempted/reclaimed/failed): 0 [0 pods]`.",
		},
		MustNotHappen: []string{
			"Long jobs still actively running at `t_end` being misclassified as `Excluded` (`ACTIVE AT END == 0%`).",
			"Active jobs credited with their full `120s` declared duration in `EFFECTIVE SAT` instead of elapsed runtime `t_end - admit_time` (`42s`), which would falsely push `EFFECTIVE SAT` above `100%`.",
		},
		Sec51Target:    "94%–100%",
		Sec52Target:    "< 1.5s",
		Sec53Target:    "0 evictions",
		Sec54Target:    "COMPLETED ~47% + ACTIVE ~49% = ~96%",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	// =========================================================================
	// CATEGORY 2 (st06 - st10): Queueing Modes, Backfill, Backlog & Topology
	// =========================================================================

	// st06: StrictFIFO Head-of-Line Blocking
	inf, wf, ex = baseClusterInfra(baseInfraOpts{numNodes: 8}), nil, nil
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-strict", cqOpts{tpuQuota: 32, cpuQuota: common.IntPtr(128), memGiQuota: common.IntPtr(512), queueingStrategy: "StrictFIFO"})))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-strict", "cq-strict")))
	addJob(&wf, &ex, jobOpts{name: "js-anchor-2n", arrivalSec: 0.0, durationSec: 30.0, lq: "lq-strict", cq: "cq-strict", numPods: 2})
	addJob(&wf, &ex, jobOpts{name: "js-blocker-7n", arrivalSec: 1.0, durationSec: 15.0, lq: "lq-strict", cq: "cq-strict", numPods: 7})
	for i := 0; i < 6; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("js-small-%d", i), arrivalSec: 2.0, durationSec: 15.0, lq: "lq-strict", cq: "cq-strict", numPods: 1})
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st06",
		Slug:             "strict-fifo-hol-blocking",
		Category:         "2. Queueing, Backfill & Topology",
		Title:            "StrictFIFO Head-of-Line Blocking Under Heterogeneous Job Sizes",
		FeatureFocus:     "`queueingStrategy: StrictFIFO` blocking 6 small 1-node jobs behind an inadmissible 7-node head-of-line job",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st06-strict-fifo-hol-blocking",
		SetupSummary:     "8-node (`32`-TPU) cluster, `cq-strict` (`StrictFIFO`). At `t=0s`, a 2-node (`8`-TPU, `30s`) anchor job starts, leaving `24` TPUs (`75%` of cluster) free. At `t=1s`, a 7-node (`28`-TPU, `15s`) blocker arrives. At `t=2s`, six 1-node (`4`-TPU, `15s`) jobs arrive.",
		ExpectedBehavior: "Because `js-blocker-7n` needs `28` TPUs and only `24` are free, `StrictFIFO` keeps `js-blocker-7n` AND all 6 small jobs behind it pending for `29s` while 6 out of 8 cluster nodes sit idle. At `t=30s`, `js-anchor-2n` completes, `js-blocker-7n` + one 1-node job run (`30s–45s`), and the remaining 5 small jobs finish (`45s–60s`).",
		ExpectedMetrics: []string{
			"`Section 5.1 (cq-strict)` & `Section 5.4`: Low utilization **`~49%–58%`** (`25%` during the first `30s` due to HoL blocking, then `100%` for `15s`, then `62.5%` for `15s`).",
			"`Section 5.2 (Wait Time)`: High wait time on the small jobs (`~28s–43s`), `AVG ≈ 34s–37s` (`(0 + 28 + 29 + 5 × 43) / 8 = 34s`). `P50` is interpolated from histogram buckets and reads anywhere in `33s–48s`.",
			"`Section 1 Gauge (kueue_pending_workloads)`: Remains `7` for almost `30s`.",
		},
		MustNotHappen: []string{
			"Small jobs `js-small-*` admitting before `js-blocker-7n` while `queueingStrategy == StrictFIFO`.",
			"Cluster utilization exceeding `65%` in this trace (which would mean out-of-order backfilling occurred despite `StrictFIFO`).",
		},
		Sec51Target:    "~49%–58% (HoL blocked)",
		Sec52Target:    "AVG ~34s–37s (P50 33s–48s, histogram estimate)",
		Sec53Target:    "0 evictions",
		Sec54Target:    "~49%–58%",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	// st07: BestEffortFIFO Backfill (Paired Twin of st06)
	inf, wf, ex = baseClusterInfra(baseInfraOpts{numNodes: 8}), nil, nil
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-be", cqOpts{tpuQuota: 32, cpuQuota: common.IntPtr(128), memGiQuota: common.IntPtr(512), queueingStrategy: "BestEffortFIFO"})))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-be", "cq-be")))
	addJob(&wf, &ex, jobOpts{name: "js-anchor-2n", arrivalSec: 0.0, durationSec: 30.0, lq: "lq-be", cq: "cq-be", numPods: 2})
	addJob(&wf, &ex, jobOpts{name: "js-blocker-7n", arrivalSec: 1.0, durationSec: 15.0, lq: "lq-be", cq: "cq-be", numPods: 7})
	for i := 0; i < 6; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("js-small-%d", i), arrivalSec: 2.0, durationSec: 15.0, lq: "lq-be", cq: "cq-be", numPods: 1})
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st07",
		Slug:             "best-effort-fifo-backfill",
		Category:         "2. Queueing, Backfill & Topology",
		Title:            "BestEffortFIFO Out-of-Order Backfill Eliminating Head-of-Line Blocking (Twin of st06)",
		FeatureFocus:     "Direct A/B twin of `st06` with `queueingStrategy: BestEffortFIFO` proving out-of-order backfill",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st07-best-effort-fifo-backfill",
		SetupSummary:     "Identical 8-node cluster, identical job sizes, and identical arrival timestamps as `st06`, changing ONLY `queueingStrategy` from `StrictFIFO` to `BestEffortFIFO`.",
		ExpectedBehavior: "When `js-blocker-7n` cannot fit at `t=1s`, `BestEffortFIFO` immediately admits all 6 small 1-node jobs (`24` TPUs) at `t=2s` into the 6 free nodes (`100%` cluster fill from `t=2s` to `t=17s`), completes them all before `js-anchor-2n` finishes at `t=30s`, and then runs `js-blocker-7n` from `t=30s` to `t=45s` — cutting total makespan from `60s` (`st06`) down to `45s`.",
		ExpectedMetrics: []string{
			"`Section 5.1` & `Section 5.4`: Higher utilization **`~66%–75%`** (vs `~52%` in `st06`) because total makespan shrinks by `25%` (`45s` vs `60s`) for the exact same total TPU-seconds (`1,020 TPU-s`).",
			"`Section 5.2 (Wait Time)`: Median wait time drops from `33s–48s` (`st06`) to **`< 2.0s`** because 7 of the 8 jobs (`js-anchor-2n` + all 6 `js-small-*`) start immediately upon arrival.",
		},
		MustNotHappen: []string{
			"`P50` wait time matching `st06` (`>20s`) — would mean `BestEffortFIFO` failed to backfill past `js-blocker-7n`.",
		},
		Sec51Target:    "~66%–75% (+16pp over st06)",
		Sec52Target:    "P50 < 2.0s (vs 33s–48s in st06)",
		Sec53Target:    "0 evictions",
		Sec54Target:    "~66%–75%",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	// st08: Single Priority Deep Backlog Staircase Waves
	inf, wf, ex = baseClusterInfra(baseInfraOpts{numNodes: 8}), nil, nil
	inf = append(inf, makeInfraEvent(makePriorityClass("p-standard", 100)))
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-waves", cqOpts{tpuQuota: 32, cpuQuota: common.IntPtr(128), memGiQuota: common.IntPtr(512)})))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-waves", "cq-waves")))
	for i := 0; i < 16; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("js-wave-%02d", i), arrivalSec: 0.0, durationSec: 12.0, lq: "lq-waves", cq: "cq-waves", numPods: 2, prio: "p-standard"})
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st08",
		Slug:             "single-priority-deep-backlog-waves",
		Category:         "2. Queueing, Backfill & Topology",
		Title:            "Deterministic 4-Wave Backlog Wait-Time Staircase (`0s, 12s, 24s, 36s`)",
		FeatureFocus:     "Histogram percentile accuracy (`P50`, `P90`, `P99`, `AVG`) in Section 5.2 across 4 discrete admission waves",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st08-single-priority-deep-backlog-waves",
		SetupSummary:     "8-node (`32`-TPU) cluster. 16 identical 2-node (`8`-TPU, `12s`) workloads with priority `p-standard (100)` submitted simultaneously at `t=0s` (4x cluster capacity).",
		ExpectedBehavior: "Exactly 4 jobs (`32` TPUs) execute per wave across 4 crisp waves: Wave 1 waits `0s`, Wave 2 waits `12s`, Wave 3 waits `24s`, Wave 4 waits `36s`. All 16 complete at `t≈48s`.",
		ExpectedMetrics: []string{
			"`Section 5.1` & `Section 5.4`: `~92%–100%` continuous cluster utilization across all 4 waves.",
			"`Section 5.2 (Wait Time for p-standard)`: Mean wait time `AVG = (0 + 12 + 24 + 36) / 4 ≈ 18s`, `P50 ≈ 18s–24s`, `P90/P99 ≈ 36s`.",
			"`Section 5.3`: `0` evictions.",
		},
		MustNotHappen: []string{
			"More than 4 workloads (`>32` TPUs) running concurrently at any instant.",
			"`Section 5.2 AVG` deviating dramatically from `~18s` (within Prometheus histogram bucket interpolation bounds).",
		},
		Sec51Target:    "92%–100%",
		Sec52Target:    "AVG ~18s, P90 ~36s",
		Sec53Target:    "0 evictions",
		Sec54Target:    "91%–99%",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	// st09: Multi-Priority Non-Preemptive Queue Ordering
	inf = baseClusterInfra(baseInfraOpts{
		numNodes: 8,
		priorityClasses: []prioPair{
			{"p-low", 50}, {"p-normal", 200}, {"p-high", 500}, {"p-critical", 1000},
		},
	})
	wf, ex = nil, nil
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-prio-order", cqOpts{tpuQuota: 32, cpuQuota: common.IntPtr(128), memGiQuota: common.IntPtr(512), withinCQ: "Never"})))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-prio-order", "cq-prio-order")))
	for i := 0; i < 4; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("js-init-%d", i), arrivalSec: 0.0, durationSec: 15.0, lq: "lq-prio-order", cq: "cq-prio-order", numPods: 2, prio: "p-low"})
	}
	for i := 0; i < 4; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("js-q-low-%d", i), arrivalSec: 2.0, durationSec: 12.0, lq: "lq-prio-order", cq: "cq-prio-order", numPods: 2, prio: "p-low"})
	}
	for i := 0; i < 4; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("js-q-high-%d", i), arrivalSec: 3.0, durationSec: 12.0, lq: "lq-prio-order", cq: "cq-prio-order", numPods: 2, prio: "p-high"})
	}
	for i := 0; i < 4; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("js-q-crit-%d", i), arrivalSec: 4.0, durationSec: 12.0, lq: "lq-prio-order", cq: "cq-prio-order", numPods: 2, prio: "p-critical"})
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st09",
		Slug:             "multi-priority-non-preemptive-ordering",
		Category:         "2. Queueing, Backfill & Topology",
		Title:            "Multi-Priority Queue Reordering Without Preemption (`withinClusterQueue: Never`)",
		FeatureFocus:     "Per-priority wait-time breakdown in `Section 5.2` when `withinClusterQueue: Never`",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st09-multi-priority-non-preemptive-ordering",
		SetupSummary:     "8-node (`32`-TPU) cluster, `withinClusterQueue: Never`. Initial wave of 4 `p-low (50)` jobs (`15s`) occupies `32/32` TPUs at `t=0s`. While full, 4 `p-low (50)` arrive at `t=2s`, 4 `p-high (500)` arrive at `t=3s`, and 4 `p-critical (1000)` arrive at `t=4s`.",
		ExpectedBehavior: "Zero running `t=0` jobs are preempted (`withinClusterQueue: Never`). When the initial wave finishes at `t=15s`, `p-critical (1000)` jumps ahead of `p-high` and `p-low` (`wait ≈ 11s`), followed by `p-high (500)` at `t=27s` (`wait ≈ 24s`), and finally the queued `p-low (50)` jobs at `t=39s` (`wait ≈ 37s`).",
		ExpectedMetrics: []string{
			"`Section 5.2 (Wait Time per Priority)`: Strict monotonic ordering: **`Wait(p-critical) ≈ 11s < Wait(p-high) ≈ 24s`**, and queued `p-low` finishes last (`AVG(p-low) ≈ 18.5s` across 4 immediate + 4 `~37s` queued jobs).",
			"`Section 5.3 (Evictions)`: Strictly **`0`** (non-preemptive queue reordering only).",
			"`Section 5.4 (Effective Saturation)`: **`~92%–99%`** (100% uninterrupted execution across all 4 waves, zero wasted work).",
		},
		MustNotHappen: []string{
			"Any eviction (`Section 5.3 > 0`) when `withinClusterQueue == Never`.",
			"Queued `p-low` jobs admitting ahead of `p-critical` or `p-high` after `t=15s`.",
		},
		Sec51Target:    "93%–100%",
		Sec52Target:    "Wait(p-critical)<Wait(p-high)<Wait(p-low,queued)",
		Sec53Target:    "0 evictions",
		Sec54Target:    "92%–99%",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	// st10: TAS Sub-Slice & Cube Topology Packing
	inf = baseClusterInfra(baseInfraOpts{numNodes: 16, tpuPerNode: common.IntPtr(4), cpuPerNode: 32, memGiPerNode: 128, withTopology: true})
	wf, ex = nil, nil
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-tas", cqOpts{tpuQuota: 64, cpuQuota: common.IntPtr(512), memGiQuota: common.IntPtr(2048)})))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-tas", "cq-tas")))
	addJob(&wf, &ex, jobOpts{name: "js-tas-8n", arrivalSec: 0.0, durationSec: 35.0, lq: "lq-tas", cq: "cq-tas", numPods: 8, tasLevel: "cloud.google.com/gke-tpu-partition-2x4x4-id"})
	addJob(&wf, &ex, jobOpts{name: "js-tas-4n", arrivalSec: 0.0, durationSec: 35.0, lq: "lq-tas", cq: "cq-tas", numPods: 4, tasLevel: "cloud.google.com/gke-tpu-partition-2x2x4-id"})
	addJob(&wf, &ex, jobOpts{name: "js-tas-2n", arrivalSec: 0.0, durationSec: 35.0, lq: "lq-tas", cq: "cq-tas", numPods: 2, tasLevel: "cloud.google.com/gke-tpu-partition-2x2x2-id"})
	addJob(&wf, &ex, jobOpts{name: "js-tas-1n-a", arrivalSec: 0.0, durationSec: 35.0, lq: "lq-tas", cq: "cq-tas", numPods: 1, tasLevel: "cloud.google.com/gke-tpu-partition-2x2x1-id"})
	addJob(&wf, &ex, jobOpts{name: "js-tas-1n-b", arrivalSec: 0.0, durationSec: 35.0, lq: "lq-tas", cq: "cq-tas", numPods: 1, tasLevel: "cloud.google.com/gke-tpu-partition-2x2x1-id"})
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st10",
		Slug:             "tas-subslice-and-cube-packing",
		Category:         "2. Queueing, Backfill & Topology",
		Title:            "7-Level Topology-Aware Scheduling (TAS) Exact Binary Tree Cube Packing",
		FeatureFocus:     "Kueue `Topology` + `ResourceFlavor.spec.topologyName` + `kueue.x-k8s.io/podset-required-topology` packing `8+4+2+1+1 = 16` nodes",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st10-tas-subslice-and-cube-packing",
		SetupSummary:     "16-node (`64`-TPU) v7x cube with full 7-level hierarchy (`block -> 4x4x4 -> 2x4x4 -> 2x2x4 -> 2x2x2 -> 2x2x1 -> hostname`). 5 workloads submitted at `t=0s` whose binary partition sizes sum to `8 + 4 + 2 + 1 + 1 = 16` nodes (`64/64` TPUs).",
		ExpectedBehavior: "Kueue TAS assigns each JobSet to a non-overlapping aligned sub-tree (`p244-0`, `p224-2`, `p222-6`, `p221-14`, `p221-15`) on the very first scheduling cycle with zero fragmentation.",
		ExpectedMetrics: []string{
			"`Execution Summary`: `Workflows Submitted: 5/5`, `Workloads Status: ... finished=5`, `KWOK Pods Status: ... succeeded=16, pending=0`.",
			"`Section 5.1` & `Section 5.4`: **`93%–100%`** (`64/64` TPUs packed across all 16 nodes).",
			"`Section 5.2`: `< 1.5s` (all 5 TAS shapes admit simultaneously).",
		},
		MustNotHappen: []string{
			"Misaligned 1-node or 2-node placement splintering the `2x4x4` or `2x2x4` domain and forcing `js-tas-8n` to wait (`Wait > 5s`).",
			"Pods stuck in `Pending` due to missing node topology labels.",
		},
		Sec51Target:    "93%–100% (64/64 TPUs)",
		Sec52Target:    "< 1.5s",
		Sec53Target:    "0 evictions",
		Sec54Target:    "92%–100%",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	// =========================================================================
	// CATEGORY 3 (st11 - st15): Intra-ClusterQueue Preemption Matrix
	// =========================================================================

	// st11: Preemption Disabled Control (withinClusterQueue: Never)
	inf = baseClusterInfra(baseInfraOpts{numNodes: 8, priorityClasses: []prioPair{{"p-low", 100}, {"p-high", 1000}}})
	wf, ex = nil, nil
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-no-preempt", cqOpts{tpuQuota: 32, cpuQuota: common.IntPtr(128), memGiQuota: common.IntPtr(512), withinCQ: "Never"})))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-no-preempt", "cq-no-preempt")))
	for i := 0; i < 8; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("js-low-%d", i), arrivalSec: 0.0, durationSec: 30.0, lq: "lq-no-preempt", cq: "cq-no-preempt", prio: "p-low"})
	}
	for i := 0; i < 4; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("js-high-%d", i), arrivalSec: 8.0, durationSec: 20.0, lq: "lq-no-preempt", cq: "cq-no-preempt", prio: "p-high"})
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st11",
		Slug:             "preempt-within-cq-never",
		Category:         "3. Intra-CQ Preemption Matrix",
		Title:            "Intra-CQ Preemption Disabled Control (`withinClusterQueue: Never`)",
		FeatureFocus:     "Baseline control for `st12`: high-priority arrivals wait patiently without preempting running low-priority jobs",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st11-preempt-within-cq-never",
		SetupSummary:     "8-node (`32`-TPU) cluster, `withinClusterQueue: Never`. 8 `p-low (100)` jobs (`30s`) fill all `32` TPUs at `t=0s`. 4 `p-high (1000)` jobs (`20s`) arrive at `t=8s`.",
		ExpectedBehavior: "All 8 `p-low` jobs run uninterrupted from `0s` to `30s`. All 4 `p-high` jobs wait `22s` (`t=8s -> t=30s`), then run from `30s` to `50s`. Zero work is lost.",
		ExpectedMetrics: []string{
			"`Section 5.2 (Wait Time)`: `p-low` waits `~0s`, while `p-high` waits **`~22s`** (intentional non-preemptive wait).",
			"`Section 5.3 (Evictions)`: Strictly **`0`**.",
			"`Section 5.4 (Effective Saturation)`: All 12 jobs complete (`1,280 TPU-s` over `50s × 32 = 1,600 TPU-s`) → **`EFFECTIVE SAT ≈ 77%–82%`** with `Excluded (preempted/reclaimed/failed): 0 [0 pods]`.",
		},
		MustNotHappen: []string{
			"Any eviction (`Section 5.3 > 0`) when `withinClusterQueue: Never`.",
		},
		Sec51Target:    "~77%–82% (1,280/1,600 TPU-s)",
		Sec52Target:    "p-high wait ~22s",
		Sec53Target:    "0 evictions",
		Sec54Target:    "~77%–82% (Excluded: 0)",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	// st12: Intra-CQ Preemption Enabled (withinClusterQueue: LowerPriority — Twin of st11)
	inf = baseClusterInfra(baseInfraOpts{numNodes: 8, priorityClasses: []prioPair{{"p-low", 100}, {"p-high", 1000}}})
	wf, ex = nil, nil
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-preempt", cqOpts{tpuQuota: 32, cpuQuota: common.IntPtr(128), memGiQuota: common.IntPtr(512), withinCQ: "LowerPriority"})))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-preempt", "cq-preempt")))
	for i := 0; i < 8; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("js-low-%d", i), arrivalSec: 0.0, durationSec: 30.0, lq: "lq-preempt", cq: "cq-preempt", prio: "p-low"})
	}
	for i := 0; i < 4; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("js-high-%d", i), arrivalSec: 8.0, durationSec: 20.0, lq: "lq-preempt", cq: "cq-preempt", prio: "p-high"})
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st12",
		Slug:             "preempt-within-cq-lower-priority",
		Category:         "3. Intra-CQ Preemption Matrix",
		Title:            "Immediate Intra-CQ Preemption (`withinClusterQueue: LowerPriority` — Twin of st11)",
		FeatureFocus:     "Direct A/B twin of `st11` enabling `withinClusterQueue: LowerPriority`: verifies eviction counters, `p-high` near-zero wait, and requeued completion",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st12-preempt-within-cq-lower-priority",
		SetupSummary:     "Identical 8-node cluster and identical 12 workloads as `st11`, changing ONLY `withinClusterQueue` from `Never` to `LowerPriority`.",
		ExpectedBehavior: "At `t=8s`, arrival of the 4 `p-high (1000)` jobs immediately preempts 4 of the 8 running `p-low (100)` jobs (`kueue_evicted_workloads_total` increments by `4`). The 4 `p-high` jobs start immediately (`wait < 2s`), finish at `t=28s`, and the 4 preempted `p-low` jobs are automatically re-admitted and run to completion.",
		ExpectedMetrics: []string{
			"`Section 2 Counter (kueue_evicted_workloads_total)`: **`4`** evictions with `reason='Preempted'`.",
			"`Section 3 Histogram (kueue_pods_ready_to_evicted_time_seconds)`: `P50 ≈ 8s` (evicted `8s` after starting at `t=0s`).",
			"`Section 5.2 (Wait Time)`: `p-high` wait drops from `~22s` (`st11`) down to **`< 2.0s`**.",
			"`Section 5.3 (Total Evictions and Reclaims)`: `Total Evictions = 4`, `Unique workloads evicted once = 4` (no thrashing).",
			"`Section 5.4`: **`~62%–69%`**. The 4 preempted `p-low` jobs restart their full `30s` at `t=28s`, so the makespan is `58s` and the ceiling is `1,280 / (32 × 58) = 69.0%`.",
		},
		MustNotHappen: []string{
			"`Section 5.3 Total Evictions == 0` (would mean intra-CQ preemption failed to trigger).",
			"`p-high` waiting `> 5s` while `p-low` jobs occupy the queue.",
			"`Total Evictions > 6` (would indicate spurious extra evictions beyond the 4 required slots).",
		},
		Sec51Target:    "~70%–80% (75.9% theoretical incl. the 4 aborted 8s runs)",
		Sec52Target:    "p-high wait < 2.0s",
		Sec53Target:    "4 evictions (4 unique)",
		Sec54Target:    "~62%–69% (69.0% theoretical: 1,280 / 1,856 TPU-s after requeue)",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	// st13: Equal-Priority Preemption (withinClusterQueue: LowerOrNewerEqualPriority)
	inf = baseClusterInfra(baseInfraOpts{numNodes: 8, priorityClasses: []prioPair{{"p-equal", 500}}})
	wf, ex = nil, nil
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-equal-preempt", cqOpts{tpuQuota: 32, cpuQuota: common.IntPtr(128), memGiQuota: common.IntPtr(512), withinCQ: "LowerOrNewerEqualPriority"})))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-equal-preempt", "cq-equal-preempt")))
	for i := 0; i < 5; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("js-eq-init-%d", i), arrivalSec: 0.0, durationSec: 30.0, lq: "lq-equal-preempt", cq: "cq-equal-preempt", prio: "p-equal"})
	}
	addJob(&wf, &ex, jobOpts{name: "js-eq-short-0", arrivalSec: 0.0, durationSec: 12.0, lq: "lq-equal-preempt", cq: "cq-equal-preempt", prio: "p-equal"})
	addJob(&wf, &ex, jobOpts{name: "js-eq-older-big-0", arrivalSec: 2.0, durationSec: 20.0, lq: "lq-equal-preempt", cq: "cq-equal-preempt", numPods: 3, prio: "p-equal"})
	for i := 0; i < 2; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("js-eq-newer-%d", i), arrivalSec: 5.0, durationSec: 30.0, lq: "lq-equal-preempt", cq: "cq-equal-preempt", prio: "p-equal"})
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st13",
		Slug:             "preempt-within-cq-lower-or-newer-equal",
		Category:         "3. Intra-CQ Preemption Matrix",
		Title:            "Equal-Priority Timestamp Semantics (`withinClusterQueue: LowerOrNewerEqualPriority`)",
		FeatureFocus:     "Verifies `LowerOrNewerEqualPriority` protects older `t=0s` incumbents while allowing an older `t=2s` waiting job to preempt newer `t=5s` equal-priority backfills without ping-pong loops",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st13-preempt-within-cq-lower-or-newer-equal",
		SetupSummary:     "8-node (`32`-TPU) cluster, `queueingStrategy: BestEffortFIFO`, `withinClusterQueue: LowerOrNewerEqualPriority`, single priority class `p-equal (500)`. 6 older `1-pod` jobs start at `t=0s` (`24/32` TPUs, one finishing at `t=12s`); 1 `3-pod` (`12`-TPU) job arrives at `t=2s` (blocked behind `t=0s` incumbents); 2 newer `1-pod` jobs arrive at `t=5s` and backfill to `32/32` TPUs until `t=12s`, when the older `t=2s` job preempts the newer `t=5s` jobs.",
		ExpectedBehavior: "`t=0s` older incumbents are protected at `t=2s`; `t=5s` newer jobs backfill the `8` free TPUs (`t=5s..12s`); at `t=12s` the older `t=2s` job preempts the 2 newer `t=5s` jobs (`InClusterQueue = 2` evictions) with zero counter-preemption ping-pong loop, and all `9/9` jobs complete cleanly.",
		ExpectedMetrics: []string{
			"`Section 5.3 (Evictions)`: **`2`** (`InClusterQueue = 2` evictions of the newer `t=5s` jobs by the older `t=2s` job; `0` evictions of `t=0s` incumbents; `0` ping-pong re-evictions).",
			"`Section 5.4 (Effective Saturation)`: **`~54%–59%`** with `100%` (`9/9`) job completion. The 2 preempted `t=5s` jobs restart their full `30s` at `t=30s`, so the makespan is `60s` and the ceiling is `1,128 / (32 × 60) = 58.8%`.",
		},
		MustNotHappen: []string{
			"Ping-pong preemption loop (`Total Evictions >> 4`) between equal-priority workloads.",
			"Preemption of any older `t=0s` incumbent by a newer equal-priority arrival.",
		},
		Sec51Target:    "~55%–68% (61.7% theoretical incl. the 2 aborted 7s runs)",
		Sec52Target:    "Older 12-TPU job waits ~10s",
		Sec53Target:    "2 evictions (InClusterQueue, newer-equal)",
		Sec54Target:    "~54%–59% (58.8% theoretical: 1,128 / 1,920 TPU-s)",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	// st14: 4-Tier Cascading Multi-Priority Preemption Chain
	inf = baseClusterInfra(baseInfraOpts{
		numNodes: 8,
		priorityClasses: []prioPair{
			{"tier-1", 100}, {"tier-2", 300}, {"tier-3", 600}, {"tier-4", 1000},
		},
	})
	wf, ex = nil, nil
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-cascade", cqOpts{tpuQuota: 32, cpuQuota: common.IntPtr(128), memGiQuota: common.IntPtr(512), withinCQ: "LowerPriority"})))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-cascade", "cq-cascade")))
	for i := 0; i < 4; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("js-t1-%d", i), arrivalSec: 0.0, durationSec: 35.0, lq: "lq-cascade", cq: "cq-cascade", numPods: 2, prio: "tier-1"})
	}
	for i := 0; i < 4; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("js-t2-%d", i), arrivalSec: 7.0, durationSec: 35.0, lq: "lq-cascade", cq: "cq-cascade", numPods: 2, prio: "tier-2"})
	}
	for i := 0; i < 4; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("js-t3-%d", i), arrivalSec: 14.0, durationSec: 35.0, lq: "lq-cascade", cq: "cq-cascade", numPods: 2, prio: "tier-3"})
	}
	for i := 0; i < 4; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("js-t4-%d", i), arrivalSec: 21.0, durationSec: 18.0, lq: "lq-cascade", cq: "cq-cascade", numPods: 2, prio: "tier-4"})
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st14",
		Slug:             "multi-tier-cascading-preemption",
		Category:         "3. Intra-CQ Preemption Matrix",
		Title:            "4-Tier Cascading Preemption Chain (`tier-1 -> tier-2 -> tier-3 -> tier-4`)",
		FeatureFocus:     "Multi-wave cascading preemptions (`12` total evictions across 3 distinct priority transitions) and time-to-eviction histogram accuracy",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st14-multi-tier-cascading-preemption --duration 42s",
		SetupSummary:     "8-node (`32`-TPU) cluster, `withinClusterQueue: LowerPriority`. Four 4-job (`32`-TPU) waves arrive every `7s` with strictly ascending priority: `tier-1 (100)` at `t=0s`, `tier-2 (300)` at `t=7s`, `tier-3 (600)` at `t=14s`, `tier-4 (1000)` at `t=21s` (`18s` duration), evaluated over `--duration 42s`.",
		ExpectedBehavior: "`tier-1` runs `0s–7s` and gets evicted by `tier-2`; `tier-2` runs `7s–14s` and gets evicted by `tier-3`; `tier-3` runs `14s–21s` and gets evicted by `tier-4`; `tier-4` runs `21s–39s` to full completion.",
		ExpectedMetrics: []string{
			"`Section 5.3 (Total Evictions)`: **`~12` evictions** across `tier-1` (`4`), `tier-2` (`4`), and `tier-3` (`4`).",
			"`Section 3 Histogram (kueue_pods_ready_to_evicted_time_seconds)`: Tightly clustered around **`~7s`** (every preempted tier ran for `7s` before the next tier arrived).",
			"`Section 5.2`: `tier-4 (1000)` wait time `< 2.0s`.",
			"`Section 5.4`: Only `tier-4` (plus whichever `tier-3` jobs re-admit at `t=39s–42s` and remain active at `t=42s`) contributes to `EFFECTIVE SAT` (`~44%–54%`), while the `21s` (`0s–21s`) of preempted `tier-1/2/3` compute is accurately excluded as wasted badput.",
		},
		MustNotHappen: []string{
			"`Section 5.4 EFFECTIVE SAT` reporting `95%–100%` (which would mean crediting the aborted `0s–21s` runs of `tier-1`, `tier-2`, and `tier-3` that were killed before completing).",
		},
		Sec51Target:    "90%–99% (cluster busy all run)",
		Sec52Target:    "tier-4 wait < 2.0s",
		Sec53Target:    "~12 evictions (3 cascades x 4)",
		Sec54Target:    "~44%–54% (only tier-4 + active t=42s)",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	// st15: Adversarial Late-Preemption "Badput" Collapse Stress Test
	inf = baseClusterInfra(baseInfraOpts{numNodes: 8, priorityClasses: []prioPair{{"p-batch", 100}, {"p-urgent", 1000}}})
	wf, ex = nil, nil
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-badput", cqOpts{tpuQuota: 32, cpuQuota: common.IntPtr(128), memGiQuota: common.IntPtr(512), withinCQ: "LowerPriority"})))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-badput", "cq-badput")))
	for i := 0; i < 8; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("js-victim-%d", i), arrivalSec: 0.0, durationSec: 30.0, lq: "lq-badput", cq: "cq-badput", prio: "p-batch"})
	}
	for i := 0; i < 8; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("js-preemptor-%d", i), arrivalSec: 26.0, durationSec: 14.0, lq: "lq-badput", cq: "cq-badput", prio: "p-urgent"})
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st15",
		Slug:             "preemption-badput-collapse-stress",
		Category:         "3. Intra-CQ Preemption Matrix",
		Title:            "Adversarial Late-Preemption Goodput Collapse (`Sec 5.1 ≈ 98%` vs `Sec 5.4 ≈ 35%`)",
		FeatureFocus:     "Stress-tests the gap between raw quota occupancy (`Sec 5.1`) and uninterrupted effective saturation (`Sec 5.4`)",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st15-preemption-badput-collapse-stress --duration 41s",
		SetupSummary:     "8-node (`32`-TPU) cluster, `withinClusterQueue: LowerPriority`. 8 `p-batch (100)` jobs (`30s` duration) occupy `100%` of the cluster from `t=0s` to `t=26s` (`87%` done), when 8 `p-urgent (1000)` jobs (`14s` duration) arrive at `t=26s`, preempt ALL 8 batch jobs, and finish at `t=40s` (window cut at `--duration 41s`).",
		ExpectedBehavior: "For `26s` out of `41s` (`63%` of wall-clock time), the cluster runs work that is killed right before completion. Only the 8 `p-urgent` jobs (`14s / 41s ≈ 34%` of wall-clock time) complete uninterrupted.",
		ExpectedMetrics: []string{
			"`Section 5.1 (cq-badput)`: **`AVG ≈ 93%–99%`** (Kueue quota was allocated nearly 100% of the time).",
			"`Section 5.3 (Evictions)`: **`8`** evictions.",
			"`Section 5.4 (Effective Saturation)`: **`EFFECTIVE SAT ≈ 32%–40%`** (`448 / 1,312 TPU-s`), creating an intentional **`~55–60 percentage-point` gap** below `Section 5.1` that flags severe preemption badput.",
		},
		MustNotHappen: []string{
			"`Section 5.4` exceeding `45%` when evaluated with `--duration 41s` (would mean evicted workloads leaked into completed/active goodput).",
		},
		Sec51Target:    "93%–99% (raw occupancy)",
		Sec52Target:    "p-urgent wait < 1.5s",
		Sec53Target:    "8 evictions",
		Sec54Target:    "~32%–40% (~60pp badput gap)",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	return scenarios
}
