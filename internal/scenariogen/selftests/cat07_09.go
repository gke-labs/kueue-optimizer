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

func buildCat07To09Scenarios() []*ScenarioSpec {
	var scenarios []*ScenarioSpec

	// =========================================================================
	// CATEGORY 7 (st31 - st35): Initial t0 Workloads — Handling & Accounting
	// =========================================================================

	// st31: Pre-Admitted t0 Kueue Workloads Blocking New Arrivals + Offset Jump
	inf := baseClusterInfra(baseInfraOpts{numNodes: 8})
	var wf, ex []common.OrderedObj
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-t0-cap", cqOpts{tpuQuota: 32, cpuQuota: common.IntPtr(128), memGiQuota: common.IntPtr(512)})))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-t0-cap", "cq-t0-cap")))
	for i := 0; i < 8; i++ {
		addT0Job(&inf, &wf, &ex, t0JobOpts{
			name: fmt.Sprintf("init-js-%02d", i), remainingSec: 26.0, lq: "lq-t0-cap", cq: "cq-t0-cap",
			nodeNames: []string{fmt.Sprintf("st-node-%02d", i)},
		})
	}
	for i := 0; i < 4; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("arr-js-%02d", i), arrivalSec: 6.0, durationSec: 20.0, lq: "lq-t0-cap", cq: "cq-t0-cap"})
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st31",
		Slug:             "t0-admitted-quota-blocking-arrivals",
		Category:         "7. Initial t0 Workloads — Handling & Accounting",
		Title:            "Pre-Admitted `t0` Kueue `PodGroup` Workloads Holding Quota & Blocking New Arrivals",
		FeatureFocus:     "Bootstraps 8 `t0`-admitted `PodGroup` `Workload`s (`32/32` TPUs) before CQ activation, jumps `+6s` to first arrival (`remaining = 20s`), and blocks 4 arriving jobs in Kueue until `t0` quota frees",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st31-t0-admitted-quota-blocking-arrivals",
		SetupSummary:     "8-node (`32`-TPU) cluster, `cq-t0-cap` (`32` TPUs). At `t=0s`, 8 `Admitted` `JobSet`s (`init-js-00..07`, `deletionTime = 26s`) occupy all 8 nodes (`32/32` TPUs). At `t=6s`, 4 `NotAdmitted` `JobSet`s (`arr-js-00..03`, `16` TPUs, `20s`) arrive.",
		ExpectedBehavior: "`kueue-optimizer testrunner` jumps `+6s` to `t=6s` (adjusting `init-js-*` remaining runtime to `26 - 6 = 20s`), bootstraps all 8 as pre-admitted `PodGroup` `Workload`s (`Initial Kueue Workloads: 8 PodGroup(s) (8 pod(s))`, `Initial Infra Pods: 0`), and activates `cq-t0-cap` at `32/32` TPUs. All 4 `arr-js-*` arrivals are held `Pending` in Kueue for `~20s` (never admitted prematurely onto full nodes), then run from `wall=20s` to `wall=40s`.",
		ExpectedMetrics: []string{
			"`Execution Summary`: `Initial Kueue Workloads: 8 PodGroup(s) (8 pod(s))`, `Initial Infra Pods: 0`, `Workflows Submitted: 4/4`, `Workloads Status: ... finished=12`, `KWOK Pods Status: ... succeeded=12, pending=0, failed=0`.",
			"`Section 5.1 (cq-t0-cap)`: `AVG ≈ 70%–78%` (`32/32 = 100%` during `0s–20s`, `16/32 = 50%` during `20s–40s`, theoretical mean `75.0%`).",
			"`Section 5.2 (Wait Time)`: `AVG ≈ 17s–21s` across the 4 arriving workloads (proving `t0` `PodGroup`s genuinely held `32/32` CQ quota).",
			"`Section 5.3 (Evictions)`: `0`.",
			"`Section 5.4 (Effective Saturation)`: `Qualifying Workloads: 12 (completed=12 [12 pods])` with `Initial Infra Pods` absent (`0`) and **`EFFECTIVE SAT ≈ 70%–77%`** (`960 / 1,280 TPU-s = 75.0%`).",
		},
		MustNotHappen: []string{
			"`Section 5.2 AVG < 3s` (the pre-Option-1 bug where `t0` pods went to `infra-pods` with zero `Workload`s, letting Kueue admit `arr-js-*` at `wall=0s` into node scheduling collisions).",
			"`Initial Infra Pods > 0` when all 8 `t0` pods belong to Kueue-admitted workloads.",
		},
		Sec51Target:    "~70%–78% (100% w1, 50% w2)",
		Sec52Target:    "AVG ~18s–20s (blocked by t0 quota)",
		Sec53Target:    "0 evictions",
		Sec54Target:    "~70%–77% (12 completed workloads)",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	// st32: Mixed t0 Kueue PodGroup Workloads + t0 Non-Kueue infra-pods Separation
	inf, wf, ex = baseClusterInfra(baseInfraOpts{numNodes: 8}), nil, nil
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-hybrid", cqOpts{tpuQuota: 24, cpuQuota: common.IntPtr(96), memGiQuota: common.IntPtr(384)})))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-hybrid", "cq-hybrid")))
	for i := 0; i < 2; i++ {
		inf = append(inf, makeInitialPodEvents(initialPodOpts{
			podName:      fmt.Sprintf("sys-daemon-%d", i),
			nodeName:     fmt.Sprintf("st-node-%02d", i),
			remainingSec: common.Float64Ptr(28.0),
			tpuReq:       common.IntPtr(4),
		})...)
	}
	for i := 0; i < 4; i++ {
		addT0Job(&inf, &wf, &ex, t0JobOpts{
			name: fmt.Sprintf("init-kueue-%d", i), remainingSec: 28.0, lq: "lq-hybrid", cq: "cq-hybrid",
			nodeNames: []string{fmt.Sprintf("st-node-%02d", i+2)},
		})
	}
	for i := 0; i < 2; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("arr-kueue-%d", i), arrivalSec: 0.0, durationSec: 30.0, lq: "lq-hybrid", cq: "cq-hybrid"})
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st32",
		Slug:             "t0-mixed-kueue-workloads-and-infra-pods",
		Category:         "7. Initial t0 Workloads — Handling & Accounting",
		Title:            "Hybrid `t0` Partitioning: 4 Pre-Admitted Kueue `PodGroup`s + 2 Non-Kueue `infra-pods` + 2 New Arrivals",
		FeatureFocus:     "Simultaneous separation of Class 1 `t0` Kueue `PodGroup`s (`16` TPUs in `cq-hybrid`) and Class 2 `infra-pods` (`8` TPUs excluded from Kueue) alongside `8` TPUs of `t=0s` arrivals",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st32-t0-mixed-kueue-workloads-and-infra-pods",
		SetupSummary:     "8-node (`32`-TPU) cluster. At `t0`: `st-node-00..01` run 2 unmanaged `sys-daemon-*` pods (`8` TPUs, no `workloadName`); `st-node-02..05` run 4 `Admitted` `init-kueue-*` `JobSet`s (`16` TPUs in `cq-hybrid`, `nominalQuota = 24` TPUs). At `t=0s`, 2 `NotAdmitted` `arr-kueue-*` `JobSet`s (`8` TPUs, `30s`) arrive.",
		ExpectedBehavior: "`sys-daemon-0..1` are isolated in `infra-pods` (`0` CQ quota impact); `init-kueue-0..3` become pre-admitted `PodGroup` `Workload`s consuming `16/24` TPUs of `cq-hybrid`; `arr-kueue-0..1` admit immediately (`16 + 8 = 24/24` CQ TPUs) onto free `st-node-06..07` (`32/32` physical TPUs packed cleanly).",
		ExpectedMetrics: []string{
			"`Execution Summary`: `Initial Kueue Workloads: 4 PodGroup(s) (4 pod(s))`, `Initial Infra Pods: 2`, `Workflows Submitted: 2/2`, `KWOK Pods Status: ... succeeded=8`.",
			"`Section 5.1 (cq-hybrid)`: **`~92%–100%`** (`24 / 24` CQ TPUs).",
			"`Section 5.4 (Effective Saturation)`: `Qualifying Workloads: 6 (completed=6 [6 pods])` + `Initial Infra Pods: 2 (completed=2, active_at_end=0)` → **`EFFECTIVE SAT ≈ 90%–98%`** (`32 / 32` cluster TPUs).",
		},
		MustNotHappen: []string{
			"`sys-daemon-*` consuming `cq-hybrid` quota (which would push demand to `32 > 24` and block `arr-kueue-*`).",
			"`init-kueue-*` leaking into `infra-pods` (which would drop `cq-hybrid` `Sec 5.1` from `100%` to `33.3%`).",
		},
		Sec51Target:    "~92%–100% (24/24 CQ TPUs)",
		Sec52Target:    "< 1.5s",
		Sec53Target:    "0 evictions",
		Sec54Target:    "~90%–98% (6 Kueue + 2 infra = 32/32 TPUs)",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	// st33: Legacy Unlinked Hashed Pods (Tier 3) + Missing-Pod Synthesis (Tier 4)
	inf, wf, ex = baseClusterInfra(baseInfraOpts{numNodes: 8}), nil, nil
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-legacy", cqOpts{tpuQuota: 32, cpuQuota: common.IntPtr(128), memGiQuota: common.IntPtr(512)})))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-legacy", "cq-legacy")))
	for i := 0; i < 4; i++ {
		hJsName := fmt.Sprintf("h-%032x", i+1)
		hPodPrefix := fmt.Sprintf("h-pod%028x", i+1)
		addT0Job(&inf, &wf, &ex, t0JobOpts{
			name: hJsName, remainingSec: 28.0, lq: "lq-legacy", cq: "cq-legacy",
			nodeNames: []string{fmt.Sprintf("st-node-%02d", i)}, podMode: "unlinked", podNamePrefix: hPodPrefix,
		})
	}
	for i := 0; i < 2; i++ {
		addT0Job(&inf, &wf, &ex, t0JobOpts{
			name: fmt.Sprintf("init-synth-%d", i), remainingSec: 28.0, lq: "lq-legacy", cq: "cq-legacy", podMode: "none",
		})
	}
	for i := 0; i < 2; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("arr-legacy-%d", i), arrivalSec: 0.0, durationSec: 30.0, lq: "lq-legacy", cq: "cq-legacy"})
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st33",
		Slug:             "t0-legacy-unlinked-and-synthesized-pods",
		Category:         "7. Initial t0 Workloads — Handling & Accounting",
		Title:            "Legacy Unlinked Hashed `t0` Pods (Tier 3) & Synthetic Missing-Pod Placement (Tier 4)",
		FeatureFocus:     "Backward-compatible Tier 3 resource-profile matching for `--hash-names` traces without `workloadName` + Tier 4 automatic pod synthesis when `infra.json` omits `t0` pod events",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st33-t0-legacy-unlinked-and-synthesized-pods",
		SetupSummary:     "8-node (`32`-TPU) cluster, `cq-legacy` (`32` TPUs). At `t0`: 4 hashed `Admitted` `JobSet`s (`h-000...01..04`) accompany 4 unlinked hashed `Pod` events on `st-node-00..03` (`pod_mode='unlinked'`), plus 2 `Admitted` `JobSet`s (`init-synth-0..1`) with zero `Pod` events in `infra.json` (`pod_mode='none'`). 2 `NotAdmitted` arrivals (`arr-legacy-0..1`, `30s`) submit at `t=0s`.",
		ExpectedBehavior: "Tier 3 claims all 4 unlinked hashed pods into `PodGroup` `Workload`s (`Initial Infra Pods: 0`), Tier 4 synthesizes 2 non-colliding pods onto `st-node-04..05`, and `arr-legacy-0..1` schedule onto `st-node-06..07` (`32/32` TPUs).",
		ExpectedMetrics: []string{
			"`Execution Summary`: `Initial Kueue Workloads: 6 PodGroup(s) (6 pod(s))`, `Initial Infra Pods: 0`, `Workflows Submitted: 2/2`, `KWOK Pods Status: ... succeeded=8, failed=0`.",
			"`Section 5.1 (cq-legacy)`: **`~90%–100%`** (`32/32` TPUs).",
			"`Section 5.4 (Effective Saturation)`: `Qualifying Workloads: 8 (completed=8 [8 pods])`, **`EFFECTIVE SAT ≈ 88%–98%`**.",
		},
		MustNotHappen: []string{
			"Unlinked hashed pods falling through to `Initial Infra Pods: 4` when matching `Admitted` `workflows.json` candidates exist.",
			"Tier 4 synthetic pods colliding onto `st-node-00..03` (already full with `4` TPUs each).",
		},
		Sec51Target:    "~90%–100% (32/32 TPUs)",
		Sec52Target:    "< 1.5s",
		Sec53Target:    "0 evictions",
		Sec54Target:    "~88%–98% (8 Kueue workloads, 0 infra)",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	// st34: Multi-Role Heterogeneous t0 PodGroup (CPU Coordinator + 4 TPU Workers)
	inf, wf, ex = baseClusterInfra(baseInfraOpts{numNodes: 8}), nil, nil
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-t0-mrole", cqOpts{tpuQuota: 32, cpuQuota: common.IntPtr(128), memGiQuota: common.IntPtr(512)})))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-t0-mrole", "cq-t0-mrole")))
	for i := 0; i < 2; i++ {
		wNodes := make([]string, 4)
		for k := 0; k < 4; k++ {
			wNodes[k] = fmt.Sprintf("st-node-%02d", 4*i+k)
		}
		addT0Job(&inf, &wf, &ex, t0JobOpts{
			name: fmt.Sprintf("init-mrole-%d", i), remainingSec: 24.0, lq: "lq-t0-mrole", cq: "cq-t0-mrole",
			nodeNames: wNodes, coordNodeName: wNodes[0], numPods: 4, tpuPerPod: common.IntPtr(4), cpuPerPod: 4, extraCoordinator: true,
		})
	}
	addJob(&wf, &ex, jobOpts{
		name: "arr-mrole-after", arrivalSec: 0.0, durationSec: 16.0, lq: "lq-t0-mrole", cq: "cq-t0-mrole",
		numPods: 4, tpuPerPod: common.IntPtr(4), cpuPerPod: 4, extraCoordinator: true,
	})
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st34",
		Slug:             "t0-multi-role-heterogeneous-podgroup",
		Category:         "7. Initial t0 Workloads — Handling & Accounting",
		Title:            "Heterogeneous Multi-PodSet `t0` `PodGroup` (`1` CPU Coordinator + `4` TPU Workers per Workload)",
		FeatureFocus:     "Homogeneous-per-PodSet grouping (`resourceUsage % count == 0` Kueue `WorkloadWebhook` invariant) and multi-role `t0` quota/saturation math",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st34-t0-multi-role-heterogeneous-podgroup",
		SetupSummary:     "8-node (`32`-TPU, `128`-CPU) cluster, `cq-t0-mrole` (`32` TPUs, `128` CPUs). At `t0`, 2 multi-role `Admitted` `JobSet`s (`init-mrole-0..1`, `24s` remaining) run `1` CPU `coord` pod (`0` TPUs, `4` CPUs) + `4` TPU `w` pods (`16` TPUs, `16` CPUs) each = `10` initial pods (`32/32` TPUs, `40/128` CPUs). At `t=0s`, 1 `NotAdmitted` multi-role `JobSet` (`arr-mrole-after`, `5` pods = `16` TPUs, `16s`) arrives.",
		ExpectedBehavior: "Both `init-mrole-*` `PodGroup` `Workload`s pass Kueue's `WorkloadWebhook` with 2 distinct `podSets` (`count=1` and `count=4`), hold `32/32` TPUs + `40/128` CPUs, block `arr-mrole-after` for `~24s`, and finish cleanly before `arr-mrole-after` runs `24s–40s`.",
		ExpectedMetrics: []string{
			"`Execution Summary`: `Initial Kueue Workloads: 2 PodGroup(s) (10 pod(s))`, `Workflows Submitted: 1/1`, `KWOK Pods Status: ... succeeded=15, failed=0`.",
			"`Section 5.2`: `arr-mrole-after` waits **`~22s–26s`** behind the `32/32` TPU `t0` multi-role workloads.",
			"`Section 5.4`: `Qualifying Workloads: 3 (completed=3 [15 pods])`, `google.com/tpu` **`EFFECTIVE SAT ≈ 72%–82%`** (`(32×24 + 16×16) / (32×40) = 1,024 / 1,280 = 80.0%`).",
		},
		MustNotHappen: []string{
			"Kueue `WorkloadWebhook` rejecting `init-mrole-*` with `resourceUsage is not a multiple of count` (would happen if `0`-TPU `coord` and `4`-TPU `w` pods were merged into one `count=5` PodSet with `16` TPUs).",
		},
		Sec51Target:    "tpu ~75%–82% (100% w1, 50% w2)",
		Sec52Target:    "arr-mrole-after waits ~24s",
		Sec53Target:    "0 evictions",
		Sec54Target:    "tpu ~75%–82% (3 workloads, 15 pods)",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	// st35: Infinite-Duration t0 Kueue Workloads + Bounded --duration Window
	inf, wf, ex = baseClusterInfra(baseInfraOpts{numNodes: 8}), nil, nil
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-t0-inf", cqOpts{tpuQuota: 32, cpuQuota: common.IntPtr(128), memGiQuota: common.IntPtr(512)})))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-t0-inf", "cq-t0-inf")))
	for i := 0; i < 4; i++ {
		addT0Job(&inf, &wf, &ex, t0JobOpts{
			name: fmt.Sprintf("init-inf-%d", i), remainingSec: 864000.0, lq: "lq-t0-inf", cq: "cq-t0-inf",
			nodeNames: []string{fmt.Sprintf("st-node-%02d", i)}, isInfinite: true,
		})
	}
	for i := 0; i < 4; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("arr-short-w1-%d", i), arrivalSec: 0.0, durationSec: 18.0, lq: "lq-t0-inf", cq: "cq-t0-inf"})
	}
	for i := 0; i < 4; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("arr-short-w2-%d", i), arrivalSec: 18.0, durationSec: 18.0, lq: "lq-t0-inf", cq: "cq-t0-inf"})
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st35",
		Slug:             "t0-infinite-workload-and-active-at-end",
		Category:         "7. Initial t0 Workloads — Handling & Accounting",
		Title:            "Long-Running / Infinite `t0` Kueue Workloads (`is_infinite=True`) With `ACTIVE AT END` & `FULL-DUR SAT` Guard",
		FeatureFocus:     "Verifies `t0` `PodGroup`s with no `deletionTime` (`864000s` placeholder) report exact `~50%` `ACTIVE AT END` without inflating `FULL-DUR SAT`",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st35-t0-infinite-workload-and-active-at-end --duration 40s",
		SetupSummary:     "8-node (`32`-TPU) cluster, `cq-t0-inf` (`32` TPUs). At `t0`, 4 `Admitted` `JobSet`s (`init-inf-0..3`, no pod `Deleted` event -> `is_infinite=True`) hold `st-node-00..03` (`16` TPUs = `50%`). Two waves of 4 short `18s` jobs run on `st-node-04..07` (`16` TPUs = `50%`) inside `--duration 40s`.",
		ExpectedBehavior: "All 4 `init-inf-*` workloads remain actively running at `t=40s` (`active_at_end=4 [4 pods]`), while all 8 short jobs complete (`completed=8 [8 pods]`). `kueue-optimizer.gke.io/infinite-duration: 'true'` prevents the `864000s` KWOK placeholder from inflating `FULL-DUR SAT`.",
		ExpectedMetrics: []string{
			"`Section 5.1 (cq-t0-inf)`: **`~92%–100%`** (`32/32` TPUs for `36s`, `16/32` for `4s`).",
			"`Section 5.4`: `COMPLETED ONLY ≈ 42%–48%`, `ACTIVE AT END ≈ 48%–50%`, `EFFECTIVE SAT ≈ 90%–98%`, AND **`FULL-DUR SAT ≈ 90%–98%`** (matching `EFFECTIVE SAT` rather than exploding to `>1,000,000%`).",
		},
		MustNotHappen: []string{
			"`FULL-DUR SAT` exceeding `110%` due to the `864000s` (`10d`) infinite-pod timer annotation.",
			"`ACTIVE AT END == 0.00%` when 4 `init-inf-*` `PodGroup`s ran uninterrupted across the entire `40s` window.",
		},
		Sec51Target:    "~92%–100%",
		Sec52Target:    "< 1.5s",
		Sec53Target:    "0 evictions",
		Sec54Target:    "COMPLETED ~45% + ACTIVE ~50% = ~95% (FULL-DUR ~95%)",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	// =========================================================================
	// CATEGORY 8 (st36 - st40): Initial t0 Workloads — Preemption & TAS
	// =========================================================================

	// st36: t0 Intra-CQ Preemption Disabled Control (withinClusterQueue: Never)
	inf = baseClusterInfra(baseInfraOpts{numNodes: 8, priorityClasses: []prioPair{{"p-low", 100}, {"p-high", 1000}}})
	wf, ex = nil, nil
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-t0-nopre", cqOpts{tpuQuota: 32, cpuQuota: common.IntPtr(128), memGiQuota: common.IntPtr(512), withinCQ: "Never"})))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-t0-nopre", "cq-t0-nopre")))
	for i := 0; i < 8; i++ {
		addT0Job(&inf, &wf, &ex, t0JobOpts{
			name: fmt.Sprintf("init-low-%d", i), remainingSec: 30.0, lq: "lq-t0-nopre", cq: "cq-t0-nopre",
			nodeNames: []string{fmt.Sprintf("st-node-%02d", i)}, prio: "p-low", prioVal: common.IntPtr(100),
		})
	}
	for i := 0; i < 4; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("arr-high-%d", i), arrivalSec: 11.0, durationSec: 18.0, lq: "lq-t0-nopre", cq: "cq-t0-nopre", prio: "p-high"})
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st36",
		Slug:             "t0-preempt-within-cq-never",
		Category:         "8. Initial t0 Workloads — Preemption & TAS",
		Title:            "Non-Preemptive Protection of `t0` `PodGroup` Incumbents (`withinClusterQueue: Never`)",
		FeatureFocus:     "Baseline control twin of `st37`: high-priority arrivals wait for `t0` low-priority `PodGroup`s to finish without eviction",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st36-t0-preempt-within-cq-never --no-skip-initial-offset",
		SetupSummary:     "8-node (`32`-TPU) cluster, `withinClusterQueue: Never`. At `t0`, 8 `p-low (100)` `Admitted` `JobSet`s (`init-low-0..7`, `30s` remaining) fill all `32` TPUs. At `t=11s` (`--no-skip-initial-offset`), 4 `p-high (1000)` `JobSet`s (`18s`) arrive.",
		ExpectedBehavior: "All 8 `t0` `p-low` `PodGroup`s run uninterrupted until `t≈30s` (`0` evictions). All 4 `p-high` arrivals wait `~19s` (`t=11s -> t=30s`) and finish at `t≈48s`.",
		ExpectedMetrics: []string{
			"`Section 5.2`: `p-high` waits **`~16s–21s`**.",
			"`Section 5.3`: **`0`** evictions (`0` preempted-t0 resubmits).",
			"`Section 5.4`: `Qualifying Workloads: 12 (completed=12 [12 pods])`, `Excluded: 0`, **`EFFECTIVE SAT ≈ 74%–82%`**.",
		},
		MustNotHappen: []string{
			"Any eviction (`Section 5.3 > 0`) of a `t0` `PodGroup` when `withinClusterQueue: Never`.",
		},
		Sec51Target:    "~75%–82%",
		Sec52Target:    "p-high wait ~18s–20s",
		Sec53Target:    "0 evictions",
		Sec54Target:    "~74%–82% (12 completed, Excluded: 0)",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	// st37: t0 Intra-CQ Preemption Enabled + Dynamic Parent JobSet Resubmit (Twin of st36)
	inf = baseClusterInfra(baseInfraOpts{numNodes: 8, priorityClasses: []prioPair{{"p-low", 100}, {"p-high", 1000}}})
	wf, ex = nil, nil
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-t0-pre", cqOpts{tpuQuota: 32, cpuQuota: common.IntPtr(128), memGiQuota: common.IntPtr(512), withinCQ: "LowerPriority"})))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-t0-pre", "cq-t0-pre")))
	for i := 0; i < 8; i++ {
		addT0Job(&inf, &wf, &ex, t0JobOpts{
			name: fmt.Sprintf("init-low-%d", i), remainingSec: 30.0, fullDurationSec: common.Float64Ptr(24.0),
			lq: "lq-t0-pre", cq: "cq-t0-pre", nodeNames: []string{fmt.Sprintf("st-node-%02d", i)}, prio: "p-low", prioVal: common.IntPtr(100),
		})
	}
	for i := 0; i < 4; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("arr-high-%d", i), arrivalSec: 11.0, durationSec: 18.0, lq: "lq-t0-pre", cq: "cq-t0-pre", prio: "p-high"})
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st37",
		Slug:             "t0-preempt-within-cq-lower-priority-resubmit",
		Category:         "8. Initial t0 Workloads — Preemption & TAS",
		Title:            "Active Intra-CQ Preemption of `t0` `PodGroup`s & Dynamic Parent `JobSet` Resubmission (Twin of st36)",
		FeatureFocus:     "Direct A/B twin of `st36` with `withinClusterQueue: LowerPriority`: verifies Kueue preempts 4 `t0` `PodGroup`s, `kueue-optimizer testrunner` dynamically resubmits their 4 parent `JobSet`s without name collisions, and all 12 complete",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st37-t0-preempt-within-cq-lower-priority-resubmit --no-skip-initial-offset",
		SetupSummary:     "Identical 8 `t0` `p-low (100)` incumbents (`30s` remaining, `24s` full restart duration) and 4 `p-high (1000)` arrivals at `t=11s` (`18s`) as `st36`, changing ONLY `withinClusterQueue` from `Never` to `LowerPriority`.",
		ExpectedBehavior: "At `t=11s`, Kueue preempts **exact 4** of the 8 `t0` `p-low` `PodGroup` `Workload`s (`InClusterQueue = 4`). `arr-high-0..3` admit in `< 2.5s` and finish at `t=29s`. `kueue-optimizer testrunner` detects all 4 evicted/GC'd `t0pg-init-low-*` `PodGroup`s, dynamically submits `JobSet/init-low-*` (`[+4 preempted-t0 resubmit]`), and Kueue re-admits all 4 to full completion.",
		ExpectedMetrics: []string{
			"`Execution Summary`: `Workflows Submitted: 8/8 [+4 preempted-t0 resubmit]`, `KWOK Pods Status: ... failed=0`.",
			"`Section 5.2`: `p-high` wait drops from `~19s` (`st36`) down to **`< 2.5s`**.",
			"`Section 5.3`: `Total Evictions = 4`, `InClusterQueue = 4` (`priority_class=p-low`).",
			"`Section 5.4`: `Qualifying Workloads: 12 (completed=12 [12 pods])`, `Excluded: 0` (the 4 aborted `0s–11s` `PodGroup` runs are GC'd with zero credit while their 4 uninterrupted resubmitted `JobSet` runs complete), yielding **`EFFECTIVE SAT ≈ 62%–68%`** (the 4 resubmitted `JobSet`s restart their full `24s` at `t=29s`, giving a `53s` makespan and `1,152 / (32 × 53) = 67.9%` ceiling; about `62.5%` at the documented length).",
		},
		MustNotHappen: []string{
			"`Section 5.3 Total Evictions == 0` (would mean `t0` `PodGroup`s were immune to preemption or missing `priority: 100`).",
			"Workload name collision or hang when resubmitting `JobSet/init-low-*` after `PodGroup` eviction.",
		},
		Sec51Target:    "~75%–81% (78.3% theoretical incl. the 4 aborted 11s runs)",
		Sec52Target:    "p-high wait < 2.5s",
		Sec53Target:    "4 evictions (InClusterQueue, p-low)",
		Sec54Target:    "~62%–68% (67.9% theoretical: 1,152 / 1,696 TPU-s; 12 completed after resubmit)",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	// st38: t0 Equal-Priority Timestamp Seniority Protection (LowerOrNewerEqualPriority)
	inf = baseClusterInfra(baseInfraOpts{numNodes: 8, priorityClasses: []prioPair{{"p-equal", 500}}})
	wf, ex = nil, nil
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-t0-eq", cqOpts{tpuQuota: 32, cpuQuota: common.IntPtr(128), memGiQuota: common.IntPtr(512), withinCQ: "LowerOrNewerEqualPriority"})))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-t0-eq", "cq-t0-eq")))
	for i := 0; i < 5; i++ {
		addT0Job(&inf, &wf, &ex, t0JobOpts{
			name: fmt.Sprintf("init-eq-%d", i), remainingSec: 32.0, lq: "lq-t0-eq", cq: "cq-t0-eq",
			nodeNames: []string{fmt.Sprintf("st-node-%02d", i)}, prio: "p-equal", prioVal: common.IntPtr(500),
		})
	}
	addT0Job(&inf, &wf, &ex, t0JobOpts{
		name: "init-eq-short", remainingSec: 14.0, lq: "lq-t0-eq", cq: "cq-t0-eq",
		nodeNames: []string{"st-node-05"}, prio: "p-equal", prioVal: common.IntPtr(500),
	})
	addJob(&wf, &ex, jobOpts{name: "arr-eq-older-3n", arrivalSec: 3.0, durationSec: 18.0, lq: "lq-t0-eq", cq: "cq-t0-eq", numPods: 3, prio: "p-equal"})
	for i := 0; i < 2; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("arr-eq-newer-%d", i), arrivalSec: 6.0, durationSec: 28.0, lq: "lq-t0-eq", cq: "cq-t0-eq", prio: "p-equal"})
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st38",
		Slug:             "t0-preempt-lower-or-newer-equal-protection",
		Category:         "8. Initial t0 Workloads — Preemption & TAS",
		Title:            "Seniority Protection of `t0` `PodGroup`s Under `withinClusterQueue: LowerOrNewerEqualPriority`",
		FeatureFocus:     "Verifies `t0` `PodGroup`s carry older `creationTimestamp` than `t > 0` arrivals so equal-priority newcomers never preempt `t0` incumbents",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st38-t0-preempt-lower-or-newer-equal-protection --no-skip-initial-offset",
		SetupSummary:     "8-node (`32`-TPU) cluster, `withinClusterQueue: LowerOrNewerEqualPriority`, single priority `p-equal (500)`. At `t0`, 6 `Admitted` `1-pod` jobs (`24/32` TPUs: 5 running `32s`, 1 running `14s`) hold `st-node-00..05`. At `t=3s`, `arr-eq-older-3n` (`12` TPUs, `18s`) arrives; at `t=6s`, 2 `1-pod` `arr-eq-newer-*` jobs (`8` TPUs, `28s`) backfill `st-node-06..07`.",
		ExpectedBehavior: "`arr-eq-older-3n` (`t=3s`) CANNOT preempt any `t0` `PodGroup` incumbent (`creationTimestamp < t0`). When `init-eq-short` finishes at `t≈14s`, `arr-eq-older-3n` preempts ONLY the 2 newer `t=6s` backfills (`InClusterQueue = 2`), leaving all 5 remaining `t0` `PodGroup`s untouched (`0` `preempted-t0` resubmits).",
		ExpectedMetrics: []string{
			"`Execution Summary`: `Workflows Submitted: 3/3` (zero `[+N preempted-t0 resubmit]`).",
			"`Section 5.3`: **`2`** evictions (`InClusterQueue = 2` against `arr-eq-newer-*`; `0` evictions of `t0` incumbents).",
			"`Section 5.4`: `Qualifying Workloads: 9 (completed=9 [11 pods])`, **`EFFECTIVE SAT ≈ 55%–60%`**: the 2 preempted backfills restart their full `28s` at `t=32s`, so the makespan is `60s` and the ceiling is `1,136 / (32 × 60) = 59.2%`.",
		},
		MustNotHappen: []string{
			"Any `t0` `PodGroup` (`init-eq-*`) being preempted by an equal-priority `t > 0` arrival.",
		},
		Sec51Target:    "~60%–66% (62.5% theoretical incl. the 2 aborted 8s runs)",
		Sec52Target:    "arr-eq-older-3n waits ~10s–12s",
		Sec53Target:    "2 evictions (0 t0 incumbents evicted)",
		Sec54Target:    "~55%–60% (59.2% theoretical: 1,136 / 1,920 TPU-s; 9 completed)",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	// st39: Adversarial Late Preemption of t0 Workloads ("Badput" Collapse)
	inf = baseClusterInfra(baseInfraOpts{numNodes: 8, priorityClasses: []prioPair{{"p-batch", 100}, {"p-urgent", 1000}}})
	wf, ex = nil, nil
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-t0-badput", cqOpts{tpuQuota: 32, cpuQuota: common.IntPtr(128), memGiQuota: common.IntPtr(512), withinCQ: "LowerPriority"})))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-t0-badput", "cq-t0-badput")))
	for i := 0; i < 8; i++ {
		addT0Job(&inf, &wf, &ex, t0JobOpts{
			name: fmt.Sprintf("init-victim-%d", i), remainingSec: 32.0, fullDurationSec: common.Float64Ptr(32.0),
			lq: "lq-t0-badput", cq: "cq-t0-badput", nodeNames: []string{fmt.Sprintf("st-node-%02d", i)}, prio: "p-batch", prioVal: common.IntPtr(100),
		})
	}
	for i := 0; i < 8; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("arr-urgent-%d", i), arrivalSec: 24.0, durationSec: 18.0, lq: "lq-t0-badput", cq: "cq-t0-badput", prio: "p-urgent"})
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st39",
		Slug:             "t0-late-preemption-badput-accounting",
		Category:         "8. Initial t0 Workloads — Preemption & TAS",
		Title:            "Adversarial Late Preemption of `t0` `PodGroup`s (`Sec 5.1 ≈ 97%` vs `Sec 5.4 ≈ 36%`, `Excluded: 8`)",
		FeatureFocus:     "Verifies aborted `t0` `PodGroup` compute (`0s–24s`) is excluded from `Sec 5.4` goodput and pending resubmitted workflows classify under `Excluded (preempted/reclaimed/failed): 8`",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st39-t0-late-preemption-badput-accounting --no-skip-initial-offset --duration 38s",
		SetupSummary:     "8-node (`32`-TPU) cluster, `withinClusterQueue: LowerPriority`. At `t0`, 8 `p-batch (100)` `Admitted` `JobSet`s (`32s` remaining) occupy `32/32` TPUs. At `t=24s`, 8 `p-urgent (1000)` `JobSet`s (`18s` duration) arrive and preempt ALL 8 `t0` `PodGroup`s; window ends at `--duration 38s` while `arr-urgent-*` are actively running (`14s` elapsed) and all 8 resubmitted `init-victim-*` sit queued.",
		ExpectedBehavior: "All 8 `t0` `PodGroup`s are killed at `t=24s` (`8` evictions) and GC'd; `kueue-optimizer testrunner` resubmits all 8 `init-victim-*` `JobSet`s (`kueue-optimizer.gke.io/preempted-t0-resubmit: 'true'`). At `t=38s`, `Section 5.4` credits ONLY the `~14s` of uninterrupted `arr-urgent-*` execution (`14/38 ≈ 36.8%`) and reports `Excluded (preempted/reclaimed/failed): 8 [8 pods] | Unadmitted: 0`.",
		ExpectedMetrics: []string{
			"`Section 5.1 (cq-t0-badput)`: **`AVG ≈ 92%–99%`**.",
			"`Section 5.3`: **`8`** evictions (`InClusterQueue = 8`, `priority_class=p-batch`).",
			"`Section 5.4`: **`EFFECTIVE SAT ≈ 31%–41%`** (`ACTIVE AT END ≈ 31%–41%`, `COMPLETED ONLY = 0.00%`), `Excluded (preempted/reclaimed/failed): 8 [8 pods]`, `Unadmitted: 0`.",
		},
		MustNotHappen: []string{
			"`Section 5.4` exceeding `46%` (would mean preempted `t0` `PodGroup` runtime leaked into goodput).",
			"Resubmitted `init-victim-*` workloads misreported as `Unadmitted: 8` (`Excluded: 0`) despite having been preempted at `t=24s`.",
		},
		Sec51Target:    "92%–99% (raw occupancy)",
		Sec52Target:    "p-urgent wait < 2.0s",
		Sec53Target:    "8 evictions",
		Sec54Target:    "~31%–41% (Excluded: 8, Unadmitted: 0)",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	// st40: t0 TAS Topology Domain Occupancy & Disjoint Placement
	inf = baseClusterInfra(baseInfraOpts{numNodes: 16, tpuPerNode: common.IntPtr(4), cpuPerNode: 32, memGiPerNode: 128, withTopology: true})
	wf, ex = nil, nil
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-t0-tas", cqOpts{tpuQuota: 64, cpuQuota: common.IntPtr(512), memGiQuota: common.IntPtr(2048)})))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-t0-tas", "cq-t0-tas")))
	nodes0To7 := make([]string, 8)
	for i := 0; i < 8; i++ {
		nodes0To7[i] = fmt.Sprintf("st-node-%02d", i)
	}
	nodes8To11 := make([]string, 4)
	for i := 8; i < 12; i++ {
		nodes8To11[i-8] = fmt.Sprintf("st-node-%02d", i)
	}
	addT0Job(&inf, &wf, &ex, t0JobOpts{
		name: "init-tas-8n", remainingSec: 26.0, lq: "lq-t0-tas", cq: "cq-t0-tas",
		nodeNames: nodes0To7, numPods: 8, tasLevel: "cloud.google.com/gke-tpu-partition-2x4x4-id",
	})
	addT0Job(&inf, &wf, &ex, t0JobOpts{
		name: "init-tas-4n", remainingSec: 26.0, lq: "lq-t0-tas", cq: "cq-t0-tas",
		nodeNames: nodes8To11, numPods: 4, tasLevel: "cloud.google.com/gke-tpu-partition-2x2x4-id",
	})
	addJob(&wf, &ex, jobOpts{
		name: "arr-tas-4n-fit", arrivalSec: 0.0, durationSec: 20.0, lq: "lq-t0-tas", cq: "cq-t0-tas",
		numPods: 4, tasLevel: "cloud.google.com/gke-tpu-partition-2x2x4-id",
	})
	addJob(&wf, &ex, jobOpts{
		name: "arr-tas-8n-wait", arrivalSec: 0.0, durationSec: 18.0, lq: "lq-t0-tas", cq: "cq-t0-tas",
		numPods: 8, tasLevel: "cloud.google.com/gke-tpu-partition-2x4x4-id",
	})
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st40",
		Slug:             "t0-tas-topology-domain-occupancy",
		Category:         "8. Initial t0 Workloads — Preemption & TAS",
		Title:            "7-Level TAS `t0` Domain Occupancy (`p244-0` + `p224-2` Occupied at `t0`, Disjoint `p224-3` Fit + `p244` Queueing)",
		FeatureFocus:     "Verifies `build_topology_assignment` populates Kueue's TAS cache at `t0` so `arr-tas-4n-fit` lands on disjoint `st-node-12..15` (`<2s`) while `arr-tas-8n-wait` waits `~26s`",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st40-t0-tas-topology-domain-occupancy",
		SetupSummary:     "16-node (`64`-TPU) v7x cube with 7-level `Topology`. At `t0`, `init-tas-8n` occupies `p244-0` (`st-node-00..07`, `26s`) and `init-tas-4n` occupies `p224-2` (`st-node-08..11`, `26s`), leaving ONLY `p224-3` (`st-node-12..15`, `16` TPUs) free. At `t=0s`, `arr-tas-4n-fit` (`2x2x4`, `20s`) and `arr-tas-8n-wait` (`2x4x4`, `18s`) arrive.",
		ExpectedBehavior: "`arr-tas-4n-fit` admits immediately (`< 2s`) onto `st-node-12..15` (`64/64` TPUs = `100%` cube pack during `0s–20s`) with zero TAS collision against `st-node-00..11`. `arr-tas-8n-wait` waits `~26s` until `init-tas-8n` finishes, then runs `26s–44s`.",
		ExpectedMetrics: []string{
			"`Execution Summary`: `Initial Kueue Workloads: 2 PodGroup(s) (12 pod(s))` (`[TAS]`), `KWOK Pods Status: ... succeeded=24, pending=0, failed=0`.",
			"`Section 5.2`: Bimodal 2-workload split (`arr-tas-4n-fit <= 1.5s`, `arr-tas-8n-wait ≈ 26s`, `AVG ≈ 12s–15s`).",
			"`Section 5.4`: `Qualifying Workloads: 4 (completed=4 [24 pods])`, **`EFFECTIVE SAT ≈ 70%–82%`** (`(48×26 + 16×20 + 32×18) / (64×44) = 2,144 / 2,816 = 76.1%`).",
		},
		MustNotHappen: []string{
			"Kueue TAS assigning `arr-tas-4n-fit` onto `p224-0/1/2` (`st-node-00..11`, causing `Pending` pod collisions) because `topologyAssignment` was missing on `t0` `PodGroup`s.",
			"`arr-tas-8n-wait` admitting before `init-tas-8n` finishes.",
		},
		Sec51Target:    "~72%–82% (100% during 0s–20s)",
		Sec52Target:    "4n < 1.5s, 8n ~26s (AVG ~13s)",
		Sec53Target:    "0 evictions",
		Sec54Target:    "~70%–82% (4 TAS workloads, 24 pods)",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	// =========================================================================
	// CATEGORY 9 (st41 - st45): Initial t0 Workloads — Reclaims, Limits & Fair Sharing
	// =========================================================================

	// st41: t0 Cohort Borrowing (200%) + Instant Quota Reclaim on Lender Arrival (reclaimWithinCohort: Any)
	inf, wf, ex = baseClusterInfra(baseInfraOpts{numNodes: 8}), nil, nil
	inf = append(inf, makeInfraEvent(makeCohort("cohort-t0-rec")))
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-borrower", cqOpts{tpuQuota: 16, cpuQuota: common.IntPtr(64), memGiQuota: common.IntPtr(256), cohortName: "cohort-t0-rec", reclaimWithinCohort: "Any"})))
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-lender", cqOpts{tpuQuota: 16, cpuQuota: common.IntPtr(64), memGiQuota: common.IntPtr(256), cohortName: "cohort-t0-rec", reclaimWithinCohort: "Any"})))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-borrower", "cq-borrower")))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-lender", "cq-lender")))
	for i := 0; i < 8; i++ {
		addT0Job(&inf, &wf, &ex, t0JobOpts{
			name: fmt.Sprintf("init-bor-%d", i), remainingSec: 34.0, fullDurationSec: common.Float64Ptr(22.0),
			lq: "lq-borrower", cq: "cq-borrower", nodeNames: []string{fmt.Sprintf("st-node-%02d", i)},
		})
	}
	for i := 0; i < 4; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("arr-lend-%d", i), arrivalSec: 11.0, durationSec: 18.0, lq: "lq-lender", cq: "cq-lender"})
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st41",
		Slug:             "t0-cohort-borrowing-reclaim-any",
		Category:         "9. Initial t0 Workloads — Reclaims, Limits & Fair Sharing",
		Title:            "Cohort Reclamation (`reclaimWithinCohort: Any`) Against `t0` Borrowing `PodGroup`s (`200% -> 100%`)",
		FeatureFocus:     "Verifies `Cache.AddClusterQueue` registers `t0` borrowed Cohort usage (`32/16 = 200%`) so `cq-lender` immediately reclaims **exact 4** `t0` `PodGroup`s at `t=11s`",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st41-t0-cohort-borrowing-reclaim-any --no-skip-initial-offset",
		SetupSummary:     "8-node (`32`-TPU) cluster, `cohort-t0-rec` (`cq-borrower`: `16` TPUs, `cq-lender`: `16` TPUs, `reclaimWithinCohort: Any`). At `t0`, `cq-borrower` runs 8 `Admitted` `JobSet`s (`32` TPUs = `16` nominal + `16` borrowed, `34s` remaining, `22s` restart). At `t=11s`, `cq-lender` submits 4 `JobSet`s (`16` TPUs, `18s`).",
		ExpectedBehavior: "During `0s–11s`, `cq-borrower` reports `200%` (`32/16` TPUs). At `t=11s`, Kueue evicts **exact 4** `init-bor-*` `t0` `PodGroup`s (`cq-borrower`'s own `16` nominal TPUs remain protected), admits all 4 `arr-lend-*` jobs in `< 2.5s`, dynamically resubmits the 4 reclaimed `init-bor-*` `JobSet`s (`[+4 preempted-t0 resubmit]`), and completes all 12 workloads.",
		ExpectedMetrics: []string{
			"`Section 5.1`: `cq-borrower` hits **`200.0%`** during `0s–11s`, then `100.0%` alongside `cq-lender = 100.0%` during `11s–29s`.",
			"`Section 5.2`: `arr-lend-*` wait **`< 2.5s`**.",
			"`Section 5.3`: **`4`** evictions (`4` unique) reclaiming `cq-lender`'s nominal quota.",
			"`Section 5.4`: `Qualifying Workloads: 12 (completed=12 [12 pods])`, **`EFFECTIVE SAT ≈ 68%–73%`** (`1,184 / (32 × 51) = 72.5%` zero-overhead ceiling; ~`67.2%` at the documented length).",
		},
		MustNotHappen: []string{
			"More than 4 `init-bor-*` `t0` `PodGroup`s evicted (`cq-borrower`'s 4 nominal slots are untouchable).",
			"`arr-lend-*` waiting `23s` until `t=34s` when `reclaimWithinCohort: Any`.",
		},
		Sec51Target:    "cq-borrower P90/P99=200%, Cohort ~78%–83% (83.3% ceiling)",
		Sec52Target:    "cq-lender wait < 2.5s",
		Sec53Target:    "4 reclaims (4 unique)",
		Sec54Target:    "~68%–73% (72.5% theoretical: 1,184 / 1,632 TPU-s; 12 completed)",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	// st42: t0 Cohort Borrowing + Reclaim Disabled Control (reclaimWithinCohort: Never — Twin of st41)
	inf, wf, ex = baseClusterInfra(baseInfraOpts{numNodes: 8}), nil, nil
	inf = append(inf, makeInfraEvent(makeCohort("cohort-t0-norec")))
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-borrower", cqOpts{tpuQuota: 16, cpuQuota: common.IntPtr(64), memGiQuota: common.IntPtr(256), cohortName: "cohort-t0-norec", reclaimWithinCohort: "Never"})))
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-lender", cqOpts{tpuQuota: 16, cpuQuota: common.IntPtr(64), memGiQuota: common.IntPtr(256), cohortName: "cohort-t0-norec", reclaimWithinCohort: "Never"})))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-borrower", "cq-borrower")))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-lender", "cq-lender")))
	for i := 0; i < 8; i++ {
		addT0Job(&inf, &wf, &ex, t0JobOpts{
			name: fmt.Sprintf("init-bor-%d", i), remainingSec: 30.0, lq: "lq-borrower", cq: "cq-borrower",
			nodeNames: []string{fmt.Sprintf("st-node-%02d", i)},
		})
	}
	for i := 0; i < 4; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("arr-lend-%d", i), arrivalSec: 11.0, durationSec: 18.0, lq: "lq-lender", cq: "cq-lender"})
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st42",
		Slug:             "t0-cohort-borrowing-reclaim-never",
		Category:         "9. Initial t0 Workloads — Reclaims, Limits & Fair Sharing",
		Title:            "Non-Preemptive `t0` Cohort Borrowing (`reclaimWithinCohort: Never` — Twin of st41)",
		FeatureFocus:     "Direct A/B twin of `st41` with `reclaimWithinCohort: Never`: `t0` borrower holds `200%` quota uninterrupted while `cq-lender` waits `~19s`",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st42-t0-cohort-borrowing-reclaim-never --no-skip-initial-offset",
		SetupSummary:     "Identical cohort quotas (`16` + `16` TPUs), 8 `t0` borrower jobs (`30s`), and 4 `cq-lender` arrivals at `t=11s` (`18s`) as `st41`, changing ONLY `reclaimWithinCohort` from `Any` to `Never`.",
		ExpectedBehavior: "Because `cq-borrower`'s `32`-TPU `t0` usage consumes the entire Cohort and `reclaimWithinCohort: Never` forbids eviction, all 8 `init-bor-*` jobs finish naturally at `t=30s` (`0` evictions), and `arr-lend-*` wait `~19s` (`t=11s -> t=30s`) before running `30s–48s`.",
		ExpectedMetrics: []string{
			"`Section 5.2`: `arr-lend-*` wait **`~16s–21s`** (vs `< 2.5s` in `st41`).",
			"`Section 5.3`: Strictly **`0`** evictions (vs `4` in `st41`).",
			"`Section 5.4`: `Qualifying Workloads: 12 (completed=12 [12 pods])`, `Excluded: 0`, **`EFFECTIVE SAT ≈ 74%–82%`**.",
		},
		MustNotHappen: []string{
			"Any eviction (`Section 5.3 > 0`) when `reclaimWithinCohort: Never`.",
			"`arr-lend-*` admitting at `t=11s` (which would mean `cq-borrower`'s `t0` borrowed quota was not tracked in the Cohort).",
		},
		Sec51Target:    "cq-borrower 200% in 0s–30s, Cohort ~78%",
		Sec52Target:    "cq-lender wait ~18s–20s",
		Sec53Target:    "0 evictions",
		Sec54Target:    "~74%–82% (Excluded: 0)",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	// st43: t0 Nominal Occupancy + Explicit borrowingLimit / lendingLimit Cap (150% Ceiling)
	inf, wf, ex = baseClusterInfra(baseInfraOpts{numNodes: 8}), nil, nil
	inf = append(inf, makeInfraEvent(makeCohort("cohort-t0-lim")))
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-capped", cqOpts{tpuQuota: 16, cpuQuota: common.IntPtr(96), memGiQuota: common.IntPtr(384), cohortName: "cohort-t0-lim", tpuBorrowingLimit: common.IntPtr(12)})))
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-donor", cqOpts{tpuQuota: 16, cpuQuota: common.IntPtr(64), memGiQuota: common.IntPtr(256), cohortName: "cohort-t0-lim", tpuLendingLimit: common.IntPtr(8)})))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-capped", "cq-capped")))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-donor", "cq-donor")))
	for i := 0; i < 4; i++ {
		addT0Job(&inf, &wf, &ex, t0JobOpts{
			name: fmt.Sprintf("init-cap-%d", i), remainingSec: 22.0, lq: "lq-capped", cq: "cq-capped",
			nodeNames: []string{fmt.Sprintf("st-node-%02d", i)},
		})
	}
	for i := 0; i < 4; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("arr-cap-%d", i), arrivalSec: 0.0, durationSec: 22.0, lq: "lq-capped", cq: "cq-capped"})
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st43",
		Slug:             "t0-borrowing-limit-enforced-with-initial-load",
		Category:         "9. Initial t0 Workloads — Reclaims, Limits & Fair Sharing",
		Title:            "Asymmetric `borrowingLimit: 12` vs. `lendingLimit: 8` Enforced on Top of `t0` Nominal Quota Load (`150%` Ceiling)",
		FeatureFocus:     "Verifies `16` TPUs of `t0` nominal usage + `8` TPUs capped strictly by donor `lendingLimit: 8` (below `borrowingLimit: 12`) hit the exact `24`-TPU (`150.0%`) ceiling while keeping 2 nodes idle and 2 arrivals queued",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st43-t0-borrowing-limit-enforced-with-initial-load",
		SetupSummary:     "8-node (`32`-TPU) cluster, `cohort-t0-lim`. `cq-capped` (`nominalQuota=16, borrowingLimit=12`); `cq-donor` (`nominalQuota=16, lendingLimit=8`, asymmetric so `lendingLimit=8` is strictly the binding cap). At `t0`, 4 `Admitted` `init-cap-*` jobs (`16` TPUs, `22s`) already fill `cq-capped`'s nominal quota. At `t=0s`, 4 `NotAdmitted` `arr-cap-*` jobs (`16` TPUs, `22s`) arrive.",
		ExpectedBehavior: "Kueue accounts for `init-cap-0..3`'s `16` TPUs, admits **only 2** of the 4 `arr-cap-*` arrivals at `t=0s` (`16 + 8 = 24` TPUs = `150.0%` of nominal, capped strictly by `cq-donor`'s `lendingLimit: 8` below `cq-capped`'s `borrowingLimit: 12`, leaving 2 nodes idle), queues the other 2 `arr-cap-*` jobs for `~22s`, and drains them in `22s–44s`.",
		ExpectedMetrics: []string{
			"`Section 5.1 (cq-capped)`: Peak utilization hits **exact `150.0%`** (`24 / 16` TPUs) and NEVER reaches `175%` (`28 / 16`) or `200%` (`32 / 16`).",
			"`Section 5.2`: 2 immediate arrivals (`<= 1.0s`) + 2 queued arrivals (`~22s`), `AVG ≈ 10s–12s`.",
			"`Section 5.4`: `Qualifying Workloads: 8 (completed=8 [8 pods])`, **`EFFECTIVE SAT ≈ 46%–52%`** (`704 / 1,408 TPU-s = 50.0%`).",
		},
		MustNotHappen: []string{
			"`cq-capped` admitting 3 or 4 `arr-cap-*` jobs at `t=0s` (`28` or `32` TPUs = `175%`–`200%`, which would happen if `lendingLimit: 8` were ignored in favor of `borrowingLimit: 12` or `init-cap-*`'s `16` TPUs were missing from `cq-capped` quota accounting).",
		},
		Sec51Target:    "cq-capped P90/P99 = 150.0% (24/16 TPUs)",
		Sec52Target:    "2 jobs ~0s, 2 jobs ~22s (AVG ~11s)",
		Sec53Target:    "0 evictions",
		Sec54Target:    "~46%–52% (Wave 1: 75%, Wave 2: 25%)",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	// st44: t0 Cohort Fair Sharing Preemption Against Monopolizer (1:1 Weights — Twin of st45)
	inf, wf, ex = baseClusterInfra(baseInfraOpts{numNodes: 8}), nil, nil
	inf = append(inf, makeInfraEvent(makeCohort("cohort-t0-fs", cohortOpts{tpuQuota: 32, cpuQuota: 128, memGiQuota: 512})))
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-team-a", cqOpts{tpuQuota: 0, cpuQuota: common.IntPtr(0), memGiQuota: common.IntPtr(0), cohortName: "cohort-t0-fs", fairSharingWeight: common.StrPtr("1"), reclaimWithinCohort: "Any"})))
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-team-b", cqOpts{tpuQuota: 0, cpuQuota: common.IntPtr(0), memGiQuota: common.IntPtr(0), cohortName: "cohort-t0-fs", fairSharingWeight: common.StrPtr("1"), reclaimWithinCohort: "Any"})))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-team-a", "cq-team-a")))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-team-b", "cq-team-b")))
	for i := 0; i < 8; i++ {
		addT0Job(&inf, &wf, &ex, t0JobOpts{
			name: fmt.Sprintf("init-ta-%d", i), remainingSec: 34.0, fullDurationSec: common.Float64Ptr(20.0),
			lq: "lq-team-a", cq: "cq-team-a", nodeNames: []string{fmt.Sprintf("st-node-%02d", i)},
		})
	}
	for i := 0; i < 6; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("arr-tb-%d", i), arrivalSec: 11.0, durationSec: 18.0, lq: "lq-team-b", cq: "cq-team-b"})
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st44",
		Slug:             "t0-fair-sharing-preemption-over-monopolizer",
		Category:         "9. Initial t0 Workloads — Reclaims, Limits & Fair Sharing",
		Title:            "Cohort Fair-Sharing Preemption (`1 : 1` Weights) Evicting **Exact 4** of 8 `t0` Monopolizer `PodGroup`s",
		FeatureFocus:     "Proves both (1) `t0` `PodGroup`s are preemptible via Fair Sharing and (2) `cq-team-a`'s remaining `16` `t0` TPUs anchor its DRS at `0.5` so `cq-team-b` (`6`-job demand) stops at **exact 4** evictions (`50/50` split)",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st44-t0-fair-sharing-preemption-over-monopolizer --no-skip-initial-offset",
		SetupSummary:     "8-node (`32`-TPU) cluster, `cohort-t0-fs` (`32` Cohort TPUs). `cq-team-a` (`nominalQuota=0, weight=1, reclaimWithinCohort=Any`) starts at `t0` with 8 `Admitted` `JobSet`s (`32/32` TPUs, `34s` remaining, `20s` restart). At `t=11s`, `cq-team-b` (`nominalQuota=0, weight=1, reclaimWithinCohort=Any`) submits **6** `JobSet`s (`24` TPUs = `75%` demand, `18s`).",
		ExpectedBehavior: "At `t=11s`, Preemption-Based Fair Sharing (`LessThanOrEqualToFinalShare`) evicts **exact 4** of `cq-team-a`'s `t0` `PodGroup`s (`16` TPUs = `50%` fair share — refusing to evict a 5th or 6th `t0` job because `cq-team-a` and `cq-team-b` have equal `1 : 1` weights). 4 of `cq-team-b`'s jobs admit immediately while its 5th & 6th jobs wait; the 4 evicted `init-ta-*` `JobSet`s are dynamically resubmitted and all 14 workloads complete.",
		ExpectedMetrics: []string{
			"`Execution Summary`: `Workflows Submitted: 10/10 [+4 preempted-t0 resubmit]`.",
			"`Section 5.3`: **`4`** evictions (`4` unique, `FairSharing` / cohort preemption) — strictly `4`, NEVER `6`.",
			"`Section 5.2`: 4 of `cq-team-b`'s jobs admit in `< 2.5s` while 2 wait `~18s`.",
			"`Section 5.4`: `Qualifying Workloads: 14 (completed=14 [14 pods])`, **`EFFECTIVE SAT ≈ 72%–90%`**.",
		},
		MustNotHappen: []string{
			"`Section 5.3 Total Evictions == 0` (would mean Fair Sharing failed to preempt `t0` `PodGroup` monopolizers).",
			"`Section 5.3 Total Evictions == 6` (would mean `cq-team-a`'s surviving `t0` `PodGroup`s were missing from `DominantResourceShare` calculation).",
		},
		Sec51Target:    "Cohort ~85%–98% (100% -> 50/50 split)",
		Sec52Target:    "4 arr-tb < 2.5s, 2 arr-tb ~18s",
		Sec53Target:    "4 FairSharing evictions (never 6)",
		Sec54Target:    "~72%–90% (14 completed)",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	// st45: t0 Cohort Monopolizer Control Without Fair Sharing Preemption (Twin of st44)
	inf, wf, ex = baseClusterInfra(baseInfraOpts{numNodes: 8}), nil, nil
	inf = append(inf, makeInfraEvent(makeCohort("cohort-t0-nofs", cohortOpts{tpuQuota: 32, cpuQuota: 128, memGiQuota: 512})))
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-hog", cqOpts{tpuQuota: 0, cpuQuota: common.IntPtr(0), memGiQuota: common.IntPtr(0), cohortName: "cohort-t0-nofs", reclaimWithinCohort: "Never"})))
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-victim", cqOpts{tpuQuota: 0, cpuQuota: common.IntPtr(0), memGiQuota: common.IntPtr(0), cohortName: "cohort-t0-nofs", reclaimWithinCohort: "Never"})))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-hog", "cq-hog")))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-victim", "cq-victim")))
	for i := 0; i < 8; i++ {
		addT0Job(&inf, &wf, &ex, t0JobOpts{
			name: fmt.Sprintf("init-hog-%d", i), remainingSec: 30.0, lq: "lq-hog", cq: "cq-hog",
			nodeNames: []string{fmt.Sprintf("st-node-%02d", i)},
		})
	}
	for i := 0; i < 6; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("arr-vic-%d", i), arrivalSec: 11.0, durationSec: 18.0, lq: "lq-victim", cq: "cq-victim"})
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st45",
		Slug:             "t0-no-fair-sharing-monopolizer-control",
		Category:         "9. Initial t0 Workloads — Reclaims, Limits & Fair Sharing",
		Title:            "Zero-Nominal Cohort Monopolized at `t0` Without Fair-Sharing Preemption (`reclaimWithinCohort: Never` — Twin of st44)",
		FeatureFocus:     "Direct A/B control twin of `st44` with `reclaimWithinCohort: Never`: `cq-hog`'s 8 `t0` `PodGroup`s hold `32/32` Cohort TPUs uninterrupted while all 6 `cq-victim` arrivals wait `~19s`",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st45-t0-no-fair-sharing-monopolizer-control --no-skip-initial-offset",
		SetupSummary:     "Identical `32`-TPU zero-nominal Cohort, 8 `t0` `Admitted` `JobSet`s (`30s`), and 6 peer arrivals at `t=11s` (`18s`) as `st44`, changing `reclaimWithinCohort` from `Any` to `Never` (and omitting explicit weights).",
		ExpectedBehavior: "Zero `t0` `PodGroup`s are evicted (`Sec 5.3 = 0` vs `4` in `st44`). All 6 `arr-vic-*` jobs wait until `init-hog-*` finish at `t=30s` (`wait ≈ 19s`), then execute in `30s–48s`.",
		ExpectedMetrics: []string{
			"`Section 5.2`: `arr-vic-*` wait **`~16s–21s`** (vs `< 2.5s` for the first 4 jobs in `st44`).",
			"`Section 5.3`: Strictly **`0`** evictions (vs `4` in `st44`).",
			"`Section 5.4`: `Qualifying Workloads: 14 (completed=14 [14 pods])`, `Excluded: 0`, **`EFFECTIVE SAT ≈ 82%–92%`** (`(32×30 + 24×18) / (32×48) = 1,392 / 1,536 = 90.6%`).",
		},
		MustNotHappen: []string{
			"Any eviction (`Section 5.3 > 0`) when `reclaimWithinCohort: Never`.",
			"`arr-vic-*` admitting before `t=30s` while `init-hog-*` occupy `32/32` Cohort TPUs.",
		},
		Sec51Target:    "Cohort ~85%–93%",
		Sec52Target:    "cq-victim waits ~18s–20s",
		Sec53Target:    "0 evictions",
		Sec54Target:    "~82%–92% (14 completed, Excluded: 0)",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	return scenarios
}
