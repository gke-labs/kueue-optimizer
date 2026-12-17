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
	"strconv"

	"github.com/gke-labs/kueue-optimizer/internal/scenariogen/common"
)

func buildCat04To06Scenarios() []*ScenarioSpec {
	var scenarios []*ScenarioSpec

	// =========================================================================
	// CATEGORY 4 (st16 - st20): Multi-CQ Isolation, Cohort Borrowing & Reclaim
	// =========================================================================

	// st16: Multi-CQ Strict Isolation (No Cohort)
	inf := baseClusterInfra(baseInfraOpts{numNodes: 8})
	var wf, ex []common.OrderedObj
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-alpha", cqOpts{tpuQuota: 16, cpuQuota: common.IntPtr(64), memGiQuota: common.IntPtr(256)})))
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-beta", cqOpts{tpuQuota: 16, cpuQuota: common.IntPtr(64), memGiQuota: common.IntPtr(256)})))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-alpha", "cq-alpha")))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-beta", "cq-beta")))
	for i := 0; i < 8; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("js-alpha-%d", i), arrivalSec: 0.0, durationSec: 20.0, lq: "lq-alpha", cq: "cq-alpha"})
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st16",
		Slug:             "multi-cq-isolated-no-cohort",
		Category:         "4. Multi-CQ & Cohort Borrowing/Reclaim",
		Title:            "Multi-ClusterQueue Strict Quota Isolation Without a Cohort",
		FeatureFocus:     "Per-CQ breakdown in `Section 5.1` when `cq-alpha` is 200% overloaded and `cq-beta` is 0% idle with no shared Cohort",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st16-multi-cq-isolated-no-cohort",
		SetupSummary:     "8-node (`32`-TPU) cluster partitioned into two standalone `ClusterQueue`s (`cq-alpha`: `16` TPUs, `cq-beta`: `16` TPUs, **no `cohortName`**). 8 jobs (`32` TPUs total, `20s` each) arrive in `cq-alpha`; `0` jobs arrive in `cq-beta`.",
		ExpectedBehavior: "Because `cq-alpha` and `cq-beta` do not belong to a cohort, `cq-alpha` CANNOT borrow a single TPU from idle `cq-beta`. `cq-alpha` runs 2 waves of 4 jobs (`16` TPUs) over `40s` while `cq-beta` sits at `0%`.",
		ExpectedMetrics: []string{
			"`Section 5.1`: Named rows `ClusterQueue: cq-alpha` = **`94%–100%`** (`16/16` TPUs) and `ClusterQueue: cq-beta` = **`0.00%`** (`0/16` TPUs), alongside `ClusterQueue Quotas (All)` = **`~50%`** (`16/32` TPUs).",
			"`Section 5.2`: Exact 4+4 bimodal wave split (`<=1s: 4` for Wave 1, `~T_wave` for Wave 2 where `T_wave = 20s / speedup`): `P50 <= 1.00s`, `AVG ≈ 0.5 * T_wave` (`~10s` at `1.0x`), `P90 ≈ 0.9 * T_wave` — matching `st01` identically because zero borrowing occurs.",
			"`Section 5.4`: **`EFFECTIVE SAT ≈ 47%–50%`** (`50.0%` zero-overhead ceiling; ~`45.5%` in a `45s` run because of wave-transition latency).",
		},
		MustNotHappen: []string{
			"`cq-alpha` using `> 16` TPUs (`> 100%` of its nominal quota) without a Cohort.",
			"`cq-beta` showing non-zero resource usage.",
		},
		Sec51Target:    "ClusterQueue: cq-alpha ~94%–100%, cq-beta 0%, All ~50%",
		Sec52Target:    "P50 <=1s, AVG ~0.5*T_wave (~10s @1x)",
		Sec53Target:    "0 evictions",
		Sec54Target:    "~47%–50% (50.0% theoretical)",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	// st17: Seamless Cohort Borrowing From Idle Peer (Twin of st16)
	inf, wf, ex = baseClusterInfra(baseInfraOpts{numNodes: 8}), nil, nil
	inf = append(inf, makeInfraEvent(makeCohort("cohort-shared")))
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-alpha", cqOpts{tpuQuota: 16, cpuQuota: common.IntPtr(64), memGiQuota: common.IntPtr(256), cohortName: "cohort-shared"})))
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-beta", cqOpts{tpuQuota: 16, cpuQuota: common.IntPtr(64), memGiQuota: common.IntPtr(256), cohortName: "cohort-shared"})))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-alpha", "cq-alpha")))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-beta", "cq-beta")))
	for i := 0; i < 8; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("js-alpha-%d", i), arrivalSec: 0.0, durationSec: 30.0, lq: "lq-alpha", cq: "cq-alpha"})
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st17",
		Slug:             "cohort-borrowing-idle-peer-no-reclaim",
		Category:         "4. Multi-CQ & Cohort Borrowing/Reclaim",
		Title:            "100% Cohort Borrowing From Idle Sister ClusterQueue (`200%` of Nominal Quota — Twin of st16)",
		FeatureFocus:     "Direct A/B twin of `st16` adding `cohortName: cohort-shared`: verifies `cq-alpha` reports `200%` of nominal quota while Cohort and Cluster report `100%`",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st17-cohort-borrowing-idle-peer-no-reclaim",
		SetupSummary:     "Identical two `16`-TPU CQs (`cq-alpha`, `cq-beta`) as `st16`, now joined in `cohort-shared`. 8 jobs (`32` TPUs total, `30s`) arrive in `cq-alpha` at `t=0s`; `0` jobs in `cq-beta`.",
		ExpectedBehavior: "`cq-alpha` immediately uses its own `16` nominal TPUs PLUS borrows all `16` idle TPUs from `cq-beta` (`32` TPUs total), admitting all 8 jobs at `t=0s` in a single `30s` wave with zero waiting and zero evictions.",
		ExpectedMetrics: []string{
			"`Section 5.1`: `cq-alpha` = **`~190%–200%`** (`32 / 16` nominal TPUs — proves `Section 5.1` does NOT falsely clamp individual borrowing CQs at `100%`), `cq-beta` = **`0.00%`**, and `Cohort: cohort-shared` / `ClusterQueue Quotas (All)` = **`~94%–100%`** (`32 / 32` TPUs).",
			"`Section 5.2`: `< 1.0s` (all 8 jobs admit immediately).",
			"`Section 5.4`: **`EFFECTIVE SAT ≈ 93%–100%`** (double `st16`'s `50%`).",
		},
		MustNotHappen: []string{
			"`Section 5.1` clamping `cq-alpha` at `100%` when it is actively borrowing `32/16` TPUs (`200%`).",
			"`Section 5.4` exceeding `100%` (`200%` is per-CQ nominal ratio only; physical cluster saturation is `32/32 = 100%`).",
		},
		Sec51Target:    "cq-alpha ~200%, Cohort ~100%",
		Sec52Target:    "< 1.0s",
		Sec53Target:    "0 evictions",
		Sec54Target:    "93%–100%",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	// st18: Instant Cohort Quota Reclaim on Lender Arrival (reclaimWithinCohort: Any)
	inf, wf, ex = baseClusterInfra(baseInfraOpts{numNodes: 8}), nil, nil
	inf = append(inf, makeInfraEvent(makeCohort("cohort-reclaim")))
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-borrower", cqOpts{tpuQuota: 16, cpuQuota: common.IntPtr(64), memGiQuota: common.IntPtr(256), cohortName: "cohort-reclaim", reclaimWithinCohort: "Any"})))
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-lender", cqOpts{tpuQuota: 16, cpuQuota: common.IntPtr(64), memGiQuota: common.IntPtr(256), cohortName: "cohort-reclaim", reclaimWithinCohort: "Any"})))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-borrower", "cq-borrower")))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-lender", "cq-lender")))
	for i := 0; i < 8; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("js-bor-%d", i), arrivalSec: 0.0, durationSec: 35.0, lq: "lq-borrower", cq: "cq-borrower"})
	}
	for i := 0; i < 4; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("js-lend-%d", i), arrivalSec: 9.0, durationSec: 20.0, lq: "lq-lender", cq: "cq-lender"})
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st18",
		Slug:             "cohort-reclaim-on-lender-arrival",
		Category:         "4. Multi-CQ & Cohort Borrowing/Reclaim",
		Title:            "Cohort Quota Reclaim When Lending Queue Submits Work (`reclaimWithinCohort: Any`)",
		FeatureFocus:     "Cross-CQ quota reclaim eviction (`4` borrowed jobs evicted at `t=9s` so `cq-lender` immediately reclaims its `16` nominal TPUs)",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st18-cohort-reclaim-on-lender-arrival",
		SetupSummary:     "8-node (`32`-TPU) cluster, `cohort-reclaim` (`cq-borrower`: `16` TPUs, `cq-lender`: `16` TPUs, `reclaimWithinCohort: Any`). At `t=0s`, `cq-borrower` starts 8 jobs (`32` TPUs, `35s`). At `t=9s`, `cq-lender` submits 4 jobs (`16` TPUs, `20s`).",
		ExpectedBehavior: "At `t=9s`, Kueue sees `cq-borrower` is over its `16`-TPU nominal quota (`using 32`) while `cq-lender` is under its `16`-TPU nominal quota (`using 0`). Kueue immediately evicts **exactly 4** of `cq-borrower`'s jobs (`cq-borrower`'s own `16`-TPU nominal quota is untouchable), admits all 4 `cq-lender` jobs within `<2s`, and re-admits the 4 evicted `cq-borrower` jobs as soon as capacity frees at `t=29s`.",
		ExpectedMetrics: []string{
			"`Section 5.3 (Total Evictions and Reclaims)`: **`4`** evictions (`Unique workloads evicted once = 4`).",
			"`Section 5.1`: From `0s–9s`, `cq-borrower = 200%, cq-lender = 0%`; from `9s–29s`, `cq-borrower = 100% (16/16), cq-lender = 100% (16/16)`.",
			"`Section 5.2`: `cq-lender` jobs wait **`< 2.0s`**.",
			"`Section 5.4`: **`~64%–71%`**. The 4 reclaimed `cq-borrower` jobs restart their full `35s` at `t=29s`, so the makespan is `64s` and the ceiling is `1,440 / (32 × 64) = 70.3%`.",
		},
		MustNotHappen: []string{
			"More than 4 `cq-borrower` workloads evicted (`cq-lender` may only reclaim its own `16` nominal TPUs, never invade `cq-borrower`'s `16` nominal TPUs).",
			"`cq-lender` jobs waiting until `t=35s` when `reclaimWithinCohort: Any`.",
		},
		Sec51Target:    "Cohort ~70%–79% AVG (100% until t=35s, then 50%; 77.3% theoretical)",
		Sec52Target:    "cq-lender wait < 2.0s",
		Sec53Target:    "4 reclaims (4 unique)",
		Sec54Target:    "~64%–71% (70.3% theoretical: 1,440 / 2,048 TPU-s)",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	// st19: Cohort Reclaim Disabled Control (reclaimWithinCohort: Never — Twin of st18)
	inf, wf, ex = baseClusterInfra(baseInfraOpts{numNodes: 8}), nil, nil
	inf = append(inf, makeInfraEvent(makeCohort("cohort-no-reclaim")))
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-borrower", cqOpts{tpuQuota: 16, cpuQuota: common.IntPtr(64), memGiQuota: common.IntPtr(256), cohortName: "cohort-no-reclaim", reclaimWithinCohort: "Never"})))
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-lender", cqOpts{tpuQuota: 16, cpuQuota: common.IntPtr(64), memGiQuota: common.IntPtr(256), cohortName: "cohort-no-reclaim", reclaimWithinCohort: "Never"})))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-borrower", "cq-borrower")))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-lender", "cq-lender")))
	for i := 0; i < 8; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("js-bor-%d", i), arrivalSec: 0.0, durationSec: 30.0, lq: "lq-borrower", cq: "cq-borrower"})
	}
	for i := 0; i < 4; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("js-lend-%d", i), arrivalSec: 9.0, durationSec: 20.0, lq: "lq-lender", cq: "cq-lender"})
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st19",
		Slug:             "cohort-reclaim-disabled-lender-waits",
		Category:         "4. Multi-CQ & Cohort Borrowing/Reclaim",
		Title:            "Non-Preemptive Cohort Borrowing (`reclaimWithinCohort: Never` — Twin of st18)",
		FeatureFocus:     "Direct A/B twin of `st18` with `reclaimWithinCohort: Never`: zero evictions, lender waits for borrowed leases to finish naturally",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st19-cohort-reclaim-disabled-lender-waits",
		SetupSummary:     "Identical cohort and arrivals as `st18`, changing `reclaimWithinCohort` from `Any` to `Never`.",
		ExpectedBehavior: "`cq-borrower` borrows all `32` TPUs at `t=0s`. When `cq-lender` submits 4 jobs at `t=9s`, `reclaimWithinCohort: Never` forbids killing running borrowers, so all 8 `cq-borrower` jobs finish cleanly at `t=30s` (`0` evictions), and `cq-lender`'s 4 jobs run from `t=30s` to `t=50s` (`wait ≈ 21s`).",
		ExpectedMetrics: []string{
			"`Section 5.3 (Evictions)`: Strictly **`0`** (vs `4` in `st18`).",
			"`Section 5.2`: `cq-lender` wait increases from `<2s` (`st18`) to **`~21s`**.",
			"`Section 5.4`: Zero wasted compute (`Excluded (preempted/reclaimed/failed): 0 [0 pods]`), `EFFECTIVE SAT ≈ 77%–82%` (`1,280 / 1,600 TPU-s`).",
		},
		MustNotHappen: []string{
			"Any reclaim eviction (`Section 5.3 > 0`) when `reclaimWithinCohort: Never`.",
		},
		Sec51Target:    "~77%–82% across 50s makespan",
		Sec52Target:    "cq-lender wait ~21s",
		Sec53Target:    "0 evictions",
		Sec54Target:    "~77%–82% (Excluded: 0)",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	// st20: Explicit borrowingLimit and lendingLimit Enforcement
	inf, wf, ex = baseClusterInfra(baseInfraOpts{numNodes: 8}), nil, nil
	inf = append(inf, makeInfraEvent(makeCohort("cohort-limits")))
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-capped", cqOpts{tpuQuota: 16, cpuQuota: common.IntPtr(96), memGiQuota: common.IntPtr(384), cohortName: "cohort-limits", tpuBorrowingLimit: common.IntPtr(8)})))
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-donor", cqOpts{tpuQuota: 16, cpuQuota: common.IntPtr(64), memGiQuota: common.IntPtr(256), cohortName: "cohort-limits", tpuLendingLimit: common.IntPtr(12)})))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-capped", "cq-capped")))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-donor", "cq-donor")))
	for i := 0; i < 8; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("js-cap-%d", i), arrivalSec: 0.0, durationSec: 22.0, lq: "lq-capped", cq: "cq-capped"})
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st20",
		Slug:             "borrowing-and-lending-limits-enforced",
		Category:         "4. Multi-CQ & Cohort Borrowing/Reclaim",
		Title:            "Explicit Asymmetric `borrowingLimit: 8` vs. `lendingLimit: 12` Cap Verification",
		FeatureFocus:     "Verifies `cq-capped` stops at exact `borrowingLimit: 8` (`16 + 8 = 24` TPUs = `150%` of nominal) even though `cq-donor` permits `lendingLimit: 12`",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st20-borrowing-and-lending-limits-enforced",
		SetupSummary:     "8-node (`32`-TPU) cluster, `cohort-limits`. `cq-capped` has `nominalQuota=16, borrowingLimit=8`; `cq-donor` has `nominalQuota=16, lendingLimit=12` (asymmetric so `borrowingLimit=8` is strictly the binding cap). 8 single-node (`4`-TPU, `22s`) jobs submitted to `cq-capped` at `t=0s`; `0` jobs in `cq-donor`.",
		ExpectedBehavior: "Wave 1 admits **6 jobs** (`24` TPUs = `16` nominal + `8` borrowed = `150%` of nominal quota) because `cq-capped`'s `borrowingLimit: 8` binds strictly below `cq-donor`'s `lendingLimit: 12`, leaving 2 physical nodes (`8` TPUs) idle and keeping 2 jobs queued for `22s`. Wave 2 runs those last 2 jobs (`8` TPUs) from `22s` to `44s`.",
		ExpectedMetrics: []string{
			"`Section 5.1 (cq-capped)`: Peak utilization hits **exact `150.0%`** (`24 / 16` TPUs) during Wave 1 and never exceeds `150%`.",
			"`Section 5.4 (Effective Saturation)`: `8 × 4 × 22 = 704 TPU-s` over `44s × 32 = 1,408 TPU-s` → **`EFFECTIVE SAT ≈ 47%–50%`** (Wave 1 = `75%`, Wave 2 = `25%`, average = `50%`).",
		},
		MustNotHappen: []string{
			"`cq-capped` utilization exceeding `150%` (`> 24` TPUs) in `Section 5.1` (would mean `borrowingLimit: 8` was ignored in favor of `lendingLimit: 12`).",
		},
		Sec51Target:    "cq-capped P90/P99 = 150.0% (24/16 TPUs)",
		Sec52Target:    "6 jobs ~0s, 2 jobs ~22s",
		Sec53Target:    "0 evictions",
		Sec54Target:    "~47%–50% (50.0% theoretical; Wave 1: 75%, Wave 2: 25%)",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	// =========================================================================
	// CATEGORY 5 (st21 - st25): Fair Sharing vs. No Fair Sharing
	// =========================================================================

	// st21: No Fair Sharing — First-Come Cohort Pool Starvation
	inf = append([]common.OrderedObj{
		makeInfraEvent(common.Obj(
			common.K("apiVersion", "config.kueue.x-k8s.io/v1beta2"),
			common.K("kind", "Configuration"),
		)),
	}, baseClusterInfra(baseInfraOpts{numNodes: 8})...)
	wf, ex = nil, nil
	inf = append(inf, makeInfraEvent(makeCohort("cohort-nofs", cohortOpts{tpuQuota: 32, cpuQuota: 128, memGiQuota: 512})))
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-hog", cqOpts{tpuQuota: 0, cpuQuota: common.IntPtr(0), memGiQuota: common.IntPtr(0), cohortName: "cohort-nofs"})))
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-victim", cqOpts{tpuQuota: 0, cpuQuota: common.IntPtr(0), memGiQuota: common.IntPtr(0), cohortName: "cohort-nofs"})))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-hog", "cq-hog")))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-victim", "cq-victim")))
	for i := 0; i < 8; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("js-hog-%d", i), arrivalSec: 0.0, durationSec: 28.0, lq: "lq-hog", cq: "cq-hog"})
	}
	for i := 0; i < 4; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("js-vic-%d", i), arrivalSec: 4.0, durationSec: 18.0, lq: "lq-victim", cq: "cq-victim"})
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st21",
		Slug:             "no-fair-sharing-fcfs-hogging",
		Category:         "5. Fair Sharing & Priority Thresholds",
		Title:            "Zero-Nominal Shared Pool Without Fair Sharing (First-Mover Monopolization, `--no-fair-sharing`)",
		FeatureFocus:     "Baseline control for `st22`: global Fair Sharing disabled (`Configuration` omitting `fairSharing` + `--no-fair-sharing`) on a shared `32`-TPU Cohort pool (`0` CQ nominal quotas, `reclaimWithinCohort: Never`)",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st21-no-fair-sharing-fcfs-hogging --no-fair-sharing",
		SetupSummary:     "8-node (`32`-TPU) cluster with global Fair Sharing disabled (`kind: Configuration` omitting `fairSharing` + `--no-fair-sharing`). All `32` TPUs live on `Cohort: cohort-nofs`; both `cq-hog` and `cq-victim` have `nominalQuota: 0` and `reclaimWithinCohort: Never`. `cq-hog` submits 8 jobs (`32` TPUs, `28s`) at `t=0s`; `cq-victim` submits 4 jobs (`16` TPUs, `18s`) at `t=4s`.",
		ExpectedBehavior: "`kueue-optimizer testrunner` deploys `kueue-controller-manager` with Fair Sharing disabled. `cq-hog` grabs 100% of the shared `32`-TPU cohort pool at `t=0s`. When `cq-victim` arrives at `t=4s`, both disabled Fair Sharing and `reclaimWithinCohort: Never` prevent cohort preemption, so `cq-victim` waits (`0` TPUs) for `24s` until `cq-hog` finishes at `t=28s`.",
		ExpectedMetrics: []string{
			"`Section 5.1 (Cohort: cohort-nofs)`: `AVG ≈ 75%–80%` (`80.4%` ceiling: `32/32` from `0s–28s`, `16/32` from `28s–46s`).",
			"`Section 5.2`: `cq-victim` jobs wait **`~24s`** while `cq-hog` jobs wait `~0s`.",
			"`Section 5.3`: **`0`** evictions.",
		},
		MustNotHappen: []string{
			"`cq-victim` preempting `cq-hog` when global Fair Sharing is disabled and both CQs have `0` nominal quota and `reclaimWithinCohort: Never`.",
		},
		Sec51Target:    "Cohort ~75%–80% (80.4% ceiling)",
		Sec52Target:    "cq-victim waits ~24s",
		Sec53Target:    "0 evictions",
		Sec54Target:    "~75%–81% (80.4% theoretical: 1,184 / 1,472 TPU-s)",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	// st22: Equal Fair Sharing 50/50 Split (1:1 Weights — Twin of st21)
	inf, wf, ex = baseClusterInfra(baseInfraOpts{numNodes: 8}), nil, nil
	inf = append(inf, makeInfraEvent(makeCohort("cohort-fs-eq", cohortOpts{tpuQuota: 32, cpuQuota: 128, memGiQuota: 512})))
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-team-a", cqOpts{tpuQuota: 0, cpuQuota: common.IntPtr(0), memGiQuota: common.IntPtr(0), cohortName: "cohort-fs-eq", fairSharingWeight: common.StrPtr("1"), reclaimWithinCohort: "Any"})))
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-team-b", cqOpts{tpuQuota: 0, cpuQuota: common.IntPtr(0), memGiQuota: common.IntPtr(0), cohortName: "cohort-fs-eq", fairSharingWeight: common.StrPtr("1"), reclaimWithinCohort: "Any"})))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-team-a", "cq-team-a")))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-team-b", "cq-team-b")))
	for i := 0; i < 12; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("js-ta-%02d", i), arrivalSec: 0.0, durationSec: 16.0, lq: "lq-team-a", cq: "cq-team-a"})
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("js-tb-%02d", i), arrivalSec: 0.0, durationSec: 16.0, lq: "lq-team-b", cq: "cq-team-b"})
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st22",
		Slug:             "equal-fair-sharing-50-50-split",
		Category:         "5. Fair Sharing & Priority Thresholds",
		Title:            "Equal-Weight (`1 : 1`) Cohort Fair Sharing Convergence Under Heavy Dual Backlog",
		FeatureFocus:     "Equal `fairSharing.weight: '1'` across `cq-team-a` and `cq-team-b` splitting `32` Cohort TPUs symmetrically (`16` vs `16`)",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st22-equal-fair-sharing-50-50-split",
		SetupSummary:     "8-node (`32`-TPU) cluster, `cohort-fs-eq` (`32` Cohort TPUs). `cq-team-a` (`weight: 1`) and `cq-team-b` (`weight: 1`) each submit 12 single-node (`4`-TPU, `16s`) jobs simultaneously at `t=0s` (24 jobs = `96` TPUs = 3 full cluster waves).",
		ExpectedBehavior: "Across all 3 waves (`0s–48s`), Kueue DRF fair sharing allocates `16` TPUs (`4` nodes) to `cq-team-a` and `16` TPUs (`4` nodes) to `cq-team-b` in every wave, producing balanced wait-time distributions and `kueue_cluster_queue_weighted_share` values.",
		ExpectedMetrics: []string{
			"`Section 1 Gauge (kueue_cluster_queue_weighted_share)`: `cq-team-a` and `cq-team-b` report balanced `AVG` weighted share.",
			"`Section 5.1 (Cohort: cohort-fs-eq)`: **`92%–100%`** (`32/32` TPUs full across all 3 waves).",
			"`Section 5.4 (Effective Saturation)`: **`90%–99%`** (all 24 jobs complete in `~48s`).",
		},
		MustNotHappen: []string{
			"Severe starvation of either team (one team taking `>75%` of cluster capacity across the run despite identical weights and simultaneous arrivals).",
		},
		Sec51Target:    "Cohort 92%–100% (50/50 split)",
		Sec52Target:    "Symmetric across both CQs (AVG ~16s)",
		Sec53Target:    "0 evictions",
		Sec54Target:    "90%–99%",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	// st23: Heavy Asymmetric Fair Sharing (7:1 Weight Ratio)
	inf, wf, ex = baseClusterInfra(baseInfraOpts{numNodes: 8}), nil, nil
	inf = append(inf, makeInfraEvent(makeCohort("cohort-fs-skew", cohortOpts{tpuQuota: 32, cpuQuota: 128, memGiQuota: 512})))
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-gold", cqOpts{tpuQuota: 0, cpuQuota: common.IntPtr(0), memGiQuota: common.IntPtr(0), cohortName: "cohort-fs-skew", fairSharingWeight: common.StrPtr("7"), reclaimWithinCohort: "Any"})))
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-bronze", cqOpts{tpuQuota: 0, cpuQuota: common.IntPtr(0), memGiQuota: common.IntPtr(0), cohortName: "cohort-fs-skew", fairSharingWeight: common.StrPtr("1"), reclaimWithinCohort: "Any"})))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-gold", "cq-gold")))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-bronze", "cq-bronze")))
	for i := 0; i < 14; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("js-gold-%02d", i), arrivalSec: 0.0, durationSec: 16.0, lq: "lq-gold", cq: "cq-gold"})
	}
	for i := 0; i < 6; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("js-bronze-%02d", i), arrivalSec: 0.0, durationSec: 16.0, lq: "lq-bronze", cq: "cq-bronze"})
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st23",
		Slug:             "heavy-asymmetric-fair-sharing-7-to-1",
		Category:         "5. Fair Sharing & Priority Thresholds",
		Title:            "Heavy Asymmetric `7 : 1` Fair Sharing (`cq-gold = 28 TPUs [87.5%]` vs `cq-bronze = 4 TPUs [12.5%]`)",
		FeatureFocus:     "Exact `7 : 1` weight ratio mapping onto 8 physical nodes (`7` nodes for `cq-gold`, `1` node for `cq-bronze`)",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st23-heavy-asymmetric-fair-sharing-7-to-1",
		SetupSummary:     "8-node (`32`-TPU) cluster, `cohort-fs-skew` (`32` Cohort TPUs). `cq-gold` has `fairSharing.weight: 7` (exact integer `7/8 = 28` TPUs = `7` nodes); `cq-bronze` has `fairSharing.weight: 1` (`1/8 = 4` TPUs = `1` node). At `t=0s`, `cq-gold` submits 14 jobs (`2` waves of `7`) and `cq-bronze` submits 6 jobs (`6` waves; `1` active during `0s–32s`, then `4` concurrent in `32s–48s`).",
		ExpectedBehavior: "Because `7 + 1 = 8` matches the 8-node cluster with zero rounding error, Kueue converges immediately (`< 1s`, using at most a few sub-second `InCohortFairSharing` convergence preemptions if parallel `t=0s` `JobSet` creation reconciles a `cq-bronze` job ahead of `cq-gold`) so `cq-gold` holds `7` nodes (`28` TPUs, `87.5%`) and finishes all 14 of its jobs in two clean waves (`~32s`). Meanwhile, `cq-bronze` holds `1` node (`4` TPUs, `12.5%`) during `0s–32s` and then inherits the idle cohort from `t=32s` onward to drain its remaining 4 jobs concurrently (`32s–48s`).",
		ExpectedMetrics: []string{
			"`Section 1 Gauge (kueue_admitted_active_workloads)` & `Section 5.1`: During `0s–32s`, `cq-gold` holds `P50 = 87.50% (cohort)` (`7` jobs) while `cq-bronze` holds `P50 = 12.50% (cohort)` (`1` job).",
			"`Section 5.1 (Cohort: cohort-fs-skew)`: `P50 = 100.00%`, `AVG ≈ 80%–92%`.",
			"`Section 5.4 (Effective Saturation)`: `20 × 4 × 16 = 1,280 TPU-s` over `~49s–52s` → **`EFFECTIVE SAT ≈ 76%–85%`**.",
		},
		MustNotHappen: []string{
			"`cq-bronze` holding `4` nodes (`50%`) throughout `0s–32s` despite having `1/7th` the weight of `cq-gold`.",
		},
		Sec51Target:    "Cohort ~80%–92% (87.5% vs 12.5% in 0s–32s)",
		Sec52Target:    "cq-gold finishes all 14 in 2 waves (~32s)",
		Sec53Target:    "0 steady-state (<= 6 t=0s convergence FairSharing)",
		Sec54Target:    "~76%–85%",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	// st24: Heavy 6-ClusterQueue Geometric Fair-Sharing Hierarchy
	inf, wf, ex = baseClusterInfra(baseInfraOpts{numNodes: 16}), nil, nil
	inf = append(inf, makeInfraEvent(makeCohort("cohort-geo6", cohortOpts{tpuQuota: 64, cpuQuota: 256, memGiQuota: 1024})))
	weights := []int{1, 2, 4, 8, 16, 32}
	for idxQ, w := range weights {
		cqN := fmt.Sprintf("cq-geo-%d", idxQ)
		lqN := fmt.Sprintf("lq-geo-%d", idxQ)
		inf = append(inf, makeInfraEvent(makeClusterQueue(cqN, cqOpts{
			tpuQuota: 0, cpuQuota: common.IntPtr(0), memGiQuota: common.IntPtr(0),
			cohortName: "cohort-geo6", fairSharingWeight: common.StrPtr(strconv.Itoa(w)), reclaimWithinCohort: "Any",
		})))
		inf = append(inf, makeInfraEvent(makeLocalQueue(lqN, cqN)))
	}
	for idxQ := len(weights) - 1; idxQ >= 0; idxQ-- {
		cqN := fmt.Sprintf("cq-geo-%d", idxQ)
		lqN := fmt.Sprintf("lq-geo-%d", idxQ)
		for j := 0; j < 6; j++ {
			addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("js-g%d-%d", idxQ, j), arrivalSec: 0.0, durationSec: 15.0, lq: lqN, cq: cqN})
		}
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st24",
		Slug:             "geometric-6cq-fair-sharing-hierarchy",
		Category:         "5. Fair Sharing & Priority Thresholds",
		Title:            "Heavy 6-ClusterQueue Geometric Fair-Sharing Hierarchy (`Weights 1, 2, 4, 8, 16, 32`)",
		FeatureFocus:     "Multi-queue DRF stress test across 6 simultaneously backlogged ClusterQueues spanning a 32x weight range",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st24-geometric-6cq-fair-sharing-hierarchy",
		SetupSummary:     "16-node (`64`-TPU) cluster, `cohort-geo6` (`64` Cohort TPUs). Six ClusterQueues `cq-geo-0` .. `cq-geo-5` with geometric weights `1, 2, 4, 8, 16, 32` each submit 6 single-node (`4`-TPU, `15s`) jobs simultaneously at `t=0s` (`36` jobs = `144` TPUs = `2.25` cluster waves).",
		ExpectedBehavior: "Highest-weight queues (`cq-geo-5` weight `32`: `6` jobs, `cq-geo-4` weight `16`: `6` jobs, `cq-geo-3` weight `8`: `3` jobs, `cq-geo-2` weight `4`: `1` job = `16` nodes) saturate Wave 1 (`0s–15s`), medium/lower weights (`cq-geo-3`, `cq-geo-2`, `cq-geo-1`, `cq-geo-0`) fill all 16 nodes in Wave 2 (`15s–30s`), and the remaining 4 lowest-weight jobs (`cq-geo-0`, `cq-geo-1`) drain in Wave 3 (`30s–45s`).",
		ExpectedMetrics: []string{
			"`Section 1 Gauge`: All 6 `cq-geo-*` queues appear in `kueue_cluster_queue_status{status='active'} = 1` and `kueue_cluster_queue_weighted_share`.",
			"`Section 5.1 (Cohort: cohort-geo6)`: `P50 = 100.00%`, `AVG ≈ 70%–86%` across the 3-wave drain (`100%` in Waves 1 & 2, `25%` in final 4-job tail Wave 3).",
			"`Section 5.4 (Effective Saturation)`: **`~68%–80%`** (`36 × 4 × 15 = 2,160 TPU-s` over `~46s–49s × 64 TPUs`; `75.0%` ideal zero-overhead theoretical).",
		},
		MustNotHappen: []string{
			"`cq-geo-0` (`weight 1`) completing all 6 jobs ahead of `cq-geo-5` (`weight 32`).",
			"Any of the 6 CQs missing from `Section 1` or `Section 5.1` tables.",
		},
		Sec51Target:    "Cohort P50=100%, AVG ~70%–86%",
		Sec52Target:    "Wait inversely proportional to weight",
		Sec53Target:    "0 steady-state (<= 6 t=0s convergence FairSharing)",
		Sec54Target:    "~68%–80% (2,160 TPU-s work)",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	// st25: Cohort Borrow Priority Threshold Gating
	inf = baseClusterInfra(baseInfraOpts{
		numNodes:        8,
		priorityClasses: []prioPair{{"p-low", 100}, {"p-mid", 600}, {"p-high", 800}, {"p-vip", 900}},
	})
	wf, ex = nil, nil
	inf = append(inf, makeInfraEvent(makeCohort("cohort-thresh", cohortOpts{tpuQuota: 16, cpuQuota: 64, memGiQuota: 256})))
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-main", cqOpts{
		tpuQuota: 8, cpuQuota: common.IntPtr(32), memGiQuota: common.IntPtr(128), cohortName: "cohort-thresh",
		withinCQ: "LowerPriority", reclaimWithinCohort: "LowerPriority", borrowPolicy: common.StrPtr("LowerPriority"), borrowMaxPrioThreshold: common.IntPtr(500),
	})))
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-peer", cqOpts{
		tpuQuota: 8, cpuQuota: common.IntPtr(32), memGiQuota: common.IntPtr(128), cohortName: "cohort-thresh",
		withinCQ: "LowerPriority", reclaimWithinCohort: "LowerPriority", borrowPolicy: common.StrPtr("LowerPriority"), borrowMaxPrioThreshold: common.IntPtr(500),
	})))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-main", "cq-main")))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-peer", "cq-peer")))
	for i := 0; i < 4; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("js-peer-mid-%d", i), arrivalSec: 0.0, durationSec: 28.0, lq: "lq-peer", cq: "cq-peer", prio: "p-mid"})
	}
	for i := 0; i < 4; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("js-peer-low-%d", i), arrivalSec: 0.0, durationSec: 28.0, lq: "lq-peer", cq: "cq-peer", prio: "p-low"})
	}
	for i := 0; i < 4; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("js-main-vip-%d", i), arrivalSec: 8.0, durationSec: 18.0, lq: "lq-main", cq: "cq-main", prio: "p-vip"})
	}
	for i := 0; i < 2; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("js-main-high-%d", i), arrivalSec: 10.0, durationSec: 18.0, lq: "lq-main", cq: "cq-main", prio: "p-high"})
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st25",
		Slug:             "borrow-within-cohort-priority-threshold",
		Category:         "5. Fair Sharing & Priority Thresholds",
		Title:            "Classical Cohort Borrowing Preemption With `maxPriorityThreshold: 500` (`--no-fair-sharing`)",
		FeatureFocus:     "Tests Classical Preemption (`--no-fair-sharing`) `InCohortReclaimWhileBorrowing` + `maxPriorityThreshold: 500` ceiling across peer ClusterQueues",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st25-borrow-within-cohort-priority-threshold --no-fair-sharing",
		SetupSummary:     "8-node (`32`-TPU) cluster, `cohort-thresh` (`16` shared Cohort TPUs + `cq-main`: `8` TPUs + `cq-peer`: `8` TPUs = `32` TPUs) configured with `borrowWithinCohort: {policy: LowerPriority, maxPriorityThreshold: 500}` under `--no-fair-sharing`. At `t=0s`, `cq-peer` starts 4 `p-mid (600 > 500)` + 4 `p-low (100 <= 500)` jobs (`32` TPUs = `400%` of `cq-peer` nominal, `28s`). At `t=8s`, `cq-main` submits 4 `p-vip (900)` jobs (`16` TPUs = `200%` of `cq-main` nominal, `18s`), followed at `t=10s` by 2 `p-high (800)` jobs (`8` TPUs, `18s`).",
		ExpectedBehavior: "At `t=8s`, `cq-main`'s first 2 `p-vip` jobs reclaim `cq-main`'s `8` nominal TPUs (`InCohortReclamation = 2`), AND its next 2 `p-vip` jobs borrow `8` shared Cohort TPUs (`cq-main = 200%`) by preempting `cq-peer`'s remaining 2 `p-low (100 <= 500)` jobs via **`InCohortReclaimWhileBorrowing = 2`**. At `t=10s`, `cq-main`'s 2 `p-high (800)` jobs attempt to borrow further (`24/8 = 300%`) against `cq-peer` (`16/8 = 200%`), but because `p-mid (600) > maxPriorityThreshold (500)`, `p-mid` is protected from preemption while `cq-main` borrows — forcing `p-high (800)` to wait `~16s` until `t=26s`.",
		ExpectedMetrics: []string{
			"`Section 5.1 (ClusterQueue: cq-main)`: Reaches **`P90 / P99 = 200.00%`** (`16/8` TPUs = `8` nominal + `8` borrowed via preemption).",
			"`Section 5.2`: `p-vip (900)` wait `< 3.0s` across all 4 jobs, whereas `p-high (800)` waits `~15s–19s` behind threshold-protected `p-mid (600)`.",
			"`Section 5.3 (Evictions)`: **`4`** evictions of `p-low` (`2` `InCohortReclamation` + `2` `InCohortReclaimWhileBorrowing`) and **`0`** evictions of `p-mid`.",
			"`Section 5.4`: **`~67%–75%`**. The 4 evicted `p-low` jobs restart their full `28s` at `t=26s–28s`, so the makespan is `56s` and the ceiling is `1,328 / (32 × 56) = 74.1%`.",
		},
		MustNotHappen: []string{
			"`cq-main` capped at `100%` (`8` TPUs) failing to emit `InCohortReclaimWhileBorrowing` against `p-low (100)`.",
			"Any `p-mid (600 > 500)` workload being evicted while `cq-main` is borrowing.",
		},
		Sec51Target:    "cq-main P90/P99 = 200%, Cohort ~78%–88%",
		Sec52Target:    "p-vip < 3.0s vs p-high ~16s",
		Sec53Target:    "4 p-low evictions (2 Reclaim + 2 ReclaimWhileBorrowing), 0 p-mid",
		Sec54Target:    "~67%–75% (74.1% theoretical: 1,328 / 1,792 TPU-s)",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	// =========================================================================
	// CATEGORY 6 (st26 - st30): Tricky Accounting, Secondary Bottlenecks & Edge Cases
	// =========================================================================

	// st26: Pre-existing t0 Running Pods in infra-pods (kueue.x-k8s.io/exclude=true)
	inf, wf, ex = baseClusterInfra(baseInfraOpts{numNodes: 8}), nil, nil
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-coexist", cqOpts{tpuQuota: 16, cpuQuota: common.IntPtr(64), memGiQuota: common.IntPtr(256)})))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-coexist", "cq-coexist")))
	for i := 0; i < 4; i++ {
		inf = append(inf, makeInitialPodEvents(initialPodOpts{
			podName:      fmt.Sprintf("legacy-pod-%d", i),
			nodeName:     fmt.Sprintf("st-node-%02d", i),
			remainingSec: common.Float64Ptr(28.0),
			tpuReq:       common.IntPtr(4),
		})...)
	}
	for i := 0; i < 4; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("js-kueue-%d", i), arrivalSec: 0.0, durationSec: 32.0, lq: "lq-coexist", cq: "cq-coexist"})
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st26",
		Slug:             "t0-initial-running-pods-baseline",
		Category:         "6. Tricky Accounting & Edge Cases",
		Title:            "Coexistence With Pre-Existing `t0` Unmanaged Pods (`infra-pods` Namespace)",
		FeatureFocus:     "Verifies `infra-pods` (`kueue.x-k8s.io/exclude=true`) placement on `st-node-00..03` alongside Kueue jobs on `st-node-04..07`",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st26-t0-initial-running-pods-baseline",
		SetupSummary:     "8-node (`32`-TPU) cluster. At `t0`, 4 pre-existing unmanaged pods (`legacy-pod-0..3`, `4` TPUs each = `16` TPUs, `28s` remaining runtime) occupy `st-node-00..03`. `cq-coexist` (`16` TPUs) receives 4 Kueue jobs (`16` TPUs, `32s`) at `t=0s`.",
		ExpectedBehavior: "`kueue-optimizer testrunner` creates namespace `infra-pods` with label `kueue.x-k8s.io/exclude: 'true'`, places all 4 `legacy-pod-*` onto `st-node-00..03` (`Initial Infra Pods: 4`), and schedules all 4 Kueue `JobSet` pods onto `st-node-04..07` with zero node resource collisions. In `Section 5.4`, both the 4 Kueue-managed workloads (`Qualifying Workloads: 4`) and the 4 pre-existing `infra-pods` (`Initial Infra Pods: 4`) are accounted for (`32/32` TPUs = **`~88%–96%`** effective uninterrupted cluster saturation).",
		ExpectedMetrics: []string{
			"`Execution Summary`: `Initial Infra Pods: 4` and `KWOK Pods Status: ... succeeded=8` (`4` initial + `4` JobSet pods).",
			"`Section 5.1 (cq-coexist)`: **`94%–100%`** (`16/16` TPUs; the first `~2s` of the run are sampled before Kueue has published the first admissions).",
			"`Section 5.4 (Effective Saturation)`: **`~88%–96%`** (`8` total pods × `4` TPUs / `32` cluster TPUs = `4` Kueue workloads + `4` initial `infra-pods`), with `Qualifying Workloads: 4` and `Initial Infra Pods: 4` confirming zero rogue Kueue `Workload` objects were created for `infra-pods` while full physical cluster occupancy is captured.",
		},
		MustNotHappen: []string{
			"`Initial Infra Pods: 0` or Kueue pods colliding onto `st-node-00..03` while `legacy-pod-*` hold all `4` TPUs on those nodes.",
			"Kueue creating rogue `Workload` objects for pods in `infra-pods`.",
		},
		Sec51Target:    "94%–100% (16/16 CQ TPUs)",
		Sec52Target:    "< 1.0s",
		Sec53Target:    "0 evictions",
		Sec54Target:    "~88%–96% (4 Kueue + 4 infra-pods = 32/32 TPUs)",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	// st27: Memory/CPU Secondary Resource Bottleneck (100% Memory, 25% TPU)
	inf = baseClusterInfra(baseInfraOpts{numNodes: 8, tpuPerNode: common.IntPtr(8), cpuPerNode: 16, memGiPerNode: 64})
	wf, ex = nil, nil
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-membnd", cqOpts{tpuQuota: 64, cpuQuota: common.IntPtr(128), memGiQuota: common.IntPtr(512)})))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-membnd", "cq-membnd")))
	for i := 0; i < 8; i++ {
		addJob(&wf, &ex, jobOpts{
			name: fmt.Sprintf("js-mem-%d", i), arrivalSec: 0.0, durationSec: 35.0, lq: "lq-membnd", cq: "cq-membnd",
			tpuPerPod: common.IntPtr(2), cpuPerPod: 16, memGiPerPod: 64,
		})
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st27",
		Slug:             "cpu-memory-secondary-bottleneck",
		Category:         "6. Tricky Accounting & Edge Cases",
		Title:            "Multi-Resource Bottleneck Inversion (`cpu` & `memory` at `100%`, `google.com/tpu` at `25%`)",
		FeatureFocus:     "Per-resource reporting across `cpu`, `memory`, `pods`, and `google.com/tpu` in Sections `5.1` and `5.4` when non-TPU host memory/CPU saturates the cluster",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st27-cpu-memory-secondary-bottleneck",
		SetupSummary:     "8-node cluster where each node has `8` TPUs (`64` total), `16` CPUs (`128` total), and `64Gi` RAM (`512Gi` total). 8 jobs arrive at `t=0s` requesting `16` CPU + `64Gi` RAM (`100%` of host CPU/RAM) but only `2` TPUs (`25%` of host TPUs) for `35s`.",
		ExpectedBehavior: "All 8 jobs admit at `t=0s` (1 pod per node), saturating **100%** of cluster `cpu` (`128/128`) and `memory` (`512Gi/512Gi`) while utilizing **exact 25.0%** (`16/64`) of `google.com/tpu`.",
		ExpectedMetrics: []string{
			"`Section 5.1` & `Section 5.4` per-resource rows: `cpu` = **`93%–100%`**, `memory` = **`93%–100%`**, `google.com/tpu` = **`23%–26%`** (`16/64` TPUs), and `pods` = **`~0.9%`** (`8/880` pods).",
		},
		MustNotHappen: []string{
			"`memory` (binary `Gi` IEC units: `512Gi = 549,755,813,888` bytes) or `cpu` mis-scaled by `1000x` or `1024/1000` unit conversion bugs.",
			"All resource rows reporting identical percentages when `cpu/memory = 100%` and `tpu = 25%`.",
		},
		Sec51Target:    "cpu/mem ~93%–100%, tpu ~23%–26%",
		Sec52Target:    "< 1.0s",
		Sec53Target:    "0 evictions",
		Sec54Target:    "cpu/mem ~96%, tpu ~24%–25%",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	// st28: InitContainer Max-Request & Pod Overhead Accounting
	inf, wf, ex = baseClusterInfra(baseInfraOpts{numNodes: 8}), nil, nil
	inf = append(inf, makeInfraEvent(common.Obj(
		common.K("apiVersion", "node.k8s.io/v1"),
		common.K("kind", "RuntimeClass"),
		common.K("metadata", common.Obj(common.K("name", "st-overhead-rc"))),
		common.K("handler", "kwok"),
		common.K("overhead", common.Obj(common.K("podFixed", common.Obj(common.K("cpu", "2"))))),
	)))
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-init", cqOpts{tpuQuota: 32, cpuQuota: common.IntPtr(128), memGiQuota: common.IntPtr(512)})))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-init", "cq-init")))
	for i := 0; i < 8; i++ {
		addJob(&wf, &ex, jobOpts{
			name: fmt.Sprintf("js-init-%d", i), arrivalSec: 0.0, durationSec: 35.0, lq: "lq-init", cq: "cq-init",
			tpuPerPod: common.IntPtr(2), cpuPerPod: 6, initTPU: common.IntPtr(4), overheadCPU: common.IntPtr(2),
		})
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st28",
		Slug:             "init-container-and-pod-overhead",
		Category:         "6. Tricky Accounting & Edge Cases",
		Title:            "Kubernetes `initContainers` High-Water Mark & `spec.overhead` Resource Formula",
		FeatureFocus:     "Verifies `effective_req = max(max(initContainers), sum(containers)) + overhead` in `Section 5.4` matches Kueue `Section 5.1`",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st28-init-container-and-pod-overhead",
		SetupSummary:     "8-node (`32`-TPU, `128`-CPU) cluster. Each of 8 jobs (`35s`) defines an `initContainer` requesting `4` TPUs + a main `container` requesting only `2` TPUs (`effective = max(4, 2) = 4` TPUs), plus `6` container CPUs + `2` `spec.overhead.cpu` (`effective = 6 + 2 = 8` CPUs = `50%` of node's `16` CPUs).",
		ExpectedBehavior: "Both Kueue (`Section 5.1`) and `pkg/metrics` (`Section 5.4`) apply the exact Kubernetes pod resource formula (`max(initContainers, sum(containers)) + overhead`), reporting **`100%` TPU saturation** (`8 × 4 = 32` TPUs, NOT `8 × 2 = 16` = `50%`) and **`50%` CPU saturation** (`8 × (6+2) = 64 / 128` CPUs, NOT `48/128 = 37.5%`).",
		ExpectedMetrics: []string{
			"`Section 5.1` & `Section 5.4`: `google.com/tpu` = **`93%–100%`** (`32/32` TPUs), `cpu` = **`46%–50%`** (`64/128` CPUs).",
		},
		MustNotHappen: []string{
			"`Section 5.4` ignoring `initContainers` and reporting only `50%` TPU saturation (`16/32` from main container alone) while `Section 5.1` reports `100%`.",
			"`Section 5.4` summing `initContainer + container` (`4 + 2 = 6` TPUs = `150%`) instead of taking `max(4, 2) = 4`.",
		},
		Sec51Target:    "tpu ~93%–100%, cpu ~46%–50%",
		Sec52Target:    "< 1.0s",
		Sec53Target:    "0 evictions",
		Sec54Target:    "tpu ~96% (32/32), cpu ~48% (64/128)",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	// st29: Multi-Role Heterogeneous JobSet (CPU Coordinator + Multi-TPU Worker PodSets)
	inf, wf, ex = baseClusterInfra(baseInfraOpts{numNodes: 8}), nil, nil
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-mrole", cqOpts{tpuQuota: 32, cpuQuota: common.IntPtr(128), memGiQuota: common.IntPtr(512)})))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-mrole", "cq-mrole")))
	for i := 0; i < 2; i++ {
		addJob(&wf, &ex, jobOpts{
			name: fmt.Sprintf("js-dist-train-%d", i), arrivalSec: 0.0, durationSec: 35.0, lq: "lq-mrole", cq: "cq-mrole",
			numPods: 4, tpuPerPod: common.IntPtr(4), cpuPerPod: 4, extraCoordinator: true,
		})
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st29",
		Slug:             "multi-role-heterogeneous-jobset",
		Category:         "6. Tricky Accounting & Edge Cases",
		Title:            "Multi-Role Heterogeneous `JobSet` (`1` CPU Coordinator + `4` TPU Workers per JobSet)",
		FeatureFocus:     "Accumulation across multiple `spec.podSets` (`coord` with `0` TPUs + `w` with `4×4=16` TPUs) inside a single Kueue `Workload`",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st29-multi-role-heterogeneous-jobset",
		SetupSummary:     "8-node (`32`-TPU, `128`-CPU) cluster. 2 multi-role `JobSet`s (`js-dist-train-0`, `js-dist-train-1`, `35s` duration), each containing two `replicatedJobs`: `coord` (`1` pod × `0` TPUs, `4` CPUs) and `w` (`4` pods × `4` TPUs, `4` CPUs). Total across both JobSets: `2` workloads, `10` pods (`2` coordinators + `8` workers), `32/32` TPUs (`100%`), `40/128` CPUs (`31.25%`).",
		ExpectedBehavior: "Both JobSets admit immediately at `t=0s`, launching all `10` pods across the 8 nodes and running to completion at `t=35s`.",
		ExpectedMetrics: []string{
			"`Execution Summary`: `Workflows Submitted: 2/2`, `Workloads Status: ... finished=2`, `KWOK Pods Status: ... succeeded=10`.",
			"`Section 5.4`: Subtitle shows `Qualifying Workloads: 2 (completed=2 [10 pods] ...)`. `google.com/tpu` = **`93%–100%`** (`32/32` TPUs), `cpu` = **`~29%–32%`** (`40/128` CPUs).",
		},
		MustNotHappen: []string{
			"`Section 5.4` reading only `podSets[0]` (`coord` = `0` TPUs) and reporting **`0.00%` TPU saturation**.",
			"`Section 5.4` multiplying `coord` resources by `10` pods (`0` TPUs) or `w` resources by `10` pods (`40` TPUs > `32` cluster cap = `125%`).",
		},
		Sec51Target:    "tpu ~93%–100%, cpu ~29%–31.25%",
		Sec52Target:    "< 1.0s",
		Sec53Target:    "0 evictions",
		Sec54Target:    "tpu ~96% (2 workloads, 10 pods)",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	// st30: Permanently Inadmissible Oversized Workload Rejection & Non-Inflation
	inf, wf, ex = baseClusterInfra(baseInfraOpts{numNodes: 8}), nil, nil
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-guard", cqOpts{tpuQuota: 32, cpuQuota: common.IntPtr(128), memGiQuota: common.IntPtr(512)})))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-guard", "cq-guard")))
	for i := 0; i < 4; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("js-valid-%d", i), arrivalSec: 0.0, durationSec: 35.0, lq: "lq-guard", cq: "cq-guard", numPods: 1, tpuPerPod: common.IntPtr(4)})
	}
	for i := 0; i < 2; i++ {
		addJob(&wf, &ex, jobOpts{name: fmt.Sprintf("js-oversized-%d", i), arrivalSec: 1.0, durationSec: 35.0, lq: "lq-guard", cq: "cq-guard", numPods: 16, tpuPerPod: common.IntPtr(4)})
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st30",
		Slug:             "inadmissible-oversized-workload-rejection",
		Category:         "6. Tricky Accounting & Edge Cases",
		Title:            "Permanently Inadmissible Oversized Workloads (`64` TPUs Requested on a `32`-TPU Cluster)",
		FeatureFocus:     "Graceful handling of permanently `inadmissible` jobs (`Unadmitted: 2 [32 pods]`) without hang, crash, or saturation inflation",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st30-inadmissible-oversized-workload-rejection --duration 42s",
		SetupSummary:     "8-node (`32`-TPU) cluster, `cq-guard` (`32` TPUs). 4 valid 1-node (`4`-TPU, `35s`) jobs arrive at `t=0s` (`16` TPUs = `50%` of cluster), plus 2 impossible 16-node (`64`-TPU) jobs at `t=1s` that exceed both CQ quota and physical cluster size (bounded by `--duration 42s`).",
		ExpectedBehavior: "All 4 valid jobs admit at `t=0s` and complete cleanly at `t=35s`. Both `js-oversized-*` workloads remain permanently `Pending` (`status=inadmissible` in `kueue_pending_workloads`) until `--duration 42s` concludes the test.",
		ExpectedMetrics: []string{
			"`Execution Summary`: `Workloads Status: admitted=0, pending=2, finished=4` (surfacing the 2 unrunnable workloads).",
			"`Section 1 Gauge (kueue_pending_workloads{status='inadmissible'})`: Constant `2.00` throughout the run.",
			"`Section 5.4 (Effective Saturation)`: Subtitle shows `Qualifying Workloads: 4 (completed=4 [4 pods], active_at_end=0 [0 pods]) | Excluded (preempted/reclaimed/failed): 0 [0 pods] | Unadmitted: 2 [32 pods]`. `EFFECTIVE SAT` reflects ONLY the 4 completed valid jobs (`560 / 1,344 TPU-s ≈ 40%–45%`).",
		},
		MustNotHappen: []string{
			"Unadmitted `64`-TPU workloads being counted as `Active at End` (which would push `EFFECTIVE SAT` above `400%`).",
			"`kueue-optimizer testrunner` or `pkg/metrics` crashing when workloads have `status.admission == None`.",
		},
		Sec51Target:    "~40%–45% (16/32 TPUs for 35s of 42s)",
		Sec52Target:    "Valid jobs < 1.0s",
		Sec53Target:    "0 evictions",
		Sec54Target:    "~40%–45% (Unadmitted: 2 [32 pods])",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	return scenarios
}
