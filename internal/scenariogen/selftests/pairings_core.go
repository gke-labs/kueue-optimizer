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

var corePairings = map[string][]scenarioPairing{
	"st01": {
		{
			PeerID:       "st02",
			Relationship: "Quota Ceiling vs. Full Cluster Capacity Pair",
			KnobChanged:  "`cq-half` nominal quota (`16` TPUs = `50%` of cluster) in `st01` vs. `cq-full` (`32` TPUs = `100%` of cluster) in `st02`.",
			CrossCheck:   "`Sec 5.1 AVG` MUST be `~94%–100%` in BOTH `st01` (`16/16`) and `st02` (`32/32`), whereas `Sec 5.4 EFFECTIVE SAT` MUST drop by half from `~93%–100%` (`st02`) to `~47%–50%` (`st01`), proving `Sec 5.1` normalizes by CQ nominal quota while `Sec 5.4` normalizes by physical cluster capacity.",
		},
		{
			PeerID:       "st16",
			Relationship: "Single Quota-Capped CQ vs. Two Isolated CQs Equivalence Pair",
			KnobChanged:  "Single `16`-TPU CQ (`st01`) vs. two isolated `16`-TPU CQs (`cq-alpha`, `cq-beta`, no cohort) where only `cq-alpha` receives load (`st16`).",
			CrossCheck:   "Both runs execute the exact same 2 waves of 4 jobs (`40s` total) and MUST yield virtually identical `Sec 5.4 EFFECTIVE SAT ≈ 47%–50%` (`50.0%` theoretical) and `Sec 5.2 AVG ≈ 10s`.",
		},
	},
	"st02": {
		{
			PeerID:       "st01",
			Relationship: "Linear Saturation Scaling Ladder (`100%` vs. `50%`)",
			KnobChanged:  "`32`-TPU full-cluster quota (`st02`) vs. `16`-TPU half-cluster quota (`st01`).",
			CrossCheck:   "`Sec 5.4(st02) / Sec 5.4(st01) ≈ 2.0x` (`~96%` vs. `~50%`) with `0` evictions in both.",
		},
		{
			PeerID:       "st03",
			Relationship: "Linear Saturation Scaling Ladder (`100%` vs. `25%`)",
			KnobChanged:  "`8` single-node jobs (`32` TPUs, `st02`) vs. `2` single-node jobs (`8` TPUs, `st03`) under the same unrestricted `32`-TPU quota.",
			CrossCheck:   "`Sec 5.4(st02) / Sec 5.4(st03) ≈ 4.0x` (`~96%` vs. `~24%`) and `Sec 5.1(st02) / Sec 5.1(st03) ≈ 4.0x`.",
		},
	},
	"st03": {
		{
			PeerID:       "st02",
			Relationship: "Demand-Limited `25%` vs. Full `100%` Baseline Pair",
			KnobChanged:  "Submitted job count (`2` vs. `8` single-node `35s` jobs) with identical `32`-TPU cluster and CQ quota.",
			CrossCheck:   "In both `st03` and `st02`, `|Sec 5.1 AVG - Sec 5.4 EFFECTIVE SAT| <= 4%`, confirming agreement between Prometheus quota gauges and snapshot-based saturation when `quota == cluster_capacity` and `evictions == 0`.",
		},
		{
			PeerID:       "st01",
			Relationship: "Demand-Limited (`st03`) vs. Quota-Limited (`st01`) Contrast Pair",
			KnobChanged:  "`st03` has `32`-TPU quota with `8`-TPU demand (`Sec 5.1 ≈ Sec 5.4 ≈ 25%`); `st01` has `16`-TPU quota with `32`-TPU demand (`Sec 5.1 ≈ 100%`, `Sec 5.4 ≈ 50%`).",
			CrossCheck:   "Cross-examining `st03` vs. `st01` verifies whether an idle cluster is starved of incoming demand (`Sec 5.1` low) or bottlenecked by CQ quota configuration (`Sec 5.1 ≈ 100%` while `Sec 5.4` low).",
		},
	},
	"st04": {
		{
			PeerID:       "st02",
			Relationship: "Multi-Pod (`2x4` + `4x4` TPUs) vs. Single-Pod (`8x4` TPUs) Iso-Capacity Pair",
			KnobChanged:  "`3` multi-pod JobSets totaling `8` pods (`32` TPUs, `st04`) vs. `8` single-pod JobSets totaling `8` pods (`32` TPUs, `st02`).",
			CrossCheck:   "`Sec 5.4 EFFECTIVE SAT` for `google.com/tpu` MUST be `93%–100%` in BOTH `st04` and `st02`, proving per-pod TPU requests are multiplied by `num_pods` and parent/child JobSet workloads are never double-counted.",
		},
		{
			PeerID:       "st29",
			Relationship: "Homogeneous Multi-Pod (`st04`) vs. Heterogeneous Multi-Role (`st29`) JobSet Pair",
			KnobChanged:  "Single `replicatedJob` (`w`) per JobSet in `st04` vs. dual `replicatedJobs` (`coord` with `0` TPUs + `w` with `4` TPUs/pod) in `st29`.",
			CrossCheck:   "Both scenarios pack `32/32` cluster TPUs (`Sec 5.4 ≈ 93%–100%`), while `st29` reports `10` total succeeded pods (`2` CPU coordinators + `8` TPU workers) vs. `8` pods in `st04`.",
		},
	},
	"st05": {
		{
			PeerID:       "st35",
			Relationship: "Scheduled Active-at-End (`st05`) vs. Infinite `t0` `PodGroup` Active-at-End (`st35`) Pair",
			KnobChanged:  "`st05` (`--duration 42s`) runs 4 long `120s` scheduled JobSets active at `t_end`, whereas `st35` (`--duration 40s`) runs 4 infinite `t0` `PodGroup`s (`is_infinite=True`) active at `t_end`.",
			CrossCheck:   "Both scenarios split `Sec 5.4` into `COMPLETED ONLY ~45%–48% + ACTIVE AT END ~48%–50% ≈ 95%–98%`, while `st35` additionally keeps `FULL-DUR SAT ≈ 95%` without `864000s` inflation.",
		},
		{
			PeerID:       "st15",
			Relationship: "Active-at-End Uninterrupted Work (`st05`) vs. Evicted Incomplete Work (`st15`) Pair",
			KnobChanged:  "Incomplete jobs in `st05` are still actively running at `t_end` (counted in `ACTIVE AT END`), whereas incomplete jobs in `st15` were preempted at `t=26s` (excluded as badput).",
			CrossCheck:   "`Sec 5.4(st05) ≈ 93%–100%` vs. `Sec 5.4(st15) ≈ 32%–40%` (`>50pp` delta), proving `Sec 5.4` cleanly separates healthy in-flight work at test end from aborted/preempted work.",
		},
	},
	"st06": {
		{
			PeerID:       "st07",
			Relationship: "Exact A/B Twin (`StrictFIFO` vs. `BestEffortFIFO`)",
			KnobChanged:  "ONLY `ClusterQueue.spec.queueingStrategy` changes (`StrictFIFO` in `st06` vs. `BestEffortFIFO` in `st07`); nodes, job sizes, durations, and arrival times are 100% identical.",
			CrossCheck:   "`st06` MUST show severe head-of-line blocking behind `js-blocker-7n`: total wall duration `~60s` (vs. `~45s` in `st07`), `Sec 5.4 EFFECTIVE SAT ≈ 49%–58%` (vs. `~66%–75%` in `st07`), and `Sec 5.2 AVG Wait Time ≈ 34s–37s` (vs. `< 6s` in `st07`; `P50` reads `33s–48s` vs. `< 2.0s`).",
		},
	},
	"st07": {
		{
			PeerID:       "st06",
			Relationship: "Exact A/B Twin (`BestEffortFIFO` Backfill vs. `StrictFIFO` HoL Blocking)",
			KnobChanged:  "ONLY `ClusterQueue.spec.queueingStrategy` changes (`BestEffortFIFO` in `st07` vs. `StrictFIFO` in `st06`).",
			CrossCheck:   "`st07` MUST backfill all 6 small 1-node jobs ahead of `js-blocker-7n` at `t=2s`, reducing wall-clock makespan by `~15s` (`~45s` vs. `~60s`), boosting `Sec 5.4 EFFECTIVE SAT` by `+15pp..+20pp`, and collapsing `Sec 5.2 P50 Wait Time` from `33s–48s` to `< 2.0s`.",
		},
	},
	"st08": {
		{
			PeerID:       "st09",
			Relationship: "Single-Priority FIFO Waves (`st08`) vs. Multi-Priority Reordered Waves (`st09`) Pair",
			KnobChanged:  "All 16 jobs share `p-standard (100)` in `st08`, whereas queued waves in `st09` carry ascending priorities `p-low (50)`, `p-high (500)`, `p-critical (1000)` in reverse arrival order.",
			CrossCheck:   "Both scenarios maintain `Sec 5.4 ≈ 91%–99%` and `Sec 5.3 Evictions == 0`, while `Sec 5.2` displays a single row (`AVG ~18s`, `P90 ~36s`) in `st08` vs. 3 priority rows ordered `Wait(p-critical) < Wait(p-high)` in `st09`.",
		},
	},
	"st09": {
		{
			PeerID:       "st08",
			Relationship: "Multi-Priority Non-Preemptive Reordering (`st09`) vs. Single-Priority Staircase (`st08`) Pair",
			KnobChanged:  "Introduces `WorkloadPriorityClass` tiers arriving in reverse priority order while keeping `withinClusterQueue: Never`.",
			CrossCheck:   "`Sec 5.3 Evictions` MUST remain `0` (matching `st08`), while `Sec 5.2` proves `p-critical (1000)` (`wait ~11s`) overtakes both `p-high (500)` (`wait ~24s`) and queued `p-low (50)` (`wait ~37s`).",
		},
		{
			PeerID:       "st12",
			Relationship: "Non-Preemptive Queue Reordering (`st09`) vs. Active Intra-CQ Preemption (`st12`) Pair",
			KnobChanged:  "`withinClusterQueue: Never` (`st09`) vs. `withinClusterQueue: LowerPriority` (`st12`).",
			CrossCheck:   "In `st09`, high-priority jobs wait for the running `t=0` wave to finish naturally (`wait ~11s`, `0` evictions); in `st12`, high-priority jobs evict running low-priority incumbents immediately (`wait < 2s`, `4` evictions).",
		},
	},
	"st10": {
		{
			PeerID:       "st40",
			Relationship: "Greenfield TAS Cube Packing (`st10`) vs. Pre-Occupied `t0` TAS Cube Packing (`st40`) Pair",
			KnobChanged:  "`st10` packs `8+4+2+1+1 = 16` fresh `t=0s` nodes, whereas `st40` starts with `p244-0` (`8` nodes) + `p224-2` (`4` nodes) already occupied by `t0` `PodGroup`s and schedules new `2x2x4` and `2x4x4` arrivals against `t0` TAS state.",
			CrossCheck:   "Both runs achieve `0` pod collisions; in `st40`, `arr-tas-4n-fit` lands immediately (`< 2s`) on disjoint `p224-3` while `arr-tas-8n-wait` queues `~26s` until `init-tas-8n` frees `p244-0`.",
		},
	},
	"st11": {
		{
			PeerID:       "st12",
			Relationship: "Exact A/B Twin (`withinClusterQueue: Never` vs. `LowerPriority`)",
			KnobChanged:  "ONLY `ClusterQueue.spec.preemption.withinClusterQueue` changes (`Never` in `st11` vs. `LowerPriority` in `st12`); all 8 nodes, 8 `p-low` jobs (`t=0s`), and 4 `p-high` jobs (`t=8s`) are 100% identical.",
			CrossCheck:   "`Sec 5.3 Evictions` flips from `0` (`st11`) to `4` (`st12`), and `Sec 5.2` wait time for `p-high (1000)` drops from `~22s` (`st11`) to `< 2.0s` (`st12`).",
		},
		{
			PeerID:       "st36",
			Relationship: "Fresh `t=0s` Non-Preemptive Control (`st11`) vs. Bootstrapped `t0` `PodGroup` Control (`st36`) Pair",
			KnobChanged:  "`st11` submits 8 `NotAdmitted` `p-low` JobSets at `t=0s`, whereas `st36` bootstraps 8 pre-admitted `t0` `p-low` `PodGroup`s.",
			CrossCheck:   "Both scenarios report `0` evictions and hold incoming `p-high` workloads in queue until the low-priority incumbents finish.",
		},
	},
	"st12": {
		{
			PeerID:       "st11",
			Relationship: "Exact A/B Twin (`withinClusterQueue: LowerPriority` vs. `Never`)",
			KnobChanged:  "ONLY `withinClusterQueue` changes (`LowerPriority` in `st12` vs. `Never` in `st11`).",
			CrossCheck:   "`st12` MUST emit exact `4` evictions (`Unique workloads evicted once = 4`) and `< 2.0s` wait for `p-high` vs. `0` evictions and `~22s` wait in `st11`.",
		},
		{
			PeerID:       "st37",
			Relationship: "Scheduled `JobSet` Preemption (`st12`) vs. Bootstrapped `t0` `PodGroup` Preemption + Resubmit (`st37`) Pair",
			KnobChanged:  "`st12` preempts controller-owned `JobSet` Workloads (in-place requeue), whereas `st37` preempts bootstrapped `t0` `PodGroup` Workloads (GC + dynamic parent `JobSet` resubmission).",
			CrossCheck:   "Both `st12` and `st37` record exact `4` `InClusterQueue` evictions, `< 2.5s` `p-high` wait, and `12` completed workloads (`Excluded: 0`).",
		},
	},
	"st13": {
		{
			PeerID:       "st38",
			Relationship: "Fresh `t=0s` Seniority (`st13`) vs. Pre-Existing `t0` `PodGroup` Seniority (`st38`) Under `LowerOrNewerEqualPriority`",
			KnobChanged:  "`st13` creates older incumbents as `NotAdmitted` arrivals at `t=0s`, whereas `st38` bootstraps them as pre-admitted `t0` `PodGroup`s before queue activation.",
			CrossCheck:   "Both runs protect all `t0` / `t=0s` incumbents (`0` evictions of initial jobs) and evict ONLY the `2` newer equal-priority backfill jobs (`InClusterQueue = 2`).",
		},
	},
	"st14": {
		{
			PeerID:       "st12",
			Relationship: "Multi-Tier 3-Cascade Preemption Chain (`st14`) vs. Single-Step Preemption (`st12`) Pair",
			KnobChanged:  "4 ascending priority tiers arriving every `7s` (`tier-1 -> tier-2 -> tier-3 -> tier-4`, `st14`) vs. a single `p-low -> p-high` step at `t=8s` (`st12`).",
			CrossCheck:   "`Sec 5.3 Total Evictions` scales `3x` from `4` (`st12`) to `~12` (`3` cascades × `4` jobs in `st14`), while `Sec 5.4 EFFECTIVE SAT` drops to `~48%` (`st14`) as aborted intermediate tiers are excluded.",
		},
		{
			PeerID:       "st15",
			Relationship: "Cascading Mid-Life Preemptions (`st14`) vs. Late 87%-Complete Preemption Collapse (`st15`) Pair",
			KnobChanged:  "Preemptions at `7s` intervals (`st14`) vs. simultaneous preemption of all 8 jobs at `t=26s` out of `30s` (`st15`).",
			CrossCheck:   "Both scenarios keep raw `Sec 5.1` occupancy `>90%` while `Sec 5.4` accurately tracks uninterrupted goodput (`~48%` in `st14`, `~35%` in `st15`).",
		},
	},
	"st15": {
		{
			PeerID:       "st39",
			Relationship: "Scheduled Late-Preemption Badput (`st15`) vs. `t0` `PodGroup` Late-Preemption Badput (`st39`) Pair",
			KnobChanged:  "`st15` kills 8 scheduled `t=0s` batch JobSets at `t=26s`, whereas `st39` kills 8 bootstrapped `t0` `PodGroup`s at `t=24s` (triggering GC + resubmission).",
			CrossCheck:   "Both runs expose `~55–60pp` badput gap (`Sec 5.1 ≈ 93%–99%` vs. `Sec 5.4 ≈ 32%–41%`), `8` evictions, and `Excluded: 8` (`Unadmitted: 0`).",
		},
	},
	"st16": {
		{
			PeerID:       "st17",
			Relationship: "Exact A/B Twin (Isolated Multi-CQ vs. Shared Cohort Borrowing)",
			KnobChanged:  "ONLY `cohortName: cohort-shared` is added on `cq-alpha` and `cq-beta` in `st17`; both CQs keep `16`-TPU nominal quota and identical 8 jobs in `cq-alpha` (`0` in `cq-beta`).",
			CrossCheck:   "Adding the cohort flips `cq-alpha` `Sec 5.1` usage from `~100%` (`16/16` TPUs in `st16`) to `~200%` (`32/16` TPUs in `st17`), cuts total makespan in half, and doubles `Sec 5.4 EFFECTIVE SAT` from `~50%` (`st16`) to `~96%` (`st17`).",
		},
	},
	"st17": {
		{
			PeerID:       "st16",
			Relationship: "Exact A/B Twin (Full Cohort Borrowing `200%` vs. Strict No-Cohort Isolation `100%`)",
			KnobChanged:  "Shared `cohort-shared` (`st17`) vs. standalone CQs with no cohort (`st16`).",
			CrossCheck:   "`cq-alpha` in `Sec 5.1` MUST report `~200%` (`32/16` nominal TPUs — never clamped to `100%`), while `Sec 5.4` reports `~96%` (`32/32` physical cluster TPUs — never `200%`).",
		},
		{
			PeerID:       "st20",
			Relationship: "Unrestricted Borrowing (`200%` in `st17`) vs. Capped `borrowingLimit` (`150%` in `st20`) Pair",
			KnobChanged:  "No `borrowingLimit` (`st17` borrows all `+16` TPUs -> `32/16 = 200%`) vs. `borrowingLimit: 8` (`st20` borrows max `+8` TPUs -> `24/16 = 150%`).",
			CrossCheck:   "`cq` peak utilization in `Sec 5.1` steps down from `200.0%` (`st17`) to exact `150.0%` (`st20`) to `100.0%` (`st16`).",
		},
	},
	"st18": {
		{
			PeerID:       "st19",
			Relationship: "Exact A/B Twin (`reclaimWithinCohort: Any` vs. `reclaimWithinCohort: Never`)",
			KnobChanged:  "ONLY `reclaimWithinCohort` changes (`Any` in `st18` vs. `Never` in `st19`); all 8 borrower jobs (`t=0s`) and 4 lender jobs (`t=9s`) are 100% identical.",
			CrossCheck:   "`Sec 5.3 Evictions` flips from `4` (`st18`, evicting only the 4 borrowed slots while protecting `cq-borrower`'s own 4 nominal slots) to `0` (`st19`), and `cq-lender` wait time jumps from `< 2.0s` (`st18`) to `~21s` (`st19`).",
		},
		{
			PeerID:       "st41",
			Relationship: "Scheduled Borrower Reclaim (`st18`) vs. Bootstrapped `t0` Borrower Reclaim (`st41`) Pair",
			KnobChanged:  "`st18` admits borrower jobs at `t=0s`, whereas `st41` bootstraps all 8 borrower jobs as pre-admitted `t0` `PodGroup`s (`200%` quota at startup).",
			CrossCheck:   "Both scenarios evict **exact 4** borrower jobs when `cq-lender` arrives, admit `cq-lender` in `< 2.5s`, and complete all 12 workloads.",
		},
	},
	"st19": {
		{
			PeerID:       "st18",
			Relationship: "Exact A/B Twin (Non-Preemptive Cohort Lending `st19` vs. Instant Quota Reclaim `st18`)",
			KnobChanged:  "ONLY `reclaimWithinCohort` changes (`Never` in `st19` vs. `Any` in `st18`).",
			CrossCheck:   "`Sec 5.3 Evictions` MUST be strictly `0` in `st19` vs. `4` in `st18`.",
		},
		{
			PeerID:       "st42",
			Relationship: "Scheduled Non-Preemptive Borrowing (`st19`) vs. `t0` Non-Preemptive Borrowing (`st42`) Pair",
			KnobChanged:  "`st19` starts 8 `NotAdmitted` borrower jobs at `t=0s`, whereas `st42` bootstraps 8 `Admitted` `t0` `PodGroup` borrower jobs.",
			CrossCheck:   "Both runs record `0` evictions and hold `cq-lender` in queue (`~19s–21s`) until the borrower finishes.",
		},
	},
	"st20": {
		{
			PeerID:       "st43",
			Relationship: "Greenfield `borrowingLimit: 8` (`st20`, `lendingLimit: 12`) vs. `t0`-Occupied `lendingLimit: 8` (`st43`, `borrowingLimit: 12`) Pair",
			KnobChanged:  "`st20` binds on `borrowingLimit: 8` (`< lendingLimit: 12`) with 8 `NotAdmitted` jobs at `t=0s`, whereas `st43` binds on `lendingLimit: 8` (`< borrowingLimit: 12`) with 4 `t0` `Admitted` jobs (`16` nominal TPUs) + 4 `NotAdmitted` jobs at `t=0s`.",
			CrossCheck:   "Both runs cap `cq-capped` at **exact `150.0%` (`24/16` TPUs)** in Wave 1 (`6` concurrent jobs = `4` `t0` + `2` arriving in `st43`), leaving 2 nodes idle and 2 jobs queued, proving independent enforcement of both `borrowingLimit` and `lendingLimit`.",
		},
	},
	"st21": {
		{
			PeerID:       "st22",
			Relationship: "No Fair Sharing (`st21`, `--no-fair-sharing`) vs. Equal `1:1` Fair Sharing (`st22`) Pair",
			KnobChanged:  "Global Fair Sharing disabled via declarative `Configuration` + `--no-fair-sharing` (`reclaimWithinCohort: Never` in `st21`) vs. global Fair Sharing enabled with `fairSharing: {weight: '1'}` and `reclaimWithinCohort: Any` on both CQs (`st22`).",
			CrossCheck:   "In `st21`, first-mover `cq-hog` monopolizes `32/32` TPUs while `cq-victim` waits `~24s`; in `st22`, both teams split the `32`-TPU pool `50/50` (`16` vs. `16` TPUs) across every wave.",
		},
	},
	"st22": {
		{
			PeerID:       "st23",
			Relationship: "Symmetric `1:1` (`st22`) vs. Heavy Asymmetric `7:1` (`st23`) Fair-Sharing Pair",
			KnobChanged:  "Weight ratio changes from `1 : 1` (`4` nodes vs. `4` nodes in `st22`) to `7 : 1` (`7` nodes vs. `1` node in `st23`).",
			CrossCheck:   "Active workload split across the two CQs shifts from `4 : 4` (`st22`) to `7 : 1` (`28` TPUs vs. `4` TPUs in `st23`) while keeping total Cohort utilization `~85%–100%`.",
		},
		{
			PeerID:       "st44",
			Relationship: "Simultaneous `1:1` Fair Sharing (`st22`) vs. Preemptive `1:1` Fair Sharing Over `t0` Monopolizer (`st44`) Pair",
			KnobChanged:  "`st22` submits dual backlogs at `t=0s` (`0` evictions), whereas `st44` starts `cq-team-a` at `32/32` TPUs at `t0` and arrives `cq-team-b` at `t=11s` (`4` FairSharing evictions).",
			CrossCheck:   "Both converge to the exact `50/50` (`16` vs. `16` TPUs) Cohort split.",
		},
	},
	"st23": {
		{
			PeerID:       "st22",
			Relationship: "Skewed `7:1` (`st23`) vs. Equal `1:1` (`st22`) Fair-Sharing Pair",
			KnobChanged:  "CQ weights `7 : 1` (`st23`) vs. `1 : 1` (`st22`).",
			CrossCheck:   "`cq-gold` (`weight 7`) runs `7x` as many concurrent jobs as `cq-bronze` (`weight 1`) during `0s–32s`, then `cq-bronze` work-conserves all 8 nodes from `32s–48s`.",
		},
		{
			PeerID:       "st24",
			Relationship: "2-CQ `7:1` Skew (`st23`) vs. 6-CQ Geometric `1..32` Hierarchy (`st24`) Pair",
			KnobChanged:  "Scales from 2 weighted CQs on 8 nodes (`32` TPUs, `st23`) to 6 geometrically weighted CQs (`1, 2, 4, 8, 16, 32`) on 16 nodes (`64` TPUs, `st24`).",
			CrossCheck:   "Both scenarios preserve inverse correlation between `fairSharing.weight` and mean queue wait time without starving the cluster.",
		},
	},
	"st24": {
		{
			PeerID:       "st23",
			Relationship: "6-CQ Geometric Hierarchy (`st24`) vs. 2-CQ `7:1` Baseline (`st23`) Pair",
			KnobChanged:  "6 CQs (`cq-geo-0..5`, weights `1, 2, 4, 8, 16, 32`, `36` jobs on `16` nodes) vs. 2 CQs (`weights 7, 1`, `20` jobs on `8` nodes).",
			CrossCheck:   "All 6 `cq-geo-*` queues appear in `Sec 1` & `Sec 5.1`, completion order follows descending weight (`32 -> 16 -> 8 -> 4 -> 2 -> 1`), and `Sec 5.4 EFFECTIVE SAT` lands at `~75%` (`2,160 / 2,880 TPU-s`).",
		},
	},
	"st25": {
		{
			PeerID:       "st18",
			Relationship: "Classical Priority-Threshold Cohort Preemption (`st25`) vs. Nominal Quota Reclaim (`st18`) Pair",
			KnobChanged:  "In `st18`, `cq-lender` reclaims only its own `16` nominal TPUs (`InCohortReclamation = 4`); in `st25` (`--no-fair-sharing`), `cq-main` (`8` nominal TPUs + `16` shared Cohort TPUs) uses `borrowWithinCohort: {policy: LowerPriority, maxPriorityThreshold: 500}` to reclaim `8` nominal TPUs (`InCohortReclamation = 2`) AND preempt 2 `p-low (100 <= 500)` jobs while borrowing (`InCohortReclaimWhileBorrowing = 2`), while `maxPriorityThreshold: 500` protects `cq-peer`'s `p-mid (600 > 500)` jobs from borrowing preemption by `p-high (800)`.",
			CrossCheck:   "`cq-main` reaches `P90/P99 = 200.00%` (`16/8` TPUs), `p-vip (900)` achieves `< 3.0s` wait (`4` jobs) while `p-high (800)` waits `~16s` (`2` jobs), and `p-mid (600)` suffers `0` evictions.",
		},
	},
	"st26": {
		{
			PeerID:       "st32",
			Relationship: "Pure Non-Kueue `infra-pods` (`st26`) vs. Hybrid `t0` Kueue `PodGroup`s + `infra-pods` (`st32`) Pair",
			KnobChanged:  "`st26` places 4 unmanaged `infra-pods` (`16` TPUs) alongside 4 `t=0s` Kueue jobs (`16` TPUs), whereas `st32` places 2 unmanaged `infra-pods` (`8` TPUs) + 4 `t0` Kueue `PodGroup`s (`16` TPUs) + 2 `t=0s` Kueue jobs (`8` TPUs).",
			CrossCheck:   "Both scenarios pack `32/32` physical TPUs (`Sec 5.4 ≈ 88%–98%`) with zero node collisions, while `Sec 5.1` reflects `16/16` CQ TPUs in `st26` vs. `24/24` CQ TPUs (`16` `t0` + `8` arriving) in `st32`.",
		},
		{
			PeerID:       "st01",
			Relationship: "Unmanaged `t0` `infra-pods` Coexistence (`st26`) vs. Half-Cluster CQ Cap (`st01`) Pair",
			KnobChanged:  "`st26` occupies `st-node-00..03` with 4 `infra-pods` (`16` TPUs) while `cq-coexist` (`16` TPUs) runs 4 jobs on `st-node-04..07`; `st01` leaves 4 nodes idle.",
			CrossCheck:   "`Sec 5.1 AVG` is `~94%–100%` (`16/16`) in both, while `Sec 5.4 EFFECTIVE SAT` jumps from `~47%–50%` (`st01`) to `~88%–96%` (`st26`) because `pkg/metrics` accounts for `Initial Infra Pods: 4`.",
		},
	},
	"st27": {
		{
			PeerID:       "st03",
			Relationship: "Host CPU/Memory `100%` Bottleneck (`st27`) vs. Unconstrained `25%` TPU Load (`st03`) Pair",
			KnobChanged:  "Both `st27` (`16/64` TPUs) and `st03` (`8/32` TPUs) use exact `25.0%` of cluster TPUs, but `st27` consumes `100%` of node `cpu` (`128/128`) and `memory` (`512Gi/512Gi`).",
			CrossCheck:   "`google.com/tpu` is `~24%–26%` in BOTH `st27` and `st03`, while `cpu` and `memory` jump from `~25%` (`st03`) to `~93%–100%` (`st27`), proving independent per-resource normalization.",
		},
	},
	"st28": {
		{
			PeerID:       "st02",
			Relationship: "`initContainers` High-Water Mark + `spec.overhead` (`st28`) vs. Standard Container Spec (`st02`) Pair",
			KnobChanged:  "`st28` splits the `4`-TPU request between `initContainer` (`4` TPUs) and main `container` (`2` TPUs) and adds `spec.overhead.cpu: 2`, whereas `st02` puts `4` TPUs directly on `container`.",
			CrossCheck:   "`Sec 5.4` TPU saturation MUST be `93%–100%` in BOTH `st28` and `st02` (`max(4, 2) = 4` TPUs, never `50%` and never `150%`), and `cpu` in `st28` MUST be `~46%–50%` (`64 / 128` CPUs).",
		},
	},
	"st29": {
		{
			PeerID:       "st34",
			Relationship: "Scheduled Multi-Role `JobSet` (`st29`) vs. Pre-Admitted `t0` Multi-Role `PodGroup` (`st34`) Pair",
			KnobChanged:  "`st29` submits 2 multi-role JobSets (`coord` + `w`) as `NotAdmitted` at `t=0s`, whereas `st34` bootstraps them as pre-admitted `t0` `PodGroup`s and queues a 3rd multi-role arrival behind them.",
			CrossCheck:   "Both scenarios preserve exact multi-PodSet resource totals (`16` TPUs + `20` CPUs across `5` pods per JobSet) without `WorkloadWebhook` errors.",
		},
	},
	"st30": {
		{
			PeerID:       "st01",
			Relationship: "Oversized `inadmissible` Monster Guard (`st30`) vs. Clean Half-Cluster Load (`st01`) Pair",
			KnobChanged:  "`st30` injects two impossible `16`-node (`64`-TPU > `32`-TPU cluster) JobSets alongside 4 valid `1`-node (`4`-TPU) JobSets (`--duration 42s`).",
			CrossCheck:   "The 2 oversized `64`-TPU jobs MUST remain in `Unadmitted: 2 [32 pods]` (`pending=2`), contributing `0.00%` to `Sec 5.4` (`EFFECTIVE SAT ≈ 40%–45%` from the 4 valid jobs only).",
		},
	},
	"st31": {
		{
			PeerID:       "st32",
			Relationship: "Full-Quota `t0` Kueue `PodGroup`s (`st31`) vs. Hybrid `t0` `PodGroup`s + `infra-pods` (`st32`) Pair",
			KnobChanged:  "`st31` fills `32/32` CQ TPUs with 8 `t0` Kueue `PodGroup`s (blocking 4 arrivals for `~20s`), whereas `st32` puts 2 pods in `infra-pods` (`8` TPUs) and 4 in `cq-hybrid` (`16/24` TPUs, admitting 2 arrivals immediately).",
			CrossCheck:   "`Sec 5.2 AVG` drops from `~18s–20s` (`st31`, blocked behind full `t0` CQ quota) to `< 1.5s` (`st32`, `8` free CQ TPUs).",
		},
		{
			PeerID:       "st01",
			Relationship: "Bootstrapped `t0` Wave-1 Occupancy (`st31`) vs. Quota-Capped Two-Wave Run (`st01`) Pair",
			KnobChanged:  "`st31` blocks Wave 2 behind 8 pre-admitted `t0` `PodGroup`s (`32/32` TPUs), whereas `st01` blocks Wave 2 behind a `16`-TPU CQ ceiling.",
			CrossCheck:   "In `st31`, all 4 queued arrivals wait the full `~20s` Wave-1 remainder (`Sec 5.4 ≈ 75%` across 12 total workloads vs. `~50%` in `st01`).",
		},
	},
	"st32": {
		{
			PeerID:       "st26",
			Relationship: "Hybrid `t0` Kueue + `infra-pods` (`st32`) vs. Pure `infra-pods` (`st26`) Pair",
			KnobChanged:  "Replaces 2 of `st26`'s unmanaged `infra-pods` and 2 `t=0s` arrivals with 4 pre-admitted `t0` Kueue `PodGroup`s (`Initial Kueue Workloads: 4`, `Initial Infra Pods: 2`).",
			CrossCheck:   "Both pack `32/32` physical TPUs (`Sec 5.4 ≈ 90%–98%`) with `< 1.5s` wait and `0` collisions, while `cq-hybrid` `Sec 5.1` accounts for all `24` Kueue TPUs (`16` `t0` + `8` arriving).",
		},
		{
			PeerID:       "st33",
			Relationship: "Tier-1 Enriched Pod Linkage (`st32`) vs. Tier-3/4 Legacy Unlinked & Synthesized Pods (`st33`) Pair",
			KnobChanged:  "`st32` uses explicit `workloadName`/`ownerName` pod linkage plus true `infra-pods`, whereas `st33` exercises Tier-3 hashed unlinked pod matching and Tier-4 missing-pod synthesis.",
			CrossCheck:   "`Initial Infra Pods` is `2` in `st32` vs. `0` in `st33` (confirming Tier 3 claimed all 4 unlinked hashed pods).",
		},
	},
	"st33": {
		{
			PeerID:       "st32",
			Relationship: "Tier-3/4 Fallback Matching (`st33`) vs. Tier-1 Enriched Linkage (`st32`) Pair",
			KnobChanged:  "4 unlinked `--hash-names` pods + 2 podless `Admitted` workflows (`st33`) vs. enriched scraper pod linkage (`st32`).",
			CrossCheck:   "`st33` bootstraps `6` `PodGroup`s (`6` pods on `st-node-00..05`), reports `Initial Infra Pods: 0`, and runs 2 arrivals on `st-node-06..07` (`32/32` TPUs, `failed=0`).",
		},
	},
	"st34": {
		{
			PeerID:       "st29",
			Relationship: "Bootstrapped `t0` Multi-Role `PodGroup` (`st34`) vs. Scheduled Multi-Role `JobSet` (`st29`) Pair",
			KnobChanged:  "`st34` bootstraps the two `1 coord + 4 worker` JobSets at `t0` (`24s`) and queues `arr-mrole-after` (`16s`) behind them.",
			CrossCheck:   "`st34` passes `WorkloadWebhook` validation (`2` PodSets per `t0` `PodGroup`), holds `arr-mrole-after` for `~24s`, and finishes `15` total pods (`3` workloads) cleanly.",
		},
	},
	"st35": {
		{
			PeerID:       "st05",
			Relationship: "Infinite `t0` `PodGroup` Active-at-End (`st35`) vs. Finite `120s` Active-at-End (`st05`) Pair",
			KnobChanged:  "4 `t0` `PodGroup`s with omitted `Deleted`/`FullExecution` events (`is_infinite=True`, `864000s` stage timer) in `st35` vs. 4 scheduled `120s` JobSets in `st05`.",
			CrossCheck:   "`Sec 5.4` in `st35` reports `ACTIVE AT END ≈ 48%–50%`, `EFFECTIVE SAT ≈ 90%–98%`, AND `FULL-DUR SAT ≈ 90%–98%` (never inflated by `864000s`).",
		},
	},
	"st36": {
		{
			PeerID:       "st37",
			Relationship: "Exact A/B Twin (`t0` `withinClusterQueue: Never` vs. `LowerPriority`)",
			KnobChanged:  "ONLY `withinClusterQueue` changes (`Never` in `st36` vs. `LowerPriority` in `st37`); all 8 `t0` `p-low` `PodGroup`s and 4 `t=11s` `p-high` arrivals are identical.",
			CrossCheck:   "`Sec 5.3 Evictions` flips from `0` (`st36`) to `4` (`st37`, `[+4 preempted-t0 resubmit]`), and `p-high` wait drops from `~19s` (`st36`) to `< 2.5s` (`st37`).",
		},
	},
	"st37": {
		{
			PeerID:       "st36",
			Relationship: "Exact A/B Twin (`t0` `withinClusterQueue: LowerPriority` + Dynamic Resubmit vs. `Never`)",
			KnobChanged:  "ONLY `withinClusterQueue` changes (`LowerPriority` in `st37` vs. `Never` in `st36`).",
			CrossCheck:   "`st37` preempts exact `4` `t0` `PodGroup`s at `t=11s`, dynamically resubmits all 4 parent `JobSet`s with zero `Workload` name collisions, and completes all `12` workloads.",
		},
		{
			PeerID:       "st12",
			Relationship: "`t0` `PodGroup` Preemption (`st37`) vs. Scheduled `JobSet` Preemption (`st12`) Pair",
			KnobChanged:  "Bootstrapped `t0` `PodGroup` victims (`st37`) vs. `t=0s` `JobSet` victims (`st12`).",
			CrossCheck:   "Both emit `4` `InClusterQueue` evictions, `< 2.5s` `p-high` wait, and `12` completed workloads.",
		},
	},
	"st38": {
		{
			PeerID:       "st13",
			Relationship: "`t0` `PodGroup` Seniority (`st38`) vs. `t=0s` `JobSet` Seniority (`st13`) Under `LowerOrNewerEqualPriority`",
			KnobChanged:  "Pre-admitted `t0` `PodGroup` incumbents (`st38`) vs. `t=0s` `NotAdmitted` incumbents (`st13`).",
			CrossCheck:   "Both emit exact `2` evictions (evicting only the 2 newer equal-priority backfills) and `0` evictions of `t0` incumbents.",
		},
		{
			PeerID:       "st37",
			Relationship: "Equal-Priority Seniority Protection (`st38`) vs. Higher-Priority Preemption (`st37`) on `t0` `PodGroup`s",
			KnobChanged:  "Equal priority `500` with `LowerOrNewerEqualPriority` (`st38`) vs. `p-high (1000) > p-low (100)` with `LowerPriority` (`st37`).",
			CrossCheck:   "`t0` `PodGroup` evictions drop from `4` (`st37`) to `0` (`st38`).",
		},
	},
	"st39": {
		{
			PeerID:       "st15",
			Relationship: "`t0` Late-Preemption Badput Collapse (`st39`) vs. Scheduled Late-Preemption Badput Collapse (`st15`) Pair",
			KnobChanged:  "8 `t0` `PodGroup` victims killed at `t=24s` (`--duration 38s`, `st39`) vs. 8 scheduled `JobSet` victims killed at `t=26s` (`--duration 41s`, `st15`).",
			CrossCheck:   "Both report `Sec 5.1 ≈ 93%–99%`, `Sec 5.3 = 8` evictions, `Sec 5.4 EFFECTIVE SAT ≈ 31%–41%` (`~55–60pp` badput gap), and `Excluded: 8` (`Unadmitted: 0`).",
		},
	},
	"st40": {
		{
			PeerID:       "st10",
			Relationship: "`t0`-Occupied 7-Level TAS Cube (`st40`) vs. Greenfield 7-Level TAS Cube (`st10`) Pair",
			KnobChanged:  "`st40` pre-occupies `p244-0` (`8` nodes) and `p224-2` (`4` nodes) with `t0` `PodGroup`s (`topologyAssignment` populated), leaving only `p224-3` (`st-node-12..15`) free at `t=0s`.",
			CrossCheck:   "`arr-tas-4n-fit` schedules immediately (`< 2s`) onto `st-node-12..15` while `arr-tas-8n-wait` waits `~26s` for `p244-0`, with `0` node collisions.",
		},
	},
	"st41": {
		{
			PeerID:       "st42",
			Relationship: "Exact A/B Twin (`t0` Cohort Borrowing with `reclaimWithinCohort: Any` vs. `Never`)",
			KnobChanged:  "ONLY `reclaimWithinCohort` changes (`Any` in `st41` vs. `Never` in `st42`); all 8 `t0` borrower `PodGroup`s (`32/16 = 200%`) and 4 `t=11s` lender arrivals are identical.",
			CrossCheck:   "`Sec 5.3 Evictions` flips from `4` (`st41`, reclaiming `cq-lender`'s `16` TPUs while protecting `cq-borrower`'s `16` nominal TPUs) to `0` (`st42`), and `cq-lender` wait jumps from `< 2.5s` (`st41`) to `~19s` (`st42`).",
		},
		{
			PeerID:       "st18",
			Relationship: "`t0` Borrower Reclaim (`st41`) vs. Scheduled Borrower Reclaim (`st18`) Pair",
			KnobChanged:  "Bootstrapped `t0` `PodGroup` borrowers (`st41`) vs. `t=0s` scheduled borrowers (`st18`).",
			CrossCheck:   "Both hit `200%` borrower nominal utilization before reclaim, emit `4` reclaims, and complete all 12 workloads.",
		},
	},
	"st42": {
		{
			PeerID:       "st41",
			Relationship: "Exact A/B Twin (`t0` Non-Preemptive Borrowing `st42` vs. Instant Cohort Reclaim `st41`)",
			KnobChanged:  "ONLY `reclaimWithinCohort` changes (`Never` in `st42` vs. `Any` in `st41`).",
			CrossCheck:   "`Sec 5.3` is strictly `0` in `st42` vs. `4` in `st41`, and `cq-lender` waits `~19s` (`st42`) vs. `< 2.5s` (`st41`).",
		},
	},
	"st43": {
		{
			PeerID:       "st20",
			Relationship: "`t0`-Loaded `lendingLimit: 8` (`st43`, `borrowingLimit: 12`) vs. Fresh `borrowingLimit: 8` (`st20`, `lendingLimit: 12`) Pair",
			KnobChanged:  "`st43` binds on `lendingLimit: 8` (`< borrowingLimit: 12`) with 4 `t0` `PodGroup`s pre-filling `cq-capped`'s `16` nominal TPUs before 4 arrivals submit at `t=0s`, whereas `st20` binds on `borrowingLimit: 8` (`< lendingLimit: 12`) with all 8 jobs submitted as `NotAdmitted` at `t=0s`.",
			CrossCheck:   "Both enforce the exact `24`-TPU (`150.0%`) ceiling in `Sec 5.1` and yield `Sec 5.4 EFFECTIVE SAT ≈ 47%–50%` (`50.0%` theoretical; `2` arrivals admitted immediately + `2` queued `~22s` in `st43`), verifying independent enforcement of both `lendingLimit` and `borrowingLimit`.",
		},
	},
	"st44": {
		{
			PeerID:       "st45",
			Relationship: "Exact A/B Twin (`t0` Cohort Monopolizer With `1:1` Fair-Sharing Preemption `st44` vs. Without Preemption `st45`)",
			KnobChanged:  "`fairSharing.weight: '1'` + `reclaimWithinCohort: Any` (`st44`) vs. unweighted `reclaimWithinCohort: Never` (`st45`) against identical 8 `t0` monopolizer `PodGroup`s and 6 peer arrivals at `t=11s`.",
			CrossCheck:   "In `st44`, Fair Sharing evicts **exact 4** (never `0` and never `6`) of `cq-team-a`'s `t0` `PodGroup`s so `cq-team-b` immediately gets its `16`-TPU (`50%`) share while 2 of `cq-team-b`'s 6 jobs wait; in `st45`, `0` evictions occur and all 6 peer jobs wait `~19s`.",
		},
	},
	"st45": {
		{
			PeerID:       "st44",
			Relationship: "Exact A/B Twin (`t0` Monopolizer Control `st45` vs. `1:1` Fair-Sharing Preemption `st44`)",
			KnobChanged:  "`reclaimWithinCohort: Never` without weights (`st45`) vs. `1:1` Fair Sharing with `reclaimWithinCohort: Any` (`st44`).",
			CrossCheck:   "`Sec 5.3 Evictions` flips from `0` (`st45`) to `4` (`st44`), proving `t0` `PodGroup`s participate in both Cohort quota blocking (`st45`) and DRS Fair-Sharing preemption (`st44`).",
		},
	},
}
