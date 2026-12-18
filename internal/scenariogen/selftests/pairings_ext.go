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

var extPairings = map[string][]scenarioPairing{
	// Scale scenarios (st46-st60)
	"st46": {
		{
			PeerID:       "st51",
			Relationship: "128-Node Quota-Only vs. 7-Level TAS Packing Scale Pair",
			KnobChanged:  "Quota-only `ResourceFlavor` without `Topology` (`st46`, `1,056` workloads) vs. 7-level `st-slice-topology` TAS packing (`st51`, `1,088` workloads) on `128` nodes (`1,024` TPUs).",
			CrossCheck:   "Both hit `100.0%` peak quota utilization (`1,024/1,024` TPUs) with `0` evictions and `100%` completion; `cluster-scraper` records `Topology` + `podSetAssignments[].topologyAssignment` in `st51` and omits them in `st46`.",
		},
		{
			PeerID:       "st47",
			Relationship: "128-Node Non-Preemptive Saturation vs. Intra-CQ `LowerPriority` Preemption Pair",
			KnobChanged:  "Single priority `withinClusterQueue: Never` (`st46`) vs. `p-high` burst preempting `64` `t0` `p-low` `PodGroup`s (`withinClusterQueue: LowerPriority`, `st47`).",
			CrossCheck:   "`Sec 5.3` shifts from `0` (`st46`) to `>= 64` `InClusterQueue` evictions + `[+64 preempted-t0 resubmit]` (`st47`).",
		},
	},
	"st47": {
		{
			PeerID:       "st46",
			Relationship: "128-Node Intra-CQ Preemption vs. Non-Preemptive Baseline Pair",
			KnobChanged:  "`withinClusterQueue: LowerPriority` with `64` `t0` `p-low` victims (`st47`) vs. `withinClusterQueue: Never` (`st46`).",
			CrossCheck:   "`st47` records `>= 64` `InClusterQueue` evictions and gives zero credit to the `64` aborted `t0` `PodGroup` runs while their resubmitted `Job`s complete (`Excluded: 0`), whereas `st46` has `0` evictions and `0` excluded.",
		},
		{
			PeerID:       "st56",
			Relationship: "Quota-Only vs. TAS 128-Node Intra-CQ Preemption Pair",
			KnobChanged:  "Quota-only preemption (`st47`) vs. 7-level TAS `2x2x2-id` node-pair preemption (`st56`).",
			CrossCheck:   "Both evict `>= 64` `t0` `p-low` `PodGroup`s (`512` TPUs) and dynamically resubmit all `64` parent `Job`s to full completion.",
		},
	},
	"st48": {
		{
			PeerID:       "st57",
			Relationship: "Quota-Only (`144` Nodes) vs. TAS (`128` Nodes) Cohort Borrowing & Reclamation Pair",
			KnobChanged:  "Quota-only Cohort borrowing (`1,152/576 = 200%`, `>= 72` reclaims in `st48`) vs. TAS Cohort borrowing (`1,024/512 = 200%`, `>= 64` reclaims in `st57`).",
			CrossCheck:   "Both hit `200.0%` borrower `Sec 5.1` at `t0` and reclaim at least `50%` of cluster TPUs (`>= 72` vs. `>= 64` `8`-TPU `t0` `PodGroup`s at `t=3s`, plus any later-wave reclaims) within `< 5s` of lender arrival.",
		},
		{
			PeerID:       "st49",
			Relationship: "Nominal Cohort Reclamation (`st48`) vs. Zero-Nominal 4-CQ Fair Sharing (`st49`)",
			KnobChanged:  "2 CQs with `576` nominal TPUs each (`st48`) vs. 4 CQs with `0` nominal TPUs and `1:1:1:1` `fairSharing.weight` (`st49`).",
			CrossCheck:   "`st48` reclaims `>= 72` `t0` `PodGroup`s (`50%` of `144` at `t=3s`), whereas `st49` preempts `>= 120` `t0` `PodGroup`s (`75%` of `160` at `t=3s`) via `InCohortFairSharing`.",
		},
	},
	"st49": {
		{
			PeerID:       "st58",
			Relationship: "160-Node Quota-Only vs. TAS 4-CQ Fair Sharing Pair",
			KnobChanged:  "Quota-only 4-CQ Fair Sharing (`st49`, `1,160` workloads) vs. 7-level TAS 4-CQ Fair Sharing (`st58`, `1,140` workloads) on `160` nodes (`1,280` TPUs).",
			CrossCheck:   "Both preempt `>= 120` `t0` monopolizer `PodGroup`s (`InCohortFairSharing`, `120` of `160` at `t=3s`) to equalize all 4 CQs around `320` TPUs (`25%` each).",
		},
	},
	"st50": {
		{
			PeerID:       "st60",
			Relationship: "Multi-API + `infra-pods` + Infinite `Deployment` Quota-Only (`st50`) vs. TAS (`st60`) Pair",
			KnobChanged:  "128-node quota-only (`st50`, `1,064` Kueue workloads) vs. 144-node TAS (`st60`, `1,080` Kueue workloads) with identical `64` `t0` multi-API workloads (`48` `PodGroup(s)` (`64` pod(s)) + `16` infinite `Deployment(s)`) + `16` `infra-pods`.",
			CrossCheck:   "Both report exact `Initial Kueue Workloads: 48 PodGroup(s) (64 pod(s))` + `Initial Deployments: 16 Deployment(s)` (`64` Kueue `t0` workloads / `80` pods total), `Initial Infra Pods: 16`, `active_at_end=16`, and `FULL-DUR SAT <= 100%`.",
		},
	},
	"st51": {
		{
			PeerID:       "st46",
			Relationship: "128-Node TAS Packing vs. Quota-Only Baseline Pair",
			KnobChanged:  "7-level TAS `st-slice-topology` (`st51`) vs. quota-only (`st46`).",
			CrossCheck:   "Both achieve `100.0%` peak CQ utilization (`1,024/1,024` TPUs) and `0` evictions across >1,050 workloads.",
		},
		{
			PeerID:       "st55",
			Relationship: "128-Node Single-Pool TAS vs. 256-Node Dual-`ResourceFlavor` TAS Scale Pair",
			KnobChanged:  "`128` nodes / `1,024` TPUs / 1 flavor (`st51`) vs. `256` nodes / `2,048` TPUs / 2 flavors (`st55`, `1,200` workloads).",
			CrossCheck:   "Both complete `100%` of >1,080 TAS workloads with `0` evictions while `st55` doubles concurrent pod capacity to `512` pods (`2,048` TPUs).",
		},
	},
	"st52": {
		{
			PeerID:       "st51",
			Relationship: "160-Node Multi-Slice (`4`/`2`/`1`-Node) TAS `JobSet`s vs. 128-Node `2`/`1`-Node TAS Jobs Pair",
			KnobChanged:  "`40` `4`-node rack `t0` `JobSet`s + `80` `2`-node `JobSet`s + `1,000` `1`-node `Job`s (`st52`) vs. `64` `2`-node `t0` `Job`s + `1,024` `1`-node `Job`s (`st51`).",
			CrossCheck:   "Both complete `100%` of workloads with `0` evictions and `0` duplicate child `Job` submissions.",
		},
	},
	"st53": {
		{
			PeerID:       "st54",
			Relationship: "TAS Rack-Blocked Backfill (`st53`) vs. Mixed Required/Preferred/Unconstrained TAS (`st54`) Pair",
			KnobChanged:  "`32` rack-pinning `t0` blockers delaying `8` full-rack `32`-TPU jobs while `1,016` host jobs backfill (`st53`) vs. `48` `t0` `2`-pod TAS jobs (half partially bound at `t0`) + `1,056` required/preferred/unconstrained arrivals (`st54`).",
			CrossCheck:   "`st53` delays `arr-fullrack-*` until `t >= 16s` while maintaining `> 90%` backfill utilization; `st54` reconstructs all `96` `t0` pods (`48` bound + `24`+`24` Tier-4 synthesized) and completes `1,104` workloads.",
		},
	},
	"st54": {
		{
			PeerID:       "st53",
			Relationship: "Partial Vanilla-K8s `t0` TAS Synthesis + 3 TAS Modes (`st54`) vs. TAS Rack Backfill (`st53`)",
			KnobChanged:  "`24` partially bound `t0` TAS jobs (`1/2` pods in `infra.json`) + `preferred`/`unconstrained` TAS modes (`st54`) vs. `required`-only rack backfill (`st53`).",
			CrossCheck:   "`st54` reports `Initial Kueue Workloads: 48 PodGroup(s) (96 pod(s))` (verifying partial-pod Tier 4 synthesis) and `1,104` completed workloads.",
		},
	},
	"st55": {
		{
			PeerID:       "st51",
			Relationship: "256-Node Dual-Flavor TAS Fleet (`st55`) vs. 128-Node Single-Flavor TAS (`st51`)",
			KnobChanged:  "`256` nodes (`2,048` TPUs, `st-tpu-pool-a` + `st-tpu-pool-b`, `1,200` workloads) vs. `128` nodes (`1,024` TPUs, `1,088` workloads).",
			CrossCheck:   "`st55` syncs `256` nodes without ConfigMap overflow and saturates both `1,024`-TPU flavors concurrently (`2,048` TPUs total).",
		},
	},
	"st56": {
		{
			PeerID:       "st47",
			Relationship: "128-Node TAS vs. Quota-Only Intra-CQ Preemption Pair",
			KnobChanged:  "7-level TAS `2x2x2-id` preemption (`st56`, `1,060` workloads) vs. quota-only preemption (`st47`, `1,080` workloads).",
			CrossCheck:   "Both evict `>= 64` `t0` `p-low` `PodGroup`s (`512` TPUs) at `t=3s` and dynamically resubmit all `64` victims.",
		},
	},
	"st57": {
		{
			PeerID:       "st59",
			Relationship: "Unbounded TAS Cohort Borrowing (`200%`, `st57`) vs. Capped TAS `borrowingLimit: 256` (`150%`, `st59`)",
			KnobChanged:  "Unbounded Cohort borrowing + lender reclaim (`st57`) vs. `borrowingLimit: 256` / `lendingLimit: 256` with idle donor (`st59`) on `128` TAS nodes.",
			CrossCheck:   "Borrower `Sec 5.1` hits `200.0%` (`1,024/512`) in `st57` with `>= 64` reclaims (`64` `t0` `PodGroup`s at `t=3s`), whereas `cq-tas-capped` in `st59` is strictly capped at `150.0%` (`768/512`) with `0` evictions and `32` idle nodes.",
		},
		{
			PeerID:       "st48",
			Relationship: "TAS (`st57`) vs. Quota-Only (`st48`) Cohort Borrowing & Reclamation Pair",
			KnobChanged:  "7-level TAS (`st57`) vs. quota-only (`st48`).",
			CrossCheck:   "Both reclaim at least `50%` of cluster TPUs (`>= 64` vs. `>= 72` reclaims) from `200%`-borrowing `t0` `PodGroup`s upon lender arrival.",
		},
	},
	"st58": {
		{
			PeerID:       "st49",
			Relationship: "160-Node TAS (`st58`) vs. Quota-Only (`st49`) 4-CQ Fair Sharing Pair",
			KnobChanged:  "7-level TAS (`st58`, `1,140` workloads) vs. quota-only (`st49`, `1,160` workloads) on `160` nodes (`1,280` TPUs).",
			CrossCheck:   "Both trigger `>= 120` `InCohortFairSharing` evictions (`120` `t0` monopolizer `PodGroup`s at `t=3s`) so all 4 CQs converge to `320` TPUs (`25%` each).",
		},
	},
	"st59": {
		{
			PeerID:       "st57",
			Relationship: "TAS `borrowingLimit` `150%` Ceiling (`st59`) vs. `200%` Full Cohort Borrowing (`st57`)",
			KnobChanged:  "`borrowingLimit: 256` (`st59`) vs. unlimited Cohort borrowing (`st57`).",
			CrossCheck:   "`cq-tas-capped` `Sec 5.1 P90/P99` stays `<= 150.0%` (`768/512`) and `Sec 5.4 <= 75.0%` in `st59`, vs. `200.0%` peak in `st57`.",
		},
	},
	"st60": {
		{
			PeerID:       "st50",
			Relationship: "144-Node TAS Hybrid Multi-API (`st60`) vs. 128-Node Quota-Only Hybrid Multi-API (`st50`) Pair",
			KnobChanged:  "7-level TAS on `144` nodes (`st60`, `1,080` Kueue workloads) vs. quota-only on `128` nodes (`st50`, `1,064` Kueue workloads).",
			CrossCheck:   "Both cleanly separate `16` `infra-pods` from `48` multi-API `t0` `PodGroup(s)` (`64` pod(s)) + `16` infinite `Deployment(s)` (`64` Kueue `t0` workloads / `80` pods total), complete all finite arrivals, keep `16` infinite `Deployment`s `active_at_end`, and round-trip through `cluster-scraper` without phantom pod duplication.",
		},
	},

	// Failure, WFPR & interrupted-replay scenarios (st61-st75)
	"st61": {
		{
			PeerID:       "st63",
			Relationship: "Exact TAS Rack Node-Failure A/B Twin (`1` Spare Node Hot-Swap `st61` vs. `0` Spare Nodes FailFast Eviction `st63`)",
			KnobChanged:  "`3`-pod (`12`-TPU) rack `Job`s leaving `st-node-03` spare in `p224-0` (`st61`) vs. `4`-pod (`16`-TPU) full-rack `Job`s leaving `0` spare nodes (`st63`) when `st-node-00` fails at `t=6s`.",
			CrossCheck:   "`Sec 5.3 Evictions` flips from **`0` (`st61`, in-place TAS hot-swap)** to **`1` (`st63`, `NodeFailures` FailFast eviction)**, proving Kueue replaces failed TAS nodes without eviction iff a healthy spare exists in the required topology domain.",
		},
		{
			PeerID:       "st62",
			Relationship: "`Node` `NotReady` Hot-Swap (`st61`) vs. `Node` `Deleted` Hot-Swap + Scale-Up (`st62`)",
			KnobChanged:  "`Node` `Update` (`Ready=False`) in `st61` vs. `Node` `Deleted` (`!nodeExists`) + post-`t0` `Node` `New` (`st-node-08`) in `st62`.",
			CrossCheck:   "Both `st61` and `st62` complete Wave 1 with **`0` Workload evictions** via TAS hot-swap, while `st62` additionally unblocks `4`-node full-rack Wave-2 `JobSet`s once `st-node-08` joins.",
		},
	},
	"st62": {
		{
			PeerID:       "st61",
			Relationship: "`Node` `Deleted` + Scale-Up (`st62`) vs. `Node` `NotReady` (`st61`) Hot-Swap Pair",
			KnobChanged:  "Mid-run `Node` deletion + replacement node addition (`st62`) vs. mid-run `Ready=False` transition (`st61`).",
			CrossCheck:   "Both achieve `0` Workload evictions; `st62` completes `4/4` `JobSet`s including `2` full-rack Wave-2 jobs requiring the newly added `st-node-08`.",
		},
	},
	"st63": {
		{
			PeerID:       "st61",
			Relationship: "Exact TAS Rack Node-Failure A/B Twin (`0` Spare Nodes FailFast Eviction `st63` vs. `1` Spare Node Hot-Swap `st61`)",
			KnobChanged:  "`4`-pod full-rack `Job` (`0` spares, `st63`) vs. `3`-pod rack `Job` (`1` spare, `st61`).",
			CrossCheck:   "`st63` records `1` `NodeFailures` eviction + `PartialExecution (interruptionReason='NodeFailure')` before re-admitting on `st-node-00` recovery at `t=13s`, whereas `st61` records `0` evictions.",
		},
	},
	"st64": {
		{
			PeerID:       "st61",
			Relationship: "Sequential Dual-Node Failure (`st64`) vs. Single-Node Failure (`st61`) Pair",
			KnobChanged:  "Two nodes (`st-node-00` at `t=4s`, `st-node-01` at `t=8s`) failing on the same `4`-pod block `Job` (`st64`) vs. single node failure (`st61`).",
			CrossCheck:   "Both `st-node-00` and `st-node-01` remain `Ready=False` throughout `st64` while the `4`-pod `Job` recovers onto healthy spares `st-node-02..07` and finishes cleanly.",
		},
	},
	"st65": {
		{
			PeerID:       "st61",
			Relationship: "Non-TAS `NoExecute` Pod Rescheduling + Preemption (`st65`) vs. TAS In-Place Hot-Swap (`st61`)",
			KnobChanged:  "Quota-only non-TAS cluster with `NoExecute` node taint + `p-high` preemption (`st65`) vs. 7-level TAS rack hot-swap (`st61`).",
			CrossCheck:   "In `st65`, the `t=5s` node failure causes `0` Kueue evictions (pod reschedules to spare node), while the `t=9s` `p-high` wave causes exact `2` `InClusterQueue` preemption evictions.",
		},
	},
	"st66": {
		{
			PeerID:       "st67",
			Relationship: "Exact Time-Compression A/B Twin (`1.0x` Native `timeout=8s` `st66` vs. `5.0x` Speedup `timeout=40s -> 8s` `st67`)",
			KnobChanged:  "All raw trace timings and `--wait-for-pods-ready-timeout` scaled by `5x` (`8s -> 40s`) and replayed with `--speedup 5` in `st67`.",
			CrossCheck:   "Both `st66` and `st67` evict the stuck head `JobSet` at **`~8s` wall clock**, admit both healthy peers at `~8s` wall, and finish in **`~18s–22s` wall clock** with `1` eviction.",
		},
		{
			PeerID:       "st68",
			Relationship: "Explicit Short Timeout (`st66`) vs. `--duration`-Clamped `10m -> 12s` Timeout (`st68`)",
			KnobChanged:  "Raw `--wait-for-pods-ready-timeout 8s` (`st66`) vs. `--wait-for-pods-ready-timeout 10m --duration 24s` auto-clamped to `12s` (`st68`).",
			CrossCheck:   "Both evict the stuck head job (`~8s` in `st66` vs. `~12s` in `st68`) and complete both healthy peer jobs within the run window.",
		},
	},
	"st67": {
		{
			PeerID:       "st66",
			Relationship: "Exact Time-Compression A/B Twin (`5.0x` Speedup `st67` vs. `1.0x` Native `st66`)",
			KnobChanged:  "`--speedup 5 --wait-for-pods-ready-timeout 40s` (`st67`) vs. `--speedup 1 --wait-for-pods-ready-timeout 8s` (`st66`).",
			CrossCheck:   "Wall-clock duration (`~18s–22s`), `Sec 5.3 = 1` eviction, and `Sec 5.4 ≈ 48%–62%` match `st66` within timing jitter.",
		},
	},
	"st68": {
		{
			PeerID:       "st66",
			Relationship: "`--duration`-Clamped `waitForPodsReady` Timeout (`st68`) vs. Native `8s` Timeout (`st66`)",
			KnobChanged:  "`--wait-for-pods-ready-timeout 10m` clamped by `--duration 24s` to `12s` (`st68`) vs. native `8s` (`st66`).",
			CrossCheck:   "`st68` banner shows `timeout=12s (raw 600s), clamped-to-duration`, healthy peers wait `~11s–12s` (`+4s` vs. `st66`), and `Sec 5.3 = 1`.",
		},
	},
	"st69": {
		{
			PeerID:       "st66",
			Relationship: "Post-Running `recoveryTimeout` Eviction (`st69`) vs. Initial-Startup `timeout` Eviction (`st66`)",
			KnobChanged:  "Workload reaches `PodsReady=True` first and loses 1 node at `t=4s` (`recoveryTimeout=6s` in `st69`) vs. never reaching `PodsReady=True` (`timeout=8s` in `st66`).",
			CrossCheck:   "In `st69`, `recoveryTimeout` evicts `job-4n-recover` at `t≈10s` (`4s + 6s`), unblocking `2` `1`-node peers before `st-node-00` recovers at `t=18s` so all `3/3` jobs succeed.",
		},
	},
	"st70": {
		{
			PeerID:       "st66",
			Relationship: "Sub-Timeout `blockAdmission` Startup Gate (`st70`) vs. Over-Timeout Eviction (`st66`)",
			KnobChanged:  "`8s` pod startup delay `< 25s` timeout with `--wait-for-pods-ready-block-admission` (`st70`) vs. `60s` startup delay `> 8s` timeout (`st66`).",
			CrossCheck:   "`st70` records **`0` evictions** while holding followers for `~7s` (`Sec 5.2 AVG >= 4.5s` despite `75%` free quota), whereas `st66` records `1` eviction.",
		},
	},
	"st71": {
		{
			PeerID:       "st72",
			Relationship: "Exact Interrupted-Workload Replay A/B Twin (`--interrupted-duration-multiplier 2.5` `st71` vs. Explicit True-Length Override `st72`)",
			KnobChanged:  "Uniform `2.5x` multiplier (`8s -> 20s` in `st71`) vs. schema `trueDurationSeconds: 16s` + CLI `--interrupted-duration-override ...=24s` (`st72`) on the exact same `8.0s` preempted `PartialExecution`-only trace.",
			CrossCheck:   "Both replay strictly longer than the `8.0s` interrupted recording (`20s` uniform in `st71`, `Sec 5.4 ≈ 95%`; `16s` + `24s` two-tier in `st72`, `Sec 5.4 ≈ 83%`).",
		},
	},
	"st72": {
		{
			PeerID:       "st71",
			Relationship: "Exact Interrupted-Workload Replay A/B Twin (True-Length Override `st72` vs. Multiplier `st71`)",
			KnobChanged:  "Per-workload `trueDurationSeconds` (`16s`) + CLI `--interrupted-duration-override` (`24s`) in `st72` vs. `--interrupted-duration-multiplier 2.5` (`20s`) in `st71`.",
			CrossCheck:   "Outline & live `cluster-scraper` confirm `min=16s, max=24s` in `st72` vs. `min=20s, max=20s` in `st71`.",
		},
	},
	"st73": {
		{
			PeerID:       "st71",
			Relationship: "Schema `NodeFailure` `missingDurationMultiplier` + `FullExecution` Mix (`st73`) vs. CLI `Preempted` Multiplier (`st71`)",
			KnobChanged:  "`NodeFailure` `PartialExecution` (`7s * 2.5 = 17.5s`) mixed with `FullExecution` (`14s`) peers (`st73`) vs. all-`Preempted` `PartialExecution` (`8s * 2.5 = 20s`, `st71`).",
			CrossCheck:   "In `st73`, `FullExecution` peers stay at exact `14.0s` while `NodeFailure` interrupted jobs expand to `17.5s` (`> 7.0s`).",
		},
	},
	"st74": {
		{
			PeerID:       "st71",
			Relationship: "Interrupted `t0` `PodGroup` Extension + `ScrapeEnded` Flush (`st74`) vs. Arriving `PartialExecution` Multiplier (`st71`)",
			KnobChanged:  "Pre-admitted `t0` `PodGroup`s (`6s -> 15s` at `2.5x`) + mid-flight `--duration 22s` cutoff (`st74`) vs. `NotAdmitted` arriving jobs (`st71`).",
			CrossCheck:   "`st74` proves `t0` interrupted-only pods extend past `6s` to `15s` when unpreempted AND `cluster-scraper` flushes `ScrapeEnded` `PartialExecution` for all `4` jobs still running at `t=22s`.",
		},
	},
	"st75": {
		{
			PeerID:       "st61",
			Relationship: "Combined Multi-Fault Stress (`st75`) vs. Isolated TAS Hot-Swap (`st61`)",
			KnobChanged:  "`st75` combines `st61`'s TAS rack hot-swap (`st-node-08 -> st-node-11`) with `p-high` preemption of `2` `t0` `PodGroup`s (`2.0x` partial multiplier `8s -> 16s`) and `8s` `waitForPodsReady` deactivation.",
			CrossCheck:   "`st75` records `3` total evictions (`2` `InClusterQueue` + `1` `PodsReadyTimeout`, **`0` `NodeFailures`**) and completes all `6` healthy workflows.",
		},
	},

	// Kueue Configuration scenarios (st76-st80)
	"st76": {
		{
			PeerID:       "st77",
			Relationship: "Exact Global Fair-Sharing A/B Twin (`fairSharing` Enabled `st76` vs. Disabled Globally `st77` via `Configuration`)",
			KnobChanged:  "`Configuration.fairSharing` enabled (`[LessThanOrEqualToFinalShare, LessThanInitialShare]`, `st76`) vs. omitted (`cfg.FairSharing == nil`, `st77`) in `infra.json` on identical queues (`reclaimWithinCohort: Any`) and workloads.",
			CrossCheck:   "`Sec 5.3` flips from **`3` `FairSharing` preemptions (`st76`)** to **`0` evictions (`st77`)**, and `Sec 5.2` `p-alpha` wait jumps from **`< 2.5s` (`st76`)** to **`~19s` (`st77`)** without any CLI flags.",
		},
		{
			PeerID:       "st78",
			Relationship: "Exact Fair-Sharing Strategy Rule Twin (`[LessThanOrEqualToFinalShare, LessThanInitialShare]` `st76` vs. `[LessThanOrEqualToFinalShare]` Only `st78`)",
			KnobChanged:  "Removing `LessThanInitialShare` from `Configuration.fairSharing.preemptionStrategies` in `st78`.",
			CrossCheck:   "`Sec 5.3` drops from **`3` preemptions (`st76`)** to **`2` preemptions (`st78`)**, protecting `cq-beta`'s `24`-TPU job (`TargetNewShare=0.00 < PreemptorNewShare=0.375`) while shifting `p-alpha` wait from `< 2.5s` (`4/4` immediate) to bimodal `AVG ~10.5s` (`2/4` immediate, `2/4` `~19s`).",
		},
	},
	"st77": {
		{
			PeerID:       "st76",
			Relationship: "Exact Global Fair-Sharing A/B Twin (`fairSharing` Disabled Globally `st77` vs. Enabled `st76`)",
			KnobChanged:  "`Configuration` omits `fairSharing` (`st77`) vs. enables `fairSharing` (`st76`).",
			CrossCheck:   "`st77` proves the `Configuration` statement in `infra.json` disables Fair Sharing in the deployed chamber (`0` evictions, `p-alpha` wait `~19s`) even when `ClusterQueue`s specify `reclaimWithinCohort: Any` and `fairSharing.weight: 1`.",
		},
		{
			PeerID:       "st78",
			Relationship: "Global Fair-Sharing Disabled (`st77`) vs. Strict `LessThanOrEqualToFinalShare` Only (`st78`)",
			KnobChanged:  "`fairSharing` omitted (`0` strategies, `st77`) vs. `preemptionStrategies: [LessThanOrEqualToFinalShare]` (`st78`).",
			CrossCheck:   "Across `st77 -> st78 -> st76`, `FairSharing` preemptions step monotonically **`0 -> 2 -> 3`** and immediate `p-alpha` admissions step **`0/4 -> 2/4 -> 4/4`**.",
		},
	},
	"st78": {
		{
			PeerID:       "st76",
			Relationship: "Exact Fair-Sharing Strategy Rule Twin (`[LessThanOrEqualToFinalShare]` Only `st78` vs. Default Dual-Rule `st76`)",
			KnobChanged:  "`Configuration.fairSharing.preemptionStrategies` restricted to `['LessThanOrEqualToFinalShare']` (`st78`) vs. `['LessThanOrEqualToFinalShare', 'LessThanInitialShare']` (`st76`).",
			CrossCheck:   "`st78` evicts only the `2` `4`-TPU jobs (`FairSharing=2`) and protects the `24`-TPU job, whereas `st76` additionally evicts the `24`-TPU job via `LessThanInitialShare` (`FairSharing=3`).",
		},
		{
			PeerID:       "st77",
			Relationship: "Strict `LessThanOrEqualToFinalShare` Fair Sharing (`st78`) vs. Global Fair Sharing Disabled (`st77`)",
			KnobChanged:  "`preemptionStrategies: [LessThanOrEqualToFinalShare]` (`st78`) vs. `fairSharing` disabled (`st77`).",
			CrossCheck:   "`st78` reclaims `8` TPUs (`2` evictions) immediately for `cq-alpha`, whereas `st77` reclaims `0` TPUs (`0` evictions).",
		},
	},
	"st79": {
		{
			PeerID:       "st80",
			Relationship: "Exact Admission-Based Fair Sharing A/B Twin (`admissionFairSharing` Enabled `st79` vs. Disabled `st80` via `Configuration`)",
			KnobChanged:  "`Configuration.admissionFairSharing` configured (`usageHalfLifeTime: 20s, usageSamplingInterval: 1s, google.com/tpu: 1`, `st79`) vs. omitted (`st80`) on identical `cq-afs` (`UsageBasedAdmissionFairSharing`), `LocalQueue`s, and 16 workloads.",
			CrossCheck:   "In `st79`, `kueue_local_queue_admission_fair_sharing_usage` is `> 0` and all `4` `lq-light` (`p-light`) jobs jump into Wave 2 (**`wait ≈ 5s–6.5s`**); in `st80`, FIFO holds `p-light` until Wave 4 (**`wait ≈ 21s–24s`**, `+16s` delta) with `0` evictions in both.",
		},
	},
	"st80": {
		{
			PeerID:       "st79",
			Relationship: "Exact Admission-Based Fair Sharing A/B Twin (`admissionFairSharing` Disabled `st80` vs. Enabled `st79` via `Configuration`)",
			KnobChanged:  "`Configuration` omits `admissionFairSharing` (`st80`) vs. enables `admissionFairSharing` (`st79`).",
			CrossCheck:   "Proves `ClusterQueue.spec.admissionScope.admissionMode: UsageBasedAdmissionFairSharing` is inert without `Configuration.admissionFairSharing`: `p-light` waits `~21s–24s` (`st80`) vs. `~5s–6.5s` (`st79`).",
		},
	},

	// Deployment scenarios (st81-st90)
	"st81": {
		{
			PeerID:       "st82",
			Relationship: "Exact `Deployment` Scale-Up A/B Twin (`16`-TPU Full Headroom `st81` vs. `8`-TPU Quota Cap `st82`)",
			KnobChanged:  "`ClusterQueue` `google.com/tpu` `nominalQuota` changes from `16` (`st81`) to `8` (`st82`) on identical `infer-api` `ScaleUp 2 -> 6` (`2` TPUs/pod) at `t=+10s`.",
			CrossCheck:   "`st81` admits all `6` replicas (`admitted=6, pending=0`, `Sec 5.4 active_at_end=6`), whereas `st82` caps admission at `4` replicas (`admitted=4, pending=2`, `Sec 5.1 = 100%` of `8`-TPU CQ, `Sec 5.4 Unadmitted=2`).",
		},
	},
	"st82": {
		{
			PeerID:       "st81",
			Relationship: "Exact `Deployment` Scale-Up A/B Twin (`8`-TPU Quota Cap `st82` vs. `16`-TPU Full Headroom `st81`)",
			KnobChanged:  "`ClusterQueue` `google.com/tpu` `nominalQuota` (`8` in `st82` vs. `16` in `st81`).",
			CrossCheck:   "Proves Kueue gates individual `Deployment` scale-up pods at the `ClusterQueue` quota boundary (`4` running + `2` gated in `st82` vs. `6` running in `st81`, `0` evictions in both).",
		},
	},
	"st83": {
		{
			PeerID:       "st84",
			Relationship: "Exact `Deployment` Scale-Down A/B Twin (`ScaleDown 8 -> 4 -> 0` `st83` vs. Unscaled `8`-Replica Blocker `st84`)",
			KnobChanged:  "Replaying post-`t0` `ScaleDown` updates (`8 -> 4` at `t=+10s`, `4 -> 0` at `t=+26s` in `st83`) vs. omitting `ScaleDown` updates (`st84`) on identical `srv-pool` + `2` `4`-TPU batch `Job`s.",
			CrossCheck:   "`st83` unblocks both `batch-0` and `batch-1` at `t=+10s` (`pods succeeded=4`, `Unadmitted=0`) and scales cleanly to `0` at `t=+26s` (`completed=10, active_at_end=0`), whereas `st84` starves both batch `Job`s (`pods succeeded=0`, `Unadmitted=2`, `active_at_end=8`).",
		},
	},
	"st84": {
		{
			PeerID:       "st83",
			Relationship: "Exact `Deployment` Scale-Down A/B Twin (Unscaled Control `st84` vs. `ScaleDown 8 -> 4 -> 0` `st83`)",
			KnobChanged:  "Omitting `ScaleDown` updates (`st84`) vs. applying `8 -> 4 -> 0` (`st83`).",
			CrossCheck:   "Confirms `srv-pool`'s `8` long-running pods (`restartPolicy: Always`) never prematurely complete and permanently hold `16/16` TPUs until an explicit `ScaleDown` or `Deleted` event frees quota.",
		},
	},
	"st85": {
		{
			PeerID:       "st86",
			Relationship: "Exact `Deployment` Rolling-Upgrade Strategy A/B Twin (`maxUnavailable: 1, maxSurge: 0` `st85` vs. `maxUnavailable: 0, maxSurge: 2` `st86`)",
			KnobChanged:  "ONLY `spec.strategy.rollingUpdate` changes (`{maxUnavailable: 1, maxSurge: 0}` in `st85` vs. `{maxUnavailable: 0, maxSurge: 2}` in `st86`) on identical `4`-replica `v1 -> v2` `templateHash` upgrade inside a tight `8`-TPU `ClusterQueue`.",
			CrossCheck:   "`st85` completes all `4` `v2` replacements (`8` total admissions = `4` retired `v1` + `4` active `v2`, `pending=0`), whereas `st86` deadlocks with `2` surge `v2` pods gated (`4` total admissions, `pending=2`, `Unadmitted=2`).",
		},
	},
	"st86": {
		{
			PeerID:       "st85",
			Relationship: "Exact `Deployment` Rolling-Upgrade Strategy A/B Twin (Surge Deadlock `st86` vs. Clean `maxUnavailable: 1` Rollout `st85`)",
			KnobChanged:  "`{maxUnavailable: 0, maxSurge: 2}` (`st86`) vs. `{maxUnavailable: 1, maxSurge: 0}` (`st85`).",
			CrossCheck:   "Demonstrates why Kueue-managed `Deployment`s in tight `ClusterQueue`s need `maxUnavailable >= 1` (or spare surge quota): `admitted_workloads_total` is `4` (`pending=2`) in `st86` vs. `8` (`pending=0`) in `st85`.",
		},
	},
	"st87": {
		{
			PeerID:       "st88",
			Relationship: "Exact `Deployment` Pause/Resume A/B Twin (`Paused` at `t=+8s` + `Resumed` at `t=+24s` `st87` vs. Immediate Unpaused Upgrade `st88`)",
			KnobChanged:  "Wrapping the `t=+11s` `1 -> 4` TPU/pod `Upgrade` in `Paused` (`t=+8s`) and `Resumed` (`t=+24s`) in `st87` vs. unpaused rollout at `t=+11s` in `st88`.",
			CrossCheck:   "Both admit `6` total replica `Workload`s (`3` `v1` + `3` `v2`), but deferring rollout by `13s` in `st87` keeps `Sec 5.1 AVG` (`~41%` vs. `~59%`) and `Sec 5.4 EFFECTIVE SAT` (`~36%–45%` vs. `~54%–63%`) strictly lower than `st88`.",
		},
	},
	"st88": {
		{
			PeerID:       "st87",
			Relationship: "Exact `Deployment` Pause/Resume A/B Twin (Immediate Unpaused Upgrade `st88` vs. Paused/Resumed Rollout `st87`)",
			KnobChanged:  "Immediate rollout at `t=+11s` (`st88`) vs. paused rollout until `t=+24s` (`st87`).",
			CrossCheck:   "`Sec 5.4 EFFECTIVE SAT` rises by `~16–20pp` in `st88` because `3 x 4` TPU `v2` pods run for `~29s` (`t=11..40s`) instead of `~16s` (`t=24..40s`).",
		},
	},
	"st89": {
		{
			PeerID:       "st90",
			Relationship: "`t0` `Deployment` Partial Status & Preemption Healing (`st89`) vs. `t0` `Deployment` Deletion & Re-Creation Lifecycle (`st90`)",
			KnobChanged:  "`st89` tests `t0` partial readiness (`4/6`) + `LowerPriority` preemption (`4` evictions) + `ReplicaSet` self-healing; `st90` tests graceful `t0` `Deployment` `Deleted` (`t=+8s`), incarnation-`1` same-name re-creation (`t=+12s`), and `canary-srv` creation/deletion (`0` evictions).",
			CrossCheck:   "`Sec 5.3` records **`4` preemptions (`Excluded=4`) in `st89`** vs. **`0` evictions (`Excluded=0`, `completed=6` cleanly retired serving replicas) in `st90`**, proving `pkg/metrics` separates preempted serving pods from cleanly deleted/retired serving pods.",
		},
	},
	"st90": {
		{
			PeerID:       "st89",
			Relationship: "`t0` `Deployment` Deletion & Re-Creation (`st90`) vs. `t0` `Deployment` Preemption & Self-Healing (`st89`)",
			KnobChanged:  "Explicit `Deleted` + `New` re-creation (`st90`, `0` evictions) vs. `LowerPriority` preemption by `urgent-eval` (`st89`, `4` evictions).",
			CrossCheck:   "`st90` retires `6` serving replicas cleanly (`completed=6, Excluded=0`) and ends with `6` `ephemeral-srv` inc-`1` replicas (`12/16` TPUs), whereas `st89` excludes `4` preempted serving replicas (`Excluded=4`) and heals back to `16/16` TPUs.",
		},
	},

	// Hashing scenarios (st91-st95)
	"st91": {
		{
			PeerID:       "st92",
			Relationship: "Exact `--hash-names` vs. Plaintext Batch `JobSet` A/B Twin (`st91` Hashed vs. `st92` Plaintext)",
			KnobChanged:  "HMAC-SHA256 `h-<32hex>` workflow names, independent hashed `workloadName`s, and hashed sensitive label values (`st91`) vs. plaintext names/labels (`st92`) on identical cluster, queues, and durations.",
			CrossCheck:   "`st91` and `st92` MUST produce matching `Sec 5.1 (~95%–100%)`, `Sec 5.2 (p-std AVG ~5.0s–6.5s)`, `Sec 5.3 (0 evictions)`, and `Sec 5.4 (8 completed, ~90%–100%)`, proving `--hash-names` anonymization preserves replay fidelity.",
		},
	},
	"st92": {
		{
			PeerID:       "st91",
			Relationship: "Plaintext Control Twin of `st91` & Live `--scrape-hash-names` Capture Source",
			KnobChanged:  "Plaintext names & sensitive organizational labels (`st92`) vs. pre-hashed `--hash-names` bundle (`st91`).",
			CrossCheck:   "Replay metrics MUST match `st91`, and attaching `--scrape-hash-names` to `st92` MUST strip all raw names and sensitive label values (`alice-researcher`, `ml-core`, `secret-llm-v4`, `cc-999`).",
		},
	},
	"st93": {
		{
			PeerID:       "st32",
			Relationship: "Hashed `t0` Hybrid `JobSet` + `infra-pods` (`st93`) vs. Plaintext `t0` Hybrid Baseline (`st32`)",
			KnobChanged:  "All `t0` workflow, workload, and unmanaged pod names replaced with independent `h-<32hex>` digests (`st93`) vs. plaintext names (`st32`).",
			CrossCheck:   "`st93` MUST separate exact `2` `InitialWorkloadPodGroup`s and `2` `Initial Infra Pods` (zero leakage of hashed workflow pods into `infra-pods`), matching `st32`'s hybrid separation behavior.",
		},
	},
	"st94": {
		{
			PeerID:       "st85",
			Relationship: "Hashed `Deployment` Salted `templateHash` Upgrade & ScaleDown (`st94`) vs. Plaintext `Deployment` Rolling Upgrade (`st85`)",
			KnobChanged:  "`h-<32hex>` Deployment name/selectors + HMAC-salted `th-<16hex>` `templateHash` + `ScaleDown 4 -> 2 -> 0` with hashed batch `Job` (`st94`) vs. plaintext rolling upgrade (`st85`).",
			CrossCheck:   "`st94` rolls all `4` v1 pods to `4` v2 pods cleanly (`0` evictions), unblocks the hashed batch `Job` at `t=+18s`, and credits all `9` workloads (`completed=9, active=0, excluded=0`).",
		},
	},
	"st95": {
		{
			PeerID:       "st40",
			Relationship: "Hashed TAS + Annotation-Only `t0` `PodGroup` + Preemption (`st95`) vs. Plaintext `t0` TAS Baseline (`st40`)",
			KnobChanged:  "Annotation-only `kueue.x-k8s.io/pod-group-name: h-<32hex>` `t0` `PodGroup`s + hashed TAS `JobSet`s with `LowerPriority` preemption (`st95`) vs. plaintext `t0` TAS (`st40`).",
			CrossCheck:   "`st95` groups both annotation-only hashed `PodGroup`s into `[TAS]` `InitialWorkloadPodGroup`s (`Initial Infra Pods: 0`) and triggers `1` `Preempted` eviction so `p-high` admits in `< 2.5s`.",
		},
	},

	// Full anonymization scenarios (st96-st98)
	"st96": {
		{
			PeerID:       "st18",
			Relationship: "Full-Anonymization Multi-NS `Cohort` Reclaim (`st96`) vs. Single-NS `Cohort` Reclaim Baseline (`st18`)",
			KnobChanged:  "Adds multi-namespace org labels, custom `ReplicatedJob` names, explicit `Configuration`, and named `Cohort`/`ResourceFlavor`/`ClusterQueue`/`LocalQueue` identifiers targeting `--scrape-full-anonymization` (`st96`) vs. core `Cohort` reclaim baseline (`st18`).",
			CrossCheck:   "Both `st96` (Original Chamber A and anonymized Chamber B) and `st18` trigger exact `4` Cohort reclaims (`reclaimWithinCohort: Any`) with `< 2.5s` high-priority wait and `0` failed pods.",
		},
		{
			PeerID:       "st92",
			Relationship: "Full Queue/Infra Anonymization Capture Target (`st96`, `--full-anonymization`) vs. Workload-Only Hashing Capture Target (`st92`, `--hash-names`)",
			KnobChanged:  "`--scrape-full-anonymization` additionally anonymizes `Cohort`, `ResourceFlavor`, `ClusterQueue`, `LocalQueue`, and non-system `Namespace`s (`st96`) vs. `--scrape-hash-names` leaving infrastructure/queue names plaintext (`st92`).",
			CrossCheck:   "Scraping `st96` with `--scrape-full-anonymization --scrape-dictionary-file` strips every org/queue/flavor/cohort/namespace token and replays identically in Chamber B, with a mode `0600` dictionary mapping them back.",
		},
	},
	"st97": {
		{
			PeerID:       "st95",
			Relationship: "Full-Anonymization Dual-Flavor 7-Level TAS `t0` `PodGroup` (`st97`) vs. Workload-Only Hashed TAS `t0` `PodGroup` (`st95`)",
			KnobChanged:  "Dual heterogeneous `ResourceFlavor`s (`rf-tpu-tas` + `rf-cpu-gen4`) + preserved `infra-pods` pod for live `--scrape-full-anonymization` round-trip (`st97`) vs. pre-hashed single-flavor TAS preemption (`st95`).",
			CrossCheck:   "Both `st97` Chamber A and its anonymized Chamber B bootstrap `1` TAS `t0` `PodGroup` (`2` pods) + `1` non-Kueue pod in plaintext `infra-pods`, holding `vis-train-1` for `~12s–13s` and `etl-batch-3` for `~10s–11s` with `0` evictions.",
		},
		{
			PeerID:       "st93",
			Relationship: "Preserved `infra-pods` Under `--full-anonymization` (`st97`) vs. Hashed `t0` Hybrid `infra-pods` (`st93`)",
			KnobChanged:  "Verifies `infra-pods` stays plaintext with out-of-scope pod `bg-monitor-agent-0` aggregated into `unmanaged-pods-<hashed-node>` while tenant namespaces (`tenant-vision-tas`, `tenant-cpu-batch`), `Node`s, and `Topology` (`tas-7level-tree`) are anonymized under `--scrape-full-anonymization` (`st97`) vs. single-namespace `--hash-names` hybrid separation (`st93`).",
			CrossCheck:   "`Initial Infra Pods` stays exact `1` in both `st97` Chamber A and anonymized Chamber B (never leaked into Kueue `PodGroup`s and never re-namespaced away from `infra-pods`).",
		},
	},
	"st98": {
		{
			PeerID:       "st94",
			Relationship: "Full-Anonymization `namespaceSelector` + `Deployment` Upgrade (`st98`) vs. Pre-Hashed `Deployment` Salted Upgrade (`st94`)",
			KnobChanged:  "Adds dual-namespace `ClusterQueue.spec.namespaceSelector` (`matchLabels` + `matchExpressions` on `kubernetes.io/metadata.name`) targeting live `--scrape-full-anonymization` round-trip (`st98`) vs. single-namespace pre-hashed `--hash-names` `Deployment` upgrade (`st94`).",
			CrossCheck:   "Both `st98` Chamber A and anonymized Chamber B keep `namespaceSelector` aligned with the anonymized `Namespace` names/labels, roll `4` v1 -> `4` v2 pods across salted `th-<16hex>` hashes (`0` evictions), and unblock `job-eod-reconcile` at `t=18s`.",
		},
	},

	// Label anonymization scenarios (st99-st101)
	"st99": {
		{
			PeerID:       "st98",
			Relationship: "Allowlist + Label-Key Hashing `namespaceSelector` (`st99`) vs. Denylist `--full-anonymization` `namespaceSelector` (`st98`)",
			KnobChanged:  "Switches from denylist `--full-anonymization` (`st98`, keeping keys plaintext) to allowlist + `--hash-label-keys` with exact-domain `--allow-plain-labels 'hnc.x-k8s.io/*'` (`st99`), hashing subdomain HNC keys, `kubernetes.io`/`k8s.io` labels, taints, tolerations, `topologyKey`, and `matchLabelKeys`.",
			CrossCheck:   "Both `st99` Chamber A and anonymized Chamber B match all `Namespace` selectors, `ResourceFlavor` taints/tolerations, and `podAntiAffinity`/`topologySpreadConstraints` identically (`6` finished, `0` failed, `0` evictions).",
		},
		{
			PeerID:       "st100",
			Relationship: "Exact-Domain Allowlist (`hnc.x-k8s.io/*`, `st99`) vs. Explicit Subdomain Allowlist (`*.public.example.com/*`, `st100`)",
			KnobChanged:  "`st99` allowlists only the apex domain `hnc.x-k8s.io/*` (hashing subdomains), whereas `st100` allowlists only subdomains `*.public.example.com/*` (hashing the apex domain) and exercises TAS `Topology` level key hashing.",
			CrossCheck:   "Neither allowlist pattern bleeds across the apex/subdomain boundary, and both round-trip cleanly into Chamber B with matching `Sec 5.1`–`5.4` metrics.",
		},
	},
	"st100": {
		{
			PeerID:       "st97",
			Relationship: "Custom TAS `Topology` Key Hashing (`st100`, `--hash-label-keys`) vs. Plain-Key 7-Level TAS (`st97`, `--full-anonymization`)",
			KnobChanged:  "Replaces default plain-key 7-level TAS (`st97`) with custom `corp.internal/*` TAS levels hashed to `k-<32-hex>` across `Node`, `Topology`, `TopologyAssignment`, and `JobSet` annotations (`st100`) while keeping lowest-level `kubernetes.io/hostname` key plain.",
			CrossCheck:   "Both `st100` Chamber A and anonymized Chamber B bootstrap `1` `t0` TAS `PodGroup` (`2` pods), hold `js-rack-03` for `~11s–13s`, and finish `6/6` workloads with `0` evictions.",
		},
		{
			PeerID:       "st99",
			Relationship: "Explicit Subdomain Allowlist (`*.public.example.com/*`, `st100`) vs. Exact-Domain Allowlist (`hnc.x-k8s.io/*`, `st99`)",
			KnobChanged:  "`st100` tests subdomain-only allowlisting (`*.public.example.com/*`) + TAS `Topology`/annotation key rewriting, complementing `st99`'s exact-domain allowlisting + selector/taint/spread key rewriting.",
			CrossCheck:   "Apex `public.example.com/internal-fleet` is hashed in `st100` while subdomain `tier1.public.example.com/hw-class` stays plain, mirroring `st99`'s exact-domain isolation.",
		},
	},
	"st101": {
		{
			PeerID:       "st99",
			Relationship: "Numeric `nodeAffinity` `Gt`/`Lt` Validation (`st101`) vs. Equality/Existence Selector Key Hashing (`st99`)",
			KnobChanged:  "Introduces numeric `nodeAffinity` `Gt`/`Lt` operators (`st101`) that must fail fast unless explicitly allowlisted, compared to equality/existence selectors (`st99`) that safely hash both keys and values.",
			CrossCheck:   "`st101` fails non-zero without `--scrape-allow-plain-labels`, succeeds with allowlisted `hw.example.com/{gpu-gen,rack-power-kw}`, and replays `8/8` Jobs cleanly in Chamber B while keeping all `corp.internal/*` keys/values anonymized.",
		},
	},
}

func allScenarioPairings() map[string][]scenarioPairing {
	out := make(map[string][]scenarioPairing, len(corePairings)+len(extPairings))
	for k, v := range corePairings {
		out[k] = v
	}
	for k, v := range extPairings {
		out[k] = v
	}
	return out
}
