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

func makeKueueConfigNode(idx int) common.OrderedObj {
	name := fmt.Sprintf("st-node-%02d", idx)
	return common.MakeKWOKNode(common.KWOKNodeOptions{
		Name: name,
		UID:  common.DetUID("node:" + name),
		Labels: common.Obj(
			common.K("beta.kubernetes.io/arch", "amd64"),
			common.K("beta.kubernetes.io/os", "linux"),
			common.K("kubernetes.io/arch", "amd64"),
			common.K("kubernetes.io/hostname", name),
			common.K("kubernetes.io/os", "linux"),
			common.K("kubernetes.io/role", "agent"),
			common.K("node-role.kubernetes.io/agent", ""),
			common.K("type", "kwok"),
			common.K("kueue-optimizer.gke.io/node-role", "agent"),
			common.K("cloud.google.com/gke-tpu-accelerator", defaultAccelLabel),
		),
		CPU:                            16,
		MemGi:                          64,
		AccelCount:                     common.IntPtr(4),
		IncludeNodeResourceAnnotations: common.BoolPtr(false),
		IncludePhase:                   true,
		ReadyMessage:                   common.StrPtr("kubelet is posting ready status"),
	})
}

func makeAFSClusterQueue(name string, tpuQuota, cpuQuota, memGiQuota int, admissionMode string) common.OrderedObj {
	return common.Obj(
		common.K("apiVersion", "kueue.x-k8s.io/v1beta2"),
		common.K("kind", "ClusterQueue"),
		common.K("metadata", common.Obj(
			common.K("name", name),
			common.K("uid", common.DetUID("cq:"+name)),
		)),
		common.K("spec", common.Obj(
			common.K("namespaceSelector", common.Obj()),
			common.K("queueingStrategy", "BestEffortFIFO"),
			common.K("preemption", common.Obj(
				common.K("withinClusterQueue", "Never"),
				common.K("reclaimWithinCohort", "Never"),
			)),
			common.K("admissionScope", common.Obj(
				common.K("admissionMode", admissionMode),
			)),
			common.K("resourceGroups", []common.OrderedObj{
				common.Obj(
					common.K("coveredResources", []string{"cpu", "memory", "google.com/tpu"}),
					common.K("flavors", []common.OrderedObj{
						common.Obj(
							common.K("name", defaultFlavor),
							common.K("resources", []common.OrderedObj{
								common.Obj(common.K("name", "cpu"), common.K("nominalQuota", strconv.Itoa(cpuQuota))),
								common.Obj(common.K("name", "memory"), common.K("nominalQuota", fmt.Sprintf("%dGi", memGiQuota))),
								common.Obj(common.K("name", "google.com/tpu"), common.K("nominalQuota", strconv.Itoa(tpuQuota))),
							}),
						),
					}),
				),
			}),
		)),
	)
}

func makeWeightedLocalQueue(name, clusterQueue, weight string) common.OrderedObj {
	return common.Obj(
		common.K("apiVersion", "kueue.x-k8s.io/v1beta2"),
		common.K("kind", "LocalQueue"),
		common.K("metadata", common.Obj(
			common.K("name", name),
			common.K("namespace", defaultNS),
			common.K("uid", common.DetUID("lq:"+defaultNS+"/"+name)),
		)),
		common.K("spec", common.Obj(
			common.K("clusterQueue", clusterQueue),
			common.K("fairSharing", common.Obj(
				common.K("weight", weight),
			)),
		)),
	)
}

func buildKueueConfig5Scenarios() []*ScenarioSpec {
	var scenarios []*ScenarioSpec

	buildTriadFixture := func(configObj common.OrderedObj) ([]common.OrderedObj, []common.OrderedObj, []common.OrderedObj) {
		inf := []common.OrderedObj{makeInfraEvent(configObj)}
		for i := 0; i < 8; i++ {
			inf = append(inf, makeInfraEvent(makeKueueConfigNode(i)))
		}
		inf = append(inf,
			makeInfraEvent(makeNamespace(defaultNS)),
			makeInfraEvent(makeFlavor(defaultFlavor, "")),
			makeInfraEvent(makePriorityClass("p-beta-small", 100)),
			makeInfraEvent(makePriorityClass("p-beta-large", 200)),
			makeInfraEvent(makePriorityClass("p-alpha", 300)),
			makeInfraEvent(makeCohort("cohort-fs-cfg", cohortOpts{tpuQuota: 32, cpuQuota: 128, memGiQuota: 512})),
		)
		for _, cqN := range []string{"cq-beta", "cq-alpha"} {
			inf = append(inf, makeInfraEvent(makeClusterQueue(cqN, cqOpts{
				tpuQuota: 0, cpuQuota: common.IntPtr(0), memGiQuota: common.IntPtr(0),
				cohortName: "cohort-fs-cfg", withinCQ: "Never", reclaimWithinCohort: "Any",
				borrowPolicy: common.StrPtr("Never"), fairSharingWeight: common.StrPtr("1"),
			})))
		}
		inf = append(inf,
			makeInfraEvent(makeLocalQueue("lq-beta", "cq-beta")),
			makeInfraEvent(makeLocalQueue("lq-alpha", "cq-alpha")),
		)

		var wf, ex []common.OrderedObj
		for i := 0; i < 2; i++ {
			addJob(&wf, &ex, jobOpts{
				name: fmt.Sprintf("js-beta-small-%d", i), arrivalSec: 0.0, durationSec: 24.0,
				lq: "lq-beta", cq: "cq-beta", numPods: 1, prio: "p-beta-small",
			})
		}
		addJob(&wf, &ex, jobOpts{
			name: "js-beta-large-0", arrivalSec: 0.0, durationSec: 24.0,
			lq: "lq-beta", cq: "cq-beta", numPods: 6, prio: "p-beta-large",
		})
		for i := 0; i < 4; i++ {
			addJob(&wf, &ex, jobOpts{
				name: fmt.Sprintf("js-alpha-%d", i), arrivalSec: 5.0, durationSec: 20.0,
				lq: "lq-alpha", cq: "cq-alpha", numPods: 1, prio: "p-alpha",
			})
		}
		return inf, wf, ex
	}

	// st76: Enabling Global Fair Sharing ([LessThanOrEqualToFinalShare, LessThanInitialShare])
	inf76, wf76, ex76 := buildTriadFixture(common.MakeKueueConfiguration(common.KueueConfigOptions{
		FairSharingStrategies: []string{"LessThanOrEqualToFinalShare", "LessThanInitialShare"},
	}))
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st76",
		Slug:             "config-fair-sharing-enabled-default",
		Category:         "16. Kueue Controller Configuration (`FairSharing` & `AdmissionFairSharing`)",
		Title:            "Declarative Kueue `Configuration` Enabling Global Fair Sharing (`[LessThanOrEqualToFinalShare, LessThanInitialShare]`)",
		FeatureFocus:     "Declarative `kind: Configuration` in `infra.json` enabling global Fair Sharing with both `LessThanOrEqualToFinalShare` (S2-a) and `LessThanInitialShare` (S2-b), evicting all `3` `cq-beta` incumbents (`2×4` TPUs + `1×24` TPUs) so all `4` `cq-alpha` challengers start immediately",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st76-config-fair-sharing-enabled-default",
		SetupSummary:     "8-node (`32`-TPU) cluster with `kind: Configuration` (`fairSharing.preemptionStrategies: [LessThanOrEqualToFinalShare, LessThanInitialShare]`). `cohort-fs-cfg` holds `32` TPUs; `cq-beta` and `cq-alpha` both have `nominalQuota: 0`, `fairSharing.weight: 1`, `reclaimWithinCohort: Any`, `borrowWithinCohort.policy: Never`. At `t=0s`, `cq-beta` starts `2` `4`-TPU jobs (`p-beta-small=100`, `24s`) + `1` `24`-TPU job (`p-beta-large=200`, `24s`). At `t=5s`, `cq-alpha` submits `4` `4`-TPU jobs (`p-alpha=300`, `20s`).",
		ExpectedBehavior: "`kueue-optimizer testrunner` reads `Configuration` from `infra.json` and deploys `kueue-controller-manager` with both S2-a and S2-b active. At `t=5s`, `js-alpha-0` and `js-alpha-1` evict `js-beta-small-0/1` via `LessThanOrEqualToFinalShare`, while `js-alpha-2` falls back to `LessThanInitialShare` (`0.375 < 0.75`) to evict `js-beta-large-0`, admitting all `4/4` `p-alpha` jobs in `< 2.5s`.",
		ExpectedMetrics: []string{
			"`Section 5.3 (Total Evictions & Preemptions)`: **`3` `FairSharing` preemptions** (`Total Evictions = 3`, `Unique workloads evicted once = 3`, `FairSharing = 3`: `2` `p-beta-small` + `1` `p-beta-large`).",
			"`Section 5.2 (Wait Time)`: `p-alpha` admits immediately (**`P50 < 2.5s, P90 < 3.5s, AVG < 2.5s`**).",
			"`Section 1 Gauge`: `kueue_cluster_queue_weighted_share` actively emitted for `cq-alpha` and `cq-beta`.",
			"`cluster-scraper`: Records sanitized `kind: Configuration` (`fairSharing.preemptionStrategies: [LessThanOrEqualToFinalShare, LessThanInitialShare]`) in `infra.json`.",
		},
		MustNotHappen: []string{
			"`p-alpha` waiting `~19s–23s` (would mean `Configuration` failed to enable Fair Sharing).",
			"Fewer than `3` `FairSharing` preemptions (would mean `LessThanInitialShare` fallback was not configured).",
		},
		Sec51Target:    "Cohort 78%–100%",
		Sec52Target:    "p-alpha AVG < 2.5s (4/4 immediate)",
		Sec53Target:    "3 evictions (FairSharing=3)",
		Sec54Target:    "~60%–78% (all 7 jobs finish)",
		InfraEvents:    inf76,
		WorkflowEvents: wf76,
		ExecEvents:     ex76,
	})

	// st77: Disabling Fair Sharing Globally via Kueue Configuration
	inf77, wf77, ex77 := buildTriadFixture(common.MakeKueueConfiguration(common.KueueConfigOptions{}))
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st77",
		Slug:             "config-fair-sharing-disabled-globally",
		Category:         "16. Kueue Controller Configuration (`FairSharing` & `AdmissionFairSharing`)",
		Title:            "Declarative Kueue `Configuration` Disabling Fair Sharing Globally (Classical Preemption — Twin of st76)",
		FeatureFocus:     "Declarative `kind: Configuration` (with `fairSharing` omitted) automatically deploying the `kueue-optimizer` chamber with global Fair Sharing disabled — without `--no-fair-sharing` CLI flags — switching Kueue to Classical Preemption (`0` evictions, `~19s–23s` wait)",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st77-config-fair-sharing-disabled-globally",
		SetupSummary:     "Identical 8-node (`32`-TPU) cluster, `cohort-fs-cfg`, `ClusterQueue`s (`reclaimWithinCohort: Any`, `fairSharing.weight: 1`), and 7 workloads as `st76`, changing ONLY `kind: Configuration` in `infra.json` to omit `fairSharing` (`cfg.FairSharing == nil`).",
		ExpectedBehavior: "`kueue-optimizer testrunner` reads `Configuration` from `infra.json` and deploys `kueue-controller-manager` with `fairSharing` removed from `ConfigMap/kueue-manager-config`. Under Classical Preemption, `cq-alpha` (`nominalQuota: 0`, `borrowWithinCohort.policy: Never`) cannot preempt while borrowing even with `reclaimWithinCohort: Any` and `p-alpha=300`, so `0` jobs are evicted and all `4` `p-alpha` jobs wait `~19s` until `t=24s`.",
		ExpectedMetrics: []string{
			"`Section 5.3 (Total Evictions & Preemptions)`: Strictly **`0`** (`Total Evictions = 0, FairSharing = 0`, vs. `3` in `st76`).",
			"`Section 5.2 (Wait Time)`: `p-alpha` wait jumps from `< 2.5s` (`st76`) to **`AVG ≈ 19s–23s`** (`P50 ≈ 30s` bucket interpolation over `[20s, 40s]`).",
			"`Section 4 (Not Emitted)`: `kueue_cluster_queue_weighted_share` is absent because global Fair Sharing is disabled.",
			"`Section 5.4 (Effective Saturation)`: **`~72%–85%`** (`Excluded: 0`, zero wasted compute).",
			"`cluster-scraper`: Records `kind: Configuration` without `fairSharing` in `infra.json`.",
		},
		MustNotHappen: []string{
			"Any `FairSharing` eviction (`Section 5.3 > 0`), which would prove the chamber deployed with default `fairSharing` instead of obeying the scenario's `Configuration` statement.",
		},
		Sec51Target:    "Cohort ~75%–92%",
		Sec52Target:    "p-alpha AVG ~19s–23s (0/4 immediate)",
		Sec53Target:    "0 evictions (Classical Preemption)",
		Sec54Target:    "~72%–85% (Excluded: 0)",
		InfraEvents:    inf77,
		WorkflowEvents: wf77,
		ExecEvents:     ex77,
	})

	// st78: Changing Fair Sharing Rules ([LessThanOrEqualToFinalShare] Only)
	inf78, wf78, ex78 := buildTriadFixture(common.MakeKueueConfiguration(common.KueueConfigOptions{
		FairSharingStrategies: []string{"LessThanOrEqualToFinalShare"},
	}))
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st78",
		Slug:             "config-fair-sharing-final-share-rule-only",
		Category:         "16. Kueue Controller Configuration (`FairSharing` & `AdmissionFairSharing`)",
		Title:            "Declarative Kueue `Configuration` Changing Fair Sharing Rules (`[LessThanOrEqualToFinalShare]` Only — Twin of st76)",
		FeatureFocus:     "Declarative `kind: Configuration` restricting `fairSharing.preemptionStrategies` to `[LessThanOrEqualToFinalShare]` (Rule S2-a only): evicts the `2` small `4`-TPU jobs (`2` evictions) while protecting the lumpy `24`-TPU job (`TargetNewShare=0.00 < PreemptorNewShare=0.375`)",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st78-config-fair-sharing-final-share-rule-only",
		SetupSummary:     "Identical 8-node (`32`-TPU) cluster, `cohort-fs-cfg`, `ClusterQueue`s, and 7 workloads as `st76` and `st77`, changing ONLY `Configuration.fairSharing.preemptionStrategies` in `infra.json` to `['LessThanOrEqualToFinalShare']`.",
		ExpectedBehavior: "At `t=5s`, `js-alpha-0` (`0.125 <= 0.875`) and `js-alpha-1` (`0.25 <= 0.75`) satisfy `LessThanOrEqualToFinalShare` and evict `js-beta-small-0/1` (`2` evictions, `2` `p-alpha` jobs start in `< 2s` and hold `8` TPUs until `t=25.5s`). `js-alpha-2/3` (`0.375 > TargetNewShare=0.00`) fail `LessThanOrEqualToFinalShare`, and because `LessThanInitialShare` is disabled in `Configuration`, `js-beta-large-0` (`24` TPUs) runs uninterrupted to `t=24s` (`0` `p-beta-large` evictions) while `js-alpha-2/3` wait `~19s`.",
		ExpectedMetrics: []string{
			"`Section 5.3 (Total Evictions & Preemptions)`: Exact **`2` `FairSharing` preemptions** (`Total Evictions = 2`, `Unique workloads evicted once = 2`, `0` `p-beta-large` evictions — strictly between `0` in `st77` and `3` in `st76`!).",
			"`Section 5.2 (Wait Time)`: `p-alpha` shows bimodal wait — `2` jobs `< 2.5s` and `2` jobs `~19s` (**`AVG ≈ 9s–12s`, `P50 <= 2.5s`, `P90 ≈ 18s–25s`**); `p-beta-large` has `ADMISSIONS = 1` (`AVG < 1.5s`).",
			"`cluster-scraper`: Preserves `preemptionStrategies: ['LessThanOrEqualToFinalShare']` in `infra.json`.",
		},
		MustNotHappen: []string{
			"Any eviction of `p-beta-large` (`js-beta-large-0` evicted would mean `LessThanInitialShare` was still active despite `Configuration` removing it).",
			"`0` evictions (would mean `LessThanOrEqualToFinalShare` failed to run).",
		},
		Sec51Target:    "Cohort 72%–95%",
		Sec52Target:    "p-alpha bimodal AVG ~9.5s–12s, P50 <= 2.5s",
		Sec53Target:    "2 evictions (FairSharing=2, 24-TPU protected)",
		Sec54Target:    "~60%–78%",
		InfraEvents:    inf78,
		WorkflowEvents: wf78,
		ExecEvents:     ex78,
	})

	buildAFSPairFixture := func(configObj common.OrderedObj) ([]common.OrderedObj, []common.OrderedObj, []common.OrderedObj) {
		inf := []common.OrderedObj{makeInfraEvent(configObj)}
		for i := 0; i < 4; i++ {
			inf = append(inf, makeInfraEvent(makeKueueConfigNode(i)))
		}
		inf = append(inf,
			makeInfraEvent(makeNamespace(defaultNS)),
			makeInfraEvent(makeFlavor(defaultFlavor, "")),
			makeInfraEvent(makePriorityClass("p-heavy", 100)),
			makeInfraEvent(makePriorityClass("p-light", 100)),
			makeInfraEvent(makeAFSClusterQueue("cq-afs", 16, 64, 256, "UsageBasedAdmissionFairSharing")),
			makeInfraEvent(makeWeightedLocalQueue("lq-heavy", "cq-afs", "1")),
			makeInfraEvent(makeWeightedLocalQueue("lq-light", "cq-afs", "1")),
		)

		var wf, ex []common.OrderedObj
		for i := 0; i < 12; i++ {
			addJob(&wf, &ex, jobOpts{
				name: fmt.Sprintf("js-heavy-%02d", i), arrivalSec: 0.0, durationSec: 8.0,
				lq: "lq-heavy", cq: "cq-afs", numPods: 1, prio: "p-heavy",
			})
		}
		for i := 0; i < 4; i++ {
			addJob(&wf, &ex, jobOpts{
				name: fmt.Sprintf("js-light-%02d", i), arrivalSec: 3.0, durationSec: 8.0,
				lq: "lq-light", cq: "cq-afs", numPods: 1, prio: "p-light",
			})
		}
		return inf, wf, ex
	}

	// st79: Using Admission-Based Fair Sharing
	inf79, wf79, ex79 := buildAFSPairFixture(common.MakeKueueConfiguration(common.KueueConfigOptions{
		FairSharingStrategies: []string{"LessThanOrEqualToFinalShare", "LessThanInitialShare"},
		AdmissionFairSharing: common.Obj(
			common.K("usageHalfLifeTime", "20s"),
			common.K("usageSamplingInterval", "1s"),
			common.K("resourceWeights", common.Obj(
				common.K("google.com/tpu", 1),
				common.K("cpu", 0),
				common.K("memory", 0),
			)),
		),
	}))
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st79",
		Slug:             "config-admission-fair-sharing-enabled",
		Category:         "16. Kueue Controller Configuration (`FairSharing` & `AdmissionFairSharing`)",
		Title:            "Declarative Kueue `Configuration` Enabling Admission-Based Fair Sharing (`AdmissionFairSharing`)",
		FeatureFocus:     "Declarative `kind: Configuration` enabling `admissionFairSharing` (`usageHalfLifeTime: 20s`, `usageSamplingInterval: 1s`, `google.com/tpu: 1`): `lq-light` (`t=3s`, `0` prior usage) jumps ahead of `8` older `t=0s` `lq-heavy` backlog jobs at Wave 2 (`t=8s`, `wait ≈ 5s`)",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st79-config-admission-fair-sharing-enabled",
		SetupSummary:     "4-node (`16`-TPU) cluster with `kind: Configuration` setting `admissionFairSharing` (`usageHalfLifeTime: 20s`, `usageSamplingInterval: 1s`, `resourceWeights: {google.com/tpu: 1, cpu: 0, memory: 0}`). `cq-afs` (`16` TPUs) sets `admissionScope.admissionMode: UsageBasedAdmissionFairSharing`; `lq-heavy` (`weight: 1`, `p-heavy=100`) submits `12` `4`-TPU `8s` jobs at `t=0s`; `lq-light` (`weight: 1`, `p-light=100`) submits `4` `4`-TPU `8s` jobs at `t=3s`.",
		ExpectedBehavior: "During Wave 1 (`0s–8s`), `lq-heavy` consumes `16` TPUs (`kueue_local_queue_admission_fair_sharing_usage{name='lq-heavy'} > 0`) while `lq-light` usage stays `0`. When Wave 1 finishes at `t=8s`, `AdmissionFairSharing` orders `lq-light` ahead of `lq-heavy`'s `8` older `t=0s` jobs (`0.0 + penalty < ~3.88`), running all `4` `lq-light` jobs in Wave 2 (`8s–16s`, `wait ≈ 5s`) before `lq-heavy` finishes in Waves 3–4 (`16s–32s`).",
		ExpectedMetrics: []string{
			"`Section 1 Gauge (kueue_local_queue_admission_fair_sharing_usage)`: Actively emitted (`> 0`) for `lq-heavy` and `lq-light`.",
			"`Section 5.2 (Wait Time)` & `Section 3 (kueue_local_queue_admission_wait_time_seconds)`: **`p-light` (`lq-light`) waits `~5.5s–9s`** (`P50 ≈ 7.5s, AVG ≈ 7s–9s`), overtaking `p-heavy` (`AVG ≈ 16s–19.5s`).",
			"`Section 5.3`: **`0`** evictions (pure admission-time ordering, zero preemptions).",
			"`Section 5.4`: **`~75%–92%`** (`16/16` jobs complete in `~38s–45s`).",
		},
		MustNotHappen: []string{
			"`p-light` waiting `~25s–28s` behind all `12` `lq-heavy` jobs (would mean `admissionFairSharing` in `Configuration` was not applied).",
			"`kueue_local_queue_admission_fair_sharing_usage` missing or remaining `0` for `lq-heavy`.",
		},
		Sec51Target:    "75%–100% (16/16 TPUs across 4 waves)",
		Sec52Target:    "p-light AVG ~7.5s < p-heavy AVG ~17.3s",
		Sec53Target:    "0 evictions (admission-time ordering)",
		Sec54Target:    "75%–92% (16 completed)",
		InfraEvents:    inf79,
		WorkflowEvents: wf79,
		ExecEvents:     ex79,
	})

	// st80: Not Using Admission-Based Fair Sharing
	inf80, wf80, ex80 := buildAFSPairFixture(common.MakeKueueConfiguration(common.KueueConfigOptions{
		FairSharingStrategies: []string{"LessThanOrEqualToFinalShare", "LessThanInitialShare"},
	}))
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st80",
		Slug:             "config-admission-fair-sharing-disabled",
		Category:         "16. Kueue Controller Configuration (`FairSharing` & `AdmissionFairSharing`)",
		Title:            "Declarative Kueue `Configuration` Without Admission-Based Fair Sharing (FIFO Control — Twin of st79)",
		FeatureFocus:     "Direct A/B twin of `st79` omitting `admissionFairSharing` in `kind: Configuration`: even though `cq-afs` declares `UsageBasedAdmissionFairSharing`, Kueue disables AFS globally and falls back to FIFO (`p-light` waits `~27s–28s` in Wave 4)",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st80-config-admission-fair-sharing-disabled",
		SetupSummary:     "Identical 4-node (`16`-TPU) cluster, `cq-afs` (`admissionScope.admissionMode: UsageBasedAdmissionFairSharing`), `lq-heavy` / `lq-light` (`weight: 1`), and 16 workloads (`12` `p-heavy` at `t=0s`, `4` `p-light` at `t=3s`) as `st79`, changing ONLY `kind: Configuration` in `infra.json` to omit `admissionFairSharing`.",
		ExpectedBehavior: "Because `cfg.AdmissionFairSharing == nil` in the chamber's deployed `Configuration`, Kueue ignores `LocalQueue` AFS usage and orders equal-priority (`100 == 100`) workloads strictly by creation timestamp (`t=0s < t=3s`). All `12` `lq-heavy` jobs run first across Waves 1–3 (`0s–24s`), pushing all `4` `lq-light` jobs to Wave 4 (`24s–32s`, `AVG ≈ 27s–28s`).",
		ExpectedMetrics: []string{
			"`Section 5.2 (Wait Time)` & `Section 3 (kueue_local_queue_admission_wait_time_seconds)`: **`p-light` (`lq-light`) wait jumps from `~7.5s` (`st79`) to `AVG ≈ 25s–29s` (`P50 ≈ 30s`)**, while `p-heavy` `AVG` wait drops to `~9.5s–11.5s`.",
			"`Section 4 (Not Emitted)`: `kueue_local_queue_admission_fair_sharing_usage` is unrecorded (AFS sampling inactive).",
			"`Section 5.3`: **`0`** evictions.",
			"`Section 5.4`: **`~75%–92%`** (`16/16` jobs complete in `~38s–45s`).",
		},
		MustNotHappen: []string{
			"`p-light` jumping ahead of `t=0s` `p-heavy` jobs into Wave 2 (`wait < 12s`) when `admissionFairSharing` is omitted from `Configuration`.",
		},
		Sec51Target:    "75%–100% (16/16 TPUs across 4 waves)",
		Sec52Target:    "p-light AVG ~27.8s > p-heavy AVG ~10.4s",
		Sec53Target:    "0 evictions",
		Sec54Target:    "75%–92% (16 completed)",
		InfraEvents:    inf80,
		WorkflowEvents: wf80,
		ExecEvents:     ex80,
	})

	return scenarios
}
