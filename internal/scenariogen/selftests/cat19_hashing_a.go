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
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"

	"github.com/gke-labs/kueue-optimizer/internal/scenariogen/common"
)

const podExecAnnotation = "kueue-optimizer.gke.io/pod-execution-time-seconds"

func dropPodExecAnnotation(node any) {
	switch x := node.(type) {
	case *common.OrderedObj:
		if x == nil {
			return
		}
		for i := range *x {
			if (*x)[i].Key == "annotations" {
				if anns, ok := (*x)[i].Value.(common.OrderedObj); ok {
					anns.Delete(podExecAnnotation)
					if len(anns) == 0 {
						x.Delete("annotations")
					} else {
						(*x)[i].Value = anns
					}
					break
				}
			}
		}
		for i := range *x {
			switch child := (*x)[i].Value.(type) {
			case common.OrderedObj:
				dropPodExecAnnotation(&child)
				(*x)[i].Value = child
			case *common.OrderedObj:
				dropPodExecAnnotation(child)
			case []common.OrderedObj:
				for j := range child {
					dropPodExecAnnotation(&child[j])
				}
			case []any:
				for j := range child {
					if co, ok := child[j].(common.OrderedObj); ok {
						dropPodExecAnnotation(&co)
						child[j] = co
					} else {
						dropPodExecAnnotation(child[j])
					}
				}
			}
		}
	}
}

func hmacName(salt []byte, rawVal string) string {
	mac := hmac.New(sha256.New, salt)
	mac.Write([]byte(rawVal))
	return "h-" + hex.EncodeToString(mac.Sum(nil))[:32]
}

func hmacTemplateHash(salt []byte, templateTag string) string {
	mac := hmac.New(sha256.New, salt)
	mac.Write([]byte("deployment-template:" + templateTag))
	return "th-" + hex.EncodeToString(mac.Sum(nil))[:16]
}

func makeScrapedJobSet(o jobOpts) (common.OrderedObj, []common.OrderedObj) {
	wfEv, exList := makeJobSetAndExecEvents(o)
	dropPodExecAnnotation(&wfEv)
	return wfEv, exList
}

func setOrderedNestedLabels(wfEv *common.OrderedObj, extra common.OrderedObj) {
	pl, _ := wfEv.GetObj("payload")
	obj, _ := pl.GetObj("object")
	meta, _ := obj.GetObj("metadata")
	lbls, _ := meta.GetObj("labels")
	lbls.Merge(extra)
	meta.Set("labels", lbls)
	obj.Set("metadata", meta)
	pl.Set("object", obj)
	wfEv.Set("payload", pl)
}

func setExecWorkloadName(exList []common.OrderedObj, wlName string) {
	for i := range exList {
		pl, _ := exList[i].GetObj("payload")
		pl.Set("workloadName", wlName)
		exList[i].Set("payload", pl)
	}
}

type hashT0PodOpts struct {
	podName      string
	namespace    string
	placement    string
	tpuPerPod    int
	workloadName string
	ownerKind    string
	ownerName    string
	podSetName   string
	isTAS        bool
}

func makeHashT0PodInfraEvent(o hashT0PodOpts) common.OrderedObj {
	pl := common.Obj(
		common.K("apiVersion", "v1"),
		common.K("kind", "Pod"),
		common.K("name", o.podName),
		common.K("namespace", o.namespace),
		common.K("placement", o.placement),
		common.K("resourceRequest", common.Obj(
			common.K("cpu", strconv.Itoa(o.tpuPerPod*2)),
			common.K("memory", fmt.Sprintf("%dGi", o.tpuPerPod*8)),
			common.K("google.com/tpu", strconv.Itoa(o.tpuPerPod)),
		)),
		common.K("schedulingTime", fmtTS(0.0)),
		common.K("firstNoticeTime", fmtTS(0.0)),
	)
	if o.workloadName != "" {
		pl.Set("workloadName", o.workloadName)
	}
	if o.ownerKind != "" {
		pl.Set("ownerKind", o.ownerKind)
	}
	if o.ownerName != "" {
		pl.Set("ownerName", o.ownerName)
	}
	if o.podSetName != "" {
		pl.Set("podSetName", o.podSetName)
	}
	if o.isTAS {
		pl.Set("isTAS", true)
	}
	return common.Obj(
		common.K("timestamp", fmtTS(0.0)),
		common.K("eventType", "New"),
		common.K("payload", pl),
	)
}

func buildHashingPartA() []*ScenarioSpec {
	var scenarios []*ScenarioSpec
	const cat = "19. Anonymization & Sensitive-Data Hashing (--hash-names)"

	// st91 (Anonymized) & st92 (Plaintext Control): Batch JobSet A/B Pair
	salt91 := []byte("st91-kueue-optimizer-hmac-salt-v1")
	rawSensLabels := common.Obj(
		common.K("owner", "alice-researcher"),
		common.K("team", "ml-core"),
		common.K("project", "secret-llm-v4"),
		common.K("corp.example.com/cost-center", "cc-999"),
	)
	hashedSensLabels := common.Obj()
	for _, kv := range rawSensLabels {
		hashedSensLabels.Set(kv.Key, hmacName(salt91, kv.Value.(string)))
	}

	for _, isHashed := range []bool{true, false} {
		scID := "st92"
		slug := "hash-names-jobset-batch-plaintext-control"
		if isHashed {
			scID = "st91"
			slug = "hash-names-jobset-batch-anonymized-replay"
		}
		inf := []common.OrderedObj{makeInfraEvent(makeNamespace(defaultNS))}
		for i := 0; i < 4; i++ {
			inf = append(inf, makeInfraEvent(makeNode(i, nodeOpts{tpuPerNode: common.IntPtr(4), cpuPerNode: 16, memGiPerNode: 64})))
		}
		inf = append(inf,
			makeInfraEvent(makeFlavor(defaultFlavor, "")),
			makeInfraEvent(makePriorityClass("p-std", 500)),
			makeInfraEvent(makeClusterQueue("cq-hash-batch", cqOpts{
				tpuQuota: 16, cpuQuota: common.IntPtr(64), memGiQuota: common.IntPtr(256),
				queueingStrategy: "StrictFIFO", withinCQ: "Never", reclaimWithinCohort: "Never",
			})),
			makeInfraEvent(makeLocalQueue("lq-hash-batch", "cq-hash-batch", defaultNS)),
		)

		var wfs, exs []common.OrderedObj
		for idx := 0; idx < 8; idx++ {
			rawJSName := fmt.Sprintf("batch-train-%02d", idx)
			rawWLName := fmt.Sprintf("jobset-%s-wl", rawJSName)
			jsName, wlName := rawJSName, rawWLName
			lblsToAdd := rawSensLabels
			if isHashed {
				jsName = hmacName(salt91, rawJSName)
				wlName = hmacName(salt91, rawWLName)
				lblsToAdd = hashedSensLabels
			}
			wfEv, exList := makeScrapedJobSet(jobOpts{
				name: jsName, arrivalSec: float64(idx) * 0.1, durationSec: 10.0,
				lq: "lq-hash-batch", cq: "cq-hash-batch", numPods: 1, tpuPerPod: common.IntPtr(4), prio: "p-std",
			})
			setOrderedNestedLabels(&wfEv, lblsToAdd)
			setExecWorkloadName(exList, wlName)
			wfs = append(wfs, wfEv)
			exs = append(exs, exList...)
		}

		if isHashed {
			scenarios = append(scenarios, &ScenarioSpec{
				ScenarioID:       scID,
				Slug:             slug,
				Category:         cat,
				Title:            "`--hash-names` Anonymized Batch `JobSet` Replay (Independent Hashed Names & Labels)",
				FeatureFocus:     "Verifies `kueue-optimizer testrunner` replays a `--hash-names` trace (`h-<32hex>` `JobSet` names, independent hashed `workloadName`s, hashed sensitive label values, plaintext queues/nodes) with identical metrics to its plaintext twin `st92`",
				RecommendedCmd:   fmt.Sprintf("./bin/kueue-optimizer testrunner testscenarios/self-tests/%s-%s", scID, slug),
				SetupSummary:     "4 nodes (`16` TPUs), `cq-hash-batch` (`16` TPUs, `StrictFIFO`). 8 hashed `JobSet`s (`h-<32hex>`, `4` TPUs × `10s`, independent hashed `workloadName`s, hashed `owner`/`team`/`project`/`cost-center` labels) arrive at `t=0s` across 2 waves (`20s` total).",
				ExpectedBehavior: "Loader matches every hashed `JobSet` to its independent hashed `workloadName` via `ownerName`, replays 2 waves of 4 `JobSet`s (`0..10s`, `10..20s`) identically to `st92`, and preserves plaintext queue/priority names in Prometheus metrics.",
				ExpectedMetrics: []string{
					"`Section 5.1`: `AVG ~95%–100%` (`16/16` TPUs across 2 waves).",
					"`Section 5.2`: `p-std` `ADMISSIONS=8`, Wave 1 `~0s–1s`, Wave 2 `~10s–11s`, `AVG ~5.0s–6.5s`.",
					"`Section 5.3`: **`0`** evictions.",
					"`Section 5.4`: `Qualifying Workloads: 8 (completed=8)`, `EFFECTIVE SAT ~90%–100%` (matching `st92`).",
				},
				MustNotHappen: []string{
					"Falling back to default/imputed durations because hashed `workloadName` differs from hashed `JobSet` name.",
					"Any plaintext secret/team/project string (`alice-researcher`, `ml-core`, `secret-llm-v4`, `cc-999`) appearing in `st91` files.",
				},
				Sec51Target:    "~95%–100% (16/16 TPUs)",
				Sec52Target:    "p-std AVG ~5.0s–6.5s (8 WLs)",
				Sec53Target:    "0 evictions",
				Sec54Target:    "~90%–100% (8 completed, == st92)",
				InfraEvents:    inf,
				WorkflowEvents: wfs,
				ExecEvents:     exs,
			})
		} else {
			scenarios = append(scenarios, &ScenarioSpec{
				ScenarioID:       scID,
				Slug:             slug,
				Category:         cat,
				Title:            "Plaintext Batch `JobSet` Control & Live `--scrape-hash-names` Target (Twin of `st91`)",
				FeatureFocus:     "Exact plaintext counterpart of `st91` carrying realistic sensitive labels (`owner`, `team`, `project`, `corp.example.com/cost-center`) for A/B metric parity and live `--scrape-hash-names` validation",
				RecommendedCmd:   fmt.Sprintf("./bin/kueue-optimizer testrunner testscenarios/self-tests/%s-%s", scID, slug),
				SetupSummary:     "Identical to `st91` (`4` nodes / `16` TPUs, `cq-hash-batch`, `8` `JobSet`s × `4` TPUs × `10s`) using plaintext names `batch-train-00..07` and sensitive organizational labels (`alice-researcher`, `ml-core`, `secret-llm-v4`, `cc-999`).",
				ExpectedBehavior: "Replays identically to `st91` (`2` waves, `~20s`). When run with `--scrape-output-dir /tmp/st92-scraped --scrape-hash-names`, `cluster-scraper` must replace every `batch-train-*` name and sensitive label value with deterministic `h-<32hex>` digests.",
				ExpectedMetrics: []string{
					"`Section 5.1`: `AVG ~95%–100%` (matches `st91`).",
					"`Section 5.2`: `p-std` `ADMISSIONS=8`, `AVG ~5.0s–6.5s` (matches `st91`).",
					"`Section 5.3`: **`0`** evictions (matches `st91`).",
					"`Section 5.4`: `Qualifying Workloads: 8 (completed=8)`, `EFFECTIVE SAT ~90%–100%` (matches `st91`).",
				},
				MustNotHappen: []string{
					"Metric divergence between `st91` (hashed) and `st92` (plaintext) beyond normal `~1s` chamber jitter.",
				},
				Sec51Target:    "~95%–100% (16/16 TPUs)",
				Sec52Target:    "p-std AVG ~5.0s–6.5s (8 WLs)",
				Sec53Target:    "0 evictions",
				Sec54Target:    "~90%–100% (8 completed, == st91)",
				InfraEvents:    inf,
				WorkflowEvents: wfs,
				ExecEvents:     exs,
			})
		}
	}

	// st93: Hashed t0 Mixed Kueue Workloads + True Non-Kueue Infra Pods
	salt93 := []byte("st93-kueue-optimizer-hmac-salt-v1")
	inf93 := []common.OrderedObj{makeInfraEvent(makeNamespace(defaultNS))}
	for i := 0; i < 4; i++ {
		inf93 = append(inf93, makeInfraEvent(makeNode(i, nodeOpts{tpuPerNode: common.IntPtr(4), cpuPerNode: 16, memGiPerNode: 64})))
	}
	inf93 = append(inf93,
		makeInfraEvent(makeFlavor(defaultFlavor, "")),
		makeInfraEvent(makePriorityClass("p-std", 500)),
		makeInfraEvent(makeClusterQueue("cq-hash-t0", cqOpts{
			tpuQuota: 12, cpuQuota: common.IntPtr(48), memGiQuota: common.IntPtr(192),
			queueingStrategy: "StrictFIFO", withinCQ: "Never", reclaimWithinCohort: "Never",
		})),
		makeInfraEvent(makeLocalQueue("lq-hash-t0", "cq-hash-t0", defaultNS)),
	)

	var wf93, ex93 []common.OrderedObj
	for i := 0; i < 2; i++ {
		hJS := hmacName(salt93, fmt.Sprintf("t0-train-%d", i))
		hWL := hmacName(salt93, fmt.Sprintf("jobset-t0-train-%d-wl", i))
		hPod := hmacName(salt93, fmt.Sprintf("t0-train-%d-workers-0-abcde", i))
		wfEv, exList := makeScrapedJobSet(jobOpts{
			name: hJS, arrivalSec: 0.0, durationSec: 12.0,
			lq: "lq-hash-t0", cq: "cq-hash-t0", numPods: 1, tpuPerPod: common.IntPtr(4), prio: "p-std",
		})
		wfEv.Set("workloadState", "Admitted")
		setExecWorkloadName(exList, hWL)
		wf93 = append(wf93, wfEv)
		ex93 = append(ex93, exList...)
		inf93 = append(inf93, makeHashT0PodInfraEvent(hashT0PodOpts{
			podName: hPod, namespace: defaultNS, placement: fmt.Sprintf("st-node-%02d", i),
			tpuPerPod: 4, workloadName: hWL, ownerKind: "JobSet", ownerName: hJS, podSetName: "workers",
		}))
	}
	for i := 0; i < 2; i++ {
		hInfraPod := hmacName(salt93, fmt.Sprintf("unmanaged-daemon-%d", i))
		inf93 = append(inf93, makeHashT0PodInfraEvent(hashT0PodOpts{
			podName: hInfraPod, namespace: "system-agents", placement: "st-node-02", tpuPerPod: 2,
		}))
	}
	for i := 0; i < 2; i++ {
		hJS := hmacName(salt93, fmt.Sprintf("post-t0-train-%d", i))
		hWL := hmacName(salt93, fmt.Sprintf("jobset-post-t0-train-%d-wl", i))
		wfEv, exList := makeScrapedJobSet(jobOpts{
			name: hJS, arrivalSec: 2.0 + float64(i)*0.2, durationSec: 12.0,
			lq: "lq-hash-t0", cq: "cq-hash-t0", numPods: 1, tpuPerPod: common.IntPtr(4), prio: "p-std",
		})
		setExecWorkloadName(exList, hWL)
		wf93 = append(wf93, wfEv)
		ex93 = append(ex93, exList...)
	}

	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st93",
		Slug:             "hash-names-t0-mixed-workloads-and-infra-pods",
		Category:         cat,
		Title:            "`--hash-names` `t0` Mixed Kueue `JobSet`s & Unmanaged `infra-pods` Separation",
		FeatureFocus:     "Verifies hashed `t0` workflow pods (`h-<32hex>` linked via `ownerName`/`workloadName`) are filtered out of `infra-pods` and bootstrapped as `InitialWorkloadPodGroup`s while hashed non-Kueue pods remain in `infra-pods`",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st93-hash-names-t0-mixed-workloads-and-infra-pods --no-skip-initial-offset",
		SetupSummary:     "4 nodes (`16` TPUs), `cq-hash-t0` (`12` TPUs). At `t0`: 2 pre-admitted hashed `JobSet`s (`4` TPUs × `12s` = `8` TPUs on `st-node-00..01`) + 2 hashed non-Kueue unmanaged pods (`2` TPUs each = `4` TPUs packed on `st-node-02`, leaving `st-node-03` free). At `t=+2s`: 2 hashed `JobSet`s (`4` TPUs × `12s`) arrive.",
		ExpectedBehavior: "Loader produces exact `2` `InitialWorkloadPodGroup`s (occupying `8/12` CQ TPUs) and `2` `InitialPodSpec`s in `infra-pods` (occupying `4` physical TPUs on `st-node-02` without CQ quota). Post-`t0` job 0 admits immediately (`8+4=12/12`, schedules onto `st-node-03`); job 1 waits `~10s` until a `t0` `JobSet` finishes at `t=12s`.",
		ExpectedMetrics: []string{
			"`Pre-Run Outline`: `Initial Kueue Workloads: 2 (2 pods)`, `Initial Infra Pods: 2`.",
			"`Section 5.1`: `AVG ~75%–95%` (`12/12` TPUs during `t=2..10s`).",
			"`Section 5.2`: `p-std` `ADMISSIONS=2` (post-`t0`), job 0 `wait < 2s`, job 1 `wait ~10s`, `AVG ~5s`.",
			"`Section 5.3`: **`0`** evictions.",
			"`Section 5.4`: `4` Kueue completed workloads + `2` `Initial Infra Pods` (`active_at_end`), `0` double-counted pods.",
		},
		MustNotHappen: []string{
			"Leaking the 2 hashed `t0` `JobSet` pods into `infra-pods` (`Initial Infra Pods` MUST be `2`, never `4`).",
			"Dropping the 2 genuine hashed unmanaged pods from `infra-pods`.",
		},
		Sec51Target:    "~75%–95% (12/12 CQ TPUs)",
		Sec52Target:    "p-std AVG ~5s (0s / ~10s)",
		Sec53Target:    "0 evictions",
		Sec54Target:    "4 completed + 2 infra pods",
		InfraEvents:    inf93,
		WorkflowEvents: wf93,
		ExecEvents:     ex93,
	})

	return scenarios
}
