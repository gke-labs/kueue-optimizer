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
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func extractExistingPodExecSeconds(obj map[string]any) (float64, bool) {
	if obj == nil {
		return 0, false
	}
	durKeys := []string{
		"kueue-optimizer.gke.io/pod-execution-time-seconds",
		"kueue-optimizer.gke.io/real-duration-sec",
	}
	if top, ok := schema.ParsePositiveDurationAnnotation(asMap(asMap(obj["metadata"])["annotations"]), durKeys...); ok {
		return top, true
	}
	for _, tpl := range schema.IterWorkflowPodTemplates(obj, "") {
		tplAnn := asMap(asMap(tpl.Template["metadata"])["annotations"])
		if val, ok := schema.ParsePositiveDurationAnnotation(tplAnn, durKeys...); ok {
			return val, true
		}
	}
	return 0, false
}

func extractWorkflowTrueDurationAndMultiplier(rawObj map[string]any) (*float64, *float64) {
	if rawObj == nil {
		return nil, nil
	}
	ann := asMap(asMap(rawObj["metadata"])["annotations"])
	if ann == nil {
		return nil, nil
	}
	var trueDur *float64
	if td, ok := schema.ParsePositiveDurationAnnotation(
		ann,
		"kueue-optimizer.gke.io/true-execution-time-seconds",
		"kueue-optimizer.gke.io/expected-execution-time-seconds",
	); ok {
		trueDur = &td
	}
	var mult *float64
	if rawMult, ok := ann["kueue-optimizer.gke.io/missing-duration-multiplier"]; ok && rawMult != nil {
		if mv, err := strconv.ParseFloat(strings.TrimSpace(asString(rawMult)), 64); err == nil && !math.IsNaN(mv) && !math.IsInf(mv, 0) && mv > 1.0 {
			mult = &mv
		}
	}
	return trueDur, mult
}

func isASCIIAlpha(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z')
}

func normalizeWorkflowName(meta, ann map[string]any, maxNameLen int) string {
	curName := asString(meta["name"])
	if curName == "" {
		curName = "workflow"
	}
	if len(curName) > maxNameLen || !isASCIIAlpha(curName[0]) {
		orig := asString(ann["kueue-optimizer.gke.io/original-name"])
		if orig == "" {
			orig = curName
		}
		ann["kueue-optimizer.gke.io/original-name"] = orig
		base := curName
		if strings.HasPrefix(curName, "w-") {
			base = curName[2:]
		}
		meta["name"] = "w-" + schema.SanitizeK8sName(base, maxNameLen-2)
	}
	if name := asString(meta["name"]); name != "" {
		return name
	}
	return curName
}

func maxWorkflowNameLen(obj map[string]any, kind string) int {
	spec := asMap(obj["spec"])
	switch kind {
	case "JobSet":
		maxExtra := 13 // len("jobset-") + len("-abcde")
		for idx, rjItem := range asSlice(spec["replicatedJobs"]) {
			rj := asMap(rjItem)
			if rj == nil {
				continue
			}
			rjName := asString(rj["name"])
			if rjName == "" {
				rjName = fmt.Sprintf("ps-%d", idx)
			}
			replicas := max(1, asInt(rj["replicas"], 1))
			jSpec := asMap(asMap(rj["template"])["spec"])
			completions := asInt(jSpec["completions"], 0)
			if completions <= 0 {
				completions = asInt(jSpec["parallelism"], 1)
			}
			completions = max(1, completions)
			podSuffix := fmt.Sprintf("-%s-%d-%d-abcde", rjName, replicas-1, completions-1)
			if len(podSuffix) > maxExtra {
				maxExtra = len(podSuffix)
			}
		}
		return max(10, MaxK8sNameLen-maxExtra)
	case "Job":
		completions := asInt(spec["completions"], 0)
		if completions <= 0 {
			completions = asInt(spec["parallelism"], 1)
		}
		completions = max(1, completions)
		maxExtra := max(10, len(fmt.Sprintf("-%d-abcde", completions-1)))
		return max(10, MaxK8sNameLen-maxExtra)
	case "LeaderWorkerSet", "RayJob", "RayCluster", "Deployment":
		return 45
	default:
		return MaxK8sNameLen
	}
}

// TranslateUnsupportedWorkflowToJobSet translates LeaderWorkerSet, RayJob, or RayCluster
// into an equivalent gang-scheduled jobset.x-k8s.io/v1alpha2 JobSet.
func TranslateUnsupportedWorkflowToJobSet(
	obj map[string]any,
	kind string,
	pauseImage string,
	preserveMultiKueue bool,
	localQueueName string,
	alreadyCopied bool,
) map[string]any {
	spec := asMap(obj["spec"])
	meta := copyStringAnyMap(asMap(obj["metadata"]))
	labels := copyStringAnyMap(asMap(meta["labels"]))
	ann := copyStringAnyMap(asMap(meta["annotations"]))
	ann["kueue-optimizer.gke.io/translated-from-kind"] = kind
	meta["annotations"] = ann
	meta["labels"] = labels

	findKueueMetaValue := func(key string) string {
		if topVal := strings.TrimSpace(asString(ann[key])); topVal != "" {
			return topVal
		}
		for _, wfTpl := range schema.IterWorkflowPodTemplates(obj, kind) {
			tMeta := asMap(wfTpl.Template["metadata"])
			if tMeta == nil {
				continue
			}
			for _, mk := range []string{"labels", "annotations"} {
				if m := asMap(tMeta[mk]); m != nil {
					if val := strings.TrimSpace(asString(m[key])); val != "" {
						return val
					}
				}
			}
		}
		return ""
	}

	if strings.TrimSpace(asString(labels["kueue.x-k8s.io/queue-name"])) == "" {
		resolvedLQ := findKueueMetaValue("kueue.x-k8s.io/queue-name")
		if resolvedLQ == "" {
			resolvedLQ = strings.TrimSpace(localQueueName)
		}
		if resolvedLQ != "" {
			labels["kueue.x-k8s.io/queue-name"] = resolvedLQ
		}
	}
	if strings.TrimSpace(asString(labels["kueue.x-k8s.io/priority-class"])) == "" {
		if resolvedPC := findKueueMetaValue("kueue.x-k8s.io/priority-class"); resolvedPC != "" {
			labels["kueue.x-k8s.io/priority-class"] = resolvedPC
		}
	}

	ensurePodTpl := func(rawTpl any) map[string]any {
		var tpl map[string]any
		if m := asMap(rawTpl); m != nil {
			if alreadyCopied {
				tpl = m
			} else {
				tpl = deepCopyMap(m)
			}
		} else {
			tpl = map[string]any{}
		}
		pSpec := ensureMap(tpl, "spec")
		pSpec["restartPolicy"] = "Never"
		if len(asSlice(pSpec["containers"])) == 0 {
			pSpec["containers"] = []any{map[string]any{"name": "pause", "image": pauseImage}}
		}
		return tpl
	}

	var replicatedJobs []any
	switch kind {
	case "LeaderWorkerSet":
		replicas := 1
		if spec != nil && spec["replicas"] != nil {
			replicas = max(0, asInt(spec["replicas"], 1))
		}
		lwt := asMap(spec["leaderWorkerTemplate"])
		size := max(1, asInt(lwt["size"], 1))
		leaderRaw := asMap(lwt["leaderTemplate"])
		hasLeader := len(leaderRaw) > 0
		if hasLeader && size > 1 {
			leaderTpl := ensurePodTpl(leaderRaw)
			workerRaw := lwt["workerTemplate"]
			if workerRaw == nil {
				workerRaw = deepCopyMap(leaderRaw)
			}
			workerTpl := ensurePodTpl(workerRaw)
			replicatedJobs = append(replicatedJobs,
				map[string]any{
					"name":     "leader",
					"replicas": replicas,
					"template": map[string]any{
						"spec": map[string]any{
							"parallelism": 1,
							"completions": 1,
							"template":    leaderTpl,
						},
					},
				},
				map[string]any{
					"name":     "worker",
					"replicas": replicas,
					"template": map[string]any{
						"spec": map[string]any{
							"parallelism": size - 1,
							"completions": size - 1,
							"template":    workerTpl,
						},
					},
				},
			)
		} else {
			onlyRaw := lwt["workerTemplate"]
			if hasLeader || onlyRaw == nil {
				onlyRaw = lwt["leaderTemplate"]
			}
			replicatedJobs = append(replicatedJobs, map[string]any{
				"name":     "worker",
				"replicas": replicas,
				"template": map[string]any{
					"spec": map[string]any{
						"parallelism": size,
						"completions": size,
						"template":    ensurePodTpl(onlyRaw),
					},
				},
			})
		}

	case "RayJob", "RayCluster":
		rcs := spec
		if kind == "RayJob" {
			rcs = asMap(spec["rayClusterSpec"])
		}
		if rcs != nil {
			if headGrp := asMap(rcs["headGroupSpec"]); len(headGrp) > 0 {
				replicatedJobs = append(replicatedJobs, map[string]any{
					"name":     "head",
					"replicas": 1,
					"template": map[string]any{
						"spec": map[string]any{
							"parallelism": 1,
							"completions": 1,
							"template":    ensurePodTpl(headGrp["template"]),
						},
					},
				})
			}
			seenRJNames := map[string]bool{"head": true, "submitter": true}
			for idx, wgItem := range asSlice(rcs["workerGroupSpecs"]) {
				wg := asMap(wgItem)
				if wg == nil {
					continue
				}
				wgRep := 1
				if wg["replicas"] != nil {
					wgRep = max(0, asInt(wg["replicas"], 1))
				}
				wgHosts := 1
				if wg["numOfHosts"] != nil {
					wgHosts = max(1, asInt(wg["numOfHosts"], 1))
				}
				wgPods := wgRep * wgHosts
				if wgPods <= 0 {
					continue
				}
				rawWGName := asString(wg["groupName"])
				if rawWGName == "" {
					rawWGName = fmt.Sprintf("wg%d", idx)
				}
				wgName := schema.SanitizeK8sName(rawWGName, 12)
				if wgName == "" {
					wgName = fmt.Sprintf("wg%d", idx)
				}
				if seenRJNames[wgName] {
					candidate := fmt.Sprintf("wg%d", idx)
					dedup := 1
					for seenRJNames[candidate] {
						suf := fmt.Sprintf("-%d", dedup)
						base := fmt.Sprintf("wg%d", idx)
						maxBase := max(1, 12-len(suf))
						if len(base) > maxBase {
							base = base[:maxBase]
						}
						base = strings.TrimRight(base, "-")
						candidate = base + suf
						dedup++
					}
					wgName = candidate
				}
				seenRJNames[wgName] = true
				replicatedJobs = append(replicatedJobs, map[string]any{
					"name":     wgName,
					"replicas": 1,
					"template": map[string]any{
						"spec": map[string]any{
							"parallelism": wgPods,
							"completions": wgPods,
							"template":    ensurePodTpl(wg["template"]),
						},
					},
				})
			}
		}
		subMode := strings.TrimSpace(asString(spec["submissionMode"]))
		subTpl := asMap(spec["submitterPodTemplate"])
		if kind == "RayJob" && len(subTpl) > 0 && (subMode == "" || subMode == "K8sJobMode" || len(replicatedJobs) == 0) {
			replicatedJobs = append(replicatedJobs, map[string]any{
				"name":     "submitter",
				"replicas": 1,
				"template": map[string]any{
					"spec": map[string]any{
						"parallelism": 1,
						"completions": 1,
						"template":    ensurePodTpl(subTpl),
					},
				},
			})
		}
	}

	if len(replicatedJobs) == 0 {
		replicatedJobs = append(replicatedJobs, map[string]any{
			"name":     "main",
			"replicas": 1,
			"template": map[string]any{
				"spec": map[string]any{
					"parallelism": 1,
					"completions": 1,
					"template":    ensurePodTpl(nil),
				},
			},
		})
	}

	jsSpec := map[string]any{
		"suspend":        true,
		"replicatedJobs": replicatedJobs,
	}
	if preserveMultiKueue && spec != nil && spec["managedBy"] != nil && asString(spec["managedBy"]) != "" {
		jsSpec["managedBy"] = spec["managedBy"]
	}
	if kind == "RayJob" && spec != nil {
		if rayDL, has := spec["activeDeadlineSeconds"]; has {
			if rayDLInt, ok := asIntExact(rayDL); ok {
				if rayDLInt > 0 {
					jsSpec["activeDeadlineSeconds"] = rayDLInt
				} else if rayDLInt == 0 {
					for _, rjItem := range replicatedJobs {
						rj := asMap(rjItem)
						rjJobSpec := ensureMap(ensureMap(rj, "template"), "spec")
						if _, exists := rjJobSpec["activeDeadlineSeconds"]; !exists {
							rjJobSpec["activeDeadlineSeconds"] = 0
						}
					}
				}
			}
		}
	}

	jsDoc := map[string]any{
		"apiVersion": "jobset.x-k8s.io/v1alpha2",
		"kind":       "JobSet",
		"metadata":   meta,
		"spec":       jsSpec,
	}
	maxJSLen := maxWorkflowNameLen(jsDoc, "JobSet")
	normalizeWorkflowName(meta, ann, maxJSLen)
	return jsDoc
}

// ScaleActiveDeadlineSeconds scales Kubernetes activeDeadlineSeconds by 1/speedup
// with minimum integer floor 1 and anti-inversion protection against min-pod-duration clamping.
func ScaleActiveDeadlineSeconds(
	targetSpec map[string]any,
	speedup float64,
	rawDurationSec *float64,
	compressedDurationSec *float64,
) {
	if targetSpec == nil {
		return
	}
	rawVal, has := targetSpec["activeDeadlineSeconds"]
	if !has {
		return
	}
	intVal, ok := asIntExact(rawVal)
	if !ok || intVal < 0 {
		return
	}
	if intVal == 0 {
		targetSpec["activeDeadlineSeconds"] = 0
		return
	}
	effSpeedup := max(1e-6, speedup)
	scaled := max(1, int(math.Ceil((float64(intVal)/effSpeedup)-1e-9)))
	if rawDurationSec != nil && compressedDurationSec != nil &&
		!math.IsNaN(*rawDurationSec) && !math.IsInf(*rawDurationSec, 0) &&
		!math.IsNaN(*compressedDurationSec) && !math.IsInf(*compressedDurationSec, 0) &&
		*rawDurationSec > 0 && *compressedDurationSec > 0 &&
		float64(intVal) > *rawDurationSec {
		minHealthy := int(math.Ceil(*compressedDurationSec-1e-9)) + 1
		if minHealthy > scaled {
			scaled = minHealthy
		}
	}
	targetSpec["activeDeadlineSeconds"] = scaled
}
