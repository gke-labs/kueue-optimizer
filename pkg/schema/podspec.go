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

package schema

import (
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"strings"

	corev1 "k8s.io/api/core/v1"
	resourcehelper "k8s.io/component-helpers/resource"
)

// PodTemplateInfo represents a normalized PodSet template entry extracted from a Kubernetes workflow manifest.
type PodTemplateInfo struct {
	PodSetName string
	Replicas   int
	Template   map[string]any
}

// PodSetShape represents an active (PodCount > 0) PodSet with its effective per-pod resource requests.
type PodSetShape struct {
	PodSetName     string
	PodCount       int
	PerPodRequests map[string]float64
}

func asNonNilMap(v any) map[string]any {
	if m := AsMap(v); m != nil {
		return m
	}
	return map[string]any{}
}

func saturatingMulNonNeg(a, b int) int {
	if a <= 0 || b <= 0 {
		return 0
	}
	if a > math.MaxInt/b {
		return math.MaxInt
	}
	return a * b
}

func nonnegInt(raw any, def int) int {
	if raw == nil {
		return def
	}
	n, ok := ParseInt(raw)
	if !ok {
		return def
	}
	if n < 0 {
		return 0
	}
	return n
}

// jobConcurrentPods returns the Kubernetes batch/v1 Job concurrent pod count:
// omitted parallelism defaults to 1 (never completions), and when both parallelism and
// positive completions are set, concurrent pods is min(parallelism, completions).
func jobConcurrentPods(spec map[string]any) int {
	parallelism := nonnegInt(spec["parallelism"], 1)
	if spec["completions"] != nil {
		completions := nonnegInt(spec["completions"], parallelism)
		if completions < parallelism {
			return completions
		}
	}
	return parallelism
}

func defaultContainerLimitsToRequests(c *corev1.Container) {
	if len(c.Resources.Limits) == 0 {
		return
	}
	if c.Resources.Requests == nil {
		c.Resources.Requests = make(corev1.ResourceList, len(c.Resources.Limits))
	}
	for rk, lim := range c.Resources.Limits {
		if _, exists := c.Resources.Requests[rk]; !exists {
			c.Resources.Requests[rk] = lim.DeepCopy()
		}
	}
}

// ExtractTypedPodResources computes effective per-pod resource requests from a typed *corev1.Pod
// using k8s.io/component-helpers/resource.PodRequests (matching kube-scheduler and cluster-scraper),
// applying Kubernetes admission limit->request defaulting for un-defaulted templates and adding
// non-zero pod.Spec.Overhead.
func ExtractTypedPodResources(pod *corev1.Pod, includeEphemeralStorage bool) map[string]float64 {
	if pod == nil {
		return map[string]float64{}
	}
	cp := pod.DeepCopy()
	containerReqsPresent := make(map[corev1.ResourceName]bool)
	for i := range cp.Spec.InitContainers {
		defaultContainerLimitsToRequests(&cp.Spec.InitContainers[i])
		for rk := range cp.Spec.InitContainers[i].Resources.Requests {
			containerReqsPresent[rk] = true
		}
	}
	for i := range cp.Spec.Containers {
		defaultContainerLimitsToRequests(&cp.Spec.Containers[i])
		for rk := range cp.Spec.Containers[i].Resources.Requests {
			containerReqsPresent[rk] = true
		}
	}
	// KEP-2837 pod-level defaulting: pod-level limits default missing pod-level requests,
	// except cpu/memory when containers already declare requests.
	if cp.Spec.Resources != nil && len(cp.Spec.Resources.Limits) > 0 {
		if cp.Spec.Resources.Requests == nil {
			cp.Spec.Resources.Requests = make(corev1.ResourceList)
		}
		for rk, lim := range cp.Spec.Resources.Limits {
			if (rk == corev1.ResourceCPU || rk == corev1.ResourceMemory) && containerReqsPresent[rk] {
				continue
			}
			if _, exists := cp.Spec.Resources.Requests[rk]; !exists {
				cp.Spec.Resources.Requests[rk] = lim.DeepCopy()
			}
		}
	}

	reqs := resourcehelper.PodRequests(cp, resourcehelper.PodResourcesOptions{ExcludeOverhead: true})
	if reqs == nil {
		reqs = corev1.ResourceList{}
	}
	for rName, qty := range cp.Spec.Overhead {
		if !qty.IsZero() {
			cur := reqs[rName].DeepCopy()
			cur.Add(qty)
			reqs[rName] = cur
		}
	}

	out := make(map[string]float64, len(reqs))
	for rName, qty := range reqs {
		rk := string(rName)
		if !includeEphemeralStorage && rk == string(corev1.ResourceEphemeralStorage) {
			continue
		}
		out[rk] = QuantityToStandardFloat(qty, rk)
	}
	return out
}

// ExtractPodSpecResources computes effective per-pod resource requests from an unstructured
// Kubernetes PodSpec map by decoding into corev1.PodSpec and invoking ExtractTypedPodResources.
func ExtractPodSpecResources(pSpec map[string]any, includeEphemeralStorage bool) map[string]float64 {
	if len(pSpec) == 0 {
		return map[string]float64{}
	}
	raw, err := json.Marshal(pSpec)
	if err != nil {
		return map[string]float64{}
	}
	var spec corev1.PodSpec
	if err := json.Unmarshal(raw, &spec); err != nil {
		return map[string]float64{}
	}
	return ExtractTypedPodResources(&corev1.Pod{Spec: spec}, includeEphemeralStorage)
}

// IterWorkflowPodTemplates extracts normalized PodTemplateInfo entries across all supported
// Kubernetes/Kueue workflow kinds plus a kindless heuristic fallback, preserving replicas == 0 entries.
func IterWorkflowPodTemplates(obj map[string]any, kind string) []PodTemplateInfo {
	if obj == nil {
		return nil
	}
	spec := asNonNilMap(obj["spec"])
	resolvedKind := strings.TrimSpace(kind)
	if resolvedKind == "" {
		resolvedKind = strings.TrimSpace(AsString(obj["kind"]))
	}
	var templates []PodTemplateInfo

	appendJobSetTemplates := func(replicatedJobs any) {
		for _, rj := range SliceOfMaps(replicatedJobs) {
			rjName := AsString(rj["name"])
			if rjName == "" {
				rjName = "main"
			}
			replicas := nonnegInt(rj["replicas"], 1)
			jSpec := asNonNilMap(asNonNilMap(rj["template"])["spec"])
			parallelism := jobConcurrentPods(jSpec)
			templates = append(templates, PodTemplateInfo{
				PodSetName: rjName,
				Replicas:   saturatingMulNonNeg(replicas, parallelism),
				Template:   asNonNilMap(jSpec["template"]),
			})
		}
	}

	appendLWSTemplates := func(lwt map[string]any, replicas int) {
		size := 1
		if rawSize, ok := ParseInt(lwt["size"]); ok && rawSize > 1 {
			size = rawSize
		}
		leaderTpl := AsMap(lwt["leaderTemplate"])
		workerTpl := AsMap(lwt["workerTemplate"])
		if len(leaderTpl) > 0 {
			if len(workerTpl) == 0 {
				workerTpl = leaderTpl
			}
			templates = append(templates,
				PodTemplateInfo{PodSetName: "leader", Replicas: replicas, Template: leaderTpl},
				PodTemplateInfo{PodSetName: "worker", Replicas: saturatingMulNonNeg(replicas, max(0, size-1)), Template: workerTpl},
			)
		} else {
			if workerTpl == nil {
				workerTpl = map[string]any{}
			}
			templates = append(templates, PodTemplateInfo{PodSetName: "main", Replicas: saturatingMulNonNeg(replicas, size), Template: workerTpl})
		}
	}

	appendRayClusterTemplates := func(raySpec map[string]any) {
		if head := AsMap(raySpec["headGroupSpec"]); head != nil {
			templates = append(templates, PodTemplateInfo{
				PodSetName: "head",
				Replicas:   1,
				Template:   asNonNilMap(head["template"]),
			})
		}
		for idxWG, item := range AsSlice(raySpec["workerGroupSpecs"]) {
			wg := AsMap(item)
			if wg == nil {
				continue
			}
			wgName := AsString(wg["groupName"])
			if wgName == "" {
				wgName = fmt.Sprintf("worker-%d", idxWG)
			}
			wgReplicas := nonnegInt(wg["replicas"], 1)
			wgHosts := nonnegInt(wg["numOfHosts"], 1)
			templates = append(templates, PodTemplateInfo{
				PodSetName: wgName,
				Replicas:   saturatingMulNonNeg(wgReplicas, wgHosts),
				Template:   asNonNilMap(wg["template"]),
			})
		}
	}

	appendWorkloadTemplates := func(podSets any) {
		for idxPS, item := range AsSlice(podSets) {
			ps := AsMap(item)
			if ps == nil {
				continue
			}
			psName := AsString(ps["name"])
			if psName == "" {
				psName = fmt.Sprintf("ps-%d", idxPS)
			}
			templates = append(templates, PodTemplateInfo{
				PodSetName: psName,
				Replicas:   nonnegInt(ps["count"], 1),
				Template:   asNonNilMap(ps["template"]),
			})
		}
	}

	switch resolvedKind {
	case "JobSet":
		appendJobSetTemplates(spec["replicatedJobs"])
	case "Job":
		templates = append(templates, PodTemplateInfo{PodSetName: "main", Replicas: jobConcurrentPods(spec), Template: asNonNilMap(spec["template"])})
	case "Deployment", "StatefulSet", "ReplicaSet":
		templates = append(templates, PodTemplateInfo{PodSetName: "main", Replicas: nonnegInt(spec["replicas"], 1), Template: asNonNilMap(spec["template"])})
	case "LeaderWorkerSet":
		appendLWSTemplates(asNonNilMap(spec["leaderWorkerTemplate"]), nonnegInt(spec["replicas"], 1))
	case "RayJob":
		if subTpl := AsMap(spec["submitterPodTemplate"]); len(subTpl) > 0 {
			templates = append(templates, PodTemplateInfo{PodSetName: "submitter", Replicas: 1, Template: subTpl})
		}
		appendRayClusterTemplates(asNonNilMap(spec["rayClusterSpec"]))
	case "RayCluster":
		appendRayClusterTemplates(spec)
	case "RayService":
		appendRayClusterTemplates(asNonNilMap(spec["rayClusterConfig"]))
	case "Workload":
		appendWorkloadTemplates(spec["podSets"])
	case "Pod":
		templates = append(templates, PodTemplateInfo{
			PodSetName: "main",
			Replicas:   1,
			Template:   map[string]any{"metadata": asNonNilMap(obj["metadata"]), "spec": spec},
		})
	case "":
		if rjs := AsSlice(spec["replicatedJobs"]); len(rjs) > 0 {
			appendJobSetTemplates(rjs)
		}
		if lwt := AsMap(spec["leaderWorkerTemplate"]); lwt != nil {
			appendLWSTemplates(lwt, nonnegInt(spec["replicas"], 1))
		}
		if subTpl := AsMap(spec["submitterPodTemplate"]); len(subTpl) > 0 {
			templates = append(templates, PodTemplateInfo{PodSetName: "submitter", Replicas: 1, Template: subTpl})
		}
		if rcs := AsMap(spec["rayClusterSpec"]); rcs != nil {
			if rcsSub := AsMap(rcs["submitterPodTemplate"]); len(rcsSub) > 0 {
				templates = append(templates, PodTemplateInfo{PodSetName: "submitter", Replicas: 1, Template: rcsSub})
			}
			appendRayClusterTemplates(rcs)
		}
		if rcc := AsMap(spec["rayClusterConfig"]); rcc != nil {
			appendRayClusterTemplates(rcc)
		}
		appendRayClusterTemplates(spec)
		if ps := AsSlice(spec["podSets"]); len(ps) > 0 {
			appendWorkloadTemplates(ps)
		}
		if tpl := AsMap(spec["template"]); tpl != nil {
			var replicas int
			if spec["replicas"] != nil {
				replicas = nonnegInt(spec["replicas"], 1)
			} else {
				replicas = jobConcurrentPods(spec)
			}
			templates = append(templates, PodTemplateInfo{PodSetName: "main", Replicas: replicas, Template: tpl})
		}
	default:
		templates = append(templates, PodTemplateInfo{
			PodSetName: "main",
			Replicas:   nonnegInt(spec["replicas"], 1),
			Template:   asNonNilMap(spec["template"]),
		})
	}
	return templates
}

// dictHasKueueDomain returns true if d is a map containing any key in the "kueue.x-k8s.io/" domain.
func dictHasKueueDomain(d any) bool {
	if d == nil {
		return false
	}
	switch m := d.(type) {
	case map[string]any:
		for k := range m {
			if strings.Contains(k, "kueue.x-k8s.io/") {
				return true
			}
		}
	case map[string]string:
		for k := range m {
			if strings.Contains(k, "kueue.x-k8s.io/") {
				return true
			}
		}
	}
	return false
}

// HasKueueQueueOrDomain returns true if a workflow specifies a Kueue queue name or carries any
// "kueue.x-k8s.io/" label/annotation on its root metadata or any extracted pod template.
func HasKueueQueueOrDomain(rawObj map[string]any, lqName string, ignoreNoneSentinel bool) bool {
	if lqName != "" && (!ignoreNoneSentinel || lqName != "<none>") {
		return true
	}
	if rawObj == nil {
		return false
	}
	if meta := AsMap(rawObj["metadata"]); meta != nil {
		if dictHasKueueDomain(meta["labels"]) || dictHasKueueDomain(meta["annotations"]) {
			return true
		}
	}
	for _, tpl := range IterWorkflowPodTemplates(rawObj, "") {
		if tMeta := AsMap(tpl.Template["metadata"]); tMeta != nil {
			if dictHasKueueDomain(tMeta["labels"]) || dictHasKueueDomain(tMeta["annotations"]) {
				return true
			}
		}
	}
	return false
}

// ExtractWorkflowPodSetShapes returns active (PodCount > 0) PodSet shapes with per-pod requests.
func ExtractWorkflowPodSetShapes(obj map[string]any, kind string) []PodSetShape {
	var shapes []PodSetShape
	for _, tpl := range IterWorkflowPodTemplates(obj, kind) {
		if tpl.Replicas <= 0 {
			continue
		}
		pSpec := asNonNilMap(tpl.Template["spec"])
		shapes = append(shapes, PodSetShape{
			PodSetName:     tpl.PodSetName,
			PodCount:       tpl.Replicas,
			PerPodRequests: ExtractPodSpecResources(pSpec, false),
		})
	}
	return shapes
}

// SummarizePodSetShapes aggregates total pod count, total resource requests across all pods,
// and representative per-pod requests from a slice of PodSetShape entries.
// Preserves 0 pods when shapes is empty (e.g. scaled-to-zero Deployments).
func SummarizePodSetShapes(shapes []PodSetShape) (int, map[string]float64, map[string]float64) {
	totalPods := 0
	totalReqs := make(map[string]float64)
	var samplePodReqs map[string]float64
	for _, s := range shapes {
		if s.PodCount <= 0 {
			continue
		}
		if len(s.PerPodRequests) > 0 && len(samplePodReqs) == 0 {
			samplePodReqs = maps.Clone(s.PerPodRequests)
		}
		totalPods += s.PodCount
		for rk, rv := range s.PerPodRequests {
			totalReqs[rk] += rv * float64(s.PodCount)
		}
	}
	totalReqs["pods"] = float64(totalPods)
	if samplePodReqs == nil {
		samplePodReqs = map[string]float64{}
	}
	return totalPods, totalReqs, samplePodReqs
}

// ExtractWorkflowPodsAndRequests returns (totalPods, totalRequestsAcrossAllPods, representativePerPodRequests).
func ExtractWorkflowPodsAndRequests(obj map[string]any, kind string) (int, map[string]float64, map[string]float64) {
	allTemplates := IterWorkflowPodTemplates(obj, kind)
	shapes := make([]PodSetShape, 0, len(allTemplates))
	for _, tpl := range allTemplates {
		if tpl.Replicas <= 0 {
			continue
		}
		shapes = append(shapes, PodSetShape{
			PodSetName:     tpl.PodSetName,
			PodCount:       tpl.Replicas,
			PerPodRequests: ExtractPodSpecResources(asNonNilMap(tpl.Template["spec"]), false),
		})
	}
	totalPods, totalReqs, samplePodReqs := SummarizePodSetShapes(shapes)
	if len(allTemplates) == 0 && totalPods < 1 {
		totalPods = 1
		totalReqs["pods"] = 1
	}
	return totalPods, totalReqs, samplePodReqs
}
