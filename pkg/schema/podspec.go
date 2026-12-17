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
	"fmt"
	"maps"
	"strings"
)

// PodTemplateInfo represents a normalized PodSet template entry extracted from a Kubernetes workflow manifest.
type PodTemplateInfo struct {
	PodSetName string
	Replicas   int
	Template   map[string]any
}

// WorkflowPodTemplate is an alias for PodTemplateInfo matching the Python dataclass name.
type WorkflowPodTemplate = PodTemplateInfo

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

func nonnegInt(raw any, def int) int {
	if raw == nil {
		return def
	}
	n, ok := asInt(raw)
	if !ok {
		return def
	}
	if n < 0 {
		return 0
	}
	return n
}

func podLevelRequests(pSpec map[string]any, containerReqs map[string]float64) map[string]float64 {
	podRes := AsMap(pSpec["resources"])
	if podRes == nil {
		return nil
	}
	podReqs := make(map[string]any)
	for rk, rv := range AsMap(podRes["requests"]) {
		podReqs[rk] = rv
	}
	for rk, rv := range AsMap(podRes["limits"]) {
		_, hasContainerReq := containerReqs[rk]
		if (rk == "cpu" || rk == "memory") && hasContainerReq {
			continue
		}
		if _, exists := podReqs[rk]; !exists {
			podReqs[rk] = rv
		}
	}
	out := make(map[string]float64, len(podReqs))
	for rk, rv := range podReqs {
		if rk == "cpu" || rk == "memory" || strings.HasPrefix(rk, "hugepages-") {
			out[rk] = ParseK8sQuantity(rv, rk)
		}
	}
	return out
}

func effectiveContainerRequests(c map[string]any) map[string]any {
	resBlock := AsMap(c["resources"])
	if resBlock == nil {
		return nil
	}
	eff := make(map[string]any)
	for rk, rv := range AsMap(resBlock["limits"]) {
		eff[rk] = rv
	}
	for rk, rv := range AsMap(resBlock["requests"]) {
		eff[rk] = rv
	}
	return eff
}

// ExtractPodSpecResources computes effective per-pod resource requests from a Kubernetes PodSpec,
// matching Kubernetes resource.PodRequests:
//   - Per-container {**limits, **requests} defaulting
//   - Native sidecar initContainers (restartPolicy == "Always", KEP-753)
//   - Sequential initContainer peak (max(peak, running_sidecars + init_req))
//   - Pod-level spec.resources (KEP-2837)
//   - Non-zero pod spec.overhead
func ExtractPodSpecResources(pSpec map[string]any, includeEphemeralStorage bool) map[string]float64 {
	if pSpec == nil {
		return map[string]float64{}
	}

	runningSidecars := make(map[string]float64)
	initPeak := make(map[string]float64)
	for _, ic := range SliceOfMaps(pSpec["initContainers"]) {
		icParsed := make(map[string]float64)
		for rk, rv := range effectiveContainerRequests(ic) {
			if !includeEphemeralStorage && rk == "ephemeral-storage" {
				continue
			}
			icParsed[rk] = ParseK8sQuantity(rv, rk)
		}
		if asString(ic["restartPolicy"]) == "Always" {
			for rk, q := range icParsed {
				runningSidecars[rk] += q
			}
			for rk, sq := range runningSidecars {
				if cur, exists := initPeak[rk]; !exists || sq > cur {
					initPeak[rk] = sq
				}
			}
		} else {
			keys := make(map[string]struct{}, len(runningSidecars)+len(icParsed))
			for rk := range runningSidecars {
				keys[rk] = struct{}{}
			}
			for rk := range icParsed {
				keys[rk] = struct{}{}
			}
			for rk := range keys {
				concurrent := runningSidecars[rk] + icParsed[rk]
				if cur, exists := initPeak[rk]; !exists || concurrent > cur {
					initPeak[rk] = concurrent
				}
			}
		}
	}

	appContainers := maps.Clone(runningSidecars)
	if appContainers == nil {
		appContainers = make(map[string]float64)
	}
	for _, c := range SliceOfMaps(pSpec["containers"]) {
		for rk, rv := range effectiveContainerRequests(c) {
			if !includeEphemeralStorage && rk == "ephemeral-storage" {
				continue
			}
			appContainers[rk] += ParseK8sQuantity(rv, rk)
		}
	}

	perPod := make(map[string]float64, len(appContainers)+len(initPeak))
	for rk, v := range appContainers {
		perPod[rk] = v
	}
	for rk, v := range initPeak {
		if cur, exists := perPod[rk]; !exists || v > cur {
			perPod[rk] = v
		}
	}

	for rk, rv := range podLevelRequests(pSpec, perPod) {
		perPod[rk] = rv
	}

	for rk, rv := range AsMap(pSpec["overhead"]) {
		if !includeEphemeralStorage && rk == "ephemeral-storage" {
			continue
		}
		if qOv := ParseK8sQuantity(rv, rk); qOv > 0.0 {
			perPod[rk] += qOv
		}
	}

	return perPod
}

// IterWorkflowPodTemplates extracts normalized PodTemplateInfo entries across all 11 supported
// Kubernetes/Kueue workflow kinds plus a kindless heuristic fallback, preserving replicas == 0 entries.
func IterWorkflowPodTemplates(obj map[string]any, kind string) []PodTemplateInfo {
	if obj == nil {
		return nil
	}
	spec := asNonNilMap(obj["spec"])
	resolvedKind := strings.TrimSpace(kind)
	if resolvedKind == "" {
		resolvedKind = strings.TrimSpace(asString(obj["kind"]))
	}
	var templates []PodTemplateInfo

	appendJobSetTemplates := func(replicatedJobs any) {
		for _, rj := range SliceOfMaps(replicatedJobs) {
			rjName := asString(rj["name"])
			if rjName == "" {
				rjName = "main"
			}
			replicas := nonnegInt(rj["replicas"], 1)
			jSpec := asNonNilMap(asNonNilMap(rj["template"])["spec"])
			parallelism := nonnegInt(jSpec["parallelism"], nonnegInt(jSpec["completions"], 1))
			templates = append(templates, PodTemplateInfo{
				PodSetName: rjName,
				Replicas:   replicas * parallelism,
				Template:   asNonNilMap(jSpec["template"]),
			})
		}
	}

	appendLWSTemplates := func(lwt map[string]any, replicas int) {
		size := 1
		if rawSize, ok := asInt(lwt["size"]); ok && rawSize > 1 {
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
				PodTemplateInfo{PodSetName: "worker", Replicas: replicas * max(0, size-1), Template: workerTpl},
			)
		} else {
			if workerTpl == nil {
				workerTpl = map[string]any{}
			}
			templates = append(templates, PodTemplateInfo{PodSetName: "main", Replicas: replicas * size, Template: workerTpl})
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
			wgName := asString(wg["groupName"])
			if wgName == "" {
				wgName = fmt.Sprintf("worker-%d", idxWG)
			}
			wgReplicas := nonnegInt(wg["replicas"], 1)
			wgHosts := nonnegInt(wg["numOfHosts"], 1)
			templates = append(templates, PodTemplateInfo{
				PodSetName: wgName,
				Replicas:   wgReplicas * wgHosts,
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
			psName := asString(ps["name"])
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
		parallelism := nonnegInt(spec["parallelism"], nonnegInt(spec["completions"], 1))
		templates = append(templates, PodTemplateInfo{PodSetName: "main", Replicas: parallelism, Template: asNonNilMap(spec["template"])})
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
				replicas = nonnegInt(spec["parallelism"], nonnegInt(spec["completions"], 1))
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

// DictHasKueueDomain returns true if d is a map containing any key in the "kueue.x-k8s.io/" domain.
func DictHasKueueDomain(d any) bool {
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
	case OrderedObj:
		for _, kv := range m {
			if strings.Contains(kv.Key, "kueue.x-k8s.io/") {
				return true
			}
		}
	case *OrderedObj:
		if m != nil {
			for _, kv := range *m {
				if strings.Contains(kv.Key, "kueue.x-k8s.io/") {
					return true
				}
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
		if DictHasKueueDomain(meta["labels"]) || DictHasKueueDomain(meta["annotations"]) {
			return true
		}
	}
	for _, tpl := range IterWorkflowPodTemplates(rawObj, "") {
		if tMeta := AsMap(tpl.Template["metadata"]); tMeta != nil {
			if DictHasKueueDomain(tMeta["labels"]) || DictHasKueueDomain(tMeta["annotations"]) {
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
func SummarizePodSetShapes(shapes []PodSetShape) (int, map[string]float64, map[string]float64) {
	totalPods := 0
	totalReqs := make(map[string]float64)
	var samplePodReqs map[string]float64
	for _, s := range shapes {
		if len(s.PerPodRequests) > 0 && len(samplePodReqs) == 0 {
			samplePodReqs = maps.Clone(s.PerPodRequests)
		}
		totalPods += s.PodCount
		for rk, rv := range s.PerPodRequests {
			totalReqs[rk] += rv * float64(s.PodCount)
		}
	}
	if totalPods < 1 {
		totalPods = 1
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
	totalPods := 0
	totalReqs := make(map[string]float64)
	var samplePodReqs map[string]float64

	for _, tpl := range allTemplates {
		if tpl.Replicas <= 0 {
			continue
		}
		pSpec := asNonNilMap(tpl.Template["spec"])
		pReqs := ExtractPodSpecResources(pSpec, false)
		if len(pReqs) > 0 && len(samplePodReqs) == 0 {
			samplePodReqs = maps.Clone(pReqs)
		}
		totalPods += tpl.Replicas
		for rk, rv := range pReqs {
			totalReqs[rk] += rv * float64(tpl.Replicas)
		}
	}

	if len(allTemplates) == 0 && totalPods < 1 {
		totalPods = 1
	}
	totalReqs["pods"] = float64(totalPods)
	if samplePodReqs == nil {
		samplePodReqs = map[string]float64{}
	}
	return totalPods, totalReqs, samplePodReqs
}
