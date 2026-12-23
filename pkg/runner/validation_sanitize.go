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

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// SanitizeWorkflowOptions configures InjectPodExecutionTimeAndSanitizeWorkflow.
type SanitizeWorkflowOptions struct {
	ExecStr                  string
	RawDurationSec           float64
	CompressedDurationSec    float64
	PauseImageOverride       string
	OverrideNamespace        string
	ExtraPodAnnotations      map[string]string
	Speedup                  float64
	ScaleByWaves             bool
	MinPodDurationSec        float64
	TranslateUnsupportedCRDs bool
	PreserveMultiKueue       bool
	LocalQueueName           string
}

// jobParallelismAndWaves computes concurrent pod parallelism, completions, and sequential wave count
// for a batch/v1 JobSpec following Kubernetes semantics (matching schema.jobConcurrentPods):
//   - omitted spec.parallelism defaults to 1 (never spec.completions)
//   - explicit spec.parallelism=0 or spec.completions=0 yields 0 concurrent pods with 1 wave
//   - when both parallelism and completions are positive, concurrent pods is min(parallelism, completions)
//     and waves is ceil(completions / concurrentPods).
func jobParallelismAndWaves(jobSpec map[string]any) (parallelism, completions, waves int) {
	parallelism = 1
	if jobSpec != nil {
		if rawP, has := jobSpec["parallelism"]; has && rawP != nil {
			parallelism = max(0, schema.ParseIntOr(rawP, 1))
		}
	}
	hasCompletions := jobSpec != nil && jobSpec["completions"] != nil
	completions = parallelism
	if hasCompletions {
		completions = max(0, schema.ParseIntOr(jobSpec["completions"], 1))
	}
	if parallelism <= 0 || (hasCompletions && completions <= 0) {
		return 0, completions, 1
	}
	if completions < parallelism {
		parallelism = completions
	}
	waves = max(1, (completions+parallelism-1)/parallelism)
	return parallelism, completions, waves
}

// InjectPodExecutionTimeAndSanitizeWorkflow prepares a workflow manifest for chamber submission,
// sanitizing metadata, scaling deadlines/delays, translating unsupported CRDs, and stamping pod durations.
// Returns (preparedManifest, totalPodCount).
func InjectPodExecutionTimeAndSanitizeWorkflow(
	rawObj *unstructured.Unstructured,
	opts SanitizeWorkflowOptions,
) (*unstructured.Unstructured, int) {
	effSpeedup := max(1e-6, opts.Speedup)
	if opts.Speedup == 0 {
		effSpeedup = 1.0
	}
	minPodDur := opts.MinPodDurationSec
	if minPodDur <= 0 {
		minPodDur = 0.05
	}

	obj := ensureUnstructuredObject(schema.CloneUnstructured(rawObj))
	delete(obj.Object, "status")
	kind := schema.FormatScalar(obj.Object["kind"])
	origManagedBy := schema.FormatScalar(schema.AsMap(obj.Object["spec"])["managedBy"])

	cleanUnstructuredMetadata(obj, true)
	meta := schema.EnsureMap(obj.Object, "metadata")
	if opts.OverrideNamespace != "" && schema.FormatScalar(meta["namespace"]) != "" {
		meta["namespace"] = opts.OverrideNamespace
	}
	ann := schema.EnsureMap(meta, "annotations")
	for k := range schema.LeakedRuntimeAnnotations {
		delete(ann, k)
	}
	for k := range KueueAdmissionInjectedAnnotations {
		delete(ann, k)
	}
	if kind != "Deployment" {
		for k := range NonDeploymentLeakedAnnotations {
			delete(ann, k)
		}
	}
	normalizeWorkflowName(obj, maxWorkflowNameLen(obj, kind))

	if kind == "Deployment" {
		delete(ann, "kueue-optimizer.gke.io/pod-execution-time-seconds")
		ann["kueue-optimizer.gke.io/long-running-pod"] = "true"
		ann["kueue-optimizer.gke.io/infinite-duration"] = "true"
	} else {
		ann["kueue-optimizer.gke.io/pod-execution-time-seconds"] = opts.ExecStr
		ann["kueue-optimizer.gke.io/real-duration-sec"] = fmt.Sprintf("%.2f", opts.RawDurationSec)
		ann["kueue-optimizer.gke.io/compressed-duration-sec"] = fmt.Sprintf("%.3f", opts.CompressedDurationSec)
	}

	scaleStartupDelay := func(srcAnn map[string]any) (string, bool) {
		rawDelay, ok := schema.ParsePositiveDurationAnnotation(srcAnn, "kueue-optimizer.gke.io/pod-startup-delay-seconds")
		if !ok || rawDelay <= 0 {
			return "", false
		}
		scaled := max(0.05, rawDelay/effSpeedup)
		rounded := math.Round(scaled)
		if math.Abs(scaled-rounded) < 1e-3 && rounded >= 1 {
			return strconv.Itoa(int(rounded)), true
		}
		ms := max(50, int(math.Round(scaled*1000.0)))
		return fmt.Sprintf("%dms", ms), true
	}

	topScaledStartup, hasTopScaledStartup := scaleStartupDelay(ann)
	if hasTopScaledStartup {
		ann["kueue-optimizer.gke.io/pod-startup-delay-seconds"] = topScaledStartup
	}
	topNeverReady := strings.ToLower(schema.FormatScalar(ann["kueue-optimizer.gke.io/pod-never-ready"])) == "true"

	labels := schema.EnsureMap(meta, "labels")
	if !opts.PreserveMultiKueue {
		for _, mkKey := range MultiKueueWorkloadMetaKeys {
			delete(ann, mkKey)
			delete(labels, mkKey)
		}
	}
	for k, v := range opts.ExtraPodAnnotations {
		ann[k] = v
	}
	meta["annotations"] = ann
	labels["kueue-optimizer.gke.io/testrunner"] = "true"
	meta["labels"] = labels

	if opts.TranslateUnsupportedCRDs && (kind == "LeaderWorkerSet" || kind == "RayJob" || kind == "RayCluster") {
		pauseImg := opts.PauseImageOverride
		if pauseImg == "" {
			pauseImg = schema.DefaultPauseImage
		}
		obj = TranslateUnsupportedWorkflowToJobSet(obj, kind, pauseImg, opts.PreserveMultiKueue, opts.LocalQueueName, true)
		kind = "JobSet"
		meta = schema.EnsureMap(obj.Object, "metadata")
		ann = schema.EnsureMap(meta, "annotations")
		labels = schema.EnsureMap(meta, "labels")
	}

	spec := schema.EnsureMap(obj.Object, "spec")
	if !opts.PreserveMultiKueue && (schema.FormatScalar(spec["managedBy"]) == MultiKueueControllerName || origManagedBy == MultiKueueControllerName) {
		delete(spec, "managedBy")
		ann["kueue-optimizer.gke.io/stripped-managed-by"] = MultiKueueControllerName
	}

	patchPodSpec := func(podSpec map[string]any, dlRawDur, dlCompDur *float64) {
		if podSpec == nil {
			return
		}
		ScaleActiveDeadlineSeconds(podSpec, effSpeedup, dlRawDur, dlCompDur)
		if kind == "Job" || kind == "JobSet" {
			rp := schema.FormatScalar(podSpec["restartPolicy"])
			if rp != "Never" && rp != "OnFailure" {
				podSpec["restartPolicy"] = "Never"
			}
		} else {
			if _, ok := podSpec["restartPolicy"]; !ok {
				podSpec["restartPolicy"] = "Never"
			}
		}
		schedName := strings.TrimSpace(schema.FormatScalar(podSpec["schedulerName"]))
		if schedName != "" && schedName != "default-scheduler" {
			delete(podSpec, "schedulerName")
		}
		if schema.FormatScalar(podSpec["priorityClassName"]) != "" {
			delete(podSpec, "priority")
		}
		if gates := schema.AsSlice(podSpec["schedulingGates"]); gates != nil {
			var kept []any
			for _, g := range gates {
				if gm := schema.AsMap(g); gm != nil && schema.FormatScalar(gm["name"]) == "kueue.x-k8s.io/topology" {
					continue
				}
				kept = append(kept, g)
			}
			if len(kept) > 0 {
				podSpec["schedulingGates"] = kept
			} else {
				delete(podSpec, "schedulingGates")
			}
		}
		delete(podSpec, "evictionResponders")
		delete(podSpec, "resourceClaims")
		if podRes := schema.AsMap(podSpec["resources"]); podRes != nil {
			delete(podRes, "claims")
		}
		if overheadBlk := schema.AsMap(podSpec["overhead"]); len(overheadBlk) > 0 && schema.FormatScalar(podSpec["runtimeClassName"]) == "" {
			podSpec["runtimeClassName"] = overheadRuntimeClassName(overheadBlk)
		}
		tolerations := append([]any(nil), schema.AsSlice(podSpec["tolerations"])...)
		hasKWOKTol := false
		for _, t := range tolerations {
			if tm := schema.AsMap(t); tm != nil && schema.FormatScalar(tm["key"]) == "kwok.x-k8s.io/node" {
				hasKWOKTol = true
				break
			}
		}
		if !hasKWOKTol {
			tolerations = append(tolerations, map[string]any{
				"key":      "kwok.x-k8s.io/node",
				"operator": "Equal",
				"value":    "fake",
				"effect":   "NoSchedule",
			})
		}
		podSpec["tolerations"] = tolerations

		for _, cListKey := range []string{"containers", "initContainers"} {
			for _, cItem := range schema.AsSlice(podSpec[cListKey]) {
				c := schema.AsMap(cItem)
				if c == nil {
					continue
				}
				if opts.PauseImageOverride != "" {
					c["image"] = opts.PauseImageOverride
				} else if schema.FormatScalar(c["image"]) == "" {
					c["image"] = schema.DefaultPauseImage
				}
				resBlk := schema.AsMap(c["resources"])
				if resBlk == nil {
					continue
				}
				delete(resBlk, "claims")
				reqsBlk := schema.AsMap(resBlk["requests"])
				if reqsBlk == nil {
					continue
				}
				for rk, rv := range reqsBlk {
					if rk != "cpu" && rk != "memory" && rk != "ephemeral-storage" && rk != "pods" &&
						(strings.Contains(rk, "/") || strings.HasPrefix(rk, "hugepages-")) {
						limsVal, hasLims := resBlk["limits"]
						limsBlk := schema.AsMap(limsVal)
						if !hasLims || limsVal == nil {
							limsBlk = schema.EnsureMap(resBlk, "limits")
						}
						if limsBlk != nil {
							if _, exists := limsBlk[rk]; !exists {
								limsBlk[rk] = rv
							}
							resBlk["limits"] = limsBlk
						}
					}
				}
			}
		}
	}

	sanitizeTemplateMetadata := func(tMeta map[string]any, cleanServerFields, stripNonDep, promoteKueueLabels, keepEmptyAnnotations, applyTiming bool, extraExecStr string, isDeployment bool) {
		if tMeta == nil {
			return
		}
		if cleanServerFields {
			cleanMetadataMapInPlace(tMeta, true)
		} else {
			normalizeMetadataStringMaps(tMeta)
		}
		tAnn := schema.EnsureMap(tMeta, "annotations")
		for k := range schema.LeakedRuntimeAnnotations {
			delete(tAnn, k)
		}
		for k := range KueueAdmissionInjectedAnnotations {
			delete(tAnn, k)
		}
		if stripNonDep {
			for k := range NonDeploymentLeakedAnnotations {
				delete(tAnn, k)
			}
		}
		tLabels := schema.EnsureMap(tMeta, "labels")
		if !opts.PreserveMultiKueue {
			for _, mkKey := range MultiKueueWorkloadMetaKeys {
				delete(tAnn, mkKey)
				delete(tLabels, mkKey)
			}
		}
		if promoteKueueLabels {
			for _, kLbl := range []string{"kueue.x-k8s.io/queue-name", "kueue.x-k8s.io/priority-class"} {
				if strings.TrimSpace(schema.FormatScalar(labels[kLbl])) == "" {
					promoted := strings.TrimSpace(schema.FormatScalar(tLabels[kLbl]))
					if promoted == "" {
						promoted = strings.TrimSpace(schema.FormatScalar(tAnn[kLbl]))
					}
					if promoted == "" {
						promoted = strings.TrimSpace(schema.FormatScalar(ann[kLbl]))
					}
					if promoted != "" {
						labels[kLbl] = promoted
					}
				}
			}
		}
		for rLbl := range schema.ReservedPodLabels {
			delete(tLabels, rLbl)
		}
		if !isDeployment && (kind == "Job" || kind == "JobSet") {
			stripPodIntegrationTemplateMetadata(tAnn, tLabels, false)
		}
		delete(tLabels, "kueue-optimizer.gke.io/initial-pod")
		if isDeployment {
			delete(tAnn, "kueue-optimizer.gke.io/pod-execution-time-seconds")
			tAnn["kueue-optimizer.gke.io/long-running-pod"] = "true"
			tAnn["kueue-optimizer.gke.io/infinite-duration"] = "true"
			if depAppliedName := schema.FormatScalar(meta["name"]); depAppliedName != "" {
				tAnn["kueue-optimizer.gke.io/deployment-name"] = depAppliedName
			}
		} else if applyTiming {
			if extraExecStr != "" {
				tAnn["kueue-optimizer.gke.io/pod-execution-time-seconds"] = extraExecStr
			} else {
				tAnn["kueue-optimizer.gke.io/pod-execution-time-seconds"] = opts.ExecStr
			}
		}
		if applyTiming {
			if tplDelay, ok := scaleStartupDelay(tAnn); ok {
				tAnn["kueue-optimizer.gke.io/pod-startup-delay-seconds"] = tplDelay
			} else if hasTopScaledStartup {
				tAnn["kueue-optimizer.gke.io/pod-startup-delay-seconds"] = topScaledStartup
			}
			if topNeverReady {
				tAnn["kueue-optimizer.gke.io/pod-never-ready"] = "true"
			}
			for k, v := range opts.ExtraPodAnnotations {
				tAnn[k] = v
			}
		}
		if len(tAnn) == 0 && !keepEmptyAnnotations {
			delete(tMeta, "annotations")
		}
		if len(tLabels) == 0 {
			delete(tMeta, "labels")
		}
	}

	computeWaveTiming := func(jobSpec map[string]any) (int, int, string, float64, float64, float64, float64) {
		parallelism, _, waves := jobParallelismAndWaves(jobSpec)
		wExecStr := opts.ExecStr
		jobRawDur := opts.RawDurationSec
		jobCompDur := opts.CompressedDurationSec
		podRawDur := opts.RawDurationSec
		podCompDur := opts.CompressedDurationSec
		if waves > 1 {
			if opts.ScaleByWaves {
				perWaveComp := max(minPodDur, opts.CompressedDurationSec/float64(waves))
				wExecStr = schema.FormatPodExecutionSeconds(perWaveComp, minPodDur)
				jobCompDur = max(opts.CompressedDurationSec, perWaveComp*float64(waves))
				podRawDur = opts.RawDurationSec / float64(waves)
				podCompDur = perWaveComp
			} else {
				jobRawDur = opts.RawDurationSec * float64(waves)
				jobCompDur = opts.CompressedDurationSec * float64(waves)
			}
		}
		return parallelism, waves, wExecStr, jobRawDur, jobCompDur, podRawDur, podCompDur
	}

	patchPodTemplate := func(tpl map[string]any, overrideExecStr string, dlRawDur, dlCompDur *float64) {
		if tpl == nil {
			return
		}
		sanitizeTemplateMetadata(schema.EnsureMap(tpl, "metadata"), false, true, false, true, true, overrideExecStr, false)
		rawDur := opts.RawDurationSec
		if dlRawDur != nil {
			rawDur = *dlRawDur
		}
		compDur := opts.CompressedDurationSec
		if dlCompDur != nil {
			compDur = *dlCompDur
		}
		patchPodSpec(schema.EnsureMap(tpl, "spec"), &rawDur, &compDur)
	}

	patchRayClusterSpec := func(rcs map[string]any) int {
		added := 0
		if headGrp := schema.AsMap(rcs["headGroupSpec"]); headGrp != nil {
			patchPodTemplate(schema.EnsureMap(headGrp, "template"), "", nil, nil)
			added++
		}
		for _, wgItem := range schema.AsSlice(rcs["workerGroupSpecs"]) {
			wg := schema.AsMap(wgItem)
			if wg == nil {
				continue
			}
			wgRep := 1
			if wg["replicas"] != nil {
				wgRep = max(0, schema.ParseIntOr(wg["replicas"], 1))
			}
			wgHosts := 1
			if wg["numOfHosts"] != nil {
				wgHosts = max(1, schema.ParseIntOr(wg["numOfHosts"], 1))
			}
			added += wgRep * wgHosts
			patchPodTemplate(schema.EnsureMap(wg, "template"), "", nil, nil)
		}
		return added
	}

	totalPods := 0
	explicitZeroReplicas := false

	switch kind {
	case "JobSet":
		spec["suspend"] = true
		delete(spec, "ttlSecondsAfterFinished")
		if sched := schema.AsMap(spec["scheduling"]); sched != nil {
			for _, srj := range schema.AsSlice(sched["replicatedJobs"]) {
				if srjMap := schema.AsMap(srj); srjMap != nil {
					if jobMap := schema.AsMap(srjMap["job"]); jobMap != nil {
						delete(jobMap, "resourceClaims")
					}
				}
			}
		}
		maxJSRawDur := opts.RawDurationSec
		maxJSCompDur := opts.CompressedDurationSec
		rjs := schema.AsSlice(spec["replicatedJobs"])
		if len(rjs) > 0 {
			explicitZeroReplicas = true
		}
		for _, rjItem := range rjs {
			rj := schema.AsMap(rjItem)
			if rj == nil {
				continue
			}
			replicas := 1
			if rj["replicas"] != nil {
				replicas = max(0, schema.ParseIntOr(rj["replicas"], 1))
			}
			jobTpl := schema.EnsureMap(rj, "template")
			if jRawMeta := schema.AsMap(jobTpl["metadata"]); jRawMeta != nil {
				sanitizeTemplateMetadata(jRawMeta, true, true, false, false, false, "", false)
				jobTpl["metadata"] = jRawMeta
			}
			jobTplSpec := schema.EnsureMap(jobTpl, "spec")
			delete(jobTplSpec, "ttlSecondsAfterFinished")
			parallelism, _, rjExecStr, rjRawDur, rjCompDur, rjPodRawDur, rjPodCompDur := computeWaveTiming(jobTplSpec)
			if replicas > 0 && parallelism > 0 {
				explicitZeroReplicas = false
			}
			if rjRawDur > maxJSRawDur {
				maxJSRawDur = rjRawDur
			}
			if rjCompDur > maxJSCompDur {
				maxJSCompDur = rjCompDur
			}
			ScaleActiveDeadlineSeconds(jobTplSpec, effSpeedup, &rjRawDur, &rjCompDur)
			totalPods += replicas * parallelism
			patchPodTemplate(schema.EnsureMap(jobTplSpec, "template"), rjExecStr, &rjPodRawDur, &rjPodCompDur)
		}
		ScaleActiveDeadlineSeconds(spec, effSpeedup, &maxJSRawDur, &maxJSCompDur)

	case "Job":
		spec["suspend"] = true
		delete(spec, "selector")
		delete(spec, "manualSelector")
		delete(spec, "ttlSecondsAfterFinished")
		if sched := schema.AsMap(spec["scheduling"]); sched != nil {
			delete(sched, "resourceClaims")
		}
		parallelism, waves, jobExecStr, jobRawDur, jobCompDur, podRawDur, podCompDur := computeWaveTiming(spec)
		if parallelism == 0 {
			explicitZeroReplicas = true
		}
		if waves > 1 && opts.ScaleByWaves {
			ann["kueue-optimizer.gke.io/pod-execution-time-seconds"] = jobExecStr
			ann["kueue-optimizer.gke.io/pod-waves"] = strconv.Itoa(waves)
		}
		ScaleActiveDeadlineSeconds(spec, effSpeedup, &jobRawDur, &jobCompDur)
		totalPods += parallelism
		patchPodTemplate(schema.EnsureMap(spec, "template"), jobExecStr, &podRawDur, &podCompDur)

	case "Deployment":
		replicas := 1
		if spec["replicas"] != nil {
			replicas = max(0, schema.ParseIntOr(spec["replicas"], 1))
		}
		spec["replicas"] = int64(replicas)
		paused, _ := schema.AsBool(spec["paused"])
		spec["paused"] = paused
		totalPods += replicas
		tpl := schema.EnsureMap(spec, "template")
		sanitizeTemplateMetadata(schema.EnsureMap(tpl, "metadata"), false, false, true, true, true, "", true)
		tplSpec := schema.EnsureMap(tpl, "spec")
		patchPodSpec(tplSpec, nil, nil)
		tplSpec["restartPolicy"] = "Always"

	case "LeaderWorkerSet":
		replicas := 1
		if spec["replicas"] != nil {
			replicas = max(0, schema.ParseIntOr(spec["replicas"], 1))
		}
		if replicas == 0 {
			explicitZeroReplicas = true
		}
		lwt := schema.EnsureMap(spec, "leaderWorkerTemplate")
		size := max(1, schema.ParseIntOr(lwt["size"], 1))
		totalPods += replicas * size
		if lt := schema.AsMap(lwt["leaderTemplate"]); lt != nil {
			patchPodTemplate(lt, "", nil, nil)
		}
		if wt := schema.AsMap(lwt["workerTemplate"]); wt != nil {
			patchPodTemplate(wt, "", nil, nil)
		}

	case "RayJob":
		spec["suspend"] = true
		delete(spec, "ttlSecondsAfterFinished")
		rawD := opts.RawDurationSec
		compD := opts.CompressedDurationSec
		ScaleActiveDeadlineSeconds(spec, effSpeedup, &rawD, &compD)
		rcsPods := 0
		if rcs := schema.AsMap(spec["rayClusterSpec"]); rcs != nil {
			rcsPods = patchRayClusterSpec(rcs)
		}
		totalPods += rcsPods
		subMode := strings.TrimSpace(schema.FormatScalar(spec["submissionMode"]))
		if subTpl := schema.AsMap(spec["submitterPodTemplate"]); len(subTpl) > 0 && (subMode == "" || subMode == "K8sJobMode" || rcsPods == 0) {
			patchPodTemplate(subTpl, "", nil, nil)
			totalPods++
		}

	case "RayCluster":
		spec["suspend"] = true
		totalPods += patchRayClusterSpec(spec)

	case "Pod":
		totalPods++
		for rLbl := range schema.ReservedPodLabels {
			if !standalonePodKeepLabels[rLbl] {
				delete(labels, rLbl)
			}
		}
		delete(labels, "kueue-optimizer.gke.io/initial-pod")
		meta["labels"] = labels
		delete(spec, "nodeName")
		rawD := opts.RawDurationSec
		compD := opts.CompressedDurationSec
		patchPodSpec(spec, &rawD, &compD)
	}

	if kind == "Deployment" || explicitZeroReplicas {
		return obj, totalPods
	}
	return obj, max(1, totalPods)
}
