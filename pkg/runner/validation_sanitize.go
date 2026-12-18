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
			parallelism = max(0, asInt(rawP, 1))
		}
	}
	hasCompletions := jobSpec != nil && jobSpec["completions"] != nil
	completions = parallelism
	if hasCompletions {
		completions = max(0, asInt(jobSpec["completions"], 1))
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
	rawObj map[string]any,
	opts SanitizeWorkflowOptions,
) (map[string]any, int) {
	effSpeedup := max(1e-6, opts.Speedup)
	if opts.Speedup == 0 {
		effSpeedup = 1.0
	}
	minPodDur := opts.MinPodDurationSec
	if minPodDur <= 0 {
		minPodDur = 0.05
	}

	obj := deepCopyMap(rawObj)
	delete(obj, "status")
	kind := asString(obj["kind"])
	origManagedBy := asString(asMap(obj["spec"])["managedBy"])

	meta := cleanMetadata(asMap(obj["metadata"]), true, false)
	if opts.OverrideNamespace != "" && asString(meta["namespace"]) != "" {
		meta["namespace"] = opts.OverrideNamespace
	}
	ann := copyStringAnyMap(asMap(meta["annotations"]))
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
	normalizeWorkflowName(meta, ann, maxWorkflowNameLen(obj, kind))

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
	topNeverReady := strings.ToLower(asString(ann["kueue-optimizer.gke.io/pod-never-ready"])) == "true"

	labels := copyStringAnyMap(asMap(meta["labels"]))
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
	obj["metadata"] = meta

	if opts.TranslateUnsupportedCRDs && (kind == "LeaderWorkerSet" || kind == "RayJob" || kind == "RayCluster") {
		pauseImg := opts.PauseImageOverride
		if pauseImg == "" {
			pauseImg = schema.DefaultPauseImage
		}
		obj = TranslateUnsupportedWorkflowToJobSet(obj, kind, pauseImg, opts.PreserveMultiKueue, opts.LocalQueueName, true)
		kind = "JobSet"
		meta = asMap(obj["metadata"])
		ann = asMap(meta["annotations"])
		labels = asMap(meta["labels"])
	}

	spec := ensureMap(obj, "spec")
	if !opts.PreserveMultiKueue && (asString(spec["managedBy"]) == MultiKueueControllerName || origManagedBy == MultiKueueControllerName) {
		delete(spec, "managedBy")
		ann["kueue-optimizer.gke.io/stripped-managed-by"] = MultiKueueControllerName
	}

	patchPodSpec := func(podSpec map[string]any, dlRawDur, dlCompDur *float64) {
		if podSpec == nil {
			return
		}
		ScaleActiveDeadlineSeconds(podSpec, effSpeedup, dlRawDur, dlCompDur)
		if kind == "Job" || kind == "JobSet" {
			rp := asString(podSpec["restartPolicy"])
			if rp != "Never" && rp != "OnFailure" {
				podSpec["restartPolicy"] = "Never"
			}
		} else {
			if _, ok := podSpec["restartPolicy"]; !ok {
				podSpec["restartPolicy"] = "Never"
			}
		}
		schedName := strings.TrimSpace(asString(podSpec["schedulerName"]))
		if schedName != "" && schedName != "default-scheduler" {
			delete(podSpec, "schedulerName")
		}
		if asString(podSpec["priorityClassName"]) != "" {
			delete(podSpec, "priority")
		}
		if gates := asSlice(podSpec["schedulingGates"]); gates != nil {
			var kept []any
			for _, g := range gates {
				gm := asMap(g)
				if gm != nil && asString(gm["name"]) == "kueue.x-k8s.io/topology" {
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
		if overheadBlk := asMap(podSpec["overhead"]); len(overheadBlk) > 0 && asString(podSpec["runtimeClassName"]) == "" {
			podSpec["runtimeClassName"] = overheadRuntimeClassName(overheadBlk)
		}
		tolerations := append([]any(nil), asSlice(podSpec["tolerations"])...)
		hasKWOKTol := false
		for _, t := range tolerations {
			if tm := asMap(t); tm != nil && asString(tm["key"]) == "kwok.x-k8s.io/node" {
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
			for _, cItem := range asSlice(podSpec[cListKey]) {
				c := asMap(cItem)
				if c == nil {
					continue
				}
				if opts.PauseImageOverride != "" {
					c["image"] = opts.PauseImageOverride
				} else if asString(c["image"]) == "" {
					c["image"] = schema.DefaultPauseImage
				}
				resBlk := asMap(c["resources"])
				if resBlk == nil {
					continue
				}
				reqsBlk := asMap(resBlk["requests"])
				if reqsBlk == nil {
					continue
				}
				for rk, rv := range reqsBlk {
					if rk != "cpu" && rk != "memory" && rk != "ephemeral-storage" && rk != "pods" &&
						(strings.Contains(rk, "/") || strings.HasPrefix(rk, "hugepages-")) {
						limsVal, hasLims := resBlk["limits"]
						var limsBlk map[string]any
						if !hasLims || limsVal == nil {
							limsBlk = map[string]any{}
							resBlk["limits"] = limsBlk
						} else {
							limsBlk = asMap(limsVal)
						}
						if limsBlk != nil {
							if _, exists := limsBlk[rk]; !exists {
								limsBlk[rk] = rv
							}
						}
					}
				}
			}
		}
	}

	stripTemplateMetadata := func(rawMeta map[string]any, cleanServerFields, stripNonDep, promoteKueueLabels bool) (map[string]any, map[string]any, map[string]any) {
		tMeta := rawMeta
		if cleanServerFields {
			tMeta = cleanMetadata(rawMeta, true, false)
		}
		tAnn := copyStringAnyMap(asMap(tMeta["annotations"]))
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
		tLabels := copyStringAnyMap(asMap(tMeta["labels"]))
		if !opts.PreserveMultiKueue {
			for _, mkKey := range MultiKueueWorkloadMetaKeys {
				delete(tAnn, mkKey)
				delete(tLabels, mkKey)
			}
		}
		if promoteKueueLabels {
			for _, kLbl := range []string{"kueue.x-k8s.io/queue-name", "kueue.x-k8s.io/priority-class"} {
				if strings.TrimSpace(asString(labels[kLbl])) == "" {
					promoted := strings.TrimSpace(asString(tLabels[kLbl]))
					if promoted == "" {
						promoted = strings.TrimSpace(asString(tAnn[kLbl]))
					}
					if promoted == "" {
						promoted = strings.TrimSpace(asString(ann[kLbl]))
					}
					if promoted != "" {
						labels[kLbl] = promoted
						meta["labels"] = labels
					}
				}
			}
		}
		for rLbl := range schema.ReservedPodLabels {
			delete(tLabels, rLbl)
		}
		delete(tLabels, "kueue-optimizer.gke.io/initial-pod")
		return tMeta, tAnn, tLabels
	}

	finalizeTemplateMetadata := func(tMeta, tAnn, tLabels map[string]any, keepEmptyAnnotations bool) {
		if len(tAnn) > 0 || keepEmptyAnnotations {
			tMeta["annotations"] = tAnn
		} else {
			delete(tMeta, "annotations")
		}
		if len(tLabels) > 0 {
			tMeta["labels"] = tLabels
		} else {
			delete(tMeta, "labels")
		}
	}

	applyPodTimingAnnotations := func(tAnn map[string]any) {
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
		tMeta, tAnn, tLabels := stripTemplateMetadata(ensureMap(tpl, "metadata"), false, true, false)
		if overrideExecStr != "" {
			tAnn["kueue-optimizer.gke.io/pod-execution-time-seconds"] = overrideExecStr
		} else {
			tAnn["kueue-optimizer.gke.io/pod-execution-time-seconds"] = opts.ExecStr
		}
		applyPodTimingAnnotations(tAnn)
		finalizeTemplateMetadata(tMeta, tAnn, tLabels, true)
		rawDur := opts.RawDurationSec
		if dlRawDur != nil {
			rawDur = *dlRawDur
		}
		compDur := opts.CompressedDurationSec
		if dlCompDur != nil {
			compDur = *dlCompDur
		}
		patchPodSpec(ensureMap(tpl, "spec"), &rawDur, &compDur)
	}

	patchRayClusterSpec := func(rcs map[string]any) int {
		added := 0
		if headGrp := asMap(rcs["headGroupSpec"]); headGrp != nil {
			patchPodTemplate(ensureMap(headGrp, "template"), "", nil, nil)
			added++
		}
		for _, wgItem := range asSlice(rcs["workerGroupSpecs"]) {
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
			added += wgRep * wgHosts
			patchPodTemplate(ensureMap(wg, "template"), "", nil, nil)
		}
		return added
	}

	totalPods := 0
	explicitZeroReplicas := false

	switch kind {
	case "JobSet":
		spec["suspend"] = true
		delete(spec, "ttlSecondsAfterFinished")
		maxJSRawDur := opts.RawDurationSec
		maxJSCompDur := opts.CompressedDurationSec
		rjs := asSlice(spec["replicatedJobs"])
		if len(rjs) > 0 {
			explicitZeroReplicas = true
		}
		for _, rjItem := range rjs {
			rj := asMap(rjItem)
			if rj == nil {
				continue
			}
			replicas := 1
			if rj["replicas"] != nil {
				replicas = max(0, asInt(rj["replicas"], 1))
			}
			jobTpl := ensureMap(rj, "template")
			if jRawMeta := asMap(jobTpl["metadata"]); jRawMeta != nil {
				jMeta, jAnn, jLabels := stripTemplateMetadata(jRawMeta, true, true, false)
				finalizeTemplateMetadata(jMeta, jAnn, jLabels, false)
				jobTpl["metadata"] = jMeta
			}
			jobTplSpec := ensureMap(jobTpl, "spec")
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
			patchPodTemplate(ensureMap(jobTplSpec, "template"), rjExecStr, &rjPodRawDur, &rjPodCompDur)
		}
		ScaleActiveDeadlineSeconds(spec, effSpeedup, &maxJSRawDur, &maxJSCompDur)

	case "Job":
		spec["suspend"] = true
		delete(spec, "selector")
		delete(spec, "manualSelector")
		delete(spec, "ttlSecondsAfterFinished")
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
		patchPodTemplate(ensureMap(spec, "template"), jobExecStr, &podRawDur, &podCompDur)

	case "Deployment":
		replicas := 1
		if spec["replicas"] != nil {
			replicas = max(0, asInt(spec["replicas"], 1))
		}
		spec["replicas"] = replicas
		spec["paused"] = asBool(spec["paused"])
		totalPods += replicas
		tpl := ensureMap(spec, "template")
		tMeta, tAnn, tLabels := stripTemplateMetadata(ensureMap(tpl, "metadata"), false, false, true)
		delete(tAnn, "kueue-optimizer.gke.io/pod-execution-time-seconds")
		tAnn["kueue-optimizer.gke.io/long-running-pod"] = "true"
		tAnn["kueue-optimizer.gke.io/infinite-duration"] = "true"
		if depAppliedName := asString(meta["name"]); depAppliedName != "" {
			tAnn["kueue-optimizer.gke.io/deployment-name"] = depAppliedName
		}
		applyPodTimingAnnotations(tAnn)
		finalizeTemplateMetadata(tMeta, tAnn, tLabels, true)
		tplSpec := ensureMap(tpl, "spec")
		patchPodSpec(tplSpec, nil, nil)
		tplSpec["restartPolicy"] = "Always"

	case "LeaderWorkerSet":
		replicas := 1
		if spec["replicas"] != nil {
			replicas = max(0, asInt(spec["replicas"], 1))
		}
		if replicas == 0 {
			explicitZeroReplicas = true
		}
		lwt := ensureMap(spec, "leaderWorkerTemplate")
		size := max(1, asInt(lwt["size"], 1))
		totalPods += replicas * size
		if lt := asMap(lwt["leaderTemplate"]); lt != nil {
			patchPodTemplate(lt, "", nil, nil)
		}
		if wt := asMap(lwt["workerTemplate"]); wt != nil {
			patchPodTemplate(wt, "", nil, nil)
		}

	case "RayJob":
		spec["suspend"] = true
		delete(spec, "ttlSecondsAfterFinished")
		rawD := opts.RawDurationSec
		compD := opts.CompressedDurationSec
		ScaleActiveDeadlineSeconds(spec, effSpeedup, &rawD, &compD)
		rcsPods := 0
		if rcs := asMap(spec["rayClusterSpec"]); rcs != nil {
			rcsPods = patchRayClusterSpec(rcs)
		}
		totalPods += rcsPods
		subMode := strings.TrimSpace(asString(spec["submissionMode"]))
		if subTpl := asMap(spec["submitterPodTemplate"]); len(subTpl) > 0 && (subMode == "" || subMode == "K8sJobMode" || rcsPods == 0) {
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
