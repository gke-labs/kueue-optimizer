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

type exactShapeKey struct {
	Namespace string
	LQ        string
	Kind      string
	PodCount  int
	ShapeSig  string
}

type lqPodsKey struct {
	Namespace string
	LQ        string
	PodCount  int
}

func applyMissingDurationPolicy(
	scheduledWorkflows []ScheduledWorkflow,
	execIndex *schema.ExecutionTimeIndex,
	policy string,
	defaultExecSec float64,
	speedup float64,
	minPodDurationSec float64,
	interruptedMult *float64,
	interruptedOverride *schema.InterruptedDurationOverride,
	overrideWorkloadNS string,
) ([]string, int, error) {
	normPolicy := strings.ToLower(strings.TrimSpace(policy))
	if normPolicy == "" {
		normPolicy = "impute"
	}
	if normPolicy != "impute" && normPolicy != "fallback" && normPolicy != "error" {
		return nil, 0, fmt.Errorf(
			"Unsupported missing_duration_policy %q; expected one of: 'impute', 'fallback', 'error'.",
			policy,
		)
	}

	wfShapeSig := func(sw *ScheduledWorkflow) string {
		if sw.Manifest == nil || sw.Manifest.Object == nil {
			return ""
		}
		mKind := sw.Manifest.GetKind()
		if mKind == "" {
			mKind = sw.ObjectKind
		}
		groups := extractPodSetTemplatesFromInfos(schema.IterWorkflowPodTemplates(sw.Manifest.Object, mKind))
		tot := map[string]float64{}
		for _, grp := range groups {
			for rk, rv := range grp.Reqs {
				if rk != "pods" && rk != "ephemeral-storage" {
					tot[rk] = roundTo(tot[rk]+float64(grp.Count)*schema.ParseK8sQuantity(rv, rk), 6)
				}
			}
		}
		var parts []string
		for _, k := range schema.SortedKeys(tot) {
			if tot[k] > 0 {
				parts = append(parts, fmt.Sprintf("%s=%.6f", k, tot[k]))
			}
		}
		return strings.Join(parts, ",")
	}

	ensureAnnotations := func(owner map[string]any) map[string]any {
		meta := schema.EnsureMap(owner, "metadata")
		return schema.EnsureMap(meta, "annotations")
	}

	clampActiveDeadline := func(targetSpec map[string]any, compDurSec float64) {
		if targetSpec == nil {
			return
		}
		curDL, ok := schema.ParseInt(targetSpec["activeDeadlineSeconds"])
		if !ok || curDL <= 0 {
			return
		}
		minHealthy := int(math.Ceil(compDurSec-1e-9)) + 1
		if curDL < minHealthy {
			targetSpec["activeDeadlineSeconds"] = int64(minHealthy)
		}
	}

	var missingIndices []int
	for i := range scheduledWorkflows {
		sw := &scheduledWorkflows[i]
		if sw.ObjectKind != "Deployment" && !sw.IndexedFromExecutionTime && !sw.HasExplicitPodExecAnnotation {
			missingIndices = append(missingIndices, i)
		}
	}
	if len(missingIndices) == 0 {
		return nil, 0, nil
	}

	if normPolicy == "error" {
		limit := min(10, len(missingIndices))
		preview := make([]string, 0, limit)
		for _, idx := range missingIndices[:limit] {
			sw := &scheduledWorkflows[idx]
			preview = append(preview, fmt.Sprintf("%s/%s/%s", sw.Namespace, sw.ObjectKind, sw.Name))
		}
		more := ""
		if len(missingIndices) > 10 {
			more = fmt.Sprintf(" (+%d more)", len(missingIndices)-10)
		}
		return nil, 0, fmt.Errorf(
			"%d workflow(s) have no recorded execution duration in execution-time.json (missing_duration_policy='error'): %s%s.",
			len(missingIndices), strings.Join(preview, ", "), more,
		)
	}

	tierExact := map[exactShapeKey][]float64{}
	tierLQPods := map[lqPodsKey][]float64{}
	tierLQ := map[schema.NamespaceNameKey][]float64{}
	var globalDurs []float64
	seenSWExecKeys := map[schema.OwnerKindNameKey]bool{}
	seenSWCreationEpochs := map[schema.OwnerKindNameKey][]float64{}
	seenLWSIncarnations := map[OwnerKey]bool{}
	recordSeenSWExecKey := func(k schema.OwnerKindNameKey, creationEpoch float64) {
		seenSWExecKeys[k] = true
		seenSWCreationEpochs[k] = append(seenSWCreationEpochs[k], creationEpoch)
	}

	for i := range scheduledWorkflows {
		sw := &scheduledWorkflows[i]
		if sw.IndexedFromExecutionTime && sw.ExecutionDurationSec > 0 {
			ownerKey := schema.OwnerKindNameKey{Namespace: sw.Namespace, Kind: sw.ObjectKind, Name: sw.OwnerName()}
			// Expanded multi-replica LeaderWorkerSet items of the same incarnation share one
			// canonical execution-time entry; deduplicate per (Namespace, Kind, OwnerName, IncarnationIndex)
			// so replica count does not skew median imputation while distinct incarnations are preserved.
			if sw.CanonicalOwnerName != "" {
				lwsIncKey := OwnerKey{Namespace: sw.Namespace, Kind: sw.ObjectKind, Name: sw.OwnerName(), IncarnationIndex: sw.IncarnationIndex}
				if seenLWSIncarnations[lwsIncKey] {
					continue
				}
				seenLWSIncarnations[lwsIncKey] = true
			}
			sig := wfShapeSig(sw)
			ek := exactShapeKey{Namespace: sw.Namespace, LQ: sw.LocalQueueName, Kind: sw.ObjectKind, PodCount: sw.PodCount, ShapeSig: sig}
			tierExact[ek] = append(tierExact[ek], sw.ExecutionDurationSec)
			lpk := lqPodsKey{Namespace: sw.Namespace, LQ: sw.LocalQueueName, PodCount: sw.PodCount}
			tierLQPods[lpk] = append(tierLQPods[lpk], sw.ExecutionDurationSec)
			if sw.LocalQueueName != "" {
				lqk := schema.NamespaceNameKey{Namespace: sw.Namespace, Name: sw.LocalQueueName}
				tierLQ[lqk] = append(tierLQ[lqk], sw.ExecutionDurationSec)
			}
			globalDurs = append(globalDurs, sw.ExecutionDurationSec)
			recordSeenSWExecKey(ownerKey, sw.CreationEpoch)
			if sw.Name != sw.OwnerName() {
				recordSeenSWExecKey(schema.OwnerKindNameKey{Namespace: sw.Namespace, Kind: sw.ObjectKind, Name: sw.Name}, sw.CreationEpoch)
			}
			if sw.ObjectKind == "Pod" {
				if pgN := itemPodGroupName(*sw); pgN != "" {
					recordSeenSWExecKey(schema.OwnerKindNameKey{Namespace: sw.Namespace, Kind: "PodGroup", Name: pgN}, sw.CreationEpoch)
				}
			}
		}
	}

	scheduledLQKeys := map[schema.NamespaceNameKey]bool{}
	for k := range tierLQ {
		scheduledLQKeys[k] = true
	}

	if execIndex != nil {
		durOpts := &schema.ResolveDurationOptions{
			InterruptedDurationMultiplier: interruptedMult,
			InterruptedDurationOverride:   interruptedOverride,
		}
		for _, wInfo := range execIndex.AllWorkloads {
			if (wInfo.FullDurationSec != nil && *wInfo.FullDurationSec > 0) || len(wInfo.PartialDurationsSec) > 0 {
				wNS := wInfo.Namespace
				if overrideWorkloadNS != "" {
					wNS = overrideWorkloadNS
				}
				okKey := schema.OwnerKindNameKey{Namespace: wNS, Kind: wInfo.OwnerKind, Name: wInfo.OwnerName}
				alreadySeen := false
				if wInfo.CreationEpoch != nil && *wInfo.CreationEpoch > 0 {
					for _, swCE := range seenSWCreationEpochs[okKey] {
						if swCE <= 0 || math.Abs(swCE-*wInfo.CreationEpoch) <= 2.0 {
							alreadySeen = true
							break
						}
					}
				} else {
					alreadySeen = seenSWExecKeys[okKey]
				}
				if alreadySeen {
					continue
				}
				dVal, err := wInfo.ResolvedDurationSec(defaultExecSec, durOpts)
				if err != nil {
					dVal = 0
					for _, pd := range wInfo.PartialDurationsSec {
						if pd > dVal {
							dVal = pd
						}
					}
				}
				if dVal > 0 {
					lqk := schema.NamespaceNameKey{Namespace: wNS, Name: wInfo.LocalQueueName}
					if wInfo.LocalQueueName != "" && !scheduledLQKeys[lqk] {
						tierLQ[lqk] = append(tierLQ[lqk], dVal)
					}
					globalDurs = append(globalDurs, dVal)
				}
			}
		}
	}

	imputedCount := 0
	fallbackCount := 0
	effSpeedup := max(1e-6, speedup)

	for _, idx := range missingIndices {
		sw := &scheduledWorkflows[idx]
		var chosenDur float64
		if normPolicy == "impute" {
			sig := wfShapeSig(sw)
			cands := tierExact[exactShapeKey{Namespace: sw.Namespace, LQ: sw.LocalQueueName, Kind: sw.ObjectKind, PodCount: sw.PodCount, ShapeSig: sig}]
			if len(cands) == 0 {
				cands = tierLQPods[lqPodsKey{Namespace: sw.Namespace, LQ: sw.LocalQueueName, PodCount: sw.PodCount}]
			}
			if len(cands) == 0 && sw.LocalQueueName != "" {
				cands = tierLQ[schema.NamespaceNameKey{Namespace: sw.Namespace, Name: sw.LocalQueueName}]
			}
			if len(cands) == 0 {
				cands = globalDurs
			}
			if len(cands) > 0 {
				chosenDur = schema.ComputeMedian(cands)
			}
		}

		if chosenDur > 0 {
			imputedCount++
			sw.ExecutionDurationSec = chosenDur
			sw.CompressedDurationSec = max(minPodDurationSec, chosenDur/effSpeedup)
			newExecStr := schema.FormatPodExecutionSeconds(sw.CompressedDurationSec, minPodDurationSec)
			sw.Manifest = ensureUnstructuredObject(sw.Manifest)
			mKind := sw.Manifest.GetKind()
			if mKind == "" {
				mKind = sw.ObjectKind
			}
			mAnn := ensureAnnotations(sw.Manifest.Object)
			mAnn["kueue-optimizer.gke.io/real-duration-sec"] = fmt.Sprintf("%.2f", sw.ExecutionDurationSec)
			mAnn["kueue-optimizer.gke.io/compressed-duration-sec"] = fmt.Sprintf("%.3f", sw.CompressedDurationSec)
			mAnn["kueue-optimizer.gke.io/imputed-duration"] = "true"
			mSpec := schema.AsMap(sw.Manifest.Object["spec"])

			stampJobWaves := func(jobSpec map[string]any) (int, string, float64) {
				_, _, waves := jobParallelismAndWaves(jobSpec)
				perWaveComp := sw.CompressedDurationSec
				jobComp := sw.CompressedDurationSec
				perWaveStr := newExecStr
				if waves > 1 {
					perWaveComp = max(minPodDurationSec, sw.CompressedDurationSec/float64(waves))
					jobComp = max(sw.CompressedDurationSec, perWaveComp*float64(waves))
					perWaveStr = schema.FormatPodExecutionSeconds(perWaveComp, minPodDurationSec)
				}
				tplD := schema.EnsureMap(jobSpec, "template")
				tplAnn := ensureAnnotations(tplD)
				tplAnn["kueue-optimizer.gke.io/pod-execution-time-seconds"] = perWaveStr
				clampActiveDeadline(jobSpec, jobComp)
				if podSp := schema.AsMap(tplD["spec"]); podSp != nil {
					clampActiveDeadline(podSp, perWaveComp)
				}
				return waves, perWaveStr, jobComp
			}

			switch mKind {
			case "Job":
				if mSpec == nil {
					mAnn["kueue-optimizer.gke.io/pod-execution-time-seconds"] = newExecStr
				} else {
					waves, perWave, _ := stampJobWaves(mSpec)
					mAnn["kueue-optimizer.gke.io/pod-execution-time-seconds"] = perWave
					if waves > 1 {
						mAnn["kueue-optimizer.gke.io/pod-waves"] = strconv.Itoa(waves)
					}
				}
			case "JobSet":
				mAnn["kueue-optimizer.gke.io/pod-execution-time-seconds"] = newExecStr
				maxJSComp := sw.CompressedDurationSec
				for _, rj := range schema.SliceOfMaps(mSpec["replicatedJobs"]) {
					rjTpl := schema.EnsureMap(rj, "template")
					rjSpec := schema.EnsureMap(rjTpl, "spec")
					_, _, rjComp := stampJobWaves(rjSpec)
					if rjComp > maxJSComp {
						maxJSComp = rjComp
					}
				}
				clampActiveDeadline(mSpec, maxJSComp)
			default:
				mAnn["kueue-optimizer.gke.io/pod-execution-time-seconds"] = newExecStr
				clampActiveDeadline(mSpec, sw.CompressedDurationSec)
			}
		} else {
			fallbackCount++
		}
	}

	sampleLimit := min(5, len(missingIndices))
	sampleParts := make([]string, 0, sampleLimit)
	for _, idx := range missingIndices[:sampleLimit] {
		sw := &scheduledWorkflows[idx]
		sampleParts = append(sampleParts, fmt.Sprintf("%s/%s", sw.Namespace, sw.Name))
	}
	sampleNames := strings.Join(sampleParts, ", ")
	moreS := ""
	if len(missingIndices) > 5 {
		moreS = fmt.Sprintf(" (+%d more)", len(missingIndices)-5)
	}
	var warnings []string
	if imputedCount > 0 {
		warnings = append(warnings, fmt.Sprintf(
			"%d never-admitted/unindexed workflow(s) lacked execution-time.json entries and were imputed from peer median duration (%s%s).",
			imputedCount, sampleNames, moreS,
		))
	}
	if fallbackCount > 0 {
		warnings = append(warnings, fmt.Sprintf(
			"%d never-admitted/unindexed workflow(s) lacked execution-time.json entries and fell back to default_exec_sec=%gs (%s%s).",
			fallbackCount, defaultExecSec, sampleNames, moreS,
		))
	}
	return warnings, imputedCount, nil
}
