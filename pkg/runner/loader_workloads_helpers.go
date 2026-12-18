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
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"strings"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

type admittedInitialCandidate struct {
	Namespace                string
	OrigNamespace            string
	Kind                     string
	Name                     string
	LocalQueueName           string
	RawObj                   map[string]any
	ExecInfo                 *schema.WorkloadExecutionInfo
	PreemptItem              *ScheduledWorkflow
	PreemptSeqs              []int
	FromWorkflowsJSON        bool
	MemberObjs               []map[string]any
	FirstSeenEpoch           float64
	CreationEpoch            *float64
	DeletedEpoch             *float64
	DeletedTSStr             string
	IncarnationIndex         int
	ReadyReplicas            *int
	AssignedClusterName      string
	MultiKueueOrigin         string
	MultiKueueOriginUID      string
	PrebuiltWorkloadName     string
	ScrapedWorkloadName      string
	PreemptItemFromExecIndex bool
	NotAdmittedEpoch         *float64
	SplitLWSOwnerName        string
	SplitLWSReplicaIndex     int
	SplitLWSReplicaCount     int
}

func (c *admittedInitialCandidate) preemptSeqs() []int {
	if c == nil {
		return nil
	}
	if len(c.PreemptSeqs) > 0 {
		return c.PreemptSeqs
	}
	if c.PreemptItem != nil {
		return []int{c.PreemptItem.Seq}
	}
	return nil
}

type pendingNotAdmitted struct {
	EvEpoch       float64
	EvTSStr       string
	RawObj        map[string]any
	LQName        string
	CreationEpoch *float64
	TriggerReason string
	PGName        string
	Seq           int
}

type workflowIncarnation struct {
	IncID                int
	NS                   string
	OrigNS               string
	Kind                 string
	Name                 string
	ParentJS             string
	FirstSeenEpoch       float64
	FirstSeenState       string
	CreationEpoch        *float64
	RawObj               map[string]any
	LQName               string
	ScheduledItem        *ScheduledWorkflow
	PendingNotAdmitted   *pendingNotAdmitted
	DeletedEpoch         *float64
	DeletedTSStr         string
	MemberObjs           map[string]map[string]any
	ReadyReplicas        *int
	LastSpecDigest       string
	LastPreparedManifest map[string]any
	Updates              []ScheduledWorkflowUpdate
	AssignedClusterName  string
	MultiKueueOrigin     string
	MultiKueueOriginUID  string
	PrebuiltWorkloadName string
	ScrapedWorkloadName  string
	NotAdmittedEpoch     *float64
}

func extractMultiKueueWorkflowFields(pl, rawObj map[string]any) (assigned, origin, prebuilt, wlName, originUID string) {
	meta := asMap(rawObj["metadata"])
	lbls := asMap(meta["labels"])
	anns := asMap(meta["annotations"])
	assigned = strings.TrimSpace(asString(pl["assignedClusterName"]))
	origin = firstNonEmpty(
		strings.TrimSpace(asString(pl["multiKueueOrigin"])),
		strings.TrimSpace(asString(lbls["kueue.x-k8s.io/multikueue-origin"])),
		strings.TrimSpace(asString(anns["kueue.x-k8s.io/multikueue-origin"])),
	)
	prebuilt = firstNonEmpty(
		strings.TrimSpace(asString(pl["prebuiltWorkloadName"])),
		strings.TrimSpace(asString(lbls["kueue.x-k8s.io/prebuilt-workload-name"])),
		strings.TrimSpace(asString(anns["kueue.x-k8s.io/prebuilt-workload-name"])),
	)
	wlName = firstNonEmpty(
		strings.TrimSpace(asString(pl["workloadName"])),
		strings.TrimSpace(asString(anns["kueue.x-k8s.io/workload"])),
	)
	originUID = firstNonEmpty(
		strings.TrimSpace(asString(pl["multiKueueOriginUID"])),
		strings.TrimSpace(asString(lbls["kueue.x-k8s.io/multikueue-origin-uid"])),
		strings.TrimSpace(asString(anns["kueue.x-k8s.io/multikueue-origin-uid"])),
	)
	return
}

type buildScheduledWorkflowParams struct {
	RawObj                       map[string]any
	Kind                         string
	Name                         string
	Namespace                    string
	LocalQueueName               string
	WorkloadState                string
	TriggerReason                string
	EventTimestamp               string
	RawOffsetSec                 float64
	RawOffsetFromT0Sec           float64
	Seq                          int
	RawDurationSec               float64
	IndexedFromExecutionTime     bool
	CreationEpoch                float64
	IncarnationIndex             int
	HasExplicitPodExecAnnotation bool
	Speedup                      float64
	MinPodDurationSec            float64
	PauseImageOverride           string
	OverrideWorkloadNamespace    string
	PreserveMultiKueue           bool
	ScaleByWaves                 bool
	ExtraPodAnnotations          map[string]string
}

func buildScheduledWorkflowItem(p buildScheduledWorkflowParams) ScheduledWorkflow {
	compDur := max(p.MinPodDurationSec, p.RawDurationSec/p.Speedup)
	execStr := schema.FormatPodExecutionSeconds(compDur, p.MinPodDurationSec)
	manifest, podCnt := InjectPodExecutionTimeAndSanitizeWorkflow(p.RawObj, SanitizeWorkflowOptions{
		ExecStr:                  execStr,
		RawDurationSec:           p.RawDurationSec,
		CompressedDurationSec:    compDur,
		PauseImageOverride:       p.PauseImageOverride,
		OverrideNamespace:        p.OverrideWorkloadNamespace,
		ExtraPodAnnotations:      p.ExtraPodAnnotations,
		Speedup:                  p.Speedup,
		ScaleByWaves:             p.ScaleByWaves,
		MinPodDurationSec:        p.MinPodDurationSec,
		TranslateUnsupportedCRDs: true,
		PreserveMultiKueue:       p.PreserveMultiKueue,
		LocalQueueName:           p.LocalQueueName,
	})
	return ScheduledWorkflow{
		TargetWallOffsetSec:          p.RawOffsetSec / p.Speedup,
		Seq:                          p.Seq,
		RawOffsetSec:                 p.RawOffsetSec,
		RawOffsetFromT0Sec:           p.RawOffsetFromT0Sec,
		EventTimestamp:               p.EventTimestamp,
		ObjectKind:                   p.Kind,
		Name:                         p.Name,
		Namespace:                    p.Namespace,
		LocalQueueName:               p.LocalQueueName,
		WorkloadState:                p.WorkloadState,
		TriggerReason:                p.TriggerReason,
		ExecutionDurationSec:         p.RawDurationSec,
		CompressedDurationSec:        compDur,
		IndexedFromExecutionTime:     p.IndexedFromExecutionTime,
		PodCount:                     podCnt,
		Manifest:                     manifest,
		CreationEpoch:                p.CreationEpoch,
		IncarnationIndex:             p.IncarnationIndex,
		HasExplicitPodExecAnnotation: p.HasExplicitPodExecAnnotation,
	}
}

func sortScheduledWorkflows(items []ScheduledWorkflow) {
	sort.SliceStable(items, func(i, j int) bool {
		ri := roundTo(items[i].TargetWallOffsetSec, 6)
		rj := roundTo(items[j].TargetWallOffsetSec, 6)
		if ri != rj {
			return ri < rj
		}
		if items[i].CreationEpoch != items[j].CreationEpoch {
			return items[i].CreationEpoch < items[j].CreationEpoch
		}
		if items[i].RawOffsetFromT0Sec != items[j].RawOffsetFromT0Sec {
			return items[i].RawOffsetFromT0Sec < items[j].RawOffsetFromT0Sec
		}
		return items[i].Seq < items[j].Seq
	})
}

func isWorkerMultiKueueCopy(origin, prebuilt, originUID string, execInfo *schema.WorkloadExecutionInfo, isWorker bool) bool {
	if !isWorker {
		return false
	}
	if origin != "" || prebuilt != "" || originUID != "" {
		return true
	}
	if execInfo != nil && (execInfo.MultiKueueOrigin != "" || execInfo.PrebuiltWorkloadName != "" || execInfo.MultiKueueOriginUID != "") {
		return true
	}
	return false
}

func prepareDeploymentManifest(
	rawObj map[string]any,
	lqName, pauseImageOverride, overrideWorkloadNS string,
	speedup, minPodDurationSec float64,
	preserveMultiKueue bool,
) map[string]any {
	depDoc, _ := InjectPodExecutionTimeAndSanitizeWorkflow(rawObj, SanitizeWorkflowOptions{
		ExecStr:                  "1",
		RawDurationSec:           1.0,
		CompressedDurationSec:    1.0,
		PauseImageOverride:       pauseImageOverride,
		OverrideNamespace:        overrideWorkloadNS,
		Speedup:                  speedup,
		MinPodDurationSec:        minPodDurationSec,
		TranslateUnsupportedCRDs: true,
		PreserveMultiKueue:       preserveMultiKueue,
	})
	if lqName != "" {
		depMeta := ensureMap(depDoc, "metadata")
		depLabels := copyStringAnyMap(asMap(depMeta["labels"]))
		if asString(depLabels["kueue.x-k8s.io/queue-name"]) == "" {
			depLabels["kueue.x-k8s.io/queue-name"] = lqName
			depMeta["labels"] = depLabels
		}
	}
	return depDoc
}

func resolveWorkflowExecDuration(
	rawObj map[string]any,
	execIndex *schema.ExecutionTimeIndex,
	origNS, kind, name string,
	defaultExecSec float64,
	interruptedMult *float64,
	interruptedOverride *schema.InterruptedDurationOverride,
	creationEpoch *float64,
	incarnationIndex int,
	parentJobSetName, pgName string,
) (float64, bool, bool, error) {
	existingPodAnn, hasExplicit := schema.ExtractExistingPodExecSeconds(rawObj)
	fallbackDur := defaultExecSec
	if hasExplicit && existingPodAnn > 0 {
		fallbackDur = existingPodAnn
	}
	wfTrueDur, wfMult := schema.ExtractWorkflowTrueDurationAndMultiplier(rawObj)
	durOpts := &schema.ResolveDurationOptions{
		InterruptedDurationMultiplier: interruptedMult,
		InterruptedDurationOverride:   interruptedOverride,
		WorkflowTrueDurationSec:       wfTrueDur,
		WorkflowMissingMultiplier:     wfMult,
	}
	incIdx := incarnationIndex
	foundInIdx := false
	rawDur := fallbackDur
	if pgName != "" {
		d, found, err := execIndex.ResolveDurationSec(
			origNS, "PodGroup", pgName, fallbackDur,
			&schema.LookupOptions{CreationEpoch: creationEpoch, IncarnationIndex: &incIdx},
			durOpts,
		)
		if err != nil {
			return 0, false, false, err
		}
		rawDur = d
		foundInIdx = found
	}
	if !foundInIdx {
		d, found, err := execIndex.ResolveDurationSec(
			origNS, kind, name, fallbackDur,
			&schema.LookupOptions{ParentJobSetName: parentJobSetName, CreationEpoch: creationEpoch, IncarnationIndex: &incIdx},
			durOpts,
		)
		if err != nil {
			return 0, false, false, err
		}
		rawDur = d
		foundInIdx = found
	}
	return rawDur, foundInIdx, hasExplicit, nil
}

func defaultManifestGVKForKind(kind string) (string, string) {
	switch kind {
	case "JobSet", "LeaderWorkerSet", "RayJob", "RayCluster":
		return "jobset.x-k8s.io/v1alpha2", "JobSet"
	case "Job":
		return "batch/v1", "Job"
	case "Deployment":
		return "apps/v1", "Deployment"
	default:
		return "v1", "Pod"
	}
}

func extractDeploymentTemplateHash(manifest map[string]any) string {
	return asString(asMap(asMap(asMap(asMap(manifest["spec"])["template"])["metadata"])["annotations"])["kueue-optimizer.gke.io/template-hash"])
}

func deploymentSpecDigest(manifest map[string]any) (string, error) {
	meta := asMap(manifest["metadata"])
	labels := map[string]string{}
	for k, v := range asMap(meta["labels"]) {
		if k != "kueue-optimizer.gke.io/testrunner" {
			labels[k] = asString(v)
		}
	}
	anns := map[string]string{}
	for k, v := range asMap(meta["annotations"]) {
		if !strings.HasPrefix(k, "deployment.kubernetes.io/") &&
			k != "kueue-optimizer.gke.io/pod-execution-time-seconds" &&
			k != "kueue-optimizer.gke.io/real-duration-sec" &&
			k != "kueue-optimizer.gke.io/compressed-duration-sec" {
			anns[k] = asString(v)
		}
	}
	spec := asMap(manifest["spec"])
	if spec == nil {
		spec = map[string]any{}
	}
	raw, err := json.Marshal(map[string]any{
		"annotations": anns,
		"labels":      labels,
		"spec":        spec,
	})
	if err != nil {
		return "", fmt.Errorf("marshal deployment spec digest: %w", err)
	}
	return string(raw), nil
}

func classifyDeploymentSpecUpdate(prevManifest, newManifest map[string]any, explicitTypes any) []string {
	prevSpec := asMap(prevManifest["spec"])
	newSpec := asMap(newManifest["spec"])
	prevRep := 1
	if prevSpec != nil && prevSpec["replicas"] != nil {
		prevRep = asInt(prevSpec["replicas"], 1)
	}
	newRep := 1
	if newSpec != nil && newSpec["replicas"] != nil {
		newRep = asInt(newSpec["replicas"], 1)
	}
	prevPaused := asBool(prevSpec["paused"])
	newPaused := asBool(newSpec["paused"])
	normMap := func(v any) map[string]any {
		if m := asMap(v); m != nil {
			return m
		}
		return map[string]any{}
	}
	tplChanged := !reflect.DeepEqual(normMap(prevSpec["template"]), normMap(newSpec["template"]))
	stratChanged := !reflect.DeepEqual(normMap(prevSpec["strategy"]), normMap(newSpec["strategy"]))

	var inferred []string
	if newRep > prevRep {
		inferred = append(inferred, "ScaleUp")
	} else if newRep < prevRep {
		inferred = append(inferred, "ScaleDown")
	}
	if tplChanged {
		inferred = append(inferred, "Upgrade")
	}
	if !prevPaused && newPaused {
		inferred = append(inferred, "Paused")
	} else if prevPaused && !newPaused {
		inferred = append(inferred, "Resumed")
	}
	if stratChanged {
		inferred = append(inferred, "StrategyChange")
	}

	if expList := asSlice(explicitTypes); expList != nil {
		var clean []string
		seen := map[string]bool{}
		for _, x := range expList {
			s := asString(x)
			if s != "" && s != "StateTransition" && !seen[s] {
				clean = append(clean, s)
				seen[s] = true
			}
		}
		for _, inf := range inferred {
			if !seen[inf] {
				clean = append(clean, inf)
				seen[inf] = true
			}
		}
		if len(clean) > 0 {
			return clean
		}
	}
	if len(inferred) > 0 {
		return inferred
	}
	return []string{"SpecUpdate"}
}
