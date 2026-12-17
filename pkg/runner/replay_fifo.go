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
	"context"
	"fmt"
	"math"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// CreationBatchPlan describes how to submit one due batch of workflows while preserving FIFO creationTimestamp order.
type CreationBatchPlan struct {
	CreateNow      []ScheduledWorkflow
	Deferred       []ScheduledWorkflow // later creation-epoch tiers; re-queue them unchanged
	MaxWorkers     int                 // 1 = sequential creation to keep order without spacing
	WaitNextSecond bool                // hold further creations until the next wall-clock second
}

// PlanCreationBatch decides how to create a due batch while preserving exact creationTime FIFO order.
//
// Kubernetes creationTimestamps have 1-second resolution, so a small batch (<= 24 workflows) spanning
// 2..12 distinct creation epochs is spaced one epoch tier per wall-clock second: only the earliest tier
// is created now. When remaining run time is too short to afford that spacing the batch is created
// sequentially, and a single-epoch or large batch is created in parallel.
func PlanCreationBatch(dueBatch []ScheduledWorkflow, maxRunSeconds *float64, elapsedWallSec float64) CreationBatchPlan {
	sorted := make([]ScheduledWorkflow, len(dueBatch))
	copy(sorted, dueBatch)
	sort.Slice(sorted, func(i, j int) bool {
		ti := roundTo(sorted[i].TargetWallOffsetSec, 6)
		tj := roundTo(sorted[j].TargetWallOffsetSec, 6)
		if ti != tj {
			return ti < tj
		}
		if sorted[i].CreationEpoch != sorted[j].CreationEpoch {
			return sorted[i].CreationEpoch < sorted[j].CreationEpoch
		}
		return sorted[i].Seq < sorted[j].Seq
	})

	groups := splitCreationTiers(sorted)
	numTiers := len(groups)
	hasWallCap := maxRunSeconds != nil && *maxRunSeconds > 0
	var remainingRunSec *float64
	if hasWallCap {
		rem := math.Max(0.0, *maxRunSeconds-math.Max(0.0, elapsedWallSec))
		remainingRunSec = &rem
	}
	canSpaceFIFO := numTiers > 1 && numTiers <= 12 && len(sorted) <= 24 &&
		(remainingRunSec == nil || *remainingRunSec >= float64(numTiers)*2.5)
	if canSpaceFIFO {
		firstGrp := groups[0]
		var deferred []ScheduledWorkflow
		for _, grp := range groups[1:] {
			deferred = append(deferred, grp...)
		}
		maxW := min(24, max(1, len(firstGrp)))
		return CreationBatchPlan{
			CreateNow:      firstGrp,
			Deferred:       deferred,
			MaxWorkers:     maxW,
			WaitNextSecond: len(deferred) > 0,
		}
	}
	if numTiers > 1 && len(sorted) <= 24 {
		return CreationBatchPlan{
			CreateNow:      sorted,
			MaxWorkers:     1,
			WaitNextSecond: false,
		}
	}
	return CreationBatchPlan{
		CreateNow:      sorted,
		MaxWorkers:     24,
		WaitNextSecond: false,
	}
}

// SecondsUntilNextCreationSecond returns wall seconds to wait so the next created object gets a strictly later RFC3339 second.
func SecondsUntilNextCreationSecond(now time.Time) float64 {
	frac := float64(now.Nanosecond()) / 1e9
	return math.Max(0.05, 1.02-frac)
}

// splitCreationTiers groups workflows sharing creationEpoch within 1ms (anchored on each tier head).
func splitCreationTiers(cluster []ScheduledWorkflow) [][]ScheduledWorkflow {
	ordered := make([]ScheduledWorkflow, len(cluster))
	copy(ordered, cluster)
	sort.Slice(ordered, func(i, j int) bool {
		if ordered[i].CreationEpoch != ordered[j].CreationEpoch {
			return ordered[i].CreationEpoch < ordered[j].CreationEpoch
		}
		return ordered[i].Seq < ordered[j].Seq
	})
	var tiers [][]ScheduledWorkflow
	for _, item := range ordered {
		if len(tiers) == 0 || math.Abs(item.CreationEpoch-tiers[len(tiers)-1][0].CreationEpoch) > 1e-3 {
			tiers = append(tiers, []ScheduledWorkflow{item})
		} else {
			tiers[len(tiers)-1] = append(tiers[len(tiers)-1], item)
		}
	}
	return tiers
}

// clusterByTargetWallOffset partitions due creates into same-target clusters anchored on each cluster's
// head (<= 1us tolerance, matching the 6-decimal sort key, avoiding single-linkage chaining).
func clusterByTargetWallOffset(dueBatch []ScheduledWorkflow) [][]ScheduledWorkflow {
	ordered := make([]ScheduledWorkflow, len(dueBatch))
	copy(ordered, dueBatch)
	sort.Slice(ordered, func(i, j int) bool {
		ti := roundTo(ordered[i].TargetWallOffsetSec, 6)
		tj := roundTo(ordered[j].TargetWallOffsetSec, 6)
		if ti != tj {
			return ti < tj
		}
		if ordered[i].CreationEpoch != ordered[j].CreationEpoch {
			return ordered[i].CreationEpoch < ordered[j].CreationEpoch
		}
		return ordered[i].Seq < ordered[j].Seq
	})
	var clusters [][]ScheduledWorkflow
	for _, x := range ordered {
		if len(clusters) == 0 || math.Abs(x.TargetWallOffsetSec-clusters[len(clusters)-1][0].TargetWallOffsetSec) > 1e-6 {
			clusters = append(clusters, []ScheduledWorkflow{x})
		} else {
			clusters[len(clusters)-1] = append(clusters[len(clusters)-1], x)
		}
	}
	return clusters
}

var fiveHexSuffixRE = regexp.MustCompile(`^[0-9a-f]{5}$`)

func matchesPrefixPlus5Hex(wlName, base string) bool {
	if !strings.HasPrefix(wlName, base+"-") {
		return false
	}
	suffix := wlName[len(base)+1:]
	return len(suffix) == 5 && fiveHexSuffixRE.MatchString(suffix)
}

// WorkloadNameMatchesOwner reports whether Kueue Workload name wlName matches owner (kind, ownerName).
//
// Requires Kueue's exact 5-character lowercase hex hash suffix (`-[0-9a-f]{5}`) after the owner prefix
// (including the 57-character truncation branch for long names) so sibling workflows sharing a
// hyphenated prefix (e.g., `train` vs. `train-eval`) never collide.
func WorkloadNameMatchesOwner(wlName, kind, ownerName string) bool {
	if wlName == "" || ownerName == "" {
		return false
	}
	if wlName == ownerName {
		return true
	}
	var prefixes []string
	switch kind {
	case "JobSet":
		prefixes = []string{"jobset"}
	case "Job":
		prefixes = []string{"job"}
	case "Pod", "PodGroup":
		prefixes = []string{"pod"}
	case "LeaderWorkerSet":
		prefixes = []string{"leaderworkerset", "lws"}
	case "RayJob":
		prefixes = []string{"rayjob"}
	case "RayCluster":
		prefixes = []string{"raycluster"}
	default:
		if kind != "" {
			prefixes = []string{strings.ToLower(kind)}
		}
	}
	for _, pref := range prefixes {
		base := pref + "-" + ownerName
		if wlName == base {
			return true
		}
		if len(base) <= 57 {
			if matchesPrefixPlus5Hex(wlName, base) {
				return true
			}
		} else {
			trunc := base[:57]
			if matchesPrefixPlus5Hex(wlName, trunc) {
				return true
			}
			truncStripped := strings.TrimRight(trunc, "-")
			if truncStripped != "" && truncStripped != trunc && matchesPrefixPlus5Hex(wlName, truncStripped) {
				return true
			}
		}
	}
	return false
}

// ComputeT0AdmissionAgeOffsets resolves non-negative admission seniority age offsets for a batch of t0 workloads.
//
// When every workload lacks an explicit age (all <= 0), falls back to decreasing trace-order offsets so earlier
// workloads remain strictly senior. When at least one workload has a positive age, zero-age workloads stay at 0.0
// so they never overtake explicitly older workloads.
func ComputeT0AdmissionAgeOffsets(rawAges []float64) []float64 {
	cleaned := make([]float64, len(rawAges))
	anyPos := false
	for i, a := range rawAges {
		if a > 0 {
			cleaned[i] = a
			anyPos = true
		}
	}
	if len(cleaned) > 1 && !anyPos {
		for i := range cleaned {
			cleaned[i] = float64(len(cleaned) - i)
		}
	}
	return cleaned
}

// ExtractNodeAlloc extracts positive non-ephemeral allocatable/capacity quantities from a Node manifest.
func ExtractNodeAlloc(nodeDoc map[string]any) map[string]float64 {
	if nodeDoc == nil {
		return nil
	}
	stBlk := asMap(nodeDoc["status"])
	if stBlk == nil {
		return nil
	}
	allocBlk := asMap(stBlk["allocatable"])
	if len(allocBlk) == 0 {
		allocBlk = asMap(stBlk["capacity"])
	}
	if len(allocBlk) == 0 {
		return nil
	}
	out := make(map[string]float64, len(allocBlk))
	for rk, rv := range allocBlk {
		if rk == "ephemeral-storage" {
			continue
		}
		if val := schema.ParseK8sQuantity(rv, rk); val > 0 {
			out[rk] = val
		}
	}
	return out
}

// ExtractCQFlavorsAndCohort extracts the cohort name and referenced flavor names from a ClusterQueue doc.
func ExtractCQFlavorsAndCohort(cqDoc map[string]any) (string, map[string]bool) {
	flavors := make(map[string]bool)
	if cqDoc == nil {
		return "", flavors
	}
	spec := asMap(cqDoc["spec"])
	if spec == nil {
		return "", flavors
	}
	cohort := strings.TrimSpace(asString(spec["cohortName"]))
	if cohort == "" {
		cohort = strings.TrimSpace(asString(spec["cohort"]))
	}
	for _, rgRaw := range asSlice(spec["resourceGroups"]) {
		rg := asMap(rgRaw)
		if rg == nil {
			continue
		}
		for _, flvRaw := range asSlice(rg["flavors"]) {
			flv := asMap(flvRaw)
			if flv == nil {
				continue
			}
			if fn := asString(flv["name"]); fn != "" {
				flavors[fn] = true
			}
		}
	}
	return cohort, flavors
}

// CheckedAPIRequest executes an API request against client and returns an error on unexpected non-2xx responses.
func CheckedAPIRequest(
	ctx context.Context,
	client *k8sclient.ChamberClient,
	method, path string,
	body any,
	contentType string,
	ignoreNotFound bool,
	reqContext string,
) (int, []byte, error) {
	if client == nil {
		return 0, nil, fmt.Errorf("%s: chamber client is nil", reqContext)
	}
	status, rawResp, err := client.APIRequest(ctx, method, path, body, contentType, k8sclient.DefaultRequestOptions())
	if err != nil {
		if ignoreNotFound && (status == 404 || k8sclient.IsStatusNotFound(err)) {
			return 404, rawResp, nil
		}
		if reqContext != "" {
			return status, rawResp, fmt.Errorf("%s: %w", reqContext, err)
		}
		return status, rawResp, err
	}
	if (status >= 200 && status < 300) || (ignoreNotFound && status == 404) {
		return status, rawResp, nil
	}
	respTxt := strings.TrimSpace(string(rawResp))
	if len(respTxt) > 500 {
		respTxt = respTxt[:500]
	}
	prefix := ""
	if reqContext != "" {
		prefix = reqContext + ": "
	}
	return status, rawResp, fmt.Errorf("%s%s %s failed with HTTP %d: %s", prefix, method, path, status, respTxt)
}

func deleteRESTPath(apiVersion, kind, namespace, name string) (string, error) {
	return k8sclient.ResourceRESTPathWithDefaultNS(apiVersion, kind, namespace, name, "")
}

func shallowCopyWorkloadDoc(wlDoc map[string]any) map[string]any {
	if wlDoc == nil {
		return nil
	}
	out := make(map[string]any, len(wlDoc))
	for k, v := range wlDoc {
		out[k] = v
	}
	if st := asMap(out["status"]); st != nil {
		stCp := make(map[string]any, len(st))
		for k, v := range st {
			stCp[k] = v
		}
		if conds := asSlice(stCp["conditions"]); conds != nil {
			condsCp := make([]any, len(conds))
			for i, c := range conds {
				if cm := asMap(c); cm != nil {
					condsCp[i] = copyStringAnyMap(cm)
				} else {
					condsCp[i] = c
				}
			}
			stCp["conditions"] = condsCp
		}
		out["status"] = stCp
	}
	return out
}

func itemPodGroupName(item ScheduledWorkflow) string {
	if item.ObjectKind != "Pod" || item.Manifest == nil {
		return ""
	}
	meta := asMap(item.Manifest["metadata"])
	if meta == nil {
		return ""
	}
	if anns := asMap(meta["annotations"]); anns != nil {
		if val := strings.TrimSpace(asString(anns["kueue.x-k8s.io/pod-group-name"])); val != "" {
			return val
		}
	}
	if lbls := asMap(meta["labels"]); lbls != nil {
		return strings.TrimSpace(asString(lbls["kueue.x-k8s.io/pod-group-name"]))
	}
	return ""
}

func canReuseSnapRawWorkloads(snap chamber.ClusterStatusSnapshot) bool {
	if !snap.WorkloadsQueryOK {
		return false
	}
	if len(snap.RawWorkloads) > 0 {
		return true
	}
	return len(snap.PresentWorkloadKeys) == 0 &&
		len(snap.FinishedWorkloadKeys) == 0 &&
		len(snap.EvictedWorkloadKeys) == 0 &&
		snap.WorkloadsAdmitted == 0 &&
		snap.WorkloadsPending == 0 &&
		snap.WorkloadsFinished == 0 &&
		snap.WorkloadsEvicted == 0
}
