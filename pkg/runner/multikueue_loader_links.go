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
	"io"
	"math"
	"sort"
	"strings"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func isSyntheticT0WorkloadName(name string) bool {
	return strings.HasPrefix(name, "t0pg-")
}

func cqHasMultiKueueAdmissionCheck(cqDoc map[string]any, mkACNames map[string]bool) bool {
	spec := asMap(cqDoc["spec"])
	if spec == nil {
		return false
	}
	for _, rawName := range asSlice(spec["admissionChecks"]) {
		if mkACNames[asString(rawName)] {
			return true
		}
	}
	for _, key := range []string{"admissionChecksStrategy", "admissionCheckStrategy"} {
		if acs := asMap(spec[key]); acs != nil {
			for _, rawEntry := range asSlice(acs["admissionChecks"]) {
				if entry := asMap(rawEntry); entry != nil && mkACNames[asString(entry["name"])] {
					return true
				}
			}
		}
	}
	return false
}

func mergeChunkedIWLs(chunks []InitialWorkloadPodGroup) InitialWorkloadPodGroup {
	if len(chunks) == 1 {
		return chunks[0]
	}
	ordered := make([]InitialWorkloadPodGroup, len(chunks))
	copy(ordered, chunks)
	sort.Slice(ordered, func(i, j int) bool {
		return ordered[i].ChunkIndex < ordered[j].ChunkIndex
	})
	primary := ordered[0]
	var mergedPods []InitialPodSpec
	for _, c := range ordered {
		mergedPods = append(mergedPods, c.Pods...)
	}
	primary.Pods = mergedPods
	return primary
}

func appendUniqueIWL(bucket []InitialWorkloadPodGroup, iwl InitialWorkloadPodGroup) []InitialWorkloadPodGroup {
	for _, existing := range bucket {
		if existing.Namespace == iwl.Namespace && existing.WorkloadName == iwl.WorkloadName && existing.ChunkIndex == iwl.ChunkIndex {
			return bucket
		}
	}
	return append(bucket, iwl)
}

func matchInitialLinks(
	mgmtBundle *ScenarioBundle,
	workerBundles map[string]*ScenarioBundle,
	workerOrder []string,
	defaultOrigin string,
	errOut io.Writer,
) ([]MultiKueueInitialLink, map[string]map[[2]string]bool, []InitialWorkloadPodGroup) {
	type wlIdxKey struct {
		worker, ns, wl string
	}
	type ownerIdxKey struct {
		worker, ns, kind, name string
	}

	byWorkload := make(map[wlIdxKey][]InitialWorkloadPodGroup)
	byOriginUID := make(map[wlIdxKey][]InitialWorkloadPodGroup)
	byOwner := make(map[ownerIdxKey][]InitialWorkloadPodGroup)

	for _, wName := range workerOrder {
		for _, wIWL := range workerBundles[wName].InitialWorkloads {
			wlNameCand := wIWL.WorkloadName
			if isSyntheticT0WorkloadName(wlNameCand) {
				wlNameCand = ""
			}
			for _, cand := range []string{wIWL.PrebuiltWorkloadName, wIWL.ScrapedWorkloadName, wlNameCand} {
				if cand != "" {
					k := wlIdxKey{worker: wName, ns: wIWL.Namespace, wl: cand}
					byWorkload[k] = appendUniqueIWL(byWorkload[k], wIWL)
				}
			}
			if wIWL.MultiKueueOriginUID != "" {
				k := wlIdxKey{worker: wName, ns: wIWL.Namespace, wl: wIWL.MultiKueueOriginUID}
				byOriginUID[k] = appendUniqueIWL(byOriginUID[k], wIWL)
			}
			if wIWL.OwnerName != "" {
				k := ownerIdxKey{worker: wName, ns: wIWL.Namespace, kind: wIWL.OwnerKind, name: wIWL.OwnerName}
				byOwner[k] = appendUniqueIWL(byOwner[k], wIWL)
			}
		}
	}

	findExactChunks := func(wName string, mIWL InitialWorkloadPodGroup) []InitialWorkloadPodGroup {
		wlNameCand := mIWL.WorkloadName
		if isSyntheticT0WorkloadName(wlNameCand) {
			wlNameCand = ""
		}
		for _, wlKey := range []string{mIWL.ScrapedWorkloadName, wlNameCand} {
			if wlKey != "" {
				if found := byWorkload[wlIdxKey{worker: wName, ns: mIWL.Namespace, wl: wlKey}]; len(found) > 0 {
					return found
				}
			}
		}
		if mIWL.MultiKueueOriginUID != "" {
			if found := byOriginUID[wlIdxKey{worker: wName, ns: mIWL.Namespace, wl: mIWL.MultiKueueOriginUID}]; len(found) > 0 {
				return found
			}
		}
		return nil
	}

	findOwnerChunks := func(wName string, mIWL InitialWorkloadPodGroup, requireMKMarker bool) []InitialWorkloadPodGroup {
		if mIWL.OwnerName == "" {
			return nil
		}
		found := byOwner[ownerIdxKey{worker: wName, ns: mIWL.Namespace, kind: mIWL.OwnerKind, name: mIWL.OwnerName}]
		if len(found) == 0 {
			return nil
		}
		if !requireMKMarker {
			return found
		}
		var mkOnly []InitialWorkloadPodGroup
		for _, c := range found {
			if c.MultiKueueOrigin != "" || c.PrebuiltWorkloadName != "" || c.MultiKueueOriginUID != "" {
				mkOnly = append(mkOnly, c)
			}
		}
		return mkOnly
	}

	mkACNames := make(map[string]bool)
	for name, doc := range mgmtBundle.AdmissionChecks {
		if asString(asMap(doc["spec"])["controllerName"]) == MultiKueueControllerName {
			mkACNames[name] = true
		}
	}
	mkCQNames := make(map[string]bool)
	for _, doc := range mgmtBundle.PrereqAndQueueDocs {
		if asString(doc["kind"]) == "ClusterQueue" && cqHasMultiKueueAdmissionCheck(doc, mkACNames) {
			if name := asString(asMap(doc["metadata"])["name"]); name != "" {
				mkCQNames[name] = true
			}
		}
	}

	type mgmtGroupKey struct {
		ns, ownerKind, ownerName, scrapedWL string
	}
	var groupedMgmt [][]InitialWorkloadPodGroup
	mgmtGroupIdx := make(map[mgmtGroupKey]int)
	for _, mIWL := range mgmtBundle.InitialWorkloads {
		if mIWL.ChunkCount > 1 {
			gk := mgmtGroupKey{ns: mIWL.Namespace, ownerKind: mIWL.OwnerKind, ownerName: mIWL.OwnerName, scrapedWL: mIWL.ScrapedWorkloadName}
			if idx, ok := mgmtGroupIdx[gk]; ok {
				groupedMgmt[idx] = append(groupedMgmt[idx], mIWL)
			} else {
				mgmtGroupIdx[gk] = len(groupedMgmt)
				groupedMgmt = append(groupedMgmt, []InitialWorkloadPodGroup{mIWL})
			}
		} else {
			groupedMgmt = append(groupedMgmt, []InitialWorkloadPodGroup{mIWL})
		}
	}

	var links []MultiKueueInitialLink
	var mgmtLocalOut []InitialWorkloadPodGroup
	linkedKeys := make(map[string]map[[2]string]bool, len(workerOrder))
	for _, w := range workerOrder {
		linkedKeys[w] = make(map[[2]string]bool)
	}
	rrIdx := 0

	for _, mChunks := range groupedMgmt {
		mIWL := mergeChunkedIWLs(mChunks)
		rawAssigned := mIWL.AssignedClusterName
		// Evaluate MultiKueue eligibility BEFORE scanning workers so management-local t0 workloads
		// never steal same-named worker-local workloads.
		isMKManaged := rawAssigned != "" ||
			mIWL.MultiKueueOrigin != "" ||
			mIWL.MultiKueueOriginUID != "" ||
			mIWL.PrebuiltWorkloadName != "" ||
			(mIWL.ClusterQueueName != "" && mkCQNames[mIWL.ClusterQueueName]) ||
			asString(asMap(mIWL.RawParentManifest["spec"])["managedBy"]) == MultiKueueControllerName
		if !isMKManaged {
			mgmtLocalOut = append(mgmtLocalOut, mChunks...)
			continue
		}

		targetWorker := ""
		if _, ok := workerBundles[rawAssigned]; ok {
			targetWorker = rawAssigned
		} else if rawAssigned != "" && errOut != nil {
			ownerLbl := mIWL.OwnerName
			if ownerLbl == "" {
				ownerLbl = mIWL.WorkloadName
			}
			fmt.Fprintf(
				errOut,
				"WARNING: Management t0 workload '%s/%s' references unknown assignedClusterName '%s' (available workers: %v).\n",
				mIWL.Namespace, ownerLbl, rawAssigned, workerOrder,
			)
		}

		var matchedChunks []InitialWorkloadPodGroup
		if targetWorker != "" {
			matchedChunks = findExactChunks(targetWorker, mIWL)
			if len(matchedChunks) == 0 {
				matchedChunks = findOwnerChunks(targetWorker, mIWL, false)
			}
		} else {
			for _, wName := range workerOrder {
				if cands := findExactChunks(wName, mIWL); len(cands) > 0 {
					targetWorker, matchedChunks = wName, cands
					break
				}
			}
			if targetWorker == "" {
				for _, wName := range workerOrder {
					if cands := findOwnerChunks(wName, mIWL, len(workerOrder) > 1); len(cands) > 0 {
						targetWorker, matchedChunks = wName, cands
						break
					}
				}
			}
		}

		if targetWorker == "" {
			targetWorker = workerOrder[rrIdx%len(workerOrder)]
			rrIdx++
		}

		var matchedPtr *InitialWorkloadPodGroup
		if len(matchedChunks) > 0 {
			m := mergeChunkedIWLs(matchedChunks)
			matchedPtr = &m
		}
		for _, mc := range matchedChunks {
			linkedKeys[targetWorker][[2]string{mc.Namespace, mc.WorkloadName}] = true
		}

		origin := ""
		if matchedPtr != nil && matchedPtr.MultiKueueOrigin != "" {
			origin = matchedPtr.MultiKueueOrigin
		} else if mIWL.MultiKueueOrigin != "" {
			origin = mIWL.MultiKueueOrigin
		} else {
			origin = defaultOrigin
		}

		links = append(links, MultiKueueInitialLink{
			ManagerIWL:        mIWL,
			WorkerClusterName: targetWorker,
			WorkerIWL:         matchedPtr,
			Origin:            origin,
		})
	}
	return links, linkedKeys, mgmtLocalOut
}

func summarizeWorkerNodeGeometry(nodes []map[string]any) (int, int, int, int) {
	if len(nodes) == 0 {
		return 1, 4, 16, 110
	}
	maxCPU, maxMem, maxPods := 1, 1, 1
	for _, nd := range nodes {
		st := asMap(nd["status"])
		alloc := asMap(st["allocatable"])
		if len(alloc) == 0 {
			alloc = asMap(st["capacity"])
		}
		cpuRaw := alloc["cpu"]
		if cpuRaw == nil {
			cpuRaw = "4"
		}
		memRaw := alloc["memory"]
		if memRaw == nil {
			memRaw = "16Gi"
		}
		podsRaw := alloc["pods"]
		if podsRaw == nil {
			podsRaw = "110"
		}
		c := max(1, int(math.Ceil(schema.ParseK8sQuantity(cpuRaw, "cpu"))))
		m := max(1, int(math.Ceil(schema.ParseK8sQuantity(memRaw, "memory"))))
		p := max(1, int(math.Round(schema.ParseK8sQuantity(podsRaw, "pods"))))
		if c > maxCPU {
			maxCPU = c
		}
		if m > maxMem {
			maxMem = m
		}
		if p > maxPods {
			maxPods = p
		}
	}
	return len(nodes), maxCPU, maxMem, maxPods
}

func earliestPostT0Epoch(b *ScenarioBundle) (float64, bool) {
	found := false
	minOff := 0.0
	consider := func(off float64) {
		if off < 0 {
			off = 0
		}
		if !found || off < minOff {
			minOff = off
			found = true
		}
	}
	for _, ev := range b.ScheduledWorkflows {
		consider(ev.RawOffsetFromT0Sec)
	}
	for _, ev := range b.ScheduledInfraEvents {
		consider(ev.RawOffsetFromT0Sec)
	}
	for _, ev := range b.ScheduledWorkflowUpdates {
		consider(ev.RawOffsetFromT0Sec)
	}
	for _, ev := range b.ScheduledWorkflowDeletions {
		consider(ev.RawOffsetFromT0Sec)
	}
	if !found {
		return 0, false
	}
	return b.T0Epoch + minOff, true
}
