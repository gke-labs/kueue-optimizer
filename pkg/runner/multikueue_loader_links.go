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
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func isSyntheticT0WorkloadName(name string) bool {
	return strings.HasPrefix(name, "t0pg-")
}

func cqHasMultiKueueAdmissionCheck(cqDoc *kueuev1beta2.ClusterQueue, mkACNames map[string]bool) bool {
	for _, acName := range CQApplicableAdmissionChecks(cqDoc, nil) {
		if mkACNames[acName] {
			return true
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
	sort.SliceStable(ordered, func(i, j int) bool {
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

func sliceUnsplitWorkerLWSPodsForReplica(workerIWL InitialWorkloadPodGroup, baseOwner string, rIdx, totalReplicas int) InitialWorkloadPodGroup {
	cp := workerIWL
	if len(workerIWL.Pods) == 0 || totalReplicas <= 1 {
		return cp
	}
	namePrefix := baseOwner + "-"
	buckets := make([][]InitialPodSpec, totalReplicas)
	var unassigned []InitialPodSpec
	for _, p := range workerIWL.Pods {
		matched := false
		origName := p.Name
		if p.Manifest != nil {
			if on := p.Manifest.Annotations["kueue-optimizer.gke.io/original-name"]; on != "" {
				origName = on
			}
			if rawGI := strings.TrimSpace(p.Manifest.Labels["leaderworkerset.sigs.k8s.io/group-index"]); rawGI != "" {
				if gi, err := strconv.Atoi(rawGI); err == nil && gi >= 0 && gi < totalReplicas {
					buckets[gi] = append(buckets[gi], p)
					matched = true
				}
			}
		}
		if !matched && baseOwner != "" && strings.HasPrefix(origName, namePrefix) {
			rest := strings.TrimPrefix(origName, namePrefix)
			tok := rest
			if dash := strings.IndexByte(rest, '-'); dash >= 0 {
				tok = rest[:dash]
			}
			if gi, err := strconv.Atoi(tok); err == nil && gi >= 0 && gi < totalReplicas {
				buckets[gi] = append(buckets[gi], p)
				matched = true
			}
		}
		if !matched {
			unassigned = append(unassigned, p)
		}
	}
	if len(unassigned) > 0 {
		countsByRepAndProf := make([]map[string]int, totalReplicas)
		for i := 0; i < totalReplicas; i++ {
			countsByRepAndProf[i] = map[string]int{}
			for _, ex := range buckets[i] {
				countsByRepAndProf[i][canonicalResourceProfile(ex.ResourceRequest)]++
			}
		}
		for _, p := range unassigned {
			prof := canonicalResourceProfile(p.ResourceRequest)
			best := 0
			for i := 1; i < totalReplicas; i++ {
				cI := countsByRepAndProf[i][prof]
				cB := countsByRepAndProf[best][prof]
				if cI < cB || (cI == cB && len(buckets[i]) < len(buckets[best])) {
					best = i
				}
			}
			buckets[best] = append(buckets[best], p)
			countsByRepAndProf[best][prof]++
		}
	}
	if rIdx >= 0 && rIdx < len(buckets) {
		cp.Pods = buckets[rIdx]
	} else {
		cp.Pods = nil
	}
	return cp
}

func filterChunksByOwnerIfDisambiguating(found []InitialWorkloadPodGroup, ownerName string) []InitialWorkloadPodGroup {
	if ownerName == "" || len(found) <= 1 {
		return found
	}
	var matching []InitialWorkloadPodGroup
	for _, c := range found {
		if c.OwnerName == ownerName {
			matching = append(matching, c)
		}
	}
	if len(matching) > 0 {
		return matching
	}
	return found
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
					return filterChunksByOwnerIfDisambiguating(found, mIWL.OwnerName)
				}
			}
		}
		if mIWL.MultiKueueOriginUID != "" {
			if found := byOriginUID[wlIdxKey{worker: wName, ns: mIWL.Namespace, wl: mIWL.MultiKueueOriginUID}]; len(found) > 0 {
				return filterChunksByOwnerIfDisambiguating(found, mIWL.OwnerName)
			}
		}
		return nil
	}

	filterUnsplitLWS := func(found []InitialWorkloadPodGroup, ownerKind, baseOwner string, requireMKMarker bool) []InitialWorkloadPodGroup {
		if len(found) == 0 {
			return nil
		}
		var out []InitialWorkloadPodGroup
		for _, c := range found {
			if c.OwnerKind != "" && c.OwnerKind != "PodGroup" && c.OwnerKind != ownerKind {
				continue
			}
			if c.OwnerKind == ownerKind && baseOwner != "" && c.OwnerName != "" && c.OwnerName != baseOwner {
				continue
			}
			if requireMKMarker && c.MultiKueueOrigin == "" && c.PrebuiltWorkloadName == "" && c.MultiKueueOriginUID == "" {
				continue
			}
			out = append(out, c)
		}
		return out
	}

	findUnsplitLWSChunks := func(wName string, mIWL InitialWorkloadPodGroup, baseOwner string, rIdx int, requireMKMarker bool) []InitialWorkloadPodGroup {
		repSuffix := fmt.Sprintf("-r%d", rIdx)
		if baseWL := strings.TrimSuffix(mIWL.ScrapedWorkloadName, repSuffix); baseWL != "" && baseWL != mIWL.ScrapedWorkloadName {
			if found := filterUnsplitLWS(byWorkload[wlIdxKey{worker: wName, ns: mIWL.Namespace, wl: baseWL}], mIWL.OwnerKind, baseOwner, requireMKMarker); len(found) > 0 {
				return found
			}
		}
		if baseUID := strings.TrimSuffix(mIWL.MultiKueueOriginUID, repSuffix); baseUID != "" && baseUID != mIWL.MultiKueueOriginUID {
			if found := filterUnsplitLWS(byOriginUID[wlIdxKey{worker: wName, ns: mIWL.Namespace, wl: baseUID}], mIWL.OwnerKind, baseOwner, requireMKMarker); len(found) > 0 {
				return found
			}
		}
		return filterUnsplitLWS(byOwner[ownerIdxKey{worker: wName, ns: mIWL.Namespace, kind: mIWL.OwnerKind, name: baseOwner}], mIWL.OwnerKind, baseOwner, requireMKMarker)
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
		if doc != nil && doc.Spec.ControllerName == MultiKueueControllerName {
			mkACNames[name] = true
		}
	}
	mkCQNames := make(map[string]bool)
	for _, doc := range docsOfKind(mgmtBundle, "ClusterQueue") {
		if cq := mkDecodeTyped[kueuev1beta2.ClusterQueue](doc); cq != nil && cq.Name != "" && cqHasMultiKueueAdmissionCheck(cq, mkACNames) {
			mkCQNames[cq.Name] = true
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

	// Count split LWS replicas per (namespace, baseOwner) on management so an unsplit worker
	// fallback (when worker lacked RawObj) can partition its pods across the exact replica count.
	lwsSplitReplicaCount := make(map[[2]string]int)
	for _, mChunks := range groupedMgmt {
		m0 := mChunks[0]
		if m0.OwnerKind == "LeaderWorkerSet" && m0.SplitLWSOwnerName != "" {
			k := [2]string{m0.Namespace, m0.SplitLWSOwnerName}
			reps := m0.SplitLWSReplicaCount
			if m0.SplitLWSReplicaIndex+1 > reps {
				reps = m0.SplitLWSReplicaIndex + 1
			}
			if reps > lwsSplitReplicaCount[k] {
				lwsSplitReplicaCount[k] = reps
			}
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
		managedBy := ""
		if mIWL.RawParentManifest != nil && mIWL.RawParentManifest.Object != nil {
			managedBy, _, _ = unstructured.NestedString(mIWL.RawParentManifest.Object, "spec", "managedBy")
		}
		isMKManaged := rawAssigned != "" ||
			mIWL.MultiKueueOrigin != "" ||
			mIWL.MultiKueueOriginUID != "" ||
			mIWL.PrebuiltWorkloadName != "" ||
			(mIWL.ClusterQueueName != "" && mkCQNames[mIWL.ClusterQueueName]) ||
			managedBy == MultiKueueControllerName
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
		matchedUnsplitLWS := false
		lwsBaseOwner, lwsRIdx, isSplitLWS := "", 0, false
		if mIWL.OwnerKind == "LeaderWorkerSet" && mIWL.SplitLWSOwnerName != "" {
			lwsBaseOwner = mIWL.SplitLWSOwnerName
			lwsRIdx = mIWL.SplitLWSReplicaIndex
			isSplitLWS = true
		}
		if targetWorker != "" {
			matchedChunks = findExactChunks(targetWorker, mIWL)
			if len(matchedChunks) == 0 {
				matchedChunks = findOwnerChunks(targetWorker, mIWL, false)
			}
			if len(matchedChunks) == 0 && isSplitLWS {
				if cands := findUnsplitLWSChunks(targetWorker, mIWL, lwsBaseOwner, lwsRIdx, false); len(cands) > 0 {
					matchedChunks = cands
					matchedUnsplitLWS = true
				}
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
			if targetWorker == "" && isSplitLWS {
				for _, wName := range workerOrder {
					if cands := findUnsplitLWSChunks(wName, mIWL, lwsBaseOwner, lwsRIdx, len(workerOrder) > 1); len(cands) > 0 {
						targetWorker, matchedChunks = wName, cands
						matchedUnsplitLWS = true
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
		matchedOrigin := ""
		if len(matchedChunks) > 0 {
			m := mergeChunkedIWLs(matchedChunks)
			matchedOrigin = m.MultiKueueOrigin
			if matchedUnsplitLWS {
				totalReps := max(2, max(mIWL.SplitLWSReplicaCount, lwsSplitReplicaCount[[2]string{mIWL.Namespace, lwsBaseOwner}]))
				m = sliceUnsplitWorkerLWSPodsForReplica(m, lwsBaseOwner, lwsRIdx, totalReps)
				if len(m.Pods) > 0 {
					matchedPtr = &m
				}
			} else {
				matchedPtr = &m
			}
		}
		for _, mc := range matchedChunks {
			linkedKeys[targetWorker][[2]string{mc.Namespace, mc.WorkloadName}] = true
		}

		origin := ""
		if matchedOrigin != "" {
			origin = matchedOrigin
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

func summarizeWorkerNodeGeometry(nodes []*corev1.Node) (int, int, int, int) {
	if len(nodes) == 0 {
		return 1, 4, 16, 110
	}
	maxCPU, maxMem, maxPods := 1, 1, 1
	for _, nd := range nodes {
		var alloc corev1.ResourceList
		if nd != nil {
			alloc = nd.Status.Allocatable
			if len(alloc) == 0 {
				alloc = nd.Status.Capacity
			}
		}
		c := 4
		if q, ok := alloc[corev1.ResourceCPU]; ok {
			c = max(1, int(math.Ceil(schema.QuantityToStandardFloat(q, "cpu"))))
		}
		m := 16
		if q, ok := alloc[corev1.ResourceMemory]; ok {
			m = max(1, int(math.Ceil(schema.QuantityToStandardFloat(q, "memory"))))
		}
		p := 110
		if q, ok := alloc[corev1.ResourcePods]; ok {
			p = max(1, int(math.Round(schema.QuantityToStandardFloat(q, "pods"))))
		}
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
