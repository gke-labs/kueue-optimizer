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

package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"log"
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
)

func (s *Scraper) resolvePodDeploymentOwnerFromPod(ctx context.Context, pod *corev1.Pod, jobUID string, cacheStandalone bool) (string, string) {
	if pod == nil || s.kubeClient == nil {
		return "", ""
	}
	if ctx == nil {
		ctx = s.baseCtx()
	}
	podKey := pod.Namespace + "/" + pod.Name
	var rsOwner, depOwner, depOwnerUID string
	for _, ref := range pod.OwnerReferences {
		switch ref.Kind {
		case "Deployment":
			depOwner = ref.Name
			depOwnerUID = string(ref.UID)
		case "ReplicaSet":
			rsOwner = ref.Name
		}
	}
	if depOwner == "" && rsOwner == "" && !cacheStandalone {
		return "", ""
	}
	rsKey := pod.Namespace + "/" + rsOwner
	s.mu.Lock()
	if dep := s.podToDeployment[podKey]; dep != "" {
		depUID := s.podToDeploymentUID[podKey]
		if depUID == "" && jobUID != "" {
			depUID = jobUID
		}
		s.mu.Unlock()
		return dep, depUID
	}
	if s.nonDeploymentPods[podKey] {
		s.mu.Unlock()
		return "", ""
	}
	if depOwner == "" && rsOwner != "" {
		if s.nonDeploymentReplicaSets[rsKey] {
			s.setPodReplicaSetLocked(podKey, pod.Namespace, rsOwner)
			s.nonDeploymentPods[podKey] = true
			s.mu.Unlock()
			return "", ""
		}
		depOwner = s.replicaSetToDeployment[rsKey]
		depOwnerUID = s.replicaSetToDeploymentUID[rsKey]
	}
	if depOwner != "" {
		if depOwnerUID == "" && jobUID != "" {
			depOwnerUID = jobUID
		}
		if depOwnerUID == "" || s.deletedDeploymentUIDs[depOwnerUID] == "" {
			if rsOwner != "" {
				s.setReplicaSetDeploymentLocked(rsKey, pod.Namespace, rsOwner, depOwner, depOwnerUID)
				s.setPodReplicaSetLocked(podKey, pod.Namespace, rsOwner)
			}
			s.podToDeployment[podKey] = depOwner
			if depOwnerUID != "" {
				s.podToDeploymentUID[podKey] = depOwnerUID
			}
		}
		s.mu.Unlock()
		return depOwner, depOwnerUID
	}
	if rsOwner == "" {
		s.nonDeploymentPods[podKey] = true
		s.mu.Unlock()
		return "", ""
	}
	s.mu.Unlock()

	getCtx := ctx
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		getCtx, cancel = context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
	}
	rs, rsErr := s.kubeClient.AppsV1().ReplicaSets(pod.Namespace).Get(getCtx, rsOwner, metav1.GetOptions{})
	if rsErr == nil && rs != nil {
		for _, ref := range rs.OwnerReferences {
			if ref.Kind == "Deployment" && ref.Name != "" {
				depOwner = ref.Name
				depOwnerUID = string(ref.UID)
				break
			}
		}
	}
	s.mu.Lock()
	if depOwner == "" && rsOwner != "" && pod.Labels != nil {
		if pth := pod.Labels["pod-template-hash"]; pth != "" && strings.HasSuffix(rsOwner, "-"+pth) {
			candDep := strings.TrimSuffix(rsOwner, "-"+pth)
			wfKey := "Deployment/" + pod.Namespace + "/" + candDep
			activeUID := s.activeDeploymentUID[wfKey]
			uidConflict := jobUID != "" && (s.deletedDeploymentUIDs[jobUID] != "" || (activeUID != "" && jobUID != activeUID))
			if !uidConflict {
				if _, tracked := s.workflowStates[wfKey]; tracked || s.deploymentWlStates[wfKey] != nil {
					depOwner = candDep
					if jobUID != "" {
						depOwnerUID = jobUID
					} else {
						depOwnerUID = activeUID
					}
				}
			}
		}
	}
	if depOwner != "" && depOwnerUID == "" && jobUID != "" {
		depOwnerUID = jobUID
	}
	s.setPodReplicaSetLocked(podKey, pod.Namespace, rsOwner)
	if depOwner != "" {
		if depOwnerUID == "" || s.deletedDeploymentUIDs[depOwnerUID] == "" {
			s.setReplicaSetDeploymentLocked(rsKey, pod.Namespace, rsOwner, depOwner, depOwnerUID)
			s.podToDeployment[podKey] = depOwner
			if depOwnerUID != "" {
				s.podToDeploymentUID[podKey] = depOwnerUID
			}
		}
	} else if rsErr == nil || apierrors.IsForbidden(rsErr) {
		s.nonDeploymentReplicaSets[rsKey] = true
		s.nonDeploymentPods[podKey] = true
	}
	s.mu.Unlock()
	return depOwner, depOwnerUID
}

func (s *Scraper) ensurePodDeploymentOwnership(ctx context.Context, pod *corev1.Pod) {
	_, _ = s.resolvePodDeploymentOwnerFromPod(ctx, pod, "", false)
}

func (s *Scraper) closeReplacedPodIncarnationLocked(key string, st *trackedPodState, replacement *corev1.Pod, now time.Time) InfraEvent {
	delPayload := st.lastPayload
	t := metav1.NewTime(now.UTC())
	delPayload.DeletionTime = &t
	delete(s.podStates, key)
	s.cleanupPodOwnershipLocked(key)
	s.indexPodDeploymentOwnershipLocked(replacement)
	return s.newInfraEvent(now, EventDeleted, delPayload)
}

func (s *Scraper) buildTerminalPodEventsLocked(
	pod *corev1.Pod,
	st *trackedPodState,
	pm precomputedPodMetrics,
	eventTime time.Time,
) []InfraEvent {
	endTime := ExtractPodEndTime(pod, eventTime)
	if endTime.Before(st.firstNoticeTime) {
		endTime = st.firstNoticeTime
	}
	linkage := s.resolvePodWorkloadLinkageLocked(pod)
	var evs []InfraEvent
	if !st.emittedNew {
		newPayload := st.lastPayload
		if newPayload.Name == "" {
			newPayload = buildScrapedPodPayloadPrecomputed(pod, pm, st.firstNoticeTime, nil, linkage, s.hasher)
		}
		st.emittedNew = true
		st.lastPayload = newPayload
		evs = append(evs, s.newInfraEvent(st.firstNoticeTime, EventNew, newPayload))
	}
	delPayload := buildScrapedPodPayloadPrecomputed(pod, pm, st.firstNoticeTime, &endTime, linkage, s.hasher)
	if delPayload.Placement == "" && st.lastPayload.Placement != "" {
		delPayload.Placement = st.lastPayload.Placement
	}
	if delPayload.SchedulingTime == nil && st.lastPayload.SchedulingTime != nil {
		delPayload.SchedulingTime = st.lastPayload.SchedulingTime
	}
	mergePreservedPodLinkage(&delPayload, st.lastPayload)
	evs = append(evs, s.newInfraEvent(eventTime, EventDeleted, delPayload))
	return evs
}

func (s *Scraper) markPodStateTerminalLocked(key string, st *trackedPodState, pod *corev1.Pod, at time.Time, minRV uint64) {
	if pod.UID != "" {
		st.uid = string(pod.UID)
	}
	st.deleted = true
	st.deletedAt = at
	st.lastEventTime = at
	if rv := max(parseResourceVersion(pod.ResourceVersion), minRV); rv > st.lastRV {
		st.lastRV = rv
	}
	st.lastPayload = ScrapedPodPayload{}
	s.cleanupPodOwnershipLocked(key)
}

func (s *Scraper) scrapeScheduledAndRunningPods(ctx context.Context, now time.Time) {
	s.scrapeScheduledAndRunningPodsWithList(ctx, now, nil)
}

type precomputedPodMetrics struct {
	reqs      corev1.ResourceList
	schedTime *metav1.Time
}

func buildScrapedPodPayloadPrecomputed(
	pod *corev1.Pod,
	pm precomputedPodMetrics,
	firstNoticeTime time.Time,
	deletionTime *time.Time,
	linkage PodWorkloadLinkage,
	hasher SensitiveDataHasher,
) ScrapedPodPayload {
	return buildScrapedPodPayloadWithMetrics(pod, pm.reqs, pm.schedTime, firstNoticeTime, deletionTime, linkage, hasher)
}

func (s *Scraper) scrapeScheduledAndRunningPodsWithList(ctx context.Context, now time.Time, prelistedPods []corev1.Pod) {
	s.scrapeScheduledAndRunningPodsWithSnapshot(ctx, now, now, 0, prelistedPods)
}

func (s *Scraper) scrapeScheduledAndRunningPodsWithSnapshot(ctx context.Context, now, listStartedAt time.Time, listRV uint64, prelistedPods []corev1.Pod) {
	if s.kubeClient == nil && prelistedPods == nil {
		return
	}
	eventNow := now
	if listStartedAt.IsZero() {
		listStartedAt = now
	}
	var items []corev1.Pod
	if prelistedPods != nil {
		items = prelistedPods
	} else {
		listStartedAt = snapshotStartTime(now)
		if wallNow := time.Now().UTC(); wallNow.After(eventNow) {
			eventNow = wallNow
		}
		list, err := s.kubeClient.CoreV1().Pods("").List(ctx, metav1.ListOptions{})
		if err != nil {
			log.Printf("WARN failed to list Pods: %v", err)
			return
		}
		listRV = parseResourceVersion(list.ResourceVersion)
		items = list.Items
	}

	inScopeItems := make([]corev1.Pod, 0, len(items))
	newUnmanaged := make(map[string]unmanagedPodUsage)
	for i := range items {
		pod := &items[i]
		if s.namespaceInScope(pod.Namespace) {
			inScopeItems = append(inScopeItems, *pod)
			continue
		}
		if IsScheduledAndRunningPod(pod) {
			newUnmanaged[pod.Namespace+"/"+pod.Name] = unmanagedPodUsage{
				node: pod.Spec.NodeName,
				uid:  string(pod.UID),
				reqs: ComputePodResourceRequest(pod),
			}
		}
	}
	s.mu.Lock()
	s.unmanagedPods = newUnmanaged
	s.mu.Unlock()
	items = inScopeItems

	presentActive := make(map[string]bool, len(items))
	terminalPods := make(map[string]*corev1.Pod)
	precomputed := make(map[string]precomputedPodMetrics, len(items))

	// Resolve RS ownership and compute Pod resource requests / scheduling time OUTSIDE s.mu.
	for i := range items {
		pod := &items[i]
		key := pod.Namespace + "/" + pod.Name
		if IsScheduledAndRunningPod(pod) {
			s.ensurePodDeploymentOwnership(ctx, pod)
			precomputed[key] = precomputedPodMetrics{
				reqs:      ComputePodResourceRequest(pod),
				schedTime: ExtractPodSchedulingTime(pod),
			}
		} else if IsTerminalPod(pod) || (pod.DeletionTimestamp != nil && !pod.DeletionTimestamp.IsZero()) {
			terminalPods[key] = pod
			precomputed[key] = precomputedPodMetrics{
				reqs:      ComputePodResourceRequest(pod),
				schedTime: ExtractPodSchedulingTime(pod),
			}
		}
	}

	var (
		events []InfraEvent
		seq    uint64
		hasSeq bool
	)

	s.mu.Lock()
	s.pruneDeletedPodUIDsLocked(eventNow)
	for i := range items {
		pod := &items[i]
		key := pod.Namespace + "/" + pod.Name
		if IsScheduledAndRunningPod(pod) {
			podUID := string(pod.UID)
			effectiveListRV := listRV
			if effectiveListRV == 0 {
				effectiveListRV = parseResourceVersion(pod.ResourceVersion)
			}
			if tomb, wasDeleted := s.deletedPods[key]; wasDeleted {
				if tomb.uid != "" && podUID == tomb.uid {
					continue
				}
				if isSnapshotStale(listStartedAt, effectiveListRV, tomb.deletedAt, tomb.rv) {
					continue
				}
				delete(s.deletedPods, key)
			}
			if st, ok := s.podStates[key]; ok {
				if st.deleted {
					if st.uid != "" && podUID == st.uid {
						continue
					}
					if isSnapshotStale(listStartedAt, effectiveListRV, st.deletedAt, st.lastRV) {
						continue
					}
					delete(s.podStates, key)
				} else if isSnapshotStale(listStartedAt, effectiveListRV, st.lastEventTime, st.lastRV) {
					presentActive[key] = true
					continue
				} else if st.emittedNew && st.uid != "" && podUID != "" && podUID != st.uid {
					// Same-name Pod was replaced by a different UID during a watch gap:
					// emit Deleted for the old incarnation before recording New for the new one.
					events = append(events, s.closeReplacedPodIncarnationLocked(key, st, pod, now))
				}
			}
			presentActive[key] = true
			if ev := s.observeScheduledRunningPodLocked(pod, precomputed[key], eventNow); ev != nil {
				events = append(events, *ev)
			}
		}
	}

	podKeys := make([]string, 0, len(s.podStates))
	for k := range s.podStates {
		podKeys = append(podKeys, k)
	}
	sort.Strings(podKeys)
	for _, k := range podKeys {
		st := s.podStates[k]
		if st.deleted {
			// Evict previously terminated pods once they are no longer present in etcd (e.g., their
			// watch.Deleted was missed during a 410 gap) while keeping a TTL-bounded tombstone.
			if !presentActive[k] {
				if _, isTerm := terminalPods[k]; !isTerm && !isSnapshotStale(listStartedAt, listRV, st.deletedAt, st.lastRV) {
					if _, hasTomb := s.deletedPods[k]; !hasTomb {
						s.deletedPods[k] = podDeletionTombstone{
							uid:       st.uid,
							deletedAt: now,
							rv:        max(st.lastRV, listRV),
						}
					}
					delete(s.podStates, k)
					s.cleanupPodOwnershipLocked(k)
				}
			}
			continue
		}
		// Guard against the stale periodic List() race: if a pod was bound by kube-scheduler and
		// observed via the real-time Pod watch *after* Pods().List() started, its absence from
		// presentActive (or an older terminated incarnation in terminalPods) is solely due to the
		// older List() snapshot—do NOT mark the live incarnation deleted!
		if !presentActive[k] {
			if termPod, isTerm := terminalPods[k]; isTerm {
				termSnapRV := max(listRV, parseResourceVersion(termPod.ResourceVersion))
				if (termPod.UID != "" && st.uid != "" && string(termPod.UID) != st.uid) ||
					isSnapshotStale(listStartedAt, termSnapRV, st.firstNoticeTime, st.lastRV) ||
					isSnapshotStale(listStartedAt, termSnapRV, st.lastEventTime, st.lastRV) {
					continue
				}
			} else if isSnapshotStale(listStartedAt, listRV, st.firstNoticeTime, st.lastRV) || isSnapshotStale(listStartedAt, listRV, st.lastEventTime, st.lastRV) {
				continue
			}
		}
		if !st.emittedNew && st.lastPayload.Placement != "" {
			st.emittedNew = true
			events = append(events, s.newInfraEvent(st.firstNoticeTime, EventNew, st.lastPayload))
		}
		if st.emittedNew && !presentActive[k] {
			delEventTime := eventNow
			if delEventTime.Before(st.firstNoticeTime) {
				delEventTime = st.firstNoticeTime
			}
			if termPod, ok := terminalPods[k]; ok {
				events = append(events, s.buildTerminalPodEventsLocked(termPod, st, precomputed[k], delEventTime)...)
				s.markPodStateTerminalLocked(k, st, termPod, delEventTime, listRV)
			} else {
				delPayload := st.lastPayload
				t := metav1.NewTime(delEventTime.UTC())
				delPayload.DeletionTime = &t
				s.deletedPods[k] = podDeletionTombstone{
					uid:       st.uid,
					deletedAt: delEventTime,
					rv:        max(st.lastRV, listRV),
				}
				delete(s.podStates, k)
				s.cleanupPodOwnershipLocked(k)
				events = append(events, s.newInfraEvent(delEventTime, EventDeleted, delPayload))
			}
			if st.uid != "" {
				s.deletedPodUIDs[st.uid] = delEventTime
			} else {
				s.deletedPodUIDs[k] = delEventTime
			}
		}
	}
	s.maybePruneTombstonesLocked(now, len(s.deletedPods))
	if len(events) > 0 {
		seq = s.allocInfraSeqLocked()
		hasSeq = true
	}
	s.mu.Unlock()

	if hasSeq {
		s.commitInfraEvents(seq, "Pod event", events)
	}
	s.flushUnmanagedNodeUsage(eventNow)
}

func (s *Scraper) observeUnmanagedPod(eventType watch.EventType, pod *corev1.Pod) {
	if pod == nil || pod.Namespace == "" || pod.Name == "" {
		return
	}
	key := pod.Namespace + "/" + pod.Name
	uid := string(pod.UID)
	active := eventType != watch.Deleted && IsScheduledAndRunningPod(pod)
	var reqs corev1.ResourceList
	if active {
		reqs = ComputePodResourceRequest(pod)
	}
	s.mu.Lock()
	if active {
		s.unmanagedPods[key] = unmanagedPodUsage{
			node: pod.Spec.NodeName,
			uid:  uid,
			reqs: reqs,
		}
	} else if cur, exists := s.unmanagedPods[key]; exists {
		if cur.uid == "" || uid == "" || cur.uid == uid {
			delete(s.unmanagedPods, key)
		}
	}
	s.mu.Unlock()
}

// unmanagedPodAggregateName builds the synthetic aggregate Pod name for a node while
// ensuring it never exceeds Kubernetes' 253-character DNS-1123 subdomain limit even when
// raw node names are longer than 238 characters without --full-anonymization.
func unmanagedPodAggregateName(placement string) string {
	const (
		prefix = "unmanaged-pods-"
		maxLen = 253
	)
	full := prefix + placement
	if len(full) <= maxLen {
		return full
	}
	sum := sha256.Sum256([]byte(placement))
	suffix := "-" + hex.EncodeToString(sum[:4])
	keep := maxLen - len(prefix) - len(suffix)
	head := strings.TrimRight(placement[:keep], ".-")
	if head == "" {
		return prefix + hex.EncodeToString(sum[:8])
	}
	return prefix + head + suffix
}

func (s *Scraper) collectUnmanagedNodeUsageEventsLocked(now time.Time) []InfraEvent {
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}
	type nodeSum struct {
		count int32
		reqs  corev1.ResourceList
	}

	sums := make(map[string]*nodeSum)
	for _, u := range s.unmanagedPods {
		if u.node == "" {
			continue
		}
		ns := sums[u.node]
		if ns == nil {
			ns = &nodeSum{reqs: make(corev1.ResourceList)}
			sums[u.node] = ns
		}
		ns.count++
		for resName, qty := range u.reqs {
			if qty.IsZero() {
				continue
			}
			cur, ok := ns.reqs[resName]
			if !ok {
				ns.reqs[resName] = qty.DeepCopy()
			} else {
				cur.Add(qty)
				ns.reqs[resName] = cur
			}
		}
	}
	if len(sums) == 0 && len(s.unmanagedNodeAgg) == 0 {
		return nil
	}
	nodesMap := make(map[string]struct{}, len(sums)+len(s.unmanagedNodeAgg))
	for node := range sums {
		nodesMap[node] = struct{}{}
	}
	for node := range s.unmanagedNodeAgg {
		nodesMap[node] = struct{}{}
	}
	nodes := make([]string, 0, len(nodesMap))
	for node := range nodesMap {
		nodes = append(nodes, node)
	}
	sort.Strings(nodes)

	var events []InfraEvent
	hashedInfraNS := hashKindName(s.hasher, "Namespace", schemaContract.ChamberInfraNamespace)
	for _, node := range nodes {
		sum := sums[node]
		st, exists := s.unmanagedNodeAgg[node]
		if sum == nil {
			if exists {
				delTime := now
				if delTime.Before(st.firstNotice) {
					delTime = st.firstNotice
				}
				delPayload := st.payload
				t := metav1.NewTime(delTime)
				delPayload.DeletionTime = &t
				events = append(events, s.newInfraEvent(delTime, EventDeleted, delPayload))
				delete(s.unmanagedNodeAgg, node)
			}
			continue
		}
		hashedNode := hashKindName(s.hasher, "Node", node)
		aggName := unmanagedPodAggregateName(hashedNode)
		if !exists {
			payload := ScrapedPodPayload{
				APIVersion:         "v1",
				Kind:               "Pod",
				Name:               aggName,
				Namespace:          hashedInfraNS,
				Placement:          hashedNode,
				ResourceRequest:    sum.reqs,
				FirstNoticeTime:    metav1.NewTime(now),
				AggregatedPodCount: sum.count,
			}
			s.unmanagedNodeAgg[node] = &unmanagedNodeAggState{
				firstNotice: now,
				payload:     payload,
			}
			events = append(events, s.newInfraEvent(now, EventNew, payload))
			continue
		}
		if st.payload.AggregatedPodCount != sum.count || !resourceListEqual(st.payload.ResourceRequest, sum.reqs) {
			evTime := now
			if evTime.Before(st.firstNotice) {
				evTime = st.firstNotice
			}
			payload := ScrapedPodPayload{
				APIVersion:         "v1",
				Kind:               "Pod",
				Name:               aggName,
				Namespace:          hashedInfraNS,
				Placement:          hashedNode,
				ResourceRequest:    sum.reqs,
				FirstNoticeTime:    metav1.NewTime(st.firstNotice),
				AggregatedPodCount: sum.count,
			}
			st.payload = payload
			events = append(events, s.newInfraEvent(evTime, EventUpdate, payload))
		}
	}
	return events
}

func (s *Scraper) flushUnmanagedNodeUsage(now time.Time) {
	var (
		events []InfraEvent
		seq    uint64
		hasSeq bool
	)

	s.mu.Lock()
	events = s.collectUnmanagedNodeUsageEventsLocked(now)
	if len(events) > 0 {
		seq = s.allocInfraSeqLocked()
		hasSeq = true
	}
	s.mu.Unlock()

	if hasSeq {
		s.commitInfraEvents(seq, "Unmanaged pod aggregate event", events)
	}
}

func mergePreservedPodLinkage(dst *ScrapedPodPayload, prev ScrapedPodPayload) {
	if dst.WorkloadName == "" && prev.WorkloadName != "" {
		dst.WorkloadName = prev.WorkloadName
	}
	if dst.OwnerKind == "" && prev.OwnerKind != "" {
		dst.OwnerKind = prev.OwnerKind
	}
	if dst.OwnerName == "" && prev.OwnerName != "" {
		dst.OwnerName = prev.OwnerName
	}
	if dst.PodSetName == "" && prev.PodSetName != "" {
		dst.PodSetName = prev.PodSetName
	}
	if !dst.IsTAS && prev.IsTAS {
		dst.IsTAS = true
	}
	if dst.MultiKueueOrigin == "" && prev.MultiKueueOrigin != "" {
		dst.MultiKueueOrigin = prev.MultiKueueOrigin
	}
}

func metaTimePtrEqual(a, b *metav1.Time) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Time.Equal(b.Time)
}

func resourceListEqual(a, b corev1.ResourceList) bool {
	if len(a) != len(b) {
		return false
	}
	for k, qa := range a {
		qb, ok := b[k]
		if !ok || qa.Cmp(qb) != 0 {
			return false
		}
	}
	return true
}

func scrapedPodPayloadsEqual(a, b ScrapedPodPayload) bool {
	return a.APIVersion == b.APIVersion &&
		a.Kind == b.Kind &&
		a.Name == b.Name &&
		a.Namespace == b.Namespace &&
		a.Placement == b.Placement &&
		a.WorkloadName == b.WorkloadName &&
		a.OwnerKind == b.OwnerKind &&
		a.OwnerName == b.OwnerName &&
		a.PodSetName == b.PodSetName &&
		a.IsTAS == b.IsTAS &&
		a.MultiKueueOrigin == b.MultiKueueOrigin &&
		a.FirstNoticeTime.Time.Equal(b.FirstNoticeTime.Time) &&
		metaTimePtrEqual(a.SchedulingTime, b.SchedulingTime) &&
		metaTimePtrEqual(a.DeletionTime, b.DeletionTime) &&
		resourceListEqual(a.ResourceRequest, b.ResourceRequest)
}

func (s *Scraper) observeScheduledRunningPodLocked(pod *corev1.Pod, pm precomputedPodMetrics, now time.Time) *InfraEvent {
	key := pod.Namespace + "/" + pod.Name
	podUID := string(pod.UID)
	podRV := parseResourceVersion(pod.ResourceVersion)
	st, ok := s.podStates[key]
	if ok && st.deleted {
		if st.uid != "" && podUID == st.uid {
			return nil
		}
		ok = false
	}
	if !ok || (podUID != "" && st.uid != "" && podUID != st.uid) {
		st = &trackedPodState{
			uid:             podUID,
			firstNoticeTime: now,
		}
		s.podStates[key] = st
	} else if podUID != "" && st.uid == "" {
		st.uid = podUID
	}
	st.lastEventTime = now
	if podRV > st.lastRV {
		st.lastRV = podRV
	}

	linkage := s.resolvePodWorkloadLinkageLocked(pod)
	payload := buildScrapedPodPayloadPrecomputed(pod, pm, st.firstNoticeTime, nil, linkage, s.hasher)
	if st.lastPayload.SchedulingTime != nil {
		payload.SchedulingTime = st.lastPayload.SchedulingTime
	}
	mergePreservedPodLinkage(&payload, st.lastPayload)

	if !st.emittedNew {
		st.emittedNew = true
		st.lastPayload = payload
		ev := s.newInfraEvent(now, EventNew, payload)
		return &ev
	}

	if !scrapedPodPayloadsEqual(st.lastPayload, payload) {
		st.lastPayload = payload
		ev := s.newInfraEvent(now, EventUpdate, payload)
		return &ev
	}
	return nil
}
