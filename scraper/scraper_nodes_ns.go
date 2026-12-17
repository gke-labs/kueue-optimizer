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
	"encoding/binary"
	"encoding/hex"
	"hash"
	"log"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/watch"
)

func writeHashString(h hash.Hash, s string) {
	var lenBuf [8]byte
	binary.LittleEndian.PutUint64(lenBuf[:], uint64(len(s)))
	_, _ = h.Write(lenBuf[:])
	_, _ = h.Write([]byte(s))
}

func writeHashSortedMap(h hash.Hash, m map[string]string) {
	var lenBuf [8]byte
	binary.LittleEndian.PutUint64(lenBuf[:], uint64(len(m)))
	_, _ = h.Write(lenBuf[:])
	if len(m) == 0 {
		return
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		writeHashString(h, k)
		writeHashString(h, m[k])
	}
}

func writeHashResourceList(h hash.Hash, rl corev1.ResourceList) {
	var lenBuf [8]byte
	binary.LittleEndian.PutUint64(lenBuf[:], uint64(len(rl)))
	_, _ = h.Write(lenBuf[:])
	if len(rl) == 0 {
		return
	}
	keys := make([]string, 0, len(rl))
	for k := range rl {
		keys = append(keys, string(k))
	}
	sort.Strings(keys)
	for _, k := range keys {
		writeHashString(h, k)
		q := rl[corev1.ResourceName(k)]
		writeHashString(h, q.String())
	}
}

// rawNodeSchedulingSig hashes all scheduling-relevant raw Node fields (a strict superset of
// everything SanitizeNode retains, excluding volatile resourceVersion, generation, taint timeAdded,
// condition lastHeartbeatTime/lastTransitionTime, and slice order) so unchanged kubelet status
// heartbeats skip DeepCopy, HMAC hashing, and double JSON serialization.
func rawNodeSchedulingSig(node *corev1.Node, hashEnabled bool) string {
	h := sha256.New()
	writeHashString(h, node.Name)
	writeHashString(h, node.Namespace)
	writeHashString(h, node.GenerateName)
	if !node.CreationTimestamp.IsZero() {
		writeHashString(h, node.CreationTimestamp.Time.UTC().Format(time.RFC3339Nano))
	} else {
		writeHashString(h, "")
	}
	if node.DeletionTimestamp != nil && !node.DeletionTimestamp.IsZero() {
		writeHashString(h, node.DeletionTimestamp.Time.UTC().Format(time.RFC3339Nano))
	} else {
		writeHashString(h, "")
	}
	if node.DeletionGracePeriodSeconds != nil {
		writeHashString(h, strconv.FormatInt(*node.DeletionGracePeriodSeconds, 10))
	} else {
		writeHashString(h, "")
	}
	if !hashEnabled {
		writeHashString(h, string(node.UID))
	}
	writeHashSortedMap(h, node.Labels)
	writeHashSortedMap(h, node.Annotations)

	var lenBuf [8]byte
	binary.LittleEndian.PutUint64(lenBuf[:], uint64(len(node.OwnerReferences)))
	_, _ = h.Write(lenBuf[:])
	for _, ref := range node.OwnerReferences {
		writeHashString(h, ref.APIVersion)
		writeHashString(h, ref.Kind)
		writeHashString(h, ref.Name)
		if !hashEnabled {
			writeHashString(h, string(ref.UID))
		}
		var flags byte
		if ref.Controller != nil && *ref.Controller {
			flags |= 1
		}
		if ref.BlockOwnerDeletion != nil && *ref.BlockOwnerDeletion {
			flags |= 2
		}
		_, _ = h.Write([]byte{flags})
	}

	if node.Spec.Unschedulable {
		_, _ = h.Write([]byte{1})
	} else {
		_, _ = h.Write([]byte{0})
	}

	taints := slices.Clone(node.Spec.Taints)
	sort.Slice(taints, func(i, j int) bool {
		if taints[i].Key != taints[j].Key {
			return taints[i].Key < taints[j].Key
		}
		if taints[i].Effect != taints[j].Effect {
			return taints[i].Effect < taints[j].Effect
		}
		return taints[i].Value < taints[j].Value
	})
	binary.LittleEndian.PutUint64(lenBuf[:], uint64(len(taints)))
	_, _ = h.Write(lenBuf[:])
	for _, t := range taints {
		writeHashString(h, t.Key)
		writeHashString(h, string(t.Effect))
		writeHashString(h, t.Value)
	}

	writeHashString(h, string(node.Status.Phase))
	writeHashResourceList(h, node.Status.Capacity)
	writeHashResourceList(h, node.Status.Allocatable)

	conds := slices.Clone(node.Status.Conditions)
	sort.Slice(conds, func(i, j int) bool {
		if conds[i].Type != conds[j].Type {
			return conds[i].Type < conds[j].Type
		}
		if conds[i].Status != conds[j].Status {
			return conds[i].Status < conds[j].Status
		}
		if conds[i].Reason != conds[j].Reason {
			return conds[i].Reason < conds[j].Reason
		}
		return conds[i].Message < conds[j].Message
	})
	binary.LittleEndian.PutUint64(lenBuf[:], uint64(len(conds)))
	_, _ = h.Write(lenBuf[:])
	for _, c := range conds {
		writeHashString(h, string(c.Type))
		writeHashString(h, string(c.Status))
		writeHashString(h, c.Reason)
		if !hashEnabled {
			writeHashString(h, c.Message)
		}
	}

	var sum [32]byte
	h.Sum(sum[:0])
	return hex.EncodeToString(sum[:])
}

func (s *Scraper) nodeFastPathGen() (uint64, bool) {
	return protectedValueSetGen(s.hasher), true
}

func (s *Scraper) reconcileNodesList(items []corev1.Node, now, listStartedAt time.Time, rv string) string {
	s.clearUnavailable("Node")
	if isFullAnonymization(s.hasher) {
		for i := range items {
			registerProtectedName(s.hasher, "Node", items[i].Name)
		}
	}
	listRV := parseResourceVersion(rv)
	hashEnabled := s.hasher.IsEnabled()
	sigGen, canFastPath := s.nodeFastPathGen()
	current := make(map[string]cachedObject, len(items))
	for i := range items {
		node := &items[i]
		payload := SanitizeNode(node, s.hasher)
		if node.Name == "" || payload == nil {
			continue
		}
		var rawSig string
		if canFastPath {
			rawSig = rawNodeSchedulingSig(node, hashEnabled)
		}
		current[node.Name] = cachedObject{
			name:            node.Name,
			digest:          canonicalDigest(payload),
			rawSig:          rawSig,
			rawSigGen:       sigGen,
			resourceVersion: node.ResourceVersion,
			rv:              parseResourceVersion(node.ResourceVersion),
			observedAt:      now,
			payload:         payload,
		}
	}
	s.reconcileInfraKindAt("Node", now, listStartedAt, listRV, current)
	return listRVOrZero(rv)
}

func (s *Scraper) scrapeNodes(ctx context.Context, now time.Time) (string, error) {
	if s.kubeClient == nil {
		return "", nil
	}
	return scrapeInfraListWithReconcile(
		s,
		"Node",
		now,
		func() ([]corev1.Node, string, error) {
			list, err := s.kubeClient.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
			if err != nil {
				return nil, "", err
			}
			return list.Items, list.ResourceVersion, nil
		},
		func(items []corev1.Node, ts, listStartedAt time.Time, rv string) string {
			return s.reconcileNodesList(items, ts, listStartedAt, rv)
		},
	)
}

func (s *Scraper) handleNodeWatchEventAt(eventType watch.EventType, node *corev1.Node, now time.Time) {
	if node == nil || node.Name == "" {
		return
	}
	var (
		rawSig      string
		sigGen      uint64
		canFastPath bool
	)
	if eventType == watch.Added || eventType == watch.Modified {
		sigGen, canFastPath = s.nodeFastPathGen()
		if canFastPath {
			rawSig = rawNodeSchedulingSig(node, s.hasher.IsEnabled())
			if eventType == watch.Modified {
				eventRV := parseResourceVersion(node.ResourceVersion)
				s.mu.Lock()
				if kindCache, ok := s.infraCache["Node"]; ok {
					if prev, existed := kindCache[node.Name]; existed {
						if isOlderRV(node.ResourceVersion, prev.resourceVersion) {
							s.mu.Unlock()
							return
						}
						if prev.rawSig != "" && prev.rawSig == rawSig && prev.rawSigGen == sigGen {
							if delMap, ok := s.deletedInfra["Node"]; ok {
								delete(delMap, node.Name)
							}
							if node.ResourceVersion != "" {
								prev.resourceVersion = node.ResourceVersion
							}
							if eventRV > prev.rv {
								prev.rv = eventRV
							}
							prev.observedAt = now
							kindCache[node.Name] = prev
							s.mu.Unlock()
							return
						}
					}
				}
				s.mu.Unlock()
			}
		}
	}
	payload, delPayloadFn, ok := sanitizeInfraWatchPayload(eventType, func() map[string]any {
		return SanitizeNode(node, s.hasher)
	})
	if !ok {
		return
	}
	s.handleInfraWatchEventWithRawSigAt(eventType, "Node", node.Name, node.Name, "", node.ResourceVersion, payload, delPayloadFn, rawSig, sigGen, now)
}

func (s *Scraper) hasTrackedObjectsInNamespaceLocked(nsName string) bool {
	if nsName == "" {
		return false
	}
	prefix := nsName + "/"
	for k := range s.podStates {
		if strings.HasPrefix(k, prefix) {
			return true
		}
	}
	for _, st := range s.workflowStates {
		if st != nil && st.namespace == nsName {
			return true
		}
	}
	for _, st := range s.workloadStates {
		if st != nil && st.namespace == nsName {
			return true
		}
	}
	if lqCache, ok := s.infraCache["LocalQueue"]; ok {
		for _, obj := range lqCache {
			if obj.namespace == nsName {
				return true
			}
		}
	}
	return false
}

func (s *Scraper) reconcileNamespacesList(items []corev1.Namespace, now, listStartedAt time.Time, listRV uint64) {
	nsLblMap := make(map[string]map[string]string, len(items))
	for i := range items {
		ns := &items[i]
		lblCopy := make(map[string]string, len(ns.Labels)+1)
		for k, v := range ns.Labels {
			lblCopy[k] = v
		}
		lblCopy["kubernetes.io/metadata.name"] = ns.Name
		nsLblMap[ns.Name] = lblCopy
	}
	inScope := make([]bool, len(items))
	s.mu.Lock()
	nsCache := s.infraCache["Namespace"]
	for oldNS, oldLbls := range s.namespaceLabels {
		if _, present := nsLblMap[oldNS]; !present {
			if prev, tracked := nsCache[oldNS]; tracked {
				prevRV := prev.rv
				if prevRV == 0 {
					prevRV = parseResourceVersion(prev.resourceVersion)
				}
				if isSnapshotStale(listStartedAt, listRV, prev.observedAt, prevRV) {
					// Watch added/updated this Namespace after List() started; preserve its labels.
					nsLblMap[oldNS] = oldLbls
				}
			}
		}
	}
	s.namespaceLabels = nsLblMap
	for nsName := range nsLblMap {
		delete(s.namespaceLabelFetchAt, nsName)
	}
	// Unlatch deleted namespaces that are no longer in the cluster and have no tracked objects.
	for latchedNS := range s.inScopeNamespaces {
		if _, present := nsLblMap[latchedNS]; !present && !s.hasTrackedObjectsInNamespaceLocked(latchedNS) {
			delete(s.inScopeNamespaces, latchedNS)
		}
	}
	for i := range items {
		inScope[i] = s.isNamespaceInScopeLocked(items[i].Name)
	}
	s.mu.Unlock()

	if isFullAnonymization(s.hasher) {
		for i := range items {
			registerProtectedName(s.hasher, "Namespace", items[i].Name)
		}
	}

	current := make(map[string]cachedObject, len(items))
	for i := range items {
		if !inScope[i] {
			continue
		}
		ns := &items[i]
		payload := SanitizeNamespace(ns, s.hasher)
		current[ns.Name] = cachedObject{
			name:            ns.Name,
			digest:          canonicalDigest(payload),
			resourceVersion: ns.ResourceVersion,
			rv:              parseResourceVersion(ns.ResourceVersion),
			observedAt:      now,
			payload:         payload,
		}
	}
	s.reconcileInfraKindAt("Namespace", now, listStartedAt, listRV, current)
}

func (s *Scraper) scrapeNamespaces(ctx context.Context, now time.Time) (string, error) {
	if s.kubeClient == nil {
		return "", nil
	}
	listStartedAt := snapshotStartTime(now)
	list, err := s.kubeClient.CoreV1().Namespaces().List(ctx, metav1.ListOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) || apierrors.IsForbidden(err) {
			s.logUnavailableOnce("Namespace", "listing", err)
		} else {
			log.Printf("WARN failed to list Namespaces: %v", err)
		}
		return "", err
	}
	s.clearUnavailable("Namespace")
	s.reconcileNamespacesList(list.Items, now, listStartedAt, parseResourceVersion(list.ResourceVersion))
	return listRVOrZero(list.ResourceVersion), nil
}

func (s *Scraper) handleNamespaceWatchEventAt(eventType watch.EventType, ns *corev1.Namespace, now time.Time) {
	if ns == nil || ns.Name == "" {
		return
	}
	if isFullAnonymization(s.hasher) {
		registerProtectedName(s.hasher, "Namespace", ns.Name)
	}
	switch eventType {
	case watch.Added, watch.Modified:
		lblCopy := make(map[string]string, len(ns.Labels)+1)
		for k, v := range ns.Labels {
			lblCopy[k] = v
		}
		lblCopy["kubernetes.io/metadata.name"] = ns.Name
		s.mu.Lock()
		// If a deleted Namespace is recreated (absent from namespaceLabels) and has no remaining
		// tracked objects, drop any stale scope latch before evaluating its new labels.
		if eventType == watch.Added && s.namespaceLabels[ns.Name] == nil && !s.hasTrackedObjectsInNamespaceLocked(ns.Name) {
			delete(s.inScopeNamespaces, ns.Name)
		}
		s.namespaceLabels[ns.Name] = lblCopy
		delete(s.namespaceLabelFetchAt, ns.Name)
		inScope := s.isNamespaceInScopeLocked(ns.Name)
		s.mu.Unlock()
		if !inScope {
			return
		}
		payload := SanitizeNamespace(ns, s.hasher)
		if payload == nil {
			return
		}
		s.handleInfraWatchEventAt(eventType, "Namespace", ns.Name, ns.Name, "", ns.ResourceVersion, payload, nil, now)
	case watch.Deleted:
		s.mu.Lock()
		wasInScope := s.inScopeNamespaces[ns.Name]
		_, wasTracked := s.infraCache["Namespace"][ns.Name]
		delete(s.namespaceLabels, ns.Name)
		delete(s.namespaceLabelFetchAt, ns.Name)
		if !s.hasTrackedObjectsInNamespaceLocked(ns.Name) {
			delete(s.inScopeNamespaces, ns.Name)
		}
		s.mu.Unlock()
		if !wasInScope && !wasTracked {
			return
		}
		payload, delPayloadFn, ok := sanitizeInfraWatchPayload(eventType, func() map[string]any {
			return SanitizeNamespace(ns, s.hasher)
		})
		if !ok {
			return
		}
		s.handleInfraWatchEventAt(eventType, "Namespace", ns.Name, ns.Name, "", ns.ResourceVersion, payload, delPayloadFn, now)
	}
}

var managedExcludedSystemNamespaces = schemaContract.SystemNamespacesWithoutDefault()

func isSystemNamespaceName(ns string) bool {
	return managedExcludedSystemNamespaces[ns]
}

func filterSliceByNamespaceScope[T any](s *Scraper, items []T, nsFn func(*T) string) []T {
	if len(items) == 0 {
		return items
	}
	n := 0
	for i := range items {
		if s.namespaceInScope(nsFn(&items[i])) {
			items[n] = items[i]
			n++
		}
	}
	return items[:n]
}

func (s *Scraper) effectiveNamespaceSelectorLocked() (labels.Selector, string) {
	if s.managedJobsNamespaceSelector != nil {
		return s.managedJobsNamespaceSelector, "Kueue Configuration"
	}
	return s.defaultNamespaceSelector, "Kueue default"
}

func selectorNeedsNamespaceLabels(sel labels.Selector) bool {
	if sel == nil || sel.Empty() {
		return false
	}
	reqs, selectable := sel.Requirements()
	if !selectable {
		return true
	}
	for _, r := range reqs {
		if r.Key() != "kubernetes.io/metadata.name" {
			return true
		}
	}
	return false
}

func (s *Scraper) isNamespaceInScopeLocked(ns string) bool {
	if ns == "" {
		return true
	}
	if s.inScopeNamespaces[ns] {
		return true
	}
	sel, _ := s.effectiveNamespaceSelectorLocked()
	if sel == nil {
		return false
	}
	lbls := s.namespaceLabels[ns]
	if lbls == nil {
		if selectorNeedsNamespaceLabels(sel) {
			// Conservative until namespace labels are fetched/cached; do NOT latch false.
			return false
		}
		lbls = map[string]string{"kubernetes.io/metadata.name": ns}
	}
	if sel.Matches(labels.Set(lbls)) {
		s.inScopeNamespaces[ns] = true
		return true
	}
	return false
}

func (s *Scraper) ensureNamespaceLabels(ns string) {
	if ns == "" {
		return
	}
	ctx := s.baseCtx()
	for {
		now := time.Now().UTC()
		s.mu.Lock()
		if s.inScopeNamespaces[ns] || s.namespaceLabels[ns] != nil {
			s.mu.Unlock()
			return
		}
		sel, _ := s.effectiveNamespaceSelectorLocked()
		if !selectorNeedsNamespaceLabels(sel) || s.kubeClient == nil {
			s.mu.Unlock()
			return
		}
		if ch, inFlight := s.namespaceLabelFetchInFlight[ns]; inFlight {
			s.mu.Unlock()
			select {
			case <-ch:
				continue
			case <-ctx.Done():
				return
			}
		}
		if last, ok := s.namespaceLabelFetchAt[ns]; ok && now.Sub(last) < 10*time.Second {
			s.mu.Unlock()
			return
		}
		ch := make(chan struct{})
		s.namespaceLabelFetchInFlight[ns] = ch
		s.mu.Unlock()

		getCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		nsObj, err := s.kubeClient.CoreV1().Namespaces().Get(getCtx, ns, metav1.GetOptions{})
		cancel()
		var (
			emitNS     *corev1.Namespace
			shouldEmit bool
		)
		if err == nil && nsObj != nil && isFullAnonymization(s.hasher) {
			registerProtectedName(s.hasher, "Namespace", nsObj.Name)
		}
		s.mu.Lock()
		if err == nil && nsObj != nil {
			lblCopy := make(map[string]string, len(nsObj.Labels)+1)
			for k, v := range nsObj.Labels {
				lblCopy[k] = v
			}
			lblCopy["kubernetes.io/metadata.name"] = nsObj.Name
			if s.namespaceLabels[ns] == nil {
				s.namespaceLabels[ns] = lblCopy
			}
			delete(s.namespaceLabelFetchAt, ns)
			if s.isNamespaceInScopeLocked(ns) {
				if _, tracked := s.infraCache["Namespace"][nsObj.Name]; !tracked {
					emitNS = nsObj
					shouldEmit = true
				}
			}
		} else {
			s.namespaceLabelFetchAt[ns] = time.Now().UTC()
		}
		delete(s.namespaceLabelFetchInFlight, ns)
		close(ch)
		s.mu.Unlock()
		if shouldEmit && emitNS != nil {
			if payload := SanitizeNamespace(emitNS, s.hasher); payload != nil {
				s.handleInfraWatchEventAt(watch.Added, "Namespace", emitNS.Name, emitNS.Name, "", emitNS.ResourceVersion, payload, nil, time.Now().UTC())
			}
		}
		return
	}
}

func (s *Scraper) namespaceInScope(ns string) bool {
	if ns == "" {
		return true
	}
	s.mu.Lock()
	if s.inScopeNamespaces[ns] {
		s.mu.Unlock()
		return true
	}
	sel, _ := s.effectiveNamespaceSelectorLocked()
	if s.namespaceLabels[ns] != nil || !selectorNeedsNamespaceLabels(sel) || s.kubeClient == nil {
		inScope := s.isNamespaceInScopeLocked(ns)
		s.mu.Unlock()
		return inScope
	}
	s.mu.Unlock()

	s.ensureNamespaceLabels(ns)
	s.mu.Lock()
	inScope := s.isNamespaceInScopeLocked(ns)
	s.mu.Unlock()
	return inScope
}

func (s *Scraper) namespaceScopeSelectorKeyLocked() (key, desc, source string) {
	sel, source := s.effectiveNamespaceSelectorLocked()
	desc = "<none>"
	if sel != nil {
		desc = sel.String()
		if desc == "" {
			desc = "{}"
		}
	}
	return source + ":" + desc, desc, source
}

func (s *Scraper) namespaceScopeSelectorKey() string {
	s.mu.Lock()
	key, _, _ := s.namespaceScopeSelectorKeyLocked()
	s.mu.Unlock()
	return key
}

func (s *Scraper) logNamespaceScopeSelector(onlyIfChanged bool) {
	s.mu.Lock()
	key, desc, source := s.namespaceScopeSelectorKeyLocked()
	if onlyIfChanged && s.lastLoggedScopeSelector == key {
		s.mu.Unlock()
		return
	}
	s.lastLoggedScopeSelector = key
	s.mu.Unlock()
	log.Printf("INFO namespace scope selector: %s (source: %s)", desc, source)
}

func (s *Scraper) isNamespaceManagedWithoutQueueLocked(ns string) bool {
	if !s.manageJobsWithoutQueueName || isSystemNamespaceName(ns) {
		return false
	}
	return s.isNamespaceInScopeLocked(ns)
}
