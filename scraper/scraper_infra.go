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
	"encoding/json"
	"log"
	"slices"
	"sort"
	"strconv"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/watch"
)

// scrapePeriodicOnly refreshes resources that do not have real-time watch loops,
// prunes expired deletion tombstones, and syncs output logs.
func (s *Scraper) scrapePeriodicOnly(ctx context.Context, now time.Time) {
	prevScopeKey := s.namespaceScopeSelectorKey()
	if s.shouldPeriodicScrapeKind("Configuration") {
		s.scrapeKueueConfiguration(ctx, now)
	}
	scopeChanged := s.namespaceScopeSelectorKey() != prevScopeKey
	if s.shouldPeriodicScrapeKind("Namespace") || scopeChanged {
		_, _ = s.scrapeNamespaces(ctx, now)
	}
	if s.shouldPeriodicScrapeKind("RuntimeClass") {
		s.scrapeRuntimeClasses(ctx, now)
	}
	if s.shouldPeriodicScrapeKind("PriorityClass") {
		s.scrapePriorityClasses(ctx, now)
	}
	s.flushUnmanagedNodeUsage(now)
	s.mu.Lock()
	s.pruneExpiredTombstonesLocked(now)
	s.mu.Unlock()
	_ = s.syncLogs()
}

// ScrapeOnce executes a single periodic scrape of Nodes, Namespaces, RuntimeClasses, PriorityClasses,
// Kueue Configuration, ClusterQueues, Cohorts, LocalQueues, ResourceFlavors, Topologies,
// WorkloadPriorityClasses, AdmissionChecks, MultiKueueConfigs, MultiKueueClusters, and Scheduled/Running Pods.
func (s *Scraper) ScrapeOnce(ctx context.Context) {
	_ = s.scrapeOnceAt(ctx, time.Now().UTC(), nil)
}

func (s *Scraper) scrapeKueueInfraAt(ctx context.Context, now time.Time, snap *initialStartupSnapshot) map[string]string {
	out := make(map[string]string)
	if s.kueueClient == nil {
		return out
	}
	for _, b := range s.kueueInfraBindings() {
		if rv, ok := b.reconcileSnap(snap, now); ok {
			out[b.kind] = rv
		} else {
			out[b.kind], _ = b.scrape(ctx, now)
		}
	}
	return out
}

func (s *Scraper) scrapeInitialInfraAt(ctx context.Context, now time.Time, snap initialStartupSnapshot) map[string]string {
	out := make(map[string]string)
	if snap.hasNodes {
		startAt := snap.nodesStart
		if startAt.IsZero() {
			startAt = snapshotStartTime(now)
		}
		out["Node"] = s.reconcileNodesList(snap.nodes, now, startAt, snap.nodesRV)
	} else {
		out["Node"], _ = s.scrapeNodes(ctx, now)
	}
	if snap.hasNamespaces {
		startAt := snap.namespacesStart
		if startAt.IsZero() {
			startAt = snapshotStartTime(now)
		}
		s.reconcileNamespacesList(snap.namespaces, now, startAt, snap.namespacesRV)
		out["Namespace"] = snap.namespacesRVStr
	} else {
		out["Namespace"], _ = s.scrapeNamespaces(ctx, now)
	}
	s.scrapeRuntimeClasses(ctx, now)
	s.scrapePriorityClasses(ctx, now)
	if snap.hasConfig && snap.configPayload != nil {
		s.reconcileInfraKind("Configuration", now, map[string]cachedObject{
			"kueue-configuration": {
				name:       "kueue-configuration",
				digest:     canonicalDigest(snap.configPayload),
				observedAt: now,
				payload:    snap.configPayload,
			},
		})
	}
	out = mergeInfraRVs(out, s.scrapeKueueInfraAt(ctx, now, &snap))
	podsStart := snap.podsStart
	if podsStart.IsZero() {
		podsStart = now
	}
	s.scrapeScheduledAndRunningPodsWithSnapshot(ctx, now, podsStart, snap.podsListRV, snap.pods)
	return out
}

func mergeInfraRVs(dst, src map[string]string) map[string]string {
	if dst == nil {
		dst = make(map[string]string, len(src))
	}
	for k, v := range src {
		if v != "" {
			dst[k] = v
		}
	}
	return dst
}

func (s *Scraper) scrapeOnceAt(ctx context.Context, now time.Time, prelistedPods []corev1.Pod) map[string]string {
	out := make(map[string]string)
	// Scrape Configuration, Namespaces, and Kueue infrastructure BEFORE Nodes so
	// --full-anonymization registers all protected Namespace/Queue/Cohort/Flavor/Topology
	// names prior to sanitizing Node labels/taints/annotations.
	if s.shouldPeriodicScrapeKind("Configuration") {
		s.scrapeKueueConfiguration(ctx, now)
	}
	if s.shouldPeriodicScrapeKind("Namespace") {
		out["Namespace"], _ = s.scrapeNamespaces(ctx, now)
	}
	if s.kueueClient != nil {
		for _, b := range s.kueueInfraBindings() {
			if s.shouldPeriodicScrapeKind(b.kind) {
				out[b.kind], _ = b.scrape(ctx, now)
			}
		}
	}
	if s.shouldPeriodicScrapeKind("Node") {
		out["Node"], _ = s.scrapeNodes(ctx, now)
	}
	if s.shouldPeriodicScrapeKind("RuntimeClass") {
		s.scrapeRuntimeClasses(ctx, now)
	}
	if s.shouldPeriodicScrapeKind("PriorityClass") {
		s.scrapePriorityClasses(ctx, now)
	}
	if prelistedPods != nil || s.shouldPeriodicScrapeKind("Pod") {
		s.scrapeScheduledAndRunningPodsWithSnapshot(ctx, now, now, 0, prelistedPods)
	}
	_ = s.syncLogs()
	return out
}

func (s *Scraper) newInfraEvent(ts time.Time, eventType EventType, payload any) InfraEvent {
	return InfraEvent{
		Timestamp:   ts,
		EventType:   eventType,
		ClusterName: s.cfg.ClusterName,
		Payload:     payload,
	}
}

func cloneMapExcluding(src map[string]any, exclude ...string) map[string]any {
	out := make(map[string]any, len(src))
	for k, v := range src {
		if slices.Contains(exclude, k) {
			continue
		}
		out[k] = v
	}
	return out
}

func normalizeMapForDigest(m map[string]any) map[string]any {
	if m == nil {
		return nil
	}
	norm := make(map[string]any, len(m))
	for k, v := range m {
		norm[k] = v
	}
	if meta, ok := norm["metadata"].(map[string]any); ok {
		norm["metadata"] = cloneMapExcluding(meta, "resourceVersion", "generation")
	}
	kind, _ := norm["kind"].(string)
	if kind == "Node" {
		if spec, ok := norm["spec"].(map[string]any); ok {
			if taints, ok := spec["taints"].([]any); ok && len(taints) > 0 {
				specCopy := cloneMapExcluding(spec)
				cleanTaints := make([]any, 0, len(taints))
				for _, item := range taints {
					if tm, ok := item.(map[string]any); ok {
						cleanTaints = append(cleanTaints, cloneMapExcluding(tm, "timeAdded"))
					} else {
						cleanTaints = append(cleanTaints, item)
					}
				}
				sort.Slice(cleanTaints, func(i, j int) bool {
					ti, _ := cleanTaints[i].(map[string]any)
					tj, _ := cleanTaints[j].(map[string]any)
					ki, _ := ti["key"].(string)
					kj, _ := tj["key"].(string)
					if ki != kj {
						return ki < kj
					}
					ei, _ := ti["effect"].(string)
					ej, _ := tj["effect"].(string)
					if ei != ej {
						return ei < ej
					}
					vi, _ := ti["value"].(string)
					vj, _ := tj["value"].(string)
					return vi < vj
				})
				specCopy["taints"] = cleanTaints
				norm["spec"] = specCopy
			}
		}
	}
	if st, ok := norm["status"].(map[string]any); ok {
		if conds, ok := st["conditions"].([]any); ok {
			stCopy := cloneMapExcluding(st)
			cleanConds := make([]any, 0, len(conds))
			for _, item := range conds {
				if cm, ok := item.(map[string]any); ok {
					cleanConds = append(cleanConds, cloneMapExcluding(cm, "lastHeartbeatTime", "lastTransitionTime"))
				} else {
					cleanConds = append(cleanConds, item)
				}
			}
			sort.Slice(cleanConds, func(i, j int) bool {
				ci, _ := cleanConds[i].(map[string]any)
				cj, _ := cleanConds[j].(map[string]any)
				ti, _ := ci["type"].(string)
				tj, _ := cj["type"].(string)
				return ti < tj
			})
			stCopy["conditions"] = cleanConds
			norm["status"] = stCopy
		}
	}
	return norm
}

func canonicalDigest(payload any) string {
	// Fast path for flat typed structs without volatile k8s metadata/conditions (ScrapedPodPayload, DeploymentStrategy).
	switch v := payload.(type) {
	case ScrapedPodPayload:
		raw, err := json.Marshal(v)
		if err != nil {
			return ""
		}
		sum := sha256.Sum256(raw)
		return hex.EncodeToString(sum[:])
	case *ScrapedPodPayload:
		if v == nil {
			return ""
		}
		raw, err := json.Marshal(v)
		if err != nil {
			return ""
		}
		sum := sha256.Sum256(raw)
		return hex.EncodeToString(sum[:])
	case map[string]any:
		raw, err := json.Marshal(normalizeMapForDigest(v))
		if err != nil {
			return ""
		}
		sum := sha256.Sum256(raw)
		return hex.EncodeToString(sum[:])
	default:
		raw, err := json.Marshal(payload)
		if err != nil {
			return ""
		}
		sum := sha256.Sum256(raw)
		return hex.EncodeToString(sum[:])
	}
}

func parseResourceVersion(rv string) uint64 {
	if rv == "" {
		return 0
	}
	v, err := strconv.ParseUint(rv, 10, 64)
	if err != nil {
		return 0
	}
	return v
}

func isOlderRV(candRV, cachedRV string) bool {
	if candRV == "" || cachedRV == "" || candRV == "0" || cachedRV == "0" {
		return false
	}
	candNum, err1 := strconv.ParseUint(candRV, 10, 64)
	cachedNum, err2 := strconv.ParseUint(cachedRV, 10, 64)
	if err1 != nil || err2 != nil {
		return false
	}
	return candNum < cachedNum
}

func extractResourceVersionFromPayload(payload any) string {
	m, ok := payload.(map[string]any)
	if !ok {
		return ""
	}
	meta, ok := m["metadata"].(map[string]any)
	if !ok {
		return ""
	}
	rv, _ := meta["resourceVersion"].(string)
	return rv
}

func isSnapshotStale(listStartedAt time.Time, listRV uint64, eventTime time.Time, eventRV uint64) bool {
	if listRV > 0 && eventRV > 0 {
		if listRV < eventRV {
			return true
		}
		if listRV > eventRV {
			return false
		}
	}
	if !listStartedAt.IsZero() && !eventTime.IsZero() && listStartedAt.Before(eventTime) {
		return true
	}
	return false
}

func snapshotStartTime(now time.Time) time.Time {
	start := now
	if before := time.Now().UTC(); before.Before(start) {
		start = before
	}
	return start
}

func (s *Scraper) reconcileInfraKind(kind string, now time.Time, current map[string]cachedObject) {
	s.reconcileInfraKindAt(kind, now, now, 0, current)
}

func (s *Scraper) reconcileInfraKindAt(kind string, now, listStartedAt time.Time, listRV uint64, current map[string]cachedObject) {
	var (
		events []InfraEvent
		seq    uint64
		hasSeq bool
	)

	s.mu.Lock()
	prevMap, ok := s.infraCache[kind]
	if !ok {
		prevMap = make(map[string]cachedObject)
		s.infraCache[kind] = prevMap
	}
	delMap, ok := s.deletedInfra[kind]
	if !ok {
		delMap = make(map[string]infraTombstone)
		s.deletedInfra[kind] = delMap
	}

	keys := make([]string, 0, len(current))
	for k := range current {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	for _, k := range keys {
		cur := current[k]
		if cur.observedAt.IsZero() {
			cur.observedAt = now
		}
		if cur.rv == 0 {
			cur.rv = parseResourceVersion(cur.resourceVersion)
		}
		if cur.rv == 0 {
			cur.rv = listRV
		}
		snapRV := listRV
		if snapRV == 0 {
			snapRV = cur.rv
		}
		prev, existed := prevMap[k]
		if !existed {
			if tomb, wasDeleted := delMap[k]; wasDeleted && isSnapshotStale(listStartedAt, snapRV, tomb.deletedAt, tomb.rv) {
				continue
			}
			delete(delMap, k)
			events = append(events, s.newInfraEvent(now, EventNew, cur.payload))
			prevMap[k] = cur
		} else {
			prevRV := prev.rv
			if prevRV == 0 {
				prevRV = parseResourceVersion(prev.resourceVersion)
			}
			if isSnapshotStale(listStartedAt, snapRV, prev.observedAt, prevRV) || isOlderRV(cur.resourceVersion, prev.resourceVersion) {
				continue
			}
			if prev.digest != cur.digest {
				events = append(events, s.newInfraEvent(now, EventUpdate, cur.payload))
				prevMap[k] = cur
			} else {
				if cur.observedAt.After(prev.observedAt) {
					prev.observedAt = cur.observedAt
				}
				if cur.rv > prev.rv {
					prev.rv = cur.rv
				}
				if cur.resourceVersion != "" && !isOlderRV(cur.resourceVersion, prev.resourceVersion) {
					prev.resourceVersion = cur.resourceVersion
				}
				if cur.rawSig != "" {
					prev.rawSig = cur.rawSig
					prev.rawSigGen = cur.rawSigGen
				}
				prevMap[k] = prev
			}
		}
	}

	var deletedKeys []string
	for k := range prevMap {
		if _, stillExists := current[k]; !stillExists {
			deletedKeys = append(deletedKeys, k)
		}
	}
	sort.Strings(deletedKeys)
	for _, k := range deletedKeys {
		prev := prevMap[k]
		prevRV := prev.rv
		if prevRV == 0 {
			prevRV = parseResourceVersion(prev.resourceVersion)
		}
		if isSnapshotStale(listStartedAt, listRV, prev.observedAt, prevRV) {
			// Object was added/updated by a real-time watch after this List() began; do not emit false Deleted.
			continue
		}
		events = append(events, s.newInfraEvent(now, EventDeleted, prev.payload))
		delete(prevMap, k)
		delMap[k] = infraTombstone{deletedAt: now, rv: max(prevRV, listRV)}
	}
	if len(deletedKeys) > 0 {
		s.maybePruneTombstonesLocked(now, len(delMap))
	}
	if len(events) > 0 {
		seq = s.allocInfraSeqLocked()
		hasSeq = true
	}
	s.mu.Unlock()

	if hasSeq {
		s.commitInfraEvents(seq, kind+" event", events)
	}
}

func scrapeInfraList[T any](
	s *Scraper,
	kind string,
	now time.Time,
	listFn func() ([]T, string, error),
	buildFn func(*T) (key, name, ns, rv string, payload map[string]any, include bool),
) (string, error) {
	return scrapeInfraListWithReconcile(
		s,
		kind,
		now,
		listFn,
		func(items []T, ts, listStartedAt time.Time, rv string) string {
			return reconcileInfraItems(s, kind, ts, listStartedAt, rv, items, nil, buildFn)
		},
	)
}

func scrapeInfraListWithReconcile[T any](
	s *Scraper,
	kind string,
	now time.Time,
	listFn func() ([]T, string, error),
	reconcileFn func(items []T, now, listStartedAt time.Time, rv string) string,
) (string, error) {
	listStartedAt := snapshotStartTime(now)
	items, rv, err := listFn()
	if err != nil {
		if apierrors.IsNotFound(err) || apierrors.IsForbidden(err) {
			s.logUnavailableOnce(kind, "listing", err)
		} else {
			log.Printf("WARN failed to list %s: %v", kind, err)
		}
		return "", err
	}
	return reconcileFn(items, now, listStartedAt, rv), nil
}

func reconcileInfraItems[T any](
	s *Scraper,
	kind string,
	now time.Time,
	listStartedAt time.Time,
	rv string,
	items []T,
	preRegisterFn func([]T),
	buildFn func(*T) (key, name, ns, rv string, payload map[string]any, include bool),
) string {
	s.clearUnavailable(kind)
	if preRegisterFn != nil {
		preRegisterFn(items)
	}
	listRV := parseResourceVersion(rv)
	current := make(map[string]cachedObject, len(items))
	for i := range items {
		key, name, ns, objRV, payload, include := buildFn(&items[i])
		if !include || key == "" || payload == nil {
			continue
		}
		current[key] = cachedObject{
			name:            name,
			namespace:       ns,
			digest:          canonicalDigest(payload),
			resourceVersion: objRV,
			rv:              parseResourceVersion(objRV),
			observedAt:      now,
			payload:         payload,
		}
	}
	s.reconcileInfraKindAt(kind, now, listStartedAt, listRV, current)
	return listRVOrZero(rv)
}

func sanitizeInfraWatchPayload(eventType watch.EventType, sanitize func() map[string]any) (payload any, delPayloadFn func() any, ok bool) {
	switch eventType {
	case watch.Added, watch.Modified:
		if p := sanitize(); p != nil {
			return p, nil, true
		}
		return nil, nil, false
	case watch.Deleted:
		return nil, func() any {
			if p := sanitize(); p != nil {
				return p
			}
			return nil
		}, true
	default:
		return nil, nil, false
	}
}

func (s *Scraper) handleInfraObjectWatchEventAt(
	eventType watch.EventType,
	kind string,
	cacheKey string,
	name string,
	namespace string,
	payload any,
	now time.Time,
) {
	s.handleInfraWatchEventAt(eventType, kind, cacheKey, name, namespace, extractResourceVersionFromPayload(payload), payload, nil, now)
}

func (s *Scraper) handleInfraWatchEventAt(
	eventType watch.EventType,
	kind string,
	cacheKey string,
	name string,
	namespace string,
	rv string,
	payload any,
	delPayloadFn func() any,
	now time.Time,
) {
	s.handleInfraWatchEventWithRawSigAt(eventType, kind, cacheKey, name, namespace, rv, payload, delPayloadFn, "", 0, now)
}

func (s *Scraper) handleInfraWatchEventWithRawSigAt(
	eventType watch.EventType,
	kind string,
	cacheKey string,
	name string,
	namespace string,
	rv string,
	payload any,
	delPayloadFn func() any,
	rawSig string,
	rawSigGen uint64,
	now time.Time,
) {
	if cacheKey == "" {
		return
	}
	switch eventType {
	case watch.Added, watch.Modified:
		if payload == nil {
			return
		}
	case watch.Deleted:
		if payload == nil && delPayloadFn == nil {
			return
		}
	default:
		return
	}
	// Compute digest and RV outside s.mu so other watcher goroutines never stall.
	if rv == "" && payload != nil {
		rv = extractResourceVersionFromPayload(payload)
	}
	eventRV := parseResourceVersion(rv)
	var digest string
	if eventType == watch.Added || eventType == watch.Modified {
		digest = canonicalDigest(payload)
	}

	var (
		ev           *InfraEvent
		seq          uint64
		hasSeq       bool
		needDelBuild bool
	)
	s.mu.Lock()
	kindCache, ok := s.infraCache[kind]
	if !ok {
		kindCache = make(map[string]cachedObject)
		s.infraCache[kind] = kindCache
	}
	delMap, ok := s.deletedInfra[kind]
	if !ok {
		delMap = make(map[string]infraTombstone)
		s.deletedInfra[kind] = delMap
	}
	switch eventType {
	case watch.Added, watch.Modified:
		prev, existed := kindCache[cacheKey]
		if existed && isOlderRV(rv, prev.resourceVersion) {
			s.mu.Unlock()
			return
		}
		if !existed {
			if tomb, wasDeleted := delMap[cacheKey]; wasDeleted && eventRV > 0 && tomb.rv > 0 && eventRV <= tomb.rv {
				s.mu.Unlock()
				return
			}
			delete(delMap, cacheKey)
			kindCache[cacheKey] = cachedObject{
				name:            name,
				namespace:       namespace,
				digest:          digest,
				rawSig:          rawSig,
				rawSigGen:       rawSigGen,
				resourceVersion: rv,
				rv:              eventRV,
				observedAt:      now,
				payload:         payload,
			}
			evVal := s.newInfraEvent(now, EventNew, payload)
			ev = &evVal
			seq = s.allocInfraSeqLocked()
			hasSeq = true
		} else if prev.digest != digest {
			delete(delMap, cacheKey)
			kindCache[cacheKey] = cachedObject{
				name:            name,
				namespace:       namespace,
				digest:          digest,
				rawSig:          rawSig,
				rawSigGen:       rawSigGen,
				resourceVersion: rv,
				rv:              eventRV,
				observedAt:      now,
				payload:         payload,
			}
			evVal := s.newInfraEvent(now, EventUpdate, payload)
			ev = &evVal
			seq = s.allocInfraSeqLocked()
			hasSeq = true
		} else {
			delete(delMap, cacheKey)
			if rv != "" {
				prev.resourceVersion = rv
			}
			if eventRV > prev.rv {
				prev.rv = eventRV
			}
			if rawSig != "" {
				prev.rawSig = rawSig
				prev.rawSigGen = rawSigGen
			}
			prev.observedAt = now
			kindCache[cacheKey] = prev
		}
	case watch.Deleted:
		tombRV := eventRV
		if prev, existed := kindCache[cacheKey]; existed {
			if prev.rv > tombRV {
				tombRV = prev.rv
			}
			delete(kindCache, cacheKey)
			evVal := s.newInfraEvent(now, EventDeleted, prev.payload)
			ev = &evVal
			seq = s.allocInfraSeqLocked()
			hasSeq = true
		} else if !s.isDuplicateInfraDeleteLocked(delMap, cacheKey, eventRV, now) {
			if payload != nil {
				evVal := s.newInfraEvent(now, EventDeleted, payload)
				ev = &evVal
			} else {
				needDelBuild = true
			}
			seq = s.allocInfraSeqLocked()
			hasSeq = true
		}
		if prevTomb, ok := delMap[cacheKey]; ok && prevTomb.rv > tombRV {
			tombRV = prevTomb.rv
		}
		delMap[cacheKey] = infraTombstone{deletedAt: now, rv: tombRV}
		s.maybePruneTombstonesLocked(now, len(delMap))
	}
	s.mu.Unlock()

	if needDelBuild {
		if delPayload := delPayloadFn(); delPayload != nil {
			evVal := s.newInfraEvent(now, EventDeleted, delPayload)
			ev = &evVal
		}
	}
	if hasSeq {
		var batch []InfraEvent
		if ev != nil {
			batch = []InfraEvent{*ev}
		}
		s.commitInfraEvents(seq, kind+" watch event", batch)
	}
}
