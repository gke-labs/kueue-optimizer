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
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/selection"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	jobsetclientset "sigs.k8s.io/jobset/client-go/clientset/versioned"
	kueueclientset "sigs.k8s.io/kueue/client-go/clientset/versioned"
)

// NewScraper initializes a new Scraper with the given clients and configuration.
func NewScraper(
	cfg Config,
	kubeClient kubernetes.Interface,
	kueueClient kueueclientset.Interface,
	jobsetClient jobsetclientset.Interface,
	dynamicClient dynamic.Interface,
	infraLog *JSONEventLog,
	workflowsLog *JSONEventLog,
	execTimeLog *JSONEventLog,
) *Scraper {
	if cfg.PauseImage == "" {
		cfg.PauseImage = DefaultPauseImage
	}
	if cfg.Interval <= 0 {
		cfg.Interval = 60 * time.Second
	}
	if !cfg.DisableKueueConfig {
		if cfg.KueueNamespace == "" {
			cfg.KueueNamespace = DefaultKueueNamespace
		}
		if cfg.KueueConfigMapName == "" {
			cfg.KueueConfigMapName = DefaultKueueConfigMapName
		}
	}
	var hasher SensitiveDataHasher = NoopHasher{}
	if cfg.HashNames || cfg.FullAnonymization || cfg.StrictAnonymization {
		hasher = NewSensitiveDataHasherWithOptions(HasherOptions{
			ExtraLabels:         cfg.ExtraHashLabels,
			AllowPlainLabels:    cfg.AllowPlainLabels,
			LabelAllowlistMode:  cfg.HashAllLabels,
			HashLabelKeys:       cfg.HashLabelKeys,
			Salt:                cfg.HashSalt,
			FullAnonymization:   cfg.FullAnonymization,
			StrictAnonymization: cfg.StrictAnonymization,
			RecordDictionary:    cfg.DictionaryFile != "",
		})
	}
	kueueNS := cfg.KueueNamespace
	if kueueNS == "" {
		kueueNS = DefaultKueueNamespace
	}
	excludedNS := []string{"kube-system"}
	if kueueNS != "kube-system" {
		excludedNS = append(excludedNS, kueueNS)
	}
	defaultNSReq, err := labels.NewRequirement("kubernetes.io/metadata.name", selection.NotIn, excludedNS)
	if err != nil {
		log.Printf("WARN invalid KueueNamespace %q for default namespace selector (%v); falling back to %q", kueueNS, err, DefaultKueueNamespace)
		if cfg.KueueNamespace != "" {
			cfg.KueueNamespace = DefaultKueueNamespace
		}
		defaultNSReq, err = labels.NewRequirement("kubernetes.io/metadata.name", selection.NotIn, []string{"kube-system", DefaultKueueNamespace})
		if err != nil {
			panic(fmt.Sprintf("invalid built-in default namespace selector: %v", err))
		}
	}
	defaultNSSel := labels.NewSelector().Add(*defaultNSReq)

	s := &Scraper{
		cfg:                         cfg,
		hasher:                      hasher,
		kubeClient:                  kubeClient,
		kueueClient:                 kueueClient,
		jobsetClient:                jobsetClient,
		dynamicClient:               dynamicClient,
		infraLog:                    infraLog,
		workflowsLog:                workflowsLog,
		execTimeLog:                 execTimeLog,
		loggedUnavailable:           make(map[string]bool),
		unavailableUntil:            make(map[string]time.Time),
		activeWatchKinds:            make(map[string]bool),
		infraCache:                  make(map[string]map[string]cachedObject),
		deletedInfra:                make(map[string]map[string]infraTombstone),
		podStates:                   make(map[string]*trackedPodState),
		deletedPods:                 make(map[string]podDeletionTombstone),
		deletedPodUIDs:              make(map[string]time.Time),
		tombstoneRetention:          defaultTombstoneRetention,
		workflowStates:              make(map[string]*trackedWorkflowState),
		podGroupToPods:              make(map[string]map[string]struct{}),
		ownerStates:                 make(map[string]WorkloadState),
		deploymentWlStates:          make(map[string]map[string]WorkloadState),
		lwsWlStates:                 make(map[string]map[string]WorkloadState),
		ownerToWorkload:             make(map[string]string),
		workloadToOwner:             make(map[string]workloadOwnerRef),
		workloadOwnerKeys:           make(map[string][]string),
		prebuiltWorkloadToOwner:     make(map[string]workloadOwnerRef),
		ownerMultiKueue:             make(map[string]workflowLinkMeta),
		ownerUIDs:                   make(map[string]string),
		ownerDurationHints:          make(map[string]durationHints),
		workloadOrigin:              make(map[string]string),
		workloadIsTAS:               make(map[string]bool),
		workloadPodSets:             make(map[string][]string),
		jobSetQueues:                make(map[string]string),
		jobToJobSet:                 make(map[string]string),
		rayClusterToRayJob:          make(map[string]string),
		deploymentUIDToKey:          make(map[string]string),
		activeDeploymentUID:         make(map[string]string),
		deletedDeploymentUIDs:       make(map[string]string),
		activeLWSUID:                make(map[string]string),
		deletedLWSUIDs:              make(map[string]string),
		replicaSetToDeployment:      make(map[string]string),
		replicaSetToDeploymentUID:   make(map[string]string),
		replicaSetsByNS:             make(map[string]map[string]struct{}),
		nonDeploymentReplicaSets:    make(map[string]bool),
		podToReplicaSet:             make(map[string]string),
		replicaSetToPods:            make(map[string]map[string]struct{}),
		podToDeployment:             make(map[string]string),
		podToDeploymentUID:          make(map[string]string),
		nonDeploymentPods:           make(map[string]bool),
		workloadStates:              make(map[string]*workloadExecState),
		preFinishedWorkloads:        make(map[string]string),
		defaultNamespaceSelector:    defaultNSSel,
		namespaceLabels:             make(map[string]map[string]string),
		inScopeNamespaces:           make(map[string]bool),
		namespaceLabelFetchAt:       make(map[string]time.Time),
		namespaceLabelFetchInFlight: make(map[string]chan struct{}),
		unmanagedPods:               make(map[string]unmanagedPodUsage),
		unmanagedNodeAgg:            make(map[string]*unmanagedNodeAggState),
	}
	s.infraWriter = newOrderedLogWriter(&s.infraLog, cfg.InfraFile, s.recordIOError)
	s.workflowsWriter = newOrderedLogWriter(&s.workflowsLog, cfg.WorkflowsFile, s.recordIOError)
	s.execTimeWriter = newOrderedLogWriter(&s.execTimeLog, cfg.ExecutionTimeFile, s.recordIOError)
	return s
}

func (s *Scraper) recordIOError(err error) {
	if err == nil {
		return
	}
	s.mu.Lock()
	if s.ioErr == nil {
		s.ioErr = err
	}
	cancel := s.cancelRun
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (s *Scraper) ioError() error {
	s.mu.Lock()
	recorded := s.ioErr
	s.mu.Unlock()
	var errs []error
	if recorded != nil {
		errs = append(errs, recorded)
	}
	if sErr := SanitizeError(s.hasher); sErr != nil && !errors.Is(recorded, sErr) {
		errs = append(errs, sErr)
	}
	for _, l := range []*JSONEventLog{s.infraLog, s.workflowsLog, s.execTimeLog} {
		if l != nil {
			if err := l.Err(); err != nil && !errors.Is(recorded, err) {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}

func (s *Scraper) baseCtx() context.Context {
	s.mu.Lock()
	ctx := s.runCtx
	s.mu.Unlock()
	if ctx != nil {
		return ctx
	}
	return context.Background()
}

func (s *Scraper) getStartupTime() time.Time {
	s.mu.Lock()
	t := s.startupTime
	s.mu.Unlock()
	return t
}

func (s *Scraper) allocInfraSeqLocked() uint64 {
	seq := s.nextInfraSeq
	s.nextInfraSeq++
	return seq
}

func (s *Scraper) allocWorkflowSeqLocked() uint64 {
	seq := s.nextWorkflowSeq
	s.nextWorkflowSeq++
	return seq
}

func (s *Scraper) allocExecTimeSeqLocked() uint64 {
	seq := s.nextExecTimeSeq
	s.nextExecTimeSeq++
	return seq
}

func (s *Scraper) commitInfraEvents(seq uint64, label string, events []InfraEvent) {
	s.infraWriter.commit(seq, label, marshalEvents(events, label, s.recordIOError))
}

func (s *Scraper) commitWorkflowEvents(seq uint64, label string, events []WorkflowEvent) {
	s.workflowsWriter.commit(seq, label, marshalEvents(events, label, s.recordIOError))
}

func (s *Scraper) commitExecTimeEvents(seq uint64, label string, events []ExecutionTimeEvent) {
	s.execTimeWriter.commit(seq, label, marshalEvents(events, label, s.recordIOError))
}

func (s *Scraper) logUnavailableOnce(kind, action string, err error) {
	s.mu.Lock()
	already := s.loggedUnavailable[kind]
	if !already {
		s.loggedUnavailable[kind] = true
	}
	s.unavailableUntil[kind] = time.Now().UTC().Add(watchUnavailableBackoff)
	s.mu.Unlock()
	if already {
		return
	}
	if apierrors.IsForbidden(err) {
		log.Printf("WARN RBAC forbidden (403) while %s %s; will retry periodically (%v)", action, kind, err)
	} else if apierrors.IsNotFound(err) {
		log.Printf("INFO resource/CRD %s not found (404) while %s; will retry periodically", kind, action)
	}
}

func (s *Scraper) clearUnavailable(kind string) {
	s.mu.Lock()
	delete(s.loggedUnavailable, kind)
	delete(s.unavailableUntil, kind)
	s.mu.Unlock()
}

func (s *Scraper) setWatchActive(kind string, active bool) {
	s.mu.Lock()
	if active {
		s.activeWatchKinds[kind] = true
	} else {
		delete(s.activeWatchKinds, kind)
	}
	s.mu.Unlock()
}

func (s *Scraper) shouldPeriodicScrapeKind(kind string) bool {
	now := time.Now().UTC()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.runCtx != nil && s.runCtx.Err() != nil {
		return false
	}
	if s.activeWatchKinds[kind] {
		return false
	}
	if until, ok := s.unavailableUntil[kind]; ok && now.Before(until) {
		return false
	}
	return true
}

func (s *Scraper) addPodGroupMemberLocked(ns, pgName, podName string) {
	if ns == "" || pgName == "" || podName == "" {
		return
	}
	pgKey := "PodGroup/" + ns + "/" + pgName
	podWfKey := "Pod/" + ns + "/" + podName
	members := s.podGroupToPods[pgKey]
	if members == nil {
		members = make(map[string]struct{})
		s.podGroupToPods[pgKey] = members
	}
	members[podWfKey] = struct{}{}
}

func (s *Scraper) removePodGroupMemberLocked(ns, pgName, podName string) int {
	if ns == "" || pgName == "" || podName == "" {
		return 0
	}
	pgKey := "PodGroup/" + ns + "/" + pgName
	podWfKey := "Pod/" + ns + "/" + podName
	members := s.podGroupToPods[pgKey]
	if members == nil {
		return 0
	}
	delete(members, podWfKey)
	if len(members) == 0 {
		delete(s.podGroupToPods, pgKey)
		return 0
	}
	return len(members)
}

func (s *Scraper) isDuplicateInfraDeleteLocked(delMap map[string]infraTombstone, key string, eventRV uint64, now time.Time) bool {
	if len(delMap) == 0 {
		return false
	}
	tomb, ok := delMap[key]
	if !ok {
		return false
	}
	ttl := s.tombstoneRetention
	if ttl <= 0 {
		ttl = defaultTombstoneRetention
	}
	if !tomb.deletedAt.IsZero() && now.Sub(tomb.deletedAt) > ttl {
		delete(delMap, key)
		return false
	}
	if eventRV > 0 && tomb.rv > 0 {
		return eventRV <= tomb.rv
	}
	return true
}

func (s *Scraper) setReplicaSetDeploymentLocked(rsKey, ns, rsName, depName, depUID string) {
	s.replicaSetToDeployment[rsKey] = depName
	if depUID != "" {
		s.replicaSetToDeploymentUID[rsKey] = depUID
	} else {
		delete(s.replicaSetToDeploymentUID, rsKey)
	}
	delete(s.nonDeploymentReplicaSets, rsKey)
	if ns != "" && rsName != "" {
		nsSet := s.replicaSetsByNS[ns]
		if nsSet == nil {
			nsSet = make(map[string]struct{})
			s.replicaSetsByNS[ns] = nsSet
		}
		nsSet[rsName] = struct{}{}
	}
}

func (s *Scraper) deleteReplicaSetLocked(rsKey, ns, rsName string) {
	delete(s.replicaSetToDeployment, rsKey)
	delete(s.replicaSetToDeploymentUID, rsKey)
	delete(s.nonDeploymentReplicaSets, rsKey)
	if nsSet := s.replicaSetsByNS[ns]; nsSet != nil {
		delete(nsSet, rsName)
		if len(nsSet) == 0 {
			delete(s.replicaSetsByNS, ns)
		}
	}
	if pods := s.replicaSetToPods[rsKey]; len(pods) == 0 {
		delete(s.replicaSetToPods, rsKey)
	}
}

func (s *Scraper) setPodReplicaSetLocked(podKey, ns, rsName string) {
	if prevRS := s.podToReplicaSet[podKey]; prevRS != "" && prevRS != rsName {
		prevKey := ns + "/" + prevRS
		if pods := s.replicaSetToPods[prevKey]; pods != nil {
			delete(pods, podKey)
			if len(pods) == 0 {
				delete(s.replicaSetToPods, prevKey)
			}
		}
	}
	s.podToReplicaSet[podKey] = rsName
	rsKey := ns + "/" + rsName
	pods := s.replicaSetToPods[rsKey]
	if pods == nil {
		pods = make(map[string]struct{})
		s.replicaSetToPods[rsKey] = pods
	}
	pods[podKey] = struct{}{}
}

func (s *Scraper) cleanupPodOwnershipLocked(podKey string) {
	if rsName := s.podToReplicaSet[podKey]; rsName != "" {
		if ns, _, ok := strings.Cut(podKey, "/"); ok {
			rsKey := ns + "/" + rsName
			if pods := s.replicaSetToPods[rsKey]; pods != nil {
				delete(pods, podKey)
				if len(pods) == 0 {
					delete(s.replicaSetToPods, rsKey)
				}
			}
		}
		delete(s.podToReplicaSet, podKey)
	}
	delete(s.podToDeployment, podKey)
	delete(s.podToDeploymentUID, podKey)
	delete(s.nonDeploymentPods, podKey)
}

func recordDeletedUIDLocked(dst map[string]string, uid, nsName string) {
	if dst == nil || uid == "" {
		return
	}
	if len(dst) >= maxDeletedDeploymentUID {
		// Evict oldest arbitrary chunk to keep memory bounded on long-lived clusters.
		removed := 0
		for k := range dst {
			delete(dst, k)
			removed++
			if removed >= maxDeletedDeploymentUID/4 {
				break
			}
		}
	}
	dst[uid] = nsName
}

func (s *Scraper) recordDeletedDeploymentUIDLocked(uid, depNSName string) {
	recordDeletedUIDLocked(s.deletedDeploymentUIDs, uid, depNSName)
}

func (s *Scraper) pruneDeletedPodUIDsLocked(now time.Time) {
	cutoff := now.Add(-deletedPodUIDRetention)
	for k, ts := range s.deletedPodUIDs {
		if ts.Before(cutoff) {
			delete(s.deletedPodUIDs, k)
		}
	}
}

func writeFileAtomic(path string, data []byte, perm os.FileMode) error {
	if path == "" {
		return nil
	}
	dir := filepath.Dir(path)
	if dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return fmt.Errorf("create directory for %s: %w", path, err)
		}
	} else {
		dir = "."
	}
	if info, err := os.Lstat(path); err == nil && info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("refusing to overwrite symlink %s", path)
	}
	f, err := os.CreateTemp(dir, "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return fmt.Errorf("create temp file for %s: %w", path, err)
	}
	tmpPath := f.Name()
	cleanupTmp := func() {
		_ = f.Close()
		_ = os.Remove(tmpPath)
	}
	if err := f.Chmod(perm); err != nil {
		cleanupTmp()
		return fmt.Errorf("chmod temp file %s: %w", tmpPath, err)
	}
	if _, err := f.Write(data); err != nil {
		cleanupTmp()
		return fmt.Errorf("write temp file %s: %w", tmpPath, err)
	}
	if err := f.Sync(); err != nil {
		cleanupTmp()
		return fmt.Errorf("sync temp file %s: %w", tmpPath, err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("close temp file %s: %w", tmpPath, err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("rename file %s -> %s: %w", tmpPath, path, err)
	}
	return nil
}

func writeReadyMarkerFile(path string, t0 time.Time, clusterName string) error {
	if path == "" {
		return nil
	}
	doc := struct {
		Ready       bool      `json:"ready"`
		T0          time.Time `json:"t0"`
		ClusterName string    `json:"clusterName,omitempty"`
	}{
		Ready:       true,
		T0:          t0.UTC(),
		ClusterName: clusterName,
	}
	raw, err := json.Marshal(doc)
	if err != nil {
		return fmt.Errorf("marshal ready marker: %w", err)
	}
	raw = append(raw, '\n')
	return writeFileAtomic(path, raw, 0o600)
}

func formatDictionaryLines(entries []DictionaryEntry) ([]byte, error) {
	var b strings.Builder
	for _, entry := range entries {
		if entry.Anonymized == "" || entry.Original == "" ||
			!isValidDictionaryLineValue(entry.Anonymized) ||
			strings.ContainsRune(entry.Anonymized, ' ') ||
			!isValidDictionaryLineValue(entry.Original) {
			return nil, fmt.Errorf("invalid dictionary entry (%q, %q): contains whitespace or control characters", entry.Anonymized, entry.Original)
		}
		_, _ = fmt.Fprintf(&b, "%s %s\n", entry.Anonymized, entry.Original)
	}
	return []byte(b.String()), nil
}

func writeDictionaryFileAtomic(path string, entries []DictionaryEntry) error {
	if path == "" {
		return nil
	}
	data, err := formatDictionaryLines(entries)
	if err != nil {
		return err
	}
	return writeFileAtomic(path, data, 0o600)
}

func appendDictionaryEntries(path string, newEntries []DictionaryEntry) (recreated bool, err error) {
	if path == "" || len(newEntries) == 0 {
		return false, nil
	}
	info, statErr := os.Lstat(path)
	if statErr != nil {
		if os.IsNotExist(statErr) {
			return true, nil
		}
		return false, fmt.Errorf("stat dictionary file %s: %w", path, statErr)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return false, fmt.Errorf("refusing to append to symlink dictionary file %s", path)
	}
	data, err := formatDictionaryLines(newEntries)
	if err != nil {
		return false, err
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return false, fmt.Errorf("open dictionary file %s for append: %w", path, err)
	}
	fInfo, fStatErr := f.Stat()
	if fStatErr != nil {
		_ = f.Close()
		return false, fmt.Errorf("fstat dictionary file %s: %w", path, fStatErr)
	}
	if !os.SameFile(info, fInfo) || !fInfo.Mode().IsRegular() {
		_ = f.Close()
		return false, fmt.Errorf("dictionary file %s changed concurrently or is not a regular file", path)
	}
	if fInfo.Mode().Perm() != 0o600 {
		if err := f.Chmod(0o600); err != nil {
			_ = f.Close()
			return false, fmt.Errorf("chmod dictionary file %s: %w", path, err)
		}
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return false, fmt.Errorf("append dictionary file %s: %w", path, err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return false, fmt.Errorf("sync dictionary file %s: %w", path, err)
	}
	if err := f.Close(); err != nil {
		return false, fmt.Errorf("close dictionary file %s: %w", path, err)
	}
	return false, nil
}

func (s *Scraper) syncDictionary() error {
	if s.cfg.DictionaryFile == "" {
		return nil
	}
	s.dictMu.Lock()
	defer s.dictMu.Unlock()
	if !s.dictWrittenOnce {
		delta, nextCursor := DictionaryNewEntriesSince(s.hasher, 0)
		if err := writeDictionaryFileAtomic(s.cfg.DictionaryFile, delta); err != nil {
			return err
		}
		s.lastDictCount = nextCursor
		s.dictWrittenOnce = true
		return nil
	}
	delta, nextCursor := DictionaryNewEntriesSince(s.hasher, s.lastDictCount)
	if len(delta) == 0 {
		return nil
	}
	needRecreate, err := appendDictionaryEntries(s.cfg.DictionaryFile, delta)
	if err != nil {
		return err
	}
	if needRecreate {
		fullEntries, fullCursor := DictionaryNewEntriesSince(s.hasher, 0)
		if err := writeDictionaryFileAtomic(s.cfg.DictionaryFile, fullEntries); err != nil {
			return err
		}
		s.lastDictCount = fullCursor
		return nil
	}
	s.lastDictCount = nextCursor
	return nil
}

func (s *Scraper) syncLogs() error {
	var errs []error
	for _, l := range []*JSONEventLog{s.infraLog, s.workflowsLog, s.execTimeLog} {
		if l != nil {
			if err := l.Sync(); err != nil {
				log.Printf("ERROR syncing %s: %v", l.path, err)
				s.recordIOError(err)
				errs = append(errs, err)
			}
		}
	}
	if err := s.syncDictionary(); err != nil {
		log.Printf("ERROR writing dictionary %s: %v", s.cfg.DictionaryFile, err)
		s.recordIOError(err)
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

func (s *Scraper) pruneExpiredTombstonesLocked(now time.Time) {
	ttl := s.tombstoneRetention
	if ttl <= 0 {
		ttl = defaultTombstoneRetention
	}
	cutoff := now.Add(-ttl)
	for k, tomb := range s.deletedPods {
		if !tomb.deletedAt.IsZero() && tomb.deletedAt.Before(cutoff) {
			delete(s.deletedPods, k)
		}
	}
	for kind, delMap := range s.deletedInfra {
		for k, tomb := range delMap {
			if !tomb.deletedAt.IsZero() && tomb.deletedAt.Before(cutoff) {
				delete(delMap, k)
			}
		}
		if len(delMap) == 0 {
			delete(s.deletedInfra, kind)
		}
	}
	s.pruneDeletedPodUIDsLocked(now)
	for ns, fetchedAt := range s.namespaceLabelFetchAt {
		if now.Sub(fetchedAt) >= 10*time.Second {
			delete(s.namespaceLabelFetchAt, ns)
		}
	}
	s.lastTombstonePrune = now
}

func (s *Scraper) maybePruneTombstonesLocked(now time.Time, mapLen int) {
	if mapLen <= tombstonePruneThreshold {
		return
	}
	ttl := s.tombstoneRetention
	if ttl <= 0 {
		ttl = defaultTombstoneRetention
	}
	minInterval := min(ttl/4, time.Minute)
	if !s.lastTombstonePrune.IsZero() && now.Sub(s.lastTombstonePrune) < minInterval {
		return
	}
	s.pruneExpiredTombstonesLocked(now)
}
