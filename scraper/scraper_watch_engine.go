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
	"fmt"
	"log"
	"math/rand/v2"
	"sort"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
)

func watchOptionsFromSentinel(rv string) metav1.ListOptions {
	if rv == "" || rv == "0" {
		return metav1.ListOptions{AllowWatchBookmarks: true}
	}
	return metav1.ListOptions{
		ResourceVersion:     rv,
		AllowWatchBookmarks: true,
	}
}

func isWatchExpiredError(err error) bool {
	return apierrors.IsResourceExpired(err) || apierrors.IsGone(err)
}

func extractWatchRVAndExpired(ev watch.Event) (string, bool, error) {
	if ev.Type == watch.Error {
		if ev.Object != nil {
			if statusErr := apierrors.FromObject(ev.Object); statusErr != nil {
				if isWatchExpiredError(statusErr) {
					return "", true, statusErr
				}
				return "", false, statusErr
			}
		}
		return "", false, fmt.Errorf("watch error event without status payload")
	}
	if metaObj, ok := ev.Object.(metav1.Object); ok && metaObj != nil {
		return metaObj.GetResourceVersion(), false, nil
	}
	return "", false, nil
}

type watchLoopConfig struct {
	name            string
	initialRV       string
	retryBackoff    time.Duration
	notFoundBackoff time.Duration
	logMissingCRD   string
	silentWatchErr  bool
	onReady         func()
	onUnavailable   func(action string, err error)
	onAvailable     func()
	onWatchState    func(active bool)
	relist          func(ctx context.Context) (string, error)
	watch           func(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error)
	handleEvent     func(ev watch.Event)
	sleep           func(ctx context.Context, d time.Duration)
}

type watchConsumeResult struct {
	nextRV   string
	expired  bool
	watchErr error
	events   int
	elapsed  time.Duration
}

func watchBackoffWithJitter(base time.Duration, attempt int) time.Duration {
	if base <= 0 {
		base = 2 * time.Second
	}
	if attempt < 1 {
		attempt = 1
	}
	shift := min(attempt-1, 4)
	d := base << shift
	if d <= 0 || d > maxWatchBackoff {
		d = maxWatchBackoff
	}
	if base > maxWatchBackoff {
		d = base
	}
	jitterFactor := 0.8 + rand.Float64()*0.4
	jittered := time.Duration(float64(d) * jitterFactor)
	if jittered <= 0 {
		return base
	}
	return jittered
}

func consumeWatch(ctx context.Context, w watch.Interface, currentRV string, handleEvent func(watch.Event)) watchConsumeResult {
	defer w.Stop()
	started := time.Now()
	rv := currentRV
	var events int
	for {
		select {
		case <-ctx.Done():
			return watchConsumeResult{nextRV: rv, events: events, elapsed: time.Since(started)}
		case ev, ok := <-w.ResultChan():
			if !ok {
				return watchConsumeResult{nextRV: rv, events: events, elapsed: time.Since(started)}
			}
			evRV, isExp, evErr := extractWatchRVAndExpired(ev)
			if isExp {
				return watchConsumeResult{expired: true, watchErr: evErr, events: events, elapsed: time.Since(started)}
			}
			if evErr != nil {
				return watchConsumeResult{nextRV: rv, watchErr: evErr, events: events, elapsed: time.Since(started)}
			}
			if evRV != "" {
				rv = evRV
			}
			events++
			if ev.Type == watch.Bookmark {
				continue
			}
			handleEvent(ev)
		}
	}
}

func runWatchLoop(ctx context.Context, cfg watchLoopConfig) {
	retryBackoff := cfg.retryBackoff
	if retryBackoff <= 0 {
		retryBackoff = 2 * time.Second
	}
	sleepFn := cfg.sleep
	if sleepFn == nil {
		sleepFn = sleepContext
	}
	signalReady := func() {
		if cfg.onReady != nil {
			cfg.onReady()
		}
	}
	loggedMissingCRD := false
	handleUnavailable := func(action string, err error) bool {
		if !apierrors.IsNotFound(err) && !apierrors.IsForbidden(err) {
			return false
		}
		if cfg.onUnavailable != nil {
			cfg.onUnavailable(action, err)
		} else if action == "listing" && apierrors.IsNotFound(err) && cfg.logMissingCRD != "" && !loggedMissingCRD {
			log.Printf("INFO CRD for %s (%s) is not installed on cluster; will retry periodically", cfg.name, cfg.logMissingCRD)
			loggedMissingCRD = true
		}
		backoff := cfg.notFoundBackoff
		if backoff <= 0 {
			backoff = retryBackoff
		}
		sleepFn(ctx, backoff)
		return true
	}
	rv := cfg.initialRV
	consecutiveFailures := 0
	consecutiveFast410s := 0

	for {
		if ctx.Err() != nil {
			return
		}
		if rv == "" {
			nextRV, err := cfg.relist(ctx)
			if err != nil {
				signalReady()
				if ctx.Err() != nil {
					return
				}
				if handleUnavailable("listing", err) {
					continue
				}
				log.Printf("WARN failed to list %s: %v", cfg.name, err)
				consecutiveFailures++
				sleepFn(ctx, watchBackoffWithJitter(retryBackoff, consecutiveFailures))
				continue
			}
			if cfg.onAvailable != nil {
				cfg.onAvailable()
			}
			if nextRV == "" {
				signalReady()
				if ctx.Err() != nil {
					return
				}
				consecutiveFailures++
				sleepFn(ctx, watchBackoffWithJitter(retryBackoff, consecutiveFailures))
				continue
			}
			loggedMissingCRD = false
			rv = nextRV
		}

		watchOpts := watchOptionsFromSentinel(rv)
		w, err := cfg.watch(ctx, watchOpts)
		if err != nil {
			signalReady()
			if ctx.Err() != nil {
				return
			}
			if isWatchExpiredError(err) {
				rv = ""
				consecutiveFast410s++
				if consecutiveFast410s >= 2 {
					sleepFn(ctx, watchBackoffWithJitter(retryBackoff, consecutiveFast410s-1))
				}
				continue
			}
			if handleUnavailable("watching", err) {
				continue
			}
			if !cfg.silentWatchErr {
				log.Printf("WARN failed to watch %s: %v", cfg.name, err)
			}
			consecutiveFast410s = 0
			consecutiveFailures++
			sleepFn(ctx, watchBackoffWithJitter(retryBackoff, consecutiveFailures))
			continue
		}
		if cfg.onAvailable != nil {
			cfg.onAvailable()
		}
		if cfg.onWatchState != nil {
			cfg.onWatchState(true)
		}
		signalReady()

		res := consumeWatch(ctx, w, rv, cfg.handleEvent)
		if ctx.Err() != nil {
			return
		}
		if cfg.onWatchState != nil {
			cfg.onWatchState(false)
		}
		if res.expired {
			rv = ""
			if res.events == 0 && res.elapsed < time.Second {
				consecutiveFast410s++
				if consecutiveFast410s >= 2 {
					sleepFn(ctx, watchBackoffWithJitter(retryBackoff, consecutiveFast410s-1))
				}
			} else {
				consecutiveFast410s = 0
				consecutiveFailures = 0
			}
			continue
		}
		rv = res.nextRV
		if res.watchErr != nil {
			if handleUnavailable("watching", res.watchErr) {
				continue
			}
			if !cfg.silentWatchErr {
				log.Printf("WARN watch %s received error: %v", cfg.name, res.watchErr)
			}
			consecutiveFast410s = 0
			consecutiveFailures++
			sleepFn(ctx, watchBackoffWithJitter(retryBackoff, consecutiveFailures))
			continue
		}
		if res.events == 0 && res.elapsed < time.Second {
			consecutiveFast410s = 0
			consecutiveFailures++
			sleepFn(ctx, watchBackoffWithJitter(retryBackoff, consecutiveFailures))
			continue
		}
		consecutiveFast410s = 0
		consecutiveFailures = 0
	}
}

func (s *Scraper) isPreT0Object(obj metav1.Object) bool {
	t0 := s.getStartupTime()
	if t0.IsZero() || obj == nil {
		return false
	}
	ct := obj.GetCreationTimestamp().Time
	// Kubernetes CreationTimestamp has 1-second resolution (RFC3339), so truncate t0
	// to seconds to avoid misclassifying workflows created in the first sub-second after t0.
	return !ct.IsZero() && ct.Before(t0.Truncate(time.Second))
}

func (s *Scraper) reconcileWorkflowDeletionsOnRelist(kind string, presentRawKeys map[string]bool, now time.Time) {
	var (
		deletedEvents []WorkflowEvent
		seq           uint64
		hasSeq        bool
	)
	s.mu.Lock()
	var keys []string
	for k, st := range s.workflowStates {
		if st.kind == kind && !presentRawKeys[k] {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	for _, k := range keys {
		st := s.workflowStates[k]
		delete(s.workflowStates, k)
		rawName := st.rawName
		if rawName == "" {
			if parts := strings.SplitN(k, "/", 3); len(parts) == 3 {
				rawName = parts[2]
			} else {
				rawName = st.name
			}
		}
		delete(s.ownerUIDs, k)
		if st.kind == "Pod" && st.podGroupName != "" {
			remaining := s.removePodGroupMemberLocked(st.namespace, st.podGroupName, rawName)
			if remaining == 0 {
				pgKey := "PodGroup/" + st.namespace + "/" + st.podGroupName
				delete(s.ownerMultiKueue, pgKey)
				delete(s.ownerDurationHints, pgKey)
				delete(s.ownerStates, pgKey)
				delete(s.ownerToWorkload, pgKey)
				if st.linkMeta.prebuiltWorkloadName != "" {
					delete(s.prebuiltWorkloadToOwner, st.namespace+"/"+st.linkMeta.prebuiltWorkloadName)
				}
			}
		} else {
			delete(s.ownerMultiKueue, k)
			delete(s.ownerDurationHints, k)
			if st.linkMeta.prebuiltWorkloadName != "" {
				delete(s.prebuiltWorkloadToOwner, st.namespace+"/"+st.linkMeta.prebuiltWorkloadName)
			}
		}
		switch st.kind {
		case "Deployment":
			s.clearDeploymentOwnershipLocked(k, st.namespace, rawName, "")
		case "Job":
			delete(s.jobToJobSet, st.namespace+"/"+rawName)
			delete(s.ownerToWorkload, k)
			delete(s.ownerStates, k)
		case "JobSet":
			delete(s.jobSetQueues, st.namespace+"/"+rawName)
			delete(s.ownerToWorkload, k)
			delete(s.ownerStates, k)
		case "RayCluster":
			delete(s.rayClusterToRayJob, st.namespace+"/"+rawName)
			delete(s.ownerToWorkload, k)
			delete(s.ownerStates, k)
		case "RayJob":
			delete(s.ownerToWorkload, k)
			delete(s.ownerStates, k)
		case "Pod":
			delete(s.ownerToWorkload, k)
			delete(s.ownerStates, k)
		case "LeaderWorkerSet":
			s.clearLWSOwnershipLocked(k, st.namespace, rawName, "")
		}

		wlState := st.workloadState
		if wlState == "" {
			wlState = WorkloadStateNotAdmitted
		}
		wfPayload := s.buildWorkflowPayload(st.kind, st.name, st.namespace, st.creationTime, st.localQueueName, st.lastPayload, st.linkMeta, st.deployEventMeta(), nil)
		deletedEvents = append(deletedEvents, WorkflowEvent{
			Timestamp:     now,
			EventType:     EventDeleted,
			ClusterName:   s.cfg.ClusterName,
			WorkloadState: wlState,
			Payload:       wfPayload,
		})
	}
	if len(deletedEvents) > 0 {
		seq = s.allocWorkflowSeqLocked()
		hasSeq = true
	}
	s.mu.Unlock()

	if hasSeq {
		s.commitWorkflowEvents(seq, "reconciled "+kind+" deletion event", deletedEvents)
	}
}

func (s *Scraper) reconcileWorkloadDeletionsOnRelist(presentRawKeys map[string]bool, now time.Time) {
	var (
		partialEvents []ExecutionTimeEvent
		seq           uint64
		hasSeq        bool
	)
	s.mu.Lock()
	var missing []string
	for k := range s.workloadStates {
		if !presentRawKeys[k] {
			missing = append(missing, k)
		}
	}
	sort.Strings(missing)
	for _, k := range missing {
		if delEv := s.handleDeletedWorkloadKeyLocked(k, nil, now); delEv != nil {
			partialEvents = append(partialEvents, *delEv)
		}
	}
	for k := range s.preFinishedWorkloads {
		if !presentRawKeys[k] {
			delete(s.preFinishedWorkloads, k)
		}
	}
	if len(partialEvents) > 0 {
		seq = s.allocExecTimeSeqLocked()
		hasSeq = true
	}
	s.mu.Unlock()

	if hasSeq {
		s.commitExecTimeEvents(seq, "reconciled deleted workload PartialExecution event", partialEvents)
	}
}

func (s *Scraper) reconcileReplicaSetDeletionsOnRelist(presentRS map[string]bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	staleKeys := make(map[string]struct{})
	for rsKey := range s.replicaSetToDeployment {
		if !presentRS[rsKey] {
			staleKeys[rsKey] = struct{}{}
		}
	}
	for rsKey := range s.nonDeploymentReplicaSets {
		if !presentRS[rsKey] {
			staleKeys[rsKey] = struct{}{}
		}
	}
	for ns, rsSet := range s.replicaSetsByNS {
		for rsName := range rsSet {
			rsKey := ns + "/" + rsName
			if !presentRS[rsKey] {
				staleKeys[rsKey] = struct{}{}
			}
		}
	}
	for rsKey := range staleKeys {
		ns, rsName, _ := strings.Cut(rsKey, "/")
		s.deleteReplicaSetLocked(rsKey, ns, rsName)
	}
}

func (s *Scraper) runWatchLoop(
	ctx context.Context,
	kind string,
	initialRV string,
	onReady func(),
	relistFn func(context.Context) (string, error),
	watchFn func(context.Context, metav1.ListOptions) (watch.Interface, error),
	handleObj func(watch.EventType, runtime.Object),
) {
	defer s.setWatchActive(kind, false)
	runWatchLoop(ctx, watchLoopConfig{
		name:            kind,
		initialRV:       initialRV,
		retryBackoff:    watchInitialBackoff,
		notFoundBackoff: watchUnavailableBackoff,
		onReady:         onReady,
		onUnavailable: func(action string, err error) {
			s.logUnavailableOnce(kind, action, err)
		},
		onAvailable: func() {
			s.clearUnavailable(kind)
		},
		onWatchState: func(active bool) {
			s.setWatchActive(kind, active)
		},
		relist: relistFn,
		watch:  watchFn,
		handleEvent: func(ev watch.Event) {
			handleObj(ev.Type, ev.Object)
		},
	})
}

// shouldWarnListErr reports whether a failed List call deserves a WARN log line. A cancelled context
// (shutdown), 404 (resource or CRD not installed) and 403 (RBAC) are expected and stay quiet.
func shouldWarnListErr(ctx context.Context, err error) bool {
	return ctx.Err() == nil && !apierrors.IsNotFound(err) && !apierrors.IsForbidden(err)
}

func listRVOrZero(rv string) string {
	if rv != "" {
		return rv
	}
	return "0"
}

type ptrMetaObj[T any] interface {
	*T
	metav1.Object
	runtime.Object
}

func adaptList[L any, T any](
	listFn func(context.Context, metav1.ListOptions) (*L, error),
	extract func(*L) ([]T, string),
) func(context.Context) ([]T, string, error) {
	return func(ctx context.Context) ([]T, string, error) {
		l, err := listFn(ctx, metav1.ListOptions{})
		if err != nil {
			return nil, "", err
		}
		if l == nil {
			return nil, "", nil
		}
		items, rv := extract(l)
		return items, rv, nil
	}
}

func sortMetaItems[T any, PT ptrMetaObj[T]](items []T) {
	sort.Slice(items, func(i, j int) bool {
		return compareMetaOrder(PT(&items[i]), PT(&items[j]))
	})
}

func listAndSort[T any, PT ptrMetaObj[T]](
	ctx context.Context,
	listLabel string,
	listFn func(context.Context) ([]T, string, error),
) ([]T, string, error) {
	items, rv, err := listFn(ctx)
	if err != nil {
		if shouldWarnListErr(ctx, err) {
			log.Printf("WARN failed to list %s: %v", listLabel, err)
		}
		return nil, "", err
	}
	sortMetaItems[T, PT](items)
	return items, rv, nil
}

func sleepContext(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}
