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

package k8sclient

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	k8sschema "k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"
)

type trackedInformer struct {
	name             string
	informer         cache.SharedIndexInformer
	healthy          atomic.Bool
	watchGen         atomic.Uint64
	watchAttemptedCh chan struct{}
	attemptOnce      sync.Once
	activeWatch      *healthTrackingWatch
}

func isInitialEventsEndBookmark(obj runtime.Object) bool {
	if obj == nil {
		return false
	}
	acc, err := meta.Accessor(obj)
	if err != nil {
		return false
	}
	return acc.GetAnnotations()[metav1.InitialEventsAnnotationKey] == "true"
}

// healthTrackingWatch wraps a client-go watch.Interface so trackedInformer health reflects
// actual stream liveness across both classic List+Watch and K8s 1.35+ WatchList streams:
//   - In WatchList mode (SendInitialEvents=true), healthy stays false until the initial-events-end
//     bookmark has been delivered to Reflector.watchList AND Reflector re-enters handleWatch
//     (calling ResultChan() after store.Replace completes), preventing stale-cache reads during
//     post-outage resyncs.
//   - On clean stream EOF (e.g. port-forward drop) or in-stream watch.Error, healthy is cleared
//     immediately — even when Reflector handles clean EOF without invoking WatchErrorHandler or
//     when reconnectRoundTripper stalls on the subsequent dial.
type healthTrackingWatch struct {
	inner         watch.Interface
	out           chan watch.Event
	done          chan struct{}
	stopOnce      sync.Once
	ti            *trackedInformer
	gen           uint64
	watchListMode bool
	markHealthy   func(ti *trackedInformer, gen uint64)

	mu                sync.Mutex
	stopped           bool
	rcCalls           int64
	rcAtPrevEvent     int64
	bookmarkPending   bool
	bookmarkThreshold int64
}

func newHealthTrackingWatch(
	inner watch.Interface,
	ti *trackedInformer,
	gen uint64,
	watchListMode bool,
	markHealthy func(ti *trackedInformer, gen uint64),
) *healthTrackingWatch {
	hw := &healthTrackingWatch{
		inner:         inner,
		out:           make(chan watch.Event),
		done:          make(chan struct{}),
		ti:            ti,
		gen:           gen,
		watchListMode: watchListMode,
		markHealthy:   markHealthy,
	}
	go hw.run()
	return hw
}

func (hw *healthTrackingWatch) markUnhealthyIfCurrent() {
	if hw.ti.watchGen.Load() == hw.gen {
		hw.ti.healthy.Store(false)
	}
}

func (hw *healthTrackingWatch) run() {
	defer func() {
		hw.mu.Lock()
		hw.stopped = true
		hw.bookmarkPending = false
		hw.mu.Unlock()
		hw.markUnhealthyIfCurrent()
		close(hw.out)
	}()
	inCh := hw.inner.ResultChan()
	for {
		select {
		case <-hw.done:
			return
		case ev, ok := <-inCh:
			if !ok {
				return
			}
			isInitBookmark := false
			switch ev.Type {
			case watch.Error:
				hw.markUnhealthyIfCurrent()
			case watch.Bookmark:
				if hw.watchListMode && isInitialEventsEndBookmark(ev.Object) {
					hw.watchListMode = false
					isInitBookmark = true
				}
			}
			select {
			case hw.out <- ev:
			case <-hw.done:
				return
			}
			if isInitBookmark {
				shouldMark := false
				hw.mu.Lock()
				if !hw.stopped {
					// Reflector.handleListWatch calls ResultChan() at least once before receiving
					// the bookmark; Reflector.handleWatch calls ResultChan() again strictly AFTER
					// watchList finishes r.store.Replace(). Mark healthy once rcCalls advances past
					// the receive call (handles both ordering interleavings cleanly).
					threshold := hw.rcAtPrevEvent + 1
					if hw.rcCalls > threshold {
						shouldMark = true
					} else {
						hw.bookmarkPending = true
						hw.bookmarkThreshold = threshold
					}
				}
				hw.mu.Unlock()
				if shouldMark && hw.markHealthy != nil {
					hw.markHealthy(hw.ti, hw.gen)
				}
			} else if hw.watchListMode {
				hw.mu.Lock()
				hw.rcAtPrevEvent = hw.rcCalls
				hw.mu.Unlock()
			}
		}
	}
}

func (hw *healthTrackingWatch) Stop() {
	hw.stopOnce.Do(func() {
		hw.mu.Lock()
		hw.stopped = true
		hw.bookmarkPending = false
		hw.mu.Unlock()
		hw.markUnhealthyIfCurrent()
		close(hw.done)
		hw.inner.Stop()
	})
}

func (hw *healthTrackingWatch) ResultChan() <-chan watch.Event {
	shouldMark := false
	hw.mu.Lock()
	hw.rcCalls++
	if hw.bookmarkPending && !hw.stopped && hw.rcCalls > hw.bookmarkThreshold {
		hw.bookmarkPending = false
		shouldMark = true
	}
	hw.mu.Unlock()
	if shouldMark && hw.markHealthy != nil {
		hw.markHealthy(hw.ti, hw.gen)
	}
	return hw.out
}

func newTrackedInformer(
	name string,
	client any,
	exampleObj runtime.Object,
	markHealthy func(ti *trackedInformer, gen uint64),
	onWatchOpen func(ti *trackedInformer, hw *healthTrackingWatch),
	listFn func(ctx context.Context, opts metav1.ListOptions) (runtime.Object, error),
	watchFn func(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error),
) *trackedInformer {
	ti := &trackedInformer{
		name:             name,
		watchAttemptedCh: make(chan struct{}),
	}
	listWithCtx := func(ctx context.Context, opts metav1.ListOptions) (runtime.Object, error) {
		obj, err := listFn(ctx, opts)
		if err != nil {
			ti.healthy.Store(false)
			return nil, err
		}
		return obj, nil
	}
	watchWithCtx := func(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error) {
		gen := ti.watchGen.Add(1)
		watchListMode := opts.SendInitialEvents != nil && *opts.SendInitialEvents
		w, err := watchFn(ctx, opts)
		if err != nil {
			if ti.watchGen.Load() == gen {
				ti.healthy.Store(false)
			}
			// If a WatchList dial fails, Reflector falls back to classic List + Watch; do NOT
			// close watchAttemptedCh prematurely before the fallback classic Watch is attempted.
			if !watchListMode {
				ti.attemptOnce.Do(func() { close(ti.watchAttemptedCh) })
			}
			return nil, err
		}
		hw := newHealthTrackingWatch(w, ti, gen, watchListMode, markHealthy)
		if onWatchOpen != nil {
			onWatchOpen(ti, hw)
		}
		if !watchListMode && markHealthy != nil {
			// Classic List+Watch already completed List+Replace before calling Watch, so an open
			// watch stream is immediately live even on a quiet or empty cluster with zero mutations.
			// In WatchList mode (SendInitialEvents=true), defer healthy=true until the stream
			// delivers the k8s.io/initial-events-end=true bookmark and Reflector resumes handleWatch.
			markHealthy(ti, gen)
		}
		ti.attemptOnce.Do(func() { close(ti.watchAttemptedCh) })
		return hw, nil
	}
	lw := cache.ToListWatcherWithWatchListSemantics(&cache.ListWatch{
		ListFunc: func(opts metav1.ListOptions) (runtime.Object, error) {
			return listWithCtx(context.Background(), opts)
		},
		WatchFunc: func(opts metav1.ListOptions) (watch.Interface, error) {
			return watchWithCtx(context.Background(), opts)
		},
		ListWithContextFunc:  listWithCtx,
		WatchFuncWithContext: watchWithCtx,
	}, client)
	inf := cache.NewSharedIndexInformer(
		lw,
		exampleObj,
		0,
		cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc},
	)
	_ = inf.SetWatchErrorHandler(func(_ *cache.Reflector, _ error) {
		ti.healthy.Store(false)
	})
	ti.informer = inf
	return ti
}

func newDynamicTrackedInformer(
	name string,
	dyn dynamic.Interface,
	gvr k8sschema.GroupVersionResource,
	markHealthy func(ti *trackedInformer, gen uint64),
	onWatchOpen func(ti *trackedInformer, hw *healthTrackingWatch),
) (*trackedInformer, cache.GenericLister) {
	ti := newTrackedInformer(
		name,
		dyn,
		&unstructured.Unstructured{},
		markHealthy,
		onWatchOpen,
		func(ctx context.Context, opts metav1.ListOptions) (runtime.Object, error) {
			return dyn.Resource(gvr).Namespace(metav1.NamespaceAll).List(ctx, opts)
		},
		func(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error) {
			return dyn.Resource(gvr).Namespace(metav1.NamespaceAll).Watch(ctx, opts)
		},
	)
	return ti, cache.NewGenericLister(ti.informer.GetIndexer(), gvr.GroupResource())
}

// ClusterWatchCache maintains in-memory client-go SharedInformer caches for a virtual chamber's
// Pods, Kueue Workloads, Kueue ClusterQueues, and optional JobSets so replay progress and status
// queries read locally without blocking the event loop on full-cluster LIST RPCs.
// Health is tracked independently per informer via its Reflector List/Watch lifecycle so:
//   - a watch failure on one resource cannot be masked by events on another resource, and
//   - recovery after a transient outage succeeds even on a quiet/empty cluster.
type ClusterWatchCache struct {
	tracked []*trackedInformer

	podInf    *trackedInformer
	wlInf     *trackedInformer
	cqInf     *trackedInformer
	jsInf     *trackedInformer
	podLister corelisters.PodLister
	wlLister  cache.GenericLister
	cqLister  cache.GenericLister
	jsLister  cache.GenericLister

	mu       sync.Mutex
	stopCh   chan struct{}
	started  bool
	stopped  bool
	synced   atomic.Bool
	hasJobSt bool
}

// NewClusterWatchCache creates a SharedInformer-backed watch cache attached to a ChamberClient.
func NewClusterWatchCache(cc *ChamberClient, watchJobSets bool) (*ClusterWatchCache, error) {
	if cc == nil || cc.Clientset() == nil || cc.Dynamic() == nil {
		return nil, fmt.Errorf("ChamberClient with typed and dynamic clients is required")
	}
	return NewClusterWatchCacheFromClients(cc.Clientset(), cc.Dynamic(), watchJobSets), nil
}

// NewClusterWatchCacheFromClients creates a ClusterWatchCache directly from client-go interfaces
// (usable with both live clients and client-go fake clients in unit tests).
func NewClusterWatchCacheFromClients(cs kubernetes.Interface, dyn dynamic.Interface, watchJobSets bool) *ClusterWatchCache {
	w := &ClusterWatchCache{
		stopCh:   make(chan struct{}),
		hasJobSt: watchJobSets,
	}
	markHealthy := func(ti *trackedInformer, gen uint64) {
		w.mu.Lock()
		if !w.stopped && ti.watchGen.Load() == gen {
			ti.healthy.Store(true)
		}
		w.mu.Unlock()
	}
	onWatchOpen := func(ti *trackedInformer, hw *healthTrackingWatch) {
		w.mu.Lock()
		if w.stopped {
			w.mu.Unlock()
			hw.Stop()
			return
		}
		ti.activeWatch = hw
		w.mu.Unlock()
	}

	podInf := newTrackedInformer(
		"pods",
		cs,
		&corev1.Pod{},
		markHealthy,
		onWatchOpen,
		func(ctx context.Context, opts metav1.ListOptions) (runtime.Object, error) {
			return cs.CoreV1().Pods(metav1.NamespaceAll).List(ctx, opts)
		},
		func(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error) {
			return cs.CoreV1().Pods(metav1.NamespaceAll).Watch(ctx, opts)
		},
	)
	podLister := corelisters.NewPodLister(podInf.informer.GetIndexer())

	wlInf, wlLister := newDynamicTrackedInformer("workloads", dyn, WorkloadV1Beta2GVR, markHealthy, onWatchOpen)
	cqInf, cqLister := newDynamicTrackedInformer("clusterqueues", dyn, ClusterQueueV1Beta2GVR, markHealthy, onWatchOpen)

	w.podInf = podInf
	w.wlInf = wlInf
	w.cqInf = cqInf
	w.podLister = podLister
	w.wlLister = wlLister
	w.cqLister = cqLister
	w.tracked = []*trackedInformer{podInf, wlInf, cqInf}

	if watchJobSets {
		jsInf, jsLister := newDynamicTrackedInformer("jobsets", dyn, JobSetV1Alpha2GVR, markHealthy, onWatchOpen)
		w.jsInf = jsInf
		w.jsLister = jsLister
		w.tracked = append(w.tracked, jsInf)
	}
	return w
}

// Start launches all SharedInformers and waits up to syncTimeout for initial cache sync.
func (w *ClusterWatchCache) Start(ctx context.Context, syncTimeout time.Duration) error {
	if w == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if syncTimeout <= 0 {
		syncTimeout = 15 * time.Second
	}
	w.mu.Lock()
	if w.stopped {
		w.mu.Unlock()
		return fmt.Errorf("ClusterWatchCache already stopped")
	}
	if w.started {
		w.mu.Unlock()
		return fmt.Errorf("ClusterWatchCache already started")
	}
	w.started = true
	stopCh := w.stopCh
	w.mu.Unlock()

	syncFuncs := make([]cache.InformerSynced, 0, len(w.tracked))
	for _, ti := range w.tracked {
		go ti.informer.Run(stopCh)
		syncFuncs = append(syncFuncs, ti.informer.HasSynced)
	}

	syncCtx, cancel := context.WithTimeout(ctx, syncTimeout)
	defer cancel()
	if !cache.WaitForCacheSync(syncCtx.Done(), syncFuncs...) {
		w.Stop()
		return fmt.Errorf("timed out waiting for chamber SharedInformer caches to sync (%s)", syncTimeout)
	}
	// Wait for each Reflector's initial Watch attempt (succeed or fail) so Start neither
	// races ahead of Watch establishment nor clobbers an immediate Watch startup failure.
	for _, ti := range w.tracked {
		select {
		case <-ti.watchAttemptedCh:
		case <-syncCtx.Done():
			w.Stop()
			return fmt.Errorf("timed out waiting for chamber %s watch stream to open (%s)", ti.name, syncTimeout)
		case <-stopCh:
			return fmt.Errorf("ClusterWatchCache stopped during startup")
		}
	}
	w.mu.Lock()
	if w.stopped {
		w.mu.Unlock()
		return fmt.Errorf("ClusterWatchCache stopped during startup")
	}
	w.synced.Store(true)
	w.mu.Unlock()
	return nil
}

// HasSynced reports whether the initial informer list+watch caches have completed syncing.
func (w *ClusterWatchCache) HasSynced() bool {
	return w != nil && w.synced.Load()
}

// WatchesJobSets reports whether this watch cache maintains a JobSet informer.
func (w *ClusterWatchCache) WatchesJobSets() bool {
	return w != nil && w.hasJobSt && w.jsLister != nil
}

// IsHealthy reports whether every tracked informer watch stream is currently healthy.
func (w *ClusterWatchCache) IsHealthy() bool {
	if w == nil || !w.synced.Load() {
		return false
	}
	for _, ti := range w.tracked {
		if !ti.healthy.Load() {
			return false
		}
	}
	return true
}

// MarkUnhealthy forces callers to bypass the cache and closes active watch streams so Reflector
// immediately re-establishes fresh watches rather than waiting for the 5-10m server watch timeout.
func (w *ClusterWatchCache) MarkUnhealthy() {
	if w == nil {
		return
	}
	var toStop []*healthTrackingWatch
	w.mu.Lock()
	for _, ti := range w.tracked {
		ti.healthy.Store(false)
		if ti.activeWatch != nil {
			toStop = append(toStop, ti.activeWatch)
			ti.activeWatch = nil
		}
	}
	w.mu.Unlock()
	for _, hw := range toStop {
		hw.Stop()
	}
}

// Stop terminates all background SharedInformer goroutines cleanly.
func (w *ClusterWatchCache) Stop() {
	if w == nil {
		return
	}
	var toStop []*healthTrackingWatch
	w.mu.Lock()
	if !w.stopped {
		w.stopped = true
		w.synced.Store(false)
		for _, ti := range w.tracked {
			ti.healthy.Store(false)
			if ti.activeWatch != nil {
				toStop = append(toStop, ti.activeWatch)
				ti.activeWatch = nil
			}
		}
		close(w.stopCh)
	}
	w.mu.Unlock()
	for _, hw := range toStop {
		hw.Stop()
	}
}

// ListPods returns cached typed *corev1.Pod objects (all namespaces when namespace == "").
func (w *ClusterWatchCache) ListPods(namespace string) ([]*corev1.Pod, error) {
	if !w.IsHealthy() {
		return nil, fmt.Errorf("watch cache not synced or unhealthy")
	}
	if namespace == "" {
		return w.podLister.List(labels.Everything())
	}
	return w.podLister.Pods(namespace).List(labels.Everything())
}

func listUnstructuredMaps(lister cache.GenericLister, namespace string) ([]map[string]any, error) {
	var (
		objs []runtime.Object
		err  error
	)
	if namespace == "" {
		objs, err = lister.List(labels.Everything())
	} else {
		objs, err = lister.ByNamespace(namespace).List(labels.Everything())
	}
	if err != nil {
		return nil, err
	}
	out := make([]map[string]any, 0, len(objs))
	for _, o := range objs {
		if u, ok := o.(*unstructured.Unstructured); ok && u != nil && u.Object != nil {
			out = append(out, u.DeepCopy().Object)
		}
	}
	return out, nil
}

// ListWorkloads returns deep-copied cached Kueue Workload objects as maps (all namespaces when namespace == "").
func (w *ClusterWatchCache) ListWorkloads(namespace string) ([]map[string]any, error) {
	if !w.IsHealthy() {
		return nil, fmt.Errorf("watch cache not synced or unhealthy")
	}
	return listUnstructuredMaps(w.wlLister, namespace)
}

// ListClusterQueues returns deep-copied cached Kueue ClusterQueue objects as maps.
func (w *ClusterWatchCache) ListClusterQueues() ([]map[string]any, error) {
	if !w.IsHealthy() {
		return nil, fmt.Errorf("watch cache not synced or unhealthy")
	}
	return listUnstructuredMaps(w.cqLister, "")
}

// ListJobSets returns deep-copied cached JobSet objects as maps (all namespaces when namespace == "").
func (w *ClusterWatchCache) ListJobSets(namespace string) ([]map[string]any, error) {
	if !w.IsHealthy() || w.jsLister == nil {
		return nil, fmt.Errorf("jobset watch cache not synced or unhealthy")
	}
	return listUnstructuredMaps(w.jsLister, namespace)
}
