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
	apierrors "k8s.io/apimachinery/pkg/api/errors"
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
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	kueueclientset "sigs.k8s.io/kueue/client-go/clientset/versioned"
	kueuelisters "sigs.k8s.io/kueue/client-go/listers/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

type trackedInformer struct {
	name             string
	informer         cache.SharedIndexInformer
	healthy          atomic.Bool
	watchGen         atomic.Uint64
	relistEpoch      atomic.Uint64
	listedEpoch      atomic.Uint64
	listMu           sync.Mutex
	pendingContinue  string
	pendingListEpoch uint64
	watchAttemptedCh chan struct{}
	attemptOnce      sync.Once
	activeWatch      *healthTrackingWatch
}

func (ti *trackedInformer) advanceListedEpoch(epoch uint64) {
	for cur := ti.listedEpoch.Load(); cur < epoch && !ti.listedEpoch.CompareAndSwap(cur, epoch); cur = ti.listedEpoch.Load() {
	}
}

// classicListWatch wraps *cache.ListWatch and explicitly opts out of K8s 1.35+ WatchList
// streaming via client-go's documented IsWatchListSemanticsUnSupported hook. Reflector
// completes classic List -> store.Replace() synchronously before opening Watch on initial
// sync and whenever Reflector.watch exits back to ListAndWatchWithContext (e.g. after a
// non-retriable watch error or VeryShortWatchError), avoiding WatchList bookmark heuristics.
// Note that on clean-EOF restarts after a normal watch stream (err == nil), Reflector.watch
// loops directly on WatchWithContext using LastSyncResourceVersion without re-listing;
// MarkUnhealthy therefore bumps relistEpoch so the next watch attempt returns a
// non-retriable ResourceExpired error, forcing a full List -> store.Replace() first.
type classicListWatch struct {
	*cache.ListWatch
}

func (*classicListWatch) IsWatchListSemanticsUnSupported() bool { return true }

// healthTrackingWatch wraps a client-go watch.Interface so trackedInformer health reflects
// actual stream liveness:
//   - On clean stream EOF (e.g. port-forward drop), Stop(), or in-stream watch.Error,
//     onTerminated clears healthy immediately — even when Reflector handles clean EOF
//     without invoking WatchErrorHandler or when reconnectRoundTripper stalls on redial.
//   - The forwarding goroutine is started strictly AFTER the parent cache installs
//     activeWatch and marks healthy under w.mu, eliminating any race where EOF/Error
//     could be overwritten back to healthy=true.
type healthTrackingWatch struct {
	inner        watch.Interface
	out          chan watch.Event
	done         chan struct{}
	stopOnce     sync.Once
	ti           *trackedInformer
	gen          uint64
	onTerminated func(ti *trackedInformer, hw *healthTrackingWatch, gen uint64)
}

func newHealthTrackingWatch(
	inner watch.Interface,
	ti *trackedInformer,
	gen uint64,
	onTerminated func(ti *trackedInformer, hw *healthTrackingWatch, gen uint64),
) *healthTrackingWatch {
	return &healthTrackingWatch{
		inner:        inner,
		out:          make(chan watch.Event),
		done:         make(chan struct{}),
		ti:           ti,
		gen:          gen,
		onTerminated: onTerminated,
	}
}

func (hw *healthTrackingWatch) start() {
	go hw.run()
}

func (hw *healthTrackingWatch) notifyTerminated() {
	if hw.onTerminated != nil {
		hw.onTerminated(hw.ti, hw, hw.gen)
	}
}

func (hw *healthTrackingWatch) run() {
	defer func() {
		hw.notifyTerminated()
		close(hw.out)
	}()
	// Honor a Stop() that raced ahead of start() deterministically without reading inCh.
	select {
	case <-hw.done:
		return
	default:
	}
	inCh := hw.inner.ResultChan()
	for {
		select {
		case <-hw.done:
			return
		case ev, ok := <-inCh:
			if !ok {
				return
			}
			if ev.Type == watch.Error {
				hw.notifyTerminated()
			}
			select {
			case hw.out <- ev:
			case <-hw.done:
				return
			}
		}
	}
}

func (hw *healthTrackingWatch) Stop() {
	hw.stopOnce.Do(func() {
		hw.notifyTerminated()
		close(hw.done)
		hw.inner.Stop()
	})
}

func (hw *healthTrackingWatch) ResultChan() <-chan watch.Event {
	return hw.out
}

func newTrackedInformer(
	name string,
	exampleObj runtime.Object,
	onWatchOpen func(ti *trackedInformer, hw *healthTrackingWatch, gen uint64),
	onWatchTerminated func(ti *trackedInformer, hw *healthTrackingWatch, gen uint64),
	onWatchError func(ti *trackedInformer, gen uint64),
	listFn func(ctx context.Context, opts metav1.ListOptions) (runtime.Object, error),
	watchFn func(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error),
) *trackedInformer {
	ti := &trackedInformer{
		name:             name,
		watchAttemptedCh: make(chan struct{}),
	}
	listWithCtx := func(ctx context.Context, opts metav1.ListOptions) (runtime.Object, error) {
		var (
			startEpoch uint64
			hasEpoch   bool
		)
		if opts.Continue == "" {
			startEpoch = ti.relistEpoch.Load()
			hasEpoch = true
			if ti.listedEpoch.Load() < startEpoch {
				// Force a fresh consistent list rather than resuming from an old resourceVersion
				// after an unhealthy reset (e.g. port-forward restart or apiserver recycle).
				opts.ResourceVersion = ""
				opts.ResourceVersionMatch = ""
			}
		} else {
			// Continuation pages read from page 1's snapshot, so bind their epoch to the
			// matching initial page instead of sampling a potentially newer relistEpoch.
			ti.listMu.Lock()
			if ti.pendingContinue == opts.Continue {
				startEpoch = ti.pendingListEpoch
				hasEpoch = true
				ti.pendingContinue = ""
			}
			ti.listMu.Unlock()
		}
		obj, err := listFn(ctx, opts)
		if err != nil {
			if opts.Continue == "" {
				ti.listMu.Lock()
				ti.pendingContinue = ""
				ti.listMu.Unlock()
			}
			if onWatchError != nil {
				onWatchError(ti, 0)
			} else {
				ti.healthy.Store(false)
			}
			return nil, err
		}
		acc, accErr := meta.ListAccessor(obj)
		if accErr != nil {
			if opts.Continue == "" {
				ti.listMu.Lock()
				ti.pendingContinue = ""
				ti.listMu.Unlock()
			}
			return obj, nil
		}
		nextContinue := acc.GetContinue()
		if nextContinue != "" {
			if hasEpoch {
				ti.listMu.Lock()
				ti.pendingContinue = nextContinue
				ti.pendingListEpoch = startEpoch
				ti.listMu.Unlock()
			}
		} else {
			if opts.Continue == "" {
				ti.listMu.Lock()
				ti.pendingContinue = ""
				ti.listMu.Unlock()
			}
			if hasEpoch {
				ti.advanceListedEpoch(startEpoch)
			}
		}
		return obj, nil
	}
	watchWithCtx := func(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error) {
		gen := ti.watchGen.Add(1)
		if ti.listedEpoch.Load() < ti.relistEpoch.Load() {
			if onWatchError != nil {
				onWatchError(ti, gen)
			} else if ti.watchGen.Load() == gen {
				ti.healthy.Store(false)
			}
			ti.attemptOnce.Do(func() { close(ti.watchAttemptedCh) })
			return nil, apierrors.NewResourceExpired("forced informer relist after unhealthy reset")
		}
		w, err := watchFn(ctx, opts)
		if err != nil {
			if onWatchError != nil {
				onWatchError(ti, gen)
			} else if ti.watchGen.Load() == gen {
				ti.healthy.Store(false)
			}
			ti.attemptOnce.Do(func() { close(ti.watchAttemptedCh) })
			return nil, err
		}
		hw := newHealthTrackingWatch(w, ti, gen, onWatchTerminated)
		if onWatchOpen != nil {
			onWatchOpen(ti, hw, gen)
		} else {
			ti.healthy.Store(true)
			hw.start()
		}
		ti.attemptOnce.Do(func() { close(ti.watchAttemptedCh) })
		return hw, nil
	}
	lw := &classicListWatch{
		ListWatch: &cache.ListWatch{
			ListFunc: func(opts metav1.ListOptions) (runtime.Object, error) {
				return listWithCtx(context.Background(), opts)
			},
			WatchFunc: func(opts metav1.ListOptions) (watch.Interface, error) {
				return watchWithCtx(context.Background(), opts)
			},
			ListWithContextFunc:  listWithCtx,
			WatchFuncWithContext: watchWithCtx,
		},
	}
	inf := cache.NewSharedIndexInformer(
		lw,
		exampleObj,
		0,
		cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc},
	)
	_ = inf.SetWatchErrorHandler(func(_ *cache.Reflector, _ error) {
		if onWatchError != nil {
			onWatchError(ti, 0)
		} else {
			ti.healthy.Store(false)
		}
	})
	ti.informer = inf
	return ti
}

func newDynamicTrackedInformer(
	name string,
	dyn dynamic.Interface,
	gvr k8sschema.GroupVersionResource,
	onWatchOpen func(ti *trackedInformer, hw *healthTrackingWatch, gen uint64),
	onWatchTerminated func(ti *trackedInformer, hw *healthTrackingWatch, gen uint64),
	onWatchError func(ti *trackedInformer, gen uint64),
) (*trackedInformer, cache.GenericLister) {
	ti := newTrackedInformer(
		name,
		&unstructured.Unstructured{},
		onWatchOpen,
		onWatchTerminated,
		onWatchError,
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
	wlLister  kueuelisters.WorkloadLister
	cqLister  kueuelisters.ClusterQueueLister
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
	if cc == nil || cc.Clientset() == nil || cc.Kueue() == nil || cc.Dynamic() == nil {
		return nil, fmt.Errorf("ChamberClient with Kubernetes, Kueue, and dynamic clients is required")
	}
	return NewClusterWatchCacheFromClients(cc.Clientset(), cc.Kueue(), cc.Dynamic(), watchJobSets), nil
}

// NewClusterWatchCacheFromClients creates a ClusterWatchCache directly from client-go interfaces
// (usable with both live clients and client-go fake clients in unit tests).
func NewClusterWatchCacheFromClients(
	cs kubernetes.Interface,
	kueue kueueclientset.Interface,
	dyn dynamic.Interface,
	watchJobSets bool,
) *ClusterWatchCache {
	w := &ClusterWatchCache{
		stopCh:   make(chan struct{}),
		hasJobSt: watchJobSets,
	}
	// onWatchOpen only installs a watch when the cache is still running and watchGen matches.
	// Combined with relistEpoch bumped ahead of watchGen in MarkUnhealthy, no watch opened
	// after an unhealthy reset can mark the informer healthy without an intervening List ->
	// store.Replace() completing first.
	onWatchOpen := func(ti *trackedInformer, hw *healthTrackingWatch, gen uint64) {
		w.mu.Lock()
		if w.stopped || ti.watchGen.Load() != gen {
			w.mu.Unlock()
			hw.Stop()
			hw.start()
			return
		}
		ti.activeWatch = hw
		ti.healthy.Store(true)
		w.mu.Unlock()
		hw.start()
	}
	onWatchTerminated := func(ti *trackedInformer, hw *healthTrackingWatch, gen uint64) {
		w.mu.Lock()
		if ti.watchGen.Load() == gen && ti.activeWatch == hw {
			ti.healthy.Store(false)
			ti.activeWatch = nil
		}
		w.mu.Unlock()
	}
	onWatchError := func(ti *trackedInformer, gen uint64) {
		w.mu.Lock()
		if gen == 0 || ti.watchGen.Load() == gen {
			ti.healthy.Store(false)
		}
		w.mu.Unlock()
	}

	podInf := newTrackedInformer(
		"pods",
		&corev1.Pod{},
		onWatchOpen,
		onWatchTerminated,
		onWatchError,
		func(ctx context.Context, opts metav1.ListOptions) (runtime.Object, error) {
			return cs.CoreV1().Pods(metav1.NamespaceAll).List(ctx, opts)
		},
		func(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error) {
			return cs.CoreV1().Pods(metav1.NamespaceAll).Watch(ctx, opts)
		},
	)
	podLister := corelisters.NewPodLister(podInf.informer.GetIndexer())

	wlInf := newTrackedInformer(
		"workloads",
		&kueuev1beta2.Workload{},
		onWatchOpen,
		onWatchTerminated,
		onWatchError,
		func(ctx context.Context, opts metav1.ListOptions) (runtime.Object, error) {
			return kueue.KueueV1beta2().Workloads(metav1.NamespaceAll).List(ctx, opts)
		},
		func(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error) {
			return kueue.KueueV1beta2().Workloads(metav1.NamespaceAll).Watch(ctx, opts)
		},
	)
	wlLister := kueuelisters.NewWorkloadLister(wlInf.informer.GetIndexer())

	cqInf := newTrackedInformer(
		"clusterqueues",
		&kueuev1beta2.ClusterQueue{},
		onWatchOpen,
		onWatchTerminated,
		onWatchError,
		func(ctx context.Context, opts metav1.ListOptions) (runtime.Object, error) {
			return kueue.KueueV1beta2().ClusterQueues().List(ctx, opts)
		},
		func(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error) {
			return kueue.KueueV1beta2().ClusterQueues().Watch(ctx, opts)
		},
	)
	cqLister := kueuelisters.NewClusterQueueLister(cqInf.informer.GetIndexer())

	w.podInf = podInf
	w.wlInf = wlInf
	w.cqInf = cqInf
	w.podLister = podLister
	w.wlLister = wlLister
	w.cqLister = cqLister
	w.tracked = []*trackedInformer{podInf, wlInf, cqInf}

	if watchJobSets {
		jsInf, jsLister := newDynamicTrackedInformer("jobsets", dyn, JobSetV1Alpha2GVR, onWatchOpen, onWatchTerminated, onWatchError)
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
	go func() {
		select {
		case <-stopCh:
			cancel()
		case <-syncCtx.Done():
		}
	}()
	if !cache.WaitForCacheSync(syncCtx.Done(), syncFuncs...) {
		select {
		case <-stopCh:
			return fmt.Errorf("ClusterWatchCache stopped during startup")
		default:
		}
		w.Stop()
		return fmt.Errorf("timed out waiting for chamber SharedInformer caches to sync (%s)", syncTimeout)
	}
	// Wait for each Reflector's initial Watch attempt (succeed or fail) so Start neither
	// races ahead of Watch establishment nor clobbers an immediate Watch startup failure.
	for _, ti := range w.tracked {
		select {
		case <-ti.watchAttemptedCh:
		case <-syncCtx.Done():
			select {
			case <-stopCh:
				return fmt.Errorf("ClusterWatchCache stopped during startup")
			default:
			}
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

// MarkUnhealthy forces callers to bypass the cache, closes active watch streams, and bumps
// each informer's relistEpoch so Reflector performs a full List -> store.Replace() before
// re-establishing a healthy watch stream.
func (w *ClusterWatchCache) MarkUnhealthy() {
	if w == nil {
		return
	}
	var toStop []*healthTrackingWatch
	w.mu.Lock()
	for _, ti := range w.tracked {
		// Increment relistEpoch before watchGen so any concurrent watchWithCtx either
		// observes the new relistEpoch (when its watchGen is newer) or fails the watchGen
		// check in onWatchOpen (when its watchGen is older).
		ti.relistEpoch.Add(1)
		ti.watchGen.Add(1)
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
			ti.watchGen.Add(1)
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

// ListWorkloads returns deep-copied cached typed Kueue Workload objects (all namespaces when namespace == "").
func (w *ClusterWatchCache) ListWorkloads(namespace string) ([]*kueuev1beta2.Workload, error) {
	if !w.IsHealthy() {
		return nil, fmt.Errorf("watch cache not synced or unhealthy")
	}
	var (
		items []*kueuev1beta2.Workload
		err   error
	)
	if namespace == "" {
		items, err = w.wlLister.List(labels.Everything())
	} else {
		items, err = w.wlLister.Workloads(namespace).List(labels.Everything())
	}
	if err != nil {
		return nil, err
	}
	out := make([]*kueuev1beta2.Workload, 0, len(items))
	for _, item := range items {
		if item != nil {
			out = append(out, item.DeepCopy())
		}
	}
	return out, nil
}

// ListClusterQueues returns deep-copied cached typed Kueue ClusterQueue objects.
func (w *ClusterWatchCache) ListClusterQueues() ([]*kueuev1beta2.ClusterQueue, error) {
	if !w.IsHealthy() {
		return nil, fmt.Errorf("watch cache not synced or unhealthy")
	}
	items, err := w.cqLister.List(labels.Everything())
	if err != nil {
		return nil, err
	}
	out := make([]*kueuev1beta2.ClusterQueue, 0, len(items))
	for _, item := range items {
		if item != nil {
			out = append(out, item.DeepCopy())
		}
	}
	return out, nil
}

// ListJobSets returns deep-copied cached JobSet objects (all namespaces when namespace == "").
func (w *ClusterWatchCache) ListJobSets(namespace string) ([]*unstructured.Unstructured, error) {
	if !w.IsHealthy() || w.jsLister == nil {
		return nil, fmt.Errorf("jobset watch cache not synced or unhealthy")
	}
	var (
		objs []runtime.Object
		err  error
	)
	if namespace == "" {
		objs, err = w.jsLister.List(labels.Everything())
	} else {
		objs, err = w.jsLister.ByNamespace(namespace).List(labels.Everything())
	}
	if err != nil {
		return nil, err
	}
	out := make([]*unstructured.Unstructured, 0, len(objs))
	for _, o := range objs {
		if u, ok := o.(*unstructured.Unstructured); ok && u != nil && u.Object != nil {
			out = append(out, schema.CloneUnstructured(u))
		}
	}
	return out, nil
}
