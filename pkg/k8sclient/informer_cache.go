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
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/dynamic/dynamicinformer"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"
)

// ClusterWatchCache maintains in-memory client-go SharedInformer caches for a virtual chamber's
// Pods, Nodes, Kueue Workloads, Kueue ClusterQueues, and JobSets so replay progress and status
// queries read locally in O(1) without blocking the event loop on full-cluster LIST RPCs.
type ClusterWatchCache struct {
	coreFactory informers.SharedInformerFactory
	dynFactory  dynamicinformer.DynamicSharedInformerFactory

	podLister  corelisters.PodLister
	nodeLister corelisters.NodeLister

	wlLister  cache.GenericLister
	cqLister  cache.GenericLister
	jsLister  cache.GenericLister
	wlSynced  cache.InformerSynced
	cqSynced  cache.InformerSynced
	jsSynced  cache.InformerSynced
	podSynced cache.InformerSynced
	ndSynced  cache.InformerSynced

	mu       sync.Mutex
	stopCh   chan struct{}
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
	coreFactory := informers.NewSharedInformerFactory(cs, 0)
	dynFactory := dynamicinformer.NewDynamicSharedInformerFactory(dyn, 0)

	podInf := coreFactory.Core().V1().Pods()
	nodeInf := coreFactory.Core().V1().Nodes()
	wlInf := dynFactory.ForResource(WorkloadV1Beta2GVR)
	cqInf := dynFactory.ForResource(ClusterQueueV1Beta2GVR)

	w := &ClusterWatchCache{
		coreFactory: coreFactory,
		dynFactory:  dynFactory,
		podLister:   podInf.Lister(),
		nodeLister:  nodeInf.Lister(),
		podSynced:   podInf.Informer().HasSynced,
		ndSynced:    nodeInf.Informer().HasSynced,
		wlLister:    wlInf.Lister(),
		wlSynced:    wlInf.Informer().HasSynced,
		cqLister:    cqInf.Lister(),
		cqSynced:    cqInf.Informer().HasSynced,
		stopCh:      make(chan struct{}),
		hasJobSt:    watchJobSets,
	}
	if watchJobSets {
		jsInf := dynFactory.ForResource(JobSetV1Alpha2GVR)
		w.jsLister = jsInf.Lister()
		w.jsSynced = jsInf.Informer().HasSynced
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
	stopCh := w.stopCh
	w.mu.Unlock()

	w.coreFactory.Start(stopCh)
	w.dynFactory.Start(stopCh)

	syncFuncs := []cache.InformerSynced{w.podSynced, w.ndSynced, w.wlSynced, w.cqSynced}
	if w.hasJobSt && w.jsSynced != nil {
		syncFuncs = append(syncFuncs, w.jsSynced)
	}

	syncCtx, cancel := context.WithTimeout(ctx, syncTimeout)
	defer cancel()
	if !cache.WaitForCacheSync(syncCtx.Done(), syncFuncs...) {
		w.Stop()
		return fmt.Errorf("timed out waiting for chamber SharedInformer caches to sync (%s)", syncTimeout)
	}
	w.synced.Store(true)
	return nil
}

// HasSynced reports whether the initial informer list+watch caches have completed syncing.
func (w *ClusterWatchCache) HasSynced() bool {
	return w != nil && w.synced.Load()
}

// Stop terminates all background SharedInformer goroutines cleanly.
func (w *ClusterWatchCache) Stop() {
	if w == nil {
		return
	}
	w.mu.Lock()
	if !w.stopped {
		w.stopped = true
		w.synced.Store(false)
		close(w.stopCh)
	}
	w.mu.Unlock()
}

// ListPods returns cached typed *corev1.Pod objects (all namespaces when namespace == "").
func (w *ClusterWatchCache) ListPods(namespace string) ([]*corev1.Pod, error) {
	if !w.HasSynced() {
		return nil, fmt.Errorf("watch cache not synced")
	}
	if namespace == "" {
		return w.podLister.List(labels.Everything())
	}
	return w.podLister.Pods(namespace).List(labels.Everything())
}

// ListNodes returns cached typed *corev1.Node objects.
func (w *ClusterWatchCache) ListNodes() ([]*corev1.Node, error) {
	if !w.HasSynced() {
		return nil, fmt.Errorf("watch cache not synced")
	}
	return w.nodeLister.List(labels.Everything())
}

func listUnstructuredMaps(lister cache.GenericLister, namespace string) ([]map[string]any, error) {
	var objs []any
	if namespace == "" {
		raw, err := lister.List(labels.Everything())
		if err != nil {
			return nil, err
		}
		objs = make([]any, len(raw))
		for i, o := range raw {
			objs[i] = o
		}
	} else {
		raw, err := lister.ByNamespace(namespace).List(labels.Everything())
		if err != nil {
			return nil, err
		}
		objs = make([]any, len(raw))
		for i, o := range raw {
			objs[i] = o
		}
	}
	out := make([]map[string]any, 0, len(objs))
	for _, o := range objs {
		if u, ok := o.(*unstructured.Unstructured); ok && u != nil && u.Object != nil {
			out = append(out, u.Object)
		}
	}
	return out, nil
}

// ListWorkloads returns cached Kueue Workload objects as maps (all namespaces when namespace == "").
func (w *ClusterWatchCache) ListWorkloads(namespace string) ([]map[string]any, error) {
	if !w.HasSynced() {
		return nil, fmt.Errorf("watch cache not synced")
	}
	return listUnstructuredMaps(w.wlLister, namespace)
}

// ListClusterQueues returns cached Kueue ClusterQueue objects as maps.
func (w *ClusterWatchCache) ListClusterQueues() ([]map[string]any, error) {
	if !w.HasSynced() {
		return nil, fmt.Errorf("watch cache not synced")
	}
	return listUnstructuredMaps(w.cqLister, "")
}

// ListJobSets returns cached JobSet objects as maps (all namespaces when namespace == "").
func (w *ClusterWatchCache) ListJobSets(namespace string) ([]map[string]any, error) {
	if !w.HasSynced() || w.jsLister == nil {
		return nil, fmt.Errorf("jobset watch cache not synced")
	}
	return listUnstructuredMaps(w.jsLister, namespace)
}

// ListPodMaps converts cached typed *corev1.Pod objects into unstructured maps for legacy map consumers.
func (w *ClusterWatchCache) ListPodMaps(namespace string) ([]map[string]any, error) {
	pods, err := w.ListPods(namespace)
	if err != nil {
		return nil, err
	}
	out := make([]map[string]any, 0, len(pods))
	for _, p := range pods {
		if p == nil {
			continue
		}
		cp := p.DeepCopy()
		if cp.APIVersion == "" {
			cp.APIVersion = "v1"
		}
		if cp.Kind == "" {
			cp.Kind = "Pod"
		}
		if m := typedToUnstructuredMap(cp); m != nil {
			out = append(out, m)
		}
	}
	return out, nil
}
