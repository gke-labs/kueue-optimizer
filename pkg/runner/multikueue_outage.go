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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/metrics"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

const (
	// ClusterOutageAnnotation triggers simulated total worker cluster failure / recovery on MultiKueueCluster updates.
	ClusterOutageAnnotation = "kueue-optimizer.gke.io/cluster-outage"
	// VanishedWorkloadGraceSec is the absence duration before a tracked MultiKueue Workload is treated as terminal.
	VanishedWorkloadGraceSec = 10.0
	maxApplyBatchChunk       = 200
)

func mkCloneClusterSnapshot(snap *k8sclient.ClusterSnapshot) *k8sclient.ClusterSnapshot {
	if snap == nil {
		return nil
	}
	cp := &k8sclient.ClusterSnapshot{
		CapturedAtEpoch:          snap.CapturedAtEpoch,
		PriorityClasses:          maps.Clone(snap.PriorityClasses),
		LegacyPriorityClassNames: maps.Clone(snap.LegacyPriorityClassNames),
	}
	if snap.Nodes != nil {
		cp.Nodes = make([]corev1.Node, len(snap.Nodes))
		for i := range snap.Nodes {
			snap.Nodes[i].DeepCopyInto(&cp.Nodes[i])
		}
	}
	if snap.Pods != nil {
		cp.Pods = make([]corev1.Pod, len(snap.Pods))
		for i := range snap.Pods {
			snap.Pods[i].DeepCopyInto(&cp.Pods[i])
		}
	}
	if snap.Workloads != nil {
		cp.Workloads = make([]kueuev1beta2.Workload, len(snap.Workloads))
		for i := range snap.Workloads {
			snap.Workloads[i].DeepCopyInto(&cp.Workloads[i])
		}
	}
	if snap.NodeCapacityTimeline != nil {
		cp.NodeCapacityTimeline = make([]k8sclient.NodeCapacityPoint, len(snap.NodeCapacityTimeline))
		for i, pt := range snap.NodeCapacityTimeline {
			cp.NodeCapacityTimeline[i] = pt.Clone()
		}
	}
	return cp
}

// workerHealth encapsulates synchronized simulated-outage and reachability state
// for a MultiKueue replay session so callers never read or mutate shared maps unlocked.
type workerHealth struct {
	mu                sync.Mutex
	offline           map[string]bool
	unreachable       map[string]bool
	pendingDownCounts map[string]int
	outageEpochs      map[string]float64
	outageIntervals   map[string][]metrics.OutageInterval
	cachedSnapshots   map[string]*k8sclient.ClusterSnapshot
}

func newWorkerHealth() *workerHealth {
	return &workerHealth{
		offline:           make(map[string]bool),
		unreachable:       make(map[string]bool),
		pendingDownCounts: make(map[string]int),
		outageEpochs:      make(map[string]float64),
		outageIntervals:   make(map[string][]metrics.OutageInterval),
		cachedSnapshots:   make(map[string]*k8sclient.ClusterSnapshot),
	}
}

func (h *workerHealth) MarkPendingDown(cluster string) {
	h.mu.Lock()
	h.pendingDownCounts[cluster]++
	h.mu.Unlock()
}

func (h *workerHealth) DonePendingDown(cluster string) {
	h.mu.Lock()
	h.pendingDownCounts[cluster]--
	if h.pendingDownCounts[cluster] <= 0 {
		delete(h.pendingDownCounts, cluster)
	}
	h.mu.Unlock()
}

func (h *workerHealth) MarkUnreachable(cluster string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	first := !h.unreachable[cluster]
	h.unreachable[cluster] = true
	return first
}

func (h *workerHealth) ClearUnreachable(cluster string) {
	h.mu.Lock()
	delete(h.unreachable, cluster)
	h.mu.Unlock()
}

func (h *workerHealth) BeginOutage(cluster string, outageEpoch float64) (wasOffline bool, prevSnap *k8sclient.ClusterSnapshot, hadPrevSnap bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	wasOffline = h.offline[cluster]
	prevSnap, hadPrevSnap = h.cachedSnapshots[cluster]
	if !wasOffline {
		h.offline[cluster] = true
		h.outageEpochs[cluster] = outageEpoch
		ivs := h.outageIntervals[cluster]
		if len(ivs) == 0 || ivs[len(ivs)-1].UpAt != nil {
			h.outageIntervals[cluster] = append(ivs, metrics.OutageInterval{DownAt: outageEpoch, UpAt: nil})
		}
	}
	return wasOffline, prevSnap, hadPrevSnap
}

func (h *workerHealth) SetSnapshot(cluster string, snap *k8sclient.ClusterSnapshot) {
	h.mu.Lock()
	h.cachedSnapshots[cluster] = snap
	h.mu.Unlock()
}

func (h *workerHealth) AbortOutage(cluster string, outageEpoch float64, wasOffline, wroteSnap, hadPrevSnap bool, prevSnap *k8sclient.ClusterSnapshot) {
	if wasOffline {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.offline, cluster)
	if h.outageEpochs[cluster] == outageEpoch {
		delete(h.outageEpochs, cluster)
	}
	ivs := h.outageIntervals[cluster]
	if len(ivs) > 0 && ivs[len(ivs)-1].DownAt == outageEpoch && ivs[len(ivs)-1].UpAt == nil {
		ivs = ivs[:len(ivs)-1]
	}
	if len(ivs) == 0 {
		delete(h.outageIntervals, cluster)
	} else {
		h.outageIntervals[cluster] = ivs
	}
	if wroteSnap {
		if hadPrevSnap {
			h.cachedSnapshots[cluster] = prevSnap
		} else {
			delete(h.cachedSnapshots, cluster)
		}
	}
}

func (h *workerHealth) MarkRecovered(cluster string, recoveryEpoch float64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.offline, cluster)
	delete(h.unreachable, cluster)
	startEp, hadStart := h.outageEpochs[cluster]
	delete(h.outageEpochs, cluster)
	ivs := h.outageIntervals[cluster]
	if len(ivs) > 0 && ivs[len(ivs)-1].UpAt == nil {
		ep := recoveryEpoch
		ivs[len(ivs)-1].UpAt = &ep
		h.outageIntervals[cluster] = ivs
	} else if hadStart {
		ep := recoveryEpoch
		h.outageIntervals[cluster] = append(ivs, metrics.OutageInterval{DownAt: startEp, UpAt: &ep})
	}
}

func (h *workerHealth) OfflineSnapshot() map[string]bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make(map[string]bool, len(h.offline)+len(h.pendingDownCounts))
	for w := range h.offline {
		out[w] = true
	}
	for w, cnt := range h.pendingDownCounts {
		if cnt > 0 {
			out[w] = true
		}
	}
	return out
}

func (h *workerHealth) DownSnapshot() map[string]bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make(map[string]bool, len(h.offline)+len(h.unreachable)+len(h.pendingDownCounts))
	for w := range h.offline {
		out[w] = true
	}
	for w := range h.unreachable {
		out[w] = true
	}
	for w, cnt := range h.pendingDownCounts {
		if cnt > 0 {
			out[w] = true
		}
	}
	return out
}

// Report returns an immutable snapshot copy safe to read after replay exits.
func (h *workerHealth) Report() *MultiKueueOutageReport {
	h.mu.Lock()
	defer h.mu.Unlock()
	rep := &MultiKueueOutageReport{
		OfflineWorkers:        maps.Clone(h.offline),
		UnreachableWorkers:    maps.Clone(h.unreachable),
		WorkerOutageEpochs:    maps.Clone(h.outageEpochs),
		WorkerOutageIntervals: make(map[string][]metrics.OutageInterval, len(h.outageIntervals)),
		CachedSnapshots:       make(map[string]*k8sclient.ClusterSnapshot, len(h.cachedSnapshots)),
	}
	for k, ivs := range h.outageIntervals {
		cp := make([]metrics.OutageInterval, len(ivs))
		for i, iv := range ivs {
			if iv.UpAt != nil {
				u := *iv.UpAt
				iv.UpAt = &u
			}
			cp[i] = iv
		}
		rep.WorkerOutageIntervals[k] = cp
	}
	for k, snap := range h.cachedSnapshots {
		if snap != nil {
			rep.CachedSnapshots[k] = mkCloneClusterSnapshot(snap)
		}
	}
	return rep
}

type outageState struct {
	health           *workerHealth
	nodeTimelineOf   func(clusterName string) []k8sclient.NodeCapacityPoint
	isStopRequested  func() bool
	enableWatchCache bool
	out              io.Writer
	errOut           io.Writer
}

func waitPodsDeleted(ctx context.Context, host *k8sclient.HostClient, ns, labelSelector string, timeout time.Duration, stopCheck func() bool) error {
	return pollUntil(ctx, timeout, 250*time.Millisecond, stopCheck,
		func() (bool, error) {
			pods, err := host.ListPods(ctx, ns, labelSelector)
			return err == nil && (pods == nil || len(pods.Items) == 0), err
		},
		func(lastErr error) error {
			if lastErr != nil {
				return lastErr
			}
			return fmt.Errorf("timed out waiting for pods (%s) in %s to terminate", labelSelector, ns)
		},
	)
}

func simulateWorkerClusterOutage(
	ctx context.Context,
	federation *chamber.MultiKueueFederation,
	clusterName string,
	down bool,
	wallElapsed float64,
	st *outageState,
) error {
	out, errOut := schema.NewSyncWriterPair(st.out, st.errOut)
	wMgr, ok := federation.Workers[clusterName]
	if !ok || wMgr == nil {
		if out != nil {
			fmt.Fprintf(out, "  ! [t=%.2fs wall] Ignoring cluster-outage event for unknown worker '%s'\n", wallElapsed, clusterName)
		}
		return nil
	}
	if st.isStopRequested != nil && st.isStopRequested() {
		return nil
	}

	host, err := wMgr.EnsureHostClient()
	if err != nil {
		return fmt.Errorf("ensure host client for worker '%s': %w", clusterName, err)
	}
	ns := wMgr.ChamberNamespace

	if !down {
		if _, err := host.ScaleDeployment(ctx, ns, "kwok-kube-apiserver", 1); err != nil {
			return fmt.Errorf("scale %s/deployment/kwok-kube-apiserver to 1: %w", ns, err)
		}
		if st.isStopRequested != nil && st.isStopRequested() {
			return nil
		}
		if err := waitDeploymentReady(ctx, host, ns, "kwok-kube-apiserver", 90*time.Second, st.isStopRequested); err != nil {
			return err
		}
		if st.isStopRequested != nil && st.isStopRequested() {
			return nil
		}
		cc, err := wMgr.EnsureKWOKConnection(ctx, false)
		if err != nil {
			return err
		}
		if st.isStopRequested != nil && st.isStopRequested() {
			return nil
		}
		recoveryEpoch := float64(time.Now().UnixNano()) / 1e9
		st.health.MarkRecovered(clusterName, recoveryEpoch)
		if st.enableWatchCache && cc != nil && cc.Clientset() != nil && cc.Dynamic() != nil && wMgr.WatchCache() == nil {
			if wc, wcErr := k8sclient.NewClusterWatchCache(cc, true); wcErr == nil {
				if wc.Start(ctx, 5*time.Second) == nil {
					if st.isStopRequested != nil && st.isStopRequested() {
						wc.Stop()
					} else {
						wMgr.SetWatchCache(wc)
					}
				} else {
					wc.Stop()
				}
			}
		}
		if out != nil {
			fmt.Fprintf(out, "  * [t=%.2fs wall] Recovered worker cluster '%s' (scaled %s/deployment/kwok-kube-apiserver back to 1 replica)\n", wallElapsed, clusterName, ns)
		}
		return nil
	}

	outageEpoch := float64(time.Now().UnixNano()) / 1e9
	var timelineCopy []k8sclient.NodeCapacityPoint
	if st.nodeTimelineOf != nil {
		timelineCopy = st.nodeTimelineOf(clusterName)
	}
	wasOffline, prevSnap, hadPrevSnap := st.health.BeginOutage(clusterName, outageEpoch)
	wroteSnap := false

	if !wasOffline {
		if client := wMgr.ChamberClient(); client != nil {
			if snap := client.CaptureClusterSaturationSnapshot(ctx, outageEpoch, true, 10*time.Second, nil, timelineCopy); snap != nil {
				if snap.CapturedAtEpoch == 0 && outageEpoch != 0 {
					snap.CapturedAtEpoch = outageEpoch
				}
				st.health.SetSnapshot(clusterName, snap)
				wroteSnap = true
			}
		}
	}
	if st.isStopRequested != nil && st.isStopRequested() {
		st.health.AbortOutage(clusterName, outageEpoch, wasOffline, wroteSnap, hadPrevSnap, prevSnap)
		return nil
	}
	// Close watch cache, ChamberClient, and port-forward BEFORE scaling kwok-kube-apiserver to 0
	// so active informers/clients never race to reconnect against a terminating apiserver.
	wMgr.Close()
	if _, err := host.ScaleDeployment(ctx, ns, "kwok-kube-apiserver", 0); err != nil {
		// ScaleDeployment(0) did not take the apiserver offline.
		// If shutdown/cancellation is already active, roll back the phantom outage immediately
		// without attempting to reconnect so reports never retain an open OutageInterval.
		if (st.isStopRequested != nil && st.isStopRequested()) || ctx.Err() != nil {
			st.health.AbortOutage(clusterName, outageEpoch, wasOffline, wroteSnap, hadPrevSnap, prevSnap)
			return fmt.Errorf("scale %s/deployment/kwok-kube-apiserver to 0: %w", ns, err)
		}
		// Otherwise re-establish connection (and watch cache) with a bounded timeout BEFORE
		// rolling back offline state so we never mark a worker online with a nil ChamberClient.
		reconnCtx, reconnCancel := context.WithTimeout(ctx, 15*time.Second)
		defer reconnCancel()
		if cc, reconnErr := wMgr.EnsureKWOKConnection(reconnCtx, false); reconnErr == nil && cc != nil {
			if (st.isStopRequested != nil && st.isStopRequested()) || ctx.Err() != nil {
				wMgr.Close()
				st.health.AbortOutage(clusterName, outageEpoch, wasOffline, wroteSnap, hadPrevSnap, prevSnap)
				return fmt.Errorf("scale %s/deployment/kwok-kube-apiserver to 0: %w", ns, err)
			}
			if st.enableWatchCache && cc.Clientset() != nil && cc.Dynamic() != nil && wMgr.WatchCache() == nil {
				if wc, wcErr := k8sclient.NewClusterWatchCache(cc, true); wcErr == nil {
					if wc.Start(reconnCtx, 5*time.Second) == nil {
						if (st.isStopRequested != nil && st.isStopRequested()) || ctx.Err() != nil {
							wc.Stop()
							wMgr.Close()
						} else {
							wMgr.SetWatchCache(wc)
						}
					} else {
						wc.Stop()
					}
				}
			}
			st.health.AbortOutage(clusterName, outageEpoch, wasOffline, wroteSnap, hadPrevSnap, prevSnap)
		} else if (st.isStopRequested != nil && st.isStopRequested()) || errors.Is(ctx.Err(), context.Canceled) {
			st.health.AbortOutage(clusterName, outageEpoch, wasOffline, wroteSnap, hadPrevSnap, prevSnap)
		}
		return fmt.Errorf("scale %s/deployment/kwok-kube-apiserver to 0: %w", ns, err)
	}
	if err := waitPodsDeleted(ctx, host, ns, "app.kubernetes.io/component=kube-apiserver", 25*time.Second, st.isStopRequested); err != nil {
		if st.isStopRequested == nil || !st.isStopRequested() {
			if errOut != nil {
				fmt.Fprintf(errOut, "  ! [t=%.2fs wall] WARNING: waiting for %s/kwok-kube-apiserver pod termination: %v\n", wallElapsed, ns, err)
			}
		}
	}
	if out != nil {
		fmt.Fprintf(out, "  ! [t=%.2fs wall] Simulated TOTAL WORKER CLUSTER FAILURE on '%s' (scaled %s/deployment/kwok-kube-apiserver to 0 replicas)\n", wallElapsed, clusterName, ns)
	}
	return nil
}

func stripPostT0TemplateHoldsOnWorker(ctx context.Context, wMgr *chamber.ChamberManager, namespaces []string, timeout time.Duration) int {
	client := wMgr.ChamberClient()
	if client == nil || client.Clientset() == nil {
		return 0
	}
	nsFilter := make(map[string]bool, len(namespaces))
	for _, ns := range namespaces {
		nsFilter[ns] = true
	}
	listNS := metav1.NamespaceAll
	if len(namespaces) == 1 {
		listNS = namespaces[0]
	}
	listCtx, listCancel := k8sclient.WithFastFailTimeout(ctx, timeout)
	podList, err := mkListPodsNoRetry(listCtx, client, listNS)
	listCancel()
	if err != nil || podList == nil || len(podList.Items) == 0 {
		return 0
	}
	var toRelease [][2]string
	for i := range podList.Items {
		pod := &podList.Items[i]
		if pod.DeletionTimestamp != nil || pod.Name == "" {
			continue
		}
		ns := pod.Namespace
		if ns == "" {
			ns = "default"
		}
		if len(nsFilter) > 0 && !nsFilter[ns] {
			continue
		}
		if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
			continue
		}
		if strings.EqualFold(pod.Annotations[T0CompletionHoldAnnotation], "true") {
			toRelease = append(toRelease, [2]string{ns, pod.Name})
		}
	}
	if len(toRelease) == 0 {
		return 0
	}
	type clearAnnPatch struct {
		Metadata struct {
			Annotations map[string]*string `json:"annotations"`
		} `json:"metadata"`
	}
	var patch clearAnnPatch
	patch.Metadata.Annotations = map[string]*string{T0CompletionHoldAnnotation: nil}
	patchBody, err := json.Marshal(patch)
	if err != nil {
		return 0
	}
	released := 0
	for _, pk := range toRelease {
		pCtx, pCancel := k8sclient.WithFastFailTimeout(ctx, timeout)
		_, err := client.Clientset().CoreV1().Pods(pk[0]).Patch(pCtx, pk[1], types.MergePatchType, patchBody, metav1.PatchOptions{})
		pCancel()
		if err == nil {
			released++
		}
	}
	return released
}

func restoreSimulatedOutageWorkers(ctx context.Context, federation *chamber.MultiKueueFederation, offlineWorkers map[string]bool, out, errOut io.Writer) {
	var toRestore []string
	for w := range offlineWorkers {
		if _, ok := federation.Workers[w]; ok {
			toRestore = append(toRestore, w)
		}
	}
	slices.Sort(toRestore)
	if len(toRestore) == 0 {
		return
	}
	var restored []string
	for _, wName := range toRestore {
		wMgr := federation.Workers[wName]
		host, err := wMgr.EnsureHostClient()
		if err != nil {
			if errOut != nil {
				fmt.Fprintf(errOut, "WARNING: could not restore %s/deployment/kwok-kube-apiserver to 1 replica: %v\n", wMgr.ChamberNamespace, err)
			}
			continue
		}
		if _, err := host.ScaleDeployment(ctx, wMgr.ChamberNamespace, "kwok-kube-apiserver", 1); err != nil {
			if errOut != nil {
				fmt.Fprintf(errOut, "WARNING: could not restore %s/deployment/kwok-kube-apiserver to 1 replica: %v\n", wMgr.ChamberNamespace, err)
			}
			continue
		}
		restored = append(restored, wName)
	}
	if len(restored) > 0 && out != nil {
		fmt.Fprintf(out, "==> Scaled simulated-outage worker(s) %s back to 1 replica before exit (--no-cleanup).\n", strings.Join(restored, ", "))
	}
}
