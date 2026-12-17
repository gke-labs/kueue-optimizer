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
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/metrics"
)

const (
	// ClusterOutageAnnotation triggers simulated total worker cluster failure / recovery on MultiKueueCluster updates.
	ClusterOutageAnnotation = "kueue-optimizer.gke.io/cluster-outage"
	// VanishedWorkloadGraceSec is the absence duration before a tracked MultiKueue Workload is treated as terminal.
	VanishedWorkloadGraceSec = 10.0
	maxApplyBatchChunk       = 200
	outageExitJoinTimeout    = 190 * time.Second
)

type outageState struct {
	mu                    *sync.Mutex
	cachedSnapshots       map[string]map[string]any
	offlineWorkers        map[string]bool
	unreachableWorkers    map[string]bool
	workerOutageEpochs    map[string]float64
	workerOutageIntervals map[string][]metrics.OutageInterval
	nodeTimelines         map[string][]map[string]any
	isStopRequested       func() bool
	out                   io.Writer
	errOut                io.Writer
}

func waitPodsDeleted(ctx context.Context, host *k8sclient.HostClient, ns, labelSelector string, timeout time.Duration, stopCheck func() bool) error {
	deadline := time.Now().Add(timeout)
	for {
		if stopCheck != nil && stopCheck() {
			return nil
		}
		if ctx != nil && ctx.Err() != nil {
			return ctx.Err()
		}
		pods, err := host.ListPods(ctx, ns, labelSelector)
		if err == nil && (pods == nil || len(pods.Items) == 0) {
			return nil
		}
		if time.Now().After(deadline) {
			if err != nil {
				return err
			}
			return fmt.Errorf("timed out waiting for pods (%s) in %s to terminate", labelSelector, ns)
		}
		time.Sleep(250 * time.Millisecond)
	}
}

func simulateWorkerClusterOutage(
	ctx context.Context,
	federation *chamber.MultiKueueFederation,
	clusterName string,
	down bool,
	wallElapsed float64,
	st *outageState,
) error {
	wMgr, ok := federation.Workers[clusterName]
	if !ok || wMgr == nil {
		if st.out != nil {
			fmt.Fprintf(st.out, "  ! [t=%.2fs wall] Ignoring cluster-outage event for unknown worker '%s'\n", wallElapsed, clusterName)
		}
		return nil
	}
	withLock := func(fn func()) {
		if st.mu != nil {
			st.mu.Lock()
			defer st.mu.Unlock()
		}
		fn()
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
		if _, err := wMgr.EnsureKWOKConnection(ctx, false); err != nil {
			return err
		}
		recoveryEpoch := float64(time.Now().UnixNano()) / 1e9
		withLock(func() {
			delete(st.offlineWorkers, clusterName)
			if st.unreachableWorkers != nil {
				delete(st.unreachableWorkers, clusterName)
			}
			startEp, hadStart := st.workerOutageEpochs[clusterName]
			delete(st.workerOutageEpochs, clusterName)
			if st.workerOutageIntervals != nil {
				ivs := st.workerOutageIntervals[clusterName]
				if len(ivs) > 0 && ivs[len(ivs)-1].UpAt == nil {
					ep := recoveryEpoch
					ivs[len(ivs)-1].UpAt = &ep
					st.workerOutageIntervals[clusterName] = ivs
				} else if hadStart {
					ep := recoveryEpoch
					st.workerOutageIntervals[clusterName] = append(ivs, metrics.OutageInterval{DownAt: startEp, UpAt: &ep})
				}
			}
		})
		if st.out != nil {
			fmt.Fprintf(st.out, "  * [t=%.2fs wall] Recovered worker cluster '%s' (scaled %s/deployment/kwok-kube-apiserver back to 1 replica)\n", wallElapsed, clusterName, ns)
		}
		return nil
	}

	outageEpoch := float64(time.Now().UnixNano()) / 1e9
	wasOffline := false
	hadPrevSnap := false
	var prevSnap map[string]any
	wroteSnap := false
	var timelineCopy []map[string]any

	withLock(func() {
		wasOffline = st.offlineWorkers[clusterName]
		prevSnap, hadPrevSnap = st.cachedSnapshots[clusterName]
		if st.nodeTimelines != nil {
			timelineCopy = append([]map[string]any(nil), st.nodeTimelines[clusterName]...)
		}
		if !wasOffline {
			st.offlineWorkers[clusterName] = true
			if st.workerOutageEpochs != nil {
				st.workerOutageEpochs[clusterName] = outageEpoch
			}
			if st.workerOutageIntervals != nil {
				ivs := st.workerOutageIntervals[clusterName]
				if len(ivs) == 0 || ivs[len(ivs)-1].UpAt != nil {
					st.workerOutageIntervals[clusterName] = append(ivs, metrics.OutageInterval{DownAt: outageEpoch, UpAt: nil})
				}
			}
		}
	})

	abortOutage := func() {
		if wasOffline {
			return
		}
		delete(st.offlineWorkers, clusterName)
		if st.workerOutageEpochs != nil && st.workerOutageEpochs[clusterName] == outageEpoch {
			delete(st.workerOutageEpochs, clusterName)
		}
		if st.workerOutageIntervals != nil {
			ivs := st.workerOutageIntervals[clusterName]
			if len(ivs) > 0 && ivs[len(ivs)-1].DownAt == outageEpoch && ivs[len(ivs)-1].UpAt == nil {
				ivs = ivs[:len(ivs)-1]
			}
			if len(ivs) == 0 {
				delete(st.workerOutageIntervals, clusterName)
			} else {
				st.workerOutageIntervals[clusterName] = ivs
			}
		}
		if wroteSnap {
			if hadPrevSnap {
				st.cachedSnapshots[clusterName] = prevSnap
			} else {
				delete(st.cachedSnapshots, clusterName)
			}
		}
	}

	if !wasOffline {
		if client := wMgr.ChamberClient(); client != nil {
			if snap := client.CaptureClusterSaturationSnapshot(ctx, outageEpoch, true, 10*time.Second, nil, timelineCopy); snap != nil {
				if _, ok := snap["capturedAtEpoch"]; !ok {
					snap["capturedAtEpoch"] = outageEpoch
				}
				withLock(func() {
					st.cachedSnapshots[clusterName] = snap
					wroteSnap = true
				})
			}
		}
	}
	if st.isStopRequested != nil && st.isStopRequested() {
		withLock(abortOutage)
		return nil
	}
	if _, err := host.ScaleDeployment(ctx, ns, "kwok-kube-apiserver", 0); err != nil {
		withLock(abortOutage)
		return fmt.Errorf("scale %s/deployment/kwok-kube-apiserver to 0: %w", ns, err)
	}
	wMgr.Close()
	if err := waitPodsDeleted(ctx, host, ns, "app=kwok-kube-apiserver", 25*time.Second, st.isStopRequested); err != nil {
		if st.isStopRequested == nil || !st.isStopRequested() {
			if st.errOut != nil {
				fmt.Fprintf(st.errOut, "  ! [t=%.2fs wall] WARNING: waiting for %s/kwok-kube-apiserver pod termination: %v\n", wallElapsed, ns, err)
			}
		}
	}
	if st.out != nil {
		fmt.Fprintf(st.out, "  ! [t=%.2fs wall] Simulated TOTAL WORKER CLUSTER FAILURE on '%s' (scaled %s/deployment/kwok-kube-apiserver to 0 replicas)\n", wallElapsed, clusterName, ns)
	}
	return nil
}

func stripPostT0TemplateHoldsOnWorker(ctx context.Context, wMgr *chamber.ChamberManager, namespaces []string, timeout time.Duration) int {
	client := wMgr.ChamberClient()
	if client == nil {
		return 0
	}
	nsFilter := make(map[string]bool, len(namespaces))
	for _, ns := range namespaces {
		nsFilter[ns] = true
	}
	path := "/api/v1/pods"
	if len(namespaces) == 1 {
		path = fmt.Sprintf("/api/v1/namespaces/%s/pods", namespaces[0])
	}
	pods, err := client.ListItems(ctx, path, k8sclient.FastFailRequestOptions(timeout))
	if err != nil || len(pods) == 0 {
		return 0
	}
	var toRelease [][2]string
	for _, pod := range pods {
		meta := asMap(pod["metadata"])
		if meta == nil || meta["deletionTimestamp"] != nil {
			continue
		}
		ns := asString(meta["namespace"])
		if ns == "" {
			ns = "default"
		}
		name := asString(meta["name"])
		if name == "" || (len(nsFilter) > 0 && !nsFilter[ns]) {
			continue
		}
		phase := asString(asMap(pod["status"])["phase"])
		if phase == "Succeeded" || phase == "Failed" {
			continue
		}
		if strings.EqualFold(asString(asMap(meta["annotations"])[T0CompletionHoldAnnotation]), "true") {
			toRelease = append(toRelease, [2]string{ns, name})
		}
	}
	if len(toRelease) == 0 {
		return 0
	}
	patchBody := map[string]any{"metadata": map[string]any{"annotations": map[string]any{T0CompletionHoldAnnotation: nil}}}
	released := 0
	for _, pk := range toRelease {
		st, _, err := client.APIRequest(
			ctx, "PATCH",
			fmt.Sprintf("/api/v1/namespaces/%s/pods/%s", pk[0], pk[1]),
			patchBody, "application/merge-patch+json",
			k8sclient.FastFailRequestOptions(timeout),
		)
		if err == nil && st >= 200 && st < 300 {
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
	sort.Strings(toRestore)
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
