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

package demo

import (
	"context"
	"fmt"
	"io"
	"math"
	"strings"
	"sync"
	"time"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/metrics"
)

const (
	maxMultiKueueWorkerReconnectAttempts = 5
	maxMultiKueuePrepWorkers             = 8
)

type multiKueueRuntimeHooks struct {
	createFederation    func(topo *chamber.MultiKueueTopology, opts chamber.CreateMultiKueueFederationOptions) (*chamber.MultiKueueFederation, error)
	deployFederation    func(ctx context.Context, fed *chamber.MultiKueueFederation, opts chamber.DeployFederationOptions) ([]string, error)
	cleanupChambers     func(ctx context.Context, fed *chamber.MultiKueueFederation, onlyCreated bool) []string
	cleanupWorkloads    func(ctx context.Context, fed *chamber.MultiKueueFederation) []string
	removeDockerTags    func(ctx context.Context, tags []string)
	readLiveFairSharing func(ctx context.Context, mgr *chamber.ChamberManager) (*bool, error)
	configureFederation func(ctx context.Context, fed *chamber.MultiKueueFederation, opts chamber.ConfigureMultiKueueFederationOptions) (*chamber.MultiKueueConnectivityReport, error)
	applyJobSets        func(ctx context.Context, mgr *chamber.ChamberManager, docs []map[string]any) error
	queryStatus         func(ctx context.Context, fed *chamber.MultiKueueFederation, opts chamber.QueryMultiKueueStatusOptions) chamber.MultiKueueStatus
	reconnectChamber    func(ctx context.Context, mgr *chamber.ChamberManager) error
	captureEndSnapshots func(ctx context.Context, fed *chamber.MultiKueueFederation, evalEpoch float64) map[string]map[string]any
	waitForPromScrape   func(ctx context.Context, mgr *chamber.ChamberManager, targetEpoch float64) (int64, error)
	collectMetrics      func(ctx context.Context, opts metrics.MultiKueueCollectOptions) (*metrics.MultiKueueMetricsBundle, error)
	computeReport       func(bundle *metrics.MultiKueueMetricsBundle, opts metrics.MultiKueueReportOptions) *metrics.MultiKueueReport
	printReport         func(out io.Writer, report *metrics.MultiKueueReport)
	writeReportJSON     func(path string, report *metrics.MultiKueueReport) error
	now                 func() time.Time
	nowEpoch            func() float64
	sleep               func(ctx context.Context, d time.Duration) error
}

func resolveMultiKueueHooks(custom *multiKueueRuntimeHooks) multiKueueRuntimeHooks {
	var h multiKueueRuntimeHooks
	if custom != nil {
		h = *custom
	}
	if h.createFederation == nil {
		h.createFederation = chamber.CreateMultiKueueFederation
	}
	if h.deployFederation == nil {
		h.deployFederation = chamber.DeployMultiKueueFederation
	}
	if h.cleanupChambers == nil {
		h.cleanupChambers = func(ctx context.Context, fed *chamber.MultiKueueFederation, onlyCreated bool) []string {
			return fed.CleanupChambers(ctx, onlyCreated, 0)
		}
	}
	if h.cleanupWorkloads == nil {
		h.cleanupWorkloads = func(ctx context.Context, fed *chamber.MultiKueueFederation) []string {
			return chamber.CleanupMultiKueueWorkloadsViaAPI(ctx, fed, true, 30*time.Second)
		}
	}
	if h.removeDockerTags == nil {
		h.removeDockerTags = chamber.RemoveLocalDockerTags
	}
	if h.readLiveFairSharing == nil {
		h.readLiveFairSharing = func(ctx context.Context, mgr *chamber.ChamberManager) (*bool, error) {
			return mgr.ReadLiveKueueFairSharing(ctx)
		}
	}
	if h.configureFederation == nil {
		h.configureFederation = chamber.ConfigureMultiKueueFederation
	}
	if h.applyJobSets == nil {
		h.applyJobSets = func(ctx context.Context, mgr *chamber.ChamberManager, docs []map[string]any) error {
			cc := mgr.ChamberClient()
			if cc == nil {
				var err error
				cc, err = mgr.EnsureKWOKConnection(ctx, false)
				if err != nil {
					return err
				}
			}
			return cc.ApplyManifestsParallel(ctx, docs, 16, "")
		}
	}
	if h.queryStatus == nil {
		h.queryStatus = chamber.QueryMultiKueueStatus
	}
	if h.reconnectChamber == nil {
		h.reconnectChamber = func(ctx context.Context, mgr *chamber.ChamberManager) error {
			_, err := mgr.EnsureKWOKConnection(ctx, false)
			return err
		}
	}
	if h.captureEndSnapshots == nil {
		h.captureEndSnapshots = func(ctx context.Context, fed *chamber.MultiKueueFederation, evalEpoch float64) map[string]map[string]any {
			return chamber.CaptureFederationEndSnapshots(ctx, fed, evalEpoch, nil, nil, 15*time.Second)
		}
	}
	if h.waitForPromScrape == nil {
		h.waitForPromScrape = func(ctx context.Context, mgr *chamber.ChamberManager, targetEpoch float64) (int64, error) {
			return mgr.WaitForPrometheusScrape(ctx, targetEpoch)
		}
	}
	if h.collectMetrics == nil {
		h.collectMetrics = metrics.CollectMultiKueueMetrics
	}
	if h.computeReport == nil {
		h.computeReport = metrics.ComputeMultiKueueReport
	}
	if h.printReport == nil {
		h.printReport = metrics.PrintMultiKueueReport
	}
	if h.writeReportJSON == nil {
		h.writeReportJSON = metrics.WriteReportJSON
	}
	if h.now == nil {
		h.now = time.Now
	}
	if h.nowEpoch == nil {
		h.nowEpoch = func() float64 { return float64(time.Now().UnixNano()) / 1e9 }
	}
	if h.sleep == nil {
		h.sleep = sleepContext
	}
	return h
}

// ManagerUnreachableError returns an error when the management chamber has remained
// unreachable past watchTimeout or stallTimeout, or nil if neither deadline has expired.
func ManagerUnreachableError(
	now, watchStart time.Time,
	watchTimeout *time.Duration,
	lastProgress time.Time,
	stallTimeout time.Duration,
	managerNamespace string,
) error {
	if watchTimeout != nil && now.Sub(watchStart) >= *watchTimeout {
		return fmt.Errorf(
			"Timed out after %.0fs waiting for MultiKueue JobSets to finish (manager chamber '%s' unreachable).",
			watchTimeout.Seconds(), managerNamespace,
		)
	}
	if now.Sub(lastProgress) >= stallTimeout {
		return fmt.Errorf(
			"MultiKueue demo watch stalled for %.0fs: manager chamber '%s' remains unreachable.",
			now.Sub(lastProgress).Seconds(), managerNamespace,
		)
	}
	return nil
}

func buildWorkerManifestBundles(
	topo *chamber.MultiKueueTopology,
	enableFairSharing bool,
) (map[string]chamber.WorkerManifestBundle, map[string][]map[string]any, error) {
	bundles := make(map[string]chamber.WorkerManifestBundle, len(topo.Workers))
	nodesByCluster := make(map[string][]map[string]any, len(topo.Workers))
	for _, wSpec := range topo.Workers {
		wNodes, wQueues, err := chamber.BuildWorkerChamberManifests(topo, wSpec, enableFairSharing, nil)
		if err != nil {
			return nil, nil, err
		}
		bundles[wSpec.ClusterName] = chamber.WorkerManifestBundle{Nodes: wNodes, Queues: wQueues}
		nodesByCluster[wSpec.ClusterName] = wNodes
	}
	return bundles, nodesByCluster, nil
}

func executeMultiKueueLiveDemo(
	ctx context.Context,
	fed *chamber.MultiKueueFederation,
	v *ValidatedMultiKueueDemo,
	h multiKueueRuntimeHooks,
	shouldCleanup bool,
	stdout, stderr io.Writer,
) (failedJobSets int, retErr error) {
	topo := v.Topology
	o := v.Options
	enableFS := v.EnableFairSharing

	var (
		workerBundles  map[string]chamber.WorkerManifestBundle
		workerNodeDocs map[string][]map[string]any
		builtTags      []string
		runSucceeded   bool
	)

	if !o.SkipChamberDeploy {
		var err error
		workerBundles, workerNodeDocs, err = buildWorkerManifestBundles(topo, enableFS)
		if err != nil {
			fed.Close()
			return 0, err
		}
	}

	// Tear down federation chambers BEFORE removing temporary shared Docker build tags.
	defer func() {
		cleanCtx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
		defer cancel()
		if shouldCleanup {
			onlyCreated := !runSucceeded
			errs := h.cleanupChambers(cleanCtx, fed, onlyCreated)
			if len(errs) > 0 {
				msg := "MultiKueue chamber cleanup failed:\n  - " + strings.Join(errs, "\n  - ")
				if runSucceeded && retErr == nil {
					retErr = fmt.Errorf("%s", msg)
				} else {
					_, _ = fmt.Fprintf(stderr, "WARN: %s\n", msg)
				}
			}
		} else {
			fed.Close()
		}
		if len(builtTags) > 0 {
			h.removeDockerTags(cleanCtx, builtTags)
		}
	}()

	if !o.SkipChamberDeploy {
		var err error
		builtTags, err = h.deployFederation(ctx, fed, chamber.DeployFederationOptions{
			WorkerInitialNodes: workerNodeDocs,
		})
		if err != nil {
			return 0, err
		}
	} else {
		if liveFS, liveErr := h.readLiveFairSharing(ctx, fed.Manager); liveErr == nil && liveFS != nil {
			enableFS = *liveFS
		}
		var err error
		workerBundles, _, err = buildWorkerManifestBundles(topo, enableFS)
		if err != nil {
			return 0, err
		}
	}

	connStatus, err := h.configureFederation(ctx, fed, chamber.ConfigureMultiKueueFederationOptions{
		EnableFairSharing:        enableFS,
		CleanupExistingWorkloads: true,
		WorkerManifestsByCluster: workerBundles,
	})
	if err != nil {
		return 0, err
	}
	_, _ = fmt.Fprintln(stdout, "==> MultiKueue Connectivity Status:")
	if connStatus != nil {
		for _, w := range topo.Workers {
			cInfo := connStatus.Clusters[w.ClusterName]
			_, _ = fmt.Fprintf(stdout, "    MultiKueueCluster/%s: %s\n", w.ClusterName, cInfo.Detail)
		}
		_, _ = fmt.Fprintf(stdout, "    AdmissionCheck/%s: %s\n", topo.AdmissionCheckName, connStatus.AdmissionCheck.Detail)
	}

	if o.SetupOnly {
		_, _ = fmt.Fprintln(stdout, "")
		_, _ = fmt.Fprintln(stdout, "==> Setup complete (--setup-only). Federation chambers left running.")
		runSucceeded = true
		return 0, nil
	}

	jobsetDocs, totalPods, err := BuildDemoJobSetsForTopology(topo, o)
	if err != nil {
		return 0, err
	}
	if len(jobsetDocs) > 0 {
		_, _ = fmt.Fprintf(
			stdout,
			"==> Submitting %d JobSets (%d total pods) to management cluster '%s' namespace '%s' (LocalQueue: '%s' -> MultiKueue -> %d workers)...\n",
			len(jobsetDocs), totalPods, topo.ManagerNamespace, topo.WorkloadNamespace, topo.LocalQueueName, topo.WorkerCount(),
		)
	} else {
		_, _ = fmt.Fprintln(stdout, "==> 0 JobSets requested (--jobsets 0); skipping submission and metrics report.")
	}

	demoStartEpoch := h.nowEpoch()
	if len(jobsetDocs) > 0 {
		if err := h.applyJobSets(ctx, fed.Manager, jobsetDocs); err != nil {
			return 0, err
		}
	}

	if v.Watch && len(jobsetDocs) > 0 {
		failedJobSets, err = watchMultiKueueJobSets(ctx, fed, v, h, len(jobsetDocs), stdout, stderr)
		if err != nil {
			return failedJobSets, err
		}
	}

	demoEndEpoch := h.nowEpoch()
	if v.Watch && len(jobsetDocs) > 0 {
		if err := captureAndReportMultiKueueMetrics(
			ctx, fed, v, h, demoStartEpoch, demoEndEpoch, len(jobsetDocs), totalPods, stdout, stderr,
		); err != nil {
			return failedJobSets, err
		}
	}

	runSucceeded = true
	return failedJobSets, nil
}

func watchMultiKueueJobSets(
	ctx context.Context,
	fed *chamber.MultiKueueFederation,
	v *ValidatedMultiKueueDemo,
	h multiKueueRuntimeHooks,
	jobSetCount int,
	stdout, stderr io.Writer,
) (int, error) {
	topo := v.Topology
	_, _ = fmt.Fprintf(stdout, "\n==> Watching %d JobSets across manager + %d workers...\n", jobSetCount, topo.WorkerCount())

	watchStart := h.now()
	effExec := v.ExecSeconds
	if effExec <= 0 {
		effExec = 10.0
	}
	stallTimeout := time.Duration(math.Max(120.0, effExec*4.0) * float64(time.Second))
	lastProgress := watchStart
	lastDoneCount := -1

	pollInterval := v.Options.PollInterval
	if pollInterval <= 0 {
		pollInterval = defaultDemoPollInterval
	}
	statusOpts := chamber.QueryMultiKueueStatusOptions{
		IncludeKueueWorkloads: false,
		FastFail:              true,
		IncludeClusterQueues:  true,
		IncludeJobSets:        true,
	}

	workerUnreachablePolls := make(map[string]int, len(topo.Workers))
	workerReconnectAttempts := make(map[string]int, len(topo.Workers))

	for {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		stSnap := h.queryStatus(ctx, fed, statusOpts)
		mSt := stSnap.ManagerStatus
		if !mSt.Reachable {
			nowT := h.now()
			if v.WatchTimeout != nil && nowT.Sub(watchStart) >= *v.WatchTimeout {
				return 0, fmt.Errorf(
					"Timed out after %.0fs waiting for MultiKueue JobSets to finish (manager chamber '%s' unreachable).",
					v.WatchTimeout.Seconds(), topo.ManagerNamespace,
				)
			}
			_, _ = fmt.Fprintf(stdout, "  [MultiKueue] Manager chamber '%s' unreachable; reconnecting port-forward...\n", topo.ManagerNamespace)
			reconnectOK := false
			if rcErr := h.reconnectChamber(ctx, fed.Manager); rcErr != nil {
				_, _ = fmt.Fprintf(stderr, "  [MultiKueue] Manager reconnect failed: %v\n", rcErr)
			} else {
				reconnectOK = true
			}
			nowT = h.now()
			if err := ManagerUnreachableError(nowT, watchStart, v.WatchTimeout, lastProgress, stallTimeout, topo.ManagerNamespace); err != nil {
				return 0, err
			}
			waitDur := pollInterval
			if reconnectOK {
				waitDur = min(time.Second, pollInterval)
			}
			if err := h.sleep(ctx, waitDur); err != nil {
				return 0, err
			}
			continue
		}

		mAdm := mSt.WorkloadsAdmitted
		if val, ok := mSt.CQAdmittedByName[topo.ClusterQueueName]; ok {
			mAdm = val
		}
		mPend := mSt.WorkloadsPending
		if val, ok := mSt.CQPendingByName[topo.ClusterQueueName]; ok {
			mPend = val
		}
		resPart := ""
		if mSt.WorkloadsQuotaReserved != 0 {
			resPart = fmt.Sprintf(",res=%d", mSt.WorkloadsQuotaReserved)
		}

		workerParts := make([]string, 0, len(topo.Workers))
		totalRunningPods := 0
		var workersToReconnect []string
		for _, w := range topo.Workers {
			wSt, ok := stSnap.WorkerStatuses[w.ClusterName]
			var podsPart string
			if ok {
				workerUnreachablePolls[w.ClusterName] = 0
				workerReconnectAttempts[w.ClusterName] = 0
				totalRunningPods += wSt.PodsRunning
				podsPart = fmt.Sprintf("%dr/%dp", wSt.PodsRunning, wSt.PodsPending)
			} else {
				workerUnreachablePolls[w.ClusterName]++
				streak := workerUnreachablePolls[w.ClusterName]
				attempts := workerReconnectAttempts[w.ClusterName]
				if attempts < maxMultiKueueWorkerReconnectAttempts && (streak == 1 || streak%3 == 0) {
					workersToReconnect = append(workersToReconnect, w.ClusterName)
				}
				podsPart = "unreachable"
			}
			workerParts = append(workerParts, fmt.Sprintf(
				"%s:disp=%d/fin=%d,pods=%s",
				w.ClusterName, stSnap.DispatchedByWorker[w.ClusterName], stSnap.FinishedByWorker[w.ClusterName], podsPart,
			))
		}

		doneCount := mSt.JobSetsComplete + mSt.JobSetsFailed
		_, _ = fmt.Fprintf(
			stdout,
			"  [MultiKueue] Mgr JobSets Done: %2d/%2d (ok=%d, fail=%d) | Mgr CQ[adm=%2d%s,pend=%2d] | %s\n",
			doneCount, jobSetCount, mSt.JobSetsComplete, mSt.JobSetsFailed, mAdm, resPart, mPend, strings.Join(workerParts, " | "),
		)
		if doneCount >= jobSetCount {
			_, _ = fmt.Fprintf(stdout, "==> All %d JobSets reached terminal state (completed=%d, failed=%d)!\n", jobSetCount, mSt.JobSetsComplete, mSt.JobSetsFailed)
			return mSt.JobSetsFailed, nil
		}

		reconnectedAny := reconnectWorkersParallel(ctx, fed, workersToReconnect, workerReconnectAttempts, h, stderr)

		nowT := h.now()
		if reconnectedAny && doneCount <= lastDoneCount && totalRunningPods == 0 && nowT.Sub(lastProgress) >= stallTimeout {
			// Re-poll once after slow reconnects so stall timeout is evaluated against a
			// fresh post-reconnect snapshot rather than stale pre-reconnect counts.
			freshSnap := h.queryStatus(ctx, fed, statusOpts)
			if freshSnap.ManagerStatus.Reachable {
				stSnap = freshSnap
				mSt = freshSnap.ManagerStatus
				doneCount = mSt.JobSetsComplete + mSt.JobSetsFailed
				totalRunningPods = 0
				for wName, ws := range freshSnap.WorkerStatuses {
					totalRunningPods += ws.PodsRunning
					workerUnreachablePolls[wName] = 0
					workerReconnectAttempts[wName] = 0
				}
				if doneCount >= jobSetCount {
					_, _ = fmt.Fprintf(stdout, "==> All %d JobSets reached terminal state (completed=%d, failed=%d)!\n", jobSetCount, mSt.JobSetsComplete, mSt.JobSetsFailed)
					return mSt.JobSetsFailed, nil
				}
				nowT = h.now()
			}
		}

		if doneCount > lastDoneCount || totalRunningPods > 0 {
			lastDoneCount = doneCount
			lastProgress = nowT
		} else if nowT.Sub(lastProgress) >= stallTimeout {
			return 0, fmt.Errorf(
				"MultiKueue demo watch stalled for %.0fs with %d/%d JobSets completed, 0 running worker pods, and %d/%d reachable worker(s).",
				nowT.Sub(lastProgress).Seconds(), doneCount, jobSetCount, len(stSnap.WorkerStatuses), topo.WorkerCount(),
			)
		}

		if v.WatchTimeout != nil && nowT.Sub(watchStart) >= *v.WatchTimeout {
			return 0, fmt.Errorf(
				"Timed out after %.0fs waiting for MultiKueue JobSets to finish (%d/%d completed).",
				v.WatchTimeout.Seconds(), doneCount, jobSetCount,
			)
		}

		if err := h.sleep(ctx, pollInterval); err != nil {
			return 0, err
		}
	}
}

func reconnectWorkersParallel(
	ctx context.Context,
	fed *chamber.MultiKueueFederation,
	workersToReconnect []string,
	attemptsByWorker map[string]int,
	h multiKueueRuntimeHooks,
	stderr io.Writer,
) bool {
	if len(workersToReconnect) == 0 {
		return false
	}
	type rcResult struct {
		name string
		ok   bool
		err  error
	}
	for _, cName := range workersToReconnect {
		if fed.Workers[cName] != nil {
			attemptsByWorker[cName]++
		}
	}

	results := make([]rcResult, len(workersToReconnect))
	runOne := func(idx int, cName string) {
		wMgr := fed.Workers[cName]
		if wMgr == nil {
			results[idx] = rcResult{name: cName}
			return
		}
		if err := h.reconnectChamber(ctx, wMgr); err != nil {
			results[idx] = rcResult{name: cName, ok: false, err: err}
			return
		}
		results[idx] = rcResult{name: cName, ok: true}
	}

	if len(workersToReconnect) == 1 {
		runOne(0, workersToReconnect[0])
	} else {
		var wg sync.WaitGroup
		wg.Add(len(workersToReconnect))
		for i, cName := range workersToReconnect {
			go func(idx int, name string) {
				defer wg.Done()
				runOne(idx, name)
			}(i, cName)
		}
		wg.Wait()
	}

	reconnectedAny := false
	for _, res := range results {
		if res.ok {
			reconnectedAny = true
		} else if res.err != nil {
			_, _ = fmt.Fprintf(
				stderr,
				"  [MultiKueue] Worker '%s' reconnect attempt %d/%d failed: %v\n",
				res.name, attemptsByWorker[res.name], maxMultiKueueWorkerReconnectAttempts, res.err,
			)
		}
	}
	return reconnectedAny
}
