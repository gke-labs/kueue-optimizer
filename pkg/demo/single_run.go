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
	"strconv"
	"strings"
	"time"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/metrics"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

type singleRuntimeHooks struct {
	commonDemoHooks
	deployChamber        func(ctx context.Context, mgr *chamber.ChamberManager, nodes []map[string]any) error
	cleanupChamber       func(ctx context.Context, mgr *chamber.ChamberManager) error
	cleanupWorkloads     func(ctx context.Context, mgr *chamber.ChamberManager, rf, cq, lq string) error
	buildAndPushKueue    func(ctx context.Context, mgr *chamber.ChamberManager, dir string) (string, string, error)
	updateKueueImage     func(ctx context.Context, mgr *chamber.ChamberManager, img string, pushIfLocal bool) error
	ensureKWOKConnection func(ctx context.Context, mgr *chamber.ChamberManager) (*k8sclient.ChamberClient, error)
	waitForCRDs          func(ctx context.Context, cc *k8sclient.ChamberClient) error
	applyKWOKStages      func(ctx context.Context, mgr *chamber.ChamberManager) error
	clearWorkloadNS      func(ctx context.Context, cc *k8sclient.ChamberClient, ns string) error
	syncKWOKNodes        func(ctx context.Context, cc *k8sclient.ChamberClient, nodes []map[string]any) error
	applyAndWaitQueues   func(ctx context.Context, cc *k8sclient.ChamberClient, queues []map[string]any) error
	applyJobSets         func(ctx context.Context, cc *k8sclient.ChamberClient, jobsets []map[string]any) error
	queryStatus          func(ctx context.Context, mgr *chamber.ChamberManager) chamber.ClusterStatusSnapshot
	captureSnapshot      func(ctx context.Context, cc *k8sclient.ChamberClient, evalEpoch float64) map[string]any
	runSingleReport      func(ctx context.Context, opts metrics.SingleChamberReportOptions, out io.Writer) error
}

func optStringAny(s string) any {
	if trimmed := strings.TrimSpace(s); trimmed != "" {
		return trimmed
	}
	return nil
}

// BuildDemoNodes builds nodeCount simulated KWOK Node manifests for the single-chamber demo.
func BuildDemoNodes(nodeCount, nodeCPU, nodeMemoryGB, nodePods int) []map[string]any {
	docs := make([]map[string]any, 0, max(0, nodeCount))
	for i := 0; i < nodeCount; i++ {
		docs = append(docs, chamber.BuildKWOKNodeManifest(chamber.KWOKNodeOptions{
			Name:          fmt.Sprintf("kwok-node-%d", i),
			NodeIdx:       i,
			CPU:           nodeCPU,
			MemGi:         nodeMemoryGB,
			Pods:          nodePods,
			Role:          "agent",
			UseLegacyCIDR: true,
		}))
	}
	return docs
}

// BuildDemoQueues builds Namespace (when non-default), ResourceFlavor, ClusterQueue, and LocalQueue manifests.
func BuildDemoQueues(
	workloadNamespace, resourceFlavor, clusterQueue, localQueue, queueingStrategy string,
	totalCPU, totalMemoryGB, totalPods int,
	enableFairSharing bool,
) ([]map[string]any, error) {
	var docs []map[string]any
	if workloadNamespace != "default" {
		docs = append(docs, chamber.BuildNamespaceManifest(workloadNamespace, "kueue-optimizer-demo", false, nil))
	}
	docs = append(docs, chamber.BuildResourceFlavorManifest(resourceFlavor, nil))
	cqDoc, err := chamber.BuildClusterQueueManifest(chamber.ClusterQueueOptions{
		Name:       clusterQueue,
		FlavorName: resourceFlavor,
		Resources: []chamber.ClusterQueueResource{
			{Name: "cpu", NominalQuota: strconv.Itoa(totalCPU)},
			{Name: "memory", NominalQuota: fmt.Sprintf("%dGi", totalMemoryGB)},
			{Name: "pods", NominalQuota: strconv.Itoa(totalPods)},
		},
		QueueingStrategy:  queueingStrategy,
		EnablePreemption:  true,
		EnableFairSharing: enableFairSharing,
	})
	if err != nil {
		return nil, err
	}
	docs = append(docs, cqDoc)
	docs = append(docs, chamber.BuildLocalQueueManifest(localQueue, workloadNamespace, clusterQueue))
	return docs, nil
}

func renderSingleDryRun(stdout io.Writer, v *ValidatedSingleDemo, nodeDocs, queueDocs, jobsetDocs []map[string]any) {
	o := v.Options
	writeDryRunManifestSection(stdout, true, fmt.Sprintf("KWOK Nodes (%d nodes: %d CPU, %dGi RAM each)", o.Nodes, o.NodeCPU, o.NodeMemoryGB), nodeDocs)
	writeDryRunManifestSection(stdout, false, fmt.Sprintf("Namespace (%s), ResourceFlavor, ClusterQueue (%s, quota=%d CPU / %dGi RAM), LocalQueue", o.WorkloadNamespace, v.QueueingStrategy, v.TotalCPU, v.TotalMemoryGB), queueDocs)
	writeDryRunManifestSection(stdout, false, fmt.Sprintf("%d JobSets (%d..%d pods, %d..%d CPU, %d..%dGi RAM)", o.JobSets, o.MinPods, o.MaxPods, o.MinCPU, o.MaxCPU, o.MinMemGB, o.MaxMemGB), jobsetDocs)
}

func resolveSingleHooks(custom *singleRuntimeHooks) singleRuntimeHooks {
	var h singleRuntimeHooks
	if custom != nil {
		h = *custom
	}
	h.commonDemoHooks.fillDefaults()
	if h.deployChamber == nil {
		h.deployChamber = func(ctx context.Context, mgr *chamber.ChamberManager, nodes []map[string]any) error {
			return mgr.DeployChamber(ctx, nodes, true)
		}
	}
	if h.cleanupChamber == nil {
		h.cleanupChamber = func(ctx context.Context, mgr *chamber.ChamberManager) error {
			return mgr.CleanupChamber(ctx)
		}
	}
	if h.cleanupWorkloads == nil {
		h.cleanupWorkloads = func(ctx context.Context, mgr *chamber.ChamberManager, rf, cq, lq string) error {
			if _, err := mgr.EnsureKWOKConnection(ctx, true); err != nil {
				return err
			}
			return chamber.CleanupChamberKueueResourcesViaAPI(ctx, mgr, chamber.CleanupChamberKueueResourcesOptions{
				WorkloadNamespace:  mgr.WorkloadNamespace,
				ClusterQueueName:   cq,
				LocalQueueName:     lq,
				ResourceFlavorName: rf,
				DeleteNamespace:    mgr.WorkloadNamespace != "default",
				WaitTimeout:        30 * time.Second,
			})
		}
	}
	if h.buildAndPushKueue == nil {
		h.buildAndPushKueue = func(ctx context.Context, mgr *chamber.ChamberManager, dir string) (string, string, error) {
			return mgr.BuildAndPushKueueImage(ctx, dir, "adhoc", "", nil, true)
		}
	}
	if h.updateKueueImage == nil {
		h.updateKueueImage = func(ctx context.Context, mgr *chamber.ChamberManager, img string, pushIfLocal bool) error {
			_, err := mgr.UpdateKueueImage(ctx, img, "", 180*time.Second, pushIfLocal)
			return err
		}
	}
	if h.ensureKWOKConnection == nil {
		h.ensureKWOKConnection = func(ctx context.Context, mgr *chamber.ChamberManager) (*k8sclient.ChamberClient, error) {
			return mgr.EnsureKWOKConnection(ctx, true)
		}
	}
	if h.waitForCRDs == nil {
		h.waitForCRDs = func(ctx context.Context, cc *k8sclient.ChamberClient) error {
			return cc.WaitForCRDs(ctx, schema.RequiredKWOKCRDs, 120*time.Second)
		}
	}
	if h.applyKWOKStages == nil {
		h.applyKWOKStages = func(ctx context.Context, mgr *chamber.ChamberManager) error {
			return mgr.ApplyKWOKStages(ctx)
		}
	}
	if h.clearWorkloadNS == nil {
		h.clearWorkloadNS = func(ctx context.Context, cc *k8sclient.ChamberClient, ns string) error {
			return cc.ClearWorkloadNamespace(ctx, ns, true)
		}
	}
	if h.syncKWOKNodes == nil {
		h.syncKWOKNodes = func(ctx context.Context, cc *k8sclient.ChamberClient, nodes []map[string]any) error {
			return cc.SyncKWOKNodes(ctx, nodes, true, 180*time.Second)
		}
	}
	if h.applyAndWaitQueues == nil {
		h.applyAndWaitQueues = func(ctx context.Context, cc *k8sclient.ChamberClient, queues []map[string]any) error {
			return cc.ApplyAndWaitQueues(ctx, queues, 60*time.Second)
		}
	}
	if h.applyJobSets == nil {
		h.applyJobSets = func(ctx context.Context, cc *k8sclient.ChamberClient, jobsets []map[string]any) error {
			return cc.ApplyManifestsParallel(ctx, jobsets, 16, "")
		}
	}
	if h.queryStatus == nil {
		h.queryStatus = func(ctx context.Context, mgr *chamber.ChamberManager) chamber.ClusterStatusSnapshot {
			return chamber.QueryClusterStatus(ctx, mgr, chamber.QueryClusterStatusOptions{})
		}
	}
	if h.captureSnapshot == nil {
		h.captureSnapshot = func(ctx context.Context, cc *k8sclient.ChamberClient, evalEpoch float64) map[string]any {
			if cc == nil {
				return nil
			}
			return cc.CaptureClusterSaturationSnapshot(ctx, evalEpoch, false, 15*time.Second, nil, nil)
		}
	}
	if h.runSingleReport == nil {
		h.runSingleReport = metrics.RunSingleChamberReport
	}
	return h
}

func executeSingleLiveDemo(
	ctx context.Context,
	mgr *chamber.ChamberManager,
	v *ValidatedSingleDemo,
	h singleRuntimeHooks,
	nodeDocs, queueDocs, jobsetDocs []map[string]any,
	totalWorkloadPods int,
	shouldCleanup bool,
	stdout, stderr io.Writer,
) (failedJobSets int, retErr error) {
	o := v.Options
	runSucceeded := false

	defer func() {
		defer mgr.Close()
		if !shouldCleanup {
			return
		}
		if runSucceeded || mgr.CreatedNamespaceInThisRun() {
			cleanTimeout := o.CleanupTimeout
			if cleanTimeout <= 0 {
				cleanTimeout = defaultSingleCleanupTimeout
			}
			cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanTimeout)
			defer cancel()
			if cErr := h.cleanupChamber(cleanCtx, mgr); cErr != nil {
				if runSucceeded && retErr == nil {
					retErr = cErr
				} else {
					_, _ = fmt.Fprintf(stderr, "WARN: Chamber cleanup after error failed for '%s': %v\n", mgr.ChamberNamespace, cErr)
				}
			}
		}
	}()

	if !o.SkipChamberDeploy {
		if err := h.deployChamber(ctx, mgr, nodeDocs); err != nil {
			return 0, err
		}
	} else if o.KueueBuildDir != "" || o.KueueImage != "" {
		if o.KueueBuildDir != "" {
			builtRef, builtDig, err := h.buildAndPushKueue(ctx, mgr, o.KueueBuildDir)
			if err != nil {
				return 0, err
			}
			targetRef := builtRef
			if builtDig != "" {
				targetRef = builtRef + "@" + builtDig
			}
			if err := h.updateKueueImage(ctx, mgr, targetRef, false); err != nil {
				return 0, err
			}
		} else if err := h.updateKueueImage(ctx, mgr, o.KueueImage, true); err != nil {
			return 0, err
		}
	}

	_, _ = fmt.Fprintf(stdout, "==> Connecting to the chamber's KWOK kube-apiserver on localhost:%d...\n", o.Port)
	cc, err := h.ensureKWOKConnection(ctx, mgr)
	if err != nil {
		return 0, err
	}
	_, _ = fmt.Fprintln(stdout, "    Waiting for KWOK, JobSet, and Kueue CRDs to be Established in KWOK kube-apiserver...")
	if err := h.waitForCRDs(ctx, cc); err != nil {
		return 0, err
	}
	if err := h.applyKWOKStages(ctx, mgr); err != nil {
		return 0, err
	}

	_, _ = fmt.Fprintf(
		stdout,
		"==> Configuring %d KWOK nodes (%d CPU, %dGi RAM each) and '%s' queues (quota: %d CPU, %dGi RAM, mode: %s)...\n",
		o.Nodes, o.NodeCPU, o.NodeMemoryGB, o.WorkloadNamespace, v.TotalCPU, v.TotalMemoryGB, v.QueueingStrategy,
	)
	if err := h.clearWorkloadNS(ctx, cc, o.WorkloadNamespace); err != nil {
		return 0, err
	}
	if err := h.syncKWOKNodes(ctx, cc, nodeDocs); err != nil {
		return 0, err
	}
	if err := h.applyAndWaitQueues(ctx, cc, queueDocs); err != nil {
		return 0, err
	}

	_, _ = fmt.Fprintf(
		stdout,
		"==> Submitting %d JobSets (%d..%d pods, %d..%d CPU, %d..%dGi RAM) to namespace '%s'...\n",
		o.JobSets, o.MinPods, o.MaxPods, o.MinCPU, o.MaxCPU, o.MinMemGB, o.MaxMemGB, o.WorkloadNamespace,
	)
	demoStartEpoch := h.nowEpoch()
	if err := h.applyJobSets(ctx, cc, jobsetDocs); err != nil {
		return 0, err
	}

	printSingleClusterSummary(ctx, mgr, cc, o.ClusterQueue, stdout)

	pollInterval := o.effectivePollInterval()
	if v.Watch {
		if o.hooks == nil && mgr.WatchCache() == nil && cc != nil && cc.Clientset() != nil && cc.Dynamic() != nil {
			if wc, wcErr := k8sclient.NewClusterWatchCache(cc, true); wcErr == nil {
				if wc.Start(ctx, 5*time.Second) == nil {
					mgr.SetWatchCache(wc)
					defer func() {
						mgr.SetWatchCache(nil)
						wc.Stop()
					}()
				} else {
					wc.Stop()
				}
			}
		}
		_, _ = fmt.Fprintf(stdout, "\n==> Watching JobSets and Workloads in '%s' until all %d JobSets complete...\n", o.WorkloadNamespace, o.JobSets)
		watchStart := time.Now()
		lastProgress := watchStart
		lastDone := -1
		stallTimeout := max(10*time.Minute, time.Duration(v.ExecSeconds*float64(max(1, o.JobSets))*3.0)*time.Second)
		for {
			if err := ctx.Err(); err != nil {
				return failedJobSets, err
			}
			snap := h.queryStatus(ctx, mgr)
			adm, pend := clusterQueueWorkloadCounts(snap, o.ClusterQueue)
			failedPart := ""
			if snap.JobSetsFailed > 0 {
				failedPart = fmt.Sprintf(" | JobSets Failed: %2d", snap.JobSetsFailed)
			}
			_, _ = fmt.Fprintf(
				stdout,
				"  [Status] JobSets Completed: %2d/%2d%s | CQ Admitted: %2d | CQ Pending: %2d | Pods Running: %3d | Pods Succeeded: %3d\n",
				snap.JobSetsComplete, o.JobSets, failedPart, adm, pend, snap.PodsRunning, snap.PodsSucceeded,
			)
			doneCount := snap.JobSetsComplete + snap.JobSetsFailed
			if doneCount >= o.JobSets {
				failedJobSets = snap.JobSetsFailed
				if failedJobSets > 0 {
					_, _ = fmt.Fprintf(stdout, "==> All %d JobSets reached terminal state (%d completed, %d failed).\n", o.JobSets, snap.JobSetsComplete, failedJobSets)
				} else {
					_, _ = fmt.Fprintf(stdout, "==> All %d JobSets completed!\n", o.JobSets)
				}
				break
			}
			nowT := time.Now()
			if snap.Reachable && (doneCount != lastDone || snap.PodsRunning > 0 || adm > 0) {
				lastDone = doneCount
				lastProgress = nowT
			}
			if v.WatchTimeout != nil && nowT.Sub(watchStart) >= *v.WatchTimeout {
				return failedJobSets, fmt.Errorf("demo watch timed out after %.0fs (%d/%d JobSets finished)", v.WatchTimeout.Seconds(), doneCount, o.JobSets)
			}
			if nowT.Sub(lastProgress) >= stallTimeout {
				return failedJobSets, fmt.Errorf("demo watch stalled for %.0fs with no active or completing workloads (%d/%d JobSets finished)", stallTimeout.Seconds(), doneCount, o.JobSets)
			}
			if err := h.sleep(ctx, pollInterval); err != nil {
				return failedJobSets, err
			}
		}
	}

	demoEndEpoch := h.nowEpoch()
	finalSnap := h.queryStatus(ctx, mgr)
	if finalSnap.JobSetsFailed > failedJobSets {
		failedJobSets = finalSnap.JobSetsFailed
	}
	observedPods := finalSnap.PodsRunning + finalSnap.PodsPending + finalSnap.PodsSucceeded + finalSnap.PodsFailed
	if observedPods > totalWorkloadPods {
		totalWorkloadPods = observedPods
	}

	snapshot := h.captureSnapshot(ctx, cc, demoEndEpoch)
	queryEndEpoch, err := h.waitForPromScrape(ctx, mgr, demoEndEpoch)
	if err != nil {
		return failedJobSets, err
	}

	var hostClient *k8sclient.HostClient
	if o.HostClient != nil {
		hostClient = o.HostClient
	} else if hc, hcErr := mgr.EnsureHostClient(); hcErr == nil {
		hostClient = hc
	}

	reportOpts := metrics.SingleChamberReportOptions{
		Namespace:         mgr.ChamberNamespace,
		WorkloadNamespace: mgr.WorkloadNamespace,
		QueueingStrategy:  v.QueueingStrategy,
		PrometheusURL:     fmt.Sprintf("http://127.0.0.1:%d", mgr.EffectivePrometheusPort()),
		StartEpoch:        demoStartEpoch,
		EndEpoch:          demoEndEpoch,
		QueryEndEpoch:     float64(queryEndEpoch),
		JobSetCount:       o.JobSets,
		TotalPods:         totalWorkloadPods,
		Step:              1.0,
		Kubeconfig:        mgr.KubeconfigPath,
		RootDir:           mgr.RootDir,
		HostClient:        hostClient,
		HostKubeconfig:    mgr.HostKubeconfigPath,
		PromClientFactory: o.PromClientFactory,
		Snapshot:          snapshot,
	}
	if err := h.runSingleReport(ctx, reportOpts, stdout); err != nil {
		return failedJobSets, err
	}

	runSucceeded = true
	return failedJobSets, nil
}

func printSingleClusterSummary(ctx context.Context, mgr *chamber.ChamberManager, cc *k8sclient.ChamberClient, clusterQueueName string, stdout io.Writer) {
	_, _ = fmt.Fprintf(stdout, "\n=== KWOK Cluster Summary (chamber: %s) ===\n", mgr.ChamberNamespace)
	if cc == nil {
		return
	}
	if nodes, err := cc.ListItems(ctx, "/api/v1/nodes", k8sclient.DefaultRequestOptions()); err == nil && len(nodes) > 0 {
		rows := make([][]string, 0, len(nodes))
		for _, n := range nodes {
			alloc := schema.AsMap(schema.AsMap(n["status"])["allocatable"])
			readySt := "<none>"
			if cond := schema.GetCondition(n, "Ready"); cond != nil {
				readySt = schema.AnyToString(cond["status"])
			}
			rows = append(rows, []string{
				schema.MetaName(n),
				readySt,
				schema.AnyToString(alloc["cpu"]),
				schema.AnyToString(alloc["memory"]),
			})
		}
		metrics.PrintTable(stdout, []string{"NAME", "STATUS", "CPU", "MEMORY"}, rows, metrics.MaxTerminalWidth)
	}
	_, _ = fmt.Fprintln(stdout, "")
	if cq, err := cc.GetObj(ctx, "kueue.x-k8s.io/v1beta2", "ClusterQueue", "", clusterQueueName); err == nil && cq != nil {
		spec := schema.AsMap(cq["spec"])
		st := schema.AsMap(cq["status"])
		cpuQuota, memQuota := extractCQFirstTwoQuotas(spec)
		rows := [][]string{{
			schema.MetaName(cq),
			schema.AnyToString(spec["queueingStrategy"]),
			cpuQuota,
			memQuota,
			fmtStrDefault(st["admittedWorkloads"], "0"),
			fmtStrDefault(st["pendingWorkloads"], "0"),
		}}
		metrics.PrintTable(stdout, []string{"NAME", "STRATEGY", "CPU_QUOTA", "MEM_QUOTA", "ADMITTED", "PENDING"}, rows, metrics.MaxTerminalWidth)
	}
	_, _ = fmt.Fprintln(stdout, "")
	jsPath := fmt.Sprintf("/apis/jobset.x-k8s.io/v1alpha2/namespaces/%s/jobsets", mgr.WorkloadNamespace)
	if jobsets, err := cc.ListItems(ctx, jsPath, k8sclient.DefaultRequestOptions()); err == nil && len(jobsets) > 0 {
		rows := make([][]string, 0, len(jobsets))
		for _, js := range jobsets {
			anns := schema.MetaAnnotations(js)
			spec := schema.AsMap(js["spec"])
			st := schema.AsMap(js["status"])
			readyStr, succStr := "<none>", "<none>"
			if rjSts := schema.AsSlice(st["replicatedJobsStatus"]); len(rjSts) > 0 {
				if first := schema.AsMap(rjSts[0]); first != nil {
					readyStr = fmtStrDefault(first["ready"], "0")
					succStr = fmtStrDefault(first["succeeded"], "0")
				}
			}
			rows = append(rows, []string{
				schema.MetaName(js),
				fmtStrDefault(anns["kueue-optimizer.gke.io/pod-count"], "<none>"),
				fmtStrDefault(anns["kueue-optimizer.gke.io/pod-cpu"], "<none>"),
				fmtStrDefault(anns["kueue-optimizer.gke.io/pod-memory"], "<none>"),
				fmtStrDefault(spec["suspend"], "<none>"),
				readyStr, succStr,
			})
		}
		metrics.PrintTable(stdout, []string{"NAME", "PODS", "CPU_PER_POD", "MEM_PER_POD", "SUSPENDED", "READY", "SUCCEEDED"}, rows, metrics.MaxTerminalWidth)
	}
}

func extractCQFirstTwoQuotas(spec map[string]any) (string, string) {
	rgs := schema.AsSlice(spec["resourceGroups"])
	if len(rgs) == 0 {
		return "<none>", "<none>"
	}
	flvs := schema.AsSlice(schema.AsMap(rgs[0])["flavors"])
	if len(flvs) == 0 {
		return "<none>", "<none>"
	}
	resList := schema.AsSlice(schema.AsMap(flvs[0])["resources"])
	q := [2]string{"<none>", "<none>"}
	for i := 0; i < min(2, len(resList)); i++ {
		q[i] = fmtStrDefault(schema.AsMap(resList[i])["nominalQuota"], "<none>")
	}
	return q[0], q[1]
}

func fmtStrDefault(v any, def string) string {
	if s := schema.AnyToString(v); s != "" {
		return s
	}
	return def
}

func printSingleKeepInstructions(stdout io.Writer, mgr *chamber.ChamberManager, opts SingleDemoOptions) {
	_, _ = fmt.Fprintf(stdout, "\nChamber '%s' left running (--no-cleanup).\nTo inspect the KWOK cluster directly:\n  %s\n  export KUBECONFIG=%s\n  kubectl -n %s get jobsets,workloads,jobs,pods\n",
		opts.Namespace, portForwardCmd(opts.Namespace, opts.Port), mgr.KubeconfigPath, opts.WorkloadNamespace)
	writeKeepSection(stdout, fmt.Sprintf("To query Prometheus Kueue metrics in namespace '%s':", opts.Namespace),
		fmt.Sprintf(`kubectl get --raw "/api/v1/namespaces/%s/services/http:prometheus:9090/proxy/api/v1/query?query=kueue_admitted_active_workloads"`, opts.Namespace),
		fmt.Sprintf("make port-forward-prometheus NAMESPACE=%s LOCAL_PROMETHEUS_PORT=%d", opts.Namespace, mgr.EffectivePrometheusPort()),
	)
	writeKeepSection(stdout, "To clean up when done:",
		fmt.Sprintf("kueue-optimizer demo --cleanup --namespace %s", opts.Namespace),
	)
}
