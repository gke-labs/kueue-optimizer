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
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/metrics"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

type singleRuntimeHooks struct {
	deployChamber        func(ctx context.Context, mgr *chamber.ChamberManager, nodes []map[string]any) error
	cleanupChamber       func(ctx context.Context, mgr *chamber.ChamberManager) error
	cleanupWorkloads     func(ctx context.Context, mgr *chamber.ChamberManager, rf, cq, lq string) error
	buildAndPushKueue    func(ctx context.Context, mgr *chamber.ChamberManager, dir string) (string, string, error)
	updateKueueImage     func(ctx context.Context, mgr *chamber.ChamberManager, img string, pushIfLocal bool) error
	readLiveFairSharing  func(ctx context.Context, mgr *chamber.ChamberManager) (*bool, error)
	ensureKWOKConnection func(ctx context.Context, mgr *chamber.ChamberManager) (*k8sclient.ChamberClient, error)
	waitForCRDs          func(ctx context.Context, cc *k8sclient.ChamberClient) error
	applyKWOKStages      func(ctx context.Context, mgr *chamber.ChamberManager) error
	clearWorkloadNS      func(ctx context.Context, cc *k8sclient.ChamberClient, ns string) error
	syncKWOKNodes        func(ctx context.Context, cc *k8sclient.ChamberClient, nodes []map[string]any) error
	applyAndWaitQueues   func(ctx context.Context, cc *k8sclient.ChamberClient, queues []map[string]any) error
	applyJobSets         func(ctx context.Context, cc *k8sclient.ChamberClient, jobsets []map[string]any) error
	queryStatus          func(ctx context.Context, mgr *chamber.ChamberManager) chamber.ClusterStatusSnapshot
	captureSnapshot      func(ctx context.Context, cc *k8sclient.ChamberClient, evalEpoch float64) map[string]any
	waitForPromScrape    func(ctx context.Context, mgr *chamber.ChamberManager, targetEpoch float64) (int64, error)
	runSingleReport      func(ctx context.Context, opts metrics.SingleChamberReportOptions, out io.Writer) error
	sleep                func(ctx context.Context, d time.Duration) error
	nowEpoch             func() float64
}

func envIntOrDefault(name string, def int) int {
	val, err := schema.EnvInt(name, def)
	if err != nil {
		return def
	}
	return val
}

func envQueueingMode(def string) string {
	if v := schema.EnvStr("QUEUEING_MODE", ""); v != "" {
		return v
	}
	return schema.EnvStr("QUEUEING_STRATEGY", def)
}

func parseFairSharingStrategiesCSV(raw string) ([]string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return slices.Clone(schema.DefaultFairSharingPreemptionStrategies), nil
	}
	parts := schema.SplitCSVArg(trimmed)
	if parts == nil {
		parts = []string{}
	}
	return chamber.ParseFairSharingStrategies(parts, "--fair-sharing-strategies")
}

func optStringAny(s string) any {
	if strings.TrimSpace(s) == "" {
		return nil
	}
	return strings.TrimSpace(s)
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
	_, _ = fmt.Fprintf(stdout, "# === KWOK Nodes (%d nodes: %d CPU, %dGi RAM each) ===\n", o.Nodes, o.NodeCPU, o.NodeMemoryGB)
	_, _ = io.WriteString(stdout, schema.DocsToPrettyYAML(nodeDocs))
	_, _ = fmt.Fprintln(stdout, "---")
	_, _ = fmt.Fprintf(stdout, "# === Namespace (%s), ResourceFlavor, ClusterQueue (%s, quota=%d CPU / %dGi RAM), LocalQueue ===\n", o.WorkloadNamespace, v.QueueingStrategy, v.TotalCPU, v.TotalMemoryGB)
	_, _ = io.WriteString(stdout, schema.DocsToPrettyYAML(queueDocs))
	_, _ = fmt.Fprintln(stdout, "---")
	_, _ = fmt.Fprintf(stdout, "# === %d JobSets (%d..%d pods, %d..%d CPU, %d..%dGi RAM) ===\n", o.JobSets, o.MinPods, o.MaxPods, o.MinCPU, o.MaxCPU, o.MinMemGB, o.MaxMemGB)
	_, _ = io.WriteString(stdout, schema.DocsToPrettyYAML(jobsetDocs))
}

func resolveSingleHooks(custom *singleRuntimeHooks) singleRuntimeHooks {
	var h singleRuntimeHooks
	if custom != nil {
		h = *custom
	}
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
	if h.readLiveFairSharing == nil {
		h.readLiveFairSharing = func(ctx context.Context, mgr *chamber.ChamberManager) (*bool, error) {
			return mgr.ReadLiveKueueFairSharing(ctx)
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
	if h.waitForPromScrape == nil {
		h.waitForPromScrape = func(ctx context.Context, mgr *chamber.ChamberManager, targetEpoch float64) (int64, error) {
			return mgr.WaitForPrometheusScrape(ctx, targetEpoch)
		}
	}
	if h.runSingleReport == nil {
		h.runSingleReport = metrics.RunSingleChamberReport
	}
	if h.sleep == nil {
		h.sleep = sleepContext
	}
	if h.nowEpoch == nil {
		h.nowEpoch = func() float64 { return float64(time.Now().UnixNano()) / 1e9 }
	}
	return h
}

func sleepContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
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
			cleanCtx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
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
		} else {
			if err := h.updateKueueImage(ctx, mgr, o.KueueImage, true); err != nil {
				return 0, err
			}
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

	pollInterval := o.PollInterval
	if pollInterval <= 0 {
		pollInterval = defaultDemoPollInterval
	}
	if v.Watch {
		_, _ = fmt.Fprintf(stdout, "\n==> Watching JobSets and Workloads in '%s' until all %d JobSets complete...\n", o.WorkloadNamespace, o.JobSets)
		for {
			if err := ctx.Err(); err != nil {
				return failedJobSets, err
			}
			snap := h.queryStatus(ctx, mgr)
			adm := snap.WorkloadsAdmitted
			if val, ok := snap.CQAdmittedByName[o.ClusterQueue]; ok {
				adm = val
			}
			pend := snap.WorkloadsPending
			if val, ok := snap.CQPendingByName[o.ClusterQueue]; ok {
				pend = val
			}
			failedPart := ""
			if snap.JobSetsFailed > 0 {
				failedPart = fmt.Sprintf(" | JobSets Failed: %2d", snap.JobSetsFailed)
			}
			_, _ = fmt.Fprintf(
				stdout,
				"  [Status] JobSets Completed: %2d/%2d%s | CQ Admitted: %2d | CQ Pending: %2d | Pods Running: %3d | Pods Succeeded: %3d\n",
				snap.JobSetsComplete, o.JobSets, failedPart, adm, pend, snap.PodsRunning, snap.PodsSucceeded,
			)
			if snap.JobSetsComplete+snap.JobSetsFailed >= o.JobSets {
				failedJobSets = snap.JobSetsFailed
				if failedJobSets > 0 {
					_, _ = fmt.Fprintf(stdout, "==> All %d JobSets reached terminal state (%d completed, %d failed).\n", o.JobSets, snap.JobSetsComplete, failedJobSets)
				} else {
					_, _ = fmt.Fprintf(stdout, "==> All %d JobSets completed!\n", o.JobSets)
				}
				break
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
		PrometheusURL:     fmt.Sprintf("http://127.0.0.1:%d", mgr.PrometheusPort),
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
			meta, _ := n["metadata"].(map[string]any)
			st, _ := n["status"].(map[string]any)
			alloc, _ := st["allocatable"].(map[string]any)
			readySt := "<none>"
			if conds, ok := st["conditions"].([]any); ok {
				for _, rawC := range conds {
					if cm, ok := rawC.(map[string]any); ok && fmtStr(cm["type"]) == "Ready" {
						readySt = fmtStr(cm["status"])
						break
					}
				}
			}
			rows = append(rows, []string{fmtStr(meta["name"]), readySt, fmtStr(alloc["cpu"]), fmtStr(alloc["memory"])})
		}
		metrics.PrintTable(stdout, []string{"NAME", "STATUS", "CPU", "MEMORY"}, rows, metrics.MaxTerminalWidth)
	}
	_, _ = fmt.Fprintln(stdout, "")
	if cq, err := cc.GetObj(ctx, "kueue.x-k8s.io/v1beta2", "ClusterQueue", "", clusterQueueName); err == nil && cq != nil {
		meta, _ := cq["metadata"].(map[string]any)
		spec, _ := cq["spec"].(map[string]any)
		st, _ := cq["status"].(map[string]any)
		cpuQuota, memQuota := extractCQFirstTwoQuotas(spec)
		rows := [][]string{{
			fmtStr(meta["name"]), fmtStr(spec["queueingStrategy"]), cpuQuota, memQuota,
			fmtStrDefault(st["admittedWorkloads"], "0"), fmtStrDefault(st["pendingWorkloads"], "0"),
		}}
		metrics.PrintTable(stdout, []string{"NAME", "STRATEGY", "CPU_QUOTA", "MEM_QUOTA", "ADMITTED", "PENDING"}, rows, metrics.MaxTerminalWidth)
	}
	_, _ = fmt.Fprintln(stdout, "")
	jsPath := fmt.Sprintf("/apis/jobset.x-k8s.io/v1alpha2/namespaces/%s/jobsets", mgr.WorkloadNamespace)
	if jobsets, err := cc.ListItems(ctx, jsPath, k8sclient.DefaultRequestOptions()); err == nil && len(jobsets) > 0 {
		rows := make([][]string, 0, len(jobsets))
		for _, js := range jobsets {
			meta, _ := js["metadata"].(map[string]any)
			anns, _ := meta["annotations"].(map[string]any)
			spec, _ := js["spec"].(map[string]any)
			st, _ := js["status"].(map[string]any)
			readyStr, succStr := "<none>", "<none>"
			if rjSts, ok := st["replicatedJobsStatus"].([]any); ok && len(rjSts) > 0 {
				if first, ok := rjSts[0].(map[string]any); ok {
					readyStr = fmtStrDefault(first["ready"], "0")
					succStr = fmtStrDefault(first["succeeded"], "0")
				}
			}
			rows = append(rows, []string{
				fmtStr(meta["name"]),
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
	rgs, ok := spec["resourceGroups"].([]any)
	if !ok || len(rgs) == 0 {
		return "<none>", "<none>"
	}
	rg0, _ := rgs[0].(map[string]any)
	flvs, ok := rg0["flavors"].([]any)
	if !ok || len(flvs) == 0 {
		return "<none>", "<none>"
	}
	flv0, _ := flvs[0].(map[string]any)
	resList, ok := flv0["resources"].([]any)
	if !ok {
		return "<none>", "<none>"
	}
	q0, q1 := "<none>", "<none>"
	if len(resList) > 0 {
		if r0, ok := resList[0].(map[string]any); ok {
			q0 = fmtStrDefault(r0["nominalQuota"], "<none>")
		}
	}
	if len(resList) > 1 {
		if r1, ok := resList[1].(map[string]any); ok {
			q1 = fmtStrDefault(r1["nominalQuota"], "<none>")
		}
	}
	return q0, q1
}

func fmtStr(v any) string {
	if v == nil {
		return ""
	}
	return fmt.Sprint(v)
}

func fmtStrDefault(v any, def string) string {
	if v == nil {
		return def
	}
	if s := fmt.Sprint(v); s != "" {
		return s
	}
	return def
}

func printSingleKeepInstructions(stdout io.Writer, mgr *chamber.ChamberManager, opts SingleDemoOptions) {
	_, _ = fmt.Fprintln(stdout, "")
	_, _ = fmt.Fprintf(stdout, "Chamber '%s' left running (--no-cleanup).\n", opts.Namespace)
	_, _ = fmt.Fprintln(stdout, "To inspect the KWOK cluster directly:")
	_, _ = fmt.Fprintf(stdout, "  make port-forward NAMESPACE=%s LOCAL_APISERVER_PORT=%d\n", opts.Namespace, opts.Port)
	_, _ = fmt.Fprintf(stdout, "  export KUBECONFIG=%s\n", mgr.KubeconfigPath)
	_, _ = fmt.Fprintf(stdout, "  kubectl -n %s get jobsets,workloads,jobs,pods\n", opts.WorkloadNamespace)
	_, _ = fmt.Fprintln(stdout, "")
	_, _ = fmt.Fprintf(stdout, "To query Prometheus Kueue metrics in namespace '%s':\n", opts.Namespace)
	_, _ = fmt.Fprintf(stdout, "  kubectl get --raw \"/api/v1/namespaces/%s/services/http:prometheus:9090/proxy/api/v1/query?query=kueue_admitted_active_workloads\"\n", opts.Namespace)
	_, _ = fmt.Fprintf(stdout, "  make port-forward-prometheus NAMESPACE=%s LOCAL_PROMETHEUS_PORT=%d\n", opts.Namespace, mgr.PrometheusPort)
	_, _ = fmt.Fprintln(stdout, "")
	_, _ = fmt.Fprintln(stdout, "To clean up when done:")
	_, _ = fmt.Fprintf(stdout, "  kueue-optimizer demo --cleanup --namespace %s\n", opts.Namespace)
}
