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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"k8s.io/utils/ptr"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/metrics"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func assertSingleWaveBinPacking(t *testing.T, topo *chamber.MultiKueueTopology, jobsets []map[string]any) {
	t.Helper()
	for _, js := range jobsets {
		name := js["metadata"].(map[string]any)["name"].(string)
		rj := js["spec"].(map[string]any)["replicatedJobs"].([]any)[0].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
		pods := rj["parallelism"].(int)
		reqs := rj["template"].(map[string]any)["spec"].(map[string]any)["containers"].([]any)[0].(map[string]any)["resources"].(map[string]any)["requests"].(map[string]any)
		cpu := int(schema.ParseK8sQuantity(reqs["cpu"], "cpu"))
		mem := int(schema.ParseK8sQuantity(reqs["memory"], "memory"))
		if pods < 1 {
			t.Fatalf("%s has pods=%d < 1", name, pods)
		}
		for _, w := range topo.Workers {
			if cpu > w.NodeCPU || mem > w.NodeMemoryGB {
				t.Fatalf("%s (%dCPU/%dGi) exceeds %s node (%dCPU/%dGi)", name, cpu, mem, w.ClusterName, w.NodeCPU, w.NodeMemoryGB)
			}
			perNode := min(w.NodeCPU/cpu, w.NodeMemoryGB/mem, w.NodePods)
			if perNode < 1 {
				t.Fatalf("%s cannot fit 1 pod on %s", name, w.ClusterName)
			}
			if pods > w.NodeCount*perNode {
				t.Fatalf("%s (%dx %dCPU/%dGi) exceeds 1-wave packing %d on %s (%dx %dCPU/%dGi/%dpods)",
					name, pods, cpu, mem, w.NodeCount*perNode, w.ClusterName, w.NodeCount, w.NodeCPU, w.NodeMemoryGB, w.NodePods)
			}
			if pods*cpu > w.TotalCPU() || pods*mem > w.TotalMemoryGB() {
				t.Fatalf("%s exceeds %s total quota", name, w.ClusterName)
			}
		}
	}
}

func TestMaxConcurrentPodsAndBinPackingAcrossHeterogeneousWorkers(t *testing.T) {
	scrubDemoEnv(t)

	// Edge cases for MaxConcurrentPodsAcrossWorkers.
	if got := MaxConcurrentPodsAcrossWorkers(nil, 1, 1); got != 0 {
		t.Errorf("MaxConcurrentPodsAcrossWorkers(nil) = %d, want 0", got)
	}
	if got := MaxConcurrentPodsAcrossWorkers(&chamber.MultiKueueTopology{}, 1, 1); got != 0 {
		t.Errorf("MaxConcurrentPodsAcrossWorkers(empty) = %d, want 0", got)
	}

	// Homogeneous 8-node and small 2-node topologies fit 60 JobSets in a single wave.
	for _, nodeCount := range []int{8, 2} {
		topo, err := chamber.BuildMultiKueueTopology(chamber.MultiKueueTopologyOptions{
			WorkerCount:    3,
			NodesPerWorker: nodeCount,
			NodeCPU:        4,
			NodeMemoryGB:   16,
			NodePods:       110,
		})
		if err != nil {
			t.Fatalf("BuildMultiKueueTopology(nodes=%d): %v", nodeCount, err)
		}
		opts := DefaultMultiKueueDemoOptions()
		opts.Nodes = nodeCount
		docs, totalPods, err := BuildDemoJobSetsForTopology(topo, opts)
		if err != nil {
			t.Fatalf("BuildDemoJobSetsForTopology(nodes=%d): %v", nodeCount, err)
		}
		if len(docs) != 60 || totalPods <= 0 {
			t.Fatalf("nodes=%d: got %d docs, %d pods", nodeCount, len(docs), totalPods)
		}
		assertSingleWaveBinPacking(t, topo, docs)
	}

	// Heterogeneous 3-worker topology: CPU-tight worker-02, memory/pod-slot-tight worker-03.
	heteroTopo := &chamber.MultiKueueTopology{
		ManagerNamespace:  "mk-mgr",
		WorkloadNamespace: "ai-lab",
		LocalQueueName:    "ai-lab-lq",
		Workers: []chamber.WorkerChamberSpec{
			{ClusterName: "worker-01", ChamberNamespace: "mk-w1", NodeCount: 8, NodeCPU: 4, NodeMemoryGB: 16, NodePods: 110},
			{ClusterName: "worker-02", ChamberNamespace: "mk-w2", NodeCount: 2, NodeCPU: 2, NodeMemoryGB: 16, NodePods: 110},
			{ClusterName: "worker-03", ChamberNamespace: "mk-w3", NodeCount: 3, NodeCPU: 4, NodeMemoryGB: 6, NodePods: 2},
		},
	}
	// For (cpu=2, mem=4): w1=8*2=16, w2=2*1=2, w3=3*min(2,1,2)=3 -> min is 2.
	if got := MaxConcurrentPodsAcrossWorkers(heteroTopo, 2, 4); got != 2 {
		t.Errorf("MaxConcurrentPodsAcrossWorkers(hetero, 2, 4) = %d, want 2", got)
	}
	// For (cpu=1, mem=3): w1=32, w2=4, w3=3*min(4,2,2)=6 -> min is 4.
	if got := MaxConcurrentPodsAcrossWorkers(heteroTopo, 1, 3); got != 4 {
		t.Errorf("MaxConcurrentPodsAcrossWorkers(hetero, 1, 3) = %d, want 4", got)
	}

	opts := DefaultMultiKueueDemoOptions()
	opts.JobSets = 30
	opts.MinPods, opts.MaxPods = 4, 10
	opts.MinCPU, opts.MaxCPU = 1, 4
	opts.MinMemGB, opts.MaxMemGB = 3, 12
	docs, totalPods, err := BuildDemoJobSetsForTopology(heteroTopo, opts)
	if err != nil {
		t.Fatalf("BuildDemoJobSetsForTopology(hetero): %v", err)
	}
	if len(docs) != 30 || totalPods <= 0 {
		t.Fatalf("hetero: len=%d totalPods=%d", len(docs), totalPods)
	}
	assertSingleWaveBinPacking(t, heteroTopo, docs)
}

func TestValidateMultiKueueDemoOptionsConflictsAndCleanupPrecedence(t *testing.T) {
	scrubDemoEnv(t)

	// 1. Cleanup precedence over DRY_RUN=true env and invalid env vars (dummy 1-node geometry).
	t.Setenv("DRY_RUN", "true")
	t.Setenv("NODE_COUNT", "0")
	t.Setenv("POD_EXECUTION_SECONDS", "0")
	t.Setenv("QUEUEING_MODE", "invalid-strategy")
	t.Setenv("WATCH_TIMEOUT", "-5s")
	t.Setenv("FAIR_SHARING", "false")

	optsClean := DefaultMultiKueueDemoOptions()
	optsClean.Workers = ptr.To(2)
	optsClean.Cleanup = true
	optsClean.SkipChamberDeploy = true // still bypassed in cleanup mode
	vClean, err := ValidateMultiKueueDemoOptions(optsClean)
	if err != nil {
		t.Fatalf("cleanup mode should bypass invalid env vars & deploy checks, got: %v", err)
	}
	if !vClean.IsCleanupMode || vClean.Topology.WorkerCount() != 2 {
		t.Fatalf("unexpected cleanup validation: %+v", vClean)
	}
	if w0 := vClean.Topology.Workers[0]; w0.NodeCount != 1 || w0.NodeCPU != 1 || w0.NodeMemoryGB != 1 || w0.NodePods != 1 {
		t.Errorf("expected dummy 1-node geometry in cleanup mode, got %+v", w0)
	}

	// DRY_RUN=true env alone (ExplicitDryRun=false) MUST execute cleanup, NOT dry-run preview!
	cleanupCalled := false
	optsClean.hooks = &multiKueueRuntimeHooks{
		cleanupChambers: func(_ context.Context, _ *chamber.MultiKueueFederation, onlyCreated bool) []string {
			cleanupCalled = true
			if onlyCreated {
				t.Errorf("explicit --cleanup must pass onlyCreated=false")
			}
			return nil
		},
	}
	var out, errBuf bytes.Buffer
	if rc := RunMultiKueueDemo(context.Background(), optsClean, &out, &errBuf); rc != 0 || !cleanupCalled {
		t.Fatalf("cleanup with DRY_RUN=true env: rc=%d cleanupCalled=%v err=%s", rc, cleanupCalled, errBuf.String())
	}

	// Explicit CLI --cleanup --dry-run (ExplicitDryRun=true) prints preview without calling cleanup!
	cleanupCalled = false
	out.Reset()
	errBuf.Reset()
	optsClean.ExplicitDryRun = true
	if rc := RunMultiKueueDemo(context.Background(), optsClean, &out, &errBuf); rc != 0 || cleanupCalled {
		t.Fatalf("explicit --cleanup --dry-run: rc=%d cleanupCalled=%v", rc, cleanupCalled)
	}
	if !strings.Contains(out.String(), "[dry-run] Would tear down MultiKueue chambers:") ||
		!strings.Contains(out.String(), "kueue-optimizer-mk-mgr") ||
		!strings.Contains(out.String(), "kueue-optimizer-mk-worker-02") {
		t.Errorf("unexpected cleanup dry-run preview: %q", out.String())
	}

	// Same precedence for --cleanup-workloads.
	wlCleanCalled := false
	optsWL := DefaultMultiKueueDemoOptions()
	optsWL.Workers = ptr.To(2)
	optsWL.CleanupWorkloads = true
	optsWL.hooks = &multiKueueRuntimeHooks{
		cleanupWorkloads: func(context.Context, *chamber.MultiKueueFederation) []string {
			wlCleanCalled = true
			return nil
		},
	}
	out.Reset()
	if rc := RunMultiKueueDemo(context.Background(), optsWL, &out, &errBuf); rc != 0 || !wlCleanCalled {
		t.Fatalf("cleanup-workloads with DRY_RUN=true env: rc=%d called=%v", rc, wlCleanCalled)
	}
	wlCleanCalled = false
	out.Reset()
	optsWL.ExplicitDryRun = true
	if rc := RunMultiKueueDemo(context.Background(), optsWL, &out, &errBuf); rc != 0 || wlCleanCalled || !strings.Contains(out.String(), "[dry-run] Would delete workloads") {
		t.Fatalf("explicit --cleanup-workloads --dry-run: rc=%d called=%v out=%q", rc, wlCleanCalled, out.String())
	}

	// 2. Non-cleanup conflict and validation checks.
	scrubDemoEnv(t)
	errCases := []struct {
		name    string
		mutate  func(*MultiKueueDemoOptions)
		wantSub string
	}{
		{
			name:    "setup_only_and_cleanup_after",
			mutate:  func(o *MultiKueueDemoOptions) { o.SetupOnly = true; o.CleanupAfter = true },
			wantSub: "--setup-only leaves the federation running and cannot be combined with --cleanup-after",
		},
		{
			name:    "skip_deploy_and_fair_sharing",
			mutate:  func(o *MultiKueueDemoOptions) { o.SkipChamberDeploy = true; o.FairSharing = ptr.To(false) },
			wantSub: "--fair-sharing / --no-fair-sharing cannot be combined with --skip-chamber-deploy",
		},
		{
			name: "skip_deploy_and_fs_strategies",
			mutate: func(o *MultiKueueDemoOptions) {
				o.SkipChamberDeploy = true
				o.FairSharingStrategies = "LessThanInitialShare"
			},
			wantSub: "--fair-sharing-strategies cannot be combined with --skip-chamber-deploy",
		},
		{
			name:    "skip_deploy_and_feature_gates",
			mutate:  func(o *MultiKueueDemoOptions) { o.SkipChamberDeploy = true; o.KueueFeatureGates = "MultiKueue=true" },
			wantSub: "--kueue-feature-gates cannot be combined with --skip-chamber-deploy",
		},
		{
			name:    "skip_deploy_and_kueue_image",
			mutate:  func(o *MultiKueueDemoOptions) { o.SkipChamberDeploy = true; o.KueueImage = "local/kueue:dev" },
			wantSub: "--kueue-image cannot be combined with --skip-chamber-deploy",
		},
		{
			name:    "skip_deploy_and_manager_image",
			mutate:  func(o *MultiKueueDemoOptions) { o.SkipChamberDeploy = true; o.ManagerKueueImage = "mgr/kueue:dev" },
			wantSub: "--manager-kueue-image cannot be combined with --skip-chamber-deploy",
		},
		{
			name:    "skip_deploy_and_worker_image",
			mutate:  func(o *MultiKueueDemoOptions) { o.SkipChamberDeploy = true; o.WorkerKueueImage = "wrk/kueue:dev" },
			wantSub: "--worker-kueue-image cannot be combined with --skip-chamber-deploy",
		},
		{
			name:    "skip_deploy_and_build_dir",
			mutate:  func(o *MultiKueueDemoOptions) { o.SkipChamberDeploy = true; o.KueueBuildDir = "/tmp/kueue" },
			wantSub: "--kueue-build-dir cannot be combined with --skip-chamber-deploy",
		},
		{
			name:    "zero_exec_seconds",
			mutate:  func(o *MultiKueueDemoOptions) { o.ExecSeconds = "0" },
			wantSub: "--exec-seconds must be > 0",
		},
		{
			name:    "negative_exec_seconds",
			mutate:  func(o *MultiKueueDemoOptions) { o.ExecSeconds = "-5" },
			wantSub: "invalid duration",
		},
		{
			name:    "zero_watch_timeout",
			mutate:  func(o *MultiKueueDemoOptions) { o.WatchTimeout = "0" },
			wantSub: "--watch-timeout must be > 0",
		},
		{
			name:    "zero_nodes",
			mutate:  func(o *MultiKueueDemoOptions) { o.Nodes = 0 },
			wantSub: "worker node geometry must have positive",
		},
	}
	for _, tc := range errCases {
		t.Run(tc.name, func(t *testing.T) {
			o := DefaultMultiKueueDemoOptions()
			tc.mutate(&o)
			_, err := ValidateMultiKueueDemoOptions(o)
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.wantSub)
			}
			if !strings.Contains(err.Error(), tc.wantSub) {
				t.Fatalf("error = %q, want substring %q", err.Error(), tc.wantSub)
			}
		})
	}

	// Worker count inferred from WorkerNamespaces when Workers == nil.
	oInfer := DefaultMultiKueueDemoOptions()
	oInfer.WorkerNamespaces = []string{"ns-w1", "ns-w2"}
	vInfer, err := ValidateMultiKueueDemoOptions(oInfer)
	if err != nil || vInfer.WorkerCount != 2 {
		t.Fatalf("expected inferred WorkerCount=2, got err=%v count=%d", err, vInfer.WorkerCount)
	}
}

func TestRunMultiKueueDemoDryRun(t *testing.T) {
	scrubDemoEnv(t)

	// Default 3-worker dry-run includes manager, workers, MultiKueue CRs, and 60 JobSets.
	opts := DefaultMultiKueueDemoOptions()
	opts.DryRun = true
	var out, errBuf bytes.Buffer
	if rc := RunMultiKueueDemo(context.Background(), opts, &out, &errBuf); rc != 0 {
		t.Fatalf("RunMultiKueueDemo(--dry-run) rc=%d err=%s", rc, errBuf.String())
	}
	got := out.String()
	for _, want := range []string{
		"kueue-optimizer-mk-mgr",
		"kueue-optimizer-mk-worker-01",
		"kueue-optimizer-mk-worker-03",
		"kind: AdmissionCheck",
		"kind: MultiKueueConfig",
		"kind: MultiKueueCluster",
		"kind: JobSet",
		"name: jobset-60",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("MultiKueue --dry-run missing %q", want)
		}
	}

	// --setup-only --workers 2 omits worker-03 and kind: JobSet.
	out.Reset()
	errBuf.Reset()
	optsSetup := DefaultMultiKueueDemoOptions()
	optsSetup.DryRun = true
	optsSetup.SetupOnly = true
	optsSetup.Workers = ptr.To(2)
	if rc := RunMultiKueueDemo(context.Background(), optsSetup, &out, &errBuf); rc != 0 {
		t.Fatalf("--dry-run --setup-only rc=%d err=%s", rc, errBuf.String())
	}
	setupOut := out.String()
	if !strings.Contains(setupOut, "kueue-optimizer-mk-worker-02") {
		t.Errorf("expected worker-02 in setup-only dry-run")
	}
	if strings.Contains(setupOut, "kueue-optimizer-mk-worker-03") || strings.Contains(setupOut, "kind: JobSet") {
		t.Errorf("setup-only dry-run should omit worker-03 and JobSets")
	}
}

func TestManagerUnreachableError(t *testing.T) {
	t0 := time.Unix(1000, 0)
	wt := 60 * time.Second
	stall := 120 * time.Second

	if err := ManagerUnreachableError(t0.Add(130*time.Second), t0, nil, t0.Add(10*time.Second), stall, "mk-mgr"); err == nil || !strings.Contains(err.Error(), "remains unreachable") {
		t.Errorf("expected stall unreachable error, got %v", err)
	}
	if err := ManagerUnreachableError(t0.Add(60*time.Second), t0, &wt, t0, stall, "mk-mgr"); err == nil || !strings.Contains(err.Error(), "timed out") {
		t.Errorf("expected watch timeout error, got %v", err)
	}
	if err := ManagerUnreachableError(t0.Add(50*time.Second), t0, &wt, t0, stall, "mk-mgr"); err != nil {
		t.Errorf("expected nil within deadlines, got %v", err)
	}
}

func TestRunMultiKueueDemoWatchReconnectRepollAndReporting(t *testing.T) {
	scrubDemoEnv(t)

	// 1. Slow worker reconnect pushes monotonic clock past 120s stallTimeout -> fresh post-reconnect
	// re-poll returns running pods (progress!) -> avoids false stall, completes on poll 3.
	t.Run("repoll_after_slow_reconnect_and_teardown_order", func(t *testing.T) {
		var mu sync.Mutex
		curTime := time.Unix(1000, 0)
		pollCount := 0
		var events []string
		var capturedTargets []metrics.WorkerTarget
		var capturedMgrTarget *metrics.WorkerTarget

		snaps := []chamber.MultiKueueStatus{
			{
				ManagerStatus:      chamber.ClusterStatusSnapshot{Reachable: true},
				WorkerStatuses:     map[string]chamber.ClusterStatusSnapshot{},
				DispatchedByWorker: map[string]int{"worker-01": 1, "worker-02": 1},
				FinishedByWorker:   map[string]int{},
			},
			// Fresh post-reconnect re-poll sees running worker pods.
			{
				ManagerStatus: chamber.ClusterStatusSnapshot{Reachable: true},
				WorkerStatuses: map[string]chamber.ClusterStatusSnapshot{
					"worker-01": {Reachable: true, PodsRunning: 2},
					"worker-02": {Reachable: true, PodsRunning: 2},
				},
				DispatchedByWorker: map[string]int{"worker-01": 1, "worker-02": 1},
				FinishedByWorker:   map[string]int{},
			},
			// Next poll reaches completion.
			{
				ManagerStatus: chamber.ClusterStatusSnapshot{Reachable: true, JobSetsComplete: 2},
				WorkerStatuses: map[string]chamber.ClusterStatusSnapshot{
					"worker-01": {Reachable: true},
					"worker-02": {Reachable: true},
				},
				DispatchedByWorker: map[string]int{"worker-01": 1, "worker-02": 1},
				FinishedByWorker:   map[string]int{"worker-01": 1, "worker-02": 1},
			},
		}

		jsonOutPath := filepath.Join(t.TempDir(), "reports", "mk.json")
		opts := DefaultMultiKueueDemoOptions()
		opts.Workers = ptr.To(2)
		opts.JobSets = 2
		opts.Watch = true
		opts.MetricsJSONOut = jsonOutPath
		opts.PollInterval = time.Millisecond
		opts.hooks = &multiKueueRuntimeHooks{
			commonDemoHooks: commonDemoHooks{
				waitForPromScrape: func(_ context.Context, mgr *chamber.ChamberManager, _ float64) (int64, error) {
					if strings.HasSuffix(mgr.ChamberNamespace, "worker-02") {
						return 0, errors.New("prom dead")
					}
					return 1205, nil
				},
				nowEpoch: func() float64 { return 1200.0 },
				sleep:    func(context.Context, time.Duration) error { return nil },
			},
			deployFederation: func(context.Context, *chamber.MultiKueueFederation, chamber.DeployFederationOptions) (*chamber.FederationDeployResult, error) {
				events = append(events, "deploy")
				return &chamber.FederationDeployResult{BuiltTags: []string{"kueue-optimizer-multikueue-local:tag0"}}, nil
			},
			cleanupChambers: func(context.Context, *chamber.MultiKueueFederation, bool) []string {
				events = append(events, "cleanup_chambers")
				return nil
			},
			removeDockerTags: func(context.Context, []string) {
				events = append(events, "docker_rmi")
			},
			configureFederation: func(context.Context, *chamber.MultiKueueFederation, chamber.ConfigureMultiKueueFederationOptions) (*chamber.MultiKueueConnectivityReport, error) {
				return &chamber.MultiKueueConnectivityReport{
					Clusters: map[string]chamber.ConnectivityConditionStatus{
						"worker-01": {Active: true, Detail: "status=True"},
						"worker-02": {Active: true, Detail: "status=True"},
					},
					AdmissionCheck: chamber.ConnectivityConditionStatus{Active: true, Detail: "status=True"},
					AllReady:       true,
				}, nil
			},
			applyJobSets: func(_ context.Context, _ *chamber.ChamberManager, docs []map[string]any) error {
				if len(docs) != 2 {
					t.Errorf("expected 2 JobSets submitted, got %d", len(docs))
				}
				return nil
			},
			queryStatus: func(_ context.Context, _ *chamber.MultiKueueFederation, qOpts chamber.QueryMultiKueueStatusOptions) chamber.MultiKueueStatus {
				if !qOpts.IncludeClusterQueues || !qOpts.IncludeJobSets || qOpts.IncludeKueueWorkloads || !qOpts.FastFail {
					t.Errorf("unexpected QueryMultiKueueStatusOptions: %+v", qOpts)
				}
				mu.Lock()
				defer mu.Unlock()
				idx := pollCount
				pollCount++
				return snaps[min(idx, len(snaps)-1)]
			},
			reconnectChamber: func(context.Context, *chamber.ChamberManager) error {
				mu.Lock()
				curTime = time.Unix(1150, 0) // exceeds 120s stallTimeout during slow reconnect
				mu.Unlock()
				return nil
			},
			captureEndSnapshots: func(context.Context, *chamber.MultiKueueFederation, float64) map[string]map[string]any {
				return map[string]map[string]any{
					schema.ManagerSnapshotKey: {"capturedAtEpoch": 1200.0, "nodes": []any{}, "workloads": []any{}, "pods": []any{}},
					"worker-01":               {"capturedAtEpoch": 1200.0, "nodes": []any{}, "workloads": []any{}, "pods": []any{}},
					"worker-02":               {"capturedAtEpoch": 1200.0, "nodes": []any{}, "workloads": []any{}, "pods": []any{}},
				}
			},
			collectMetrics: func(_ context.Context, co metrics.MultiKueueCollectOptions) (*metrics.MultiKueueMetricsBundle, error) {
				capturedTargets = slices.Clone(co.WorkerTargets)
				capturedMgrTarget = co.ManagerTarget
				return &metrics.MultiKueueMetricsBundle{
					Manager: &metrics.ChamberMetricsPayload{Name: "manager", Namespace: co.ManagerTarget.ChamberNamespace},
					Workers: map[string]*metrics.ChamberMetricsPayload{
						"worker-01": {Name: "worker-01", Namespace: co.WorkerTargets[0].ChamberNamespace},
						"worker-02": {Name: "worker-02", Namespace: co.WorkerTargets[1].ChamberNamespace, PrometheusError: co.WorkerTargets[1].PrometheusError},
					},
					StartEpoch:    co.StartEpoch,
					EndEpoch:      co.EndEpoch,
					QueryEndEpoch: *co.QueryEndEpoch,
					Step:          co.Step,
				}, nil
			},
			now: func() time.Time {
				mu.Lock()
				defer mu.Unlock()
				return curTime
			},
		}

		var out, errBuf bytes.Buffer
		rc := RunMultiKueueDemo(context.Background(), opts, &out, &errBuf)
		if rc != 0 {
			t.Fatalf("RunMultiKueueDemo rc=%d, want 0 (stderr=%s)", rc, errBuf.String())
		}
		if pollCount != 3 {
			t.Errorf("pollCount = %d, want 3 (initial + fresh post-reconnect + completion)", pollCount)
		}
		if !slices.Equal(events, []string{"deploy", "cleanup_chambers", "docker_rmi"}) {
			t.Errorf("lifecycle order = %v, want [deploy cleanup_chambers docker_rmi]", events)
		}
		if capturedMgrTarget == nil || capturedMgrTarget.PrometheusError != "" || capturedMgrTarget.Snapshot == nil {
			t.Errorf("unexpected manager target: %+v", capturedMgrTarget)
		}
		if len(capturedTargets) != 2 || capturedTargets[1].PrometheusURL != "" || !strings.Contains(capturedTargets[1].PrometheusError, "prom dead") {
			t.Errorf("expected worker-02 prometheus_error propagation, got %+v", capturedTargets)
		}
		if !strings.Contains(out.String(), "MULTIKUEUE FLEET & WORKER STATISTICS REPORT") {
			t.Errorf("expected printed MultiKueue report in stdout")
		}
		rawJSON, err := os.ReadFile(jsonOutPath)
		if err != nil {
			t.Fatalf("expected JSON report at %q: %v", jsonOutPath, err)
		}
		var parsed metrics.MultiKueueReport
		if err := json.Unmarshal(rawJSON, &parsed); err != nil {
			t.Fatalf("invalid report JSON: %v", err)
		}
		if parsed.Metadata.WorkerCount != 2 || parsed.Metadata.JobSetCount != 2 {
			t.Errorf("unexpected JSON metadata: %+v", parsed.Metadata)
		}
	})

	// 2. Failed JobSet produces exit code 1, and manager reconnect recovers from transient outage.
	t.Run("manager_reconnect_and_failed_jobset_exit_1", func(t *testing.T) {
		pollIdx := 0
		mgrReconnected := false
		opts := DefaultMultiKueueDemoOptions()
		opts.Workers = ptr.To(1)
		opts.JobSets = 2
		opts.Watch = true
		opts.hooks = &multiKueueRuntimeHooks{
			commonDemoHooks: commonDemoHooks{
				waitForPromScrape: func(context.Context, *chamber.ChamberManager, float64) (int64, error) { return 200, nil },
				sleep:             func(context.Context, time.Duration) error { return nil },
				nowEpoch:          func() float64 { return 100.0 },
			},
			deployFederation: func(context.Context, *chamber.MultiKueueFederation, chamber.DeployFederationOptions) (*chamber.FederationDeployResult, error) {
				return &chamber.FederationDeployResult{}, nil
			},
			cleanupChambers: func(context.Context, *chamber.MultiKueueFederation, bool) []string { return nil },
			configureFederation: func(context.Context, *chamber.MultiKueueFederation, chamber.ConfigureMultiKueueFederationOptions) (*chamber.MultiKueueConnectivityReport, error) {
				return &chamber.MultiKueueConnectivityReport{AllReady: true}, nil
			},
			applyJobSets: func(context.Context, *chamber.ChamberManager, []map[string]any) error { return nil },
			queryStatus: func(context.Context, *chamber.MultiKueueFederation, chamber.QueryMultiKueueStatusOptions) chamber.MultiKueueStatus {
				pollIdx++
				if pollIdx == 1 {
					return chamber.MultiKueueStatus{ManagerStatus: chamber.ClusterStatusSnapshot{Reachable: false}}
				}
				return chamber.MultiKueueStatus{
					ManagerStatus:  chamber.ClusterStatusSnapshot{Reachable: true, JobSetsComplete: 1, JobSetsFailed: 1},
					WorkerStatuses: map[string]chamber.ClusterStatusSnapshot{"worker-01": {Reachable: true}},
				}
			},
			reconnectChamber: func(context.Context, *chamber.ChamberManager) error {
				mgrReconnected = true
				return nil
			},
			captureEndSnapshots: func(context.Context, *chamber.MultiKueueFederation, float64) map[string]map[string]any {
				return map[string]map[string]any{}
			},
			collectMetrics: func(_ context.Context, co metrics.MultiKueueCollectOptions) (*metrics.MultiKueueMetricsBundle, error) {
				return &metrics.MultiKueueMetricsBundle{
					Workers:       map[string]*metrics.ChamberMetricsPayload{"worker-01": {Name: "worker-01"}},
					StartEpoch:    co.StartEpoch,
					EndEpoch:      co.EndEpoch,
					QueryEndEpoch: *co.QueryEndEpoch,
					Step:          co.Step,
				}, nil
			},
		}
		var out, errBuf bytes.Buffer
		rc := RunMultiKueueDemo(context.Background(), opts, &out, &errBuf)
		if rc != 1 || !mgrReconnected || !strings.Contains(errBuf.String(), "1 JobSet(s) failed") {
			t.Fatalf("rc=%d mgrReconnected=%v stderr=%q", rc, mgrReconnected, errBuf.String())
		}
	})

	// 3. Stall timeout and worker reconnect streak cadence (streak 1, 3, 6, ...).
	t.Run("worker_reconnect_streaks_and_stall_timeout", func(t *testing.T) {
		curTime := time.Unix(1000, 0)
		var reconnectAtPolls []int
		pollNum := 0
		opts := DefaultMultiKueueDemoOptions()
		opts.Workers = ptr.To(1)
		opts.JobSets = 1
		opts.Watch = true
		opts.hooks = &multiKueueRuntimeHooks{
			commonDemoHooks: commonDemoHooks{
				sleep: func(context.Context, time.Duration) error {
					curTime = curTime.Add(20 * time.Second)
					return nil
				},
			},
			deployFederation: func(context.Context, *chamber.MultiKueueFederation, chamber.DeployFederationOptions) (*chamber.FederationDeployResult, error) {
				return &chamber.FederationDeployResult{}, nil
			},
			cleanupChambers: func(context.Context, *chamber.MultiKueueFederation, bool) []string { return nil },
			configureFederation: func(context.Context, *chamber.MultiKueueFederation, chamber.ConfigureMultiKueueFederationOptions) (*chamber.MultiKueueConnectivityReport, error) {
				return &chamber.MultiKueueConnectivityReport{AllReady: true}, nil
			},
			applyJobSets: func(context.Context, *chamber.ChamberManager, []map[string]any) error { return nil },
			queryStatus: func(context.Context, *chamber.MultiKueueFederation, chamber.QueryMultiKueueStatusOptions) chamber.MultiKueueStatus {
				pollNum++
				return chamber.MultiKueueStatus{
					ManagerStatus:  chamber.ClusterStatusSnapshot{Reachable: true},
					WorkerStatuses: map[string]chamber.ClusterStatusSnapshot{},
				}
			},
			reconnectChamber: func(context.Context, *chamber.ChamberManager) error {
				reconnectAtPolls = append(reconnectAtPolls, pollNum)
				return errors.New("still down")
			},
			now: func() time.Time { return curTime },
		}
		var out, errBuf bytes.Buffer
		rc := RunMultiKueueDemo(context.Background(), opts, &out, &errBuf)
		if rc != 1 || !strings.Contains(errBuf.String(), "watch stalled") {
			t.Fatalf("expected stall timeout rc=1, got rc=%d stderr=%q", rc, errBuf.String())
		}
		// Polls at t=0(streak 1 -> rc), 20(2), 40(3 -> rc), 60(4), 80(5), 100(6 -> rc), 120(7 -> stall!)
		if !slices.Equal(reconnectAtPolls, []int{1, 3, 6}) {
			t.Errorf("worker reconnect streak polls = %v, want [1 3 6]", reconnectAtPolls)
		}
	})
}
