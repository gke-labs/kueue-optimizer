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
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/metrics"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func scrubDemoEnv(t *testing.T) {
	t.Helper()
	keys := []string{
		"NAMESPACE", "WORKLOAD_NAMESPACE", "QUEUEING_MODE", "QUEUEING_STRATEGY",
		"FAIR_SHARING", "FAIR_SHARING_STRATEGIES",
		"AFS_USAGE_HALF_LIFE", "AFS_SAMPLING_INTERVAL", "AFS_RESOURCE_WEIGHTS",
		"PAUSE_IMAGE", "PROMETHEUS_SCRAPE_INTERVAL", "LOCAL_APISERVER_PORT",
		"LOCAL_PROMETHEUS_PORT", "LOCAL_REGISTRY_PORT", "REGISTRY_MEMORY_LIMIT",
		"CHAMBER_RESOURCE_PROFILE", "KUEUE_IMAGE", "MANAGER_KUEUE_IMAGE",
		"WORKER_KUEUE_IMAGE", "KUEUE_BUILD_DIR", "KUEUE_FEATURE_GATES",
		"CLEANUP", "CLEANUP_WORKLOADS", "DRY_RUN", "WATCH", "NO_CLEANUP",
		"NODE_COUNT", "NODE_CPU", "NODE_MEMORY_GB", "NODE_PODS",
		"RESOURCE_FLAVOR_NAME", "CLUSTER_QUEUE_NAME", "LOCAL_QUEUE_NAME",
		"ADMISSION_CHECK_NAME", "MULTIKUEUE_CONFIG_NAME",
		"MULTIKUEUE_NAMESPACE_PREFIX", "MANAGER_NAMESPACE", "WORKER_NAMESPACES",
		"WORKER_CLUSTER_NAMES", "WORKER_COUNT",
		"JOBSET_COUNT", "MIN_PODS", "MAX_PODS", "MIN_CPU", "MAX_CPU",
		"MIN_MEM_GB", "MAX_MEM_GB", "POD_EXECUTION_SECONDS", "WATCH_TIMEOUT",
		"KUBECONFIG_OUT",
	}
	for _, k := range keys {
		t.Setenv(k, "")
	}
}

func TestNormalizeDemoShorthandArgs(t *testing.T) {
	// All 11 bare positional shorthand tokens rewrite to their --flag equivalents.
	allTokens := []string{
		"strict-fifo", "best-effort", "best-effort-fifo",
		"no-watch", "no-cleanup", "keep", "cleanup-after",
		"cleanup", "clean", "cleanup-workloads", "clean-workloads",
	}
	wantAll := []string{
		"--strict-fifo", "--best-effort", "--best-effort-fifo",
		"--no-watch", "--no-cleanup", "--keep", "--cleanup-after",
		"--cleanup", "--clean", "--cleanup-workloads", "--clean-workloads",
	}
	if got := NormalizeDemoShorthandArgs(allTokens); !slices.Equal(got, wantAll) {
		t.Fatalf("NormalizeDemoShorthandArgs(all 11) =\n  %v\nwant:\n  %v", got, wantAll)
	}

	// Option values are skipped; --flag=val does not consume next token; boolean flags allow next token rewrite;
	// everything after `--` is preserved verbatim.
	in := []string{
		"--namespace", "keep",
		"-n", "cleanup",
		"--cluster-queue", "strict-fifo",
		"--namespace=clean",
		"best-effort",
		"--keep",
		"no-watch",
		"unrecognized-token",
		"--",
		"keep", "cleanup", "strict-fifo",
	}
	want := []string{
		"--namespace", "keep",
		"-n", "cleanup",
		"--cluster-queue", "strict-fifo",
		"--namespace=clean",
		"--best-effort",
		"--keep",
		"--no-watch",
		"unrecognized-token",
		"--",
		"keep", "cleanup", "strict-fifo",
	}
	if got := NormalizeDemoShorthandArgs(in); !slices.Equal(got, want) {
		t.Fatalf("NormalizeDemoShorthandArgs(mixed) =\n  %v\nwant:\n  %v", got, want)
	}

	// Custom multi-arity option skips all its values.
	gotCustom := NormalizeDemoShorthandArgsWithArity(
		[]string{"--pair", "keep", "cleanup", "strict-fifo"},
		map[string]int{"--pair": 2},
	)
	wantCustom := []string{"--pair", "keep", "cleanup", "--strict-fifo"}
	if !slices.Equal(gotCustom, wantCustom) {
		t.Fatalf("NormalizeDemoShorthandArgsWithArity = %v, want %v", gotCustom, wantCustom)
	}
}

func TestValidateSingleDemoOptionsCapacityAndConflicts(t *testing.T) {
	scrubDemoEnv(t)

	// 1. Defaults + controller config forwarding.
	opts := DefaultSingleDemoOptions()
	opts.Namespace = "kueue-optimizer-chamber-demo-c4"
	opts.FairSharingStrategies = "LessThanInitialShare"
	opts.AdmissionFairSharing = ptr.To(true)
	opts.AFSUsageHalfLife = "20s"
	opts.AFSSamplingInterval = "2s"
	opts.AFSResourceWeights = "cpu=1,memory=0"
	opts.KueueFeatureGates = "TASBalancedPlacement=true"

	v, err := ValidateSingleDemoOptions(opts)
	if err != nil {
		t.Fatalf("ValidateSingleDemoOptions(valid) unexpected error: %v", err)
	}
	if v.TotalCPU != 40 || v.TotalMemoryGB != 160 || v.TotalPods != 1100 {
		t.Errorf("unexpected cluster totals: cpu=%d mem=%d pods=%d", v.TotalCPU, v.TotalMemoryGB, v.TotalPods)
	}
	if v.QueueingStrategy != "StrictFIFO" || !v.EnableFairSharing {
		t.Errorf("unexpected strategy=%q fs=%v", v.QueueingStrategy, v.EnableFairSharing)
	}
	if !slices.Equal(v.FairSharingStrategies, []string{"LessThanInitialShare"}) {
		t.Errorf("FairSharingStrategies = %v", v.FairSharingStrategies)
	}
	if v.AdmissionFairSharing == nil || !v.AdmissionFairSharing.Enabled ||
		v.AdmissionFairSharing.RawUsageHalfLifeSec != 20.0 ||
		v.AdmissionFairSharing.RawUsageSamplingIntervalSec != 2.0 ||
		v.AdmissionFairSharing.ResourceWeights["cpu"] != 1.0 ||
		v.AdmissionFairSharing.ResourceWeights["memory"] != 0.0 {
		t.Errorf("unexpected AdmissionFairSharing: %+v", v.AdmissionFairSharing)
	}
	if !v.KueueFeatureGates["TASBalancedPlacement"] {
		t.Errorf("expected TASBalancedPlacement=true, got %v", v.KueueFeatureGates)
	}
	co := v.ChamberOptions()
	if co.EnableFairSharing == nil || !*co.EnableFairSharing || !co.KueueFeatureGates["TASBalancedPlacement"] {
		t.Errorf("ChamberOptions did not forward controller config: %+v", co)
	}

	// 2. Flag interactions: --cleanup-after overrides NO_CLEANUP env, --no-watch implies NoCleanup.
	optsAfter := DefaultSingleDemoOptions()
	optsAfter.NoCleanup = true
	optsAfter.ExplicitNoCleanup = false
	optsAfter.Watch = false
	optsAfter.CleanupAfter = true
	vAfter, err := ValidateSingleDemoOptions(optsAfter)
	if err != nil {
		t.Fatalf("--cleanup-after with env NO_CLEANUP should succeed: %v", err)
	}
	if vAfter.NoCleanup || !vAfter.Watch {
		t.Errorf("--cleanup-after should set NoCleanup=false, Watch=true; got NoCleanup=%v Watch=%v", vAfter.NoCleanup, vAfter.Watch)
	}

	optsNoWatch := DefaultSingleDemoOptions()
	optsNoWatch.Watch = false
	vNoWatch, err := ValidateSingleDemoOptions(optsNoWatch)
	if err != nil || !vNoWatch.NoCleanup {
		t.Errorf("--no-watch should imply NoCleanup=true; got err=%v NoCleanup=%v", err, vNoWatch != nil && vNoWatch.NoCleanup)
	}

	// 3. --skip-chamber-deploy allows --kueue-image on single demo (for hot-swap).
	optsHotSwap := DefaultSingleDemoOptions()
	optsHotSwap.SkipChamberDeploy = true
	optsHotSwap.KueueImage = "local/kueue:dev"
	vHotSwap, err := ValidateSingleDemoOptions(optsHotSwap)
	if err != nil || !vHotSwap.NoCleanup {
		t.Errorf("single demo --skip-chamber-deploy + --kueue-image should succeed and imply NoCleanup=true: err=%v", err)
	}

	// 4. Error & conflict table.
	errCases := []struct {
		name    string
		mutate  func(*SingleDemoOptions)
		wantSub string
	}{
		{
			name:    "cleanup_and_cleanup_workloads",
			mutate:  func(o *SingleDemoOptions) { o.Cleanup = true; o.CleanupWorkloads = true },
			wantSub: "cannot combine --cleanup and --cleanup-workloads",
		},
		{
			name:    "cleanup_after_and_explicit_keep",
			mutate:  func(o *SingleDemoOptions) { o.CleanupAfter = true; o.ExplicitNoCleanup = true },
			wantSub: "--cleanup-after and --no-cleanup / --keep",
		},
		{
			name: "skip_deploy_and_feature_gates",
			mutate: func(o *SingleDemoOptions) {
				o.SkipChamberDeploy = true
				o.KueueFeatureGates = "TASBalancedPlacement=true"
			},
			wantSub: "--skip-chamber-deploy",
		},
		{
			name:    "skip_deploy_and_fair_sharing_flag",
			mutate:  func(o *SingleDemoOptions) { o.SkipChamberDeploy = true; o.FairSharing = ptr.To(false) },
			wantSub: "--skip-chamber-deploy",
		},
		{
			name:    "skip_deploy_and_afs_flag",
			mutate:  func(o *SingleDemoOptions) { o.SkipChamberDeploy = true; o.AFSUsageHalfLife = "10s" },
			wantSub: "--skip-chamber-deploy",
		},
		{
			name:    "non_positive_nodes",
			mutate:  func(o *SingleDemoOptions) { o.Nodes = 0 },
			wantSub: "--nodes must be > 0",
		},
		{
			name:    "zero_exec_seconds",
			mutate:  func(o *SingleDemoOptions) { o.ExecSeconds = "0" },
			wantSub: "--exec-seconds must be finite and > 0",
		},
		{
			name:    "min_pods_gt_max_pods",
			mutate:  func(o *SingleDemoOptions) { o.MinPods = 12; o.MaxPods = 10 },
			wantSub: "--min-pods (12) must be <= --max-pods (10)",
		},
		{
			name:    "min_pods_exceeds_cluster_pods",
			mutate:  func(o *SingleDemoOptions) { o.Nodes = 1; o.NodePods = 4; o.MinPods = 5; o.MaxPods = 5 },
			wantSub: "exceeds total cluster pod capacity",
		},
		{
			name: "min_jobset_cpu_exceeds_cluster_cpu",
			mutate: func(o *SingleDemoOptions) {
				o.Nodes = 1
				o.NodeCPU = 4
				o.MinPods = 5
				o.MaxPods = 5
				o.MinCPU = 1
				o.MaxCPU = 1
			},
			wantSub: "minimum JobSet CPU",
		},
		{
			name: "min_jobset_mem_exceeds_cluster_mem",
			mutate: func(o *SingleDemoOptions) {
				o.Nodes = 1
				o.NodeCPU = 16
				o.NodeMemoryGB = 16
				o.MinPods = 5
				o.MaxPods = 5
				o.MinMemGB = 4
				o.MaxMemGB = 4
			},
			wantSub: "minimum JobSet memory",
		},
		{
			name: "max_pods_exceeds_cluster_pods",
			mutate: func(o *SingleDemoOptions) {
				o.Nodes = 1
				o.NodePods = 8
				o.NodeCPU = 32
				o.NodeMemoryGB = 128
				o.MinPods = 4
				o.MaxPods = 10
			},
			wantSub: "--max-pods (10) exceeds total cluster pod capacity (8)",
		},
		{
			name: "max_pods_min_cpu_exceeds_cluster_cpu",
			mutate: func(o *SingleDemoOptions) {
				o.Nodes = 2
				o.NodeCPU = 4
				o.NodeMemoryGB = 64
				o.MinPods = 2
				o.MaxPods = 10
				o.MinCPU = 1
				o.MaxCPU = 2
			},
			wantSub: "maximum JobSet CPU",
		},
		{
			name: "max_pods_min_mem_exceeds_cluster_mem",
			mutate: func(o *SingleDemoOptions) {
				o.Nodes = 2
				o.NodeCPU = 16
				o.NodeMemoryGB = 16
				o.MinPods = 2
				o.MaxPods = 10
				o.MinMemGB = 4
				o.MaxMemGB = 4
			},
			wantSub: "maximum JobSet memory",
		},
		{
			name:    "max_cpu_exceeds_node_cpu",
			mutate:  func(o *SingleDemoOptions) { o.Nodes = 10; o.NodeCPU = 2; o.MinCPU = 1; o.MaxCPU = 4 },
			wantSub: "--max-cpu (4) exceeds per-node CPU capacity",
		},
		{
			name:    "max_mem_exceeds_node_mem",
			mutate:  func(o *SingleDemoOptions) { o.Nodes = 10; o.NodeMemoryGB = 8; o.MinMemGB = 2; o.MaxMemGB = 12 },
			wantSub: "--max-mem-gb (12Gi) exceeds per-node memory capacity",
		},
		{
			name:    "comma_only_fair_sharing_strategies",
			mutate:  func(o *SingleDemoOptions) { o.FairSharingStrategies = " , " },
			wantSub: "PreemptionStrategy",
		},
	}
	for _, tc := range errCases {
		t.Run(tc.name, func(t *testing.T) {
			o := DefaultSingleDemoOptions()
			tc.mutate(&o)
			_, err := ValidateSingleDemoOptions(o)
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.wantSub)
			}
			if !strings.Contains(err.Error(), tc.wantSub) {
				t.Fatalf("error = %q, want substring %q", err.Error(), tc.wantSub)
			}
		})
	}

	// 5. FAIR_SHARING env var combined with --skip-chamber-deploy is rejected.
	t.Setenv("FAIR_SHARING", "false")
	oEnvFS := DefaultSingleDemoOptions()
	oEnvFS.SkipChamberDeploy = true
	if _, err := ValidateSingleDemoOptions(oEnvFS); err == nil || !strings.Contains(err.Error(), "--skip-chamber-deploy") {
		t.Fatalf("expected FAIR_SHARING env + --skip-chamber-deploy error, got %v", err)
	}
	// --cleanup ignores FAIR_SHARING env and invalid node geometry.
	oClean := DefaultSingleDemoOptions()
	oClean.Cleanup = true
	oClean.Nodes = 0
	oClean.ExecSeconds = "0"
	oClean.SkipChamberDeploy = true
	if _, err := ValidateSingleDemoOptions(oClean); err != nil {
		t.Fatalf("--cleanup should bypass capacity and fair-sharing checks, got %v", err)
	}
}

func TestBuildDemoJobSetsDeterministicSizing(t *testing.T) {
	scrubDemoEnv(t)
	opts := DefaultSingleDemoOptions()
	docs, totalPods, err := BuildDemoJobSets(opts)
	if err != nil {
		t.Fatalf("BuildDemoJobSets: %v", err)
	}
	if len(docs) != 20 {
		t.Fatalf("len(docs) = %d, want 20", len(docs))
	}

	// Verify exact deterministic formula for jobset-01..20 (minPods=5..10 span=6, minCPU=1..4 span=4, minMem=4..12 span=9).
	// idx=1: pods=5+((7+3)%6)=9, cpu=1+((3+1)%4)=1, mem=4+((5+2)%9)=11.
	sumPods := 0
	for i, d := range docs {
		idx := i + 1
		meta := d["metadata"].(map[string]any)
		if gotName := meta["name"].(string); gotName != fmt.Sprintf("jobset-%02d", idx) {
			t.Errorf("docs[%d].name = %q", i, gotName)
		}
		if lbls := meta["labels"].(map[string]any); lbls["kueue.x-k8s.io/queue-name"] != DefaultDemoLocalQueue {
			t.Errorf("unexpected queue label: %v", lbls)
		}
		rjSpec := d["spec"].(map[string]any)["replicatedJobs"].([]any)[0].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
		pods := rjSpec["parallelism"].(int)
		sumPods += pods
		ctr := rjSpec["template"].(map[string]any)["spec"].(map[string]any)["containers"].([]any)[0].(map[string]any)
		reqs := ctr["resources"].(map[string]any)["requests"].(map[string]any)
		cpu := int(schema.ParseK8sQuantity(reqs["cpu"], "cpu"))
		mem := int(schema.ParseK8sQuantity(reqs["memory"], "memory"))
		if idx == 1 && (pods != 9 || cpu != 1 || mem != 11) {
			t.Errorf("jobset-01 = (%d pods, %d CPU, %dGi), want (9, 1, 11)", pods, cpu, mem)
		}
		if pods*cpu > 40 || pods*mem > 160 || cpu > 4 || mem > 16 {
			t.Errorf("jobset-%02d (%dx %dCPU/%dGi) exceeds 40CPU/160Gi cluster quota", idx, pods, cpu, mem)
		}
	}
	if sumPods != totalPods {
		t.Errorf("totalPods = %d, want sum %d", totalPods, sumPods)
	}

	// Tight cluster clamping: 2 nodes x (4 CPU / 16 GiB) = 8 CPU / 32 GiB total.
	tight := DefaultSingleDemoOptions()
	tight.Nodes = 2
	tight.NodeCPU = 4
	tight.NodeMemoryGB = 16
	tight.JobSets = 10
	tight.MinPods = 2
	tight.MaxPods = 8
	tight.MinCPU = 1
	tight.MaxCPU = 4
	tight.MinMemGB = 2
	tight.MaxMemGB = 12
	tightDocs, _, err := BuildDemoJobSets(tight)
	if err != nil {
		t.Fatalf("BuildDemoJobSets(tight): %v", err)
	}
	for _, d := range tightDocs {
		rjSpec := d["spec"].(map[string]any)["replicatedJobs"].([]any)[0].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
		pods := rjSpec["parallelism"].(int)
		reqs := rjSpec["template"].(map[string]any)["spec"].(map[string]any)["containers"].([]any)[0].(map[string]any)["resources"].(map[string]any)["requests"].(map[string]any)
		cpu := int(schema.ParseK8sQuantity(reqs["cpu"], "cpu"))
		mem := int(schema.ParseK8sQuantity(reqs["memory"], "memory"))
		if pods*cpu > 8 || pods*mem > 32 {
			t.Errorf("tight JobSet %v (%dx %dCPU/%dGi) exceeds 8CPU/32Gi quota", d["metadata"].(map[string]any)["name"], pods, cpu, mem)
		}
	}
}

func TestRunSingleDemoDryRunCleanupAndLiveFlow(t *testing.T) {
	scrubDemoEnv(t)

	// 1. --dry-run prints nodes, queues, and JobSets without cluster access.
	optsDry := DefaultSingleDemoOptions()
	optsDry.DryRun = true
	optsDry.Nodes = 3
	optsDry.JobSets = 4
	optsDry.MinPods = 2
	optsDry.MaxPods = 4
	var out, errBuf bytes.Buffer
	if rc := RunSingleDemo(context.Background(), optsDry, &out, &errBuf); rc != 0 {
		t.Fatalf("RunSingleDemo(--dry-run) rc=%d stderr=%s", rc, errBuf.String())
	}
	dryStr := out.String()
	for _, want := range []string{
		"KWOK Nodes (3 nodes:", "kind: Node", "name: kwok-node-2",
		"kind: ResourceFlavor", "kind: ClusterQueue", "kind: LocalQueue",
		"kind: JobSet", "name: jobset-04",
	} {
		if !strings.Contains(dryStr, want) {
			t.Errorf("single --dry-run missing %q", want)
		}
	}

	// 2. --cleanup --dry-run and --cleanup-workloads --dry-run previews.
	out.Reset()
	errBuf.Reset()
	optsCleanDry := DefaultSingleDemoOptions()
	optsCleanDry.Cleanup = true
	optsCleanDry.DryRun = true
	if rc := RunSingleDemo(context.Background(), optsCleanDry, &out, &errBuf); rc != 0 || !strings.Contains(out.String(), "[dry-run] Would tear down chamber") {
		t.Fatalf("--cleanup --dry-run rc=%d out=%q err=%q", rc, out.String(), errBuf.String())
	}

	out.Reset()
	optsWL := DefaultSingleDemoOptions()
	optsWL.CleanupWorkloads = true
	optsWL.DryRun = true
	if rc := RunSingleDemo(context.Background(), optsWL, &out, &errBuf); rc != 0 || !strings.Contains(out.String(), "[dry-run] Would delete demo workloads") {
		t.Fatalf("--cleanup-workloads --dry-run rc=%d out=%q", rc, out.String())
	}

	// 3. Live flow with fake virtual apiserver (summary tables + hot-swap + watch + report + keep instructions).
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/v1/nodes":
			_ = json.NewEncoder(w).Encode(map[string]any{"items": []any{map[string]any{
				"metadata": map[string]any{"name": "kwok-node-0"},
				"status": map[string]any{
					"allocatable": map[string]any{"cpu": "4", "memory": "16Gi"},
					"conditions":  []any{map[string]any{"type": "Ready", "status": "True"}},
				},
			}}})
		case "/apis/kueue.x-k8s.io/v1beta2/clusterqueues/ai-lab-cq":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"apiVersion": "kueue.x-k8s.io/v1beta2",
				"kind":       "ClusterQueue",
				"metadata":   map[string]any{"name": "ai-lab-cq"},
				"spec": map[string]any{
					"queueingStrategy": "StrictFIFO",
					"resourceGroups": []any{map[string]any{"flavors": []any{map[string]any{"resources": []any{
						map[string]any{"name": "cpu", "nominalQuota": "8"},
						map[string]any{"name": "memory", "nominalQuota": "32Gi"},
					}}}}},
				},
				"status": map[string]any{"admittedWorkloads": 1, "pendingWorkloads": 0},
			})
		case "/apis/jobset.x-k8s.io/v1alpha2/namespaces/ai-lab/jobsets":
			_ = json.NewEncoder(w).Encode(map[string]any{"items": []any{map[string]any{
				"metadata": map[string]any{
					"name": "jobset-01",
					"annotations": map[string]any{
						"kueue-optimizer.gke.io/pod-count":  "2",
						"kueue-optimizer.gke.io/pod-cpu":    "1",
						"kueue-optimizer.gke.io/pod-memory": "4Gi",
					},
				},
				"spec":   map[string]any{"suspend": false},
				"status": map[string]any{"replicatedJobsStatus": []any{map[string]any{"ready": 2, "succeeded": 0}}},
			}}})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	fakeCC, err := k8sclient.NewChamberClientFromConfig(&rest.Config{Host: srv.URL}, nil)
	if err != nil {
		t.Fatalf("NewChamberClientFromConfig: %v", err)
	}
	defer fakeCC.Close()

	for _, tc := range []struct {
		name       string
		failedCnt  int
		wantRC     int
		skipDeploy bool
	}{
		{name: "live_reuse_hotswap_success", failedCnt: 0, wantRC: 0, skipDeploy: true},
		{name: "live_deploy_with_failed_jobset", failedCnt: 1, wantRC: 1, skipDeploy: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			var updatedImg string
			var deployed, cleanedUp, reported bool
			pollIdx := 0

			o := DefaultSingleDemoOptions()
			o.Nodes = 2
			o.JobSets = 2
			o.MinPods = 2
			o.MaxPods = 2
			o.SkipChamberDeploy = tc.skipDeploy
			if tc.skipDeploy {
				o.KueueImage = "custom/kueue:test"
			}
			o.PollInterval = time.Millisecond
			o.ChamberClient = fakeCC
			o.hooks = &singleRuntimeHooks{
				commonDemoHooks: commonDemoHooks{
					readLiveFairSharing: func(context.Context, *chamber.ChamberManager) (*bool, error) {
						return ptr.To(false), nil
					},
					waitForPromScrape: func(context.Context, *chamber.ChamberManager, float64) (int64, error) { return 200, nil },
					sleep:             func(context.Context, time.Duration) error { return nil },
					nowEpoch:          func() float64 { return 100.0 },
				},
				deployChamber: func(context.Context, *chamber.ChamberManager, []map[string]any) error {
					deployed = true
					return nil
				},
				cleanupChamber: func(context.Context, *chamber.ChamberManager) error {
					cleanedUp = true
					return nil
				},
				updateKueueImage: func(_ context.Context, _ *chamber.ChamberManager, img string, _ bool) error {
					updatedImg = img
					return nil
				},
				ensureKWOKConnection: func(context.Context, *chamber.ChamberManager) (*k8sclient.ChamberClient, error) {
					return fakeCC, nil
				},
				waitForCRDs:        func(context.Context, *k8sclient.ChamberClient) error { return nil },
				applyKWOKStages:    func(context.Context, *chamber.ChamberManager) error { return nil },
				clearWorkloadNS:    func(context.Context, *k8sclient.ChamberClient, string) error { return nil },
				syncKWOKNodes:      func(context.Context, *k8sclient.ChamberClient, []map[string]any) error { return nil },
				applyAndWaitQueues: func(context.Context, *k8sclient.ChamberClient, []map[string]any) error { return nil },
				applyJobSets:       func(context.Context, *k8sclient.ChamberClient, []map[string]any) error { return nil },
				queryStatus: func(context.Context, *chamber.ChamberManager) chamber.ClusterStatusSnapshot {
					pollIdx++
					if pollIdx == 1 {
						return chamber.ClusterStatusSnapshot{JobSetsComplete: 1, PodsRunning: 2, Reachable: true}
					}
					return chamber.ClusterStatusSnapshot{
						JobSetsComplete: 2 - tc.failedCnt,
						JobSetsFailed:   tc.failedCnt,
						PodsSucceeded:   4,
						Reachable:       true,
					}
				},
				captureSnapshot: func(context.Context, *k8sclient.ChamberClient, float64) map[string]any {
					return map[string]any{"nodes": []any{}}
				},
				runSingleReport: func(_ context.Context, ro metrics.SingleChamberReportOptions, w io.Writer) error {
					reported = true
					if ro.JobSetCount != 2 || ro.TotalPods < 4 {
						t.Errorf("unexpected report options: %+v", ro)
					}
					_, _ = io.WriteString(w, "SINGLE_REPORT_OK\n")
					return nil
				},
			}

			rc := RunSingleDemo(context.Background(), o, &stdout, &stderr)
			if rc != tc.wantRC {
				t.Fatalf("rc=%d, want %d (stderr=%s)", rc, tc.wantRC, stderr.String())
			}
			if !reported || !strings.Contains(stdout.String(), "SINGLE_REPORT_OK") {
				t.Errorf("expected single report output")
			}
			if !strings.Contains(stdout.String(), "kwok-node-0") || !strings.Contains(stdout.String(), "ai-lab-cq") || !strings.Contains(stdout.String(), "jobset-01") {
				t.Errorf("expected in-process cluster summary tables in output:\n%s", stdout.String())
			}
			if tc.skipDeploy {
				if deployed || cleanedUp || updatedImg != "custom/kueue:test" {
					t.Errorf("reuse path mismatch: deployed=%v cleanedUp=%v updatedImg=%q", deployed, cleanedUp, updatedImg)
				}
				if !strings.Contains(stdout.String(), "left running (--no-cleanup)") {
					t.Errorf("expected keep instructions on --skip-chamber-deploy")
				}
			} else {
				if !deployed || !cleanedUp {
					t.Errorf("full deploy path mismatch: deployed=%v cleanedUp=%v", deployed, cleanedUp)
				}
			}
		})
	}

	// 4. Error during run skips cleanup if namespace wasn't created in this run.
	var cleanCalled bool
	var outErr, errErr bytes.Buffer
	oFail := DefaultSingleDemoOptions()
	oFail.Nodes = 2
	oFail.JobSets = 1
	oFail.MinPods = 2
	oFail.MaxPods = 2
	oFail.hooks = &singleRuntimeHooks{
		deployChamber: func(context.Context, *chamber.ChamberManager, []map[string]any) error {
			return errors.New("deploy boom")
		},
		cleanupChamber: func(context.Context, *chamber.ChamberManager) error { cleanCalled = true; return nil },
	}
	if rc := RunSingleDemo(context.Background(), oFail, &outErr, &errErr); rc != 1 || cleanCalled {
		t.Fatalf("failed pre-existing deploy: rc=%d cleanCalled=%v", rc, cleanCalled)
	}
}
