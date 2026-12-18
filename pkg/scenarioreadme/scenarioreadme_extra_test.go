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

package scenarioreadme

import (
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSpecOnlyInitPodsMultiTopologyAndLegacyWorkloadState(t *testing.T) {
	t0 := "2026-08-01T00:00:00Z"
	t1 := "2026-08-01T00:00:10Z"
	scDir := filepath.Join(t.TempDir(), "p2-extras")
	if err := os.MkdirAll(scDir, 0o755); err != nil {
		t.Fatal(err)
	}
	n0 := makeTestNode("n-0", "16", "64Gi", "110", nil, map[string]string{"rack": "rack-a"})
	n1 := makeTestNode("n-1", "16", "64Gi", "110", nil, map[string]string{"rack": ""})

	writeJSONL(t, filepath.Join(scDir, "infra.json"), []map[string]any{
		{"timestamp": t0, "eventType": "New", "payload": n0},
		{"timestamp": t0, "eventType": "New", "payload": n1},
		{"timestamp": t0, "eventType": "New", "payload": map[string]any{
			"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "Topology",
			"metadata": map[string]any{"name": "topo-a"},
			"spec":     map[string]any{"levels": []any{map[string]any{"nodeLabel": "rack"}, map[string]any{"nodeLabel": "kubernetes.io/hostname"}}},
		}},
		{"timestamp": t0, "eventType": "New", "payload": map[string]any{
			"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "Topology",
			"metadata": map[string]any{"name": "topo-b"},
			"spec":     map[string]any{"levels": []any{map[string]any{"nodeLabel": "kubernetes.io/hostname"}}},
		}},
		// Spec-only initial pod without resourceRequest -> memory must format as Gi.
		{"timestamp": t0, "eventType": "New", "payload": map[string]any{
			"apiVersion": "v1", "kind": "Pod", "name": "spec-only-pod",
			"namespace": "team-a", "placement": "n-0", "schedulingTime": t0,
			"spec": map[string]any{
				"nodeName": "n-0",
				"containers": []any{
					map[string]any{"name": "c", "resources": map[string]any{"requests": map[string]any{"cpu": "2", "memory": "16Gi"}}},
				},
			},
		}},
	})
	// Legacy workflow missing workloadState -> spec.suspend: true becomes NotAdmitted.
	writeJSONL(t, filepath.Join(scDir, "workflows.json"), []map[string]any{
		{
			"timestamp": t1, "eventType": "New",
			"payload": map[string]any{
				"objectKind": "Job", "name": "legacy-job", "namespace": "team-a", "localQueueName": "lq-main",
				"object": makeTestJob("legacy-job", "team-a", "lq-main", "4", "8Gi", map[string]any{"kueue-optimizer.gke.io/pod-execution-time-seconds": "4800"}),
			},
		},
	})
	writeJSONL(t, filepath.Join(scDir, "execution-time.json"), nil)

	a, err := AnalyzeScenario(scDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(a.UnadmittedWFs) != 1 || a.UnadmittedWFs[0].Name != "legacy-job" {
		t.Fatalf("expected legacy-job inferred as NotAdmitted via spec.suspend, got %d", len(a.UnadmittedWFs))
	}
	if a.InitPodProfiles["`cpu: 2`, `memory: 16Gi`"] != 1 {
		t.Fatalf("expected spec-only pod profile with 16Gi memory, got %v", a.InitPodProfiles)
	}

	md, err := GenerateReadmeForScenarioWithOptions(scDir, RenderOptions{
		GeneratorRef:  "kueue-optimizer scenario-readme",
		TestrunnerCmd: "./bin/kueue-optimizer testrunner",
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"### 3.1 Topology `topo-a`",
		"### 3.2 Topology `topo-b`",
		"| `L1` | `rack` | **1** | `1 / 2` |", // empty-string rack label on n-1 excluded!
		"`memory: 16Gi`",
		"./bin/kueue-optimizer testrunner ",
		"[`kueue-optimizer scenario-readme`]",
	} {
		if !strings.Contains(md, want) {
			t.Errorf("README missing expected %q", want)
		}
	}
	if strings.Contains(md, "--scenario") {
		t.Errorf("generated bash commands must never emit legacy --scenario flag")
	}
}

func TestSt81DeploymentScaleUpAndEmptyWorkloads(t *testing.T) {
	st81 := filepath.Join("..", "..", "testscenarios", "self-tests", "st81-deployment-scale-up-headroom")
	a81, err := AnalyzeScenario(st81)
	if err != nil {
		t.Fatalf("AnalyzeScenario(st81): %v", err)
	}
	if math.Abs(a81.TestLengthSec-10.0) > 1e-6 {
		t.Fatalf("expected st81 TestLengthSec=10.0, got %v", a81.TestLengthSec)
	}
	if len(a81.DeploymentUpdateEvents) != 1 {
		t.Fatalf("expected 1 DeploymentUpdateEvent, got %d", len(a81.DeploymentUpdateEvents))
	}
	if len(a81.UnadmittedWFs) == 0 || a81.UnadmittedWFs[0].PeakReplicas == nil || *a81.UnadmittedWFs[0].PeakReplicas != 6 {
		t.Fatalf("expected PeakReplicas=6 on st81")
	}
	md81, err := GenerateReadmeForScenario(st81)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"peak 6 after `ScaleUp`", "`Deployment` `Update` event(s) (1 `ScaleUp`)"} {
		if !strings.Contains(md81, want) {
			t.Errorf("st81 README missing %q", want)
		}
	}
	if strings.Contains(md81, "--speedup 0.008") {
		t.Errorf("st81 README should not contain --speedup 0.008")
	}

	// Empty unadmitted workloads -> n/a quantiles and no gang size min=0.
	emptyDir := filepath.Join(t.TempDir(), "empty-wfs")
	if err := os.MkdirAll(emptyDir, 0o755); err != nil {
		t.Fatal(err)
	}
	writeJSONL(t, filepath.Join(emptyDir, "infra.json"), []map[string]any{
		{"timestamp": "2026-08-01T00:00:00Z", "eventType": "New", "payload": makeTestNode("n-0", "4", "16Gi", "110", nil, nil)},
	})
	writeJSONL(t, filepath.Join(emptyDir, "workflows.json"), nil)
	writeJSONL(t, filepath.Join(emptyDir, "execution-time.json"), nil)
	mdEmpty, err := GenerateReadmeForScenario(emptyDir)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(mdEmpty, "| **Execution Duration Quantiles** | n/a |") {
		t.Errorf("expected n/a duration quantiles for empty workloads")
	}
	if strings.Contains(mdEmpty, "gang size min=0") {
		t.Errorf("empty workloads must not emit gang size min=0")
	}
}

func TestHistogramRenderersEdgeCases(t *testing.T) {
	if got := RenderDurationHistogram("Empty", nil, nil, 32); got != "=== Empty (count=0) ===\n  (no workloads)" {
		t.Errorf("unexpected empty duration histogram: %q", got)
	}
	durH := RenderDurationHistogram("Long", []float64{30, 8000}, nil, 32)
	if !strings.Contains(durH, ">= 2h  (7200s+)") || !strings.Contains(durH, "count=2") {
		t.Errorf("expected >= 2h bin when 8000s present:\n%s", durH)
	}
	if got := RenderTimelineArrivalHistogram(nil, 100, 12, 32); got != "  (no unadmitted workload arrivals)" {
		t.Errorf("unexpected empty timeline histogram: %q", got)
	}
	if got := RenderTimelineArrivalHistogram([]float64{0, 0}, 0, 12, 32); !strings.Contains(got, "arrive simultaneously at t = 0.0s.") {
		t.Errorf("unexpected simultaneous burst message: %q", got)
	}
	hrH := RenderTimelineArrivalHistogram([]float64{0, 3600, 7200}, 7200, 12, 32)
	if !strings.Contains(hrH, "0.00h -  0.17h") {
		t.Errorf("expected hour-formatted bucket labels for >= 3600s span:\n%s", hrH)
	}
}

func TestTypedInfraLegacyFieldsRawQuantitiesAndPodMetadata(t *testing.T) {
	t0 := "2026-08-01T00:00:00Z"
	tHalf := "2026-08-01T00:00:00.5Z"
	tDel := "2026-08-01T00:00:20Z"
	scDir := filepath.Join(t.TempDir(), "typed-infra-edge")
	if err := os.MkdirAll(scDir, 0o755); err != nil {
		t.Fatal(err)
	}
	n0 := makeTestNode("n-0", "16", "6144Gi", "110", nil, map[string]string{"pool": "a"})
	writeJSONL(t, filepath.Join(scDir, "infra.json"), []map[string]any{
		{"timestamp": t0, "eventType": "New", "payload": n0},
		// Initial-window Update merges labels while preserving capacity/allocatable.
		{"timestamp": tHalf, "eventType": "Update", "payload": map[string]any{
			"apiVersion": "v1", "kind": "Node",
			"metadata": map[string]any{"name": "n-0", "labels": map[string]any{"extra": "yes"}},
		}},
		// Legacy Cohort spec.parent and decimal weight "0.5" (must not canonicalize to "500m").
		{"timestamp": t0, "eventType": "New", "payload": map[string]any{
			"apiVersion": "kueue.x-k8s.io/v1beta1", "kind": "Cohort",
			"metadata": map[string]any{"name": "cohort-child"},
			"spec": map[string]any{
				"parent":      "cohort-root",
				"fairSharing": map[string]any{"weight": "0.5"},
			},
		}},
		// Legacy ClusterQueue spec.cohort, scalar borrowWithinCohort, "0Gi" lendingLimit, and omitted nominalQuota.
		{"timestamp": t0, "eventType": "New", "payload": map[string]any{
			"apiVersion": "kueue.x-k8s.io/v1beta1", "kind": "ClusterQueue",
			"metadata": map[string]any{"name": "cq-legacy"},
			"spec": map[string]any{
				"cohort":      "cohort-child",
				"fairSharing": map[string]any{"weight": "1.2"},
				"preemption": map[string]any{
					"withinClusterQueue":  "LowerPriority",
					"reclaimWithinCohort": "Any",
					"borrowWithinCohort":  "LowerPriority",
				},
				"resourceGroups": []any{map[string]any{
					"flavors": []any{map[string]any{
						"name": "f1",
						"resources": []any{
							map[string]any{"name": "memory", "nominalQuota": "6144Gi", "lendingLimit": "0Gi"},
							map[string]any{"name": "cpu"},
						},
					}},
				}},
			},
		}},
		// Pod record with both metadata and top-level name/namespace: metadata wins.
		{"timestamp": t0, "eventType": "New", "payload": map[string]any{
			"apiVersion": "v1", "kind": "Pod",
			"name": "top-name", "namespace": "top-ns",
			"metadata":        map[string]any{"name": "meta-name", "namespace": "meta-ns"},
			"placement":       "n-0",
			"schedulingTime":  t0,
			"resourceRequest": map[string]any{"cpu": "2", "memory": "4Gi"},
		}},
		{"timestamp": tDel, "eventType": "Deleted", "payload": map[string]any{
			"apiVersion": "v1", "kind": "Pod",
			"name": "top-name", "namespace": "top-ns",
			"metadata": map[string]any{"name": "meta-name", "namespace": "meta-ns"},
		}},
	})
	writeJSONL(t, filepath.Join(scDir, "workflows.json"), nil)
	writeJSONL(t, filepath.Join(scDir, "execution-time.json"), nil)

	a, err := AnalyzeScenario(scDir)
	if err != nil {
		t.Fatalf("AnalyzeScenario: %v", err)
	}
	if got := a.NodesByName["n-0"].Labels["extra"]; got != "yes" {
		t.Errorf("node update failed to merge label extra: %v", a.NodesByName["n-0"].Labels)
	}
	if a.InitNSCounts["meta-ns"] != 1 || a.InitNSCounts["top-ns"] != 0 {
		t.Errorf("expected metadata.namespace to take precedence over top-level namespace, got %v", a.InitNSCounts)
	}
	if len(a.InitPodLifetimes) != 1 || math.Abs(a.InitPodLifetimes[0]-20.0) > 1e-6 {
		t.Errorf("expected Deleted event to match metadata.name/namespace pod with 20s lifetime, got %v", a.InitPodLifetimes)
	}

	md, err := GenerateReadmeForScenario(scDir)
	if err != nil {
		t.Fatalf("GenerateReadmeForScenario: %v", err)
	}
	for _, want := range []string{
		"| `cohort-child` | Yes | `cohort-root` | `0.5` | **1** (`cq-legacy`) |",
		"| `cq-legacy` | `cohort-child` | `BestEffortFIFO` | `1.2` | `f1` |",
		"lend: `memory=0Gi`",
		"`LowerPriority` / `Any` / `LowerPriority`",
		"`6144Gi`",
	} {
		if !strings.Contains(md, want) {
			t.Errorf("README missing expected %q", want)
		}
	}
	rg := extractRGTotalsWithRaw(a.CQsByName["cq-legacy"].Spec.ResourceGroups, a.rawCQs["cq-legacy"].resourceGroups)
	if _, hasCPU := rg.NomTotals["cpu"]; hasCPU {
		t.Errorf("omitted nominalQuota for cpu should not be added to NomTotals: %v", rg.NomTotals)
	}
	for _, unwanted := range []string{"`500m`", "`1200m`", "`memory=0`", "`6Ti`", "| Nominal `cpu` |", "daemonEndpoints:", "nodeInfo:"} {
		if strings.Contains(md, unwanted) {
			t.Errorf("README contains unwanted canonicalized/synthesized token %q", unwanted)
		}
	}
}
