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
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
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

func TestDecodeNodePreservesCapacityAllocatableAndTaints(t *testing.T) {
	t0 := "2026-08-01T00:00:00Z"
	scDir := filepath.Join(t.TempDir(), "node-decode-fallback")
	if err := os.MkdirAll(scDir, 0o755); err != nil {
		t.Fatal(err)
	}

	// Node with non-string scalar label/annotation AND malformed condition timestamp
	// (forces fallback path) while carrying capacity, allocatable, and taints.
	taintedNode := map[string]any{
		"apiVersion": "v1",
		"kind":       "Node",
		"metadata": map[string]any{
			"name": "gpu-node-0",
			"labels": map[string]any{
				"kubernetes.io/hostname": "gpu-node-0",
				"tier":                   1,
				"type":                   "kwok",
			},
			"annotations": map[string]any{
				"revision": 7,
			},
		},
		"spec": map[string]any{
			"taints": []any{
				map[string]any{"key": "nvidia.com/gpu", "value": "present", "effect": "NoSchedule"},
			},
		},
		"status": map[string]any{
			"capacity": map[string]any{
				"cpu":            "16",
				"memory":         "64Gi",
				"pods":           "110",
				"nvidia.com/gpu": 4,
			},
			"allocatable": map[string]any{
				"cpu":            "15",
				"memory":         "60Gi",
				"pods":           "110",
				"nvidia.com/gpu": "4",
			},
			"conditions": []any{
				map[string]any{
					"type":              "Ready",
					"status":            "True",
					"lastHeartbeatTime": "not-a-timestamp",
				},
			},
		},
	}

	// Sibling node with non-string scalar label (hits pre-normalization fast path)
	// and identical resources but no taints -> must form a distinct node group.
	untaintedNode := map[string]any{
		"apiVersion": "v1",
		"kind":       "Node",
		"metadata": map[string]any{
			"name": "gpu-node-1",
			"labels": map[string]any{
				"kubernetes.io/hostname": "gpu-node-1",
				"tier":                   1,
				"type":                   "kwok",
			},
		},
		"status": map[string]any{
			"capacity": map[string]any{
				"cpu":            "16",
				"memory":         "64Gi",
				"pods":           "110",
				"nvidia.com/gpu": "4",
			},
			"allocatable": map[string]any{
				"cpu":            "15",
				"memory":         "60Gi",
				"pods":           "110",
				"nvidia.com/gpu": "4",
			},
		},
	}

	// Verify decodeNode does not mutate the caller's unstructured map in place.
	rawU := &unstructured.Unstructured{Object: schema.DeepCopyMap(taintedNode)}
	directNode := decodeNode(rawU)
	if directNode.Labels["tier"] != "1" || directNode.Annotations["revision"] != "7" {
		t.Fatalf("expected scalar label/annotation normalization, got labels=%v annotations=%v", directNode.Labels, directNode.Annotations)
	}
	if _, stillInt := rawU.Object["metadata"].(map[string]any)["labels"].(map[string]any)["tier"].(int); !stillInt {
		t.Fatalf("decodeNode mutated caller metadata.labels in place: %#v", rawU.Object["metadata"])
	}

	writeJSONL(t, filepath.Join(scDir, "infra.json"), []map[string]any{
		{"timestamp": t0, "eventType": "New", "payload": taintedNode},
		{"timestamp": t0, "eventType": "New", "payload": untaintedNode},
	})
	writeJSONL(t, filepath.Join(scDir, "workflows.json"), nil)
	writeJSONL(t, filepath.Join(scDir, "execution-time.json"), nil)

	a, err := AnalyzeScenario(scDir)
	if err != nil {
		t.Fatalf("AnalyzeScenario: %v", err)
	}
	n0 := a.NodesByName["gpu-node-0"]
	if n0 == nil {
		t.Fatalf("expected gpu-node-0 in NodesByName")
	}
	if n0.Labels["tier"] != "1" || n0.Annotations["revision"] != "7" {
		t.Errorf("expected normalized label/annotation on gpu-node-0, got labels=%v annotations=%v", n0.Labels, n0.Annotations)
	}
	if got := n0.Status.Capacity.Cpu().Value(); got != 16 {
		t.Errorf("gpu-node-0 Capacity CPU = %d, want 16", got)
	}
	if got := n0.Status.Allocatable.Cpu().Value(); got != 15 {
		t.Errorf("gpu-node-0 Allocatable CPU = %d, want 15", got)
	}
	if got := n0.Status.Capacity[corev1.ResourceName("nvidia.com/gpu")]; got.Value() != 4 {
		t.Errorf("gpu-node-0 Capacity GPU = %s, want 4", got.String())
	}
	if len(n0.Spec.Taints) != 1 || n0.Spec.Taints[0].Key != "nvidia.com/gpu" || n0.Spec.Taints[0].Value != "present" || n0.Spec.Taints[0].Effect != corev1.TaintEffectNoSchedule {
		t.Errorf("gpu-node-0 Spec.Taints not preserved: %#v", n0.Spec.Taints)
	}
	if n1 := a.NodesByName["gpu-node-1"]; n1 == nil || n1.Labels["tier"] != "1" {
		t.Errorf("gpu-node-1 failed scalar label normalization: %#v", n1)
	}

	if math.Abs(a.ClusterCap["cpu"]-32.0) > 1e-6 || math.Abs(a.ClusterCap["memory"]-128.0) > 1e-6 || math.Abs(a.ClusterCap["nvidia.com/gpu"]-8.0) > 1e-6 {
		t.Errorf("unexpected ClusterCap: %v", a.ClusterCap)
	}
	if math.Abs(a.ClusterAlloc["cpu"]-30.0) > 1e-6 || math.Abs(a.ClusterAlloc["memory"]-120.0) > 1e-6 || math.Abs(a.ClusterAlloc["nvidia.com/gpu"]-8.0) > 1e-6 {
		t.Errorf("unexpected ClusterAlloc: %v", a.ClusterAlloc)
	}
	if len(a.NodeGroups) != 2 {
		t.Errorf("expected 2 distinct NodeGroups (tainted vs untainted), got %d", len(a.NodeGroups))
	}

	md, err := GenerateReadmeForScenario(scDir)
	if err != nil {
		t.Fatalf("GenerateReadmeForScenario: %v", err)
	}
	for _, want := range []string{
		"**2 nodes** · `32 cores` · `128 GiB` · `8` `nvidia.com/gpu` (2 distinct node groups)",
		"| `cpu` | **32 cores** | **30 cores** | 16 cores |",
		"| `nvidia.com/gpu` | **8** | **8** | 4 |",
	} {
		if !strings.Contains(md, want) {
			t.Errorf("README missing expected %q", want)
		}
	}
}

func TestDecodeTypedInfraNormalizationAndFallbackPreservation(t *testing.T) {
	t0 := "2026-08-01T00:00:00Z"
	t1 := "2026-08-01T00:00:10Z"
	scDir := filepath.Join(t.TempDir(), "typed-infra-normalization")
	if err := os.MkdirAll(scDir, 0o755); err != nil {
		t.Fatal(err)
	}

	n0 := makeTestNode("n-0", "32", "128Gi", "110", nil, map[string]string{"rack": "r1"})
	job := makeTestJob("j-high", "team-a", "lq-main", "4", "8Gi", map[string]any{
		"kueue-optimizer.gke.io/pod-execution-time-seconds": "600",
	})
	job["metadata"].(map[string]any)["labels"].(map[string]any)["kueue.x-k8s.io/priority-class"] = "high-wpc"

	writeJSONL(t, filepath.Join(scDir, "infra.json"), []map[string]any{
		{"timestamp": t0, "eventType": "New", "payload": n0},
		{"timestamp": t0, "eventType": "New", "payload": map[string]any{
			"apiVersion": "kueue.x-k8s.io/v1beta2",
			"kind":       "Topology",
			"metadata":   map[string]any{"name": "topo-main", "labels": map[string]any{"scope": 1}},
			"spec": map[string]any{
				"levels": []any{
					map[string]any{"nodeLabel": "rack"},
					map[string]any{"nodeLabel": "kubernetes.io/hostname"},
				},
			},
		}},
		{"timestamp": t0, "eventType": "New", "payload": map[string]any{
			"apiVersion": "kueue.x-k8s.io/v1beta2",
			"kind":       "ResourceFlavor",
			"metadata":   map[string]any{"name": "rf-main", "labels": map[string]any{"pool": 1}},
			"spec": map[string]any{
				"topologyName": "topo-main",
				"nodeLabels":   map[string]any{"gpu-gen": 4},
			},
		}},
		{"timestamp": t0, "eventType": "New", "payload": map[string]any{
			"apiVersion":  "kueue.x-k8s.io/v1beta2",
			"kind":        "WorkloadPriorityClass",
			"metadata":    map[string]any{"name": "high-wpc", "labels": map[string]any{"rank": 1}},
			"value":       "100",
			"description": "High WPC",
		}},
		{"timestamp": t0, "eventType": "New", "payload": map[string]any{
			"apiVersion":    "scheduling.k8s.io/v1",
			"kind":          "PriorityClass",
			"metadata":      map[string]any{"name": "high-k8s-pc", "labels": map[string]any{"rank": 2}},
			"value":         "200",
			"globalDefault": true,
			"description":   "High K8s PC",
		}},
		{"timestamp": t0, "eventType": "New", "payload": map[string]any{
			"apiVersion": "kueue.x-k8s.io/v1beta2",
			"kind":       "Cohort",
			"metadata":   map[string]any{"name": "cohort-main", "labels": map[string]any{"tier": 1}},
			"spec": map[string]any{
				"fairSharing": map[string]any{"weight": ""},
				"resourceGroups": []any{map[string]any{
					"coveredResources": []any{"cpu"},
					"flavors": []any{map[string]any{
						"name": "rf-main",
						"resources": []any{
							map[string]any{"name": "cpu", "nominalQuota": "16", "borrowingLimit": "", "lendingLimit": ""},
						},
					}},
				}},
			},
		}},
		{"timestamp": t0, "eventType": "New", "payload": map[string]any{
			"apiVersion": "kueue.x-k8s.io/v1beta2",
			"kind":       "ClusterQueue",
			"metadata":   map[string]any{"name": "cq-blank-limits", "labels": map[string]any{"tier": 2}},
			"spec": map[string]any{
				"cohortName":  "cohort-main",
				"fairSharing": map[string]any{"weight": ""},
				"resourceGroups": []any{map[string]any{
					"coveredResources": []any{"cpu", "memory"},
					"flavors": []any{map[string]any{
						"name": "rf-main",
						"resources": []any{
							map[string]any{"name": "cpu", "nominalQuota": "32", "borrowingLimit": "", "lendingLimit": ""},
							map[string]any{"name": "memory", "nominalQuota": "128Gi", "borrowingLimit": "64Gi", "lendingLimit": ""},
						},
					}},
				}},
			},
		}},
		{"timestamp": t0, "eventType": "New", "payload": map[string]any{
			"apiVersion": "kueue.x-k8s.io/v1beta2",
			"kind":       "LocalQueue",
			"metadata":   map[string]any{"name": "lq-main", "namespace": "team-a", "labels": map[string]any{"team": 1}},
			"spec": map[string]any{
				"clusterQueue": "cq-blank-limits",
				"fairSharing":  map[string]any{"weight": ""},
			},
		}},
	})
	writeJSONL(t, filepath.Join(scDir, "workflows.json"), []map[string]any{
		{
			"timestamp": t1, "eventType": "New", "workloadState": "NotAdmitted",
			"payload": map[string]any{
				"objectKind": "Job", "name": "j-high", "namespace": "team-a", "localQueueName": "lq-main",
				"object": job,
			},
		},
	})
	writeJSONL(t, filepath.Join(scDir, "execution-time.json"), nil)

	a, err := AnalyzeScenario(scDir)
	if err != nil {
		t.Fatalf("AnalyzeScenario: %v", err)
	}
	cq := a.CQsByName["cq-blank-limits"]
	if cq == nil || cq.Name != "cq-blank-limits" || cq.Spec.CohortName != "cohort-main" || cq.Labels["tier"] != "2" {
		t.Fatalf("ClusterQueue decode failed: %#v", cq)
	}
	if len(cq.Spec.ResourceGroups) != 1 || len(cq.Spec.ResourceGroups[0].Flavors) != 1 || len(cq.Spec.ResourceGroups[0].Flavors[0].Resources) != 2 {
		t.Fatalf("ClusterQueue resourceGroups wiped: %#v", cq.Spec.ResourceGroups)
	}
	if cq.Spec.ResourceGroups[0].Flavors[0].Resources[0].BorrowingLimit != nil {
		t.Errorf("expected blank borrowingLimit stripped to nil, got %v", cq.Spec.ResourceGroups[0].Flavors[0].Resources[0].BorrowingLimit)
	}
	if bl := cq.Spec.ResourceGroups[0].Flavors[0].Resources[1].BorrowingLimit; bl == nil || bl.String() != "64Gi" {
		t.Errorf("expected memory borrowingLimit=64Gi preserved, got %v", bl)
	}

	wpc := a.WPCByName["high-wpc"]
	if wpc == nil || wpc.Name != "high-wpc" || wpc.Value != 100 || wpc.Labels["rank"] != "1" {
		t.Fatalf("WorkloadPriorityClass decode failed: %#v", wpc)
	}
	k8sPC := a.K8sPCByName["high-k8s-pc"]
	if k8sPC == nil || k8sPC.Name != "high-k8s-pc" || k8sPC.Value != 200 || !k8sPC.GlobalDefault {
		t.Fatalf("PriorityClass decode failed: %#v", k8sPC)
	}
	if len(a.UnadmittedWFs) != 1 || a.UnadmittedWFs[0].PriorityValue != 100 {
		t.Fatalf("expected workflow PriorityValue=100 from stringified WPC value, got %#v", a.UnadmittedWFs)
	}

	md, err := GenerateReadmeForScenario(scDir)
	if err != nil {
		t.Fatalf("GenerateReadmeForScenario: %v", err)
	}
	for _, want := range []string{
		"| **Kueue Objects** | **1** `ResourceFlavor`(s) · **1** `Cohort`(s) · **1** `ClusterQueue`(s) · **1** `LocalQueue`(s) · **1** `WorkloadPriorityClass`(es) · **1** `PriorityClass`(es) |",
		"| `rf-main` | `topo-main` | `gpu-gen=4` | none |",
		"| `high-wpc` | **`100`** | `kueue.x-k8s.io/v1beta2` | High WPC |",
		"| `high-k8s-pc` | **`200`** | `scheduling.k8s.io/v1` | High K8s PC (`globalDefault: true`) |",
		"| `cohort-main` | Yes | *(root)* | `1 (default)` | **1** (`cq-blank-limits`) | `cpu`: 16 cores |",
		"| `cq-blank-limits` | `cohort-main` | `BestEffortFIFO` | `1` | `rf-main` | **32 cores** | **128 GiB** | borrow: `memory=64Gi` | `Never` / `Never` / `Never` |",
		"| `team-a` | `lq-main` | `cq-blank-limits` | Yes | `cohort-main` | **1** |",
	} {
		if !strings.Contains(md, want) {
			t.Errorf("README missing expected %q\n---\n%s", want, md)
		}
	}

	// Verify hard-fallback preservation when an unexpected sibling field (malformed
	// metadata.creationTimestamp) still forces FromUnstructured to fail on each type.
	badTS := "not-a-timestamp"

	cqBad := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "kueue.x-k8s.io/v1beta2",
		"kind":       "ClusterQueue",
		"metadata": map[string]any{
			"name":              "cq-bad-ts",
			"creationTimestamp": badTS,
			"labels":            map[string]any{"env": 1},
			"annotations":       map[string]any{"rev": 2},
		},
		"spec": map[string]any{
			"cohortName":       "cohort-x",
			"queueingStrategy": "StrictFIFO",
			"resourceGroups": []any{map[string]any{
				"coveredResources": []any{"cpu"},
				"flavors": []any{map[string]any{
					"name": "f-x",
					"resources": []any{
						map[string]any{"name": "cpu", "nominalQuota": "8", "borrowingLimit": ""},
					},
				}},
			}},
		},
	}}
	gotCQ := decodeTypedOrEmpty[kueuev1beta2.ClusterQueue](cqBad)
	if gotCQ.Name != "cq-bad-ts" || gotCQ.Labels["env"] != "1" || gotCQ.Annotations["rev"] != "2" || gotCQ.Spec.CohortName != "cohort-x" || gotCQ.Spec.QueueingStrategy != kueuev1beta2.StrictFIFO {
		t.Fatalf("ClusterQueue hard fallback lost metadata/spec: %#v", gotCQ)
	}
	if len(gotCQ.Spec.ResourceGroups) != 1 || gotCQ.Spec.ResourceGroups[0].Flavors[0].Resources[0].NominalQuota.Value() != 8 {
		t.Fatalf("ClusterQueue hard fallback lost resourceGroups: %#v", gotCQ.Spec.ResourceGroups)
	}
	// Ensure caller input was not mutated in place.
	if got := cqBad.Object["spec"].(map[string]any)["resourceGroups"].([]any)[0].(map[string]any)["flavors"].([]any)[0].(map[string]any)["resources"].([]any)[0].(map[string]any)["borrowingLimit"]; got != "" {
		t.Errorf("decodeTypedOrEmpty mutated caller borrowingLimit: %#v", got)
	}

	chBad := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "kueue.x-k8s.io/v1beta2",
		"kind":       "Cohort",
		"metadata":   map[string]any{"name": "ch-bad-ts", "creationTimestamp": badTS, "labels": map[string]any{"tier": 3}},
		"spec": map[string]any{
			"parentName":  "root-cohort",
			"fairSharing": map[string]any{"weight": "2"},
			"resourceGroups": []any{map[string]any{
				"flavors": []any{map[string]any{
					"name":      "f-x",
					"resources": []any{map[string]any{"name": "cpu", "nominalQuota": "4"}},
				}},
			}},
		},
	}}
	gotCH := decodeTypedOrEmpty[kueuev1beta2.Cohort](chBad)
	if gotCH.Name != "ch-bad-ts" || gotCH.Labels["tier"] != "3" || gotCH.Spec.ParentName != "root-cohort" || len(gotCH.Spec.ResourceGroups) != 1 {
		t.Fatalf("Cohort hard fallback lost fields: %#v", gotCH)
	}

	wpcBad := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion":  "kueue.x-k8s.io/v1beta2",
		"kind":        "WorkloadPriorityClass",
		"metadata":    map[string]any{"name": "wpc-bad-ts", "creationTimestamp": badTS},
		"value":       "75",
		"description": "Fallback WPC",
	}}
	gotWPC := decodeTypedOrEmpty[kueuev1beta2.WorkloadPriorityClass](wpcBad)
	if gotWPC.Name != "wpc-bad-ts" || gotWPC.Value != 75 || gotWPC.Description != "Fallback WPC" || gotWPC.APIVersion != "kueue.x-k8s.io/v1beta2" {
		t.Fatalf("WorkloadPriorityClass hard fallback lost fields: %#v", gotWPC)
	}

	pcBad := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion":    "scheduling.k8s.io/v1",
		"kind":          "PriorityClass",
		"metadata":      map[string]any{"name": "pc-bad-ts", "creationTimestamp": badTS},
		"value":         "150",
		"globalDefault": true,
		"description":   "Fallback PC",
	}}
	gotPC := decodeTypedOrEmpty[schedulingv1.PriorityClass](pcBad)
	if gotPC.Name != "pc-bad-ts" || gotPC.Value != 150 || !gotPC.GlobalDefault || gotPC.Description != "Fallback PC" {
		t.Fatalf("PriorityClass hard fallback lost fields: %#v", gotPC)
	}

	lqBad := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "kueue.x-k8s.io/v1beta2",
		"kind":       "LocalQueue",
		"metadata":   map[string]any{"name": "lq-bad-ts", "namespace": "ns-a", "creationTimestamp": badTS},
		"spec":       map[string]any{"clusterQueue": "cq-bad-ts"},
	}}
	gotLQ := decodeTypedOrEmpty[kueuev1beta2.LocalQueue](lqBad)
	if gotLQ.Name != "lq-bad-ts" || gotLQ.Namespace != "ns-a" || gotLQ.Spec.ClusterQueue != "cq-bad-ts" {
		t.Fatalf("LocalQueue hard fallback lost fields: %#v", gotLQ)
	}

	rfBad := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "kueue.x-k8s.io/v1beta2",
		"kind":       "ResourceFlavor",
		"metadata":   map[string]any{"name": "rf-bad-ts", "creationTimestamp": badTS},
		"spec": map[string]any{
			"topologyName": "topo-bad-ts",
			"nodeLabels":   map[string]any{"accel": "tpu", "gen": 5},
			"nodeTaints":   []any{map[string]any{"key": "tpu", "effect": "NoSchedule"}},
		},
	}}
	gotRF := decodeTypedOrEmpty[kueuev1beta2.ResourceFlavor](rfBad)
	if gotRF.Name != "rf-bad-ts" || gotRF.Spec.TopologyName == nil || *gotRF.Spec.TopologyName != "topo-bad-ts" || gotRF.Spec.NodeLabels["gen"] != "5" || len(gotRF.Spec.NodeTaints) != 1 {
		t.Fatalf("ResourceFlavor hard fallback lost fields: %#v", gotRF)
	}

	topoBad := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "kueue.x-k8s.io/v1beta2",
		"kind":       "Topology",
		"metadata":   map[string]any{"name": "topo-bad-ts", "creationTimestamp": badTS},
		"spec": map[string]any{
			"levels": []any{
				map[string]any{"nodeLabel": "rack"},
				map[string]any{"nodeLabel": "kubernetes.io/hostname"},
			},
		},
	}}
	gotTopo := decodeTypedOrEmpty[kueuev1beta2.Topology](topoBad)
	if gotTopo.Name != "topo-bad-ts" || len(gotTopo.Spec.Levels) != 2 || gotTopo.Spec.Levels[0].NodeLabel != "rack" {
		t.Fatalf("Topology hard fallback lost fields: %#v", gotTopo)
	}
}

func TestMergeNodeUpdateStringMapsPreservesExistingKeys(t *testing.T) {
	existing := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "Node",
		"metadata": map[string]any{
			"name":        "n-str-maps",
			"labels":      map[string]string{"pool": "gpu", "zone": "us-central1-a"},
			"annotations": map[string]string{"keep-ann": "v1"},
		},
		"spec":   map[string]string{"providerID": "gce://proj/zone/n-str-maps"},
		"status": map[string]string{"phase": "Running"},
	}}
	update := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "Node",
		"metadata": map[string]any{
			"name":        "n-str-maps",
			"labels":      map[string]string{"extra": "yes", "pool": "gpu-v2"},
			"annotations": map[string]string{"added-ann": "v2"},
		},
		"spec": map[string]any{"unschedulable": true},
		"status": map[string]any{
			"capacity": map[string]string{"cpu": "16", "memory": "64Gi"},
		},
	}}

	merged := mergeNodeUpdate(existing, update)
	node := decodeNode(merged)
	if node.Name != "n-str-maps" {
		t.Fatalf("unexpected merged node name: %q", node.Name)
	}
	if node.Labels["zone"] != "us-central1-a" || node.Labels["pool"] != "gpu-v2" || node.Labels["extra"] != "yes" {
		t.Errorf("merged node labels lost pre-existing or updated keys: %#v", node.Labels)
	}
	if node.Annotations["keep-ann"] != "v1" || node.Annotations["added-ann"] != "v2" {
		t.Errorf("merged node annotations lost pre-existing or updated keys: %#v", node.Annotations)
	}
	if node.Spec.ProviderID != "gce://proj/zone/n-str-maps" || !node.Spec.Unschedulable {
		t.Errorf("merged node spec lost pre-existing providerID or update: %#v", node.Spec)
	}
	if node.Status.Phase != corev1.NodeRunning || node.Status.Capacity.Cpu().Value() != 16 || node.Status.Capacity.Memory().String() != "64Gi" {
		t.Errorf("merged node status lost pre-existing phase or capacity: %#v", node.Status)
	}
	// Ensure existing input maps were not mutated in place.
	if origLabels := existing.Object["metadata"].(map[string]any)["labels"].(map[string]string); len(origLabels) != 2 || origLabels["pool"] != "gpu" {
		t.Errorf("mergeNodeUpdate mutated existing labels: %#v", origLabels)
	}
	if origSpec := existing.Object["spec"].(map[string]string); len(origSpec) != 1 || origSpec["providerID"] != "gce://proj/zone/n-str-maps" {
		t.Errorf("mergeNodeUpdate mutated existing spec: %#v", origSpec)
	}
	if origStatus := existing.Object["status"].(map[string]string); len(origStatus) != 1 || origStatus["phase"] != "Running" {
		t.Errorf("mergeNodeUpdate mutated existing status: %#v", origStatus)
	}
}

func TestDecodeClusterQueueStringMapPreemptionAndResourceGroupsFallback(t *testing.T) {
	// map[string]string spec.preemption with legacy scalar borrowWithinCohort.
	cqStrPre := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "kueue.x-k8s.io/v1beta1",
		"kind":       "ClusterQueue",
		"metadata":   map[string]any{"name": "cq-pre-strmap"},
		"spec": map[string]any{
			"cohortName": "cohort-a",
			"preemption": map[string]string{
				"withinClusterQueue":  "LowerPriority",
				"reclaimWithinCohort": "Any",
				"borrowWithinCohort":  "LowerPriority",
			},
			"resourceGroups": []any{map[string]any{
				"coveredResources": []any{"cpu"},
				"flavors": []any{map[string]any{
					"name":      "rf-1",
					"resources": []any{map[string]any{"name": "cpu", "nominalQuota": "32"}},
				}},
			}},
		},
	}}
	gotCQ, gotMeta := decodeClusterQueue(cqStrPre)
	if gotMeta.legacyBWC != "LowerPriority" {
		t.Errorf("legacyBWC = %q, want LowerPriority", gotMeta.legacyBWC)
	}
	if gotCQ.Name != "cq-pre-strmap" || gotCQ.Spec.CohortName != "cohort-a" {
		t.Fatalf("ClusterQueue basic fields lost: %#v", gotCQ)
	}
	if gotCQ.Spec.Preemption == nil ||
		gotCQ.Spec.Preemption.WithinClusterQueue != kueuev1beta2.PreemptionPolicyLowerPriority ||
		gotCQ.Spec.Preemption.ReclaimWithinCohort != kueuev1beta2.PreemptionPolicyAny ||
		gotCQ.Spec.Preemption.BorrowWithinCohort != nil {
		t.Errorf("ClusterQueue preemption not preserved after stripping legacy scalar: %#v", gotCQ.Spec.Preemption)
	}
	if len(gotCQ.Spec.ResourceGroups) != 1 || gotCQ.Spec.ResourceGroups[0].Flavors[0].Resources[0].NominalQuota.Value() != 32 {
		t.Errorf("ClusterQueue resourceGroups lost: %#v", gotCQ.Spec.ResourceGroups)
	}
	// Ensure caller input map[string]string was not mutated.
	if origPre := cqStrPre.Object["spec"].(map[string]any)["preemption"].(map[string]string); origPre["borrowWithinCohort"] != "LowerPriority" {
		t.Errorf("decodeClusterQueue mutated caller preemption map: %#v", origPre)
	}

	// Cohort where decodeViaJSON fails (malformed spec.fairSharing: "bad") while spec.resourceGroups is valid.
	chBadFS := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "kueue.x-k8s.io/v1beta1",
		"kind":       "Cohort",
		"metadata":   map[string]any{"name": "cohort-bad-fs"},
		"spec": map[string]any{
			"parent":      "cohort-root",
			"fairSharing": "bad",
			"resourceGroups": []any{map[string]any{
				"coveredResources": []any{"cpu", "memory"},
				"flavors": []any{map[string]any{
					"name": "rf-1",
					"resources": []any{
						map[string]any{"name": "cpu", "nominalQuota": "16", "borrowingLimit": "8", "lendingLimit": "0"},
						map[string]any{"name": "memory", "nominalQuota": "64Gi", "lendingLimit": "0Gi"},
					},
				}},
			}},
		},
	}}
	if _, err := decodeViaJSON[rawCohortEnvelope](chBadFS); err == nil {
		t.Fatalf("expected rawCohortEnvelope decodeViaJSON to fail on malformed spec.fairSharing")
	}
	gotCH, chMeta := decodeCohort(chBadFS)
	if gotCH.APIVersion != "kueue.x-k8s.io/v1beta1" || gotCH.Kind != "Cohort" || gotCH.Name != "cohort-bad-fs" || gotCH.Spec.ParentName != "cohort-root" {
		t.Fatalf("Cohort fallback lost metadata/parent: %#v", gotCH)
	}
	if chMeta.legacyParent != "cohort-root" {
		t.Errorf("chMeta.legacyParent = %q, want cohort-root", chMeta.legacyParent)
	}
	if len(chMeta.resourceGroups) != 1 || len(chMeta.resourceGroups[0].Flavors) != 1 || len(chMeta.resourceGroups[0].Flavors[0].Resources) != 2 {
		t.Fatalf("Cohort fallback failed to populate meta.resourceGroups: %#v", chMeta.resourceGroups)
	}
	chRes := chMeta.resourceGroups[0].Flavors[0].Resources
	if chRes[0].NominalQuota.value() != "16" || chRes[0].BorrowingLimit.value() != "8" || chRes[0].LendingLimit.value() != "0" ||
		chRes[1].NominalQuota.value() != "64Gi" || chRes[1].LendingLimit.value() != "0Gi" {
		t.Errorf("unexpected Cohort fallback rawResourceGroups: %#v", chRes)
	}

	// ClusterQueue where decodeViaJSON fails (malformed spec.fairSharing: "bad") while spec.resourceGroups is valid.
	cqBadFS := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "kueue.x-k8s.io/v1beta1",
		"kind":       "ClusterQueue",
		"metadata":   map[string]any{"name": "cq-bad-fs"},
		"spec": map[string]any{
			"cohort":      "cohort-root",
			"fairSharing": "bad",
			"preemption": map[string]string{
				"borrowWithinCohort": "LowerPriority",
			},
			"resourceGroups": []any{map[string]any{
				"coveredResources": []any{"memory", "cpu"},
				"flavors": []any{map[string]any{
					"name": "rf-1",
					"resources": []any{
						map[string]any{"name": "memory", "nominalQuota": "6144Gi", "lendingLimit": "0Gi"},
						map[string]any{"name": "cpu"},
					},
				}},
			}},
		},
	}}
	if _, err := decodeViaJSON[rawClusterQueueEnvelope](cqBadFS); err == nil {
		t.Fatalf("expected rawClusterQueueEnvelope decodeViaJSON to fail on malformed spec.fairSharing")
	}
	gotCQ2, cqMeta2 := decodeClusterQueue(cqBadFS)
	if gotCQ2.APIVersion != "kueue.x-k8s.io/v1beta1" || gotCQ2.Kind != "ClusterQueue" || gotCQ2.Name != "cq-bad-fs" || gotCQ2.Spec.CohortName != "cohort-root" {
		t.Fatalf("ClusterQueue fallback lost metadata/cohort: %#v", gotCQ2)
	}
	if cqMeta2.legacyCohort != "cohort-root" || cqMeta2.legacyBWC != "LowerPriority" {
		t.Errorf("unexpected ClusterQueue fallback meta: %#v", cqMeta2)
	}
	if len(cqMeta2.resourceGroups) != 1 || len(cqMeta2.resourceGroups[0].Flavors) != 1 || len(cqMeta2.resourceGroups[0].Flavors[0].Resources) != 2 {
		t.Fatalf("ClusterQueue fallback failed to populate meta.resourceGroups: %#v", cqMeta2.resourceGroups)
	}
	cqRes := cqMeta2.resourceGroups[0].Flavors[0].Resources
	if cqRes[0].NominalQuota.value() != "6144Gi" || cqRes[0].LendingLimit.value() != "0Gi" || cqRes[1].NominalQuota != nil {
		t.Errorf("unexpected ClusterQueue fallback rawResourceGroups: %#v", cqRes)
	}

	// Per-entry fallback inside extractRawResourceGroups when json.Marshal fails on a sibling field.
	cqUnmarshableRG := &unstructured.Unstructured{Object: map[string]any{
		"spec": map[string]any{
			"resourceGroups": []any{map[string]any{
				"badSibling": math.NaN(),
				"flavors": []any{map[string]any{
					"resources": []any{
						map[string]any{"nominalQuota": "12", "borrowingLimit": "4"},
						map[string]any{"lendingLimit": "0Gi"},
					},
				}},
			}},
		},
	}}
	perEntryRGs := extractRawResourceGroups(cqUnmarshableRG)
	if len(perEntryRGs) != 1 || len(perEntryRGs[0].Flavors) != 1 || len(perEntryRGs[0].Flavors[0].Resources) != 2 {
		t.Fatalf("extractRawResourceGroups per-entry fallback failed: %#v", perEntryRGs)
	}
	if perEntryRGs[0].Flavors[0].Resources[0].NominalQuota.value() != "12" ||
		perEntryRGs[0].Flavors[0].Resources[0].BorrowingLimit.value() != "4" ||
		perEntryRGs[0].Flavors[0].Resources[1].NominalQuota != nil ||
		perEntryRGs[0].Flavors[0].Resources[1].LendingLimit.value() != "0Gi" {
		t.Errorf("unexpected per-entry fallback quotas: %#v", perEntryRGs[0].Flavors[0].Resources)
	}
}

func TestRawScalarUnmarshalJSONRejectsContainers(t *testing.T) {
	cases := []struct {
		name string
		raw  string
		want string
	}{
		{name: "empty object", raw: `{}`, want: ""},
		{name: "non-empty object", raw: `{"policy":"LowerPriority"}`, want: ""},
		{name: "array", raw: `["x"]`, want: ""},
		{name: "whitespace padded array", raw: `  [1, 2] `, want: ""},
		{name: "null", raw: `null`, want: ""},
		{name: "quoted decimal", raw: `"0.5"`, want: "0.5"},
		{name: "quoted quantity", raw: `"0Gi"`, want: "0Gi"},
		{name: "integer", raw: `42`, want: "42"},
		{name: "float", raw: `0.5`, want: "0.5"},
		{name: "bool", raw: `true`, want: "true"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var sc rawScalar = "preset"
			if err := json.Unmarshal([]byte(tc.raw), &sc); err != nil {
				t.Fatalf("json.Unmarshal(%s): %v", tc.raw, err)
			}
			if string(sc) != tc.want {
				t.Errorf("rawScalar.UnmarshalJSON(%s) = %q, want %q", tc.raw, string(sc), tc.want)
			}
		})
	}
}

func TestTier2PreemptionPolicyAndTier3Fallbacks(t *testing.T) {
	// Tier-3 decodeNode: malformed resource quantity inside status.capacity forces both
	// tier-1 FromUnstructured and tier-2 sanitizedSubsetForDecode to fail, exercising
	// decodeResourceListFromUnstructured and decodeTaintsFromUnstructured.
	nodeTier3 := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "Node",
		"metadata": map[string]any{
			"name":        "n-tier3",
			"labels":      map[string]any{"pool": "gpu", "tier": 2},
			"annotations": map[string]any{"rev": 9},
		},
		"spec": map[string]any{
			"unschedulable": true,
			"taints": []any{
				map[string]any{"key": "nvidia.com/gpu", "value": "present", "effect": "NoSchedule"},
			},
		},
		"status": map[string]any{
			"capacity": map[string]any{
				"cpu":            "16",
				"memory":         "64Gi",
				"nvidia.com/gpu": "4",
				"bad-res":        "not-a-quantity",
			},
			"allocatable": map[string]any{
				"cpu":            "15",
				"nvidia.com/gpu": "4",
				"bad-alloc":      "???",
			},
		},
	}}
	if _, err := schema.FromUnstructured[corev1.Node](sanitizedSubsetForDecode(normalizeMetadataForDecode(nodeTier3), true)); err == nil {
		t.Fatalf("expected tier-2 sanitizedSubsetForDecode(nodeTier3) to fail so tier-3 executes")
	}
	gotNode := decodeNode(nodeTier3)
	if gotNode.APIVersion != "v1" || gotNode.Kind != "Node" || gotNode.Name != "n-tier3" {
		t.Fatalf("tier-3 decodeNode lost TypeMeta/Name: %#v", gotNode)
	}
	if gotNode.Labels["pool"] != "gpu" || gotNode.Labels["tier"] != "2" || gotNode.Annotations["rev"] != "9" {
		t.Errorf("tier-3 decodeNode lost labels/annotations: labels=%v annotations=%v", gotNode.Labels, gotNode.Annotations)
	}
	if !gotNode.Spec.Unschedulable {
		t.Errorf("tier-3 decodeNode lost spec.unschedulable")
	}
	if len(gotNode.Spec.Taints) != 1 || gotNode.Spec.Taints[0].Key != "nvidia.com/gpu" || gotNode.Spec.Taints[0].Value != "present" || gotNode.Spec.Taints[0].Effect != corev1.TaintEffectNoSchedule {
		t.Errorf("tier-3 decodeNode lost spec.taints: %#v", gotNode.Spec.Taints)
	}
	if got := gotNode.Status.Capacity.Cpu().Value(); got != 16 {
		t.Errorf("tier-3 Capacity CPU = %d, want 16", got)
	}
	if got := gotNode.Status.Capacity[corev1.ResourceName("nvidia.com/gpu")]; got.Value() != 4 {
		t.Errorf("tier-3 Capacity GPU = %s, want 4", got.String())
	}
	if _, hasBad := gotNode.Status.Capacity[corev1.ResourceName("bad-res")]; hasBad {
		t.Errorf("tier-3 Capacity should skip malformed bad-res: %#v", gotNode.Status.Capacity)
	}
	if got := gotNode.Status.Allocatable.Cpu().Value(); got != 15 {
		t.Errorf("tier-3 Allocatable CPU = %d, want 15", got)
	}
	if _, hasBad := gotNode.Status.Allocatable[corev1.ResourceName("bad-alloc")]; hasBad {
		t.Errorf("tier-3 Allocatable should skip malformed bad-alloc: %#v", gotNode.Status.Allocatable)
	}

	// Tier-2 PriorityClass: preemptionPolicy must be preserved alongside bad metadata.creationTimestamp.
	pcTier2 := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion":       "scheduling.k8s.io/v1",
		"kind":             "PriorityClass",
		"metadata":         map[string]any{"name": "pc-preempt-never", "creationTimestamp": "not-a-timestamp"},
		"value":            "150",
		"globalDefault":    true,
		"preemptionPolicy": "Never",
		"description":      "No preemption",
	}}
	gotPC := decodeTypedOrEmpty[schedulingv1.PriorityClass](pcTier2)
	if gotPC.APIVersion != "scheduling.k8s.io/v1" || gotPC.Kind != "PriorityClass" || gotPC.Name != "pc-preempt-never" || gotPC.Value != 150 || !gotPC.GlobalDefault {
		t.Fatalf("tier-2 PriorityClass decode lost fields: %#v", gotPC)
	}
	if gotPC.PreemptionPolicy == nil || *gotPC.PreemptionPolicy != corev1.PreemptNever {
		t.Errorf("tier-2 PriorityClass lost preemptionPolicy: %#v", gotPC.PreemptionPolicy)
	}

	// Tier-3 decodeTypedOrEmpty: unparseable value/spec forces tier-3 fallback; TypeMeta and ObjectMeta must be preserved.
	wpcTier3 := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "kueue.x-k8s.io/v1beta2",
		"kind":       "WorkloadPriorityClass",
		"metadata": map[string]any{
			"name":        "wpc-tier3",
			"labels":      map[string]any{"team": "ml"},
			"annotations": map[string]any{"note": 1},
		},
		"value": "not-an-int",
	}}
	if _, err := schema.FromUnstructured[kueuev1beta2.WorkloadPriorityClass](sanitizedSubsetForDecode(wpcTier3, false)); err == nil {
		t.Fatalf("expected tier-2 sanitizedSubsetForDecode(wpcTier3) to fail so tier-3 executes")
	}
	gotWPC := decodeTypedOrEmpty[kueuev1beta2.WorkloadPriorityClass](wpcTier3)
	if gotWPC.APIVersion != "kueue.x-k8s.io/v1beta2" || gotWPC.Kind != "WorkloadPriorityClass" || gotWPC.Name != "wpc-tier3" || gotWPC.Labels["team"] != "ml" || gotWPC.Annotations["note"] != "1" {
		t.Fatalf("tier-3 WorkloadPriorityClass lost TypeMeta/ObjectMeta: %#v", gotWPC)
	}

	cqTier3 := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "kueue.x-k8s.io/v1beta2",
		"kind":       "ClusterQueue",
		"metadata": map[string]any{
			"name":        "cq-tier3",
			"labels":      map[string]any{"env": "prod"},
			"annotations": map[string]any{"rev": 3},
		},
		"spec": map[string]any{
			"fairSharing": "not-an-object",
		},
	}}
	if _, err := schema.FromUnstructured[kueuev1beta2.ClusterQueue](sanitizedSubsetForDecode(cqTier3, false)); err == nil {
		t.Fatalf("expected tier-2 sanitizedSubsetForDecode(cqTier3) to fail so tier-3 executes")
	}
	gotCQTier3 := decodeTypedOrEmpty[kueuev1beta2.ClusterQueue](cqTier3)
	if gotCQTier3.APIVersion != "kueue.x-k8s.io/v1beta2" || gotCQTier3.Kind != "ClusterQueue" || gotCQTier3.Name != "cq-tier3" || gotCQTier3.Labels["env"] != "prod" || gotCQTier3.Annotations["rev"] != "3" {
		t.Fatalf("tier-3 ClusterQueue lost TypeMeta/ObjectMeta: %#v", gotCQTier3)
	}
}
