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
	"bytes"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeJSONL(t *testing.T, path string, records []map[string]any) {
	t.Helper()
	var lines []string
	for _, r := range records {
		b, err := json.Marshal(r)
		if err != nil {
			t.Fatalf("marshal jsonl: %v", err)
		}
		lines = append(lines, string(b))
	}
	content := ""
	if len(lines) > 0 {
		content = strings.Join(lines, "\n") + "\n"
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func makeTestNode(name, cpu, memory, pods string, extraCap, extraLabels map[string]string) map[string]any {
	capMap := map[string]any{"cpu": cpu, "memory": memory, "pods": pods}
	allocMap := map[string]any{"cpu": cpu, "memory": memory, "pods": pods}
	for k, v := range extraCap {
		capMap[k] = v
		allocMap[k] = v
	}
	labels := map[string]any{"kubernetes.io/hostname": name, "type": "kwok"}
	for k, v := range extraLabels {
		labels[k] = v
	}
	return map[string]any{
		"apiVersion": "v1",
		"kind":       "Node",
		"metadata":   map[string]any{"name": name, "labels": labels},
		"status":     map[string]any{"capacity": capMap, "allocatable": allocMap},
	}
}

func makeTestJob(name, ns, lq, cpu, memory string, annotations map[string]any) map[string]any {
	labels := map[string]any{}
	if lq != "" {
		labels["kueue.x-k8s.io/queue-name"] = lq
	}
	meta := map[string]any{"name": name, "namespace": ns, "labels": labels}
	if annotations != nil {
		meta["annotations"] = annotations
	}
	return map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "Job",
		"metadata":   meta,
		"spec": map[string]any{
			"suspend":     true,
			"parallelism": 1,
			"template": map[string]any{
				"spec": map[string]any{
					"restartPolicy": "Never",
					"containers": []any{
						map[string]any{
							"name":      "c",
							"image":     "registry.k8s.io/pause:3.10",
							"resources": map[string]any{"requests": map[string]any{"cpu": cpu, "memory": memory}},
						},
					},
				},
			},
		},
	}
}

func TestAggregatedPodCountAndAggregateOnly(t *testing.T) {
	t0 := "2026-08-01T00:00:00Z"
	scDir := filepath.Join(t.TempDir(), "pr57-agg")
	if err := os.MkdirAll(scDir, 0o755); err != nil {
		t.Fatal(err)
	}
	writeJSONL(t, filepath.Join(scDir, "infra.json"), []map[string]any{
		{"timestamp": t0, "eventType": "New", "payload": makeTestNode("n-0", "16", "64Gi", "110", nil, nil)},
		{"timestamp": t0, "eventType": "New", "payload": makeTestNode("n-1", "16", "64Gi", "110", nil, nil)},
		{
			"timestamp": t0, "eventType": "New",
			"payload": map[string]any{
				"apiVersion": "v1", "kind": "Pod", "name": "unmanaged-pods-n-0",
				"namespace": "infra-pods", "placement": "n-0", "schedulingTime": t0,
				"aggregatedPodCount": 14, "resourceRequest": map[string]any{"cpu": "2500m", "memory": "5Gi"},
			},
		},
		{
			"timestamp": t0, "eventType": "New",
			"payload": map[string]any{
				"apiVersion": "v1", "kind": "Pod", "name": "unmanaged-pods-n-1",
				"namespace": "infra-pods", "placement": "n-1", "schedulingTime": t0,
				"aggregatedPodCount": 9, "resourceRequest": map[string]any{"cpu": "1800m", "memory": "3Gi"},
			},
		},
		{
			"timestamp": t0, "eventType": "New",
			"payload": map[string]any{
				"apiVersion": "v1", "kind": "Pod", "name": "workload-pod-0",
				"namespace": "team-a", "placement": "n-0", "schedulingTime": t0,
				"resourceRequest": map[string]any{"cpu": "4", "memory": "16Gi"},
			},
		},
	})
	writeJSONL(t, filepath.Join(scDir, "workflows.json"), nil)
	writeJSONL(t, filepath.Join(scDir, "execution-time.json"), nil)

	a, err := AnalyzeScenario(scDir)
	if err != nil {
		t.Fatalf("AnalyzeScenario: %v", err)
	}
	if a.TotalInitialPods != 24 || a.AggregatedInitialNodeRecords != 2 || a.AggregatedInitialPods != 23 {
		t.Fatalf("unexpected pod counts: total=%d aggRecs=%d aggPods=%d", a.TotalInitialPods, a.AggregatedInitialNodeRecords, a.AggregatedInitialPods)
	}
	if math.Abs(a.InitPodRequestsSum["cpu"]-8.3) > 1e-6 || math.Abs(a.InitPodRequestsSum["memory"]-24.0) > 1e-6 {
		t.Fatalf("unexpected requests sum: %v", a.InitPodRequestsSum)
	}
	if a.InitNodesUsed["n-0"] != 15 || a.InitNodesUsed["n-1"] != 9 {
		t.Fatalf("unexpected InitNodesUsed: %v", a.InitNodesUsed)
	}
	if len(a.InitPodProfiles) != 1 || a.InitPodProfiles["`cpu: 4`, `memory: 16Gi`"] != 1 {
		t.Fatalf("expected only non-aggregated profile in InitPodProfiles, got %v", a.InitPodProfiles)
	}

	md, err := GenerateReadmeForScenario(scDir)
	if err != nil {
		t.Fatalf("GenerateReadmeForScenario: %v", err)
	}
	for _, want := range []string{
		"**24** pods across **2** / 2 nodes",
		"includes 23 unmanaged pod(s) from 2 per-node aggregate record(s)",
		"`infra-pods`: **23** (includes `23` via `2` per-node aggregate record(s))",
		"**2** node aggregate record(s) representing **23** unmanaged pod(s)",
		"| `pods` | **24** | 220 | 196 | **10.91%** |",
	} {
		if !strings.Contains(md, want) {
			t.Errorf("README missing expected substring %q", want)
		}
	}
	for _, unwanted := range []string{"`cpu: 2500m`", "`cpu: 1800m`"} {
		if strings.Contains(md, unwanted) {
			t.Errorf("README should not contain aggregated profile %q", unwanted)
		}
	}

	// Aggregate-only scenario renders italic note and omits profile table.
	aggOnly := filepath.Join(t.TempDir(), "agg-only")
	if err := os.MkdirAll(aggOnly, 0o755); err != nil {
		t.Fatal(err)
	}
	writeJSONL(t, filepath.Join(aggOnly, "infra.json"), []map[string]any{
		{"timestamp": t0, "eventType": "New", "payload": makeTestNode("n-0", "16", "64Gi", "110", nil, nil)},
		{
			"timestamp": t0, "eventType": "New",
			"payload": map[string]any{
				"apiVersion": "v1", "kind": "Pod", "name": "unmanaged-pods-n-0",
				"namespace": "infra-pods", "placement": "n-0", "schedulingTime": t0,
				"aggregatedPodCount": 8, "resourceRequest": map[string]any{"cpu": "500m", "memory": "1Gi"},
			},
		},
	})
	writeJSONL(t, filepath.Join(aggOnly, "workflows.json"), nil)
	writeJSONL(t, filepath.Join(aggOnly, "execution-time.json"), nil)
	mdAggOnly, err := GenerateReadmeForScenario(aggOnly)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(mdAggOnly, "All initial pods are represented by per-node unmanaged aggregates") {
		t.Errorf("expected aggregate-only note")
	}
	if strings.Contains(mdAggOnly, "| Rank | Initial Pod Resource Request Profile |") {
		t.Errorf("aggregate-only scenario must not render individual profile table")
	}
}

func TestZeroNodeMultiKueueManagerAndTable41Union(t *testing.T) {
	mk09Mgr := filepath.Join("..", "..", "testscenarios", "self-test-multikueue", "mk09-t0-3w-infinite-t0-duration-cutoff", "management")
	a, err := AnalyzeScenario(mk09Mgr)
	if err != nil {
		t.Fatalf("AnalyzeScenario(mk09Mgr): %v", err)
	}
	if a.TotalNodeCount != 0 || a.TotalInitialPods != 0 || a.SynthesizedInitialPods != 0 {
		t.Fatalf("expected 0 nodes and 0 initial/synthesized pods, got nodes=%d init=%d synth=%d", a.TotalNodeCount, a.TotalInitialPods, a.SynthesizedInitialPods)
	}
	if a.ScenarioTitle != "mk09-t0-3w-infinite-t0-duration-cutoff — management" {
		t.Fatalf("unexpected title: %q", a.ScenarioTitle)
	}
	md, err := GenerateReadmeForScenario(mk09Mgr)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(md, "| `nodes` | **0** | **0** | `0` |") {
		t.Errorf("missing 0-node table row")
	}
	if strings.Contains(md, "synthesized from pre-admitted") {
		t.Errorf("0-node management cluster must suppress synthesized t0 pods")
	}

	// Table 4.1 resource union: init-pod-only resource key absent from cluster_cap.
	t0 := "2026-08-01T00:00:00Z"
	scDir := filepath.Join(t.TempDir(), "init-only-tpu")
	if err := os.MkdirAll(scDir, 0o755); err != nil {
		t.Fatal(err)
	}
	writeJSONL(t, filepath.Join(scDir, "infra.json"), []map[string]any{
		{"timestamp": t0, "eventType": "New", "payload": makeTestNode("n-0", "16", "64Gi", "110", nil, nil)},
		{
			"timestamp": t0, "eventType": "New",
			"payload": map[string]any{
				"apiVersion": "v1", "kind": "Pod", "name": "p-tpu-0",
				"namespace": "team-a", "placement": "n-0", "schedulingTime": t0,
				"resourceRequest": map[string]any{"cpu": "4", "memory": "16Gi", "google.com/tpu": "4"},
			},
		},
	})
	writeJSONL(t, filepath.Join(scDir, "workflows.json"), nil)
	writeJSONL(t, filepath.Join(scDir, "execution-time.json"), nil)
	mdUnion, err := GenerateReadmeForScenario(scDir)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(mdUnion, "| `google.com/tpu` | **4** |") {
		t.Errorf("Table 4.1 should include initial-pod-only google.com/tpu resource")
	}
}

func TestHashedNodepoolGroupingAndHugepagesExclusion(t *testing.T) {
	t0 := "2026-08-01T00:00:00Z"
	scDir := filepath.Join(t.TempDir(), "hashed-pools")
	if err := os.MkdirAll(scDir, 0o755); err != nil {
		t.Fatal(err)
	}
	n0 := makeTestNode("h-"+strings.Repeat("c", 32), "16", "64Gi", "110",
		map[string]string{"hugepages-2Mi": "1Gi"},
		map[string]string{
			"node.kubernetes.io/instance-type":  "c4-standard-32",
			"cloud.google.com/gke-nodepool":     "h-" + strings.Repeat("a", 32),
			"cloud.google.com/reservation-name": "h-" + strings.Repeat("1", 32),
			"custom/opaque-id":                  "h-" + strings.Repeat("0", 32),
		},
	)
	n1 := makeTestNode("h-"+strings.Repeat("d", 32), "16", "64Gi", "110",
		map[string]string{"hugepages-2Mi": "1Gi"},
		map[string]string{
			"node.kubernetes.io/instance-type":  "c4-standard-32",
			"cloud.google.com/gke-nodepool":     "h-" + strings.Repeat("b", 32),
			"cloud.google.com/reservation-name": "h-" + strings.Repeat("2", 32),
			"custom/opaque-id":                  "h-" + strings.Repeat("0", 32),
		},
	)
	writeJSONL(t, filepath.Join(scDir, "infra.json"), []map[string]any{
		{"timestamp": t0, "eventType": "New", "payload": n0},
		{"timestamp": t0, "eventType": "New", "payload": n1},
	})
	writeJSONL(t, filepath.Join(scDir, "workflows.json"), nil)
	writeJSONL(t, filepath.Join(scDir, "execution-time.json"), nil)

	a, err := AnalyzeScenario(scDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(a.NodeGroups) != 1 {
		t.Fatalf("expected 1 node group, got %d", len(a.NodeGroups))
	}
	if len(a.AccelResources) != 0 {
		t.Fatalf("hugepages-* must be excluded from AccelResources, got %v", a.AccelResources)
	}
	title := DescribeNodeGroup(a.NodeGroups[0][0], 0, a.NodeGroups[0])
	if !strings.Contains(title, "pool=`h-*` (2 pools)") {
		t.Errorf("unexpected group title: %s", title)
	}
	opaque := "h-" + strings.Repeat("0", 32)
	if got := normalizeGroupLabelValue("custom/opaque-id", opaque); got != opaque {
		t.Errorf("non-pool hashed label must remain untouched: got %q", got)
	}
}

func TestNamespaceSelectorScopeAndPodGroupEdgeCases(t *testing.T) {
	t0 := "2026-08-01T00:00:00Z"
	t1 := "2026-08-01T00:00:05Z"
	scSel := filepath.Join(t.TempDir(), "mjwq-selector")
	if err := os.MkdirAll(scSel, 0o755); err != nil {
		t.Fatal(err)
	}
	writeJSONL(t, filepath.Join(scSel, "infra.json"), []map[string]any{
		{"timestamp": t0, "eventType": "New", "payload": makeTestNode("n-0", "16", "64Gi", "110", nil, nil)},
		{"timestamp": t0, "eventType": "New", "payload": map[string]any{
			"apiVersion": "v1", "kind": "Namespace",
			"metadata": map[string]any{"name": "team-opt-in", "labels": map[string]any{"kueue-managed": "true"}},
		}},
		{"timestamp": t0, "eventType": "New", "payload": map[string]any{
			"apiVersion": "v1", "kind": "Namespace",
			"metadata": map[string]any{"name": "default"},
		}},
		{"timestamp": t0, "eventType": "New", "payload": map[string]any{
			"apiVersion":                   "config.kueue.x-k8s.io/v1beta2",
			"kind":                         "Configuration",
			"manageJobsWithoutQueueName":   true,
			"managedJobsNamespaceSelector": map[string]any{"matchLabels": map[string]any{"kueue-managed": "true"}},
		}},
	})
	writeJSONL(t, filepath.Join(scSel, "workflows.json"), []map[string]any{
		{
			"timestamp": t1, "eventType": "New", "workloadState": "NotAdmitted",
			"payload": map[string]any{"objectKind": "Job", "name": "j-opt-in", "namespace": "team-opt-in", "object": makeTestJob("j-opt-in", "team-opt-in", "", "2", "4Gi", nil)},
		},
		{
			"timestamp": t1, "eventType": "New", "workloadState": "NotAdmitted",
			"payload": map[string]any{"objectKind": "Job", "name": "j-default-excluded", "namespace": "default", "object": makeTestJob("j-default-excluded", "default", "", "2", "4Gi", nil)},
		},
		// PodGroup: member 0 lacks duration, member 1 supplies 45s.
		{
			"timestamp": t1, "eventType": "New", "workloadState": "NotAdmitted",
			"payload": map[string]any{
				"objectKind": "Pod", "name": "pg-m-0", "namespace": "team-opt-in", "localQueueName": "lq-main",
				"object": map[string]any{
					"apiVersion": "v1", "kind": "Pod",
					"metadata": map[string]any{
						"name": "pg-m-0", "namespace": "team-opt-in",
						"labels":      map[string]any{"kueue.x-k8s.io/queue-name": "lq-main"},
						"annotations": map[string]any{"kueue.x-k8s.io/pod-group-name": "pg-dur", "kueue.x-k8s.io/pod-group-total-count": "2", "kueue-optimizer.gke.io/priority": "100"},
					},
					"spec": map[string]any{"containers": []any{map[string]any{"name": "c", "resources": map[string]any{"requests": map[string]any{"cpu": "1", "memory": "2Gi"}}}}},
				},
			},
		},
		{
			"timestamp": t1, "eventType": "New", "workloadState": "NotAdmitted",
			"payload": map[string]any{
				"objectKind": "Pod", "name": "pg-m-1", "namespace": "team-opt-in", "localQueueName": "lq-main",
				"object": map[string]any{
					"apiVersion": "v1", "kind": "Pod",
					"metadata": map[string]any{
						"name": "pg-m-1", "namespace": "team-opt-in",
						"labels":      map[string]any{"kueue.x-k8s.io/queue-name": "lq-main"},
						"annotations": map[string]any{"kueue.x-k8s.io/pod-group-name": "pg-dur", "kueue.x-k8s.io/pod-group-total-count": "2", "kueue-optimizer.gke.io/pod-execution-time-seconds": "45"},
					},
					"spec": map[string]any{"containers": []any{map[string]any{"name": "c", "resources": map[string]any{"requests": map[string]any{"cpu": "1", "memory": "2Gi"}}}}},
				},
			},
		},
		// None priority annotation must not panic.
		{
			"timestamp": t1, "eventType": "New", "workloadState": "NotAdmitted",
			"payload": map[string]any{
				"objectKind": "Job", "name": "j-none-prio", "namespace": "team-opt-in", "localQueueName": "lq-main",
				"object": makeTestJob("j-none-prio", "team-opt-in", "lq-main", "2", "4Gi", map[string]any{"kueue-optimizer.gke.io/priority": nil}),
			},
		},
	})
	writeJSONL(t, filepath.Join(scSel, "execution-time.json"), nil)

	a, err := AnalyzeScenario(scSel)
	if err != nil {
		t.Fatal(err)
	}
	names := make(map[string]*ParsedWorkload)
	for _, w := range a.UnadmittedWFs {
		names[w.Name] = w
	}
	if _, ok := names["j-default-excluded"]; ok {
		t.Errorf("default namespace job should be excluded by managedJobsNamespaceSelector")
	}
	if _, ok := names["j-opt-in"]; !ok {
		t.Errorf("opt-in namespace job should be included")
	}
	pgWF := names["pg-dur"]
	if pgWF == nil || math.Abs(pgWF.DurationSec-45.0) > 1e-6 || !pgWF.FoundDuration || pgWF.PriorityValue != 100 {
		t.Fatalf("unexpected PodGroup late-member resolution: %+v", pgWF)
	}
	md, err := GenerateReadmeForScenario(scSel)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(md, "`managedJobsNamespaceSelector`: `kueue-managed=true`") {
		t.Errorf("missing managedJobsNamespaceSelector summary in README")
	}
}

func TestDeploymentUpdateFiltering(t *testing.T) {
	t0 := "2026-08-01T00:00:00Z"
	tLate := "2026-08-01T01:00:00Z"
	depObj := func(name, ns, lq string, rep int) map[string]any {
		lbls := map[string]any{}
		if lq != "" {
			lbls["kueue.x-k8s.io/queue-name"] = lq
		}
		return map[string]any{
			"apiVersion": "apps/v1", "kind": "Deployment",
			"metadata": map[string]any{"name": name, "namespace": ns, "creationTimestamp": t0, "labels": lbls},
			"spec": map[string]any{
				"replicas": rep,
				"template": map[string]any{
					"spec": map[string]any{"containers": []any{map[string]any{"name": "c", "resources": map[string]any{"requests": map[string]any{"cpu": "1"}}}}},
				},
			},
		}
	}
	scDir := filepath.Join(t.TempDir(), "dep-filters")
	if err := os.MkdirAll(scDir, 0o755); err != nil {
		t.Fatal(err)
	}
	writeJSONL(t, filepath.Join(scDir, "infra.json"), []map[string]any{
		{"timestamp": t0, "eventType": "New", "payload": makeTestNode("n-0", "4", "16Gi", "110", nil, nil)},
	})
	writeJSONL(t, filepath.Join(scDir, "workflows.json"), []map[string]any{
		// Pure StateTransition update -> ignored.
		{"timestamp": t0, "eventType": "New", "workloadState": "NotAdmitted", "payload": map[string]any{"objectKind": "Deployment", "name": "dep-st", "namespace": "team-a", "creationTime": t0, "localQueueName": "lq", "replicas": 2, "object": depObj("dep-st", "team-a", "lq", 2)}},
		{"timestamp": tLate, "eventType": "Update", "workloadState": "Admitted", "payload": map[string]any{"objectKind": "Deployment", "name": "dep-st", "namespace": "team-a", "creationTime": t0, "localQueueName": "lq", "replicas": 2, "updateTypes": []any{"StateTransition"}, "object": depObj("dep-st", "team-a", "lq", 2)}},
		// Pre-t0 deleted deployment -> ScaleUp excluded.
		{"timestamp": t0, "eventType": "New", "workloadState": "Admitted", "payload": map[string]any{"objectKind": "Deployment", "name": "pre-dep", "namespace": "team-a", "creationTime": t0, "localQueueName": "lq", "replicas": 1, "object": depObj("pre-dep", "team-a", "lq", 1)}},
		{"timestamp": t0, "eventType": "Update", "workloadState": "Admitted", "payload": map[string]any{"objectKind": "Deployment", "name": "pre-dep", "namespace": "team-a", "creationTime": t0, "localQueueName": "lq", "replicas": 3, "updateTypes": []any{"ScaleUp"}, "object": depObj("pre-dep", "team-a", "lq", 3)}},
		{"timestamp": t0, "eventType": "Deleted", "payload": map[string]any{"objectKind": "Deployment", "name": "pre-dep", "namespace": "team-a"}},
		// Unmanaged kube-system deployment -> ScaleUp excluded.
		{"timestamp": t0, "eventType": "New", "workloadState": "Admitted", "payload": map[string]any{"objectKind": "Deployment", "name": "coredns", "namespace": "kube-system", "creationTime": t0, "replicas": 2, "object": depObj("coredns", "kube-system", "", 2)}},
		{"timestamp": tLate, "eventType": "Update", "workloadState": "Admitted", "payload": map[string]any{"objectKind": "Deployment", "name": "coredns", "namespace": "kube-system", "creationTime": t0, "replicas": 4, "updateTypes": []any{"ScaleUp"}, "object": depObj("coredns", "kube-system", "", 4)}},
	})
	writeJSONL(t, filepath.Join(scDir, "execution-time.json"), nil)

	a, err := AnalyzeScenario(scDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(a.DeploymentUpdateEvents) != 0 || a.TestLengthSec != 0.0 {
		t.Fatalf("expected 0 deployment updates and 0s window, got updates=%d window=%v", len(a.DeploymentUpdateEvents), a.TestLengthSec)
	}
}

func TestExtractChamberLengthWarningEdgeCases(t *testing.T) {
	// Code blocks (fenced ``` / ~~~, indented 4-space / tab), unclosed earlier begin, empty body, and valid block.
	scDir := filepath.Join(t.TempDir(), "warn-test")
	if err := os.MkdirAll(scDir, 0o755); err != nil {
		t.Fatal(err)
	}
	agentsContent := strings.Join([]string{
		"# Scenario Notes",
		"Inline mention `<!-- chamber-length-warning:begin -->` ignored.",
		"```markdown",
		ChamberLengthWarningBegin,
		"Fenced backtick should be ignored.",
		ChamberLengthWarningEnd,
		"```",
		"~~~",
		ChamberLengthWarningBegin,
		"Fenced tilde should be ignored.",
		ChamberLengthWarningEnd,
		"~~~",
		"    " + ChamberLengthWarningBegin,
		"    Indented 4 spaces ignored.",
		"    " + ChamberLengthWarningEnd,
		"\t" + ChamberLengthWarningBegin,
		"\tTab-indented ignored.",
		"\t" + ChamberLengthWarningEnd,
		ChamberLengthWarningBegin,
		"   ",
		ChamberLengthWarningEnd,
		ChamberLengthWarningBegin,
		"Unclosed earlier begin should not swallow later valid block.",
		ChamberLengthWarningBegin,
		"> [!WARNING]",
		"> Real chamber-length warning.",
		ChamberLengthWarningEnd,
	}, "\n") + "\n"
	if err := os.WriteFile(filepath.Join(scDir, "AGENTS.md"), []byte(agentsContent), 0o644); err != nil {
		t.Fatal(err)
	}

	got, err := ExtractChamberLengthWarning(scDir)
	if err != nil {
		t.Fatal(err)
	}
	want := strings.Join([]string{
		ChamberLengthWarningBegin,
		"> [!WARNING]",
		"> Real chamber-length warning.",
		ChamberLengthWarningEnd,
	}, "\n")
	if got != want {
		t.Fatalf("warning mismatch:\ngot:\n%s\nwant:\n%s", got, want)
	}

	// MultiKueue parent AGENTS.md fallback.
	mkRoot := filepath.Join(t.TempDir(), "mk-warn")
	mgrDir := filepath.Join(mkRoot, "management")
	wrkDir := filepath.Join(mkRoot, "worker-01")
	if err := os.MkdirAll(mgrDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(wrkDir, 0o755); err != nil {
		t.Fatal(err)
	}
	writeJSONL(t, filepath.Join(mgrDir, "infra.json"), nil)
	if err := os.WriteFile(filepath.Join(mkRoot, "AGENTS.md"), []byte(want+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, sub := range []string{mgrDir, wrkDir} {
		w, err := ExtractChamberLengthWarning(sub)
		if err != nil {
			t.Fatal(err)
		}
		if w != want {
			t.Errorf("MultiKueue fallback for %s failed: got %q", sub, w)
		}
	}
}

func TestRunnerCheckDriftMissingAndMultiKueueFailFast(t *testing.T) {
	tmpRoot := t.TempDir()
	scDir := filepath.Join(tmpRoot, "sc1")
	if err := os.MkdirAll(scDir, 0o755); err != nil {
		t.Fatal(err)
	}
	writeJSONL(t, filepath.Join(scDir, "infra.json"), []map[string]any{
		{"timestamp": "2026-08-01T00:00:00Z", "eventType": "New", "payload": makeTestNode("n-0", "4", "16Gi", "110", nil, nil)},
	})
	writeJSONL(t, filepath.Join(scDir, "workflows.json"), nil)
	writeJSONL(t, filepath.Join(scDir, "execution-time.json"), nil)

	// 1. --check on missing README -> MISSING: and exit 1.
	var out, errBuf bytes.Buffer
	code := Run(RunOptions{Scenarios: []string{scDir}, Check: true, RepoRoot: tmpRoot}, &out, &errBuf)
	if code != 1 || !strings.Contains(errBuf.String(), "MISSING: sc1/README.md") {
		t.Fatalf("expected MISSING drift exit 1, got code=%d stderr=%q", code, errBuf.String())
	}

	// 2. Write README -> exit 0.
	out.Reset()
	errBuf.Reset()
	code = Run(RunOptions{Scenarios: []string{scDir}, RepoRoot: tmpRoot}, &out, &errBuf)
	if code != 0 || !strings.Contains(out.String(), "Wrote sc1/README.md") {
		t.Fatalf("expected Wrote exit 0, got code=%d stdout=%q stderr=%q", code, out.String(), errBuf.String())
	}

	// 3. --check in sync -> OK: and exit 0.
	out.Reset()
	errBuf.Reset()
	code = Run(RunOptions{Scenarios: []string{scDir}, Check: true, RepoRoot: tmpRoot}, &out, &errBuf)
	if code != 0 || !strings.Contains(out.String(), "OK: All 1 scenario README file(s) are in sync with zero drift.") {
		t.Fatalf("expected OK exit 0, got code=%d stdout=%q stderr=%q", code, out.String(), errBuf.String())
	}

	// 4. Introduce drift -> DRIFT: and exit 1.
	if err := os.WriteFile(filepath.Join(scDir, "README.md"), []byte("stale\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	errBuf.Reset()
	code = Run(RunOptions{Scenarios: []string{scDir}, Check: true, RepoRoot: tmpRoot}, &out, &errBuf)
	if code != 1 || !strings.Contains(errBuf.String(), "DRIFT:   sc1/README.md") {
		t.Fatalf("expected DRIFT exit 1, got code=%d stderr=%q", code, errBuf.String())
	}

	// 5. --output creates missing parent dirs.
	customOut := filepath.Join(tmpRoot, "nested", "dir", "custom.md")
	out.Reset()
	errBuf.Reset()
	code = Run(RunOptions{
		Scenarios: []string{scDir},
		Output:    customOut,
		RepoRoot:  tmpRoot,
		CommandRewrite: func(content, _, _ string) string {
			return strings.ReplaceAll(content, "cmd/kueue-optimizer", "kueue-optimizer/cmd/kueue-optimizer")
		},
	}, &out, &errBuf)
	if code != 0 {
		t.Fatalf("expected --output exit 0, got code=%d stderr=%q", code, errBuf.String())
	}
	rawCustom, err := os.ReadFile(customOut)
	if err != nil || !strings.Contains(string(rawCustom), "kueue-optimizer/cmd/kueue-optimizer") {
		t.Fatalf("expected rewritten custom output, err=%v", err)
	}

	// 6. MultiKueue root fail-fast.
	mkRoot := filepath.Join(tmpRoot, "mk-root")
	if err := os.MkdirAll(filepath.Join(mkRoot, "management"), 0o755); err != nil {
		t.Fatal(err)
	}
	writeJSONL(t, filepath.Join(mkRoot, "management", "infra.json"), nil)
	out.Reset()
	errBuf.Reset()
	code = Run(RunOptions{Scenarios: []string{mkRoot}, RepoRoot: tmpRoot}, &out, &errBuf)
	if code != 1 || !strings.Contains(errBuf.String(), "MultiKueue scenario root") {
		t.Fatalf("expected MultiKueue root fail-fast, got code=%d stderr=%q", code, errBuf.String())
	}
}
