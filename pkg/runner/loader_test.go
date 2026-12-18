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
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
)

func writeJSONL(t *testing.T, path string, events []map[string]any) {
	t.Helper()
	var buf bytes.Buffer
	for _, ev := range events {
		raw, err := json.Marshal(ev)
		if err != nil {
			t.Fatalf("marshal event: %v", err)
		}
		buf.Write(raw)
		buf.WriteByte('\n')
	}
	if err := os.WriteFile(path, buf.Bytes(), 0o644); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func makeWorkflowEvent(ts, evType, state, kind, ns, name, lq string, obj map[string]any, extraPayload map[string]any) map[string]any {
	pl := map[string]any{
		"objectKind":     kind,
		"name":           name,
		"namespace":      ns,
		"localQueueName": lq,
		"creationTime":   ts,
	}
	if obj != nil {
		pl["object"] = obj
	}
	for k, v := range extraPayload {
		pl[k] = v
	}
	ev := map[string]any{
		"timestamp": ts,
		"eventType": evType,
		"payload":   pl,
	}
	if state != "" {
		ev["workloadState"] = state
	}
	return ev
}

func makeExecEvent(ts, evType, kind, ns, name string, durSec float64, reason string) map[string]any {
	execType := "Full"
	if evType == "PartialExecution" {
		execType = "Partial"
	}
	pl := map[string]any{
		"executionType":            execType,
		"ownerKind":                kind,
		"ownerName":                name,
		"namespace":                ns,
		"executionDurationSeconds": durSec,
	}
	if evType == "PartialExecution" {
		pl["interruptionReason"] = reason
		pl["preempted"] = reason == "Preempted"
		pl["endTime"] = ts
	} else {
		pl["endTime"] = ts
	}
	return map[string]any{
		"timestamp":     ts,
		"eventType":     evType,
		"workloadState": "Admitted",
		"payload":       pl,
	}
}

func makeJobObj(ns, name, lq, cpu, mem string, par int) map[string]any {
	return map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "Job",
		"metadata": map[string]any{
			"name":      name,
			"namespace": ns,
			"labels":    map[string]any{"kueue.x-k8s.io/queue-name": lq},
		},
		"spec": map[string]any{
			"parallelism": par,
			"completions": par,
			"template": map[string]any{
				"spec": map[string]any{
					"containers": []any{
						map[string]any{
							"name":      "c",
							"resources": map[string]any{"requests": map[string]any{"cpu": cpu, "memory": mem}},
						},
					},
				},
			},
		},
	}
}

func TestLoadRealCommittedScenariosAndDryRun(t *testing.T) {
	scenarios := []string{
		filepath.Join("..", "..", "testscenarios", "demo"),
		filepath.Join("..", "..", "testscenarios", "self-tests", "st02-100pct-full-cluster-saturation"),
		filepath.Join("..", "..", "testscenarios", "self-tests", "st96-full-anonymization-cohort-reclaim"),
	}
	rootDir, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("abs rootDir: %v", err)
	}
	for _, scDir := range scenarios {
		t.Run(filepath.Base(scDir), func(t *testing.T) {
			if _, statErr := os.Stat(filepath.Join(scDir, "infra.json")); statErr != nil {
				t.Skipf("scenario %s not present: %v", scDir, statErr)
			}
			bundle, err := LoadScenarioBundle(LoadScenarioOptions{
				ScenarioDir: scDir,
				Speedup:     10.0,
			})
			if err != nil {
				t.Fatalf("LoadScenarioBundle(%s): %v", scDir, err)
			}
			if len(bundle.Nodes) == 0 {
				t.Fatalf("expected KWOK nodes in %s", scDir)
			}
			if len(bundle.ClusterQueueNames) == 0 {
				t.Fatalf("expected ClusterQueues in %s", scDir)
			}
			opts := DefaultTestrunnerOptions()
			opts.RootDir = rootDir
			opts.ScenarioDir = scDir
			opts.DryRun = true
			opts.Speedup = 10.0
			var stdout, stderr bytes.Buffer
			code := RunTestrunner(context.Background(), opts, &stdout, &stderr)
			if code != 0 {
				t.Fatalf("dry-run exit code = %d, stderr=%s", code, stderr.String())
			}
			if !strings.Contains(stdout.String(), "KWOK Nodes") {
				t.Fatalf("expected dry-run YAML output to contain KWOK Nodes section")
			}
		})
	}
}

func TestLoaderInvariantsSynthetic(t *testing.T) {
	dir := t.TempDir()
	t0 := "2026-01-01T00:00:00Z"
	t10 := "2026-01-01T00:00:10Z"
	t20 := "2026-01-01T00:00:20Z"
	t30 := "2026-01-01T00:00:30Z"
	t50 := "2026-01-01T00:00:50Z"

	infraEvents := []map[string]any{
		{
			"timestamp": t0, "eventType": "New",
			"payload": map[string]any{"apiVersion": "v1", "kind": "Namespace", "metadata": map[string]any{"name": "work"}},
		},
		{
			"timestamp": t0, "eventType": "New",
			"payload": map[string]any{
				"apiVersion": "v1", "kind": "Node",
				"metadata": map[string]any{"name": "node-1", "labels": map[string]any{"pool": "gpu"}},
				"status":   map[string]any{"allocatable": map[string]any{"cpu": "16", "memory": "64Gi", "pods": "110"}},
			},
		},
		// Sparse Node Update with neither labels nor status capacity -> HasExplicitCapacity=false, HasExplicitLabels=false
		{
			"timestamp": t20, "eventType": "Update",
			"payload": map[string]any{
				"apiVersion": "v1", "kind": "Node",
				"metadata": map[string]any{"name": "node-1"},
				"spec":     map[string]any{"unschedulable": true},
			},
		},
		{
			"timestamp": t0, "eventType": "New",
			"payload": map[string]any{"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "ResourceFlavor", "metadata": map[string]any{"name": "rf-1"}},
		},
		// L1: v1beta2 admissionChecksStrategy with non-MultiKueue check -> must be stripped
		{
			"timestamp": t0, "eventType": "New",
			"payload": map[string]any{
				"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "ClusterQueue",
				"metadata": map[string]any{"name": "cq-1"},
				"spec": map[string]any{
					"admissionChecksStrategy": map[string]any{
						"admissionChecks": []any{map[string]any{"name": "stale-prov-check"}},
					},
					"resourceGroups": []any{
						map[string]any{
							"coveredResources": []any{"cpu", "memory"},
							"flavors": []any{
								map[string]any{
									"name": "rf-1",
									"resources": []any{
										map[string]any{"name": "cpu", "nominalQuota": "16"},
										map[string]any{"name": "memory", "nominalQuota": "64Gi"},
									},
								},
							},
						},
					},
				},
			},
		},
		{
			"timestamp": t0, "eventType": "New",
			"payload": map[string]any{
				"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "LocalQueue",
				"metadata": map[string]any{"name": "lq-1", "namespace": "work"},
				"spec":     map[string]any{"clusterQueue": "cq-1"},
			},
		},
		// Running t0 pod matched to t0-failed-job (PartialExecution Failed -> no resubmit!)
		{
			"timestamp": t0, "eventType": "New",
			"payload": map[string]any{
				"apiVersion": "v1", "kind": "Pod",
				"name":            "t0-failed-job-0",
				"namespace":       "work",
				"placement":       "node-1",
				"phase":           "Running",
				"resourceRequest": map[string]any{"cpu": "2", "memory": "4Gi"},
				"labels":          map[string]any{"job-name": "t0-failed-job", "kueue.x-k8s.io/queue-name": "lq-1"},
			},
		},
	}

	makeDepObj := func(reps int) map[string]any {
		return map[string]any{
			"apiVersion": "apps/v1", "kind": "Deployment",
			"metadata": map[string]any{
				"name": "srv-1", "namespace": "work",
				"labels": map[string]any{"kueue.x-k8s.io/queue-name": "lq-1"},
			},
			"spec": map[string]any{
				"replicas": reps,
				"selector": map[string]any{"matchLabels": map[string]any{"app": "srv-1"}},
				"template": map[string]any{
					"metadata": map[string]any{"labels": map[string]any{"app": "srv-1"}},
					"spec":     map[string]any{"containers": []any{map[string]any{"name": "c", "resources": map[string]any{"requests": map[string]any{"cpu": "1"}}}}},
				},
			},
		}
	}

	workflowEvents := []map[string]any{
		// t0 already-admitted Job whose execution-time is PartialExecution(Failed) -> ResubmitItem must be nil
		makeWorkflowEvent(t0, "New", "Admitted", "Job", "work", "t0-failed-job", "lq-1", makeJobObj("work", "t0-failed-job", "lq-1", "2", "4Gi", 1), map[string]any{
			"assignedClusterHistory": []any{"worker-a", "worker-b"},
		}),
		// L3: in-window NotAdmitted Job -> scheduled post-t0, NOT pre-admitted
		makeWorkflowEvent(t0, "New", "NotAdmitted", "Job", "work", "not-adm-job", "lq-1", makeJobObj("work", "not-adm-job", "lq-1", "2", "4Gi", 1), nil),
		// Post-t0 job with FullExecution(0s) -> must get minimum positive duration (not imputed!)
		makeWorkflowEvent(t10, "New", "NotAdmitted", "Job", "work", "zero-dur-job", "lq-1", makeJobObj("work", "zero-dur-job", "lq-1", "2", "4Gi", 1), nil),
		// Post-t0 job with known 100s peer duration
		makeWorkflowEvent(t20, "New", "NotAdmitted", "Job", "work", "peer-known-job", "lq-1", makeJobObj("work", "peer-known-job", "lq-1", "2", "4Gi", 1), nil),
		// Post-t0 job missing from execution-time.json -> imputed from peer-known-job (100s)
		makeWorkflowEvent(t30, "New", "NotAdmitted", "Job", "work", "missing-dur-job", "lq-1", makeJobObj("work", "missing-dur-job", "lq-1", "2", "4Gi", 1), nil),
		// Post-t0 Deployment with scale-up Update + deletion
		makeWorkflowEvent(t10, "New", "NotAdmitted", "Deployment", "work", "srv-1", "lq-1", makeDepObj(1), nil),
		makeWorkflowEvent(t30, "Update", "", "Deployment", "work", "srv-1", "lq-1", makeDepObj(3), nil),
		makeWorkflowEvent(t50, "Deleted", "", "Deployment", "work", "srv-1", "lq-1", nil, nil),
	}

	execEvents := []map[string]any{
		{
			"timestamp": t0, "eventType": "Admitted", "workloadState": "Admitted",
			"payload": map[string]any{
				"ownerKind": "Job", "ownerName": "t0-failed-job", "namespace": "work",
				"assignedClusterName": "worker-a",
			},
		},
		{
			"timestamp": t10, "eventType": "Admitted", "workloadState": "Admitted",
			"payload": map[string]any{
				"ownerKind": "Job", "ownerName": "t0-failed-job", "namespace": "work",
				"assignedClusterName": "worker-b",
			},
		},
		makeExecEvent(t30, "PartialExecution", "Job", "work", "t0-failed-job", 30.0, "Failed"),
		makeExecEvent(t20, "FullExecution", "Job", "work", "not-adm-job", 40.0, "Succeeded"),
		makeExecEvent(t10, "FullExecution", "Job", "work", "zero-dur-job", 0.0, "Succeeded"),
		makeExecEvent(t50, "FullExecution", "Job", "work", "peer-known-job", 100.0, "Succeeded"),
	}

	writeJSONL(t, filepath.Join(dir, "infra.json"), infraEvents)
	writeJSONL(t, filepath.Join(dir, "workflows.json"), workflowEvents)
	writeJSONL(t, filepath.Join(dir, "execution-time.json"), execEvents)

	skipOff := false
	bundle, err := LoadScenarioBundle(LoadScenarioOptions{
		ScenarioDir:           dir,
		Speedup:               10.0,
		SkipInitialOffset:     &skipOff,
		MissingDurationPolicy: "impute",
	})
	if err != nil {
		t.Fatalf("LoadScenarioBundle: %v", err)
	}

	// L1: CQ admissionChecksStrategy stripped
	for _, doc := range bundle.PrereqAndQueueDocs {
		if cq, ok := doc.(*kueuev1beta2.ClusterQueue); ok {
			if cq.Spec.AdmissionChecksStrategy != nil {
				t.Fatalf("expected non-MultiKueue admissionChecksStrategy to be stripped from CQ")
			}
		}
	}

	// L9 + R2: t0-failed-job is initial, AssignedClusterName="worker-a" (assignedClusterHistory[0]),
	// and because its PartialExecution reason is "Failed" (not preempted), it must NOT be scheduled
	// as a preempted_after_initial_admission workflow in ScheduledWorkflows.
	if len(bundle.InitialWorkloads) != 1 {
		t.Fatalf("expected 1 initial workload, got %d", len(bundle.InitialWorkloads))
	}
	iwl := bundle.InitialWorkloads[0]
	if iwl.OwnerName != "t0-failed-job" {
		t.Fatalf("expected initial workload owner t0-failed-job, got %q", iwl.OwnerName)
	}
	if iwl.AssignedClusterName != "worker-a" {
		t.Fatalf("expected AssignedClusterName='worker-a' from assignedClusterHistory[0], got %q", iwl.AssignedClusterName)
	}
	for _, sw := range bundle.ScheduledWorkflows {
		if sw.Name == "t0-failed-job" {
			t.Fatalf("L9 violated: PartialExecution(Failed) t0 job must not be scheduled in ScheduledWorkflows (trigger=%q)", sw.TriggerReason)
		}
	}

	// L10: sparse Node Update flags
	foundNodeUpd := false
	for _, ie := range bundle.ScheduledInfraEvents {
		if ie.ObjectKind == "Node" && ie.EventType == "Update" {
			foundNodeUpd = true
			if ie.HasExplicitCapacity || ie.HasExplicitLabels {
				t.Fatalf("sparse Node Update should have HasExplicitCapacity=false, HasExplicitLabels=false; got cap=%v lbl=%v", ie.HasExplicitCapacity, ie.HasExplicitLabels)
			}
		}
	}
	if !foundNodeUpd {
		t.Fatalf("expected sparse Node Update in ScheduledInfraEvents")
	}

	// Check scheduled workflows: not-adm-job, zero-dur-job, peer-known-job, missing-dur-job, srv-1
	byName := make(map[string]ScheduledWorkflow)
	for _, sw := range bundle.ScheduledWorkflows {
		byName[sw.Name] = sw
	}
	if _, ok := byName["not-adm-job"]; !ok {
		t.Fatalf("expected in-window NotAdmitted job in ScheduledWorkflows")
	}
	if z, ok := byName["zero-dur-job"]; !ok || !z.IndexedFromExecutionTime || z.CompressedDurationSec <= 0 {
		t.Fatalf("expected zero-dur-job indexed with min positive duration, got %+v", z)
	}
	// Peer median for (work, lq-1, Job) over positive indexed durations [40s (not-adm-job), 100s (peer-known-job)] = 70s.
	if m, ok := byName["missing-dur-job"]; !ok || m.ExecutionDurationSec != 70.0 {
		t.Fatalf("expected missing-dur-job imputed from peer median 70.0s, got %+v", m)
	}
	if bundle.ImputedDurationCount != 1 {
		t.Fatalf("expected ImputedDurationCount=1, got %d", bundle.ImputedDurationCount)
	}
	if len(bundle.ScheduledWorkflowUpdates) != 1 || bundle.ScheduledWorkflowUpdates[0].Replicas != 3 {
		t.Fatalf("expected 1 Deployment scale-up update to replicas=3, got %+v", bundle.ScheduledWorkflowUpdates)
	}
	if len(bundle.ScheduledWorkflowDeletions) != 1 || bundle.ScheduledWorkflowDeletions[0].Name != "srv-1" {
		t.Fatalf("expected 1 Deployment deletion for srv-1, got %+v", bundle.ScheduledWorkflowDeletions)
	}
}

func TestLoaderPodSetChunkingAndSkipInitialOffsetConvergence(t *testing.T) {
	dir := t.TempDir()
	t0 := "2026-01-01T00:00:00Z"
	t120 := "2026-01-01T00:02:00Z"

	infraEvents := []map[string]any{
		{"timestamp": t0, "eventType": "New", "payload": map[string]any{"apiVersion": "v1", "kind": "Namespace", "metadata": map[string]any{"name": "work"}}},
		{"timestamp": t0, "eventType": "New", "payload": map[string]any{"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "ResourceFlavor", "metadata": map[string]any{"name": "rf-1"}}},
		{
			"timestamp": t0, "eventType": "New",
			"payload": map[string]any{
				"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "ClusterQueue",
				"metadata": map[string]any{"name": "cq-1"},
				"spec": map[string]any{
					"resourceGroups": []any{map[string]any{
						"coveredResources": []any{"cpu", "memory"},
						"flavors":          []any{map[string]any{"name": "rf-1", "resources": []any{map[string]any{"name": "cpu", "nominalQuota": "200"}, map[string]any{"name": "memory", "nominalQuota": "200Gi"}}}},
					}},
				},
			},
		},
		{"timestamp": t0, "eventType": "New", "payload": map[string]any{"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "LocalQueue", "metadata": map[string]any{"name": "lq-1", "namespace": "work"}, "spec": map[string]any{"clusterQueue": "cq-1"}}},
	}
	// 10 distinct nodes + 10 running pods with distinct CPU shapes -> >8 PodSets -> must chunk into 2 Workloads (8 + 2)!
	for i := 0; i < 10; i++ {
		nName := fmt.Sprintf("node-%02d", i)
		infraEvents = append(infraEvents, map[string]any{
			"timestamp": t0, "eventType": "New",
			"payload": map[string]any{
				"apiVersion": "v1", "kind": "Node",
				"metadata": map[string]any{"name": nName},
				"status":   map[string]any{"allocatable": map[string]any{"cpu": "16", "memory": "32Gi", "pods": "110"}},
			},
		})
		infraEvents = append(infraEvents, map[string]any{
			"timestamp": t0, "eventType": "New",
			"payload": map[string]any{
				"apiVersion": "v1", "kind": "Pod",
				"name":            fmt.Sprintf("big-job-pod-%02d", i),
				"namespace":       "work",
				"placement":       nName,
				"phase":           "Running",
				"resourceRequest": map[string]any{"cpu": fmt.Sprintf("%d", i+1), "memory": "1Gi"},
				"labels":          map[string]any{"job-name": "big-job", "kueue.x-k8s.io/queue-name": "lq-1"},
			},
		})
	}

	workflowEvents := []map[string]any{
		makeWorkflowEvent(t0, "New", "Admitted", "Job", "work", "big-job", "lq-1", makeJobObj("work", "big-job", "lq-1", "1", "1Gi", 10), nil),
		makeWorkflowEvent(t120, "New", "NotAdmitted", "Job", "work", "late-job", "lq-1", makeJobObj("work", "late-job", "lq-1", "1", "1Gi", 1), nil),
	}
	execEvents := []map[string]any{
		makeExecEvent("2026-01-01T00:05:00Z", "FullExecution", "Job", "work", "big-job", 300.0, "Succeeded"),
		makeExecEvent("2026-01-01T00:03:00Z", "FullExecution", "Job", "work", "late-job", 60.0, "Succeeded"),
	}
	writeJSONL(t, filepath.Join(dir, "infra.json"), infraEvents)
	writeJSONL(t, filepath.Join(dir, "workflows.json"), workflowEvents)
	writeJSONL(t, filepath.Join(dir, "execution-time.json"), execEvents)

	skipOn := true
	bundle, err := LoadScenarioBundle(LoadScenarioOptions{
		ScenarioDir:       dir,
		Speedup:           10.0,
		SkipInitialOffset: &skipOn,
	})
	if err != nil {
		t.Fatalf("LoadScenarioBundle: %v", err)
	}
	if bundle.InitialJumpRawSec != 120.0 {
		t.Fatalf("expected InitialJumpRawSec=120.0, got %v", bundle.InitialJumpRawSec)
	}
	if len(bundle.InitialWorkloads) != 2 {
		t.Fatalf("expected 10 heterogeneous PodSets to chunk into 2 InitialWorkloads (<=8 each), got %d", len(bundle.InitialWorkloads))
	}
	for _, iwl := range bundle.InitialWorkloads {
		psCount := 0
		if iwl.WorkloadManifest != nil {
			psCount = len(iwl.WorkloadManifest.Spec.PodSets)
		}
		if psCount > 8 {
			t.Fatalf("chunk %s exceeded Kueue 8-PodSet limit: got %d", iwl.WorkloadName, psCount)
		}
	}
	if len(bundle.ScheduledWorkflows) != 1 || bundle.ScheduledWorkflows[0].TargetWallOffsetSec != 0.0 {
		t.Fatalf("expected late-job shifted to TargetWallOffsetSec=0 after jump, got %+v", bundle.ScheduledWorkflows)
	}
}
