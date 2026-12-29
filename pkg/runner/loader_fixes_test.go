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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func writeJSONLFile(t *testing.T, path string, lines []any) {
	t.Helper()
	var buf bytes.Buffer
	for _, line := range lines {
		switch v := line.(type) {
		case string:
			buf.WriteString(v)
			buf.WriteByte('\n')
		default:
			raw, err := json.Marshal(v)
			if err != nil {
				t.Fatalf("marshal JSONL line: %v", err)
			}
			buf.Write(raw)
			buf.WriteByte('\n')
		}
	}
	if err := os.WriteFile(path, buf.Bytes(), 0o644); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func makePodManifest(ns, name, pgName, cpu string) map[string]any {
	labels := map[string]any{"kueue.x-k8s.io/queue-name": "lq-main"}
	anns := map[string]any{}
	if pgName != "" {
		labels["kueue.x-k8s.io/pod-group-name"] = pgName
		anns["kueue.x-k8s.io/pod-group-name"] = pgName
	}
	return map[string]any{
		"apiVersion": "v1",
		"kind":       "Pod",
		"metadata": map[string]any{
			"name":        name,
			"namespace":   ns,
			"labels":      labels,
			"annotations": anns,
		},
		"spec": map[string]any{
			"containers": []any{
				map[string]any{
					"name":  "worker",
					"image": "busybox",
					"resources": map[string]any{
						"requests": map[string]any{"cpu": cpu, "memory": "1Gi"},
					},
				},
			},
		},
	}
}

// Regression test for runner_loader [1]: deleting and re-adding a PodGroup member
// under the same name must not double-count it in MemberObjs.
func TestPodGroupDeleteAndReaddNoDoubleCount(t *testing.T) {
	dir := t.TempDir()
	wfPath := filepath.Join(dir, "workflows.json")
	writeJSONLFile(t, wfPath, []any{
		map[string]any{
			"timestamp": "2026-01-01T00:00:00Z",
			"eventType": "New",
			"payload": map[string]any{
				"objectKind": "Pod", "name": "p1", "namespace": "default",
				"workloadState": "Admitted", "localQueueName": "lq-main",
				"object": makePodManifest("default", "p1", "pg-a", "1"),
			},
		},
		map[string]any{
			"timestamp": "2026-01-01T00:00:01Z",
			"eventType": "New",
			"payload": map[string]any{
				"objectKind": "Pod", "name": "p2", "namespace": "default",
				"workloadState": "Admitted", "localQueueName": "lq-main",
				"object": makePodManifest("default", "p2", "pg-a", "1"),
			},
		},
		map[string]any{
			"timestamp": "2026-01-01T00:00:02Z",
			"eventType": "Deleted",
			"payload": map[string]any{
				"objectKind": "Pod", "name": "p1", "namespace": "default",
			},
		},
		map[string]any{
			"timestamp": "2026-01-01T00:00:03Z",
			"eventType": "New",
			"payload": map[string]any{
				"objectKind": "Pod", "name": "p1", "namespace": "default",
				"workloadState": "Admitted", "localQueueName": "lq-main",
				"object": makePodManifest("default", "p1", "pg-a", "2"),
			},
		},
	})

	events, err := schema.LoadWorkflowEvents(wfPath, false)
	if err != nil {
		t.Fatalf("load workflows: %v", err)
	}
	t0, _, _ := schema.ParseRFC3339Epoch("2026-01-01T00:00:00Z", false)
	epochs := make([]float64, len(events))
	for i, ev := range events {
		ep, _, _ := schema.ParseRFC3339Epoch(ev.Timestamp, false)
		epochs[i] = ep
	}
	execIdx, _ := schema.IndexExecutionTimes(filepath.Join(dir, "missing-exec.json"), true, false)
	res, err := scheduleWorkflows(events, epochs, map[schema.OwnerKindNameKey]bool{}, execIdx, scheduleWorkflowsOptions{
		T0Epoch:           t0,
		Speedup:           1.0,
		DefaultExecSec:    30.0,
		MinPodDurationSec: 0.1,
	})
	if err != nil {
		t.Fatalf("scheduleWorkflows: %v", err)
	}
	if len(res.AdmittedCandidates) != 1 {
		t.Fatalf("expected 1 admitted PodGroup candidate, got %d", len(res.AdmittedCandidates))
	}
	members := res.AdmittedCandidates[0].MemberObjs
	if len(members) != 2 {
		t.Fatalf("expected 2 PodGroup members after delete+re-add, got %d", len(members))
	}
	gotNames := []string{members[0].GetName(), members[1].GetName()}
	wantNames := []string{"p1", "p2"}
	if !reflect.DeepEqual(gotNames, wantNames) {
		t.Fatalf("member order = %v, want %v", gotNames, wantNames)
	}
	// Verify deleting all members without object marks the PodGroup deleted.
	writeJSONLFile(t, wfPath, []any{
		map[string]any{
			"timestamp": "2026-01-01T00:00:00Z",
			"eventType": "New",
			"payload": map[string]any{
				"objectKind": "Pod", "name": "p1", "namespace": "default",
				"workloadState": "Admitted", "localQueueName": "lq-main",
				"object": makePodManifest("default", "p1", "pg-del", "1"),
			},
		},
		map[string]any{
			"timestamp": "2026-01-01T00:00:05Z",
			"eventType": "Deleted",
			"payload": map[string]any{
				"objectKind": "Pod", "name": "p1", "namespace": "default",
			},
		},
	})
	eventsDel, _ := schema.LoadWorkflowEvents(wfPath, false)
	epochsDel := make([]float64, len(eventsDel))
	for i, ev := range eventsDel {
		ep, _, _ := schema.ParseRFC3339Epoch(ev.Timestamp, false)
		epochsDel[i] = ep
	}
	resDel, err := scheduleWorkflows(eventsDel, epochsDel, map[schema.OwnerKindNameKey]bool{}, execIdx, scheduleWorkflowsOptions{
		T0Epoch:           t0,
		Speedup:           1.0,
		DefaultExecSec:    30.0,
		MinPodDurationSec: 0.1,
	})
	if err != nil {
		t.Fatalf("scheduleWorkflows delete-without-object: %v", err)
	}
	if len(resDel.AdmittedCandidates) != 1 || resDel.AdmittedCandidates[0].DeletedEpoch == nil {
		t.Fatalf("expected PodGroup candidate with DeletedEpoch set, got %+v", resDel.AdmittedCandidates)
	}
}

// Regression test for runner_loader [2]: LWS translation must treat workerTemplate: {}
// as empty and fall back to leaderTemplate across all size/leader combinations.
func TestTranslateLWSWorkerTemplateFallback(t *testing.T) {
	podTpl := func(cpu string) map[string]any {
		return map[string]any{
			"spec": map[string]any{
				"containers": []any{
					map[string]any{
						"name":  "c",
						"image": "busybox",
						"resources": map[string]any{
							"requests": map[string]any{"cpu": cpu},
						},
					},
				},
			},
		}
	}

	cases := []struct {
		name           string
		size           int
		leader         any
		worker         any
		wantJobs       int
		wantWorkerCPU  string
		wantLeaderCPU  string
		wantWorkerPara int
	}{
		{
			name: "size3_leader_empty_worker_falls_back_to_leader",
			size: 3, leader: podTpl("2"), worker: map[string]any{},
			wantJobs: 2, wantLeaderCPU: "2", wantWorkerCPU: "2", wantWorkerPara: 2,
		},
		{
			name: "size3_leader_nil_worker_falls_back_to_leader",
			size: 3, leader: podTpl("2"), worker: nil,
			wantJobs: 2, wantLeaderCPU: "2", wantWorkerCPU: "2", wantWorkerPara: 2,
		},
		{
			name: "size3_leader_and_populated_worker",
			size: 3, leader: podTpl("2"), worker: podTpl("4"),
			wantJobs: 2, wantLeaderCPU: "2", wantWorkerCPU: "4", wantWorkerPara: 2,
		},
		{
			name: "size1_leader_empty_worker_uses_leader",
			size: 1, leader: podTpl("3"), worker: map[string]any{},
			wantJobs: 1, wantWorkerCPU: "3", wantWorkerPara: 1,
		},
		{
			name: "size3_no_leader_populated_worker",
			size: 3, leader: nil, worker: podTpl("5"),
			wantJobs: 1, wantWorkerCPU: "5", wantWorkerPara: 3,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			lwt := map[string]any{"size": int64(tc.size)}
			if tc.leader != nil {
				lwt["leaderTemplate"] = tc.leader
			}
			if tc.worker != nil {
				lwt["workerTemplate"] = tc.worker
			}
			lws := map[string]any{
				"apiVersion": "leaderworkerset.x-k8s.io/v1",
				"kind":       "LeaderWorkerSet",
				"metadata":   map[string]any{"name": "lws-a", "namespace": "default"},
				"spec":       map[string]any{"replicas": int64(1), "leaderWorkerTemplate": lwt},
			}
			js := TranslateUnsupportedWorkflowToJobSet(&unstructured.Unstructured{Object: lws}, "LeaderWorkerSet", "pause:latest", false, "lq", false)
			rjs := schema.AsSlice(schema.AsMap(js.Object["spec"])["replicatedJobs"])
			if len(rjs) != tc.wantJobs {
				t.Fatalf("replicatedJobs len = %d, want %d", len(rjs), tc.wantJobs)
			}
			extractCPU := func(rj map[string]any) (string, int) {
				jSpec := schema.AsMap(schema.AsMap(rj["template"])["spec"])
				tpl := schema.AsMap(jSpec["template"])
				ctrs := schema.AsSlice(schema.AsMap(tpl["spec"])["containers"])
				if len(ctrs) == 0 {
					return "", schema.ParseIntOr(jSpec["parallelism"], 0)
				}
				reqs := schema.AsMap(schema.AsMap(schema.AsMap(ctrs[0])["resources"])["requests"])
				return schema.AsString(reqs["cpu"]), schema.ParseIntOr(jSpec["parallelism"], 0)
			}
			if tc.wantJobs == 2 {
				lCPU, _ := extractCPU(schema.AsMap(rjs[0]))
				wCPU, wPara := extractCPU(schema.AsMap(rjs[1]))
				if lCPU != tc.wantLeaderCPU || wCPU != tc.wantWorkerCPU || wPara != tc.wantWorkerPara {
					t.Fatalf("got leader=%q worker=%q para=%d, want %q/%q/%d",
						lCPU, wCPU, wPara, tc.wantLeaderCPU, tc.wantWorkerCPU, tc.wantWorkerPara)
				}
				// Also verify schema.IterWorkflowPodTemplates agrees on workerTemplate: {} fallback.
				tpls := schema.IterWorkflowPodTemplates(lws, "LeaderWorkerSet")
				if len(tpls) != 2 || len(schema.AsSlice(schema.AsMap(tpls[1].Template["spec"])["containers"])) == 0 {
					t.Fatalf("IterWorkflowPodTemplates did not fall back empty workerTemplate: %+v", tpls)
				}
			} else {
				wCPU, wPara := extractCPU(schema.AsMap(rjs[0]))
				if wCPU != tc.wantWorkerCPU || wPara != tc.wantWorkerPara {
					t.Fatalf("got worker=%q para=%d, want %q/%d", wCPU, wPara, tc.wantWorkerCPU, tc.wantWorkerPara)
				}
			}
		})
	}
}

// Regression test for runner_loader [3]: Tier-3 unclaimed pod matching must be stable
// when >12 pods share identical (topology, node, podName) sort keys.
func TestTier3UnclaimedPodSortIsStable(t *testing.T) {
	pi := &parsedInfra{
		Nodes:      map[string]*corev1.Node{},
		Topologies: map[string]*kueuev1beta2.Topology{},
		CQs:        map[string]*kueuev1beta2.ClusterQueue{},
		Namespaces: map[string]*corev1.Namespace{},
		LQsByKey:   map[schema.NamespaceNameKey]*kueuev1beta2.LocalQueue{},
	}
	pi.Nodes["node-1"] = &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-1", Labels: map[string]string{"zone": "z1"}}}
	pi.Topologies["topo-1"] = &kueuev1beta2.Topology{
		ObjectMeta: metav1.ObjectMeta{Name: "topo-1"},
		Spec:       kueuev1beta2.TopologySpec{Levels: []kueuev1beta2.TopologyLevel{{NodeLabel: "zone"}}},
	}
	pi.CQs["cq-1"] = &kueuev1beta2.ClusterQueue{ObjectMeta: metav1.ObjectMeta{Name: "cq-1"}}
	pi.LQsByKey[schema.NamespaceNameKey{Namespace: "default", Name: "lq-1"}] = &kueuev1beta2.LocalQueue{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "lq-1"},
		Spec:       kueuev1beta2.LocalQueueSpec{ClusterQueue: "cq-1"},
	}

	const n = 20
	pods := make([]schema.ScrapedPodEntry, n)
	for i := 0; i < n; i++ {
		delEp := float64(100 + i)
		pods[i] = schema.ScrapedPodEntry{
			Namespace:   "default",
			PodName:     "reused-pod",
			EvEpoch:     float64(i),
			DeleteEpoch: &delEp,
			Payload: &schema.ScrapedPodPayload{
				Placement:       "node-1",
				ResourceRequest: schema.FlexStringMap{"cpu": "2"},
			},
		}
	}
	cand := &admittedInitialCandidate{
		Namespace:         "default",
		Kind:              "Job",
		Name:              "job-tier3",
		LocalQueueName:    "lq-1",
		FromWorkflowsJSON: true,
		RawObj: &unstructured.Unstructured{Object: map[string]any{
			"kind":     "Job",
			"metadata": map[string]any{"name": "job-tier3", "namespace": "default"},
			"spec": map[string]any{
				"parallelism": int64(3),
				"template": map[string]any{
					"spec": map[string]any{
						"containers": []any{map[string]any{"name": "c", "resources": map[string]any{"requests": map[string]any{"cpu": "2"}}}},
					},
				},
			},
		}},
	}

	execIdx, _ := schema.IndexExecutionTimes(filepath.Join(t.TempDir(), "missing-exec.json"), true, false)
	_, matched, _ := matchInitialPodsToCandidates([]*admittedInitialCandidate{cand}, pods, pi, execIdx, nil, initialBuildOptions{T0Epoch: 0, EffectiveStartEpoch: 0, Speedup: 1})
	got := matched[0]
	if len(got) != 3 {
		t.Fatalf("expected 3 matched pods, got %d", len(got))
	}
	for i := 0; i < 3; i++ {
		if got[i].DeleteEpoch == nil || *got[i].DeleteEpoch != float64(100+i) {
			t.Fatalf("pod[%d] DeleteEpoch = %v, want %v (unstable sort broke incarnation order)", i, got[i].DeleteEpoch, float64(100+i))
		}
	}
}

func TestDeterministicSortedInfraOrderAndEdgeCases(t *testing.T) {
	// Verify deterministic sorted ordering of Nodes and CQs regardless of infra.json event order.
	dir := t.TempDir()
	nodeDoc := func(name string) map[string]any {
		return map[string]any{
			"apiVersion": "v1", "kind": "Node",
			"metadata": map[string]any{"name": name},
			"status":   map[string]any{"allocatable": map[string]any{"cpu": "4", "memory": "8Gi", "pods": "110"}},
		}
	}
	cqDoc := func(name, strat string) map[string]any {
		return map[string]any{
			"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "ClusterQueue",
			"metadata": map[string]any{"name": name},
			"spec":     map[string]any{"queueingStrategy": strat},
		}
	}
	writeJSONLFile(t, filepath.Join(dir, "infra.json"), []any{
		map[string]any{"timestamp": "2026-01-01T00:00:00Z", "eventType": "New", "payload": nodeDoc("node-0")},
		map[string]any{"timestamp": "2026-01-01T00:00:00Z", "eventType": "New", "payload": nodeDoc("node-1")},
		map[string]any{"timestamp": "2026-01-01T00:00:00.2Z", "eventType": "Deleted", "payload": map[string]any{"apiVersion": "v1", "kind": "Node", "metadata": map[string]any{"name": "node-0"}}},
		map[string]any{"timestamp": "2026-01-01T00:00:00.5Z", "eventType": "New", "payload": nodeDoc("node-0")},
		map[string]any{"timestamp": "2026-01-01T00:00:00Z", "eventType": "New", "payload": cqDoc("z-strict", "StrictFIFO")},
		map[string]any{"timestamp": "2026-01-01T00:00:00Z", "eventType": "New", "payload": cqDoc("a-besteffort", "BestEffortFIFO")},
	})
	writeJSONLFile(t, filepath.Join(dir, "workflows.json"), nil)
	writeJSONLFile(t, filepath.Join(dir, "execution-time.json"), nil)

	bundle, err := LoadScenarioBundle(LoadScenarioOptions{ScenarioDir: dir, Speedup: 1.0})
	if err != nil {
		t.Fatalf("LoadScenarioBundle: %v", err)
	}
	if bundle.QueueingStrategy != "BestEffortFIFO" {
		t.Fatalf("QueueingStrategy = %q, want BestEffortFIFO (deterministic sorted CQ order)", bundle.QueueingStrategy)
	}
	if len(bundle.Nodes) != 2 || bundle.Nodes[0].Name != "node-0" || bundle.Nodes[1].Name != "node-1" {
		t.Fatalf("Nodes order = [%s, %s], want sorted [node-0, node-1]",
			bundle.Nodes[0].Name, bundle.Nodes[1].Name)
	}
}

func TestLoaderCanonicalProfilesAndEdgeCases(t *testing.T) {
	prof1 := canonicalResourceProfile(map[string]string{"cpu": "1"})
	if prof1 != "cpu=1" {
		t.Fatalf("canonicalResourceProfile(cpu=1) = %q, want %q", prof1, "cpu=1")
	}
	prof2 := canonicalResourceProfile(map[string]string{"memory": "4Gi", "cpu": "2", "pods": "1"})
	if prof2 != "cpu=2,memory=4" {
		t.Fatalf("canonicalResourceProfile(cpu=2,mem=4Gi) = %q, want cpu=2,memory=4", prof2)
	}
	wantHash := sha256.Sum256([]byte("0:main:" + prof1))
	if got := hex.EncodeToString(wantHash[:])[:8]; len(got) != 8 {
		t.Fatalf("unexpected hash len: %s", got)
	}

	// Lazy allowedTADomains: empty level must NOT create an empty allowed set blocking preferUnused.
	pi := &parsedInfra{
		Nodes:      map[string]*corev1.Node{},
		Topologies: map[string]*kueuev1beta2.Topology{},
		CQs:        map[string]*kueuev1beta2.ClusterQueue{},
		Namespaces: map[string]*corev1.Namespace{},
	}
	pi.Nodes["n0"] = &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n0", Labels: map[string]string{"rack": "r1"}}}
	pi.Nodes["n1"] = &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n1", Labels: map[string]string{"rack": "r2"}}}
	pi.CQs["cq1"] = &kueuev1beta2.ClusterQueue{ObjectMeta: metav1.ObjectMeta{Name: "cq1"}}
	remAlloc := map[string]map[string]float64{
		"n0": {"cpu": 8},
		"n1": {"cpu": 8},
	}
	cand := &admittedInitialCandidate{
		Namespace: "default", Kind: "Job", Name: "j1", FromWorkflowsJSON: true,
		RawObj: &unstructured.Unstructured{Object: map[string]any{
			"kind": "Job", "metadata": map[string]any{"name": "j1", "namespace": "default"},
			"spec": map[string]any{"parallelism": int64(2), "template": map[string]any{"spec": map[string]any{
				"containers": []any{map[string]any{"name": "c", "resources": map[string]any{"requests": map[string]any{"cpu": "2"}}}},
			}}},
		}},
		ExecInfo: &schema.WorkloadExecutionInfo{
			PodSetAssignments: []kueuev1beta2.PodSetAssignment{
				{
					Name: "main",
					TopologyAssignment: &kueuev1beta2.TopologyAssignment{
						Levels: []string{"rack"},
						Slices: []kueuev1beta2.TopologyAssignmentSlice{
							{ValuesPerLevel: []kueuev1beta2.TopologyAssignmentSliceLevelValues{{}}},
						},
					},
				},
			},
		},
	}
	existing := []schema.ScrapedPodEntry{{
		Namespace: "default", PodName: "j1-0", EvEpoch: 0,
		Payload: &schema.ScrapedPodPayload{Placement: "n0", ResourceRequest: schema.FlexStringMap{"cpu": "2"}},
	}}
	outPods, err := synthesizeMissingT0Pods(cand, existing, "lq1", "cq1", pi, remAlloc, initialBuildOptions{
		T0Epoch: 0, EffectiveStartEpoch: 0, Speedup: 1, DefaultExecSec: 10, MinPodDurationSec: 0.1,
	})
	if err != nil || len(outPods) != 2 {
		t.Fatalf("synthesizeMissingT0Pods = (%d, %v), want 2 pods", len(outPods), err)
	}
	if plc := outPods[1].Payload.Placement; plc != "n1" {
		t.Fatalf("expected unused node n1 when TA level has no roots/universal, got %q", plc)
	}

	// schema.ParseInt coerces floats & numeric strings, rejects bool/nil/NaN.
	if v, ok := schema.ParseInt("42"); !ok || v != 42 {
		t.Fatalf("schema.ParseInt(\"42\") = (%d, %v)", v, ok)
	}
	if v, ok := schema.ParseInt(2.9); !ok || v != 2 {
		t.Fatalf("schema.ParseInt(2.9) = (%d, %v)", v, ok)
	}
	if _, ok := schema.ParseInt(true); ok {
		t.Fatalf("schema.ParseInt(true) should be false")
	}

	// classifyDeploymentSpecUpdate treats nil and {} strategy as identical (no StrategyChange/Upgrade).
	prevDep := &unstructured.Unstructured{Object: map[string]any{"spec": map[string]any{"replicas": int64(2), "template": map[string]any{}}}}
	newDep := &unstructured.Unstructured{Object: map[string]any{"spec": map[string]any{"replicas": int64(2), "strategy": map[string]any{}, "template": map[string]any{}}}}
	if upd := classifyDeploymentSpecUpdate(prevDep, newDep, nil); !reflect.DeepEqual(upd, []string{"SpecUpdate"}) {
		t.Fatalf("expected fallback [SpecUpdate] without StrategyChange/Upgrade for nil vs {} strategy, got %v", upd)
	}

	// overheadRuntimeClassName hashes normalized values deterministically.
	rcInt := overheadRuntimeClassName(map[string]any{"cpu": 1})
	rcStr := overheadRuntimeClassName(map[string]any{"cpu": "1"})
	if rcInt != rcStr {
		t.Fatalf("overheadRuntimeClassName(1)=%q != overheadRuntimeClassName(\"1\")=%q", rcInt, rcStr)
	}

	// outline summarizeQueueLoad uses comma-ok on lqToCQ (empty clusterQueue stays "", not lq name).
	lqs := []*kueuev1beta2.LocalQueue{
		{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "lq-empty-cq"}, Spec: kueuev1beta2.LocalQueueSpec{ClusterQueue: ""}},
	}
	sched := []ScheduledWorkflow{
		{Namespace: "default", LocalQueueName: "lq-empty-cq", ObjectKind: "Job", PodCount: 1, Manifest: &unstructured.Unstructured{Object: map[string]any{"kind": "Job"}}},
	}
	ql := summarizeQueueLoad(lqs, sched)
	if _, wrong := ql.wfStatsByCQ["lq-empty-cq"]; wrong {
		t.Fatalf("expected mapped LQ with empty clusterQueue NOT to fall back to LQ name, got %+v", ql.wfStatsByCQ)
	}
	if ql.wfStatsByCQ[""] == nil || ql.wfStatsByCQ[""].workflows != 1 {
		t.Fatalf("expected load under empty CQ key, got %+v", ql.wfStatsByCQ)
	}

	// iterMultiKueueClusterInfraEvents skips non-object JSON lines mentioning MultiKueueCluster.
	infraPath := filepath.Join(t.TempDir(), "infra.json")
	writeJSONLFile(t, infraPath, []any{
		`"MultiKueueCluster"`,
		`["MultiKueueCluster"]`,
		map[string]any{"timestamp": "2026-01-01T00:00:00Z", "eventType": "New", "payload": map[string]any{"kind": "MultiKueueCluster", "metadata": map[string]any{"name": "w1"}}},
	})
	mkEvs, err := iterMultiKueueClusterInfraEvents(infraPath)
	if err != nil {
		t.Fatalf("iterMultiKueueClusterInfraEvents: %v", err)
	}
	if len(mkEvs) != 1 {
		t.Fatalf("expected 1 valid MultiKueueCluster event after skipping non-objects, got %d", len(mkEvs))
	}

	// allocateK8sName 63-char dedup + mergeChunkedIWLs stable order.
	used := map[string]bool{}
	longBase := strings.Repeat("a", 70)
	n1 := allocateK8sName(longBase, used, "p", false)
	n2 := allocateK8sName(longBase, used, "p", false)
	if len(n1) > MaxK8sNameLen || len(n2) > MaxK8sNameLen || n1 == n2 {
		t.Fatalf("allocateK8sName failed 63-char dedup: n1=%q n2=%q", n1, n2)
	}
	merged := mergeChunkedIWLs([]InitialWorkloadPodGroup{
		{WorkloadName: "first", ChunkIndex: 0, Pods: []InitialPodSpec{{Name: "p1"}}},
		{WorkloadName: "second", ChunkIndex: 0, Pods: []InitialPodSpec{{Name: "p2"}}},
	})
	if merged.WorkloadName != "first" || len(merged.Pods) != 2 {
		t.Fatalf("mergeChunkedIWLs unstable primary: %+v", merged)
	}

	if got := fmtCompactFloat(12.3456789); got != "12.3457" {
		t.Fatalf("fmtCompactFloat(12.3456789) = %q, want 12.3457", got)
	}
	_ = fmt.Sprintf("verified %s", merged.WorkloadName)
}

func TestResolveT0PodEndEpochPreservesInfiniteAnnotationAndMK09(t *testing.T) {
	opts := initialBuildOptions{
		EffectiveStartEpoch:    1000.0,
		Speedup:                1.0,
		MinPodDurationSec:      1.0,
		InfinitePodDurationSec: 864000.0,
	}

	// Infinite t0 workflow with placeholder 864000s must stay infinite (nil endEpoch) when
	// synthesized on a podless MultiKueue Management cluster (allowAnnotationFallback=true).
	infCand := &admittedInitialCandidate{
		Kind: "JobSet",
		Name: "init-inf-0",
		RawObj: &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "jobset.x-k8s.io/v1alpha2",
			"kind":       "JobSet",
			"metadata": map[string]any{
				"name": "init-inf-0",
				"annotations": map[string]any{
					"kueue-optimizer.gke.io/pod-execution-time-seconds": "864000",
					"kueue-optimizer.gke.io/infinite-duration":          "true",
				},
			},
		}},
	}
	gotInf, err := resolveT0PodEndEpoch(infCand, nil, opts, nil, nil, "full_duration", true)
	if err != nil {
		t.Fatalf("resolveT0PodEndEpoch(infinite): %v", err)
	}
	if gotInf != nil {
		t.Fatalf("expected nil endEpoch for infinite-annotated workflow, got %.1f", *gotInf)
	}

	// Finite t0 workflow with explicit pod-execution-time-seconds and NO infinite marker still resolves finite.
	finCand := &admittedInitialCandidate{
		Kind: "JobSet",
		Name: "init-fin-0",
		RawObj: &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "jobset.x-k8s.io/v1alpha2",
			"kind":       "JobSet",
			"metadata": map[string]any{
				"name": "init-fin-0",
				"annotations": map[string]any{
					"kueue-optimizer.gke.io/pod-execution-time-seconds": "32",
				},
			},
		}},
	}
	gotFin, err := resolveT0PodEndEpoch(finCand, nil, opts, nil, nil, "full_duration", true)
	if err != nil {
		t.Fatalf("resolveT0PodEndEpoch(finite): %v", err)
	}
	if gotFin == nil || *gotFin != 1032.0 {
		t.Fatalf("expected endEpoch=1032.0 for finite-annotated workflow, got %v", gotFin)
	}

	// End-to-end load check on mk09 Management cluster: all 6 infinite t0 workloads must retain
	// IsInfinite=true and kueue-optimizer.gke.io/infinite-duration="true" on their RawParentManifest
	// pod templates so MultiKueue bootstrap does not inflate Section 5 FULL-DUR SAT by 864000s.
	mk09Dir := filepath.Join("..", "..", "testscenarios", "self-test-multikueue", "mk09-t0-3w-infinite-t0-duration-cutoff")
	mkBundle, err := LoadMultiKueueScenarioBundle(mk09Dir, LoadMultiKueueOptions{Speedup: 1.0})
	if err != nil {
		t.Fatalf("LoadMultiKueueScenarioBundle(mk09): %v", err)
	}
	if len(mkBundle.Management.InitialWorkloads) != 6 {
		t.Fatalf("expected 6 management initial workloads in mk09, got %d", len(mkBundle.Management.InitialWorkloads))
	}
	for _, iwl := range mkBundle.Management.InitialWorkloads {
		if len(iwl.Pods) == 0 {
			t.Fatalf("mk09 management t0 %q has 0 pods", iwl.OwnerName)
		}
		for _, p := range iwl.Pods {
			if !p.IsInfinite {
				t.Fatalf("mk09 management t0 %q pod %q unexpectedly finite (rem=%.1fs)", iwl.OwnerName, p.Name, p.RemainingDurationSec)
			}
		}
		if iwl.RawParentManifest == nil || len(iwl.RawParentManifest.Object) == 0 {
			t.Fatalf("mk09 management t0 %q missing RawParentManifest", iwl.OwnerName)
		}
		if !isWorkflowMarkedInfinite(iwl.RawParentManifest) {
			t.Fatalf("mk09 management t0 %q RawParentManifest lost infinite-duration annotation", iwl.OwnerName)
		}
		for _, tpl := range schema.IterWorkflowPodTemplates(iwl.RawParentManifest.Object, "") {
			if schema.AsString(schema.MetaAnnotations(tpl.Template)["kueue-optimizer.gke.io/infinite-duration"]) != "true" {
				t.Fatalf("mk09 management t0 %q pod template missing infinite-duration=true: %+v", iwl.OwnerName, schema.MetaAnnotations(tpl.Template))
			}
		}
	}
}

// creationTimestamp is truncated to one second, so a workflow that is recreated right after its
// deletion can have a creationTimestamp before that deletion.
func TestRecreatedWorkflowIsCreatedAfterPriorDeletion(t *testing.T) {
	infra := []any{
		`{"timestamp":"2026-01-01T00:00:00Z","eventType":"New","payload":{"apiVersion":"v1","kind":"Node","metadata":{"name":"node-0"},"status":{"allocatable":{"cpu":"16","memory":"64Gi","pods":"110"}}}}`,
		`{"timestamp":"2026-01-01T00:00:00Z","eventType":"New","payload":{"apiVersion":"kueue.x-k8s.io/v1beta2","kind":"ResourceFlavor","metadata":{"name":"default"}}}`,
		`{"timestamp":"2026-01-01T00:00:00Z","eventType":"New","payload":{"apiVersion":"kueue.x-k8s.io/v1beta2","kind":"ClusterQueue","metadata":{"name":"cq"},"spec":{"resourceGroups":[{"coveredResources":["cpu"],"flavors":[{"name":"default","resources":[{"name":"cpu","nominalQuota":"16"}]}]}]}}}`,
		`{"timestamp":"2026-01-01T00:00:00Z","eventType":"New","payload":{"apiVersion":"kueue.x-k8s.io/v1beta2","kind":"LocalQueue","metadata":{"name":"lq","namespace":"default"},"spec":{"clusterQueue":"cq"}}}`,
	}
	newJobSetEvent := func(ts, state, created, replicatedJob string) string {
		return fmt.Sprintf(`{"timestamp":%q,"eventType":"New","workloadState":%q,"payload":{"objectKind":"JobSet","name":"js","namespace":"default","localQueueName":"lq","object":{"apiVersion":"jobset.x-k8s.io/v1alpha2","kind":"JobSet","metadata":{"name":"js","namespace":"default","creationTimestamp":%q,"labels":{"kueue.x-k8s.io/queue-name":"lq"}},"spec":{"replicatedJobs":[{"name":%q,"template":{"spec":{"template":{"spec":{"containers":[{"name":"c","resources":{"requests":{"cpu":"1"}}}]}}}}}]}}}}`,
			ts, state, created, replicatedJob)
	}

	cases := []struct {
		name       string
		deletedTS  string // empty if the trace has no Deleted event
		wantDelete float64
		wantCreate float64
	}{
		{name: "deleted and recreated within one second", deletedTS: "2026-01-01T00:00:20.060Z", wantDelete: 20.060, wantCreate: 20.293},
		{name: "trace has no Deleted event", wantDelete: 20.243, wantCreate: 20.293},
		{name: "creationTimestamp after the deletion is kept", deletedTS: "2026-01-01T00:00:18.500Z", wantDelete: 18.5, wantCreate: 20},
	}
	skipInitialOffset := false
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			workflows := []any{newJobSetEvent("2026-01-01T00:00:05.100Z", "NotAdmitted", "2026-01-01T00:00:05Z", "r1")}
			if tc.deletedTS != "" {
				workflows = append(workflows, fmt.Sprintf(`{"timestamp":%q,"eventType":"Deleted","payload":{"objectKind":"JobSet","name":"js","namespace":"default"}}`, tc.deletedTS))
			}
			workflows = append(workflows, newJobSetEvent("2026-01-01T00:00:20.293Z", "AdmissionInProgress", "2026-01-01T00:00:20Z", "r2"))

			dir := t.TempDir()
			writeJSONLFile(t, filepath.Join(dir, "infra.json"), infra)
			writeJSONLFile(t, filepath.Join(dir, "workflows.json"), workflows)
			writeJSONLFile(t, filepath.Join(dir, "execution-time.json"), nil)
			bundle, err := LoadScenarioBundle(LoadScenarioOptions{ScenarioDir: dir, Speedup: 1, SkipInitialOffset: &skipInitialOffset})
			if err != nil {
				t.Fatalf("LoadScenarioBundle: %v", err)
			}

			gotDelete, gotCreate := -1.0, -1.0
			for _, d := range bundle.ScheduledWorkflowDeletions {
				if d.IncarnationIndex == 0 {
					gotDelete = d.RawOffsetFromT0Sec
				}
			}
			for _, w := range bundle.ScheduledWorkflows {
				if w.IncarnationIndex == 1 {
					gotCreate = w.RawOffsetFromT0Sec
				}
			}
			if math.Abs(gotDelete-tc.wantDelete) > 1e-3 {
				t.Errorf("first incarnation deleted at %.3fs, want %.3fs", gotDelete, tc.wantDelete)
			}
			if math.Abs(gotCreate-tc.wantCreate) > 1e-3 {
				t.Errorf("second incarnation created at %.3fs, want %.3fs", gotCreate, tc.wantCreate)
			}
		})
	}
}
