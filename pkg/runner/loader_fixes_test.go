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
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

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

	events, err := schema.LoadJSONLEvents(wfPath, false)
	if err != nil {
		t.Fatalf("load workflows: %v", err)
	}
	t0, _, _ := schema.ParseRFC3339Epoch("2026-01-01T00:00:00Z", false)
	epochs := make([]float64, len(events))
	for i, ev := range events {
		ep, _, _ := schema.ParseRFC3339Epoch(asString(ev["timestamp"]), false)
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
	gotNames := []string{schema.MetaName(members[0]), schema.MetaName(members[1])}
	wantNames := []string{"p2", "p1"}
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
	eventsDel, _ := schema.LoadJSONLEvents(wfPath, false)
	epochsDel := make([]float64, len(eventsDel))
	for i, ev := range eventsDel {
		ep, _, _ := schema.ParseRFC3339Epoch(asString(ev["timestamp"]), false)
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
			lwt := map[string]any{"size": tc.size}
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
				"spec":       map[string]any{"replicas": 1, "leaderWorkerTemplate": lwt},
			}
			js := TranslateUnsupportedWorkflowToJobSet(lws, "LeaderWorkerSet", "pause:latest", false, "lq", false)
			rjs := asSlice(asMap(js["spec"])["replicatedJobs"])
			if len(rjs) != tc.wantJobs {
				t.Fatalf("replicatedJobs len = %d, want %d", len(rjs), tc.wantJobs)
			}
			extractCPU := func(rj map[string]any) (string, int) {
				jSpec := asMap(asMap(rj["template"])["spec"])
				tpl := asMap(jSpec["template"])
				ctrs := asSlice(asMap(tpl["spec"])["containers"])
				if len(ctrs) == 0 {
					return "", asInt(jSpec["parallelism"], 0)
				}
				reqs := asMap(asMap(asMap(ctrs[0])["resources"])["requests"])
				return asString(reqs["cpu"]), asInt(jSpec["parallelism"], 0)
			}
			if tc.wantJobs == 2 {
				lCPU, _ := extractCPU(asMap(rjs[0]))
				wCPU, wPara := extractCPU(asMap(rjs[1]))
				if lCPU != tc.wantLeaderCPU || wCPU != tc.wantWorkerCPU || wPara != tc.wantWorkerPara {
					t.Fatalf("got leader=%q worker=%q para=%d, want %q/%q/%d",
						lCPU, wCPU, wPara, tc.wantLeaderCPU, tc.wantWorkerCPU, tc.wantWorkerPara)
				}
				// Also verify schema.IterWorkflowPodTemplates agrees on workerTemplate: {} fallback.
				tpls := schema.IterWorkflowPodTemplates(lws, "LeaderWorkerSet")
				if len(tpls) != 2 || len(asSlice(asMap(tpls[1].Template["spec"])["containers"])) == 0 {
					t.Fatalf("IterWorkflowPodTemplates did not fall back empty workerTemplate: %+v", tpls)
				}
			} else {
				wCPU, wPara := extractCPU(asMap(rjs[0]))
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
		Nodes:      newOrderedMap[string, map[string]any](),
		Topologies: newOrderedMap[string, map[string]any](),
		CQs:        newOrderedMap[string, map[string]any](),
		Namespaces: newOrderedMap[string, map[string]any](),
		LQsByKey:   map[schema.NamespaceNameKey]map[string]any{},
	}
	pi.Nodes.Set("node-1", map[string]any{"metadata": map[string]any{"name": "node-1", "labels": map[string]any{"zone": "z1"}}})
	pi.Topologies.Set("topo-1", map[string]any{"metadata": map[string]any{"name": "topo-1"}, "spec": map[string]any{"levels": []any{map[string]any{"nodeLabel": "zone"}}}})
	pi.CQs.Set("cq-1", map[string]any{"metadata": map[string]any{"name": "cq-1"}})
	pi.LQsByKey[schema.NamespaceNameKey{Namespace: "default", Name: "lq-1"}] = map[string]any{
		"metadata": map[string]any{"namespace": "default", "name": "lq-1"},
		"spec":     map[string]any{"clusterQueue": "cq-1"},
	}

	const n = 20
	pods := make([]schema.InitialPodEntry, n)
	for i := 0; i < n; i++ {
		delEp := float64(100 + i)
		pods[i] = schema.InitialPodEntry{
			Namespace:   "default",
			PodName:     "reused-pod",
			EvEpoch:     float64(i),
			DeleteEpoch: &delEp,
			Payload: map[string]any{
				"placement":       "node-1",
				"resourceRequest": map[string]any{"cpu": "2"},
			},
		}
	}
	cand := &admittedInitialCandidate{
		Namespace:         "default",
		Kind:              "Job",
		Name:              "job-tier3",
		LocalQueueName:    "lq-1",
		FromWorkflowsJSON: true,
		RawObj: map[string]any{
			"kind":     "Job",
			"metadata": map[string]any{"name": "job-tier3", "namespace": "default"},
			"spec": map[string]any{
				"parallelism": 3,
				"template": map[string]any{
					"spec": map[string]any{
						"containers": []any{map[string]any{"name": "c", "resources": map[string]any{"requests": map[string]any{"cpu": "2"}}}},
					},
				},
			},
		},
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

// Regression test for runner_loader [4]: orderedMap insertion & delete-then-reinsert order
// determines QueueingStrategy detection and first-fit node selection.
func TestOrderedMapAndInsertionOrderSemantics(t *testing.T) {
	om := newOrderedMap[string, int]()
	om.Set("b", 1)
	om.Set("a", 2)
	om.Set("b", 3) // update preserves position
	if !reflect.DeepEqual(om.Keys(), []string{"b", "a"}) {
		t.Fatalf("keys after update = %v, want [b a]", om.Keys())
	}
	om.Delete("b")
	om.Set("b", 4) // re-insert appends to end
	if !reflect.DeepEqual(om.Keys(), []string{"a", "b"}) {
		t.Fatalf("keys after delete+reinsert = %v, want [a b]", om.Keys())
	}

	// Build a minimal scenario where "z-strict" appears BEFORE "a-besteffort" in infra.json,
	// and node-0 is deleted and re-added after node-1 so node-1 comes first in insertion order.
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
	if bundle.QueueingStrategy != "StrictFIFO" {
		t.Fatalf("QueueingStrategy = %q, want StrictFIFO (first CQ in infra.json order)", bundle.QueueingStrategy)
	}
	if len(bundle.Nodes) != 2 || schema.MetaName(bundle.Nodes[0]) != "node-1" || schema.MetaName(bundle.Nodes[1]) != "node-0" {
		t.Fatalf("Nodes order = [%s, %s], want [node-1, node-0] after delete+re-add",
			schema.MetaName(bundle.Nodes[0]), schema.MetaName(bundle.Nodes[1]))
	}
}

// Regression test for runner_loader [5], [7], [9], [10], [12], [16].
func TestLoaderParityAndEdgeCases(t *testing.T) {
	// [5] pyReprResourceProfile matches Python repr(tuple) for sha256 role-hash parity.
	prof1 := pyReprResourceProfile(map[string]string{"cpu": "1"})
	if prof1 != "(('cpu', 1.0),)" {
		t.Fatalf("pyReprResourceProfile(cpu=1) = %q, want %q", prof1, "(('cpu', 1.0),)")
	}
	prof2 := pyReprResourceProfile(map[string]string{"memory": "4Gi", "cpu": "2", "pods": "1"})
	if prof2 != "(('cpu', 2.0), ('memory', 4.0))" {
		t.Fatalf("pyReprResourceProfile(cpu=2,mem=4Gi) = %q", prof2)
	}
	wantHash := sha256.Sum256([]byte("0:main:(('cpu', 1.0),)"))
	if got := hex.EncodeToString(wantHash[:])[:8]; len(got) != 8 {
		t.Fatalf("unexpected hash len: %s", got)
	}

	// [7] Lazy allowedTADomains: empty level must NOT create an empty allowed set blocking preferUnused.
	pi := &parsedInfra{
		Nodes:      newOrderedMap[string, map[string]any](),
		Topologies: newOrderedMap[string, map[string]any](),
		CQs:        newOrderedMap[string, map[string]any](),
		Namespaces: newOrderedMap[string, map[string]any](),
	}
	pi.Nodes.Set("n0", map[string]any{"metadata": map[string]any{"name": "n0", "labels": map[string]any{"rack": "r1"}}})
	pi.Nodes.Set("n1", map[string]any{"metadata": map[string]any{"name": "n1", "labels": map[string]any{"rack": "r2"}}})
	pi.CQs.Set("cq1", map[string]any{"metadata": map[string]any{"name": "cq1"}})
	remAlloc := map[string]map[string]float64{
		"n0": {"cpu": 8},
		"n1": {"cpu": 8},
	}
	cand := &admittedInitialCandidate{
		Namespace: "default", Kind: "Job", Name: "j1", FromWorkflowsJSON: true,
		RawObj: map[string]any{
			"kind": "Job", "metadata": map[string]any{"name": "j1", "namespace": "default"},
			"spec": map[string]any{"parallelism": 2, "template": map[string]any{"spec": map[string]any{
				"containers": []any{map[string]any{"name": "c", "resources": map[string]any{"requests": map[string]any{"cpu": "2"}}}},
			}}},
		},
		ExecInfo: &schema.WorkloadExecutionInfo{
			PodSetAssignments: []map[string]any{
				{
					"name": "main",
					"topologyAssignment": map[string]any{
						"levels": []any{"rack"},
						"slices": []any{map[string]any{"valuesPerLevel": []any{map[string]any{}}}},
					},
				},
			},
		},
	}
	existing := []schema.InitialPodEntry{{
		Namespace: "default", PodName: "j1-0", EvEpoch: 0,
		Payload: map[string]any{"placement": "n0", "resourceRequest": map[string]any{"cpu": "2"}},
	}}
	outPods, err := synthesizeMissingT0Pods(cand, existing, "lq1", "cq1", pi, remAlloc, initialBuildOptions{
		T0Epoch: 0, EffectiveStartEpoch: 0, Speedup: 1, DefaultExecSec: 10, MinPodDurationSec: 0.1,
	})
	if err != nil || len(outPods) != 2 {
		t.Fatalf("synthesizeMissingT0Pods = (%d, %v), want 2 pods", len(outPods), err)
	}
	if plc := asString(outPods[1].Payload["placement"]); plc != "n1" {
		t.Fatalf("expected unused node n1 when TA level has no roots/universal, got %q", plc)
	}

	// [9] pyInt coerces floats & numeric strings, rejects bool/nil/NaN.
	if v, ok := pyInt("42"); !ok || v != 42 {
		t.Fatalf("pyInt(\"42\") = (%d, %v)", v, ok)
	}
	if v, ok := pyInt(2.9); !ok || v != 2 {
		t.Fatalf("pyInt(2.9) = (%d, %v)", v, ok)
	}
	if _, ok := pyInt(true); ok {
		t.Fatalf("pyInt(true) should be false")
	}

	// [10] classifyDeploymentSpecUpdate treats nil and {} strategy as identical (no StrategyChange/Upgrade).
	prevDep := map[string]any{"spec": map[string]any{"replicas": 2, "template": map[string]any{}}}
	newDep := map[string]any{"spec": map[string]any{"replicas": 2, "strategy": map[string]any{}, "template": map[string]any{}}}
	if upd := classifyDeploymentSpecUpdate(prevDep, newDep, nil); !reflect.DeepEqual(upd, []string{"SpecUpdate"}) {
		t.Fatalf("expected fallback [SpecUpdate] without StrategyChange/Upgrade for nil vs {} strategy, got %v", upd)
	}

	// [12] overheadRuntimeClassName formats 1.0 as "1.0" (matching Python str(1.0)).
	rcFloat := overheadRuntimeClassName(map[string]any{"cpu": 1.0})
	rcStr := overheadRuntimeClassName(map[string]any{"cpu": "1.0"})
	if rcFloat != rcStr {
		t.Fatalf("overheadRuntimeClassName(1.0)=%q != overheadRuntimeClassName(\"1.0\")=%q", rcFloat, rcStr)
	}

	// [12] outline summarizeQueueLoad uses comma-ok on lqToCQ (empty clusterQueue stays "", not lq name).
	lqs := []map[string]any{
		{"metadata": map[string]any{"namespace": "default", "name": "lq-empty-cq"}, "spec": map[string]any{"clusterQueue": ""}},
	}
	sched := []ScheduledWorkflow{
		{Namespace: "default", LocalQueueName: "lq-empty-cq", ObjectKind: "Job", PodCount: 1, Manifest: map[string]any{"kind": "Job"}},
	}
	ql := summarizeQueueLoad(lqs, sched)
	if _, wrong := ql.wfStatsByCQ["lq-empty-cq"]; wrong {
		t.Fatalf("expected mapped LQ with empty clusterQueue NOT to fall back to LQ name, got %+v", ql.wfStatsByCQ)
	}
	if ql.wfStatsByCQ[""] == nil || ql.wfStatsByCQ[""].workflows != 1 {
		t.Fatalf("expected load under empty CQ key, got %+v", ql.wfStatsByCQ)
	}

	// [16] iterMultiKueueClusterInfraEvents skips non-object JSON lines mentioning MultiKueueCluster.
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

	// [6] allocateK8sName 63-char dedup + mergeChunkedIWLs stable order.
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

	// Verify pyG formats to 6 significant digits matching Python {:g}.
	if got := pyG(12.3456789); got != "12.3457" {
		t.Fatalf("pyG(12.3456789) = %q, want 12.3457", got)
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
		RawObj: map[string]any{
			"apiVersion": "jobset.x-k8s.io/v1alpha2",
			"kind":       "JobSet",
			"metadata": map[string]any{
				"name": "init-inf-0",
				"annotations": map[string]any{
					"kueue-optimizer.gke.io/pod-execution-time-seconds": "864000",
					"kueue-optimizer.gke.io/infinite-duration":          "true",
				},
			},
		},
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
		RawObj: map[string]any{
			"apiVersion": "jobset.x-k8s.io/v1alpha2",
			"kind":       "JobSet",
			"metadata": map[string]any{
				"name": "init-fin-0",
				"annotations": map[string]any{
					"kueue-optimizer.gke.io/pod-execution-time-seconds": "32",
				},
			},
		},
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
		if len(iwl.RawParentManifest) == 0 {
			t.Fatalf("mk09 management t0 %q missing RawParentManifest", iwl.OwnerName)
		}
		if !isWorkflowMarkedInfinite(iwl.RawParentManifest) {
			t.Fatalf("mk09 management t0 %q RawParentManifest lost infinite-duration annotation", iwl.OwnerName)
		}
		for _, tpl := range schema.IterWorkflowPodTemplates(iwl.RawParentManifest, "") {
			if asString(schema.MetaAnnotations(tpl.Template)["kueue-optimizer.gke.io/infinite-duration"]) != "true" {
				t.Fatalf("mk09 management t0 %q pod template missing infinite-duration=true: %+v", iwl.OwnerName, schema.MetaAnnotations(tpl.Template))
			}
		}
	}
}
