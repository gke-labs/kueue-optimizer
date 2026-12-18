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

package schema

import (
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func f64Ptr(v float64) *float64 { return &v }
func intPtr(v int) *int         { return &v }

func TestParseInterruptedDurationOverrideAndLookup(t *testing.T) {
	ov, err := ParseInterruptedDurationOverride("45s")
	if err != nil || ov == nil || ov.GlobalDurationSec == nil || *ov.GlobalDurationSec != 45.0 {
		t.Fatalf("scalar override = (%+v, %v)", ov, err)
	}
	if got, ok := ov.Lookup("ns", "Job", "j1", "wl1"); !ok || got != 45.0 {
		t.Errorf("Lookup global = (%v, %v)", got, ok)
	}

	ovPairs, err := ParseInterruptedDurationOverride("Job/ns/j1=100s,ns/j1=80s,j1=60s,ns/wl1=50s,wl1=40s,*=30s")
	if err != nil {
		t.Fatalf("pairs override error: %v", err)
	}
	if got, _ := ovPairs.Lookup("ns", "Job", "j1", "wl1"); got != 100.0 {
		t.Errorf("priority 1 = %v, want 100", got)
	}
	if got, _ := ovPairs.Lookup("ns", "JobSet", "j1", "wl1"); got != 80.0 {
		t.Errorf("priority 2 = %v, want 80", got)
	}
	if got, _ := ovPairs.Lookup("other", "JobSet", "j1", "wl1"); got != 60.0 {
		t.Errorf("priority 3 = %v, want 60", got)
	}
	if got, _ := ovPairs.Lookup("ns", "Job", "other", "wl1"); got != 50.0 {
		t.Errorf("priority 4 = %v, want 50", got)
	}
	if got, _ := ovPairs.Lookup("other", "Job", "other", "wl1"); got != 40.0 {
		t.Errorf("priority 5 = %v, want 40", got)
	}
	if got, _ := ovPairs.Lookup("other", "Job", "other", "other"); got != 30.0 {
		t.Errorf("priority wildcard = %v, want 30", got)
	}

	tmpDir := t.TempDir()
	ovFile := filepath.Join(tmpDir, "overrides.json")
	if err := os.WriteFile(ovFile, []byte(`{"team-a/job-1": "2m"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	fromFile, err := ParseInterruptedDurationOverride("@" + ovFile)
	if err != nil {
		t.Fatalf("file override error: %v", err)
	}
	if got, ok := fromFile.Lookup("team-a", "Job", "job-1", ""); !ok || got != 120.0 {
		t.Errorf("file override lookup = (%v, %v), want 120", got, ok)
	}
	fromInline, err := ParseInterruptedDurationOverride(`{"w1": 90}`)
	if err != nil {
		t.Fatalf("inline JSON override error: %v", err)
	}
	if got, ok := fromInline.Lookup("ns", "Job", "w1", ""); !ok || got != 90.0 {
		t.Errorf("inline override lookup = (%v, %v)", got, ok)
	}

	for _, bad := range []any{
		math.NaN(), math.Inf(1), 0, -5.0, true, "=10s",
		map[string]any{"w1": true},
		map[string]any{"w1": math.NaN()},
		map[string]any{"": 10},
		"@" + filepath.Join(tmpDir, "missing.json"),
	} {
		if _, err := ParseInterruptedDurationOverride(bad); err == nil {
			t.Errorf("ParseInterruptedDurationOverride(%#v) expected error", bad)
		}
	}
}

func TestIndexExecutionTimesAndResolveDurationPrecedence(t *testing.T) {
	tmpDir := t.TempDir()
	etPath := filepath.Join(tmpDir, "execution-time.json")
	lines := []string{
		`{"timestamp":"2026-10-30T12:00:00Z","eventType":"Admitted","payload":{"workloadName":"wl-full","namespace":"ai","ownerKind":"JobSet","ownerName":"js1","localQueueName":"lq1","clusterQueueName":"cq1","assignedClusterName":"w1","prebuiltWorkloadName":"pb-1","priority":100,"creationTime":"2026-10-30T11:59:55Z"}}`,
		`{"timestamp":"2026-10-30T12:01:30Z","eventType":"FullExecution","payload":{"workloadName":"wl-full","namespace":"ai","ownerKind":"JobSet","ownerName":"js1","assignedClusterName":"w2","executionDuration":"1m30s"}}`,
		`{"timestamp":"2026-10-30T12:00:10Z","eventType":"PartialExecution","payload":{"workloadName":"wl-part","namespace":"ai","ownerKind":"Job","ownerName":"j-part","executionDurationSeconds":20.0,"interruptionReason":"Preempted","trueDurationSeconds":40.0,"missingDurationMultiplier":2.0}}`,
		`{"timestamp":"2026-10-30T12:00:20Z","eventType":"PartialExecution","payload":{"workloadName":"wl-fail","namespace":"ai","ownerKind":"Job","ownerName":"j-fail","executionDurationSeconds":25.0,"interruptionReason":"Failed","preempted":false}}`,
		// Second incarnation of JobSet ai/js1 created later.
		`{"timestamp":"2026-10-30T12:10:00Z","eventType":"Admitted","payload":{"workloadName":"wl-full-2","namespace":"ai","ownerKind":"JobSet","ownerName":"js1","creationTime":"2026-10-30T12:09:58Z"}}`,
		`{"timestamp":"2026-10-30T12:12:00Z","eventType":"FullExecution","payload":{"workloadName":"wl-full-2","namespace":"ai","ownerKind":"JobSet","ownerName":"js1","executionDurationSeconds":120.0}}`,
	}
	if err := os.WriteFile(etPath, []byte(joinLines(lines)), 0o600); err != nil {
		t.Fatal(err)
	}

	idx, err := IndexExecutionTimes(etPath, false, true)
	if err != nil {
		t.Fatalf("IndexExecutionTimes failed: %v", err)
	}
	if idx.TotalEvents != 6 || idx.AdmittedEvents != 2 || idx.PartialEvents != 2 || idx.FullEvents != 2 {
		t.Fatalf("event counts mismatch: %+v", idx)
	}

	w1 := idx.Lookup("ai", "JobSet", "js1", nil)
	if w1 == nil || w1.WorkloadName != "wl-full" {
		t.Fatalf("Lookup first incarnation = %+v", w1)
	}
	if !slices.Equal(w1.AssignedClusterHistory, []string{"w1", "w2"}) || w1.InitialAssignedClusterName() != "w1" || w1.AssignedClusterName != "w2" {
		t.Errorf("cluster history = %v initial=%q latest=%q", w1.AssignedClusterHistory, w1.InitialAssignedClusterName(), w1.AssignedClusterName)
	}
	if idx.Lookup("ai", "Pod", "pb-1", nil) != w1 {
		t.Errorf("ByPrebuiltWorkloadName lookup failed")
	}
	if idx.Lookup("ai", "Job", "child-job", &LookupOptions{ParentJobSetName: "js1"}) != w1 {
		t.Errorf("parent JobSet fallback lookup failed")
	}
	ep2, _, _ := ParseRFC3339Epoch("2026-10-30T12:09:59Z", true)
	w2 := idx.Lookup("ai", "JobSet", "js1", &LookupOptions{CreationEpoch: &ep2})
	if w2 == nil || w2.WorkloadName != "wl-full-2" {
		t.Errorf("SelectIncarnation by creationEpoch = %+v, want wl-full-2", w2)
	}
	w2ByIdx := idx.Lookup("ai", "JobSet", "js1", &LookupOptions{IncarnationIndex: intPtr(1)})
	if w2ByIdx == nil || w2ByIdx.WorkloadName != "wl-full-2" {
		t.Errorf("SelectIncarnation by index = %+v, want wl-full-2", w2ByIdx)
	}

	// Precedence chain for interrupted-only workloads.
	durFull, found, err := idx.ResolveDurationSec("ai", "JobSet", "js1", 10.0, nil, nil)
	if err != nil || !found || durFull != 90.0 {
		t.Errorf("FullExecution duration = (%v, %v, %v), want 90", durFull, found, err)
	}
	ov50, _ := ParseInterruptedDurationOverride("50s")
	if dur, _, err := idx.ResolveDurationSec("ai", "Job", "j-part", 10.0, nil, &ResolveDurationOptions{InterruptedDurationOverride: ov50}); err != nil || dur != 50.0 {
		t.Errorf("tier 1 CLI override = (%v, %v), want 50", dur, err)
	}
	ovBad, _ := ParseInterruptedDurationOverride("20s")
	if _, _, err := idx.ResolveDurationSec("ai", "Job", "j-part", 10.0, nil, &ResolveDurationOptions{InterruptedDurationOverride: ovBad}); err == nil {
		t.Errorf("expected error when override <= observed partial")
	}
	if dur, _, err := idx.ResolveDurationSec("ai", "Job", "j-part", 10.0, nil, nil); err != nil || dur != 40.0 {
		t.Errorf("tier 2 schema trueDurationSeconds = (%v, %v), want 40", dur, err)
	}
	// Clear trueDurationSeconds to test tiers 3, 4, 5.
	wPart := idx.Lookup("ai", "Job", "j-part", nil)
	wPart.TrueDurationSec = nil
	if dur, err := wPart.ResolvedDurationSec(10.0, &ResolveDurationOptions{InterruptedDurationMultiplier: f64Ptr(3.0)}); err != nil || dur != 60.0 {
		t.Errorf("tier 3 CLI multiplier = (%v, %v), want 60", dur, err)
	}
	if _, err := wPart.ResolvedDurationSec(10.0, &ResolveDurationOptions{InterruptedDurationMultiplier: f64Ptr(1.0)}); err == nil {
		t.Errorf("expected error for multiplier <= 1.0")
	}
	if dur, err := wPart.ResolvedDurationSec(10.0, nil); err != nil || dur != 40.0 {
		t.Errorf("tier 4 schema multiplier = (%v, %v), want 40", dur, err)
	}
	wPart.MissingDurationMultiplier = nil
	if dur, err := wPart.ResolvedDurationSec(10.0, nil); err != nil || dur != 30.0 {
		t.Errorf("tier 5 default 1.5x external = (%v, %v), want 30", dur, err)
	}
	// Self-terminal Failed exit uses 1.0x unless overridden.
	if dur, _, err := idx.ResolveDurationSec("ai", "Job", "j-fail", 10.0, nil, nil); err != nil || dur != 25.0 {
		t.Errorf("Failed exit 1.0x = (%v, %v), want 25", dur, err)
	}
	wFail := idx.Lookup("ai", "Job", "j-fail", nil)
	if wFail == nil || wFail.TerminalEndEpoch == nil || len(wFail.RequeueableInterruptedEpochs) != 0 || len(wFail.PreemptedEpochs) != 0 {
		t.Errorf("Failed exit epoch classification mismatch: %+v", wFail)
	}

	// strictTimestamps rejects disallowed eventType and missing timestamp.
	badEvPath := filepath.Join(tmpDir, "bad-ev.json")
	if err := os.WriteFile(badEvPath, []byte(`{"timestamp":"2026-10-30T12:00:00Z","eventType":"Bogus","payload":{}}`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := IndexExecutionTimes(badEvPath, false, true); err == nil {
		t.Errorf("expected strict error for disallowed execution eventType")
	}
	if err := os.WriteFile(badEvPath, []byte(`{"eventType":"Admitted","payload":{}}`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := IndexExecutionTimes(badEvPath, false, true); err == nil {
		t.Errorf("expected strict error for missing timestamp")
	}
}

func TestExtractPodSpecResourcesAndTemplates(t *testing.T) {
	// Native sidecar (KEP-753) + sequential init + regular container + KEP-2837 pod-level resources + overhead.
	pSpec := map[string]any{
		"initContainers": []any{
			map[string]any{
				"name":          "sidecar",
				"restartPolicy": "Always",
				"resources":     map[string]any{"requests": map[string]any{"cpu": "1", "memory": "2Gi"}},
			},
			map[string]any{
				"name":      "setup",
				"resources": map[string]any{"requests": map[string]any{"cpu": "5", "memory": "1Gi"}},
			},
		},
		"containers": []any{
			map[string]any{
				"name": "app",
				"resources": map[string]any{
					"requests": map[string]any{"cpu": "2", "memory": "4Gi"},
					"limits":   map[string]any{"google.com/tpu": "4", "ephemeral-storage": "10Gi"},
				},
			},
		},
		"overhead": map[string]any{"cpu": "500m", "memory": "1Gi"},
	}
	reqs := ExtractPodSpecResources(pSpec, false)
	// init peak cpu = 1 (sidecar) + 5 (setup) = 6 > app (1+2=3); +0.5 overhead = 6.5
	// app memory = 2 (sidecar) + 4 (app) = 6 > init peak (2+1=3); +1 overhead = 7
	// tpu = 4 from limits; ephemeral-storage excluded
	if reqs["cpu"] != 6.5 || reqs["memory"] != 7.0 || reqs["google.com/tpu"] != 4.0 {
		t.Errorf("ExtractPodSpecResources = %v", reqs)
	}
	if _, hasEph := reqs["ephemeral-storage"]; hasEph {
		t.Errorf("expected ephemeral-storage excluded by default")
	}

	// KEP-2837: container zero cpu prevents pod-level limit from overriding cpu, while pod-level request overrides memory.
	podLevelSpec := map[string]any{
		"containers": []any{
			map[string]any{"name": "c", "resources": map[string]any{"requests": map[string]any{"cpu": "0"}}},
		},
		"resources": map[string]any{
			"requests": map[string]any{"memory": "8Gi"},
			"limits":   map[string]any{"cpu": "4", "memory": "16Gi", "hugepages-2Mi": "1Gi"},
		},
	}
	plReqs := ExtractPodSpecResources(podLevelSpec, false)
	if plReqs["cpu"] != 0.0 || plReqs["memory"] != 8.0 || plReqs["hugepages-2Mi"] != float64(1<<30) {
		t.Errorf("KEP-2837 pod-level resources = %v", plReqs)
	}

	// Zero-replica preservation and RayCluster numOfHosts + RayService + LWS + JobSet + Kindless.
	podTpl := map[string]any{"spec": map[string]any{"containers": []any{map[string]any{"name": "c", "resources": map[string]any{"requests": map[string]any{"cpu": "2"}}}}}}
	rayCluster := map[string]any{
		"kind": "RayCluster",
		"spec": map[string]any{
			"headGroupSpec": map[string]any{"template": podTpl},
			"workerGroupSpecs": []any{
				map[string]any{"groupName": "zero", "replicas": 0, "numOfHosts": 2, "template": podTpl},
				map[string]any{"groupName": "tpu", "replicas": 2, "numOfHosts": 4, "template": podTpl},
			},
		},
	}
	tpls := IterWorkflowPodTemplates(rayCluster, "")
	if len(tpls) != 3 || tpls[0].Replicas != 1 || tpls[1].Replicas != 0 || tpls[2].Replicas != 8 {
		t.Fatalf("RayCluster templates = %+v", tpls)
	}
	totPods, totReqs, sample := ExtractWorkflowPodsAndRequests(rayCluster, "")
	if totPods != 9 || totReqs["cpu"] != 18.0 || totReqs["pods"] != 9.0 || sample["cpu"] != 2.0 {
		t.Errorf("RayCluster totals = (%d, %v, %v)", totPods, totReqs, sample)
	}
	shapes := ExtractWorkflowPodSetShapes(rayCluster, "")
	if len(shapes) != 2 || shapes[0].PodSetName != "head" || shapes[1].PodSetName != "tpu" || shapes[1].PodCount != 8 {
		t.Errorf("ExtractWorkflowPodSetShapes = %+v", shapes)
	}

	lws := map[string]any{
		"kind": "LeaderWorkerSet",
		"spec": map[string]any{
			"replicas": 2,
			"leaderWorkerTemplate": map[string]any{
				"size":           1,
				"leaderTemplate": podTpl,
				"workerTemplate": podTpl,
			},
		},
	}
	lwsTpls := IterWorkflowPodTemplates(lws, "")
	if len(lwsTpls) != 2 || lwsTpls[0].PodSetName != "leader" || lwsTpls[0].Replicas != 2 || lwsTpls[1].PodSetName != "worker" || lwsTpls[1].Replicas != 0 {
		t.Errorf("LWS size=1 templates = %+v", lwsTpls)
	}

	if !HasKueueQueueOrDomain(map[string]any{"metadata": map[string]any{"labels": map[string]any{"kueue.x-k8s.io/queue-name": "lq1"}}}, "", false) {
		t.Errorf("HasKueueQueueOrDomain expected true for queue label")
	}
	if HasKueueQueueOrDomain(map[string]any{}, "<none>", true) {
		t.Errorf("HasKueueQueueOrDomain expected false for <none> sentinel when ignored")
	}

	// Remaining workflow kinds: JobSet, Job, Deployment, StatefulSet, ReplicaSet, RayJob, RayService, Workload, Pod, kindless.
	kindCases := []struct {
		name      string
		obj       map[string]any
		wantCount int
		wantPods  int
	}{
		{"JobSet", map[string]any{"kind": "JobSet", "spec": map[string]any{"replicatedJobs": []any{
			map[string]any{"name": "w", "replicas": 2, "template": map[string]any{"spec": map[string]any{"parallelism": 3, "template": podTpl}}},
		}}}, 1, 6},
		{"JobSequentialDefaultParallelism", map[string]any{"kind": "Job", "spec": map[string]any{"completions": 4, "template": podTpl}}, 1, 1},
		{"JobExplicitParallelism", map[string]any{"kind": "Job", "spec": map[string]any{"parallelism": 4, "completions": 4, "template": podTpl}}, 1, 4},
		{"Deployment", map[string]any{"kind": "Deployment", "spec": map[string]any{"replicas": 3, "template": podTpl}}, 1, 3},
		{"StatefulSet", map[string]any{"kind": "StatefulSet", "spec": map[string]any{"replicas": 2, "template": podTpl}}, 1, 2},
		{"ReplicaSet", map[string]any{"kind": "ReplicaSet", "spec": map[string]any{"replicas": 5, "template": podTpl}}, 1, 5},
		{"LWSNoLeader", map[string]any{"kind": "LeaderWorkerSet", "spec": map[string]any{"replicas": 2, "leaderWorkerTemplate": map[string]any{"size": 3, "workerTemplate": podTpl}}}, 1, 6},
		{"RayJob", map[string]any{"kind": "RayJob", "spec": map[string]any{"submitterPodTemplate": podTpl, "rayClusterSpec": map[string]any{"headGroupSpec": map[string]any{"template": podTpl}}}}, 2, 2},
		{"RayService", map[string]any{"kind": "RayService", "spec": map[string]any{"rayClusterConfig": map[string]any{"headGroupSpec": map[string]any{"template": podTpl}}}}, 1, 1},
		{"Workload", map[string]any{"kind": "Workload", "spec": map[string]any{"podSets": []any{map[string]any{"name": "ps0", "count": 4, "template": podTpl}}}}, 1, 4},
		{"Pod", map[string]any{"kind": "Pod", "metadata": map[string]any{"name": "p1"}, "spec": podTpl["spec"]}, 1, 1},
		{"Kindless", map[string]any{"spec": map[string]any{"parallelism": 2, "template": podTpl}}, 1, 2},
	}
	for _, tc := range kindCases {
		gotTpls := IterWorkflowPodTemplates(tc.obj, "")
		gotPods, _, _ := ExtractWorkflowPodsAndRequests(tc.obj, "")
		if len(gotTpls) != tc.wantCount || gotPods != tc.wantPods {
			t.Errorf("kind %s: len=%d pods=%d, want len=%d pods=%d", tc.name, len(gotTpls), gotPods, tc.wantCount, tc.wantPods)
		}
	}
}

func TestFilterInitialScrapedPodsAndBuildTopologyAssignment(t *testing.T) {
	// Parent/child detection & NotAdmitted admission epochs.
	jsObj := &unstructured.Unstructured{Object: map[string]any{"kind": "JobSet", "metadata": map[string]any{"name": "js-queued", "namespace": "ns1"}}}
	wfEvents := []WorkflowEvent{
		{EventType: "New", Timestamp: "2026-10-30T12:00:00Z", WorkloadState: "NotAdmitted", Payload: WorkflowPayload{ObjectKind: "JobSet", Namespace: "ns1", Name: "js-queued", Object: jsObj}},
		{EventType: "Update", Timestamp: "2026-10-30T12:00:10.500Z", WorkloadState: "Admitted", Payload: WorkflowPayload{ObjectKind: "JobSet", Namespace: "ns1", Name: "js-queued", Object: jsObj}},
	}
	parents := CollectKnownParentWorkflowsFromEvents(wfEvents, "")
	childJob := &unstructured.Unstructured{Object: map[string]any{"metadata": map[string]any{"labels": map[string]any{"jobset.sigs.k8s.io/jobset-name": "js-queued"}}}}
	if isChild, js := IsChildWorkflowOwnedByTrackedParentObj(childJob, "Job", "ns1", parents); !isChild || js != "js-queued" {
		t.Errorf("IsChildWorkflowOwnedByTrackedParentObj = (%v, %q)", isChild, js)
	}
	admitByNS, err := CollectNotAdmittedWorkflowAdmitEpochsFromEvents(wfEvents, parents, "", true)
	if err != nil {
		t.Fatalf("CollectNotAdmittedWorkflowAdmitEpochsFromEvents error: %v", err)
	}
	admitEp, _, _ := ParseRFC3339Epoch("2026-10-30T12:00:10.500Z", true)
	if math.Abs(admitByNS["ns1"]-admitEp) > 1e-6 {
		t.Fatalf("admitByNS[ns1] = %v, want %v", admitByNS["ns1"], admitEp)
	}

	// FilterInitialScrapedPods: plain prefix, hashed names, 1s metav1.Time truncation, expired pod.
	t0, _, _ := ParseRFC3339Epoch("2026-10-30T12:00:00Z", true)
	hashedNA := "h-0123456789abcdef0123456789abcdef" // len 34 -> no prefix matching
	podNew := map[NamespaceNameKey]ScrapedPodEvent{
		{Namespace: "ns1", Name: "js-queued-0"}:          {Epoch: t0, Payload: &ScrapedPodPayload{}},                                                  // excluded by plain prefix
		{Namespace: "ns1", Name: "init-ok"}:              {Epoch: t0 + 0.5, Payload: &ScrapedPodPayload{}},                                            // kept (< admitEp and <= windowEnd)
		{Namespace: "ns1", Name: "hashed-same-sec-post"}: {Epoch: admitEp + 0.2, Payload: &ScrapedPodPayload{SchedulingTime: "2026-10-30T12:00:10Z"}}, // floor(admitEp)==12:00:10 -> NOT < secFloorAdmit -> excluded
		{Namespace: "ns1", Name: "hashed-earlier-sched"}: {Epoch: admitEp + 2.0, Payload: &ScrapedPodPayload{SchedulingTime: "2026-10-30T12:00:09Z"}}, // sched < floor(admitEp) and <= effStart -> kept
		{Namespace: "ns1", Name: "expired-pod"}:          {Epoch: t0, Payload: &ScrapedPodPayload{}},                                                  // deleted <= effectiveStart -> expired++
		{Namespace: "ns1", Name: hashedNA + "-extra"}:    {Epoch: t0, Payload: &ScrapedPodPayload{}},                                                  // NOT excluded by prefix because hashedNA is h-<32hex>
	}
	podDel := map[NamespaceNameKey]float64{
		{Namespace: "ns1", Name: "expired-pod"}: t0 + 5.0,
	}
	qual, expired, err := FilterInitialScrapedPods(podNew, podDel, FilterInitialScrapedPodsOptions{
		T0Epoch:                  t0,
		EffectiveStartEpoch:      t0 + 10.0,
		InitialWindowSec:         f64Ptr(1.0),
		NotAdmittedWorkflowNames: []NamespaceNameKey{{Namespace: "ns1", Name: "js-queued"}, {Namespace: "ns1", Name: hashedNA}},
		EarliestAdmitByNS:        admitByNS,
		StrictTimestamps:         true,
	})
	if err != nil {
		t.Fatalf("FilterInitialScrapedPods error: %v", err)
	}
	if expired != 1 {
		t.Errorf("expired = %d, want 1", expired)
	}
	var gotNames []string
	for _, p := range qual {
		gotNames = append(gotNames, p.PodName)
	}
	wantNames := []string{hashedNA + "-extra", "hashed-earlier-sched", "init-ok"}
	if !slices.Equal(gotNames, wantNames) {
		t.Errorf("qualifying pods = %v, want %v", gotNames, wantNames)
	}

	// Enriched linkage + PodIncarnations multi-incarnation filtering (and input slice non-mutation).
	incIn := []ScrapedPodEntry{
		{Namespace: "ns1", PodName: "p-recycled", EvEpoch: t0 + 0.2, Payload: &ScrapedPodPayload{OwnerName: "ok-owner"}, DeleteEpoch: f64Ptr(t0 + 20.0)},
		{Namespace: "ns1", PodName: "p-recycled", EvEpoch: t0, Payload: &ScrapedPodPayload{OwnerName: "na-owner"}},
		{Namespace: "ns1", PodName: "p-recycled", EvEpoch: t0 + 0.1, Payload: &ScrapedPodPayload{OwnerName: "ok-owner"}, DeleteEpoch: f64Ptr(t0 + 2.0)},
	}
	incQual, incExp, err := FilterInitialScrapedPods(nil, nil, FilterInitialScrapedPodsOptions{
		T0Epoch:                  t0,
		EffectiveStartEpoch:      t0 + 5.0,
		NotAdmittedWorkflowNames: []NamespaceNameKey{{Namespace: "ns1", Name: "na-owner"}},
		PodIncarnations:          incIn,
	})
	if err != nil || incExp != 1 || len(incQual) != 1 || incQual[0].EvEpoch != t0+0.2 {
		t.Errorf("PodIncarnations filter = (%+v, expired=%d, err=%v)", incQual, incExp, err)
	}
	if incIn[0].EvEpoch != t0+0.2 {
		t.Errorf("FilterInitialScrapedPods mutated caller PodIncarnations slice")
	}

	// BuildTopologyAssignment: hostname shortcut + multi-level universal/individual compression.
	nodes := map[string]*corev1.Node{
		"n1": {ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"zone": "us-a", "rack": "r1", "kubernetes.io/hostname": "n1"}}},
		"n2": {ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"zone": "us-a", "rack": "r2", "kubernetes.io/hostname": "n2"}}},
	}
	taHost := BuildTopologyAssignment([]string{"n2", "n1", "n2"}, []string{"zone", "rack", "kubernetes.io/hostname"}, nodes)
	if taHost == nil {
		t.Fatalf("BuildTopologyAssignment(hostname) returned nil")
	}
	rawHost, _ := json.Marshal(taHost)
	wantHost := `{"levels":["kubernetes.io/hostname"],"slices":[{"domainCount":2,"valuesPerLevel":[{"individual":{"roots":["n2","n1"]}}],"podCounts":{"individual":[2,1]}}]}`
	if string(rawHost) != wantHost {
		t.Errorf("taHost JSON =\n%s\nwant:\n%s", string(rawHost), wantHost)
	}

	taRack := BuildTopologyAssignment([]string{"n1", "n2"}, []string{"zone", "rack"}, nodes)
	rawRack, _ := json.Marshal(taRack)
	wantRack := `{"levels":["zone","rack"],"slices":[{"domainCount":2,"valuesPerLevel":[{"universal":"us-a"},{"individual":{"roots":["r1","r2"]}}],"podCounts":{"universal":1}}]}`
	if string(rawRack) != wantRack {
		t.Errorf("taRack JSON =\n%s\nwant:\n%s", string(rawRack), wantRack)
	}
	if got := BuildTopologyAssignment([]string{"n1"}, []string{"missing-label"}, nodes); got != nil {
		t.Errorf("BuildTopologyAssignment missing label expected nil, got %v", got)
	}
	if !reflect.DeepEqual(taRack.Levels, []string{"zone", "rack"}) {
		t.Errorf("taRack levels = %#v", taRack.Levels)
	}
}

func joinLines(lines []string) string {
	out := ""
	for _, l := range lines {
		out += l + "\n"
	}
	return out
}
