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

package metrics

import (
	"math"
	"testing"

	corev1 "k8s.io/api/core/v1"
)

func TestFailedFinishConditionR2_17AndZeroFailedRegex(t *testing.T) {
	if !IsFailedFinishCondition("JobFinished", "Job has reached the specified backoff limit") {
		t.Errorf("#17 backoff limit should be failed finish")
	}
	if !IsFailedFinishCondition("Succeeded", "Pods succeeded: 0/2") {
		t.Errorf("#17 Pods succeeded: 0/2 should be failed finish")
	}
	if IsFailedFinishCondition("JobFinished", "failover-test completed (0 failed)") {
		t.Errorf("R4 'failover-test completed (0 failed)' must NOT be marked failed")
	}
	if IsFailedFinishCondition("JobFinished", "Job finished successfully") {
		t.Errorf("positive JobFinished success must NOT be marked failed")
	}

	// #17 GC-recovered failed job (pods=[]) -> excluded_interrupted.
	wlFail := makeWorkload("wl-fail", "ai-lab",
		[]any{makePodSet("main", 1, "4", nil, nil)},
		[]any{
			map[string]any{"type": "Admitted", "status": "True", "lastTransitionTime": iso(100)},
			map[string]any{"type": "Finished", "status": "True", "reason": "JobFinished", "message": "Job reached deadline exceeded", "lastTransitionTime": iso(150)},
		},
		nil, nil,
	)
	if c := ClassifyWorkloadForSaturation(wlFail, nil, 100, 200); c.Outcome != "excluded_interrupted" {
		t.Errorf("#17 failed JobFinished: want excluded_interrupted, got %+v", c)
	}
}

func TestSaturationC35C36R2_19AndSurgeCapping(t *testing.T) {
	// C35: replaced failed pod keeps Workload qualifying with per-Pod crediting (replacement starts at 140).
	wlRep := makeWorkload("wl-rep", "ai-lab",
		[]any{makePodSet("main", 2, "2", nil, nil)},
		[]any{map[string]any{"type": "Admitted", "status": "True", "lastTransitionTime": iso(100)}},
		nil, nil,
	)
	podsRep := []map[string]any{
		{"metadata": map[string]any{"name": "p1", "uid": "u1"}, "status": map[string]any{"phase": "Running", "startTime": iso(100)}},
		{"metadata": map[string]any{"name": "p2-bad", "uid": "u2"}, "status": map[string]any{"phase": "Failed", "startTime": iso(100)}},
		{"metadata": map[string]any{"name": "p2-ok", "uid": "u3"}, "status": map[string]any{"phase": "Running", "startTime": iso(140)}},
	}
	clsRep := ClassifyWorkloadForSaturation(wlRep, podsRep, 100, 200)
	// p1: 2*100 = 200; p2-ok: 2*60 = 120 -> 320 core-s
	if clsRep.Outcome != "active_at_end" || math.Abs(clsRep.EffResSec["cpu"]-320.0) > 1e-6 {
		t.Errorf("C35 replaced failed pod: want active_at_end cpu=320, got %+v", clsRep)
	}

	// R4: Deployment surge pods (3 active Running pods on count=2) capped at count=2 (100% of 2 pods),
	// while multi-wave Succeeded pods are never truncated.
	wlSurge := makeWorkload("wl-surge", "ai-lab",
		[]any{makePodSet("main", 2, "2", nil, nil)},
		[]any{map[string]any{"type": "Admitted", "status": "True", "lastTransitionTime": iso(100)}},
		nil, nil,
	)
	surgePods := []map[string]any{
		{"metadata": map[string]any{"name": "r1", "uid": "r1"}, "status": map[string]any{"phase": "Running", "startTime": iso(100)}},
		{"metadata": map[string]any{"name": "r2", "uid": "r2"}, "status": map[string]any{"phase": "Running", "startTime": iso(100)}},
		{"metadata": map[string]any{"name": "r3-term", "uid": "r3", "deletionTimestamp": iso(195)}, "status": map[string]any{"phase": "Running", "startTime": iso(100)}},
		// Completed wave pod is NOT truncated!
		{"metadata": map[string]any{"name": "s1", "uid": "s1"}, "status": map[string]any{"phase": "Succeeded", "startTime": iso(100), "containerStatuses": []any{map[string]any{"state": map[string]any{"terminated": map[string]any{"finishedAt": iso(120)}}}}}},
	}
	clsSurge := ClassifyWorkloadForSaturation(wlSurge, surgePods, 100, 200)
	// 2 capped Running pods * 2 cpu * 100s = 400; plus 1 Succeeded wave pod * 2 cpu * 20s = 40 -> 440
	if clsSurge.Outcome != "active_at_end" || math.Abs(clsSurge.EffResSec["cpu"]-440.0) > 1e-6 {
		t.Errorf("R4 surge cap + wave preservation: want cpu=440, got %+v", clsSurge)
	}

	// R4: unfinished Workload with 1/3 Succeeded pods stays active_at_end crediting only 1 pod.
	wlPartial := makeWorkload("wl-part", "ai-lab",
		[]any{makePodSet("main", 3, "2", nil, nil)},
		[]any{map[string]any{"type": "Admitted", "status": "True", "lastTransitionTime": iso(100)}},
		nil, nil,
	)
	partPods := []map[string]any{
		{"metadata": map[string]any{"name": "s1", "uid": "s1"}, "status": map[string]any{"phase": "Succeeded", "startTime": iso(100), "containerStatuses": []any{map[string]any{"state": map[string]any{"terminated": map[string]any{"finishedAt": iso(150)}}}}}},
	}
	clsPart := ClassifyWorkloadForSaturation(wlPartial, partPods, 100, 200)
	if clsPart.Outcome != "active_at_end" || math.Abs(clsPart.EffResSec["cpu"]-100.0) > 1e-6 {
		t.Errorf("R4 unfinished 1/3 Succeeded: want active_at_end cpu=100, got %+v", clsPart)
	}

	// #19: Kubeflow replica-type case-insensitive matching + containerStatuses[].startedAt fallback + standalone Pod/train isolation.
	kfPod := map[string]any{
		"metadata": map[string]any{
			"name":      "kf-master-0",
			"namespace": "ai-lab",
			"labels":    map[string]any{"training.kubeflow.org/replica-type": "Master"},
		},
		"status": map[string]any{
			"phase": "Running",
			"containerStatuses": []any{
				map[string]any{"state": map[string]any{"running": map[string]any{"startedAt": iso(130)}}},
			},
		},
	}
	kfPodTyped := decodeTypedPod(kfPod)
	if !podMatchesPodSetTyped(kfPodTyped, "master") {
		t.Errorf("#19 Kubeflow replica-type case-insensitive match failed")
	}
	if st := resolveTypedPodStartEpoch(kfPodTyped, 100, 0); st != 130 {
		t.Errorf("#19 containerStatuses[].startedAt fallback: want 130, got %v", st)
	}

	// Standalone Pod/train must NOT be indexed into podsByWLKey for Job/train!
	standalonePod := map[string]any{
		"metadata": map[string]any{"name": "train", "namespace": "ai-lab"},
		"status":   map[string]any{"phase": "Running", "startTime": iso(100)},
	}
	byWL, byName, _ := partitionAndIndexTypedPods([]corev1.Pod{*decodeTypedPod(standalonePod)})
	if len(byWL[NamespacedKey{Namespace: "ai-lab", Name: "train"}]) != 0 {
		t.Errorf("#19 standalone Pod/train leaked into podsByWLKey")
	}
	if len(byName[NamespacedKey{Namespace: "ai-lab", Name: "train"}]) != 1 {
		t.Errorf("#19 standalone Pod/train missing from podsByPodName")
	}

	// Indexed Job hot-swap retry dedup is order-independent (Succeeded > non-terminating > newer).
	retryA := map[string]any{
		"metadata": map[string]any{"name": "j-0-old", "uid": "u1", "annotations": map[string]any{LabelJobCompletionIndex: "0"}, "creationTimestamp": iso(100)},
		"status":   map[string]any{"phase": "Running", "startTime": iso(100)},
	}
	retryB := map[string]any{
		"metadata": map[string]any{"name": "j-0-new", "uid": "u2", "labels": map[string]any{LabelJobCompletionIndex: "0"}, "creationTimestamp": iso(120)},
		"status":   map[string]any{"phase": "Succeeded", "startTime": iso(120)},
	}
	d1 := distinctTypedPodSetPods(decodeTypedPodSlice([]map[string]any{retryA, retryB}), "main", true, phaseRunningOrSucceeded)
	d2 := distinctTypedPodSetPods(decodeTypedPodSlice([]map[string]any{retryB, retryA}), "main", true, phaseRunningOrSucceeded)
	if len(d1) != 1 || len(d2) != 1 || d1[0].Name != "j-0-new" || d2[0].Name != "j-0-new" {
		t.Errorf("order-independent Indexed dedup failed: d1=%v d2=%v", d1, d2)
	}
}
