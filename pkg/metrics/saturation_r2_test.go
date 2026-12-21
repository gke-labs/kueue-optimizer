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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func TestFailedFinishConditionR2_17AndZeroFailedRegex(t *testing.T) {
	if !schema.IsFailedFinishCondition("JobFinished", "Job has reached the specified backoff limit") {
		t.Errorf("#17 backoff limit should be failed finish")
	}
	if !schema.IsFailedFinishCondition("Succeeded", "Pods succeeded: 0/2") {
		t.Errorf("#17 Pods succeeded: 0/2 should be failed finish")
	}
	if schema.IsFailedFinishCondition("JobFinished", "failover-test completed (0 failed)") {
		t.Errorf("R4 'failover-test completed (0 failed)' must NOT be marked failed")
	}
	if schema.IsFailedFinishCondition("JobFinished", "Job finished successfully") {
		t.Errorf("positive JobFinished success must NOT be marked failed")
	}

	// #17 GC-recovered failed job (pods=[]) -> excluded_interrupted.
	wlFail := makeWorkload("wl-fail", "ai-lab",
		[]kueuev1beta2.PodSet{makePodSet("main", 1, "4", nil, nil)},
		[]metav1.Condition{
			makeCond("Admitted", metav1.ConditionTrue, 100, "", ""),
			makeCond("Finished", metav1.ConditionTrue, 150, "JobFinished", "Job reached deadline exceeded"),
		},
	)
	if c := ClassifyWorkloadForSaturation(&wlFail, nil, 100, 200); c.Outcome != "excluded_interrupted" {
		t.Errorf("#17 failed JobFinished: want excluded_interrupted, got %+v", c)
	}
}

func TestSaturationC35C36R2_19AndSurgeCapping(t *testing.T) {
	// C35: replaced failed pod keeps Workload qualifying with per-Pod crediting (replacement starts at 140).
	wlRep := makeWorkload("wl-rep", "ai-lab",
		[]kueuev1beta2.PodSet{makePodSet("main", 2, "2", nil, nil)},
		[]metav1.Condition{makeCond("Admitted", metav1.ConditionTrue, 100, "", "")},
	)
	podsRep := []*corev1.Pod{
		{ObjectMeta: metav1.ObjectMeta{Name: "p1", UID: types.UID("u1")}, Status: corev1.PodStatus{Phase: corev1.PodRunning, StartTime: epochTimePtr(100)}},
		{ObjectMeta: metav1.ObjectMeta{Name: "p2-bad", UID: types.UID("u2")}, Status: corev1.PodStatus{Phase: corev1.PodFailed, StartTime: epochTimePtr(100)}},
		{ObjectMeta: metav1.ObjectMeta{Name: "p2-ok", UID: types.UID("u3")}, Status: corev1.PodStatus{Phase: corev1.PodRunning, StartTime: epochTimePtr(140)}},
	}
	clsRep := ClassifyWorkloadForSaturation(&wlRep, podsRep, 100, 200)
	// p1: 2*100 = 200; p2-ok: 2*60 = 120 -> 320 core-s
	if clsRep.Outcome != "active_at_end" || math.Abs(clsRep.EffResSec["cpu"]-320.0) > 1e-6 {
		t.Errorf("C35 replaced failed pod: want active_at_end cpu=320, got %+v", clsRep)
	}

	// R4: Deployment surge pods (3 active Running pods on count=2) capped at count=2 (100% of 2 pods),
	// while multi-wave Succeeded pods are never truncated.
	wlSurge := makeWorkload("wl-surge", "ai-lab",
		[]kueuev1beta2.PodSet{makePodSet("main", 2, "2", nil, nil)},
		[]metav1.Condition{makeCond("Admitted", metav1.ConditionTrue, 100, "", "")},
	)
	surgePods := []*corev1.Pod{
		{ObjectMeta: metav1.ObjectMeta{Name: "r1", UID: types.UID("r1")}, Status: corev1.PodStatus{Phase: corev1.PodRunning, StartTime: epochTimePtr(100)}},
		{ObjectMeta: metav1.ObjectMeta{Name: "r2", UID: types.UID("r2")}, Status: corev1.PodStatus{Phase: corev1.PodRunning, StartTime: epochTimePtr(100)}},
		{ObjectMeta: metav1.ObjectMeta{Name: "r3-term", UID: types.UID("r3"), DeletionTimestamp: epochTimePtr(195)}, Status: corev1.PodStatus{Phase: corev1.PodRunning, StartTime: epochTimePtr(100)}},
		// Completed wave pod is NOT truncated!
		{
			ObjectMeta: metav1.ObjectMeta{Name: "s1", UID: types.UID("s1")},
			Status: corev1.PodStatus{
				Phase:     corev1.PodSucceeded,
				StartTime: epochTimePtr(100),
				ContainerStatuses: []corev1.ContainerStatus{
					{State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{FinishedAt: epochTime(120)}}},
				},
			},
		},
	}
	clsSurge := ClassifyWorkloadForSaturation(&wlSurge, surgePods, 100, 200)
	// 2 capped Running pods * 2 cpu * 100s = 400; plus 1 Succeeded wave pod * 2 cpu * 20s = 40 -> 440
	if clsSurge.Outcome != "active_at_end" || math.Abs(clsSurge.EffResSec["cpu"]-440.0) > 1e-6 {
		t.Errorf("R4 surge cap + wave preservation: want cpu=440, got %+v", clsSurge)
	}

	// R4: unfinished Workload with 1/3 Succeeded pods stays active_at_end crediting only 1 pod.
	wlPartial := makeWorkload("wl-part", "ai-lab",
		[]kueuev1beta2.PodSet{makePodSet("main", 3, "2", nil, nil)},
		[]metav1.Condition{makeCond("Admitted", metav1.ConditionTrue, 100, "", "")},
	)
	partPods := []*corev1.Pod{
		{
			ObjectMeta: metav1.ObjectMeta{Name: "s1", UID: types.UID("s1")},
			Status: corev1.PodStatus{
				Phase:     corev1.PodSucceeded,
				StartTime: epochTimePtr(100),
				ContainerStatuses: []corev1.ContainerStatus{
					{State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{FinishedAt: epochTime(150)}}},
				},
			},
		},
	}
	clsPart := ClassifyWorkloadForSaturation(&wlPartial, partPods, 100, 200)
	if clsPart.Outcome != "active_at_end" || math.Abs(clsPart.EffResSec["cpu"]-100.0) > 1e-6 {
		t.Errorf("R4 unfinished 1/3 Succeeded: want active_at_end cpu=100, got %+v", clsPart)
	}

	// #19: Kubeflow replica-type case-insensitive matching + containerStatuses[].startedAt fallback + standalone Pod/train isolation.
	kfPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "kf-master-0",
			Namespace: "ai-lab",
			Labels:    map[string]string{"training.kubeflow.org/replica-type": "Master"},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			ContainerStatuses: []corev1.ContainerStatus{
				{State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: epochTime(130)}}},
			},
		},
	}
	if !podMatchesPodSetTyped(kfPod, "master") {
		t.Errorf("#19 Kubeflow replica-type case-insensitive match failed")
	}
	if st := resolveTypedPodStartEpoch(kfPod, 100, 0); st != 130 {
		t.Errorf("#19 containerStatuses[].startedAt fallback: want 130, got %v", st)
	}

	// Standalone Pod/train must NOT be indexed into podsByWLKey for Job/train!
	standalonePod := corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "train", Namespace: "ai-lab"},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning, StartTime: epochTimePtr(100)},
	}
	byWL, byName, _ := partitionAndIndexTypedPods([]corev1.Pod{standalonePod})
	if len(byWL[NamespacedKey{Namespace: "ai-lab", Name: "train"}]) != 0 {
		t.Errorf("#19 standalone Pod/train leaked into podsByWLKey")
	}
	if len(byName[NamespacedKey{Namespace: "ai-lab", Name: "train"}]) != 1 {
		t.Errorf("#19 standalone Pod/train missing from podsByPodName")
	}

	// Indexed Job hot-swap retry dedup is order-independent (Succeeded > non-terminating > newer).
	retryA := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "j-0-old",
			UID:               types.UID("u1"),
			Annotations:       map[string]string{LabelJobCompletionIndex: "0"},
			CreationTimestamp: epochTime(100),
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, StartTime: epochTimePtr(100)},
	}
	retryB := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "j-0-new",
			UID:               types.UID("u2"),
			Labels:            map[string]string{LabelJobCompletionIndex: "0"},
			CreationTimestamp: epochTime(120),
		},
		Status: corev1.PodStatus{Phase: corev1.PodSucceeded, StartTime: epochTimePtr(120)},
	}
	d1 := distinctTypedPodSetPods([]*corev1.Pod{retryA, retryB}, "main", true, phaseRunningOrSucceeded)
	d2 := distinctTypedPodSetPods([]*corev1.Pod{retryB, retryA}, "main", true, phaseRunningOrSucceeded)
	if len(d1) != 1 || len(d2) != 1 || d1[0].Name != "j-0-new" || d2[0].Name != "j-0-new" {
		t.Errorf("order-independent Indexed dedup failed: d1=%v d2=%v", d1, d2)
	}
}
