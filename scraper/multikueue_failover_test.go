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

package main

import (
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/utils/ptr"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
)

func TestPR28MultiKueueFailoverUIDReuseAndSameSecondReadmission(t *testing.T) {
	t0 := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)
	s := newTestScraper(t, Config{ClusterName: "management"}, nil, nil, nil)

	js := &jobsetv1alpha2.JobSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "failover-js",
			Namespace:         "ai-lab",
			UID:               "js-uid-1",
			CreationTimestamp: metav1.NewTime(t0),
			Labels:            map[string]string{KueueQueueLabel: "lq"},
		},
		Spec: jobsetv1alpha2.JobSetSpec{
			ManagedBy: ptr.To(KueueMultiKueueControllerName),
			Suspend:   ptr.To(true),
			ReplicatedJobs: []jobsetv1alpha2.ReplicatedJob{
				{Name: "w", Replicas: 1, Template: batchv1.JobTemplateSpec{Spec: batchv1.JobSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "img:1"}}}}}}},
			},
		},
	}
	s.handleJobSetWatchEventAt(watch.Added, js, t0, false)

	// 1. Admitted on worker-01 at t0+1s.
	wl1 := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "wl-failover",
			Namespace:         "ai-lab",
			UID:               "wl-uid-v1",
			CreationTimestamp: metav1.NewTime(t0),
			OwnerReferences:   []metav1.OwnerReference{{APIVersion: "jobset.x-k8s.io/v1alpha2", Kind: "JobSet", Name: "failover-js", Controller: ptr.To(true)}},
		},
		Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq"},
		Status: kueuev1beta2.WorkloadStatus{
			ClusterName: ptr.To("worker-01"),
			Admission:   &kueuev1beta2.Admission{ClusterQueue: "cq"},
			Conditions: []metav1.Condition{
				{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0.Add(1 * time.Second))},
			},
		},
	}
	s.handleWorkloadWatchEventAt(watch.Added, wl1, t0.Add(1*time.Second))

	// 2. Evicted via WorkloadEvictedOnManagerCluster at SAME 1s second (t0+1s), ClusterName cleared, nominated worker-02.
	wlEvict := wl1.DeepCopy()
	wlEvict.Status.ClusterName = nil
	wlEvict.Status.NominatedClusterNames = []string{"worker-02"}
	wlEvict.Status.Conditions = []metav1.Condition{
		{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionFalse, Reason: kueuev1beta2.WorkloadEvictedOnManagerCluster, LastTransitionTime: metav1.NewTime(t0.Add(1 * time.Second))},
		{Type: kueuev1beta2.WorkloadEvicted, Status: metav1.ConditionTrue, Reason: kueuev1beta2.WorkloadEvictedOnManagerCluster, LastTransitionTime: metav1.NewTime(t0.Add(1 * time.Second))},
	}
	s.handleWorkloadWatchEventAt(watch.Modified, wlEvict, t0.Add(1*time.Second+200*time.Millisecond))

	// Workflow update during nomination must NOT co-emit stale assignedClusterName="worker-01" with nominatedClusterNames=["worker-02"]!
	jsNom := js.DeepCopy()
	s.handleJobSetWatchEventAt(watch.Modified, jsNom, t0.Add(1*time.Second+300*time.Millisecond), false)

	// 3. Re-admitted within the SAME 1s LastTransitionTime (t0+1s) on worker-02!
	wlReAdmit := wl1.DeepCopy()
	wlReAdmit.Status.ClusterName = ptr.To("worker-02")
	wlReAdmit.Status.NominatedClusterNames = nil
	wlReAdmit.Status.Conditions = []metav1.Condition{
		{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0.Add(1 * time.Second))},
	}
	s.handleWorkloadWatchEventAt(watch.Modified, wlReAdmit, t0.Add(1*time.Second+500*time.Millisecond))

	// 4. Finishes cleanly at t0+10s.
	wlDone := wlReAdmit.DeepCopy()
	wlDone.Status.Conditions = append(wlDone.Status.Conditions, metav1.Condition{
		Type: kueuev1beta2.WorkloadFinished, Status: metav1.ConditionTrue, Reason: kueuev1beta2.WorkloadFinishedReasonSucceeded, LastTransitionTime: metav1.NewTime(t0.Add(10 * time.Second)),
	})
	s.handleWorkloadWatchEventAt(watch.Modified, wlDone, t0.Add(10*time.Second))

	// 5. Same (ns, name) recreated with a NEW UID -> state must reset and emit fresh Admitted + FullExecution!
	wlUID2 := wl1.DeepCopy()
	wlUID2.UID = "wl-uid-v2"
	wlUID2.Status.ClusterName = ptr.To("worker-02")
	wlUID2.Status.Conditions = []metav1.Condition{
		{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0.Add(20 * time.Second))},
	}
	s.handleWorkloadWatchEventAt(watch.Added, wlUID2, t0.Add(20*time.Second))
	wlUID2Done := wlUID2.DeepCopy()
	wlUID2Done.Status.Conditions = append(wlUID2Done.Status.Conditions, metav1.Condition{
		Type: kueuev1beta2.WorkloadFinished, Status: metav1.ConditionTrue, Reason: kueuev1beta2.WorkloadFinishedReasonSucceeded, LastTransitionTime: metav1.NewTime(t0.Add(25 * time.Second)),
	})
	s.handleWorkloadWatchEventAt(watch.Modified, wlUID2Done, t0.Add(25*time.Second))
	s.syncLogs()

	execRaw, err := os.ReadFile(s.cfg.ExecutionTimeFile)
	if err != nil {
		t.Fatalf("read execution-time.json: %v", err)
	}
	execEvs := readJSONLines[ExecutionTimeEvent](t, execRaw)
	// Expect: 1) Admitted(worker-01), 2) PartialExecution(worker-01, Evicted), 3) Admitted(worker-02, same-second!), 4) FullExecution(worker-02), 5) Admitted(v2), 6) FullExecution(v2).
	if len(execEvs) != 6 {
		t.Fatalf("expected 6 execution events across failover + same-second re-admit + UID reuse, got %d:\n%s", len(execEvs), execRaw)
	}
	if execEvs[1].EventType != ExecutionEventPartial || execEvs[1].Payload.AssignedClusterName != "worker-01" {
		t.Errorf("expected PartialExecution to record evicted cluster worker-01, got %+v", execEvs[1])
	}
	if execEvs[2].EventType != ExecutionEventAdmitted || execEvs[2].Payload.AssignedClusterName != "worker-02" {
		t.Errorf("expected same-second re-Admitted on worker-02, got %+v", execEvs[2])
	}
	if execEvs[4].EventType != ExecutionEventAdmitted || execEvs[4].Payload.WorkloadUID != "wl-uid-v2" || execEvs[5].EventType != ExecutionEventFull {
		t.Errorf("expected recreated UID v2 to emit Admitted + FullExecution, got %+v / %+v", execEvs[4], execEvs[5])
	}

	wfRaw, err := os.ReadFile(s.cfg.WorkflowsFile)
	if err != nil {
		t.Fatalf("read workflows.json: %v", err)
	}
	for _, ev := range readJSONLines[WorkflowEvent](t, wfRaw) {
		if ev.Payload.AssignedClusterName == "worker-01" && slices.Contains(ev.Payload.NominatedClusterNames, "worker-02") {
			t.Errorf("workflow event co-emitted stale assignedClusterName='worker-01' alongside nominatedClusterNames=['worker-02']: %+v", ev.Payload)
		}
	}
}

func TestPR28R2MultiKueueEvictionClearingGracefulAndUIDMismatch(t *testing.T) {
	t0 := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

	// 1. Management standalone Pod graceful eviction (Evicted=True with ClusterName still set,
	//    followed by Evicted=False, Admitted=False, ClusterName=nil, Nominated=nil):
	//    clears assignedClusterName & nominatedClusterNames AND emits synthetic workflows.json Update.
	s := newTestScraper(t, Config{}, nil, nil, nil)
	mgrPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "mk-pod",
			Namespace:         "ai-lab",
			UID:               "mk-pod-uid-1",
			CreationTimestamp: metav1.NewTime(t0),
			Labels:            map[string]string{KueueQueueLabel: "lq-a"},
		},
		Spec: corev1.PodSpec{
			SchedulingGates: []corev1.PodSchedulingGate{{Name: KueueAdmissionGateName}},
			Containers:      []corev1.Container{{Name: "c", Image: "img"}},
		},
	}
	s.handlePodWatchEventAt(watch.Added, mgrPod, t0, false)

	wl := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "pod-mk-pod-12345",
			Namespace:         "ai-lab",
			UID:               "wl-mk-pod-uid-1",
			CreationTimestamp: metav1.NewTime(t0),
			OwnerReferences:   []metav1.OwnerReference{{APIVersion: "v1", Kind: "Pod", Name: "mk-pod", UID: "mk-pod-uid-1", Controller: ptr.To(true)}},
		},
		Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-a"},
		Status: kueuev1beta2.WorkloadStatus{
			ClusterName:           ptr.To("worker-01"),
			NominatedClusterNames: []string{"worker-01"},
			Admission:             &kueuev1beta2.Admission{ClusterQueue: "cq-a"},
			Conditions: []metav1.Condition{
				{Type: kueuev1beta2.WorkloadQuotaReserved, Status: metav1.ConditionTrue, LastTransitionTime: metav1.NewTime(t0.Add(time.Second))},
				{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0.Add(time.Second))},
			},
		},
	}
	s.handleWorkloadWatchEventAt(watch.Added, wl, t0.Add(time.Second))

	// Step 2 (graceful eviction start): Evicted=True while ClusterName is still "worker-01".
	wlEvicting := wl.DeepCopy()
	wlEvicting.Status.Conditions = []metav1.Condition{
		{Type: kueuev1beta2.WorkloadQuotaReserved, Status: metav1.ConditionTrue, LastTransitionTime: metav1.NewTime(t0.Add(time.Second))},
		{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0.Add(time.Second))},
		{Type: kueuev1beta2.WorkloadEvicted, Status: metav1.ConditionTrue, Reason: "Preempted", LastTransitionTime: metav1.NewTime(t0.Add(5 * time.Second))},
	}
	s.handleWorkloadWatchEventAt(watch.Modified, wlEvicting, t0.Add(5*time.Second))

	// Step 3 (graceful eviction complete): ClusterName=nil, Nominated=nil, Evicted=False, Admitted=False.
	wlCleared := wl.DeepCopy()
	wlCleared.Status.ClusterName = nil
	wlCleared.Status.NominatedClusterNames = nil
	wlCleared.Status.Admission = nil
	wlCleared.Status.Conditions = []metav1.Condition{
		{Type: kueuev1beta2.WorkloadQuotaReserved, Status: metav1.ConditionFalse, Reason: "Pending", LastTransitionTime: metav1.NewTime(t0.Add(6 * time.Second))},
		{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionFalse, Reason: "NoReservation", LastTransitionTime: metav1.NewTime(t0.Add(6 * time.Second))},
		{Type: kueuev1beta2.WorkloadEvicted, Status: metav1.ConditionFalse, Reason: "Pending", LastTransitionTime: metav1.NewTime(t0.Add(6 * time.Second))},
	}
	s.handleWorkloadWatchEventAt(watch.Modified, wlCleared, t0.Add(6*time.Second))

	s.mu.Lock()
	mkOwner := s.ownerMultiKueue["Pod/ai-lab/mk-pod"]
	wlState := s.workloadStates["ai-lab/pod-mk-pod-12345"]
	s.mu.Unlock()
	if wlState.assignedClusterName != "" || mkOwner.assignedClusterName != "" || !mkOwner.assignedClusterCleared || len(mkOwner.nominatedClusterNames) != 0 {
		t.Errorf("expected graceful eviction to clear assignedClusterName & nominatedClusterNames, got wlSt=%+v mkOwner=%+v", wlState, mkOwner)
	}

	wfEvs := readJSONLines[WorkflowEvent](t, mustReadFile(t, s.cfg.WorkflowsFile))
	lastWf := wfEvs[len(wfEvs)-1]
	if lastWf.EventType != EventUpdate || lastWf.WorkloadState != WorkloadStateNotAdmitted || lastWf.Payload.AssignedClusterName != "" || len(lastWf.Payload.NominatedClusterNames) != 0 {
		t.Errorf("expected synthetic Update for evicted management standalone Pod clearing cluster & nominations, got %+v", lastWf)
	}

	// 2. PodGroup eviction: subsequent member Pod watch.Modified must NOT resurrect stale AssignedClusterName.
	sPG := newTestScraper(t, Config{}, nil, nil, nil)
	pgPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "pg-w-0",
			Namespace:         "ai-lab",
			UID:               "pg-w-uid-0",
			CreationTimestamp: metav1.NewTime(t0),
			Labels: map[string]string{
				KueueQueueLabel:        "lq-a",
				KueuePodGroupNameLabel: "pg-evict",
			},
		},
		Spec: corev1.PodSpec{
			SchedulingGates: []corev1.PodSchedulingGate{{Name: KueueAdmissionGateName}},
			Containers:      []corev1.Container{{Name: "c", Image: "img"}},
		},
	}
	sPG.handlePodWatchEventAt(watch.Added, pgPod, t0, false)
	pgWl := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "pg-evict",
			Namespace:         "ai-lab",
			UID:               "pg-evict-wl-uid",
			CreationTimestamp: metav1.NewTime(t0),
			Annotations:       map[string]string{KueueIsGroupWorkloadAnnotation: "true"},
			OwnerReferences:   []metav1.OwnerReference{{APIVersion: "v1", Kind: "Pod", Name: "pg-w-0", UID: "pg-w-uid-0"}},
		},
		Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-a"},
		Status: kueuev1beta2.WorkloadStatus{
			ClusterName:           ptr.To("worker-01"),
			NominatedClusterNames: []string{"worker-01"},
			Admission:             &kueuev1beta2.Admission{ClusterQueue: "cq-a"},
			Conditions: []metav1.Condition{
				{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0.Add(time.Second))},
			},
		},
	}
	sPG.handleWorkloadWatchEventAt(watch.Added, pgWl, t0.Add(time.Second))
	pgWlEvicted := pgWl.DeepCopy()
	pgWlEvicted.Status.ClusterName = nil
	pgWlEvicted.Status.NominatedClusterNames = nil
	pgWlEvicted.Status.Admission = nil
	pgWlEvicted.Status.Conditions = []metav1.Condition{
		{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionFalse, Reason: "NoReservation", LastTransitionTime: metav1.NewTime(t0.Add(5 * time.Second))},
		{Type: kueuev1beta2.WorkloadEvicted, Status: metav1.ConditionTrue, Reason: "Preempted", LastTransitionTime: metav1.NewTime(t0.Add(5 * time.Second))},
	}
	sPG.handleWorkloadWatchEventAt(watch.Modified, pgWlEvicted, t0.Add(5*time.Second))
	// Trigger a Pod Modified event (e.g., annotation touch) after eviction.
	pgPodMod := pgPod.DeepCopy()
	pgPodMod.Annotations = map[string]string{"k8s.io/touch": "1"}
	sPG.handlePodWatchEventAt(watch.Modified, pgPodMod, t0.Add(6*time.Second), false)
	pgWfEvs := readJSONLines[WorkflowEvent](t, mustReadFile(t, sPG.cfg.WorkflowsFile))
	lastPGWf := pgWfEvs[len(pgWfEvs)-1]
	if lastPGWf.Payload.AssignedClusterName != "" || len(lastPGWf.Payload.NominatedClusterNames) != 0 {
		t.Errorf("expected PodGroup member Pod update after eviction to keep AssignedClusterName & NominatedClusterNames empty, got %+v", lastPGWf.Payload)
	}

	// 3. Workload UID mismatch must NOT inherit existing.rawOwnerKind/rawOwnerName before reset.
	sUID := newTestScraper(t, Config{}, nil, nil, nil)
	wlOld := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "wl-reused",
			Namespace:         "ai-lab",
			UID:               "wl-uid-1",
			CreationTimestamp: metav1.NewTime(t0),
			OwnerReferences:   []metav1.OwnerReference{{APIVersion: "batch/v1", Kind: "Job", Name: "old-job", Controller: ptr.To(true)}},
		},
		Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-a"},
		Status: kueuev1beta2.WorkloadStatus{
			Admission: &kueuev1beta2.Admission{ClusterQueue: "cq-a"},
			Conditions: []metav1.Condition{
				{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0.Add(time.Second))},
			},
		},
	}
	sUID.handleWorkloadWatchEventAt(watch.Added, wlOld, t0.Add(time.Second))
	wlNewNoOwner := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "wl-reused",
			Namespace:         "ai-lab",
			UID:               "wl-uid-2",
			CreationTimestamp: metav1.NewTime(t0.Add(5 * time.Second)),
			Labels:            map[string]string{KueueMultiKueueOriginLabel: "multikueue"},
		},
		Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-a"},
		Status: kueuev1beta2.WorkloadStatus{
			Admission: &kueuev1beta2.Admission{ClusterQueue: "cq-a"},
			Conditions: []metav1.Condition{
				{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0.Add(6 * time.Second))},
			},
		},
	}
	sUID.handleWorkloadWatchEventAt(watch.Added, wlNewNoOwner, t0.Add(6*time.Second))
	uidEvs := readJSONLines[ExecutionTimeEvent](t, mustReadFile(t, sUID.cfg.ExecutionTimeFile))
	if len(uidEvs) != 3 {
		t.Fatalf("expected 3 events [Admitted(old), PartialExecution(Deleted,old), Admitted(new)] across UID reuse, got %d (%+v)", len(uidEvs), uidEvs)
	}
	if uidEvs[1].EventType != ExecutionEventPartial || uidEvs[1].Payload.InterruptionReason != InterruptionReasonDeleted || uidEvs[1].Payload.WorkloadUID != "wl-uid-1" {
		t.Errorf("expected uidEvs[1] to close out prior admitted UID wl-uid-1 as PartialExecution(Deleted), got %+v", uidEvs[1])
	}
	if uidEvs[2].EventType != ExecutionEventAdmitted || uidEvs[2].Payload.WorkloadUID != "wl-uid-2" {
		t.Errorf("expected uidEvs[2] to be Admitted for wl-uid-2, got %+v", uidEvs[2])
	}
	if uidEvs[2].Payload.OwnerKind != "" || uidEvs[2].Payload.OwnerName != "" {
		t.Errorf("expected new Workload UID without OwnerReferences NOT to inherit old-job, got %s/%s", uidEvs[2].Payload.OwnerKind, uidEvs[2].Payload.OwnerName)
	}
}

func TestStandalonePodAndWorkloadConcurrentMultiKueueAdmissionNoTOCTOU(t *testing.T) {
	t0 := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	for iter := 0; iter < 40; iter++ {
		s := newTestScraper(t, Config{}, nil, nil, nil)
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "mk-pod",
				Namespace:         "ai-lab",
				UID:               "pod-uid-1",
				CreationTimestamp: metav1.NewTime(t0),
				Labels:            map[string]string{KueueQueueLabel: "lq-mk"},
			},
			Spec: corev1.PodSpec{
				SchedulingGates: []corev1.PodSchedulingGate{{Name: KueueAdmissionGateName}},
				Containers:      []corev1.Container{{Name: "c", Image: DefaultPauseImage}},
			},
		}
		wl := &kueuev1beta2.Workload{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "pod-mk-pod-11111",
				Namespace:         "ai-lab",
				UID:               "wl-uid-1",
				CreationTimestamp: metav1.NewTime(t0),
				OwnerReferences:   []metav1.OwnerReference{{APIVersion: "v1", Kind: "Pod", Name: "mk-pod", Controller: ptr.To(true)}},
			},
			Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-mk"},
			Status: kueuev1beta2.WorkloadStatus{
				ClusterName: ptr.To("worker-01"),
				Admission:   &kueuev1beta2.Admission{ClusterQueue: "cq-mk"},
				Conditions: []metav1.Condition{
					{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0.Add(time.Second))},
				},
			},
		}
		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			s.handleStandalonePodWorkflowEventAt(watch.Added, pod, t0, false)
		}()
		go func() {
			defer wg.Done()
			<-start
			s.handleWorkloadWatchEventAt(watch.Added, wl, t0.Add(time.Second))
		}()
		close(start)
		wg.Wait()

		evs := readJSONLines[WorkflowEvent](t, mustReadFile(t, s.cfg.WorkflowsFile))
		if len(evs) == 0 {
			t.Fatalf("iter %d: expected workflow events, got 0", iter)
		}
		last := evs[len(evs)-1]
		if last.WorkloadState != WorkloadStateAdmitted || last.Payload.AssignedClusterName != "worker-01" {
			t.Fatalf("iter %d: MultiKueue Admitted/assignedClusterName dropped by TOCTOU; events=%+v", iter, evs)
		}
	}
}
