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
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/utils/ptr"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
)

func TestWorkloadExecutionTimeTracking(t *testing.T) {
	scraper := newTestScraper(t, Config{HashNames: true}, nil, nil, nil)

	t0 := time.Date(2026, 10, 30, 10, 0, 0, 0, time.UTC)
	tAdmit1 := t0.Add(5 * time.Second)
	tPreempt := t0.Add(20 * time.Second) // 15s partial execution
	tAdmit2 := t0.Add(30 * time.Second)
	tFinish := t0.Add(75 * time.Second) // 45s full execution

	wl := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "jobset-train-01-wl",
			Namespace:         "ai-lab",
			CreationTimestamp: metav1.NewTime(t0),
			OwnerReferences: []metav1.OwnerReference{
				{
					APIVersion: "jobset.x-k8s.io/v1alpha2",
					Kind:       "JobSet",
					Name:       "jobset-train-01",
					Controller: ptr.To(true),
				},
			},
		},
		Spec: kueuev1beta2.WorkloadSpec{
			QueueName: "ai-lab-lq",
		},
		Status: kueuev1beta2.WorkloadStatus{
			Admission: &kueuev1beta2.Admission{
				ClusterQueue: "ai-lab-cq",
			},
			Conditions: []metav1.Condition{
				{
					Type:               kueuev1beta2.WorkloadAdmitted,
					Status:             metav1.ConditionTrue,
					Reason:             "Admitted",
					LastTransitionTime: metav1.NewTime(tAdmit1),
				},
			},
		},
	}

	// 1. Workload gets admitted.
	scraper.handleWorkloadWatchEvent(watch.Added, wl)

	// 2. Workload gets preempted after 15s.
	wlPreempted := wl.DeepCopy()
	wlPreempted.Status.Conditions = []metav1.Condition{
		{
			Type:               kueuev1beta2.WorkloadAdmitted,
			Status:             metav1.ConditionFalse,
			Reason:             "NoReservation",
			LastTransitionTime: metav1.NewTime(tPreempt),
		},
		{
			Type:               kueuev1beta2.WorkloadPreempted,
			Status:             metav1.ConditionTrue,
			Reason:             kueuev1beta2.InClusterQueueReason,
			Message:            "Preempted by higher-priority workload",
			LastTransitionTime: metav1.NewTime(tPreempt),
		},
	}
	scraper.handleWorkloadWatchEvent(watch.Modified, wlPreempted)

	// 3. Workload gets re-admitted at tAdmit2.
	wlReadmitted := wl.DeepCopy()
	wlReadmitted.Status.Conditions = []metav1.Condition{
		{
			Type:               kueuev1beta2.WorkloadAdmitted,
			Status:             metav1.ConditionTrue,
			Reason:             "Admitted",
			LastTransitionTime: metav1.NewTime(tAdmit2),
		},
	}
	scraper.handleWorkloadWatchEvent(watch.Modified, wlReadmitted)

	// 4. Workload finishes without preemption at tFinish (45s execution).
	wlFinished := wlReadmitted.DeepCopy()
	wlFinished.Status.Conditions = append(wlFinished.Status.Conditions, metav1.Condition{
		Type:               kueuev1beta2.WorkloadFinished,
		Status:             metav1.ConditionTrue,
		Reason:             kueuev1beta2.WorkloadFinishedReasonSucceeded,
		Message:            "JobSet completed successfully",
		LastTransitionTime: metav1.NewTime(tFinish),
	})
	scraper.handleWorkloadWatchEvent(watch.Modified, wlFinished)

	// 5. Subsequent metadata/finalizer update on finished workload must NOT re-emit Admitted.
	scraper.handleWorkloadWatchEvent(watch.Modified, wlFinished)

	rawExec, err := os.ReadFile(scraper.cfg.ExecutionTimeFile)
	if err != nil {
		t.Fatalf("read execution-time.json: %v", err)
	}
	execEvents := readJSONLines[ExecutionTimeEvent](t, rawExec)

	if len(execEvents) != 4 {
		t.Fatalf("expected 4 execution-time events (Admitted, PartialExecution, Admitted, FullExecution), got %d", len(execEvents))
	}

	if execEvents[0].EventType != ExecutionEventAdmitted || execEvents[0].WorkloadState != WorkloadStateAdmitted {
		t.Errorf("event[0] expected Admitted with workloadState=Admitted, got %+v", execEvents[0])
	}
	if execEvents[1].EventType != ExecutionEventPartial || execEvents[1].WorkloadState != WorkloadStateNotAdmitted || execEvents[1].Payload.ExecutionType != "Partial" || !execEvents[1].Payload.Preempted {
		t.Errorf("event[1] expected PartialExecution with workloadState=NotAdmitted and preempted=true, got %+v", execEvents[1])
	}
	if execEvents[1].Payload.ExecutionDurationSeconds == nil || *execEvents[1].Payload.ExecutionDurationSeconds != 15.0 {
		t.Errorf("event[1] expected 15s partial execution duration, got %v", execEvents[1].Payload.ExecutionDurationSeconds)
	}
	if execEvents[2].EventType != ExecutionEventAdmitted || execEvents[2].WorkloadState != WorkloadStateAdmitted {
		t.Errorf("event[2] expected second Admitted event with workloadState=Admitted, got %+v", execEvents[2])
	}
	if execEvents[3].EventType != ExecutionEventFull || execEvents[3].WorkloadState != WorkloadStateAdmitted || execEvents[3].Payload.ExecutionType != "Full" || execEvents[3].Payload.Preempted {
		t.Errorf("event[3] expected FullExecution with workloadState=Admitted and preempted=false, got %+v", execEvents[3])
	}
	if execEvents[3].Payload.ExecutionDurationSeconds == nil || *execEvents[3].Payload.ExecutionDurationSeconds != 45.0 {
		t.Errorf("event[3] expected 45s full execution duration, got %v", execEvents[3].Payload.ExecutionDurationSeconds)
	}

	// Verify workload and owner names are hashed, while namespace and queue names are unhashed.
	for _, ev := range execEvents {
		if ev.EventType == "" || ev.EventType[0] < 'A' || ev.EventType[0] > 'Z' {
			t.Errorf("expected eventType to start with uppercase letter, got %q", ev.EventType)
		}
		if ev.Payload.WorkloadName != scraper.hasher.HashName("jobset-train-01-wl") {
			t.Errorf("expected hashed workloadName, got %q", ev.Payload.WorkloadName)
		}
		if ev.Payload.OwnerName != scraper.hasher.HashName("jobset-train-01") {
			t.Errorf("expected hashed ownerName, got %q", ev.Payload.OwnerName)
		}
		if ev.Payload.Namespace != "ai-lab" || ev.Payload.LocalQueueName != "ai-lab-lq" || ev.Payload.ClusterQueueName != "ai-lab-cq" {
			t.Errorf("expected unhashed namespace/queues, got ns=%q lq=%q cq=%q", ev.Payload.Namespace, ev.Payload.LocalQueueName, ev.Payload.ClusterQueueName)
		}
	}

	// Verify workflow state progression: NotAdmitted -> AdmissionInProgress -> Admitted.
	jsSuspended := &jobsetv1alpha2.JobSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "jobset-state-test",
			Namespace:         "ai-lab",
			CreationTimestamp: metav1.NewTime(t0),
			Labels:            map[string]string{KueueQueueLabel: "ai-lab-lq"},
		},
		Spec: jobsetv1alpha2.JobSetSpec{
			Suspend: ptr.To(true),
		},
	}
	scraper.handleJobSetWatchEvent(watch.Added, jsSuspended)

	jsUnsuspended := jsSuspended.DeepCopy()
	jsUnsuspended.Spec.Suspend = ptr.To(false)
	scraper.handleJobSetWatchEvent(watch.Modified, jsUnsuspended)

	childJobSuspended := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "jobset-state-test-workers-0",
			Namespace:         "ai-lab",
			CreationTimestamp: metav1.NewTime(t0),
			OwnerReferences: []metav1.OwnerReference{
				{APIVersion: "jobset.x-k8s.io/v1alpha2", Kind: "JobSet", Name: "jobset-state-test"},
			},
		},
		Spec: batchv1.JobSpec{
			Suspend: ptr.To(true),
		},
	}
	scraper.handleJobWatchEvent(watch.Added, childJobSuspended)

	childJobUnsuspended := childJobSuspended.DeepCopy()
	childJobUnsuspended.Spec.Suspend = ptr.To(false)
	scraper.handleJobWatchEvent(watch.Modified, childJobUnsuspended)

	rawWf, err := os.ReadFile(scraper.cfg.WorkflowsFile)
	if err != nil {
		t.Fatalf("read workflows.json: %v", err)
	}
	wfEvents := readJSONLines[WorkflowEvent](t, rawWf)
	if len(wfEvents) != 4 {
		t.Fatalf("expected 4 workflow events, got %d", len(wfEvents))
	}
	expectedStates := []WorkloadState{
		WorkloadStateNotAdmitted,
		WorkloadStateAdmitted,
		WorkloadStateAdmissionInProgress,
		WorkloadStateAdmitted,
	}
	for i, want := range expectedStates {
		if wfEvents[i].WorkloadState != want {
			t.Errorf("wfEvents[%d] expected workloadState=%q, got %q", i, want, wfEvents[i].WorkloadState)
		}
	}
}

func TestSuppressStaleAdmittedDuringActiveEvictionAndPreemption(t *testing.T) {
	scraper := newTestScraper(t, Config{}, nil, nil, nil)

	t0 := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
	tAdmit1 := t0.Add(5 * time.Second)
	tPreempt := t0.Add(20 * time.Second)
	tAdmit2 := t0.Add(35 * time.Second)

	wl := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "wl-stale-admit",
			Namespace:         "ai-lab",
			CreationTimestamp: metav1.NewTime(t0),
			OwnerReferences: []metav1.OwnerReference{
				{
					APIVersion: "jobset.x-k8s.io/v1alpha2",
					Kind:       "JobSet",
					Name:       "jobset-stale-admit",
					Controller: ptr.To(true),
				},
			},
		},
		Spec: kueuev1beta2.WorkloadSpec{QueueName: "ai-lab-lq"},
		Status: kueuev1beta2.WorkloadStatus{
			Admission: &kueuev1beta2.Admission{ClusterQueue: "ai-lab-cq"},
			Conditions: []metav1.Condition{
				{
					Type:               kueuev1beta2.WorkloadAdmitted,
					Status:             metav1.ConditionTrue,
					Reason:             "Admitted",
					LastTransitionTime: metav1.NewTime(tAdmit1),
				},
			},
		},
	}

	// 1. Initial admission at tAdmit1.
	scraper.handleWorkloadWatchEvent(watch.Added, wl)

	// 2. Preemption starts at tPreempt while Admitted=True (tAdmit1) is STILL latched during two-phase eviction.
	wlEvicting := wl.DeepCopy()
	wlEvicting.Status.Conditions = []metav1.Condition{
		{
			Type:               kueuev1beta2.WorkloadAdmitted,
			Status:             metav1.ConditionTrue,
			Reason:             "Admitted",
			LastTransitionTime: metav1.NewTime(tAdmit1),
		},
		{
			Type:               kueuev1beta2.WorkloadEvicted,
			Status:             metav1.ConditionTrue,
			Reason:             kueuev1beta2.WorkloadEvictedByPreemption,
			Message:            "Preempted to accommodate higher-priority workload",
			LastTransitionTime: metav1.NewTime(tPreempt),
		},
		{
			Type:               kueuev1beta2.WorkloadPreempted,
			Status:             metav1.ConditionTrue,
			Reason:             kueuev1beta2.InClusterQueueReason,
			Message:            "Preempted in ClusterQueue",
			LastTransitionTime: metav1.NewTime(tPreempt),
		},
	}
	scraper.handleWorkloadWatchEvent(watch.Modified, wlEvicting)

	// 3. Additional pod/condition updates arrive while eviction is STILL active and Admitted=True (tAdmit1) remains latched.
	wlEvictingUpdate := wlEvicting.DeepCopy()
	wlEvictingUpdate.Status.Conditions = append(wlEvictingUpdate.Status.Conditions, metav1.Condition{
		Type:               kueuev1beta2.WorkloadPodsReady,
		Status:             metav1.ConditionFalse,
		Reason:             "PodsTerminating",
		LastTransitionTime: metav1.NewTime(tPreempt.Add(1 * time.Second)),
	})
	scraper.handleWorkloadWatchEvent(watch.Modified, wlEvictingUpdate)
	if !scraper.workloadStates["ai-lab/wl-stale-admit"].currentlyAdmitted {
		t.Errorf("expected currentlyAdmitted to stay consistent with Kueue Admitted=True while eviction is in flight")
	}

	// 4. Eviction completes and Kueue flips Admitted=False -> currentlyAdmitted becomes false.
	wlEvictedDone := wlEvicting.DeepCopy()
	wlEvictedDone.Status.Conditions[0].Status = metav1.ConditionFalse
	wlEvictedDone.Status.Conditions[0].Reason = kueuev1beta2.WorkloadAdmittedReasonNoReservation
	wlEvictedDone.Status.Conditions[0].LastTransitionTime = metav1.NewTime(tPreempt.Add(2 * time.Second))
	scraper.handleWorkloadWatchEvent(watch.Modified, wlEvictedDone)
	if scraper.workloadStates["ai-lab/wl-stale-admit"].currentlyAdmitted {
		t.Errorf("expected currentlyAdmitted=false once Kueue sets Admitted=False")
	}

	// 5. Even if Preempted/Evicted are cleared before Admitted updates its LastTransitionTime away from tAdmit1,
	// stale tAdmit1 must NOT re-emit Admitted.
	wlStaleAdmittedTimestamp := wl.DeepCopy()
	wlStaleAdmittedTimestamp.Status.Conditions = []metav1.Condition{
		{
			Type:               kueuev1beta2.WorkloadAdmitted,
			Status:             metav1.ConditionTrue,
			Reason:             "Admitted",
			LastTransitionTime: metav1.NewTime(tAdmit1),
		},
	}
	scraper.handleWorkloadWatchEvent(watch.Modified, wlStaleAdmittedTimestamp)

	// 6. Genuine re-admission at tAdmit2 emits a fresh Admitted event.
	wlReadmitted := wl.DeepCopy()
	wlReadmitted.Status.Conditions = []metav1.Condition{
		{
			Type:               kueuev1beta2.WorkloadAdmitted,
			Status:             metav1.ConditionTrue,
			Reason:             "Admitted",
			LastTransitionTime: metav1.NewTime(tAdmit2),
		},
	}
	scraper.handleWorkloadWatchEvent(watch.Modified, wlReadmitted)

	// 7. Non-preemption eviction (e.g. PodsReadyTimeout) while Admitted=True (tAdmit2) is still latched must NOT emit
	// duplicate Admitted, and must record a deduplicated PartialExecution with interruptionReason=PodsReadyTimeout.
	wlNonPreemptEvict := wlReadmitted.DeepCopy()
	wlNonPreemptEvict.Status.Conditions = append(wlNonPreemptEvict.Status.Conditions, metav1.Condition{
		Type:               kueuev1beta2.WorkloadEvicted,
		Status:             metav1.ConditionTrue,
		Reason:             kueuev1beta2.WorkloadEvictedByPodsReadyTimeout,
		LastTransitionTime: metav1.NewTime(tAdmit2.Add(10 * time.Second)),
	})
	scraper.handleWorkloadWatchEvent(watch.Modified, wlNonPreemptEvict)
	scraper.handleWorkloadWatchEvent(watch.Modified, wlNonPreemptEvict)

	rawExec, err := os.ReadFile(scraper.cfg.ExecutionTimeFile)
	if err != nil {
		t.Fatalf("read execution-time.json: %v", err)
	}
	execEvents := readJSONLines[ExecutionTimeEvent](t, rawExec)
	if len(execEvents) != 4 {
		t.Fatalf("expected strictly 4 events (Admitted@tAdmit1, PartialExecution@tPreempt, Admitted@tAdmit2, PartialExecution@PodsReadyTimeout), got %d:\n%s", len(execEvents), string(rawExec))
	}
	if execEvents[0].EventType != ExecutionEventAdmitted || !execEvents[0].Payload.AdmittedTime.Time.Equal(tAdmit1) {
		t.Errorf("event[0] expected Admitted at %v, got %+v", tAdmit1, execEvents[0])
	}
	if execEvents[1].EventType != ExecutionEventPartial || *execEvents[1].Payload.ExecutionDurationSeconds != 15.0 ||
		execEvents[1].Payload.InterruptionReason != InterruptionReasonPreempted || !execEvents[1].Payload.Preempted {
		t.Errorf("event[1] expected PartialExecution (15s, Preempted), got %+v", execEvents[1])
	}
	if execEvents[2].EventType != ExecutionEventAdmitted || !execEvents[2].Payload.AdmittedTime.Time.Equal(tAdmit2) || execEvents[2].Payload.PreemptionCount != 1 {
		t.Errorf("event[2] expected Admitted at %v with preemptionCount=1, got %+v", tAdmit2, execEvents[2])
	}
	if execEvents[3].EventType != ExecutionEventPartial || *execEvents[3].Payload.ExecutionDurationSeconds != 10.0 ||
		execEvents[3].Payload.InterruptionReason != InterruptionReasonPodsReadyTimeout || execEvents[3].Payload.Preempted {
		t.Errorf("event[3] expected PartialExecution (10s, PodsReadyTimeout, preempted=false), got %+v", execEvents[3])
	}
}

func TestFullExecutionWhenCompletionWinsPreemptionRace(t *testing.T) {
	t0 := time.Date(2026, 11, 1, 13, 0, 0, 0, time.UTC)
	tAdmit := t0.Add(5 * time.Second)
	tPreempt := t0.Add(24 * time.Second)
	tFinish := t0.Add(25 * time.Second)

	ownerRef := []metav1.OwnerReference{
		{
			APIVersion: "jobset.x-k8s.io/v1alpha2",
			Kind:       "JobSet",
			Name:       "jobset-preempt-race",
			Controller: ptr.To(true),
		},
	}

	wlAdmitted := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "wl-preempt-race",
			Namespace:         "ai-lab",
			CreationTimestamp: metav1.NewTime(t0),
			OwnerReferences:   ownerRef,
		},
		Spec: kueuev1beta2.WorkloadSpec{QueueName: "ai-lab-lq"},
		Status: kueuev1beta2.WorkloadStatus{
			Admission: &kueuev1beta2.Admission{ClusterQueue: "ai-lab-cq"},
			Conditions: []metav1.Condition{
				{
					Type:               kueuev1beta2.WorkloadAdmitted,
					Status:             metav1.ConditionTrue,
					Reason:             "Admitted",
					LastTransitionTime: metav1.NewTime(tAdmit),
				},
			},
		},
	}

	wlPreempting := wlAdmitted.DeepCopy()
	wlPreempting.Status.Conditions = append(wlPreempting.Status.Conditions, metav1.Condition{
		Type:               kueuev1beta2.WorkloadPreempted,
		Status:             metav1.ConditionTrue,
		Reason:             kueuev1beta2.InClusterQueueReason,
		LastTransitionTime: metav1.NewTime(tPreempt),
	})

	wlSucceededWithLatchedPreempted := wlPreempting.DeepCopy()
	wlSucceededWithLatchedPreempted.Status.Conditions = append(wlSucceededWithLatchedPreempted.Status.Conditions, metav1.Condition{
		Type:               kueuev1beta2.WorkloadFinished,
		Status:             metav1.ConditionTrue,
		Reason:             kueuev1beta2.WorkloadFinishedReasonSucceeded,
		Message:            "Job completed successfully before eviction",
		LastTransitionTime: metav1.NewTime(tFinish),
	})

	wlFailedPreempted := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "wl-preempt-failed",
			Namespace:         "ai-lab",
			CreationTimestamp: metav1.NewTime(t0),
			OwnerReferences:   ownerRef,
		},
		Spec: kueuev1beta2.WorkloadSpec{QueueName: "ai-lab-lq"},
		Status: kueuev1beta2.WorkloadStatus{
			Conditions: []metav1.Condition{
				{
					Type:               kueuev1beta2.WorkloadAdmitted,
					Status:             metav1.ConditionFalse,
					Reason:             kueuev1beta2.WorkloadAdmittedReasonNoReservation,
					LastTransitionTime: metav1.NewTime(tPreempt),
				},
				{
					Type:               kueuev1beta2.WorkloadPreempted,
					Status:             metav1.ConditionTrue,
					Reason:             kueuev1beta2.InClusterQueueReason,
					LastTransitionTime: metav1.NewTime(tPreempt),
				},
				{
					Type:               kueuev1beta2.WorkloadFinished,
					Status:             metav1.ConditionTrue,
					Reason:             kueuev1beta2.WorkloadFinishedReasonFailed,
					LastTransitionTime: metav1.NewTime(tFinish),
				},
			},
		},
	}

	wlUnowned := wlSucceededWithLatchedPreempted.DeepCopy()
	wlUnowned.Name = "wl-unowned"
	wlUnowned.OwnerReferences = nil

	type watchStep struct {
		eventType watch.EventType
		workload  *kueuev1beta2.Workload
	}
	type wantExec struct {
		eventType ExecutionEventType
		durSec    *float64
	}

	tests := []struct {
		name  string
		steps []watchStep
		want  []wantExec
	}{
		{
			name: "two-step race emits FullExecution after Preempted=True when Succeeded wins",
			steps: []watchStep{
				{watch.Added, wlAdmitted},
				{watch.Modified, wlPreempting},
				{watch.Modified, wlSucceededWithLatchedPreempted},
			},
			want: []wantExec{
				{ExecutionEventAdmitted, nil},
				{ExecutionEventPartial, ptr.To(19.0)},
				{ExecutionEventFull, ptr.To(20.0)},
			},
		},
		{
			name: "coalesced single-event race emits Admitted and FullExecution without PartialExecution",
			steps: []watchStep{
				{watch.Added, wlSucceededWithLatchedPreempted},
			},
			want: []wantExec{
				{ExecutionEventAdmitted, nil},
				{ExecutionEventFull, ptr.To(20.0)},
			},
		},
		{
			name: "preempted and failed workload emits PartialExecution without FullExecution",
			steps: []watchStep{
				{watch.Added, wlFailedPreempted},
			},
			want: []wantExec{
				{ExecutionEventPartial, ptr.To(24.0)},
			},
		},
		{
			name: "workload without owner is ignored",
			steps: []watchStep{
				{watch.Added, wlUnowned},
			},
			want: nil,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			scraper := newTestScraper(t, Config{}, nil, nil, nil)
			for _, step := range tc.steps {
				scraper.handleWorkloadWatchEvent(step.eventType, step.workload)
			}

			rawExec, err := os.ReadFile(scraper.cfg.ExecutionTimeFile)
			if err != nil {
				t.Fatalf("read execution-time.json: %v", err)
			}
			got := readJSONLines[ExecutionTimeEvent](t, rawExec)
			if len(got) != len(tc.want) {
				t.Fatalf("expected %d events, got %d:\n%s", len(tc.want), len(got), string(rawExec))
			}
			for i, want := range tc.want {
				if got[i].EventType != want.eventType {
					t.Errorf("event[%d].EventType = %q, want %q", i, got[i].EventType, want.eventType)
				}
				if want.durSec != nil {
					if got[i].Payload.ExecutionDurationSeconds == nil || *got[i].Payload.ExecutionDurationSeconds != *want.durSec {
						t.Errorf("event[%d].ExecutionDurationSeconds = %v, want %v", i, got[i].Payload.ExecutionDurationSeconds, *want.durSec)
					}
				}
			}
		})
	}
}

func TestPartialExecutionNodeFailurePodsReadyTimeoutFailedAndScrapeEndedFlush(t *testing.T) {
	scraper := newTestScraper(t, Config{}, nil, nil, nil)
	t0 := time.Date(2026, 11, 22, 2, 0, 0, 0, time.UTC)

	ownerRef := func(name string) []metav1.OwnerReference {
		return []metav1.OwnerReference{
			{
				APIVersion: "batch/v1",
				Kind:       "Job",
				Name:       name,
				Controller: ptr.To(true),
			},
		}
	}

	// A. TAS Hot-Swap (unhealthyNodes populated transiently, then cleared by Kueue while staying Admitted -> FullExecution retains unhealthyNodes!)
	wlHotSwap := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "wl-hotswap",
			Namespace:         "ai-lab",
			CreationTimestamp: metav1.NewTime(t0),
			OwnerReferences:   ownerRef("job-hotswap"),
		},
		Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-main"},
		Status: kueuev1beta2.WorkloadStatus{
			Admission: &kueuev1beta2.Admission{ClusterQueue: "cq-main"},
			Conditions: []metav1.Condition{
				{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0)},
			},
		},
	}
	scraper.handleWorkloadWatchEventAt(watch.Added, wlHotSwap, t0)

	wlHotSwapFault := wlHotSwap.DeepCopy()
	wlHotSwapFault.Status.UnhealthyNodes = []kueuev1beta2.UnhealthyNode{{Name: "st-node-00"}}
	scraper.handleWorkloadWatchEventAt(watch.Modified, wlHotSwapFault, t0.Add(5*time.Second))

	wlHotSwapDone := wlHotSwap.DeepCopy()
	wlHotSwapDone.Status.UnhealthyNodes = nil // Kueue clears unhealthyNodes after swapping
	wlHotSwapDone.Status.Conditions = append(wlHotSwapDone.Status.Conditions, metav1.Condition{
		Type: kueuev1beta2.WorkloadFinished, Status: metav1.ConditionTrue, Reason: kueuev1beta2.WorkloadFinishedReasonSucceeded,
		LastTransitionTime: metav1.NewTime(t0.Add(16 * time.Second)),
	})
	scraper.handleWorkloadWatchEventAt(watch.Modified, wlHotSwapDone, t0.Add(16*time.Second))

	// B. NodeFailure Eviction with trueDurationSeconds & missingDurationMultiplier annotations
	wlNodeFail := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "wl-nodefail",
			Namespace:         "ai-lab",
			CreationTimestamp: metav1.NewTime(t0),
			OwnerReferences:   ownerRef("job-nodefail"),
			Annotations: map[string]string{
				"kueue-optimizer.gke.io/true-execution-time-seconds": "42.5",
				"kueue-optimizer.gke.io/missing-duration-multiplier": "2.5",
			},
		},
		Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-main"},
		Status: kueuev1beta2.WorkloadStatus{
			Admission:      &kueuev1beta2.Admission{ClusterQueue: "cq-main"},
			UnhealthyNodes: []kueuev1beta2.UnhealthyNode{{Name: "st-node-01"}},
			Conditions: []metav1.Condition{
				{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0)},
				{Type: kueuev1beta2.WorkloadEvicted, Status: metav1.ConditionTrue, Reason: kueuev1beta2.WorkloadEvictedDueToNodeFailures, LastTransitionTime: metav1.NewTime(t0.Add(7 * time.Second))},
			},
		},
	}
	scraper.handleWorkloadWatchEventAt(watch.Added, wlNodeFail, t0.Add(7*time.Second))

	// C. Terminal Failed Workload (must emit PartialExecution with InterruptionReasonFailed, NEVER FullExecution!)
	wlFailed := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "wl-failed",
			Namespace:         "ai-lab",
			CreationTimestamp: metav1.NewTime(t0),
			OwnerReferences:   ownerRef("job-failed"),
		},
		Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-main"},
		Status: kueuev1beta2.WorkloadStatus{
			Admission: &kueuev1beta2.Admission{ClusterQueue: "cq-main"},
			Conditions: []metav1.Condition{
				{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0.Add(2 * time.Second))},
			},
		},
	}
	scraper.handleWorkloadWatchEventAt(watch.Added, wlFailed, t0.Add(2*time.Second))
	wlFailedTerm := wlFailed.DeepCopy()
	wlFailedTerm.Status.Conditions = append(wlFailedTerm.Status.Conditions, metav1.Condition{
		Type: kueuev1beta2.WorkloadFinished, Status: metav1.ConditionTrue, Reason: kueuev1beta2.WorkloadFinishedReasonFailed,
		LastTransitionTime: metav1.NewTime(t0.Add(11 * time.Second)),
	})
	scraper.handleWorkloadWatchEventAt(watch.Modified, wlFailedTerm, t0.Add(11*time.Second))

	// D. In-Flight Admitted Workload flushed on Shutdown -> PartialExecution (InterruptionReasonScrapeEnded)
	wlInFlight := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "wl-inflight",
			Namespace:         "ai-lab",
			CreationTimestamp: metav1.NewTime(t0.Add(5 * time.Second)),
			OwnerReferences:   ownerRef("job-inflight"),
		},
		Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-main"},
		Status: kueuev1beta2.WorkloadStatus{
			Admission: &kueuev1beta2.Admission{ClusterQueue: "cq-main"},
			Conditions: []metav1.Condition{
				{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0.Add(5 * time.Second))},
			},
		},
	}
	scraper.handleWorkloadWatchEventAt(watch.Added, wlInFlight, t0.Add(5*time.Second))
	scraper.flushInFlightWorkloadsAsPartial(t0.Add(25 * time.Second))
	_ = scraper.execTimeLog.Sync()

	rawExec, err := os.ReadFile(scraper.cfg.ExecutionTimeFile)
	if err != nil {
		t.Fatalf("read execution-time.json: %v", err)
	}
	execEvs := readJSONLines[ExecutionTimeEvent](t, rawExec)

	byWl := make(map[string][]ExecutionTimeEvent)
	for _, ev := range execEvs {
		byWl[ev.Payload.WorkloadName] = append(byWl[ev.Payload.WorkloadName], ev)
	}

	// Verify A (wl-hotswap): Admitted + FullExecution(16s) with unhealthyNodes=["st-node-00"] and 0 PartialExecution
	hsEvs := byWl["wl-hotswap"]
	if len(hsEvs) != 2 || hsEvs[0].EventType != ExecutionEventAdmitted || hsEvs[1].EventType != ExecutionEventFull {
		t.Fatalf("wl-hotswap expected [Admitted, FullExecution], got %+v", hsEvs)
	}
	if len(hsEvs[1].Payload.UnhealthyNodes) != 1 || hsEvs[1].Payload.UnhealthyNodes[0] != "st-node-00" {
		t.Errorf("wl-hotswap FullExecution expected unhealthyNodes=[st-node-00], got %+v", hsEvs[1].Payload.UnhealthyNodes)
	}

	// Verify B (wl-nodefail): PartialExecution(7s, NodeFailure, preempted=false, trueDuration=42.5, mult=2.5)
	nfEvs := byWl["wl-nodefail"]
	if len(nfEvs) != 1 || nfEvs[0].EventType != ExecutionEventPartial || nfEvs[0].Payload.InterruptionReason != InterruptionReasonNodeFailure || nfEvs[0].Payload.Preempted {
		t.Fatalf("wl-nodefail expected [PartialExecution(NodeFailure, preempted=false)], got %+v", nfEvs)
	}
	if nfEvs[0].Payload.TrueDurationSeconds == nil || *nfEvs[0].Payload.TrueDurationSeconds != 42.5 ||
		nfEvs[0].Payload.MissingDurationMultiplier == nil || *nfEvs[0].Payload.MissingDurationMultiplier != 2.5 {
		t.Errorf("wl-nodefail missing trueDurationSeconds/missingDurationMultiplier: %+v", nfEvs[0].Payload)
	}

	// Verify C (wl-failed): Admitted + PartialExecution(9s, Failed), NO FullExecution
	flEvs := byWl["wl-failed"]
	if len(flEvs) != 2 || flEvs[1].EventType != ExecutionEventPartial || flEvs[1].Payload.InterruptionReason != InterruptionReasonFailed || *flEvs[1].Payload.ExecutionDurationSeconds != 9.0 {
		t.Fatalf("wl-failed expected [Admitted, PartialExecution(9s, Failed)], got %+v", flEvs)
	}

	// Verify D (wl-inflight): Admitted + PartialExecution(20s, ScrapeEnded, workloadState=Admitted)
	ifEvs := byWl["wl-inflight"]
	if len(ifEvs) != 2 || ifEvs[1].EventType != ExecutionEventPartial || ifEvs[1].Payload.InterruptionReason != InterruptionReasonScrapeEnded ||
		ifEvs[1].WorkloadState != WorkloadStateAdmitted || *ifEvs[1].Payload.ExecutionDurationSeconds != 20.0 {
		t.Fatalf("wl-inflight expected [Admitted, PartialExecution(20s, ScrapeEnded, state=Admitted)], got %+v", ifEvs)
	}
}
