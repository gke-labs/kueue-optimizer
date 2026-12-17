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
	"context"
	"os"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/utils/ptr"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	kueuefake "sigs.k8s.io/kueue/client-go/clientset/versioned/fake"
)

func TestSubSecondPartialExecutionDoesNotUseCumulativePastSeconds(t *testing.T) {
	scraper := newTestScraper(t, Config{}, nil, nil, nil)

	t0 := time.Date(2026, 11, 1, 14, 0, 0, 0, time.UTC)
	tAdmit1 := t0.Add(5 * time.Second)
	tPreempt1 := t0.Add(25 * time.Second) // 20s first run
	tAdmit2 := t0.Add(40 * time.Second)
	tPreempt2 := t0.Add(40 * time.Second) // sub-second second run in same RFC3339 second

	wl := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "wl-subsec-preempt",
			Namespace:         "ai-lab",
			CreationTimestamp: metav1.NewTime(t0),
			OwnerReferences: []metav1.OwnerReference{
				{
					APIVersion: "jobset.x-k8s.io/v1alpha2",
					Kind:       "JobSet",
					Name:       "jobset-subsec-preempt",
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

	// Cycle 1: Admitted at tAdmit1, preempted at tPreempt1 (20s).
	scraper.handleWorkloadWatchEvent(watch.Added, wl)

	wlPreempt1 := wl.DeepCopy()
	wlPreempt1.Status.AccumulatedPastExecutionTimeSeconds = ptr.To[int32](20)
	wlPreempt1.Status.Conditions = []metav1.Condition{
		{
			Type:               kueuev1beta2.WorkloadAdmitted,
			Status:             metav1.ConditionFalse,
			Reason:             kueuev1beta2.WorkloadAdmittedReasonNoReservation,
			LastTransitionTime: metav1.NewTime(tPreempt1),
		},
		{
			Type:               kueuev1beta2.WorkloadPreempted,
			Status:             metav1.ConditionTrue,
			Reason:             kueuev1beta2.InClusterQueueReason,
			LastTransitionTime: metav1.NewTime(tPreempt1),
		},
	}
	scraper.handleWorkloadWatchEvent(watch.Modified, wlPreempt1)

	// Cycle 2: Re-admitted at tAdmit2, then preempted within the same second (tPreempt2 == tAdmit2)
	// while cumulative AccumulatedPastExecutionTimeSeconds is still 20 from Cycle 1.
	wlAdmit2 := wl.DeepCopy()
	wlAdmit2.Status.AccumulatedPastExecutionTimeSeconds = ptr.To[int32](20)
	wlAdmit2.Status.Conditions = []metav1.Condition{
		{
			Type:               kueuev1beta2.WorkloadAdmitted,
			Status:             metav1.ConditionTrue,
			Reason:             "Admitted",
			LastTransitionTime: metav1.NewTime(tAdmit2),
		},
	}
	scraper.handleWorkloadWatchEvent(watch.Modified, wlAdmit2)

	wlPreempt2 := wlAdmit2.DeepCopy()
	wlPreempt2.Status.Conditions = []metav1.Condition{
		{
			Type:               kueuev1beta2.WorkloadAdmitted,
			Status:             metav1.ConditionFalse,
			Reason:             kueuev1beta2.WorkloadAdmittedReasonNoReservation,
			LastTransitionTime: metav1.NewTime(tPreempt2),
		},
		{
			Type:               kueuev1beta2.WorkloadPreempted,
			Status:             metav1.ConditionTrue,
			Reason:             kueuev1beta2.InClusterQueueReason,
			LastTransitionTime: metav1.NewTime(tPreempt2),
		},
	}
	scraper.handleWorkloadWatchEvent(watch.Modified, wlPreempt2)

	rawExec, err := os.ReadFile(scraper.cfg.ExecutionTimeFile)
	if err != nil {
		t.Fatalf("read execution-time.json: %v", err)
	}
	execEvents := readJSONLines[ExecutionTimeEvent](t, rawExec)
	if len(execEvents) != 4 {
		t.Fatalf("expected 4 execution-time events, got %d:\n%s", len(execEvents), string(rawExec))
	}
	if execEvents[1].EventType != ExecutionEventPartial || *execEvents[1].Payload.ExecutionDurationSeconds != 20.0 {
		t.Errorf("cycle 1 expected 20s PartialExecution, got %+v", execEvents[1].Payload)
	}
	if execEvents[3].EventType != ExecutionEventPartial || execEvents[3].Payload.ExecutionDurationSeconds == nil || *execEvents[3].Payload.ExecutionDurationSeconds != 0.0 || execEvents[3].Payload.ExecutionDuration != "0s" {
		t.Errorf("cycle 2 sub-second preemption expected 0s PartialExecution (must NOT substitute cumulative 20s), got %+v", execEvents[3].Payload)
	}
}

func TestDeletedAdmittedWorkloadEmitsDeletedPartialAndClearsScrapeEnded(t *testing.T) {
	scraper := newTestScraper(t, Config{}, nil, nil, nil)
	t0 := time.Date(2026, 11, 22, 10, 0, 0, 0, time.UTC)

	wl := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "wl-deleted-running",
			Namespace:         "ai-lab",
			CreationTimestamp: metav1.NewTime(t0),
			OwnerReferences: []metav1.OwnerReference{
				{
					APIVersion: "batch/v1",
					Kind:       "Job",
					Name:       "job-deleted-running",
					Controller: ptr.To(true),
				},
			},
		},
		Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-main"},
		Status: kueuev1beta2.WorkloadStatus{
			Admission: &kueuev1beta2.Admission{ClusterQueue: "cq-main"},
			Conditions: []metav1.Condition{
				{
					Type:               kueuev1beta2.WorkloadAdmitted,
					Status:             metav1.ConditionTrue,
					Reason:             "Admitted",
					LastTransitionTime: metav1.NewTime(t0.Add(10 * time.Second)),
				},
			},
		},
	}

	// Admitted at t0+10s, deleted at t0+60s, scraper stops 2 hours later (t0+7200s).
	scraper.handleWorkloadWatchEventAt(watch.Added, wl, t0.Add(10*time.Second))
	scraper.handleWorkloadWatchEventAt(watch.Deleted, wl, t0.Add(60*time.Second))
	scraper.flushInFlightWorkloadsAsPartial(t0.Add(7200 * time.Second))
	_ = scraper.execTimeLog.Sync()

	rawExec, err := os.ReadFile(scraper.cfg.ExecutionTimeFile)
	if err != nil {
		t.Fatalf("read execution-time.json: %v", err)
	}
	evs := readJSONLines[ExecutionTimeEvent](t, rawExec)
	if len(evs) != 2 {
		t.Fatalf("expected strictly 2 events [Admitted, PartialExecution(Deleted)], got %d:\n%s", len(evs), string(rawExec))
	}
	if evs[1].EventType != ExecutionEventPartial || evs[1].Payload.InterruptionReason != InterruptionReasonDeleted {
		t.Fatalf("expected PartialExecution with InterruptionReason=%q, got %+v", InterruptionReasonDeleted, evs[1])
	}
	if evs[1].Payload.ExecutionDurationSeconds == nil || *evs[1].Payload.ExecutionDurationSeconds != 50.0 {
		t.Errorf("expected 50s deleted partial duration (not 7190s ScrapeEnded), got %v", evs[1].Payload.ExecutionDurationSeconds)
	}
}

func TestNeverAdmittedEvictedWorkloadEmitsZeroPartialExecution(t *testing.T) {
	scraper := newTestScraper(t, Config{}, nil, nil, nil)
	t0 := time.Date(2026, 11, 22, 10, 0, 0, 0, time.UTC)

	ownerRef := []metav1.OwnerReference{
		{
			APIVersion: "batch/v1",
			Kind:       "Job",
			Name:       "job-never-admitted",
			Controller: ptr.To(true),
		},
	}
	// 1. Workload evicted by AdmissionCheck 30m after creation without ever being admitted.
	wlPendingEvicted := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "wl-ac-evicted",
			Namespace:         "ai-lab",
			CreationTimestamp: metav1.NewTime(t0),
			OwnerReferences:   ownerRef,
		},
		Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-main"},
		Status: kueuev1beta2.WorkloadStatus{
			Conditions: []metav1.Condition{
				{
					Type:               kueuev1beta2.WorkloadAdmitted,
					Status:             metav1.ConditionFalse,
					Reason:             "UnsatisfiedChecks",
					LastTransitionTime: metav1.NewTime(t0),
				},
				{
					Type:               kueuev1beta2.WorkloadEvicted,
					Status:             metav1.ConditionTrue,
					Reason:             "AdmissionCheck",
					Message:            "ProvisioningRequest timed out",
					LastTransitionTime: metav1.NewTime(t0.Add(1800 * time.Second)),
				},
			},
		},
	}
	scraper.handleWorkloadWatchEventAt(watch.Added, wlPendingEvicted, t0.Add(1800*time.Second))

	// 2. Startup-pending workload with latched historical Preempted=True and zero observed admission / past seconds.
	wlLatchedPreemptPending := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "wl-latched-pending",
			Namespace:         "ai-lab",
			CreationTimestamp: metav1.NewTime(t0.Add(-3600 * time.Second)),
			OwnerReferences: []metav1.OwnerReference{
				{APIVersion: "batch/v1", Kind: "Job", Name: "job-latched", Controller: ptr.To(true)},
			},
		},
		Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-main"},
		Status: kueuev1beta2.WorkloadStatus{
			Conditions: []metav1.Condition{
				{
					Type:               kueuev1beta2.WorkloadAdmitted,
					Status:             metav1.ConditionFalse,
					Reason:             kueuev1beta2.WorkloadAdmittedReasonNoReservation,
					LastTransitionTime: metav1.NewTime(t0.Add(-600 * time.Second)),
				},
				{
					Type:               kueuev1beta2.WorkloadPreempted,
					Status:             metav1.ConditionTrue,
					Reason:             kueuev1beta2.InClusterQueueReason,
					LastTransitionTime: metav1.NewTime(t0.Add(-600 * time.Second)),
				},
			},
		},
	}
	scraper.handleWorkloadWatchEventAt(watch.Added, wlLatchedPreemptPending, t0)
	_ = scraper.execTimeLog.Sync()

	rawExec, err := os.ReadFile(scraper.cfg.ExecutionTimeFile)
	if err != nil {
		t.Fatalf("read execution-time.json: %v", err)
	}
	evs := readJSONLines[ExecutionTimeEvent](t, rawExec)
	if len(evs) != 0 {
		t.Fatalf("expected 0 PartialExecution events for never-admitted / unmeasured pre-scrape pending workloads, got %d:\n%s", len(evs), string(rawExec))
	}
}

func TestSyncInitialWorkloadsSkipsPreFinishedWorkloads(t *testing.T) {
	t0 := time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC)
	preFinTime := metav1.NewTime(t0.Add(-10 * time.Minute))
	admitTime := metav1.NewTime(t0.Add(-1 * time.Minute))
	ctrlTrue := true

	preFinishedWl := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "job-old-failed-11111",
			Namespace:         "ai-lab",
			UID:               "uid-old-finished",
			CreationTimestamp: metav1.NewTime(t0.Add(-20 * time.Minute)),
			OwnerReferences: []metav1.OwnerReference{
				{APIVersion: "batch/v1", Kind: "Job", Name: "old-failed", Controller: &ctrlTrue},
			},
		},
		Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-a"},
		Status: kueuev1beta2.WorkloadStatus{
			Admission: &kueuev1beta2.Admission{ClusterQueue: "cq-a"},
			Conditions: []metav1.Condition{
				{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, LastTransitionTime: metav1.NewTime(t0.Add(-19 * time.Minute))},
				{Type: kueuev1beta2.WorkloadFinished, Status: metav1.ConditionTrue, Reason: kueuev1beta2.WorkloadFinishedReasonFailed, LastTransitionTime: preFinTime},
			},
		},
	}
	activeWl := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "job-active-22222",
			Namespace:         "ai-lab",
			UID:               "uid-active",
			CreationTimestamp: admitTime,
			OwnerReferences: []metav1.OwnerReference{
				{APIVersion: "batch/v1", Kind: "Job", Name: "active-job", Controller: &ctrlTrue},
			},
		},
		Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-a"},
		Status: kueuev1beta2.WorkloadStatus{
			Admission: &kueuev1beta2.Admission{ClusterQueue: "cq-a"},
			Conditions: []metav1.Condition{
				{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, LastTransitionTime: admitTime},
			},
		},
	}

	kueueClient := kueuefake.NewSimpleClientset(preFinishedWl, activeWl)
	s := newTestScraper(t, Config{}, nil, kueueClient, nil)
	s.syncInitialWorkloads(context.Background(), t0)

	// Subsequent Modified and Deleted events for the same pre-finished UID must also be ignored.
	s.handleWorkloadWatchEventAt(watch.Modified, preFinishedWl, t0.Add(5*time.Second))
	s.handleWorkloadWatchEventAt(watch.Deleted, preFinishedWl, t0.Add(10*time.Second))

	rawExec, err := os.ReadFile(s.cfg.ExecutionTimeFile)
	if err != nil {
		t.Fatalf("read execution-time.json: %v", err)
	}
	events := readJSONLines[ExecutionTimeEvent](t, rawExec)
	if len(events) != 1 {
		t.Fatalf("expected exactly 1 execution-time event (only active workload), got %d: %+v", len(events), events)
	}
	if events[0].Payload.WorkloadName != "job-active-22222" {
		t.Fatalf("expected active workload event, got %q", events[0].Payload.WorkloadName)
	}

	// Recreating the same Workload name with a new UID must resume tracking normally.
	recreatedWl := activeWl.DeepCopy()
	recreatedWl.Name = preFinishedWl.Name
	recreatedWl.UID = "uid-recreated-new"
	s.handleWorkloadWatchEventAt(watch.Added, recreatedWl, t0.Add(15*time.Second))

	rawExec, err = os.ReadFile(s.cfg.ExecutionTimeFile)
	if err != nil {
		t.Fatalf("re-read execution-time.json: %v", err)
	}
	events = readJSONLines[ExecutionTimeEvent](t, rawExec)
	if len(events) != 2 || events[1].Payload.WorkloadName != preFinishedWl.Name {
		t.Fatalf("expected recreated workload with new UID to be tracked, got %+v", events)
	}
}

func TestWatchWorkloadsLoopRelistHonorsPreT0FinishedWorkloads(t *testing.T) {
	t0 := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	preFinished := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "old-finished-wl",
			Namespace:         "ai-lab",
			UID:               "wl-old-uid",
			CreationTimestamp: metav1.NewTime(t0.Add(-1 * time.Hour)),
			OwnerReferences:   []metav1.OwnerReference{{APIVersion: "batch/v1", Kind: "Job", Name: "old-job", Controller: ptr.To(true)}},
		},
		Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-a"},
		Status: kueuev1beta2.WorkloadStatus{
			Admission: &kueuev1beta2.Admission{ClusterQueue: "cq-a"},
			Conditions: []metav1.Condition{
				{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0.Add(-55 * time.Minute))},
				{Type: kueuev1beta2.WorkloadFinished, Status: metav1.ConditionTrue, Reason: kueuev1beta2.WorkloadFinishedReasonSucceeded, LastTransitionTime: metav1.NewTime(t0.Add(-50 * time.Minute))},
			},
		},
	}
	postT0Finished := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "new-finished-wl",
			Namespace:         "ai-lab",
			UID:               "wl-new-uid",
			CreationTimestamp: metav1.NewTime(t0.Add(5 * time.Second)),
			OwnerReferences:   []metav1.OwnerReference{{APIVersion: "batch/v1", Kind: "Job", Name: "new-job", Controller: ptr.To(true)}},
		},
		Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-a"},
		Status: kueuev1beta2.WorkloadStatus{
			Admission: &kueuev1beta2.Admission{ClusterQueue: "cq-a"},
			Conditions: []metav1.Condition{
				{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0.Add(6 * time.Second))},
				{Type: kueuev1beta2.WorkloadFinished, Status: metav1.ConditionTrue, Reason: kueuev1beta2.WorkloadFinishedReasonSucceeded, LastTransitionTime: metav1.NewTime(t0.Add(12 * time.Second))},
			},
		},
	}

	kueueClient := kueuefake.NewSimpleClientset(preFinished, postT0Finished)
	s := newTestScraper(t, Config{}, nil, kueueClient, nil)
	s.mu.Lock()
	s.startupTime = t0
	s.mu.Unlock()

	ctx, cancel := context.WithCancel(context.Background())
	ready := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.watchWorkloadsLoop(ctx, "", func() { close(ready) })
	}()
	select {
	case <-ready:
	case <-time.After(3 * time.Second):
		t.Fatal("watchWorkloadsLoop did not become ready")
	}
	cancel()
	<-done

	evs := readJSONLines[ExecutionTimeEvent](t, mustReadFile(t, s.cfg.ExecutionTimeFile))
	for _, ev := range evs {
		if ev.Payload.WorkloadName == "old-finished-wl" {
			t.Fatalf("pre-t0 Finished=True Workload was replayed on relist: %+v", ev)
		}
	}
	if len(evs) != 2 || evs[0].EventType != ExecutionEventAdmitted || evs[1].EventType != ExecutionEventFull || evs[1].Payload.WorkloadName != "new-finished-wl" {
		t.Fatalf("expected only post-t0 Workload [Admitted, FullExecution], got %+v", evs)
	}
	s.mu.Lock()
	gotPreUID := s.preFinishedWorkloads["ai-lab/old-finished-wl"]
	s.mu.Unlock()
	if gotPreUID != "wl-old-uid" {
		t.Errorf("preFinishedWorkloads[ai-lab/old-finished-wl] = %q, want wl-old-uid", gotPreUID)
	}
}

func TestEvictedWorkloadFinishedWithoutReadmissionDoesNotEmitPhantomZeroSecPartial(t *testing.T) {
	t0 := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)

	t.Run("Trigger A: Evicted then OwnerNotFound without re-admission emits single PartialExecution", func(t *testing.T) {
		s := newTestScraper(t, Config{}, nil, nil, nil)
		wl := &kueuev1beta2.Workload{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "wl-evict-del",
				Namespace:         "ai-lab",
				UID:               "wl-uid-a",
				CreationTimestamp: metav1.NewTime(t0),
				OwnerReferences:   []metav1.OwnerReference{{APIVersion: "batch/v1", Kind: "Job", Name: "job-a", Controller: ptr.To(true)}},
			},
			Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-a"},
			Status: kueuev1beta2.WorkloadStatus{
				Admission: &kueuev1beta2.Admission{ClusterQueue: "cq-a"},
				Conditions: []metav1.Condition{
					{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0)},
				},
			},
		}
		s.handleWorkloadWatchEventAt(watch.Added, wl, t0)

		evicted := wl.DeepCopy()
		evicted.Status.Conditions = []metav1.Condition{
			{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionFalse, Reason: "NoReservation", LastTransitionTime: metav1.NewTime(t0.Add(10 * time.Second))},
			{Type: kueuev1beta2.WorkloadEvicted, Status: metav1.ConditionTrue, Reason: kueuev1beta2.WorkloadEvictedByPodsReadyTimeout, LastTransitionTime: metav1.NewTime(t0.Add(10 * time.Second))},
		}
		s.handleWorkloadWatchEventAt(watch.Modified, evicted, t0.Add(10*time.Second))

		finished := evicted.DeepCopy()
		finished.Status.Conditions = append(finished.Status.Conditions, metav1.Condition{
			Type: kueuev1beta2.WorkloadFinished, Status: metav1.ConditionTrue, Reason: kueuev1beta2.WorkloadFinishedReasonOwnerNotFound, LastTransitionTime: metav1.NewTime(t0.Add(15 * time.Second)),
		})
		s.handleWorkloadWatchEventAt(watch.Modified, finished, t0.Add(15*time.Second))

		evs := readJSONLines[ExecutionTimeEvent](t, mustReadFile(t, s.cfg.ExecutionTimeFile))
		if len(evs) != 2 {
			t.Fatalf("expected 2 events [Admitted, PartialExecution(10s)], got %d: %+v", len(evs), evs)
		}
		if evs[1].EventType != ExecutionEventPartial || evs[1].Payload.InterruptionCount != 1 || *evs[1].Payload.ExecutionDurationSeconds != 10 {
			t.Fatalf("unexpected PartialExecution event: %+v", evs[1])
		}
	})

	t.Run("Trigger B: coalesced Evicted+Finished followed by finalizer update emits single PartialExecution", func(t *testing.T) {
		s := newTestScraper(t, Config{}, nil, nil, nil)
		wl := &kueuev1beta2.Workload{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "wl-coalesced",
				Namespace:         "ai-lab",
				UID:               "wl-uid-b",
				CreationTimestamp: metav1.NewTime(t0),
				OwnerReferences:   []metav1.OwnerReference{{APIVersion: "batch/v1", Kind: "Job", Name: "job-b", Controller: ptr.To(true)}},
			},
			Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-a"},
			Status: kueuev1beta2.WorkloadStatus{
				AccumulatedPastExecutionTimeSeconds: ptr.To(int32(12)),
				Admission:                           &kueuev1beta2.Admission{ClusterQueue: "cq-a"},
				Conditions: []metav1.Condition{
					{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionFalse, Reason: "NoReservation", LastTransitionTime: metav1.NewTime(t0.Add(12 * time.Second))},
					{Type: kueuev1beta2.WorkloadEvicted, Status: metav1.ConditionTrue, Reason: kueuev1beta2.WorkloadEvictedByPodsReadyTimeout, LastTransitionTime: metav1.NewTime(t0.Add(12 * time.Second))},
					{Type: kueuev1beta2.WorkloadFinished, Status: metav1.ConditionTrue, Reason: kueuev1beta2.WorkloadFinishedReasonOwnerNotFound, LastTransitionTime: metav1.NewTime(t0.Add(15 * time.Second))},
				},
			},
		}
		s.handleWorkloadWatchEventAt(watch.Added, wl, t0.Add(15*time.Second))
		wlFinalizerCleared := wl.DeepCopy()
		wlFinalizerCleared.ResourceVersion = "2"
		s.handleWorkloadWatchEventAt(watch.Modified, wlFinalizerCleared, t0.Add(16*time.Second))

		evs := readJSONLines[ExecutionTimeEvent](t, mustReadFile(t, s.cfg.ExecutionTimeFile))
		if len(evs) != 1 || evs[0].EventType != ExecutionEventPartial || evs[0].Payload.InterruptionCount != 1 {
			t.Fatalf("expected exactly 1 PartialExecution across coalesced+finalizer events, got %d: %+v", len(evs), evs)
		}
	})
}
