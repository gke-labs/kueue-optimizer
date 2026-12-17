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
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
)

func TestWorkloadSliceReplacedRecordedAsPartialExecution(t *testing.T) {
	t0 := time.Date(2026, 11, 25, 8, 0, 0, 0, time.UTC)

	tests := []struct {
		name           string
		finishedReason string
		wantEventType  ExecutionEventType
		wantIntReason  string
	}{
		{
			name:           "WorkloadSliceReplaced emits PartialExecution not FullExecution",
			finishedReason: kueuev1beta2.WorkloadSliceReplaced,
			wantEventType:  ExecutionEventPartial,
			wantIntReason:  InterruptionReasonSliceReplaced,
		},
		{
			name:           "Succeeded still emits FullExecution",
			finishedReason: kueuev1beta2.WorkloadFinishedReasonSucceeded,
			wantEventType:  ExecutionEventFull,
			wantIntReason:  "",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			s := newTestScraper(t, Config{}, nil, nil, nil)
			wl := testWorkload("ai-lab", "job-elastic-1a2b3",
				withWlCreated(t0),
				withWlOwner("batch/v1", "Job", "elastic", true),
				withWlQueue("lq-main"),
				withWlAdmitted("cq-main", t0),
			)
			s.handleWorkloadWatchEventAt(watch.Added, wl, t0)

			wlDone := wl.DeepCopy()
			wlDone.Status.Conditions = append(wlDone.Status.Conditions,
				wlCond(kueuev1beta2.WorkloadFinished, metav1.ConditionTrue, tc.finishedReason, t0.Add(20*time.Second), "Workload finished with "+tc.finishedReason))
			s.handleWorkloadWatchEventAt(watch.Modified, wlDone, t0.Add(20*time.Second))
			// Shutdown flush must NOT emit a duplicate ScrapeEnded for finished/replaced slice.
			s.flushInFlightWorkloadsAsPartial(t0.Add(60 * time.Second))

			evs := readExecEvents(t, s)
			if len(evs) != 2 {
				t.Fatalf("expected 2 events [Admitted, %s], got %d:\n%s", tc.wantEventType, len(evs), dumpEvents(t, evs))
			}
			if evs[1].EventType != tc.wantEventType {
				t.Errorf("evs[1].EventType = %q, want %q", evs[1].EventType, tc.wantEventType)
			}
			if evs[1].Payload.InterruptionReason != tc.wantIntReason {
				t.Errorf("evs[1].Payload.InterruptionReason = %q, want %q", evs[1].Payload.InterruptionReason, tc.wantIntReason)
			}
			if evs[1].Payload.Reason != tc.finishedReason {
				t.Errorf("evs[1].Payload.Reason = %q, want %q", evs[1].Payload.Reason, tc.finishedReason)
			}
			if evs[1].Payload.Preempted {
				t.Errorf("expected Preempted=false for %s", tc.finishedReason)
			}
		})
	}
}

func TestWorkloadSliceReplacedPredecessorAndLatchedPreempted(t *testing.T) {
	t0 := time.Date(2026, 11, 25, 11, 0, 0, 0, time.UTC)

	mkSlice := func(name string, conds ...metav1.Condition) *kueuev1beta2.Workload {
		return testWorkload("ai-lab", name,
			withWlCreated(t0),
			withWlOwner("batch/v1", "Job", "elastic-job", true),
			withWlQueue("lq-main"),
			withWlAdmission("cq-main"),
			withWlConds(conds...),
		)
	}

	t.Run("predecessor WorkloadSliceReplaced and GC delete do not clobber active replacement slice", func(t *testing.T) {
		s := newTestScraper(t, Config{}, nil, nil, nil)
		oKey := "Job/ai-lab/elastic-job"

		// 1. slice1 is admitted, then replacement slice2 is admitted first (standard Kueue elastic handoff).
		slice1 := mkSlice("job-elastic-slice1", wlCond(kueuev1beta2.WorkloadAdmitted, metav1.ConditionTrue, "Admitted", t0))
		slice2 := mkSlice("job-elastic-slice2", wlCond(kueuev1beta2.WorkloadAdmitted, metav1.ConditionTrue, "Admitted", t0.Add(15*time.Second)))
		s.handleWorkloadWatchEventAt(watch.Added, slice1, t0)
		s.handleWorkloadWatchEventAt(watch.Added, slice2, t0.Add(15*time.Second))

		// 2. slice1 transitions to Finished=True (WorkloadSliceReplaced) AFTER slice2 is already Admitted.
		slice1Replaced := slice1.DeepCopy()
		slice1Replaced.Status.Conditions = append(slice1Replaced.Status.Conditions,
			wlCond(kueuev1beta2.WorkloadFinished, metav1.ConditionTrue, kueuev1beta2.WorkloadSliceReplaced, t0.Add(16*time.Second), "Replaced by slice2"))
		s.handleWorkloadWatchEventAt(watch.Modified, slice1Replaced, t0.Add(16*time.Second))

		s.mu.Lock()
		gotWl := s.ownerToWorkload[oKey]
		gotState := s.ownerStates[oKey]
		s.mu.Unlock()
		if gotWl != "job-elastic-slice2" || gotState != WorkloadStateAdmitted {
			t.Fatalf("after predecessor WorkloadSliceReplaced: ownerToWorkload=%q ownerState=%q, want job-elastic-slice2 / Admitted", gotWl, gotState)
		}

		// 3. GC deletes slice1 -> must NOT wipe slice2's ownerToWorkload or ownerStates.
		s.handleWorkloadWatchEventAt(watch.Deleted, slice1Replaced, t0.Add(20*time.Second))

		s.mu.Lock()
		gotWl = s.ownerToWorkload[oKey]
		gotState = s.ownerStates[oKey]
		s.mu.Unlock()
		if gotWl != "job-elastic-slice2" || gotState != WorkloadStateAdmitted {
			t.Fatalf("after predecessor GC delete: ownerToWorkload=%q ownerState=%q, want job-elastic-slice2 / Admitted", gotWl, gotState)
		}

		evs := readExecEvents(t, s)
		if len(evs) != 3 {
			t.Fatalf("expected 3 events [Admitted(slice1), Admitted(slice2), PartialExecution(slice1)], got %d:\n%s", len(evs), dumpEvents(t, evs))
		}
		if evs[2].EventType != ExecutionEventPartial || evs[2].Payload.InterruptionReason != InterruptionReasonSliceReplaced || evs[2].Payload.WorkloadName != "job-elastic-slice1" {
			t.Errorf("evs[2] = %s, want PartialExecution(WorkloadSliceReplaced) for slice1", dumpEvents(t, evs[2]))
		}
	})

	t.Run("latched Preempted=True does not suppress terminal WorkloadSliceReplaced or leak ScrapeEnded", func(t *testing.T) {
		s := newTestScraper(t, Config{}, nil, nil, nil)

		// 1. Initial admission at t0.
		slice1 := mkSlice("job-elastic-latched", wlCond(kueuev1beta2.WorkloadAdmitted, metav1.ConditionTrue, "Admitted", t0))
		s.handleWorkloadWatchEventAt(watch.Added, slice1, t0)

		// 2. Preempted at t0+10s.
		preemptCond := wlCond(kueuev1beta2.WorkloadPreempted, metav1.ConditionTrue, kueuev1beta2.InClusterQueueReason, t0.Add(10*time.Second), "Preempted in ClusterQueue")
		slice1Preempted := mkSlice("job-elastic-latched",
			wlCond(kueuev1beta2.WorkloadAdmitted, metav1.ConditionFalse, kueuev1beta2.WorkloadAdmittedReasonNoReservation, t0.Add(10*time.Second)),
			preemptCond,
		)
		s.handleWorkloadWatchEventAt(watch.Modified, slice1Preempted, t0.Add(10*time.Second))

		// 3. Re-admitted at t0+20s (Preempted cleared on re-admission).
		slice1Readmitted := mkSlice("job-elastic-latched", wlCond(kueuev1beta2.WorkloadAdmitted, metav1.ConditionTrue, "Admitted", t0.Add(20*time.Second)))
		s.handleWorkloadWatchEventAt(watch.Modified, slice1Readmitted, t0.Add(20*time.Second))

		// 4. Finished=True (WorkloadSliceReplaced) at t0+35s while old Preempted=True (t0+10s) is still latched.
		slice1Replaced := mkSlice("job-elastic-latched",
			wlCond(kueuev1beta2.WorkloadAdmitted, metav1.ConditionTrue, "Admitted", t0.Add(20*time.Second)),
			preemptCond,
			wlCond(kueuev1beta2.WorkloadFinished, metav1.ConditionTrue, kueuev1beta2.WorkloadSliceReplaced, t0.Add(35*time.Second), "Superseded by scaled slice"),
		)
		s.handleWorkloadWatchEventAt(watch.Modified, slice1Replaced, t0.Add(35*time.Second))

		// 5. Shutdown flush must NOT emit a bogus ScrapeEnded.
		s.flushInFlightWorkloadsAsPartial(t0.Add(60 * time.Second))

		evs := readExecEvents(t, s)
		if len(evs) != 4 {
			t.Fatalf("expected 4 events [Admitted, Partial(Preempted), Admitted, Partial(WorkloadSliceReplaced)], got %d:\n%s", len(evs), dumpEvents(t, evs))
		}
		last := evs[3]
		if last.EventType != ExecutionEventPartial || last.Payload.InterruptionReason != InterruptionReasonSliceReplaced {
			t.Errorf("evs[3] = %s, want PartialExecution(WorkloadSliceReplaced)", dumpEvents(t, last))
		}
		if last.Payload.Preempted {
			t.Errorf("expected Preempted=false on WorkloadSliceReplaced override, got true")
		}
		if last.Payload.PreemptionCount != 1 || last.Payload.InterruptionCount != 2 {
			t.Errorf("expected preemptionCount=1 interruptionCount=2, got %d / %d", last.Payload.PreemptionCount, last.Payload.InterruptionCount)
		}
		if last.Payload.ExecutionDurationSeconds == nil || *last.Payload.ExecutionDurationSeconds != 15.0 {
			t.Errorf("expected 15s duration for second slice run, got %v", last.Payload.ExecutionDurationSeconds)
		}
	})
}

func TestUnrecordedLatchedPreemptionDoesNotMaskLaterFinishedEvent(t *testing.T) {
	t0 := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)
	cases := []struct {
		name              string
		finishedReason    string
		wantInterruption  string
		finishedAtOffset  time.Duration
		preemptedAtOffset time.Duration
	}{
		{
			name:              "WorkloadSliceReplaced overrides unrecorded earlier Preempted",
			finishedReason:    kueuev1beta2.WorkloadSliceReplaced,
			wantInterruption:  InterruptionReasonSliceReplaced,
			preemptedAtOffset: 10 * time.Second,
			finishedAtOffset:  35 * time.Second,
		},
		{
			name:              "Later Failed overrides unrecorded earlier Preempted",
			finishedReason:    "Failed",
			wantInterruption:  InterruptionReasonFailed,
			preemptedAtOffset: 10 * time.Second,
			finishedAtOffset:  35 * time.Second,
		},
		{
			name:              "Later OwnerNotFound overrides unrecorded earlier Preempted",
			finishedReason:    kueuev1beta2.WorkloadFinishedReasonOwnerNotFound,
			wantInterruption:  InterruptionReasonDeleted,
			preemptedAtOffset: 10 * time.Second,
			finishedAtOffset:  35 * time.Second,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := newTestScraper(t, Config{}, nil, nil, nil)
			// First time scraper sees this Workload (e.g., after t0 or 410 gap):
			// Preempted=True at t+10s is still latched, re-admitted at t+20s, and Finished=True at t+35s.
			wl := testWorkload("ai-lab", "job-wl-1",
				withWlCreated(t0),
				withWlOwner("batch/v1", "Job", "job-1", true),
				withWlQueue("lq-1"),
				withWlPreempted("InClusterQueue", t0.Add(tc.preemptedAtOffset)),
				withWlAdmitted("cq-1", t0.Add(20*time.Second)),
				withWlFinished(tc.finishedReason, t0.Add(tc.finishedAtOffset)),
			)
			s.handleWorkloadWatchEventAt(watch.Added, wl, t0.Add(tc.finishedAtOffset))

			evs := readExecEvents(t, s)
			if len(evs) != 1 {
				t.Fatalf("expected 1 terminal PartialExecution event, got %d:\n%s", len(evs), dumpEvents(t, evs))
			}
			if evs[0].EventType != ExecutionEventPartial {
				t.Fatalf("expected PartialExecution, got %q", evs[0].EventType)
			}
			if evs[0].Payload.InterruptionReason != tc.wantInterruption {
				t.Fatalf("expected InterruptionReason=%q, got %q (reason=%q)",
					tc.wantInterruption, evs[0].Payload.InterruptionReason, evs[0].Payload.Reason)
			}
			if evs[0].Payload.ExecutionDurationSeconds == nil || *evs[0].Payload.ExecutionDurationSeconds != 15 {
				t.Fatalf("expected duration 15s (t+35s - t+20s), got %v", evs[0].Payload.ExecutionDurationSeconds)
			}
		})
	}
}
