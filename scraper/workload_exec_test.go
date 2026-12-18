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
	"k8s.io/utils/ptr"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
)

func TestWorkloadExecutionTimeTracking(t *testing.T) {
	scraper := newTestScraper(t, Config{HashNames: true}, nil, nil, nil)

	t0 := time.Date(2026, 10, 30, 10, 0, 0, 0, time.UTC)
	tAdmit1 := t0.Add(5 * time.Second)
	tPreempt := t0.Add(20 * time.Second) // 15s partial execution
	tAdmit2 := t0.Add(30 * time.Second)
	tFinish := t0.Add(75 * time.Second) // 45s full execution

	wl := testWorkload("ai-lab", "jobset-train-01-wl",
		withWlCreated(t0),
		withWlOwner("jobset.x-k8s.io/v1alpha2", "JobSet", "jobset-train-01", true),
		withWlQueue("ai-lab-lq"),
		withWlAdmitted("ai-lab-cq", tAdmit1),
	)

	// 1. Workload gets admitted.
	scraper.handleWorkloadWatchEvent(watch.Added, wl)

	// 2. Workload gets preempted after 15s.
	wlPreempted := wl.DeepCopy()
	wlPreempted.Status.Conditions = []metav1.Condition{
		wlCond(kueuev1beta2.WorkloadAdmitted, metav1.ConditionFalse, "NoReservation", tPreempt),
		wlCond(kueuev1beta2.WorkloadPreempted, metav1.ConditionTrue, kueuev1beta2.InClusterQueueReason, tPreempt, "Preempted by higher-priority workload"),
	}
	scraper.handleWorkloadWatchEvent(watch.Modified, wlPreempted)

	// 3. Workload gets re-admitted at tAdmit2.
	wlReadmitted := wl.DeepCopy()
	wlReadmitted.Status.Conditions = []metav1.Condition{
		wlCond(kueuev1beta2.WorkloadAdmitted, metav1.ConditionTrue, "Admitted", tAdmit2),
	}
	scraper.handleWorkloadWatchEvent(watch.Modified, wlReadmitted)

	// 4. Workload finishes without preemption at tFinish (45s execution).
	wlFinished := wlReadmitted.DeepCopy()
	wlFinished.Status.Conditions = append(wlFinished.Status.Conditions,
		wlCond(kueuev1beta2.WorkloadFinished, metav1.ConditionTrue, kueuev1beta2.WorkloadFinishedReasonSucceeded, tFinish, "JobSet completed successfully"))
	scraper.handleWorkloadWatchEvent(watch.Modified, wlFinished)

	// 5. Subsequent metadata/finalizer update on finished workload must NOT re-emit Admitted.
	scraper.handleWorkloadWatchEvent(watch.Modified, wlFinished)

	execEvents := readExecEvents(t, scraper)

	if len(execEvents) != 4 {
		t.Fatalf("expected 4 execution-time events (Admitted, PartialExecution, Admitted, FullExecution), got %d:\n%s", len(execEvents), dumpEvents(t, execEvents))
	}

	if execEvents[0].EventType != ExecutionEventAdmitted || execEvents[0].WorkloadState != WorkloadStateAdmitted {
		t.Errorf("event[0] expected Admitted with workloadState=Admitted, got:\n%s", dumpEvents(t, execEvents[0]))
	}
	if execEvents[1].EventType != ExecutionEventPartial || execEvents[1].WorkloadState != WorkloadStateNotAdmitted || execEvents[1].Payload.ExecutionType != "Partial" || !execEvents[1].Payload.Preempted {
		t.Errorf("event[1] expected PartialExecution with workloadState=NotAdmitted and preempted=true, got:\n%s", dumpEvents(t, execEvents[1]))
	}
	if execEvents[1].Payload.ExecutionDurationSeconds == nil || *execEvents[1].Payload.ExecutionDurationSeconds != 15.0 {
		t.Errorf("event[1] expected 15s partial execution duration, got %v", execEvents[1].Payload.ExecutionDurationSeconds)
	}
	if execEvents[2].EventType != ExecutionEventAdmitted || execEvents[2].WorkloadState != WorkloadStateAdmitted {
		t.Errorf("event[2] expected second Admitted event with workloadState=Admitted, got:\n%s", dumpEvents(t, execEvents[2]))
	}
	if execEvents[3].EventType != ExecutionEventFull || execEvents[3].WorkloadState != WorkloadStateAdmitted || execEvents[3].Payload.ExecutionType != "Full" || execEvents[3].Payload.Preempted {
		t.Errorf("event[3] expected FullExecution with workloadState=Admitted and preempted=false, got:\n%s", dumpEvents(t, execEvents[3]))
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
	jsSuspended := testJobSet("ai-lab", "jobset-state-test", "ai-lab-lq", withJSCreated(t0), withJSSuspend(true))
	scraper.handleJobSetWatchEvent(watch.Added, jsSuspended)

	jsUnsuspended := jsSuspended.DeepCopy()
	jsUnsuspended.Spec.Suspend = ptr.To(false)
	scraper.handleJobSetWatchEvent(watch.Modified, jsUnsuspended)

	childJobSuspended := testJob("ai-lab", "jobset-state-test-workers-0", "",
		withJobCreated(t0),
		withJobOwner("jobset.x-k8s.io/v1alpha2", "JobSet", "jobset-state-test", false),
		withJobSuspend(true),
	)
	scraper.handleJobWatchEvent(watch.Added, childJobSuspended)

	childJobUnsuspended := childJobSuspended.DeepCopy()
	childJobUnsuspended.Spec.Suspend = ptr.To(false)
	scraper.handleJobWatchEvent(watch.Modified, childJobUnsuspended)

	wfEvents := readWorkflowEvents(t, scraper)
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

	wl := testWorkload("ai-lab", "wl-stale-admit",
		withWlCreated(t0),
		withWlOwner("jobset.x-k8s.io/v1alpha2", "JobSet", "jobset-stale-admit", true),
		withWlQueue("ai-lab-lq"),
		withWlAdmitted("ai-lab-cq", tAdmit1),
	)

	// 1. Initial admission at tAdmit1.
	scraper.handleWorkloadWatchEvent(watch.Added, wl)

	// 2. Preemption starts at tPreempt while Admitted=True (tAdmit1) is STILL latched during two-phase eviction.
	wlEvicting := wl.DeepCopy()
	wlEvicting.Status.Conditions = []metav1.Condition{
		wlCond(kueuev1beta2.WorkloadAdmitted, metav1.ConditionTrue, "Admitted", tAdmit1),
		wlCond(kueuev1beta2.WorkloadEvicted, metav1.ConditionTrue, kueuev1beta2.WorkloadEvictedByPreemption, tPreempt, "Preempted to accommodate higher-priority workload"),
		wlCond(kueuev1beta2.WorkloadPreempted, metav1.ConditionTrue, kueuev1beta2.InClusterQueueReason, tPreempt, "Preempted in ClusterQueue"),
	}
	scraper.handleWorkloadWatchEvent(watch.Modified, wlEvicting)

	// 3. Additional pod/condition updates arrive while eviction is STILL active and Admitted=True (tAdmit1) remains latched.
	wlEvictingUpdate := wlEvicting.DeepCopy()
	wlEvictingUpdate.Status.Conditions = append(wlEvictingUpdate.Status.Conditions,
		wlCond(kueuev1beta2.WorkloadPodsReady, metav1.ConditionFalse, "PodsTerminating", tPreempt.Add(time.Second)))
	scraper.handleWorkloadWatchEvent(watch.Modified, wlEvictingUpdate)
	if !scraper.workloadStates["ai-lab/wl-stale-admit"].currentlyAdmitted {
		t.Errorf("expected currentlyAdmitted to stay consistent with Kueue Admitted=True while eviction is in flight")
	}

	// 4. Eviction completes and Kueue flips Admitted=False -> currentlyAdmitted becomes false.
	wlEvictedDone := wlEvicting.DeepCopy()
	wlEvictedDone.Status.Conditions[0] = wlCond(kueuev1beta2.WorkloadAdmitted, metav1.ConditionFalse, kueuev1beta2.WorkloadAdmittedReasonNoReservation, tPreempt.Add(2*time.Second))
	scraper.handleWorkloadWatchEvent(watch.Modified, wlEvictedDone)
	if scraper.workloadStates["ai-lab/wl-stale-admit"].currentlyAdmitted {
		t.Errorf("expected currentlyAdmitted=false once Kueue sets Admitted=False")
	}

	// 5. Even if Preempted/Evicted are cleared before Admitted updates its LastTransitionTime away from tAdmit1,
	// stale tAdmit1 must NOT re-emit Admitted.
	wlStaleAdmittedTimestamp := wl.DeepCopy()
	wlStaleAdmittedTimestamp.Status.Conditions = []metav1.Condition{wlCond(kueuev1beta2.WorkloadAdmitted, metav1.ConditionTrue, "Admitted", tAdmit1)}
	scraper.handleWorkloadWatchEvent(watch.Modified, wlStaleAdmittedTimestamp)

	// 6. Genuine re-admission at tAdmit2 emits a fresh Admitted event.
	wlReadmitted := wl.DeepCopy()
	wlReadmitted.Status.Conditions = []metav1.Condition{wlCond(kueuev1beta2.WorkloadAdmitted, metav1.ConditionTrue, "Admitted", tAdmit2)}
	scraper.handleWorkloadWatchEvent(watch.Modified, wlReadmitted)

	// 7. Non-preemption eviction (e.g. PodsReadyTimeout) while Admitted=True (tAdmit2) is still latched must NOT emit
	// duplicate Admitted, and must record a deduplicated PartialExecution with interruptionReason=PodsReadyTimeout.
	wlNonPreemptEvict := wlReadmitted.DeepCopy()
	wlNonPreemptEvict.Status.Conditions = append(wlNonPreemptEvict.Status.Conditions,
		wlCond(kueuev1beta2.WorkloadEvicted, metav1.ConditionTrue, kueuev1beta2.WorkloadEvictedByPodsReadyTimeout, tAdmit2.Add(10*time.Second)))
	scraper.handleWorkloadWatchEvent(watch.Modified, wlNonPreemptEvict)
	scraper.handleWorkloadWatchEvent(watch.Modified, wlNonPreemptEvict)

	execEvents := readExecEvents(t, scraper)
	if len(execEvents) != 4 {
		t.Fatalf("expected strictly 4 events (Admitted@tAdmit1, PartialExecution@tPreempt, Admitted@tAdmit2, PartialExecution@PodsReadyTimeout), got %d:\n%s", len(execEvents), dumpEvents(t, execEvents))
	}
	if execEvents[0].EventType != ExecutionEventAdmitted || !execEvents[0].Payload.AdmittedTime.Time.Equal(tAdmit1) {
		t.Errorf("event[0] expected Admitted at %v, got:\n%s", tAdmit1, dumpEvents(t, execEvents[0]))
	}
	if execEvents[1].EventType != ExecutionEventPartial || *execEvents[1].Payload.ExecutionDurationSeconds != 15.0 ||
		execEvents[1].Payload.InterruptionReason != InterruptionReasonPreempted || !execEvents[1].Payload.Preempted {
		t.Errorf("event[1] expected PartialExecution (15s, Preempted), got:\n%s", dumpEvents(t, execEvents[1]))
	}
	if execEvents[2].EventType != ExecutionEventAdmitted || !execEvents[2].Payload.AdmittedTime.Time.Equal(tAdmit2) || execEvents[2].Payload.PreemptionCount != 1 {
		t.Errorf("event[2] expected Admitted at %v with preemptionCount=1, got:\n%s", tAdmit2, dumpEvents(t, execEvents[2]))
	}
	if execEvents[3].EventType != ExecutionEventPartial || *execEvents[3].Payload.ExecutionDurationSeconds != 10.0 ||
		execEvents[3].Payload.InterruptionReason != InterruptionReasonPodsReadyTimeout || execEvents[3].Payload.Preempted {
		t.Errorf("event[3] expected PartialExecution (10s, PodsReadyTimeout, preempted=false), got:\n%s", dumpEvents(t, execEvents[3]))
	}
}

func TestFullExecutionWhenCompletionWinsPreemptionRace(t *testing.T) {
	t0 := time.Date(2026, 11, 1, 13, 0, 0, 0, time.UTC)
	tAdmit := t0.Add(5 * time.Second)
	tPreempt := t0.Add(24 * time.Second)
	tFinish := t0.Add(25 * time.Second)

	wlAdmitted := testWorkload("ai-lab", "wl-preempt-race",
		withWlCreated(t0),
		withWlOwner("jobset.x-k8s.io/v1alpha2", "JobSet", "jobset-preempt-race", true),
		withWlQueue("ai-lab-lq"),
		withWlAdmitted("ai-lab-cq", tAdmit),
	)

	wlPreempting := wlAdmitted.DeepCopy()
	wlPreempting.Status.Conditions = append(wlPreempting.Status.Conditions,
		wlCond(kueuev1beta2.WorkloadPreempted, metav1.ConditionTrue, kueuev1beta2.InClusterQueueReason, tPreempt))

	wlSucceededWithLatchedPreempted := wlPreempting.DeepCopy()
	wlSucceededWithLatchedPreempted.Status.Conditions = append(wlSucceededWithLatchedPreempted.Status.Conditions,
		wlCond(kueuev1beta2.WorkloadFinished, metav1.ConditionTrue, kueuev1beta2.WorkloadFinishedReasonSucceeded, tFinish, "Job completed successfully before eviction"))

	wlFailedPreempted := testWorkload("ai-lab", "wl-preempt-failed",
		withWlCreated(t0),
		withWlOwner("jobset.x-k8s.io/v1alpha2", "JobSet", "jobset-preempt-race", true),
		withWlQueue("ai-lab-lq"),
		withWlConds(
			wlCond(kueuev1beta2.WorkloadAdmitted, metav1.ConditionFalse, kueuev1beta2.WorkloadAdmittedReasonNoReservation, tPreempt),
			wlCond(kueuev1beta2.WorkloadPreempted, metav1.ConditionTrue, kueuev1beta2.InClusterQueueReason, tPreempt),
			wlCond(kueuev1beta2.WorkloadFinished, metav1.ConditionTrue, kueuev1beta2.WorkloadFinishedReasonFailed, tFinish),
		),
	)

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

			got := readExecEvents(t, scraper)
			if len(got) != len(tc.want) {
				t.Fatalf("expected %d events, got %d:\n%s", len(tc.want), len(got), dumpEvents(t, got))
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

	mkJobWl := func(wlName, jobName string, created, admitted time.Time, opts ...func(*kueuev1beta2.Workload)) *kueuev1beta2.Workload {
		base := []func(*kueuev1beta2.Workload){
			withWlCreated(created),
			withWlOwner("batch/v1", "Job", jobName, true),
			withWlQueue("lq-main"),
			withWlAdmitted("cq-main", admitted),
		}
		return testWorkload("ai-lab", wlName, append(base, opts...)...)
	}

	// A. TAS Hot-Swap (unhealthyNodes populated transiently, then cleared by Kueue while staying Admitted -> FullExecution retains unhealthyNodes!)
	wlHotSwap := mkJobWl("wl-hotswap", "job-hotswap", t0, t0)
	scraper.handleWorkloadWatchEventAt(watch.Added, wlHotSwap, t0)

	wlHotSwapFault := wlHotSwap.DeepCopy()
	wlHotSwapFault.Status.UnhealthyNodes = []kueuev1beta2.UnhealthyNode{{Name: "st-node-00"}}
	scraper.handleWorkloadWatchEventAt(watch.Modified, wlHotSwapFault, t0.Add(5*time.Second))

	wlHotSwapDone := wlHotSwap.DeepCopy()
	wlHotSwapDone.Status.UnhealthyNodes = nil // Kueue clears unhealthyNodes after swapping
	wlHotSwapDone.Status.Conditions = append(wlHotSwapDone.Status.Conditions,
		wlCond(kueuev1beta2.WorkloadFinished, metav1.ConditionTrue, kueuev1beta2.WorkloadFinishedReasonSucceeded, t0.Add(16*time.Second)))
	scraper.handleWorkloadWatchEventAt(watch.Modified, wlHotSwapDone, t0.Add(16*time.Second))

	// B. NodeFailure Eviction with trueDurationSeconds & missingDurationMultiplier annotations
	wlNodeFail := mkJobWl("wl-nodefail", "job-nodefail", t0, t0,
		withWlAnnotations(map[string]string{
			"kueue-optimizer.gke.io/true-execution-time-seconds": "42.5",
			"kueue-optimizer.gke.io/missing-duration-multiplier": "2.5",
		}),
		withWlEvicted(kueuev1beta2.WorkloadEvictedDueToNodeFailures, t0.Add(7*time.Second)),
		func(w *kueuev1beta2.Workload) {
			w.Status.UnhealthyNodes = []kueuev1beta2.UnhealthyNode{{Name: "st-node-01"}}
		},
	)
	scraper.handleWorkloadWatchEventAt(watch.Added, wlNodeFail, t0.Add(7*time.Second))

	// C. Terminal Failed Workload (must emit PartialExecution with InterruptionReasonFailed, NEVER FullExecution!)
	wlFailed := mkJobWl("wl-failed", "job-failed", t0, t0.Add(2*time.Second))
	scraper.handleWorkloadWatchEventAt(watch.Added, wlFailed, t0.Add(2*time.Second))
	wlFailedTerm := wlFailed.DeepCopy()
	wlFailedTerm.Status.Conditions = append(wlFailedTerm.Status.Conditions,
		wlCond(kueuev1beta2.WorkloadFinished, metav1.ConditionTrue, kueuev1beta2.WorkloadFinishedReasonFailed, t0.Add(11*time.Second)))
	scraper.handleWorkloadWatchEventAt(watch.Modified, wlFailedTerm, t0.Add(11*time.Second))

	// D. In-Flight Admitted Workload flushed on Shutdown -> PartialExecution (InterruptionReasonScrapeEnded)
	wlInFlight := mkJobWl("wl-inflight", "job-inflight", t0.Add(5*time.Second), t0.Add(5*time.Second))
	scraper.handleWorkloadWatchEventAt(watch.Added, wlInFlight, t0.Add(5*time.Second))
	scraper.flushInFlightWorkloadsAsPartial(t0.Add(25 * time.Second))
	_ = scraper.execTimeLog.Sync()

	execEvs := readExecEvents(t, scraper)

	byWl := make(map[string][]ExecutionTimeEvent)
	for _, ev := range execEvs {
		byWl[ev.Payload.WorkloadName] = append(byWl[ev.Payload.WorkloadName], ev)
	}

	// Verify A (wl-hotswap): Admitted + FullExecution(16s) with unhealthyNodes=["st-node-00"] and 0 PartialExecution
	hsEvs := byWl["wl-hotswap"]
	if len(hsEvs) != 2 || hsEvs[0].EventType != ExecutionEventAdmitted || hsEvs[1].EventType != ExecutionEventFull {
		t.Fatalf("wl-hotswap expected [Admitted, FullExecution], got:\n%s", dumpEvents(t, hsEvs))
	}
	if len(hsEvs[1].Payload.UnhealthyNodes) != 1 || hsEvs[1].Payload.UnhealthyNodes[0] != "st-node-00" {
		t.Errorf("wl-hotswap FullExecution expected unhealthyNodes=[st-node-00], got %+v", hsEvs[1].Payload.UnhealthyNodes)
	}

	// Verify B (wl-nodefail): PartialExecution(7s, NodeFailure, preempted=false, trueDuration=42.5, mult=2.5)
	nfEvs := byWl["wl-nodefail"]
	if len(nfEvs) != 1 || nfEvs[0].EventType != ExecutionEventPartial || nfEvs[0].Payload.InterruptionReason != InterruptionReasonNodeFailure || nfEvs[0].Payload.Preempted {
		t.Fatalf("wl-nodefail expected [PartialExecution(NodeFailure, preempted=false)], got:\n%s", dumpEvents(t, nfEvs))
	}
	if nfEvs[0].Payload.TrueDurationSeconds == nil || *nfEvs[0].Payload.TrueDurationSeconds != 42.5 ||
		nfEvs[0].Payload.MissingDurationMultiplier == nil || *nfEvs[0].Payload.MissingDurationMultiplier != 2.5 {
		t.Errorf("wl-nodefail missing trueDurationSeconds/missingDurationMultiplier:\n%s", dumpEvents(t, nfEvs[0].Payload))
	}

	// Verify C (wl-failed): Admitted + PartialExecution(9s, Failed), NO FullExecution
	flEvs := byWl["wl-failed"]
	if len(flEvs) != 2 || flEvs[1].EventType != ExecutionEventPartial || flEvs[1].Payload.InterruptionReason != InterruptionReasonFailed || *flEvs[1].Payload.ExecutionDurationSeconds != 9.0 {
		t.Fatalf("wl-failed expected [Admitted, PartialExecution(9s, Failed)], got:\n%s", dumpEvents(t, flEvs))
	}

	// Verify D (wl-inflight): Admitted + PartialExecution(20s, ScrapeEnded, workloadState=Admitted)
	ifEvs := byWl["wl-inflight"]
	if len(ifEvs) != 2 || ifEvs[1].EventType != ExecutionEventPartial || ifEvs[1].Payload.InterruptionReason != InterruptionReasonScrapeEnded ||
		ifEvs[1].WorkloadState != WorkloadStateAdmitted || *ifEvs[1].Payload.ExecutionDurationSeconds != 20.0 {
		t.Fatalf("wl-inflight expected [Admitted, PartialExecution(20s, ScrapeEnded, state=Admitted)], got:\n%s", dumpEvents(t, ifEvs))
	}
}
