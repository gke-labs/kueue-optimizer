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
	"fmt"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/utils/ptr"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	leaderworkersetv1 "sigs.k8s.io/lws/api/leaderworkerset/v1"
)

func TestLeaderWorkerSetMultiGroupAggregateWorkloadState(t *testing.T) {
	t0 := time.Date(2026, 11, 25, 8, 30, 0, 0, time.UTC)

	mkGroupWl := func(name string, admitted, quotaReserved bool) *kueuev1beta2.Workload {
		opts := []func(*kueuev1beta2.Workload){
			withWlCreated(t0),
			withWlAnnotations(map[string]string{
				KueueIsGroupWorkloadAnnotation: "true",
				KueueJobOwnerGVKAnnotation:     "leaderworkerset.x-k8s.io/v1, Kind=LeaderWorkerSet",
				KueueJobOwnerNameAnnotation:    "serve",
			}),
			withWlOwner("leaderworkerset.x-k8s.io/v1", "LeaderWorkerSet", "serve", false),
			withWlQueue("lq-main"),
		}
		if admitted {
			opts = append(opts, withWlAdmitted("", t0))
		}
		if quotaReserved {
			opts = append(opts, withWlCond(kueuev1beta2.WorkloadQuotaReserved, metav1.ConditionTrue, "QuotaReserved", t0))
		}
		return testWorkload("ai-lab", name, opts...)
	}

	mkLWS := func(ready, replicas int32) *leaderworkersetv1.LeaderWorkerSet {
		return testLWS("ai-lab", "serve", "lq-main", replicas, withLWSCreated(t0), withLWSReady(replicas, ready))
	}

	tests := []struct {
		name          string
		group0Admit   bool
		group0Reserve bool
		group1Admit   bool
		group1Reserve bool
		deleteGroup1  bool
		readyReplicas int32
		wantState     WorkloadState
	}{
		{
			name:          "group 0 Admitted and group 1 NotAdmitted stays Admitted",
			group0Admit:   true,
			group1Admit:   false,
			readyReplicas: 1,
			wantState:     WorkloadStateAdmitted,
		},
		{
			name:          "group 0 NotAdmitted and group 1 AdmissionInProgress is AdmissionInProgress",
			group0Admit:   false,
			group1Reserve: true,
			readyReplicas: 0,
			wantState:     WorkloadStateAdmissionInProgress,
		},
		{
			name:          "all groups NotAdmitted is NotAdmitted",
			group0Admit:   false,
			group1Admit:   false,
			readyReplicas: 0,
			wantState:     WorkloadStateNotAdmitted,
		},
		{
			name:          "deleting group 1 preserves group 0 Admitted state",
			group0Admit:   true,
			group1Admit:   false,
			deleteGroup1:  true,
			readyReplicas: 1,
			wantState:     WorkloadStateAdmitted,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			s := newTestScraper(t, Config{}, nil, nil, nil)
			wl0 := mkGroupWl("lws-serve-0", tc.group0Admit, tc.group0Reserve)
			wl1 := mkGroupWl("lws-serve-1", tc.group1Admit, tc.group1Reserve)
			s.handleWorkloadWatchEventAt(watch.Added, wl0, t0)
			s.handleWorkloadWatchEventAt(watch.Added, wl1, t0.Add(time.Second))
			if tc.deleteGroup1 {
				s.handleWorkloadWatchEventAt(watch.Deleted, wl1, t0.Add(2*time.Second))
			}

			s.handleLeaderWorkerSetWatchEventAt(watch.Added, mkLWS(tc.readyReplicas, 2), t0.Add(3*time.Second))

			evs := readWorkflowEvents(t, s)
			if len(evs) != 1 || evs[0].EventType != EventNew {
				t.Fatalf("expected 1 New LWS event, got:\n%s", dumpEvents(t, evs))
			}
			if evs[0].WorkloadState != tc.wantState {
				t.Errorf("LWS workloadState = %q, want %q", evs[0].WorkloadState, tc.wantState)
			}
		})
	}
}

func TestLeaderWorkerSetRejectsStaleOwnerNotFoundAfterDeletion(t *testing.T) {
	t0 := time.Date(2026, 11, 25, 12, 0, 0, 0, time.UTC)

	mkLWS := func() *leaderworkersetv1.LeaderWorkerSet {
		return testLWS("ai-lab", "serve", "lq-main", 1, withLWSCreated(t0), withLWSReady(1, 1))
	}
	mkLWSWl := func(name string, conds ...metav1.Condition) *kueuev1beta2.Workload {
		return testWorkload("ai-lab", name,
			withWlCreated(t0),
			withWlAnnotations(map[string]string{
				KueueIsGroupWorkloadAnnotation: "true",
				KueueJobOwnerGVKAnnotation:     "leaderworkerset.x-k8s.io/v1, Kind=LeaderWorkerSet",
				KueueJobOwnerNameAnnotation:    "serve",
			}),
			withWlOwner("leaderworkerset.x-k8s.io/v1", "LeaderWorkerSet", "serve", false),
			withWlQueue("lq-main"),
			withWlConds(conds...),
		)
	}

	s := newTestScraper(t, Config{}, nil, nil, nil)
	oKey := "LeaderWorkerSet/ai-lab/serve"

	// 1. LWS and its group Workload are active and Admitted.
	s.handleWorkloadWatchEventAt(watch.Added, mkLWSWl("lws-serve-0", wlCond(kueuev1beta2.WorkloadAdmitted, metav1.ConditionTrue, "Admitted", t0)), t0)
	s.handleLeaderWorkerSetWatchEventAt(watch.Added, mkLWS(), t0)

	// 2. LWS is deleted via watch -> all owner/lws maps and workflowState cleared atomically.
	s.handleLeaderWorkerSetWatchEventAt(watch.Deleted, mkLWS(), t0.Add(10*time.Second))

	s.mu.Lock()
	if _, ok := s.lwsWlStates[oKey]; ok {
		s.mu.Unlock()
		t.Fatalf("expected lwsWlStates[%s] cleared on LWS delete", oKey)
	}
	if _, ok := s.ownerStates[oKey]; ok {
		s.mu.Unlock()
		t.Fatalf("expected ownerStates[%s] cleared on LWS delete", oKey)
	}
	if _, ok := s.ownerToWorkload[oKey]; ok {
		s.mu.Unlock()
		t.Fatalf("expected ownerToWorkload[%s] cleared on LWS delete", oKey)
	}
	s.mu.Unlock()

	// 3. Stale Finished=True (OwnerNotFound) Workload arrives after LWS deletion -> must NOT repopulate maps.
	staleWl := mkLWSWl("lws-serve-0", wlCond(kueuev1beta2.WorkloadFinished, metav1.ConditionTrue, kueuev1beta2.WorkloadFinishedReasonOwnerNotFound, t0.Add(12*time.Second)))
	s.handleWorkloadWatchEventAt(watch.Modified, staleWl, t0.Add(12*time.Second))

	s.mu.Lock()
	_, hasLWSMap := s.lwsWlStates[oKey]
	_, hasOwnerState := s.ownerStates[oKey]
	_, hasOwnerWl := s.ownerToWorkload[oKey]
	s.mu.Unlock()
	if hasLWSMap || hasOwnerState || hasOwnerWl {
		t.Fatalf("stale OwnerNotFound Workload repopulated LWS maps: lwsWlStates=%v ownerStates=%v ownerToWorkload=%v",
			hasLWSMap, hasOwnerState, hasOwnerWl)
	}

	// 4. Recreated same-name LWS gets active Workload lws-serve-new-0; another stale OwnerNotFound Workload must not pollute it.
	s.handleWorkloadWatchEventAt(watch.Added, mkLWSWl("lws-serve-new-0", wlCond(kueuev1beta2.WorkloadAdmitted, metav1.ConditionTrue, "Admitted", t0.Add(20*time.Second))), t0.Add(20*time.Second))
	s.handleWorkloadWatchEventAt(watch.Modified, mkLWSWl("lws-serve-old-1", wlCond(kueuev1beta2.WorkloadFinished, metav1.ConditionTrue, kueuev1beta2.WorkloadFinishedReasonOwnerNotFound, t0.Add(21*time.Second))), t0.Add(21*time.Second))

	s.mu.Lock()
	gotWl := s.ownerToWorkload[oKey]
	gotState := s.ownerStates[oKey]
	_, pollutedOld := s.lwsWlStates[oKey]["lws-serve-old-1"]
	s.mu.Unlock()
	if gotWl != "lws-serve-new-0" || gotState != WorkloadStateAdmitted || pollutedOld {
		t.Fatalf("unexpected LWS state after stale OwnerNotFound: ownerWl=%q state=%q pollutedOld=%v", gotWl, gotState, pollutedOld)
	}
}

func TestLeaderWorkerSetUIDReplacementDropsPreviousIncarnationDurationHints(t *testing.T) {
	t0 := time.Date(2026, 11, 25, 12, 0, 0, 0, time.UTC)
	mkLWS := func(uid string, ann map[string]string) *leaderworkersetv1.LeaderWorkerSet {
		return testLWS("ai-lab", "serve", "lq-main", 1, withLWSUID(uid), withLWSCreated(t0), withLWSReady(1, 1), func(l *leaderworkersetv1.LeaderWorkerSet) {
			l.Annotations = ann
		})
	}

	s := newTestScraper(t, Config{}, nil, nil, nil)
	oKey := "LeaderWorkerSet/ai-lab/serve"

	// 1. The first incarnation carries a true-execution-time hint.
	s.handleLeaderWorkerSetWatchEventAt(watch.Added, mkLWS("lws-uid-1", map[string]string{"kueue-optimizer.gke.io/true-execution-time-seconds": "10"}), t0)
	s.mu.Lock()
	_, hadHint := s.ownerDurationHints[oKey]
	s.mu.Unlock()
	if !hadHint {
		t.Fatalf("expected ownerDurationHints[%s] recorded for the first LWS incarnation", oKey)
	}

	// 2. The same name reappears with a new UID and no hint before any Deleted event is observed.
	s.handleLeaderWorkerSetWatchEventAt(watch.Added, mkLWS("lws-uid-2", nil), t0.Add(10*time.Second))

	s.mu.Lock()
	defer s.mu.Unlock()
	if h, ok := s.ownerDurationHints[oKey]; ok {
		t.Errorf("expected the previous incarnation's duration hints dropped on LWS UID replacement, got %+v", h)
	}
	if got := s.ownerUIDs[oKey]; got != "lws-uid-2" {
		t.Errorf("ownerUIDs[%s] = %q, want lws-uid-2", oKey, got)
	}
}

func TestTrailingNonOwnerNotFoundLWSWorkloadDoesNotRepopulateDeletedLWS(t *testing.T) {
	t0 := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)
	s := newTestScraper(t, Config{}, nil, nil, nil)

	oKey := "LeaderWorkerSet/ai-lab/lws-serve"
	mkLWS := func(uid string, ts time.Time) *leaderworkersetv1.LeaderWorkerSet {
		return testLWS("ai-lab", "lws-serve", "lq-serve", 2, withLWSUID(uid), withLWSCreated(ts))
	}
	mkLWSWl := func(wlName, lwsUID string, conds ...metav1.Condition) *kueuev1beta2.Workload {
		return testWorkload("ai-lab", wlName,
			withWlOwner("leaderworkerset.x-k8s.io/v1", "LeaderWorkerSet", "lws-serve", false, lwsUID),
			withWlQueue("lq-serve"),
			withWlConds(conds...),
		)
	}

	// 1. Create LWS incarnation lws-uid-1 and admit its Workload.
	s.handleLeaderWorkerSetWatchEventAt(watch.Added, mkLWS("lws-uid-1", t0), t0)
	s.handleWorkloadWatchEventAt(watch.Added, mkLWSWl("lws-serve-old-0", "lws-uid-1", wlCond(kueuev1beta2.WorkloadAdmitted, metav1.ConditionTrue, "Admitted", t0.Add(time.Second))), t0.Add(time.Second))

	// 2. Delete LWS lws-uid-1.
	s.handleLeaderWorkerSetWatchEventAt(watch.Deleted, mkLWS("lws-uid-1", t0), t0.Add(5*time.Second))

	// 3. Trailing non-OwnerNotFound MODIFIED update (e.g., Evicted=True during teardown) arrives for lws-uid-1.
	s.handleWorkloadWatchEventAt(watch.Modified, mkLWSWl("lws-serve-old-0", "lws-uid-1", wlCond(kueuev1beta2.WorkloadEvicted, metav1.ConditionTrue, "Deactivated", t0.Add(6*time.Second))), t0.Add(6*time.Second))

	s.mu.Lock()
	_, hasLWSMap := s.lwsWlStates[oKey]
	_, hasOwnerState := s.ownerStates[oKey]
	_, hasOwnerWl := s.ownerToWorkload[oKey]
	s.mu.Unlock()
	if hasLWSMap || hasOwnerState || hasOwnerWl {
		t.Fatalf("trailing non-OwnerNotFound update repopulated deleted LWS maps: lwsWlStates=%v ownerStates=%v ownerToWorkload=%v",
			hasLWSMap, hasOwnerState, hasOwnerWl)
	}

	// 4. Recreated LWS lws-uid-2 gets its own active Workload; trailing updates for lws-uid-1 must not clobber it.
	s.handleLeaderWorkerSetWatchEventAt(watch.Added, mkLWS("lws-uid-2", t0.Add(10*time.Second)), t0.Add(10*time.Second))
	s.handleWorkloadWatchEventAt(watch.Added, mkLWSWl("lws-serve-new-0", "lws-uid-2", wlCond(kueuev1beta2.WorkloadAdmitted, metav1.ConditionTrue, "Admitted", t0.Add(11*time.Second))), t0.Add(11*time.Second))
	s.handleWorkloadWatchEventAt(watch.Modified, mkLWSWl("lws-serve-old-0", "lws-uid-1", wlCond(kueuev1beta2.WorkloadEvicted, metav1.ConditionTrue, "Deactivated", t0.Add(12*time.Second))), t0.Add(12*time.Second))

	s.mu.Lock()
	gotWl := s.ownerToWorkload[oKey]
	gotState := s.ownerStates[oKey]
	_, pollutedOld := s.lwsWlStates[oKey]["lws-serve-old-0"]
	s.mu.Unlock()
	if gotWl != "lws-serve-new-0" || gotState != WorkloadStateAdmitted || pollutedOld {
		t.Fatalf("trailing old LWS Workload polluted recreated LWS: ownerWl=%q state=%q pollutedOld=%v", gotWl, gotState, pollutedOld)
	}
}

func TestDeletedLWSUIDCapAndEmptyClusterNameClearing(t *testing.T) {
	t0 := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)

	t.Run("deletedLWSUIDs is bounded at maxDeletedDeploymentUID", func(t *testing.T) {
		s := newTestScraper(t, Config{}, nil, nil, nil)
		s.mu.Lock()
		for i := range maxDeletedDeploymentUID + 5 {
			s.clearLWSOwnershipLocked("LeaderWorkerSet/ai-lab/lws", "ai-lab", "lws", fmt.Sprintf("uid-%d", i))
		}
		gotLen := len(s.deletedLWSUIDs)
		s.mu.Unlock()
		if gotLen >= maxDeletedDeploymentUID {
			t.Fatalf("expected deletedLWSUIDs length to be bounded below %d, got %d", maxDeletedDeploymentUID, gotLen)
		}
	})

	t.Run("non-nil empty Status.ClusterName clears assignedClusterName on eviction", func(t *testing.T) {
		s := newTestScraper(t, Config{}, nil, nil, nil)
		wl := testWorkload("ai-lab", "wl-mk",
			withWlUID("wl-uid-1"),
			withWlOwner("batch/v1", "Job", "job-mk", true),
			withWlQueue("lq-main"),
			withWlCluster("worker-01"),
			withWlAdmitted("cq-main", t0),
		)
		s.handleWorkloadWatchEventAt(watch.Added, wl, t0)

		evicted := wl.DeepCopy()
		evicted.Status.ClusterName = ptr.To("")
		evicted.Status.NominatedClusterNames = []string{"worker-02"}
		evicted.Status.Conditions = []metav1.Condition{
			wlCond(kueuev1beta2.WorkloadAdmitted, metav1.ConditionFalse, "EvictedByPreemption", t0.Add(5*time.Second)),
			wlCond(kueuev1beta2.WorkloadEvicted, metav1.ConditionTrue, kueuev1beta2.WorkloadEvictedByPreemption, t0.Add(5*time.Second)),
		}
		s.handleWorkloadWatchEventAt(watch.Modified, evicted, t0.Add(5*time.Second))

		s.mu.Lock()
		st := s.workloadStates["ai-lab/wl-mk"]
		mk := s.ownerMultiKueue["Job/ai-lab/job-mk"]
		s.mu.Unlock()
		if st.assignedClusterName != "" || mk.assignedClusterName != "" || !mk.assignedClusterCleared {
			t.Fatalf("expected assignedClusterName cleared on empty Status.ClusterName pointer, got st=%q mk=%+v", st.assignedClusterName, mk)
		}
	})
}
