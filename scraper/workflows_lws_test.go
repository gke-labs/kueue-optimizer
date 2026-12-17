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
	"os"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/utils/ptr"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	leaderworkersetv1 "sigs.k8s.io/lws/api/leaderworkerset/v1"
)

func TestLeaderWorkerSetMultiGroupAggregateWorkloadState(t *testing.T) {
	t0 := time.Date(2026, 11, 25, 8, 30, 0, 0, time.UTC)

	mkGroupWl := func(name string, admitted, quotaReserved bool) *kueuev1beta2.Workload {
		var conds []metav1.Condition
		if admitted {
			conds = append(conds, metav1.Condition{
				Type:               kueuev1beta2.WorkloadAdmitted,
				Status:             metav1.ConditionTrue,
				Reason:             "Admitted",
				LastTransitionTime: metav1.NewTime(t0),
			})
		}
		if quotaReserved {
			conds = append(conds, metav1.Condition{
				Type:               kueuev1beta2.WorkloadQuotaReserved,
				Status:             metav1.ConditionTrue,
				Reason:             "QuotaReserved",
				LastTransitionTime: metav1.NewTime(t0),
			})
		}
		return &kueuev1beta2.Workload{
			ObjectMeta: metav1.ObjectMeta{
				Name:              name,
				Namespace:         "ai-lab",
				CreationTimestamp: metav1.NewTime(t0),
				Annotations: map[string]string{
					KueueIsGroupWorkloadAnnotation: "true",
					KueueJobOwnerGVKAnnotation:     "leaderworkerset.x-k8s.io/v1, Kind=LeaderWorkerSet",
					KueueJobOwnerNameAnnotation:    "serve",
				},
				OwnerReferences: []metav1.OwnerReference{
					{APIVersion: "leaderworkerset.x-k8s.io/v1", Kind: "LeaderWorkerSet", Name: "serve"},
				},
			},
			Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-main"},
			Status: kueuev1beta2.WorkloadStatus{
				Conditions: conds,
			},
		}
	}

	mkLWS := func(ready, replicas int32) *leaderworkersetv1.LeaderWorkerSet {
		return &leaderworkersetv1.LeaderWorkerSet{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "serve",
				Namespace:         "ai-lab",
				CreationTimestamp: metav1.NewTime(t0),
				Labels:            map[string]string{KueueQueueLabel: "lq-main"},
			},
			Spec: leaderworkersetv1.LeaderWorkerSetSpec{
				Replicas: ptr.To(replicas),
			},
			Status: leaderworkersetv1.LeaderWorkerSetStatus{
				Replicas:      replicas,
				ReadyReplicas: ready,
			},
		}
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

			rawWf, err := os.ReadFile(s.cfg.WorkflowsFile)
			if err != nil {
				t.Fatalf("read workflows.json: %v", err)
			}
			evs := readJSONLines[WorkflowEvent](t, rawWf)
			if len(evs) != 1 || evs[0].EventType != EventNew {
				t.Fatalf("expected 1 New LWS event, got %+v", evs)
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
		return &leaderworkersetv1.LeaderWorkerSet{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "serve",
				Namespace:         "ai-lab",
				CreationTimestamp: metav1.NewTime(t0),
				Labels:            map[string]string{KueueQueueLabel: "lq-main"},
			},
			Spec:   leaderworkersetv1.LeaderWorkerSetSpec{Replicas: ptr.To[int32](1)},
			Status: leaderworkersetv1.LeaderWorkerSetStatus{Replicas: 1, ReadyReplicas: 1},
		}
	}
	mkLWSWl := func(name string, conds ...metav1.Condition) *kueuev1beta2.Workload {
		return &kueuev1beta2.Workload{
			ObjectMeta: metav1.ObjectMeta{
				Name:              name,
				Namespace:         "ai-lab",
				CreationTimestamp: metav1.NewTime(t0),
				Annotations: map[string]string{
					KueueIsGroupWorkloadAnnotation: "true",
					KueueJobOwnerGVKAnnotation:     "leaderworkerset.x-k8s.io/v1, Kind=LeaderWorkerSet",
					KueueJobOwnerNameAnnotation:    "serve",
				},
				OwnerReferences: []metav1.OwnerReference{
					{APIVersion: "leaderworkerset.x-k8s.io/v1", Kind: "LeaderWorkerSet", Name: "serve"},
				},
			},
			Spec:   kueuev1beta2.WorkloadSpec{QueueName: "lq-main"},
			Status: kueuev1beta2.WorkloadStatus{Conditions: conds},
		}
	}

	s := newTestScraper(t, Config{}, nil, nil, nil)
	oKey := "LeaderWorkerSet/ai-lab/serve"

	// 1. LWS and its group Workload are active and Admitted.
	s.handleWorkloadWatchEventAt(watch.Added, mkLWSWl("lws-serve-0", metav1.Condition{
		Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0),
	}), t0)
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
	staleWl := mkLWSWl("lws-serve-0", metav1.Condition{
		Type:               kueuev1beta2.WorkloadFinished,
		Status:             metav1.ConditionTrue,
		Reason:             kueuev1beta2.WorkloadFinishedReasonOwnerNotFound,
		LastTransitionTime: metav1.NewTime(t0.Add(12 * time.Second)),
	})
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
	s.handleWorkloadWatchEventAt(watch.Added, mkLWSWl("lws-serve-new-0", metav1.Condition{
		Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0.Add(20 * time.Second)),
	}), t0.Add(20*time.Second))
	s.handleWorkloadWatchEventAt(watch.Modified, mkLWSWl("lws-serve-old-1", metav1.Condition{
		Type:               kueuev1beta2.WorkloadFinished,
		Status:             metav1.ConditionTrue,
		Reason:             kueuev1beta2.WorkloadFinishedReasonOwnerNotFound,
		LastTransitionTime: metav1.NewTime(t0.Add(21 * time.Second)),
	}), t0.Add(21*time.Second))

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
	mkLWS := func(ann map[string]string) *leaderworkersetv1.LeaderWorkerSet {
		return &leaderworkersetv1.LeaderWorkerSet{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "serve",
				Namespace:         "ai-lab",
				CreationTimestamp: metav1.NewTime(t0),
				Labels:            map[string]string{KueueQueueLabel: "lq-main"},
				Annotations:       ann,
			},
			Spec:   leaderworkersetv1.LeaderWorkerSetSpec{Replicas: ptr.To[int32](1)},
			Status: leaderworkersetv1.LeaderWorkerSetStatus{Replicas: 1, ReadyReplicas: 1},
		}
	}

	s := newTestScraper(t, Config{}, nil, nil, nil)
	oKey := "LeaderWorkerSet/ai-lab/serve"

	// 1. The first incarnation carries a true-execution-time hint.
	first := mkLWS(map[string]string{"kueue-optimizer.gke.io/true-execution-time-seconds": "10"})
	first.UID = "lws-uid-1"
	s.handleLeaderWorkerSetWatchEventAt(watch.Added, first, t0)
	s.mu.Lock()
	_, hadHint := s.ownerDurationHints[oKey]
	s.mu.Unlock()
	if !hadHint {
		t.Fatalf("expected ownerDurationHints[%s] recorded for the first LWS incarnation", oKey)
	}

	// 2. The same name reappears with a new UID and no hint before any Deleted event is observed.
	second := mkLWS(nil)
	second.UID = "lws-uid-2"
	s.handleLeaderWorkerSetWatchEventAt(watch.Added, second, t0.Add(10*time.Second))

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
		return &leaderworkersetv1.LeaderWorkerSet{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "lws-serve",
				Namespace:         "ai-lab",
				UID:               k8stypes.UID(uid),
				CreationTimestamp: metav1.NewTime(ts),
				Labels:            map[string]string{KueueQueueLabel: "lq-serve"},
			},
			Spec: leaderworkersetv1.LeaderWorkerSetSpec{
				Replicas: ptr.To(int32(2)),
			},
		}
	}
	mkLWSWl := func(wlName, lwsUID string, conds ...metav1.Condition) *kueuev1beta2.Workload {
		return &kueuev1beta2.Workload{
			ObjectMeta: metav1.ObjectMeta{
				Name:      wlName,
				Namespace: "ai-lab",
				OwnerReferences: []metav1.OwnerReference{
					{
						APIVersion: "leaderworkerset.x-k8s.io/v1",
						Kind:       "LeaderWorkerSet",
						Name:       "lws-serve",
						UID:        k8stypes.UID(lwsUID),
					},
				},
			},
			Spec:   kueuev1beta2.WorkloadSpec{QueueName: "lq-serve"},
			Status: kueuev1beta2.WorkloadStatus{Conditions: conds},
		}
	}

	// 1. Create LWS incarnation lws-uid-1 and admit its Workload.
	s.handleLeaderWorkerSetWatchEventAt(watch.Added, mkLWS("lws-uid-1", t0), t0)
	s.handleWorkloadWatchEventAt(watch.Added, mkLWSWl("lws-serve-old-0", "lws-uid-1", metav1.Condition{
		Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0.Add(1 * time.Second)),
	}), t0.Add(1*time.Second))

	// 2. Delete LWS lws-uid-1.
	s.handleLeaderWorkerSetWatchEventAt(watch.Deleted, mkLWS("lws-uid-1", t0), t0.Add(5*time.Second))

	// 3. Trailing non-OwnerNotFound MODIFIED update (e.g., Evicted=True during teardown) arrives for lws-uid-1.
	s.handleWorkloadWatchEventAt(watch.Modified, mkLWSWl("lws-serve-old-0", "lws-uid-1", metav1.Condition{
		Type: kueuev1beta2.WorkloadEvicted, Status: metav1.ConditionTrue, Reason: "Deactivated", LastTransitionTime: metav1.NewTime(t0.Add(6 * time.Second)),
	}), t0.Add(6*time.Second))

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
	s.handleWorkloadWatchEventAt(watch.Added, mkLWSWl("lws-serve-new-0", "lws-uid-2", metav1.Condition{
		Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0.Add(11 * time.Second)),
	}), t0.Add(11*time.Second))
	s.handleWorkloadWatchEventAt(watch.Modified, mkLWSWl("lws-serve-old-0", "lws-uid-1", metav1.Condition{
		Type: kueuev1beta2.WorkloadEvicted, Status: metav1.ConditionTrue, Reason: "Deactivated", LastTransitionTime: metav1.NewTime(t0.Add(12 * time.Second)),
	}), t0.Add(12*time.Second))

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
		wl := &kueuev1beta2.Workload{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "wl-mk",
				Namespace: "ai-lab",
				UID:       "wl-uid-1",
				OwnerReferences: []metav1.OwnerReference{
					{APIVersion: "batch/v1", Kind: "Job", Name: "job-mk", Controller: ptr.To(true)},
				},
			},
			Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-main"},
			Status: kueuev1beta2.WorkloadStatus{
				ClusterName: ptr.To("worker-01"),
				Admission:   &kueuev1beta2.Admission{ClusterQueue: "cq-main"},
				Conditions: []metav1.Condition{{
					Type:               kueuev1beta2.WorkloadAdmitted,
					Status:             metav1.ConditionTrue,
					Reason:             "Admitted",
					LastTransitionTime: metav1.NewTime(t0),
				}},
			},
		}
		s.handleWorkloadWatchEventAt(watch.Added, wl, t0)

		evicted := wl.DeepCopy()
		evicted.Status.ClusterName = ptr.To("")
		evicted.Status.NominatedClusterNames = []string{"worker-02"}
		evicted.Status.Conditions = []metav1.Condition{
			{
				Type:               kueuev1beta2.WorkloadAdmitted,
				Status:             metav1.ConditionFalse,
				Reason:             "EvictedByPreemption",
				LastTransitionTime: metav1.NewTime(t0.Add(5 * time.Second)),
			},
			{
				Type:               kueuev1beta2.WorkloadEvicted,
				Status:             metav1.ConditionTrue,
				Reason:             kueuev1beta2.WorkloadEvictedByPreemption,
				LastTransitionTime: metav1.NewTime(t0.Add(5 * time.Second)),
			},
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
