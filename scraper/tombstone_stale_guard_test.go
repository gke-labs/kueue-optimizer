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
	"fmt"
	"os"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	kubefake "k8s.io/client-go/kubernetes/fake"
)

func TestTombstonePruningAndAbsentDeletedPodEviction(t *testing.T) {
	t0 := time.Date(2026, 11, 25, 10, 0, 0, 0, time.UTC)

	t.Run("scrapePeriodicOnly prunes expired deletedPods and deletedInfra tombstones while keeping fresh ones", func(t *testing.T) {
		s := newTestScraper(t, Config{}, kubefake.NewSimpleClientset(), nil, nil)
		s.tombstoneRetention = 5 * time.Minute

		s.mu.Lock()
		s.deletedPods["ai-lab/old-pod"] = podDeletionTombstone{uid: "u-old", deletedAt: t0, rv: 10}
		s.deletedPods["ai-lab/fresh-pod"] = podDeletionTombstone{uid: "u-fresh", deletedAt: t0.Add(4 * time.Minute), rv: 20}
		s.deletedInfra["Node"] = map[string]infraTombstone{
			"old-node":   {deletedAt: t0, rv: 11},
			"fresh-node": {deletedAt: t0.Add(4 * time.Minute), rv: 21},
		}
		s.deletedInfra["ClusterQueue"] = map[string]infraTombstone{
			"old-cq": {deletedAt: t0, rv: 12},
		}
		s.mu.Unlock()

		// Tick at t0+6m: cutoff is t0+1m -> old-* expired, fresh-* retained, empty ClusterQueue map deleted.
		s.scrapePeriodicOnly(context.Background(), t0.Add(6*time.Minute))

		s.mu.Lock()
		defer s.mu.Unlock()
		if _, exists := s.deletedPods["ai-lab/old-pod"]; exists {
			t.Errorf("expected expired deletedPods entry ai-lab/old-pod to be pruned")
		}
		if _, exists := s.deletedPods["ai-lab/fresh-pod"]; !exists {
			t.Errorf("expected fresh deletedPods entry ai-lab/fresh-pod to be retained")
		}
		if _, exists := s.deletedInfra["Node"]["old-node"]; exists {
			t.Errorf("expected expired deletedInfra[Node][old-node] to be pruned")
		}
		if _, exists := s.deletedInfra["Node"]["fresh-node"]; !exists {
			t.Errorf("expected fresh deletedInfra[Node][fresh-node] to be retained")
		}
		if _, exists := s.deletedInfra["ClusterQueue"]; exists {
			t.Errorf("expected empty deletedInfra[ClusterQueue] map to be deleted after pruning")
		}
	})

	t.Run("size guard prunes expired tombstones when map exceeds threshold", func(t *testing.T) {
		s := newTestScraper(t, Config{}, nil, nil, nil)
		s.tombstoneRetention = 5 * time.Minute

		s.mu.Lock()
		for i := range tombstonePruneThreshold {
			s.deletedPods[fmt.Sprintf("ai-lab/expired-%d", i)] = podDeletionTombstone{
				uid:       fmt.Sprintf("u-%d", i),
				deletedAt: t0,
				rv:        uint64(i + 1),
			}
		}
		s.mu.Unlock()

		// Deleting one more pod at t0+10m pushes len(deletedPods) > tombstonePruneThreshold and triggers pruning.
		freshPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "fresh-del", Namespace: "ai-lab", UID: "u-fresh", ResourceVersion: "9999"},
			Spec:       corev1.PodSpec{NodeName: "n1"},
			Status:     corev1.PodStatus{Phase: corev1.PodRunning},
		}
		s.handlePodWatchEventAt(watch.Deleted, freshPod, t0.Add(10*time.Minute), false)

		s.mu.Lock()
		defer s.mu.Unlock()
		if len(s.deletedPods) != 1 {
			t.Fatalf("expected size-guard pruning to leave only 1 fresh tombstone, got %d", len(s.deletedPods))
		}
		if _, ok := s.deletedPods["ai-lab/fresh-del"]; !ok {
			t.Errorf("expected ai-lab/fresh-del tombstone to remain")
		}
	})

	t.Run("absent st.deleted Pod is evicted from podStates during fresh relist and bounded by tombstone TTL", func(t *testing.T) {
		s := newTestScraper(t, Config{}, nil, nil, nil)
		s.tombstoneRetention = 5 * time.Minute

		podRunning := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "term-pod", Namespace: "ai-lab", UID: "uid-term", ResourceVersion: "10"},
			Spec:       corev1.PodSpec{NodeName: "n1", Containers: []corev1.Container{{Name: "c", Image: "pause:3.10"}}},
			Status:     corev1.PodStatus{Phase: corev1.PodRunning},
		}
		podSucceeded := podRunning.DeepCopy()
		podSucceeded.ResourceVersion = "20"
		podSucceeded.Status.Phase = corev1.PodSucceeded

		// 1. Pod runs then transitions to Succeeded via watch -> stays in podStates with st.deleted=true.
		s.handlePodWatchEventAt(watch.Added, podRunning, t0, false)
		s.handlePodWatchEventAt(watch.Modified, podSucceeded, t0.Add(10*time.Second), false)

		// 2. Stale empty snapshot (listRV=15 < st.lastRV=20) must NOT evict st from podStates.
		s.scrapeScheduledAndRunningPodsWithSnapshot(context.Background(), t0.Add(15*time.Second), t0.Add(15*time.Second), 15, []corev1.Pod{})
		s.mu.Lock()
		if st, ok := s.podStates["ai-lab/term-pod"]; !ok || !st.deleted {
			s.mu.Unlock()
			t.Fatalf("expected stale snapshot not to evict st.deleted pod from podStates")
		}
		s.mu.Unlock()

		// 3. Fresh snapshot still containing Succeeded pod keeps st.deleted in podStates without duplicate Deleted.
		s.scrapeScheduledAndRunningPodsWithSnapshot(context.Background(), t0.Add(20*time.Second), t0.Add(20*time.Second), 25, []corev1.Pod{*podSucceeded})
		s.mu.Lock()
		if st, ok := s.podStates["ai-lab/term-pod"]; !ok || !st.deleted {
			s.mu.Unlock()
			t.Fatalf("expected terminal pod still in etcd to remain in podStates as deleted")
		}
		s.mu.Unlock()

		// 4. Pod is GC'd during a 410 gap -> fresh relist with empty list evicts st from podStates and records tombstone.
		s.scrapeScheduledAndRunningPodsWithSnapshot(context.Background(), t0.Add(30*time.Second), t0.Add(30*time.Second), 30, []corev1.Pod{})
		s.mu.Lock()
		if _, exists := s.podStates["ai-lab/term-pod"]; exists {
			s.mu.Unlock()
			t.Fatalf("expected absent st.deleted pod to be evicted from podStates on fresh relist")
		}
		tomb, hasTomb := s.deletedPods["ai-lab/term-pod"]
		s.mu.Unlock()
		if !hasTomb || tomb.uid != "uid-term" || tomb.rv != 30 {
			t.Fatalf("expected tombstone {uid:uid-term, rv:30}, got hasTomb=%v %+v", hasTomb, tomb)
		}

		// 5. After TTL expires, tombstone is pruned too.
		s.scrapePeriodicOnly(context.Background(), t0.Add(10*time.Minute))
		s.mu.Lock()
		_, stillTomb := s.deletedPods["ai-lab/term-pod"]
		s.mu.Unlock()
		if stillTomb {
			t.Errorf("expected expired tombstone for ai-lab/term-pod to be pruned")
		}

		// 6. Exactly [New, Deleted] emitted in infra.json (no duplicate Deleted).
		rawInfra, err := os.ReadFile(s.cfg.InfraFile)
		if err != nil {
			t.Fatalf("read infra.json: %v", err)
		}
		evs := readJSONLines[InfraEvent](t, rawInfra)
		if len(evs) != 2 || evs[0].EventType != EventNew || evs[1].EventType != EventDeleted {
			t.Fatalf("expected strictly [New, Deleted], got %d events:\n%s", len(evs), string(rawInfra))
		}
	})
}

func TestIsSnapshotStaleRVPrecedenceAndStaleUIDRejection(t *testing.T) {
	t0 := time.Date(2026, 11, 25, 10, 30, 0, 0, time.UTC)

	t.Run("isSnapshotStale prioritizes positive RVs over wall-clock skew", func(t *testing.T) {
		tests := []struct {
			name          string
			listStartedAt time.Time
			listRV        uint64
			eventTime     time.Time
			eventRV       uint64
			want          bool
		}{
			{
				name:          "newer listRV overrides earlier listStartedAt",
				listStartedAt: t0,
				listRV:        200,
				eventTime:     t0.Add(5 * time.Second),
				eventRV:       100,
				want:          false,
			},
			{
				name:          "older listRV overrides later listStartedAt",
				listStartedAt: t0.Add(5 * time.Second),
				listRV:        100,
				eventTime:     t0,
				eventRV:       200,
				want:          true,
			},
			{
				name:          "equal RVs fall back to wall-clock (stale)",
				listStartedAt: t0,
				listRV:        100,
				eventTime:     t0.Add(time.Second),
				eventRV:       100,
				want:          true,
			},
			{
				name:          "equal RVs fall back to wall-clock (fresh)",
				listStartedAt: t0.Add(time.Second),
				listRV:        100,
				eventTime:     t0,
				eventRV:       100,
				want:          false,
			},
			{
				name:          "zero listRV falls back to wall-clock (stale)",
				listStartedAt: t0,
				listRV:        0,
				eventTime:     t0.Add(time.Second),
				eventRV:       100,
				want:          true,
			},
			{
				name:          "zero eventRV falls back to wall-clock (fresh)",
				listStartedAt: t0.Add(time.Second),
				listRV:        100,
				eventTime:     t0,
				eventRV:       0,
				want:          false,
			},
		}
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				if got := isSnapshotStale(tc.listStartedAt, tc.listRV, tc.eventTime, tc.eventRV); got != tc.want {
					t.Errorf("isSnapshotStale(%v, %d, %v, %d) = %v, want %v",
						tc.listStartedAt, tc.listRV, tc.eventTime, tc.eventRV, got, tc.want)
				}
			})
		}
	})

	t.Run("stale older-UID Pod snapshot is rejected after newer-UID tombstone or active replacement", func(t *testing.T) {
		mkPod := func(uid, rv string) *corev1.Pod {
			return &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:            "worker-0",
					Namespace:       "ai-lab",
					UID:             k8stypes.UID(uid),
					ResourceVersion: rv,
				},
				Spec: corev1.PodSpec{
					NodeName:   "n1",
					Containers: []corev1.Container{{Name: "c", Image: "pause:3.10"}},
				},
				Status: corev1.PodStatus{Phase: corev1.PodRunning},
			}
		}

		s := newTestScraper(t, Config{}, nil, nil, nil)
		p1 := mkPod("uid-1", "10")
		p2 := mkPod("uid-2", "20")

		// 1. uid-1 starts and is deleted; uid-2 starts at RV=20.
		s.handlePodWatchEventAt(watch.Added, p1, t0, false)
		s.handlePodWatchEventAt(watch.Deleted, p1, t0.Add(5*time.Second), false)
		s.handlePodWatchEventAt(watch.Added, p2, t0.Add(10*time.Second), false)

		// 2. Stale snapshot (RV=10) carrying uid-1 arrives while uid-2 (RV=20) is active -> must be ignored.
		s.scrapeScheduledAndRunningPodsWithSnapshot(context.Background(), t0.Add(2*time.Second), t0.Add(2*time.Second), 10, []corev1.Pod{*p1})

		// 3. uid-2 is deleted at RV=25 -> tombstone records uid-2, rv=25.
		p2Del := p2.DeepCopy()
		p2Del.ResourceVersion = "25"
		s.handlePodWatchEventAt(watch.Deleted, p2Del, t0.Add(20*time.Second), false)

		// 4. Stale snapshot (RV=10) carrying older uid-1 arrives after uid-2 tombstone -> must NOT resurrect uid-1!
		s.scrapeScheduledAndRunningPodsWithSnapshot(context.Background(), t0.Add(2*time.Second), t0.Add(2*time.Second), 10, []corev1.Pod{*p1})

		rawInfra, err := os.ReadFile(s.cfg.InfraFile)
		if err != nil {
			t.Fatalf("read infra.json: %v", err)
		}
		evs := readJSONLines[InfraEvent](t, rawInfra)
		wantTypes := []EventType{EventNew, EventDeleted, EventNew, EventDeleted}
		if len(evs) != len(wantTypes) {
			t.Fatalf("expected strictly 4 events [New(1), Deleted(1), New(2), Deleted(2)], got %d:\n%s", len(evs), string(rawInfra))
		}
		for i, want := range wantTypes {
			if evs[i].EventType != want {
				t.Errorf("evs[%d].EventType = %q, want %q", i, evs[i].EventType, want)
			}
		}
	})
}

func TestStaleTerminalPodSnapshotDoesNotDeleteNewerSameNamePod(t *testing.T) {
	t0 := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)
	s := newTestScraper(t, Config{}, nil, nil, nil)

	// 1. Newer live incarnation uid-new is already tracked at RV=12 via real-time Pod watch.
	liveNew := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "worker-0",
			Namespace:       "ai-lab",
			UID:             "uid-new",
			ResourceVersion: "12",
		},
		Spec:   corev1.PodSpec{NodeName: "node-2"},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	s.handlePodWatchEventAt(watch.Added, liveNew, t0.Add(2*time.Second), false)

	// 2. Older Pods().List() (listRV=10) observed the terminated old incarnation uid-old.
	oldTerm := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "worker-0",
			Namespace:       "ai-lab",
			UID:             "uid-old",
			ResourceVersion: "10",
		},
		Spec:   corev1.PodSpec{NodeName: "node-1"},
		Status: corev1.PodStatus{Phase: corev1.PodSucceeded},
	}
	s.scrapeScheduledAndRunningPodsWithSnapshot(
		context.Background(),
		t0.Add(3*time.Second),
		t0,
		10,
		[]corev1.Pod{*oldTerm},
	)

	s.mu.Lock()
	st := s.podStates["ai-lab/worker-0"]
	s.mu.Unlock()
	if st == nil || st.deleted || st.uid != "uid-new" || st.lastRV != 12 {
		t.Fatalf("stale terminal Pod snapshot clobbered live uid-new: st=%+v", st)
	}
	infraBytes, err := os.ReadFile(s.cfg.InfraFile)
	if err != nil {
		t.Fatalf("read infra file: %v", err)
	}
	for _, ev := range readJSONLines[InfraEvent](t, infraBytes) {
		if ev.EventType == EventDeleted {
			t.Fatalf("unexpected EventDeleted emitted for live uid-new from stale terminal snapshot: %+v", ev)
		}
	}
}

func TestPR28R2DelayedPodOldUIDGuards(t *testing.T) {
	t0 := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

	// Scenario A: podV1 -> Succeeded -> recreated podV2 -> delayed watch.Deleted(podV1) must NOT wipe podV2.
	s := newTestScraper(t, Config{}, nil, nil, nil)
	mkPod := func(uid k8stypes.UID, phase corev1.PodPhase, node string, gated bool) *corev1.Pod {
		p := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "web-0",
				Namespace:         "ai-lab",
				UID:               uid,
				CreationTimestamp: metav1.NewTime(t0),
				Labels:            map[string]string{KueueQueueLabel: "lq-a"},
			},
			Spec: corev1.PodSpec{
				NodeName:   node,
				Containers: []corev1.Container{{Name: "c", Image: "img:1"}},
			},
			Status: corev1.PodStatus{Phase: phase},
		}
		if gated {
			p.Spec.SchedulingGates = []corev1.PodSchedulingGate{{Name: KueueAdmissionGateName}}
		}
		return p
	}
	s.handlePodWatchEventAt(watch.Added, mkPod("uid-v1", corev1.PodRunning, "node-0", false), t0, false)
	s.handlePodWatchEventAt(watch.Modified, mkPod("uid-v1", corev1.PodSucceeded, "node-0", false), t0.Add(2*time.Second), false)
	s.handlePodWatchEventAt(watch.Added, mkPod("uid-v2", corev1.PodRunning, "node-1", false), t0.Add(5*time.Second), false)
	// Delayed watch.Deleted for old uid-v1 arrives AFTER uid-v2 is active.
	s.handlePodWatchEventAt(watch.Deleted, mkPod("uid-v1", corev1.PodSucceeded, "node-0", false), t0.Add(6*time.Second), false)
	// Delayed terminal watch.Modified for old uid-v1 also must be ignored.
	s.handlePodWatchEventAt(watch.Modified, mkPod("uid-v1", corev1.PodFailed, "node-0", false), t0.Add(7*time.Second), false)
	// PR #32: the delayed terminal Modified(uid-v1) must not rewrite the workflow identity back to uid-v1
	// (checked before the next Modified(uid-v2) can restore it).
	s.mu.Lock()
	midRawUID := ""
	if midWf, midOK := s.workflowStates["Pod/ai-lab/web-0"]; midOK && midWf != nil {
		midRawUID = midWf.rawUID
	}
	midOwnerUID := s.ownerUIDs["Pod/ai-lab/web-0"]
	s.mu.Unlock()
	if midRawUID != "uid-v2" || midOwnerUID != "uid-v2" {
		t.Fatalf("expected workflow identity to stay uid-v2 right after delayed terminal Modified(uid-v1), got rawUID=%q ownerUID=%q", midRawUID, midOwnerUID)
	}
	// Subsequent harmless watch.Modified for uid-v2 must NOT emit a duplicate EventNew.
	s.handlePodWatchEventAt(watch.Modified, mkPod("uid-v2", corev1.PodRunning, "node-1", false), t0.Add(8*time.Second), false)

	s.mu.Lock()
	st, ok := s.podStates["ai-lab/web-0"]
	wfSt, wfOK := s.workflowStates["Pod/ai-lab/web-0"]
	s.mu.Unlock()
	if !ok || st.uid != "uid-v2" {
		t.Fatalf("expected active podStates to retain uid-v2 after delayed uid-v1 events, got ok=%v st=%+v", ok, st)
	}
	if !wfOK || wfSt.rawUID != "uid-v2" {
		t.Fatalf("expected active workflowStates to retain uid-v2 after delayed uid-v1 delete, got ok=%v st=%+v", wfOK, wfSt)
	}
	infraEvs := readJSONLines[InfraEvent](t, mustReadFile(t, s.cfg.InfraFile))
	var newCount, delCount int
	for _, ev := range infraEvs {
		switch ev.EventType {
		case EventNew:
			newCount++
		case EventDeleted:
			delCount++
		}
	}
	if newCount != 2 || delCount != 1 {
		t.Errorf("expected exactly 2 New (v1, v2) and 1 Deleted (v1), got new=%d del=%d (%+v)", newCount, delCount, infraEvs)
	}

	// Scenario B: force-deleted uid-A replaced directly by uid-B (never hit Succeeded) -> uid-B
	// replacement cleanly closes uid-A (1 Deleted using uid-A's firstNoticeTime), and delayed
	// watch.Deleted(uid-A) must NOT emit a second Deleted or wipe uid-B.
	s2 := newTestScraper(t, Config{}, nil, nil, nil)
	s2.handlePodWatchEventAt(watch.Added, mkPod("uid-A", corev1.PodRunning, "node-0", false), t0, false)
	s2.handlePodWatchEventAt(watch.Added, mkPod("uid-B", corev1.PodRunning, "node-1", false), t0.Add(3*time.Second), false)
	s2.handlePodWatchEventAt(watch.Deleted, mkPod("uid-A", corev1.PodRunning, "node-0", false), t0.Add(4*time.Second), false)
	s2.mu.Lock()
	st2, ok2 := s2.podStates["ai-lab/web-0"]
	s2.mu.Unlock()
	if !ok2 || st2.deleted || st2.uid != "uid-B" {
		t.Fatalf("expected active podStates to retain uid-B after delayed uid-A delete, got ok=%v st=%+v", ok2, st2)
	}
	infraEvs2 := readJSONLines[InfraEvent](t, mustReadFile(t, s2.cfg.InfraFile))
	var delCount2 int
	for _, ev := range infraEvs2 {
		if ev.EventType == EventDeleted {
			delCount2++
			pl := ev.Payload.(map[string]any)
			if pl["placement"] != "node-0" {
				t.Errorf("expected single EventDeleted to belong to old uid-A (node-0), got %+v", pl)
			}
		}
	}
	if delCount2 != 1 {
		t.Errorf("expected exactly 1 EventDeleted (for replaced uid-A, none for delayed watch.Deleted), got %d (%+v)", delCount2, infraEvs2)
	}
}

func TestStalePodWatchDeletedDoesNotClobberNewerSameNamePod(t *testing.T) {
	t0 := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)
	s := newTestScraper(t, Config{}, nil, nil, nil)

	// 1. Newer live incarnation uid-new is active in s.podStates at RV=20.
	liveNew := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "worker-0",
			Namespace:       "ai-lab",
			UID:             "uid-new",
			ResourceVersion: "20",
		},
		Spec:   corev1.PodSpec{NodeName: "node-2"},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	s.handlePodWatchEventAt(watch.Added, liveNew, t0.Add(2*time.Second), false)

	// 2. Delayed watch.Deleted arrives for old incarnation uid-old (RV=15).
	oldDeleted := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "worker-0",
			Namespace:       "ai-lab",
			UID:             "uid-old",
			ResourceVersion: "15",
		},
		Spec:   corev1.PodSpec{NodeName: "node-1"},
		Status: corev1.PodStatus{Phase: corev1.PodFailed},
	}
	s.handlePodWatchEventAt(watch.Deleted, oldDeleted, t0.Add(3*time.Second), false)

	s.mu.Lock()
	st := s.podStates["ai-lab/worker-0"]
	_, hasTomb := s.deletedPods["ai-lab/worker-0"]
	s.mu.Unlock()
	if st == nil || st.deleted || st.uid != "uid-new" || st.lastRV != 20 {
		t.Fatalf("delayed watch.Deleted for uid-old clobbered uid-new: st=%+v", st)
	}
	if hasTomb {
		t.Fatalf("delayed watch.Deleted for uid-old should not write deletedPods tombstone over active uid-new")
	}
	infraBytes, err := os.ReadFile(s.cfg.InfraFile)
	if err != nil {
		t.Fatalf("read infra file: %v", err)
	}
	for _, ev := range readJSONLines[InfraEvent](t, infraBytes) {
		if ev.EventType == EventDeleted {
			t.Fatalf("unexpected EventDeleted emitted for uid-new on stale uid-old watch.Deleted: %+v", ev)
		}
	}
}
