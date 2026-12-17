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
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	kubefake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
)

func TestPodRelistAfter410ReconcilesStandaloneDeletionAndRecreate(t *testing.T) {
	t0 := time.Date(2026, 11, 25, 7, 53, 14, 0, time.UTC)

	mkStandaloneRunningPod := func(uid string, created time.Time) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "trainer-0",
				Namespace:         "ai-lab",
				UID:               k8stypes.UID(uid),
				CreationTimestamp: metav1.NewTime(created),
				Labels: map[string]string{
					KueueQueueLabel:   "lq-main",
					KueueManagedLabel: "true",
				},
			},
			Spec: corev1.PodSpec{
				NodeName:   "node-0",
				Containers: []corev1.Container{{Name: "c", Image: "pause:3.10"}},
			},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}
	}

	tests := []struct {
		name string
		uid1 string
		uid2 string
	}{
		{name: "distinct UIDs on recreate", uid1: "uid-1", uid2: "uid-2"},
		{name: "empty UIDs on recreate", uid1: "", uid2: ""},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			kubeClient := kubefake.NewSimpleClientset()
			s := newTestScraper(t, Config{}, kubeClient, nil, nil)

			// 1. Standalone Kueue Pod starts running before watch gap.
			pod1 := mkStandaloneRunningPod(tc.uid1, t0)
			s.handlePodWatchEventAt(watch.Added, pod1, t0, false)

			// 2. Pod disappears during 410 watch gap -> relist with empty cluster Pod list.
			if _, err := s.relistPodsAt(context.Background(), t0.Add(time.Hour)); err != nil {
				t.Fatalf("relistPodsAt failed: %v", err)
			}

			// 3. Same-name Pod is re-created after relist -> must emit New in both workflows.json and infra.json.
			pod2 := mkStandaloneRunningPod(tc.uid2, t0.Add(time.Hour+5*time.Second))
			s.handlePodWatchEventAt(watch.Added, pod2, t0.Add(time.Hour+5*time.Second), false)

			rawWf, err := os.ReadFile(s.cfg.WorkflowsFile)
			if err != nil {
				t.Fatalf("read workflows.json: %v", err)
			}
			wfEvs := readJSONLines[WorkflowEvent](t, rawWf)
			wantWfTypes := []EventType{EventNew, EventDeleted, EventNew}
			if len(wfEvs) != len(wantWfTypes) {
				t.Fatalf("workflows.json got %d events, want %d:\n%s", len(wfEvs), len(wantWfTypes), string(rawWf))
			}
			for i, want := range wantWfTypes {
				if wfEvs[i].EventType != want {
					t.Errorf("workflows.json[%d].EventType = %q, want %q", i, wfEvs[i].EventType, want)
				}
			}

			rawInfra, err := os.ReadFile(s.cfg.InfraFile)
			if err != nil {
				t.Fatalf("read infra.json: %v", err)
			}
			infEvs := readJSONLines[InfraEvent](t, rawInfra)
			wantInfTypes := []EventType{EventNew, EventDeleted, EventNew}
			if len(infEvs) != len(wantInfTypes) {
				t.Fatalf("infra.json got %d events, want %d:\n%s", len(infEvs), len(wantInfTypes), string(rawInfra))
			}
			for i, want := range wantInfTypes {
				if infEvs[i].EventType != want {
					t.Errorf("infra.json[%d].EventType = %q, want %q", i, infEvs[i].EventType, want)
				}
			}
		})
	}
}

func TestStaleListDoesNotOverwriteNewerWatchState(t *testing.T) {
	t0 := time.Date(2026, 11, 25, 7, 53, 14, 0, time.UTC)

	t.Run("stale Pod list does not resurrect Pod deleted by watch", func(t *testing.T) {
		s := newTestScraper(t, Config{}, nil, nil, nil)
		p1 := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:            "p1",
				Namespace:       "ai-lab",
				UID:             "uid-p1",
				ResourceVersion: "10",
			},
			Spec: corev1.PodSpec{
				NodeName:   "n1",
				Containers: []corev1.Container{{Name: "c", Image: "pause:3.10"}},
			},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}

		// Pod added at t0, then deleted by watch at t0+31s.
		s.handlePodWatchEventAt(watch.Added, p1, t0, false)
		s.handlePodWatchEventAt(watch.Deleted, p1, t0.Add(31*time.Second), false)

		// Stale in-flight List() taken at t0+30s arrives after the watch delete.
		s.scrapeScheduledAndRunningPodsWithList(context.Background(), t0.Add(30*time.Second), []corev1.Pod{*p1})
		// Next tick at t0+90s sees empty cluster.
		s.scrapeScheduledAndRunningPodsWithList(context.Background(), t0.Add(90*time.Second), []corev1.Pod{})

		rawInfra, err := os.ReadFile(s.cfg.InfraFile)
		if err != nil {
			t.Fatalf("read infra.json: %v", err)
		}
		evs := readJSONLines[InfraEvent](t, rawInfra)
		if len(evs) != 2 || evs[0].EventType != EventNew || evs[1].EventType != EventDeleted {
			t.Fatalf("expected strictly [New, Deleted] for p1, got %d events:\n%s", len(evs), string(rawInfra))
		}
	})

	t.Run("stale Node list does not resurrect deleted Node or drop newly watched Node", func(t *testing.T) {
		s := newTestScraper(t, Config{}, nil, nil, nil)
		mkNode := func(name, rv string) *corev1.Node {
			return &corev1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: name, ResourceVersion: rv},
				Status:     corev1.NodeStatus{Phase: corev1.NodeRunning},
			}
		}
		n1 := mkNode("n1", "10")
		n2 := mkNode("n2", "12")

		// n1 exists at t0; at t0+31s watch deletes n1 and adds n2.
		s.handleNodeWatchEventAt(watch.Added, n1, t0)
		s.handleNodeWatchEventAt(watch.Deleted, n1, t0.Add(31*time.Second))
		s.handleNodeWatchEventAt(watch.Added, n2, t0.Add(31*time.Second))

		// Stale Node list from t0+30s containing only n1 arrives late.
		n1Payload := SanitizeNode(n1, s.hasher)
		s.reconcileInfraKind("Node", t0.Add(30*time.Second), map[string]cachedObject{
			"n1": {name: "n1", digest: canonicalDigest(n1Payload), payload: n1Payload},
		})

		rawInfra, err := os.ReadFile(s.cfg.InfraFile)
		if err != nil {
			t.Fatalf("read infra.json: %v", err)
		}
		evs := readJSONLines[InfraEvent](t, rawInfra)
		if len(evs) != 3 || evs[0].EventType != EventNew || evs[1].EventType != EventDeleted || evs[2].EventType != EventNew {
			t.Fatalf("expected strictly [New n1, Deleted n1, New n2], got %d events:\n%s", len(evs), string(rawInfra))
		}
		s.mu.Lock()
		_, n1Cached := s.infraCache["Node"]["n1"]
		_, n2Cached := s.infraCache["Node"]["n2"]
		s.mu.Unlock()
		if n1Cached || !n2Cached {
			t.Fatalf("expected cache={n2}, got n1Cached=%v n2Cached=%v", n1Cached, n2Cached)
		}
	})

	t.Run("Run periodic tick does not re-list actively watched Nodes, Namespaces, or Pods", func(t *testing.T) {
		kubeClient := kubefake.NewSimpleClientset()
		var nodeListCount, podListCount, nsListCount, rcListCount int
		var mu sync.Mutex
		kubeClient.PrependReactor("list", "nodes", func(action k8stesting.Action) (bool, runtime.Object, error) {
			mu.Lock()
			nodeListCount++
			mu.Unlock()
			return false, nil, nil
		})
		kubeClient.PrependReactor("list", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
			mu.Lock()
			podListCount++
			mu.Unlock()
			return false, nil, nil
		})
		kubeClient.PrependReactor("list", "namespaces", func(action k8stesting.Action) (bool, runtime.Object, error) {
			mu.Lock()
			nsListCount++
			mu.Unlock()
			return false, nil, nil
		})
		kubeClient.PrependReactor("list", "runtimeclasses", func(action k8stesting.Action) (bool, runtime.Object, error) {
			mu.Lock()
			rcListCount++
			mu.Unlock()
			return false, nil, nil
		})

		s := newTestScraper(t, Config{Interval: 15 * time.Millisecond}, kubeClient, nil, nil)
		ctx, cancel := context.WithTimeout(context.Background(), 90*time.Millisecond)
		defer cancel()
		if err := s.Run(ctx); err != nil {
			t.Fatalf("Run returned unexpected error: %v", err)
		}

		mu.Lock()
		defer mu.Unlock()
		if nodeListCount != 1 {
			t.Errorf("expected exactly 1 initial Node List (no periodic re-list), got %d", nodeListCount)
		}
		if nsListCount != 1 {
			t.Errorf("expected exactly 1 initial Namespace List (watched in real time, no periodic re-list), got %d", nsListCount)
		}
		if podListCount > 2 {
			// Startup preindex + syncInitialPods = 2 Lists, zero periodic re-lists.
			t.Errorf("expected at most 2 startup Pod Lists (no periodic re-list), got %d", podListCount)
		}
		if rcListCount < 2 {
			t.Errorf("expected periodic RuntimeClass List ticks (>=2), got %d", rcListCount)
		}
	})
}

func TestRelistPodsAtEmptyClusterAndUIDReplacement(t *testing.T) {
	t0 := time.Date(2026, 11, 25, 11, 30, 0, 0, time.UTC)

	t.Run("empty cluster issues strictly 1 Pods List call", func(t *testing.T) {
		kubeClient := kubefake.NewSimpleClientset()
		var listCalls int
		kubeClient.PrependReactor("list", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
			listCalls++
			return true, &corev1.PodList{
				ListMeta: metav1.ListMeta{ResourceVersion: "50"},
				Items:    nil, // explicit nil slice to verify normalization
			}, nil
		})
		s := newTestScraper(t, Config{}, kubeClient, nil, nil)

		rv, err := s.relistPodsAt(context.Background(), t0)
		if err != nil {
			t.Fatalf("relistPodsAt failed: %v", err)
		}
		if rv != "50" {
			t.Errorf("relistPodsAt RV = %q, want 50", rv)
		}
		if listCalls != 1 {
			t.Fatalf("expected strictly 1 Pods().List() call on empty cluster, got %d", listCalls)
		}
	})

	t.Run("same-name Pod UID replacement across 410 gap emits Deleted for old UID and New for new UID", func(t *testing.T) {
		pod1 := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "worker-0", Namespace: "ai-lab", UID: "uid-1", ResourceVersion: "10"},
			Spec:       corev1.PodSpec{NodeName: "n1", Containers: []corev1.Container{{Name: "c", Image: "pause:3.10"}}},
			Status:     corev1.PodStatus{Phase: corev1.PodRunning},
		}
		pod2 := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "worker-0", Namespace: "ai-lab", UID: "uid-2", ResourceVersion: "25"},
			Spec:       corev1.PodSpec{NodeName: "n2", Containers: []corev1.Container{{Name: "c", Image: "pause:3.10"}}},
			Status:     corev1.PodStatus{Phase: corev1.PodRunning},
		}

		kubeClient := kubefake.NewSimpleClientset()
		kubeClient.PrependReactor("list", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
			return true, &corev1.PodList{
				ListMeta: metav1.ListMeta{ResourceVersion: "30"},
				Items:    []corev1.Pod{*pod2},
			}, nil
		})
		s := newTestScraper(t, Config{}, kubeClient, nil, nil)

		// 1. Old pod uid-1 observed live via watch.
		s.handlePodWatchEventAt(watch.Added, pod1, t0, false)

		// 2. 410 relist returns same-name pod with uid-2 on node n2.
		if _, err := s.relistPodsAt(context.Background(), t0.Add(time.Minute)); err != nil {
			t.Fatalf("relistPodsAt failed: %v", err)
		}

		rawInfra, err := os.ReadFile(s.cfg.InfraFile)
		if err != nil {
			t.Fatalf("read infra.json: %v", err)
		}
		evs := readJSONLines[InfraEvent](t, rawInfra)
		if len(evs) != 3 || evs[0].EventType != EventNew || evs[1].EventType != EventDeleted || evs[2].EventType != EventNew {
			t.Fatalf("expected strictly [New(uid-1), Deleted(uid-1), New(uid-2)], got %d events:\n%s", len(evs), string(rawInfra))
		}
		s.mu.Lock()
		st := s.podStates["ai-lab/worker-0"]
		s.mu.Unlock()
		if st == nil || st.uid != "uid-2" || st.lastPayload.Placement != "n2" {
			t.Fatalf("expected tracked podState on uid-2/n2, got %+v", st)
		}
	})
}

func TestPR28R2EdgeCasesMainRelistNaNAndOrderedWriter(t *testing.T) {
	// 1. applyEnvConfig ignores whitespace-only salt with WARN when --hash-names=false,
	//    parseFlags rejects NaN/Inf --qps, and runMain guards empty args.
	envFrom := func(m map[string]string) func(string) string {
		return func(k string) string { return m[k] }
	}
	var warnBuf bytes.Buffer
	cNoHash := Config{HashNames: false}
	if err := applyEnvConfig(&cNoHash, envFrom(map[string]string{EnvHashSalt: "   \t "}), &warnBuf); err != nil {
		t.Fatalf("expected whitespace-only salt with --hash-names=false to warn (not error), got %v", err)
	}
	if !strings.Contains(warnBuf.String(), "WARN") {
		t.Errorf("expected WARN output for ignored whitespace salt, got %q", warnBuf.String())
	}
	for _, badQPS := range []string{"NaN", "+Inf", "-Inf"} {
		var errBuf bytes.Buffer
		if _, _, _, err := parseFlags("cluster-scraper", []string{"--qps", badQPS}, &errBuf); err == nil {
			t.Errorf("expected parseFlags to reject --qps %s", badQPS)
		}
	}
	t.Setenv("KUBECONFIG", filepath.Join(t.TempDir(), "nonexistent-kubeconfig"))
	var outBuf, errBuf bytes.Buffer
	if code := runMain(nil, &outBuf, &errBuf, envFrom(nil)); code != 1 {
		t.Errorf("expected runMain(nil) with missing kubeconfig to exit 1 cleanly without panic, got %d (stderr=%q)", code, errBuf.String())
	}
	var bannerBuf bytes.Buffer
	PrintStartupBanner(&bannerBuf, Config{HashNames: true, UsingSharedHashSalt: true, Interval: time.Minute})
	if !strings.Contains(bannerBuf.String(), "shared KUEUE_OPTIMIZER_HASH_SALT") {
		t.Errorf("expected startup banner to mention shared KUEUE_OPTIMIZER_HASH_SALT")
	}

	// 2. scrapeScheduledAndRunningPodsWithList clamps DeletionTime & EventDeleted timestamp >= FirstNoticeTime.
	t0 := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	sPod := newTestScraper(t, Config{}, nil, nil, nil)
	runningPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "p-clamp", Namespace: "ai-lab", UID: "p-clamp-uid"},
		Spec:       corev1.PodSpec{NodeName: "node-0", Containers: []corev1.Container{{Name: "c", Image: "img"}}},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning},
	}
	// Pod noticed by watch at t0 + 100ms, then scrape runs with stale now=t0 and prelistedPods=[] (pod deleted).
	sPod.handlePodWatchEventAt(watch.Added, runningPod, t0.Add(100*time.Millisecond), false)
	sPod.scrapeScheduledAndRunningPodsWithList(context.Background(), t0.Add(200*time.Millisecond), []corev1.Pod{})
	// Simulate stale pre-List now < firstNoticeTime with a newer listStartedAt snapshot.
	sPod2 := newTestScraper(t, Config{}, nil, nil, nil)
	firstNotice := t0.Add(2 * time.Second)
	sPod2.handlePodWatchEventAt(watch.Added, runningPod, firstNotice, false)
	termPod := runningPod.DeepCopy()
	termPod.Status.Phase = corev1.PodSucceeded
	sPod2.scrapeScheduledAndRunningPodsWithSnapshot(context.Background(), t0, firstNotice.Add(time.Second), 0, []corev1.Pod{*termPod})
	podEvs := readJSONLines[InfraEvent](t, mustReadFile(t, sPod2.cfg.InfraFile))
	if len(podEvs) != 2 || podEvs[1].EventType != EventDeleted {
		t.Fatalf("expected [New, Deleted] for clamped pod, got %+v", podEvs)
	}
	if podEvs[1].Timestamp.Before(firstNotice) {
		t.Errorf("expected EventDeleted timestamp >= firstNoticeTime (%v), got %v", firstNotice, podEvs[1].Timestamp)
	}
	delMap := podEvs[1].Payload.(map[string]any)
	delTS, err := time.Parse(time.RFC3339Nano, delMap["deletionTime"].(string))
	if err != nil || delTS.Before(firstNotice) {
		t.Errorf("expected deletionTime >= firstNoticeTime (%v), got %v (err=%v)", firstNotice, delMap["deletionTime"], err)
	}

	// 3. handleStandalonePodWorkflowEventAt relist updates already-tracked Pod reaching Succeeded,
	//    and isPreT0Object truncates startupTime to 1s.
	sRelist := newTestScraper(t, Config{}, nil, nil, nil)
	sRelist.mu.Lock()
	sRelist.startupTime = t0.Add(750 * time.Millisecond)
	sRelist.mu.Unlock()
	subSecObj := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{CreationTimestamp: metav1.NewTime(t0)}}
	if sRelist.isPreT0Object(subSecObj) {
		t.Errorf("expected object created in same second as startupTime (1s RFC3339 truncation) NOT to be pre-t0")
	}
	olderObj := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{CreationTimestamp: metav1.NewTime(t0.Add(-time.Second))}}
	if !sRelist.isPreT0Object(olderObj) {
		t.Errorf("expected object created 1s before startupTime to be pre-t0")
	}
	trackedPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "t0-standalone",
			Namespace:         "ai-lab",
			UID:               "t0-sa-uid",
			CreationTimestamp: metav1.NewTime(t0.Add(-5 * time.Second)),
			Labels:            map[string]string{KueueQueueLabel: "lq"},
		},
		Spec: corev1.PodSpec{
			SchedulingGates: []corev1.PodSchedulingGate{{Name: KueueAdmissionGateName}},
			Containers:      []corev1.Container{{Name: "c", Image: "img"}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodPending},
	}
	sRelist.handleStandalonePodWorkflowEventAt(watch.Added, trackedPod, t0, true)
	trackedPodDone := trackedPod.DeepCopy()
	trackedPodDone.Spec.SchedulingGates = nil
	trackedPodDone.Status.Phase = corev1.PodSucceeded
	// Relist with isInitialSync=true MUST still update already-tracked pod to Admitted!
	sRelist.handleStandalonePodWorkflowEventAt(watch.Added, trackedPodDone, t0.Add(10*time.Second), true)
	relistWfEvs := readJSONLines[WorkflowEvent](t, mustReadFile(t, sRelist.cfg.WorkflowsFile))
	if len(relistWfEvs) != 2 || relistWfEvs[1].EventType != EventUpdate {
		t.Errorf("expected relist of already-tracked terminal standalone Pod to emit Update, got %+v", relistWfEvs)
	}

	// 4. Residual map cleanup (clearDeploymentOwnershipLocked, clearLWSOwnershipLocked, child ownerToWorkload, RS relist, preFinishedWorkloads).
	sClean := newTestScraper(t, Config{}, nil, nil, nil)
	sClean.mu.Lock()
	sClean.ownerMultiKueue["Deployment/ns/d1"] = workflowLinkMeta{assignedClusterName: "w1"}
	sClean.ownerDurationHints["Deployment/ns/d1"] = durationHints{trueDurationSeconds: ptr.To(10.0)}
	sClean.ownerUIDs["Deployment/ns/d1"] = "dep-uid-1"
	sClean.clearDeploymentOwnershipLocked("Deployment/ns/d1", "ns", "d1", "dep-uid-1")
	if _, ok := sClean.ownerMultiKueue["Deployment/ns/d1"]; ok {
		t.Errorf("clearDeploymentOwnershipLocked leaked ownerMultiKueue")
	}
	if _, ok := sClean.ownerDurationHints["Deployment/ns/d1"]; ok {
		t.Errorf("clearDeploymentOwnershipLocked leaked ownerDurationHints")
	}
	if _, ok := sClean.ownerUIDs["Deployment/ns/d1"]; ok {
		t.Errorf("clearDeploymentOwnershipLocked leaked ownerUIDs")
	}
	sClean.ownerMultiKueue["LeaderWorkerSet/ns/l1"] = workflowLinkMeta{assignedClusterName: "w1"}
	sClean.ownerDurationHints["LeaderWorkerSet/ns/l1"] = durationHints{trueDurationSeconds: ptr.To(10.0)}
	sClean.ownerUIDs["LeaderWorkerSet/ns/l1"] = "lws-uid-1"
	sClean.clearLWSOwnershipLocked("LeaderWorkerSet/ns/l1", "ns", "l1", "lws-uid-1")
	if _, ok := sClean.ownerMultiKueue["LeaderWorkerSet/ns/l1"]; ok {
		t.Errorf("clearLWSOwnershipLocked leaked ownerMultiKueue")
	}
	if _, ok := sClean.ownerDurationHints["LeaderWorkerSet/ns/l1"]; ok {
		t.Errorf("clearLWSOwnershipLocked leaked ownerDurationHints")
	}
	if _, ok := sClean.ownerUIDs["LeaderWorkerSet/ns/l1"]; ok {
		t.Errorf("clearLWSOwnershipLocked leaked ownerUIDs")
	}
	sClean.ownerToWorkload["Job/ns/child-j"] = "wl-js"
	lm := workflowLinkMeta{}
	sClean.enrichChildWorkflowMultiKueueLocked("Job", "ns", "child-j", "JobSet", "js-1", nil, watch.Deleted, &lm)
	if _, ok := sClean.ownerToWorkload["Job/ns/child-j"]; ok {
		t.Errorf("enrichChildWorkflowMultiKueueLocked leaked child ownerToWorkload on delete")
	}
	sClean.setReplicaSetDeploymentLocked("ns/rs-stale", "ns", "rs-stale", "d1", "dep-uid-1")
	sClean.nonDeploymentReplicaSets["ns/rs-standalone"] = true
	sClean.preFinishedWorkloads["ns/wl-prefin"] = "uid-pf"
	sClean.mu.Unlock()
	sClean.reconcileReplicaSetDeletionsOnRelist(map[string]bool{})
	sClean.reconcileWorkloadDeletionsOnRelist(map[string]bool{}, t0)
	sClean.mu.Lock()
	if len(sClean.replicaSetToDeployment) != 0 || len(sClean.nonDeploymentReplicaSets) != 0 || len(sClean.replicaSetsByNS) != 0 {
		t.Errorf("reconcileReplicaSetDeletionsOnRelist leaked RS maps: %v %v %v", sClean.replicaSetToDeployment, sClean.nonDeploymentReplicaSets, sClean.replicaSetsByNS)
	}
	if len(sClean.preFinishedWorkloads) != 0 {
		t.Errorf("reconcileWorkloadDeletionsOnRelist leaked preFinishedWorkloads: %v", sClean.preFinishedWorkloads)
	}
	sClean.mu.Unlock()

	// 5. NaN / ±Inf annotations are rejected so ExecutionTimeEvent marshaling never fails silently.
	for _, bad := range []string{"NaN", "nan", "+Inf", "-Inf", "Inf", "0", "-5"} {
		if v := parsePositiveFloatAnnotation(map[string]string{"k": bad}, "k"); v != nil {
			t.Errorf("parsePositiveFloatAnnotation(%q) = %v, want nil", bad, *v)
		}
		pl := map[string]any{"metadata": map[string]any{"annotations": map[string]any{"k": bad}}}
		if v := extractPositiveFloatAnnotationFromPayload(pl, "k"); v != nil {
			t.Errorf("extractPositiveFloatAnnotationFromPayload(%q) = %v, want nil", bad, *v)
		}
	}
	sNaN := newTestScraper(t, Config{}, nil, nil, nil)
	sNaN.handleWorkloadWatchEventAt(watch.Added, &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "wl-nan",
			Namespace:         "ai-lab",
			CreationTimestamp: metav1.NewTime(t0),
			Annotations: map[string]string{
				"kueue-optimizer.gke.io/true-execution-time-seconds": "NaN",
				"kueue-optimizer.gke.io/missing-duration-multiplier": "+Inf",
			},
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "batch/v1", Kind: "Job", Name: "j-nan", Controller: ptr.To(true)}},
		},
		Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq"},
		Status: kueuev1beta2.WorkloadStatus{
			Admission: &kueuev1beta2.Admission{ClusterQueue: "cq"},
			Conditions: []metav1.Condition{
				{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0.Add(time.Second))},
			},
		},
	}, t0.Add(time.Second))
	nanEvs := readJSONLines[ExecutionTimeEvent](t, mustReadFile(t, sNaN.cfg.ExecutionTimeFile))
	if len(nanEvs) != 1 || nanEvs[0].Payload.TrueDurationSeconds != nil || nanEvs[0].Payload.MissingDurationMultiplier != nil {
		t.Errorf("expected NaN/+Inf annotations ignored and Admitted event emitted cleanly, got %+v", nanEvs)
	}

	// 6. orderedLogWriter advances sequence cleanly when committing an empty/nil batch (no deadlock).
	tmpLog, err := NewJSONEventLog(filepath.Join(t.TempDir(), "ordered.json"))
	if err != nil {
		t.Fatalf("NewJSONEventLog: %v", err)
	}
	defer func() { _ = tmpLog.Close() }()
	w := newOrderedLogWriter(&tmpLog, "ordered.json", nil)
	doneCh := make(chan struct{})
	go func() {
		w.commit(1, "second", [][]byte{[]byte(`{"seq":1}`)})
		close(doneCh)
	}()
	w.commit(0, "empty-first", nil)
	select {
	case <-doneCh:
	case <-time.After(2 * time.Second):
		t.Fatalf("orderedLogWriter deadlocked on empty seq=0 commit")
	}
	if tmpLog.Count() != 1 {
		t.Errorf("expected 1 line written after empty seq=0 + non-empty seq=1, got %d", tmpLog.Count())
	}
}

func TestCoreP2EdgeCasesUIDReplacementClampsDNSAndFlags(t *testing.T) {
	t0 := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)

	t.Run("workflow UID replacement emits Deleted+New without leaking old linkMeta or creationTime", func(t *testing.T) {
		s := newTestScraper(t, Config{}, nil, nil, nil)
		job1 := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "reused-job",
				Namespace:         "ai-lab",
				UID:               "uid-1",
				CreationTimestamp: metav1.NewTime(t0),
				Labels:            map[string]string{KueueQueueLabel: "lq-a"},
			},
			Spec: batchv1.JobSpec{
				Suspend:  ptr.To(false),
				Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: DefaultPauseImage}}}},
			},
		}
		s.mu.Lock()
		s.ownerToWorkload["Job/ai-lab/reused-job"] = "old-wl"
		s.ownerMultiKueue["Job/ai-lab/reused-job"] = workflowLinkMeta{workloadName: "old-wl", assignedClusterName: "worker-old"}
		s.mu.Unlock()
		s.handleJobWatchEventAt(watch.Added, job1, t0, false)

		job2 := job1.DeepCopy()
		job2.UID = "uid-2"
		job2.CreationTimestamp = metav1.NewTime(t0.Add(30 * time.Second))
		job2.Spec.Suspend = ptr.To(true)
		s.handleJobWatchEventAt(watch.Added, job2, t0.Add(30*time.Second), false)

		evs := readJSONLines[WorkflowEvent](t, mustReadFile(t, s.cfg.WorkflowsFile))
		if len(evs) != 3 {
			t.Fatalf("expected [New(uid-1), Deleted(uid-1), New(uid-2)], got %d: %+v", len(evs), evs)
		}
		if evs[1].EventType != EventDeleted || evs[2].EventType != EventNew {
			t.Fatalf("expected Deleted then New on UID replacement, got [%s, %s]", evs[1].EventType, evs[2].EventType)
		}
		if !evs[2].Payload.CreationTime.Time.Equal(t0.Add(30 * time.Second)) {
			t.Errorf("new incarnation creationTime = %v, want %v", evs[2].Payload.CreationTime.Time, t0.Add(30*time.Second))
		}
		if evs[2].Payload.AssignedClusterName != "" || evs[2].Payload.WorkloadName != "" {
			t.Errorf("old linkMeta leaked into new UID incarnation: %+v", evs[2].Payload)
		}
	})

	t.Run("same-name Pod UID replacement preserves newly indexed Deployment ownership", func(t *testing.T) {
		s := newTestScraper(t, Config{}, nil, nil, nil)
		s.mu.Lock()
		s.replicaSetToDeployment["ai-lab/web-rs"] = "web"
		s.replicaSetToDeploymentUID["ai-lab/web-rs"] = "dep-uid-1"
		s.ownerStates["Deployment/ai-lab/web"] = WorkloadStateAdmitted
		s.mu.Unlock()

		mkPod := func(uid string) *corev1.Pod {
			return &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:              "web-pod-0",
					Namespace:         "ai-lab",
					UID:               k8stypes.UID(uid),
					CreationTimestamp: metav1.NewTime(t0),
					OwnerReferences:   []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "web-rs", Controller: ptr.To(true)}},
				},
				Spec: corev1.PodSpec{
					NodeName:   "n1",
					Containers: []corev1.Container{{Name: "c", Image: DefaultPauseImage}},
				},
				Status: corev1.PodStatus{Phase: corev1.PodRunning},
			}
		}
		s.handlePodWatchEventAt(watch.Added, mkPod("pod-uid-1"), t0, false)
		s.handlePodWatchEventAt(watch.Added, mkPod("pod-uid-2"), t0.Add(10*time.Second), false)

		s.mu.Lock()
		gotDep := s.podToDeployment["ai-lab/web-pod-0"]
		gotRS := s.podToReplicaSet["ai-lab/web-pod-0"]
		s.mu.Unlock()
		if gotDep != "web" || gotRS != "web-rs" {
			t.Fatalf("expected new Pod UID ownership preserved (web/web-rs), got dep=%q rs=%q", gotDep, gotRS)
		}
	})

	t.Run("handlePodWatchEventAt clamps deletionTime >= firstNoticeTime under clock skew", func(t *testing.T) {
		s := newTestScraper(t, Config{}, nil, nil, nil)
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "skew-pod", Namespace: "ai-lab", UID: "skew-1", CreationTimestamp: metav1.NewTime(t0)},
			Spec:       corev1.PodSpec{NodeName: "n1", Containers: []corev1.Container{{Name: "c", Image: DefaultPauseImage}}},
			Status:     corev1.PodStatus{Phase: corev1.PodRunning},
		}
		s.handlePodWatchEventAt(watch.Added, pod, t0, false)

		term := pod.DeepCopy()
		term.Status.Phase = corev1.PodSucceeded
		term.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name:  "c",
			State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{FinishedAt: metav1.NewTime(t0.Add(-5 * time.Second))}},
		}}
		s.handlePodWatchEventAt(watch.Modified, term, t0.Add(2*time.Second), false)

		evs := readJSONLines[map[string]any](t, mustReadFile(t, s.cfg.InfraFile))
		delPl := evs[len(evs)-1]["payload"].(map[string]any)
		if delPl["deletionTime"] != t0.Format(time.RFC3339) {
			t.Fatalf("expected deletionTime clamped to firstNoticeTime %q, got %v", t0.Format(time.RFC3339), delPl["deletionTime"])
		}
	})

	t.Run("stale Workload watch.Deleted with mismatched UID does not clobber replacement", func(t *testing.T) {
		s := newTestScraper(t, Config{}, nil, nil, nil)
		wlNew := &kueuev1beta2.Workload{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "wl-same",
				Namespace:         "ai-lab",
				UID:               "uid-new",
				CreationTimestamp: metav1.NewTime(t0),
				OwnerReferences:   []metav1.OwnerReference{{APIVersion: "batch/v1", Kind: "Job", Name: "job-same", Controller: ptr.To(true)}},
			},
			Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-a"},
			Status: kueuev1beta2.WorkloadStatus{
				Admission:  &kueuev1beta2.Admission{ClusterQueue: "cq-a"},
				Conditions: []metav1.Condition{{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0)}},
			},
		}
		s.handleWorkloadWatchEventAt(watch.Added, wlNew, t0)
		wlStaleDel := wlNew.DeepCopy()
		wlStaleDel.UID = "uid-old"
		s.handleWorkloadWatchEventAt(watch.Deleted, wlStaleDel, t0.Add(2*time.Second))

		s.mu.Lock()
		st := s.workloadStates["ai-lab/wl-same"]
		s.mu.Unlock()
		if st == nil || st.rawWorkloadUID != "uid-new" {
			t.Fatalf("stale Workload Deleted clobbered replacement state: %+v", st)
		}
	})

	t.Run("unmanagedPodAggregateName enforces 253-char DNS subdomain limit", func(t *testing.T) {
		if got := unmanagedPodAggregateName("node-0"); got != "unmanaged-pods-node-0" {
			t.Errorf("short node name = %q, want unmanaged-pods-node-0", got)
		}
		longNode := strings.Repeat("a", 250)
		got := unmanagedPodAggregateName(longNode)
		if len(got) > 253 {
			t.Fatalf("unmanagedPodAggregateName length = %d, want <= 253", len(got))
		}
		if !strings.HasPrefix(got, "unmanaged-pods-") {
			t.Errorf("expected unmanaged-pods- prefix, got %q", got)
		}
		if got != unmanagedPodAggregateName(longNode) {
			t.Errorf("unmanagedPodAggregateName must be deterministic")
		}
		if got == unmanagedPodAggregateName(strings.Repeat("a", 249)+"b") {
			t.Errorf("distinct long node names collided: %q", got)
		}
	})

	t.Run("syncDictionary recreate advances cursor without duplicating entries", func(t *testing.T) {
		dictPath := filepath.Join(t.TempDir(), "dict.txt")
		salt := bytes.Repeat([]byte{0x77}, 32)
		s := newTestScraper(t, Config{HashNames: true, DictionaryFile: dictPath, HashSalt: salt}, nil, nil, nil)
		_ = s.hasher.HashName("alpha")
		if err := s.syncDictionary(); err != nil {
			t.Fatalf("initial syncDictionary: %v", err)
		}
		if err := os.Remove(dictPath); err != nil {
			t.Fatalf("remove dict: %v", err)
		}
		_ = s.hasher.HashName("beta")
		if err := s.syncDictionary(); err != nil {
			t.Fatalf("recreate syncDictionary: %v", err)
		}
		_ = s.hasher.HashName("gamma")
		if err := s.syncDictionary(); err != nil {
			t.Fatalf("post-recreate append syncDictionary: %v", err)
		}
		lines := strings.Split(strings.TrimSpace(string(mustReadFile(t, dictPath))), "\n")
		if len(lines) != 3 {
			t.Fatalf("expected exactly 3 unique dictionary lines, got %d: %v", len(lines), lines)
		}
	})

	t.Run("parseFlags validates --qps and --burst bounds", func(t *testing.T) {
		for _, args := range [][]string{
			{"--qps", "0"},
			{"--qps", "-5"},
			{"--qps", "1e40"},
			{"--burst", "0"},
			{"--burst", "-1"},
		} {
			var errBuf bytes.Buffer
			if _, _, _, err := parseFlags("cluster-scraper", args, &errBuf); err == nil {
				t.Errorf("expected parseFlags(%v) to fail, got nil", args)
			}
		}
	})

	t.Run("Node heartbeat fast-path suppresses unchanged heartbeats and still emits real updates", func(t *testing.T) {
		s := newTestScraper(t, Config{}, nil, nil, nil)
		n := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: "fast-node", ResourceVersion: "10", Labels: map[string]string{"zone": "a"}},
			Status: corev1.NodeStatus{
				Phase:       corev1.NodeRunning,
				Capacity:    corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")},
				Allocatable: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")},
				Conditions: []corev1.NodeCondition{{
					Type: corev1.NodeReady, Status: corev1.ConditionTrue, Reason: "KubeletReady",
					LastHeartbeatTime: metav1.NewTime(t0), LastTransitionTime: metav1.NewTime(t0),
				}},
			},
		}
		s.handleNodeWatchEventAt(watch.Added, n, t0)
		// Heartbeat only changes RV and LastHeartbeatTime -> fast-path skips SanitizeNode/EventUpdate.
		hb := n.DeepCopy()
		hb.ResourceVersion = "11"
		hb.Status.Conditions[0].LastHeartbeatTime = metav1.NewTime(t0.Add(10 * time.Second))
		s.handleNodeWatchEventAt(watch.Modified, hb, t0.Add(10*time.Second))
		// Real change: unschedulable flips true -> must emit EventUpdate.
		cordoned := hb.DeepCopy()
		cordoned.ResourceVersion = "12"
		cordoned.Spec.Unschedulable = true
		s.handleNodeWatchEventAt(watch.Modified, cordoned, t0.Add(20*time.Second))

		evs := readJSONLines[map[string]any](t, mustReadFile(t, s.cfg.InfraFile))
		if len(evs) != 2 || evs[0]["eventType"] != string(EventNew) || evs[1]["eventType"] != string(EventUpdate) {
			t.Fatalf("expected [New, Update] across heartbeat+cordon, got %d: %+v", len(evs), evs)
		}
	})
}
