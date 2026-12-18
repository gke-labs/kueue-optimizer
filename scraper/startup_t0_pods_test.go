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
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	kubefake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	kueuefake "sigs.k8s.io/kueue/client-go/clientset/versioned/fake"
	leaderworkersetv1 "sigs.k8s.io/lws/api/leaderworkerset/v1"
)

func TestVanillaAndChamberT0ParityBoundPendingAndTerminalPodDeletion(t *testing.T) {
	t0 := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)

	// 1. Vanilla K8s bound Pod in PodPending ("ContainerCreating") at t0 -> MUST be captured in infra.json at t0!
	vanillaBoundPendingPod := testPod("team-ns", "vanilla-job-0-abc",
		withPodCreated(t0.Add(-10*time.Second)),
		withPodLabels(map[string]string{
			"job-name":               "vanilla-job",
			"kueue.x-k8s.io/managed": "true",
			KueueQueueLabel:          "team-lq",
		}),
		withPodOwner("batch/v1", "Job", "vanilla-job", true),
		withPodContainer("train", "gcr.io/corp/secret:v1", testResList("cpu", "4", "memory", "16Gi", "google.com/tpu", "4")),
		func(p *corev1.Pod) { p.Spec.NodeName = "worker-0"; p.Status.Phase = corev1.PodPending },
	)

	// 2. Chamber pre-admitted t0 PodGroup pod ("t0pg-init-0") at t0 -> MUST link to PodGroup Workload!
	chamberPGPod := testPod("team-ns", "init-0-w-0",
		withPodCreated(t0.Add(-5*time.Second)),
		withPodLabels(map[string]string{
			KueueManagedLabel:                    "true",
			KueueQueueLabel:                      "team-lq",
			KueuePodGroupNameLabel:               "t0pg-init-0",
			"kueue-optimizer.gke.io/initial-pod": "true",
		}),
		withPodContainer("pause", DefaultPauseImage, testResList("cpu", "4", "google.com/tpu", "4")),
		withPodRunning("worker-1"),
	)

	// 3. Historical pre-t0 already-Succeeded Job & Pod -> MUST be skipped at initial sync!
	histDoneTime := metav1.NewTime(t0.Add(-120 * time.Second))
	historicalCompletedJob := testJob("team-ns", "old-finished-job", "team-lq",
		withJobCreated(t0.Add(-300*time.Second)),
		withJobSuspend(false),
		func(j *batchv1.Job) {
			j.Spec.Template.Spec.RestartPolicy = corev1.RestartPolicyNever
			j.Status = batchv1.JobStatus{
				CompletionTime: &histDoneTime,
				Conditions:     []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}},
			}
		},
	)
	historicalSucceededPod := testPod("team-ns", "old-standalone-pod",
		withPodCreated(t0.Add(-300*time.Second)),
		withPodLabels(map[string]string{KueueQueueLabel: "team-lq", KueueManagedLabel: "true"}),
		withPodRunning("worker-0"),
		withPodPhase(corev1.PodSucceeded),
	)

	activeVanillaJob := testJob("team-ns", "vanilla-job", "team-lq",
		withJobCreated(t0.Add(-10*time.Second)),
		withJobSuspend(false),
		func(j *batchv1.Job) {
			j.Spec.Template.Spec.RestartPolicy = corev1.RestartPolicyNever
			j.Spec.Template.Spec.Containers = []corev1.Container{{Name: "train", Image: "gcr.io/corp/secret:v1"}}
		},
	)

	vanillaWl := testWorkload("team-ns", "job-vanilla-job-12345",
		withWlCreated(t0.Add(-10*time.Second)),
		withWlOwner("batch/v1", "Job", "vanilla-job", true),
		withWlQueue("team-lq"),
		withWlPodSets(kueuev1beta2.PodSet{Name: "main", Count: 1}),
		withWlCond(kueuev1beta2.WorkloadQuotaReserved, metav1.ConditionTrue, "", t0.Add(-9*time.Second)),
		withWlAdmitted("team-cq", t0.Add(-9*time.Second)),
	)
	chamberPGWl := testWorkload("team-ns", "t0pg-init-0",
		withWlCreated(t0.Add(-5*time.Second)),
		withWlAnnotations(map[string]string{"kueue.x-k8s.io/is-group-workload": "true"}),
		withWlQueue("team-lq"),
		withWlPodSets(kueuev1beta2.PodSet{Name: "main", Count: 1}),
		withWlCond(kueuev1beta2.WorkloadQuotaReserved, metav1.ConditionTrue, "", t0.Add(-5*time.Second)),
		withWlAdmitted("team-cq", t0.Add(-5*time.Second)),
	)

	kubeClient := kubefake.NewClientset(
		testNode("worker-0"),
		testNode("worker-1"),
		testNS("team-ns"),
		vanillaBoundPendingPod,
		chamberPGPod,
		historicalCompletedJob,
		historicalSucceededPod,
		activeVanillaJob,
	)
	kueueClient := kueuefake.NewSimpleClientset(vanillaWl, chamberPGWl)
	scraper := newTestScraper(t, Config{
		Interval:   time.Hour,
		Duration:   25 * time.Millisecond,
		PauseImage: DefaultPauseImage,
	}, kubeClient, kueueClient, nil)

	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	if err := scraper.Run(ctx); err != nil {
		t.Fatalf("Scraper.Run: %v", err)
	}

	infraEvents := readInfraMaps(t, scraper)
	var firstTS string
	podsAtT0 := make(map[string]map[string]any)
	for _, ev := range infraEvents {
		ts := ev["timestamp"].(string)
		if firstTS == "" {
			firstTS = ts
		}
		if ts != firstTS {
			t.Errorf("expected unified startupTime %q across all initial infra events, got %q", firstTS, ts)
		}
		pl := ev["payload"].(map[string]any)
		if pl["kind"] == "Pod" && ev["eventType"] == string(EventNew) {
			podsAtT0[pl["name"].(string)] = pl
		}
	}

	// Vanilla K8s bound Pending ("ContainerCreating") pod MUST be present at t0 and linked to vanilla-job!
	if got := podsAtT0["vanilla-job-0-abc"]; got == nil {
		t.Fatalf("expected vanilla bound Pending pod in infra.json at t0")
	} else if got["workloadName"] != "job-vanilla-job-12345" || got["ownerKind"] != "Job" || got["ownerName"] != "vanilla-job" {
		t.Errorf("unexpected linkage on vanilla bound Pending pod: %+v", got)
	}

	// Chamber pre-admitted PodGroup pod MUST be present at t0 and linked to PodGroup "t0pg-init-0"!
	if got := podsAtT0["init-0-w-0"]; got == nil {
		t.Fatalf("expected chamber t0 PodGroup pod in infra.json at t0")
	} else if got["workloadName"] != "t0pg-init-0" || got["ownerKind"] != "PodGroup" || got["ownerName"] != "t0pg-init-0" {
		t.Errorf("unexpected linkage on chamber PodGroup pod: %+v", got)
	}

	// Historical pre-t0 Succeeded pod and completed Job MUST NOT be emitted!
	if _, exists := podsAtT0["old-standalone-pod"]; exists {
		t.Errorf("expected pre-t0 Succeeded standalone pod to be excluded from infra.json")
	}
	wfEvents := readWorkflowMaps(t, scraper)
	wfNames := make(map[string]bool)
	for _, ev := range wfEvents {
		if ev["timestamp"].(string) != firstTS {
			t.Errorf("expected unified startupTime %q on initial workflow event, got %v", firstTS, ev["timestamp"])
		}
		pl := ev["payload"].(map[string]any)
		wfNames[pl["objectKind"].(string)+"/"+pl["name"].(string)] = true
	}
	if wfNames["Job/old-finished-job"] {
		t.Errorf("expected pre-t0 already-completed Job to be excluded from workflows.json")
	}
	if wfNames["Pod/old-standalone-pod"] {
		t.Errorf("expected pre-t0 already-Succeeded Pod to be excluded from workflows.json")
	}
	if !wfNames["Job/vanilla-job"] || !wfNames["Pod/init-0-w-0"] {
		t.Errorf("expected active vanilla Job and chamber PodGroup member Pod in workflows.json, got %v", wfNames)
	}

	// Verify PodRunning -> PodSucceeded -> watch.Deleted emits at-most-once Deleted event with container finishedAt!
	tRunStart, err := time.Parse(time.RFC3339Nano, firstTS)
	if err != nil {
		t.Fatalf("parse startupTime %q: %v", firstTS, err)
	}
	tPodDone := tRunStart.Truncate(time.Second).Add(18 * time.Second)
	watchLogPath := filepath.Join(t.TempDir(), "watch-infra.json")
	scraper.infraLog, err = NewJSONEventLog(watchLogPath)
	if err != nil {
		t.Fatalf("NewJSONEventLog: %v", err)
	}
	succPod := vanillaBoundPendingPod.DeepCopy()
	succPod.Status = corev1.PodStatus{
		Phase: corev1.PodSucceeded,
		ContainerStatuses: []corev1.ContainerStatus{
			{
				Name: "train",
				State: corev1.ContainerState{
					Terminated: &corev1.ContainerStateTerminated{
						ExitCode:   0,
						FinishedAt: metav1.NewTime(tPodDone),
					},
				},
			},
		},
	}
	scraper.handlePodWatchEventAt(watch.Modified, succPod, tPodDone.Add(2*time.Second), false)
	scraper.handlePodWatchEventAt(watch.Deleted, succPod, tPodDone.Add(30*time.Second), false)
	_ = scraper.infraLog.Close()

	watchEvs := readJSONLines[map[string]any](t, mustReadFile(t, watchLogPath))
	if len(watchEvs) != 1 || watchEvs[0]["eventType"] != string(EventDeleted) {
		t.Fatalf("expected exactly 1 Deleted event across PodSucceeded -> GC Deleted, got %d:\n%s", len(watchEvs), dumpEvents(t, watchEvs))
	}
	delPl := watchEvs[0]["payload"].(map[string]any)
	if delPl["deletionTime"] != tPodDone.Format(time.RFC3339) {
		t.Errorf("expected deletionTime=%q from container Terminated.FinishedAt, got %v", tPodDone.Format(time.RFC3339), delPl["deletionTime"])
	}
}

func TestPR28R2PhaseAPodGroupAndManagementOriginUID(t *testing.T) {
	t0 := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

	// 1. Phase A PodGroup indexing: duration hints + prebuiltWorkloadToOwner indexed under PodGroup,
	//    and deleting one member Pod preserves PodGroup prebuiltWorkloadToOwner for remaining siblings.
	pgPod0 := testPod("ai-lab", "pg-member-0",
		withPodUID("pg-pod-uid-0"),
		withPodCreated(t0.Add(-10*time.Second)),
		withPodLabels(map[string]string{
			KueueQueueLabel:            "lq-a",
			KueuePodGroupNameLabel:     "pg-alpha",
			KueuePrebuiltWorkloadLabel: "wl-pg-alpha",
		}),
		withPodAnnotations(map[string]string{
			"kueue-optimizer.gke.io/true-execution-time-seconds": "90",
			"kueue-optimizer.gke.io/missing-duration-multiplier": "1.5",
		}),
		withPodRunning("node-0"),
	)
	pgPod1 := pgPod0.DeepCopy()
	pgPod1.Name = "pg-member-1"
	pgPod1.UID = "pg-pod-uid-1"

	pgWl := testWorkload("ai-lab", "wl-pg-alpha",
		withWlUID("wl-pg-uid-1"),
		withWlCreated(t0.Add(-10*time.Second)),
		withWlLabels(map[string]string{KueueMultiKueueOriginLabel: "multikueue"}),
		withWlQueue("lq-a"),
		withWlCond(kueuev1beta2.WorkloadQuotaReserved, metav1.ConditionTrue, "", t0.Add(-8*time.Second)),
		withWlAdmitted("cq-a", t0.Add(-8*time.Second)),
	)

	// 2. Management LWS and standalone Pod (managedBy == "") admitted to worker-01 must emit
	//    non-empty multiKueueOriginUID on execution-time.json Admitted events.
	mgrPod := testPod("ai-lab", "mgr-standalone-pod",
		withPodUID("mgr-pod-uid-777"),
		withPodCreated(t0.Add(-10*time.Second)),
		withPodQueue("lq-a"),
		withPodGated(),
	)
	mgrPodWl := testWorkload("ai-lab", "pod-mgr-standalone-pod-abcde",
		withWlUID("wl-mgr-pod-uid"),
		withWlCreated(t0.Add(-9*time.Second)),
		withWlOwner("v1", "Pod", "mgr-standalone-pod", true, "mgr-pod-uid-777"),
		withWlQueue("lq-a"),
		withWlCluster("worker-01"),
		withWlCond(kueuev1beta2.WorkloadQuotaReserved, metav1.ConditionTrue, "", t0.Add(-7*time.Second)),
		withWlAdmitted("cq-a", t0.Add(-7*time.Second)),
	)

	mgrLWS := testUnstructuredLWS("ai-lab", "mgr-lws", "lq-a", 1, 2, "mgr-lws-uid-888", t0.Add(-10*time.Second))
	mgrLWSWl := testWorkload("ai-lab", "lws-mgr-lws-0-abcde",
		withWlUID("wl-mgr-lws-uid"),
		withWlCreated(t0.Add(-9*time.Second)),
		withWlOwner(leaderworkersetv1.GroupVersion.String(), "LeaderWorkerSet", "mgr-lws", true),
		withWlQueue("lq-a"),
		withWlCluster("worker-01"),
		withWlCond(kueuev1beta2.WorkloadQuotaReserved, metav1.ConditionTrue, "", t0.Add(-6*time.Second)),
		withWlAdmitted("cq-a", t0.Add(-6*time.Second)),
	)

	scheme := runtime.NewScheme()
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
		lwsGVR:        "LeaderWorkerSetList",
		rayJobGVR:     "RayJobList",
		rayClusterGVR: "RayClusterList",
	}, mgrLWS)
	kubeClient := kubefake.NewSimpleClientset(pgPod0, pgPod1, mgrPod)
	kueueClient := kueuefake.NewSimpleClientset(pgWl, mgrPodWl, mgrLWSWl)

	readyPath := filepath.Join(t.TempDir(), "ready.json")
	s := newTestScraper(t, Config{
		DisableKueueConfig: true,
		ReadyFile:          readyPath,
	}, kubeClient, kueueClient, dynClient)

	snap := s.collectInitialStartupPhaseA(context.Background())
	s.emitInitialWorkloads(snap.workloads, t0)
	for i := range snap.pods {
		s.handleStandalonePodWorkflowEventAt(watch.Added, &snap.pods[i], t0, true)
	}

	// Verify execution-time.json Admitted events have PodGroup duration hints + management LWS/Pod multiKueueOriginUID.
	execEvs := readExecEvents(t, s)
	byWl := make(map[string]ExecutionTimePayload)
	for _, ev := range execEvs {
		if ev.EventType == ExecutionEventAdmitted {
			byWl[ev.Payload.WorkloadName] = ev.Payload
		}
	}
	if pl, ok := byWl["wl-pg-alpha"]; !ok {
		t.Fatalf("missing Admitted event for wl-pg-alpha:\n%s", dumpEvents(t, execEvs))
	} else {
		if pl.OwnerKind != "PodGroup" || pl.OwnerName != "pg-alpha" {
			t.Errorf("expected PodGroup/pg-alpha owner, got %s/%s", pl.OwnerKind, pl.OwnerName)
		}
		if pl.TrueDurationSeconds == nil || *pl.TrueDurationSeconds != 90 || pl.MissingDurationMultiplier == nil || *pl.MissingDurationMultiplier != 1.5 {
			t.Errorf("expected PodGroup duration hints (90, 1.5) from Phase A, got:\n%s", dumpEvents(t, pl))
		}
	}
	if pl, ok := byWl["pod-mgr-standalone-pod-abcde"]; !ok || pl.MultiKueueOriginUID != "mgr-pod-uid-777" {
		t.Errorf("expected management standalone Pod Admitted multiKueueOriginUID=mgr-pod-uid-777, got %+v", pl)
	}
	if pl, ok := byWl["lws-mgr-lws-0-abcde"]; !ok || pl.MultiKueueOriginUID != "mgr-lws-uid-888" {
		t.Errorf("expected management LWS Admitted multiKueueOriginUID=mgr-lws-uid-888, got %+v", pl)
	}

	// Deleting ONE PodGroup member Pod must NOT wipe prebuiltWorkloadToOwner for the remaining sibling.
	s.handleStandalonePodWorkflowEventAt(watch.Deleted, pgPod0, t0.Add(time.Second), false)
	s.mu.Lock()
	ow, stillMapped := s.prebuiltWorkloadToOwner["ai-lab/wl-pg-alpha"]
	s.mu.Unlock()
	if !stillMapped || ow.kind != "PodGroup" || ow.name != "pg-alpha" {
		t.Errorf("expected prebuiltWorkloadToOwner to survive single PodGroup member delete, got ok=%v ow=%+v", stillMapped, ow)
	}
	// Deleting the LAST member Pod cleans up prebuiltWorkloadToOwner.
	s.handleStandalonePodWorkflowEventAt(watch.Deleted, pgPod1, t0.Add(2*time.Second), false)
	s.mu.Lock()
	_, stillMappedAfterAll := s.prebuiltWorkloadToOwner["ai-lab/wl-pg-alpha"]
	s.mu.Unlock()
	if stillMappedAfterAll {
		t.Errorf("expected prebuiltWorkloadToOwner to be cleaned after last PodGroup member delete")
	}

	// 3. Ready marker file must use 0600 permissions.
	if err := writeReadyMarkerFile(readyPath, t0, "management"); err != nil {
		t.Fatalf("writeReadyMarkerFile: %v", err)
	}
	info, err := os.Stat(readyPath)
	if err != nil {
		t.Fatalf("os.Stat(readyPath): %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Errorf("expected ready marker permissions 0600, got %04o", perm)
	}

	// 4. 0-pod cluster Phase A initializes non-nil empty snap.pods so scrapeInitialInfraAt does not re-list Pods.
	emptyKube := kubefake.NewSimpleClientset()
	sEmpty := newTestScraper(t, Config{DisableKueueConfig: true}, emptyKube, nil, nil)
	snapEmpty := sEmpty.collectInitialStartupPhaseA(context.Background())
	if snapEmpty.pods == nil {
		t.Fatalf("expected non-nil empty snap.pods on 0-pod cluster")
	}
	sEmpty.scrapeInitialInfraAt(context.Background(), t0, snapEmpty)
	var podLists int
	for _, a := range emptyKube.Actions() {
		if a.GetVerb() == "list" && a.GetResource().Resource == "pods" {
			podLists++
		}
	}
	if podLists != 1 {
		t.Errorf("expected exactly 1 Pods.List() on 0-pod startup (no redundant re-list), got %d", podLists)
	}
}

func TestRunShutdownFlushDictionaryAndReadyMarkerRace(t *testing.T) {
	t0 := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	tmpDir := t.TempDir()
	outDir := filepath.Join(tmpDir, "out")
	dictPath := filepath.Join(tmpDir, "dict.txt")
	readyPath := filepath.Join(tmpDir, "ready.json")

	kubeClient := kubefake.NewSimpleClientset(
		testNS("team-alpha"),
		testNode("node-0", withNodeResources("cpu", "4")),
	)
	kueueClient := kueuefake.NewSimpleClientset(
		testWorkload("team-alpha", "wl-t0",
			withWlUID("wl-uid-t0"),
			withWlCreated(t0),
			withWlOwner("batch/v1", "Job", "job-t0", true),
			withWlQueue("lq-alpha"),
			withWlAdmitted("cq-alpha", t0),
		),
	)

	wlWatcher := watch.NewFake()
	kueueClient.PrependWatchReactor("workloads", k8stesting.DefaultWatchReactor(wlWatcher, nil))

	cfg := Config{
		ClusterName:        "cluster-a",
		Interval:           time.Hour,
		FullAnonymization:  true,
		HashNames:          true,
		HashSalt:           bytes.Repeat([]byte{0x55}, 32),
		DictionaryFile:     dictPath,
		ReadyFile:          readyPath,
		InfraFile:          filepath.Join(outDir, "infra.json"),
		WorkflowsFile:      filepath.Join(outDir, "workflows.json"),
		ExecutionTimeFile:  filepath.Join(outDir, "execution-time.json"),
		DisableKueueConfig: true,
	}
	s := newTestScraper(t, cfg, kubeClient, kueueClient, nil)
	stop := startScraperAndWaitReady(t, s)

	readyBytes := mustReadFile(t, readyPath)
	var readyDoc struct {
		Ready       bool   `json:"ready"`
		ClusterName string `json:"clusterName"`
	}
	if err := json.Unmarshal(readyBytes, &readyDoc); err != nil || !readyDoc.Ready || readyDoc.ClusterName != "cluster-a" {
		t.Fatalf("unexpected ReadyFile content: %s (err=%v)", readyBytes, err)
	}

	// Inject a post-t0 Admitted Workload via the live watch stream, then shut down.
	wlWatcher.Add(testWorkload("team-alpha", "wl-live",
		withWlUID("wl-uid-live"),
		withWlCreated(t0.Add(time.Second)),
		withWlOwner("batch/v1", "Job", "job-live", true),
		withWlQueue("lq-alpha"),
		withWlAdmitted("cq-alpha", t0.Add(time.Second)),
	))
	waitFor(t, 5*time.Second, "wl-live tracked", func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		_, seenLive := s.workloadStates["team-alpha/wl-live"]
		return seenLive
	})

	if err := stop(); err != nil {
		t.Fatalf("Scraper.Run returned error on clean shutdown: %v", err)
	}

	execEvs := readExecEvents(t, s)
	var admittedCount, scrapeEndedCount int
	for _, ev := range execEvs {
		switch ev.EventType {
		case ExecutionEventAdmitted:
			admittedCount++
		case ExecutionEventPartial:
			if ev.Payload.InterruptionReason == InterruptionReasonScrapeEnded {
				scrapeEndedCount++
			}
		}
	}
	if admittedCount != 2 || scrapeEndedCount != 2 {
		t.Fatalf("expected 2 Admitted and 2 ScrapeEnded PartialExecution events on shutdown, got admitted=%d scrapeEnded=%d:\n%s",
			admittedCount, scrapeEndedCount, dumpEvents(t, execEvs))
	}

	info, err := os.Stat(dictPath)
	if err != nil {
		t.Fatalf("stat dictionary file: %v", err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Errorf("dictionary file mode = %o, want 0600", info.Mode().Perm())
	}
	dictStr := string(mustReadFile(t, dictPath))
	for _, wantOriginal := range []string{"team-alpha", "wl-t0", "wl-live"} {
		if !strings.Contains(dictStr, wantOriginal) {
			t.Errorf("expected dictionary to contain %q, got:\n%s", wantOriginal, dictStr)
		}
	}
}
