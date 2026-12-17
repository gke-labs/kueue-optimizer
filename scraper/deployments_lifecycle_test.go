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

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/utils/ptr"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
)

func TestNonKueueFilteringWatchRelistAndStalePodListProtection(t *testing.T) {
	scraper := newTestScraper(t, Config{}, nil, nil, nil)
	t0 := time.Date(2026, 11, 22, 11, 0, 0, 0, time.UTC)

	mkJob := func(ns, name, lq string, complete bool) *batchv1.Job {
		var labels map[string]string
		if lq != "" {
			labels = map[string]string{KueueQueueLabel: lq}
		}
		var conds []batchv1.JobCondition
		if complete {
			conds = []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}}
		}
		return &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Name:              name,
				Namespace:         ns,
				CreationTimestamp: metav1.NewTime(t0),
				Labels:            labels,
			},
			Spec: batchv1.JobSpec{
				Suspend: ptr.To(lq != ""),
				Template: corev1.PodTemplateSpec{
					Spec: corev1.PodSpec{
						RestartPolicy: corev1.RestartPolicyNever,
						Containers:    []corev1.Container{{Name: "c", Image: "busybox"}},
					},
				},
			},
			Status: batchv1.JobStatus{Conditions: conds},
		}
	}

	// 1. Non-Kueue kube-system Job and unqueued user Job are ignored; queued Job is recorded.
	scraper.handleJobWatchEventAt(watch.Added, mkJob("kube-system", "sys-cron", "", false), t0, false)
	scraper.handleJobWatchEventAt(watch.Added, mkJob("ai-lab", "plain-k8s-job", "", false), t0, false)
	scraper.handleJobWatchEventAt(watch.Added, mkJob("ai-lab", "kueue-job-1", "lq-main", false), t0, false)

	// 2. Simulated 410-Gone re-list: historical completed untracked job is skipped (isInitialSync=true),
	// and kueue-job-1 missing from present set emits Deleted.
	scraper.handleJobWatchEventAt(watch.Added, mkJob("ai-lab", "old-finished-job", "lq-main", true), t0.Add(5*time.Second), true)
	scraper.reconcileWorkflowDeletionsOnRelist("Job", map[string]bool{}, t0.Add(5*time.Second))
	_ = scraper.workflowsLog.Sync()

	rawWf, err := os.ReadFile(scraper.cfg.WorkflowsFile)
	if err != nil {
		t.Fatalf("read workflows.json: %v", err)
	}
	wfEvs := readJSONLines[WorkflowEvent](t, rawWf)
	if len(wfEvs) != 2 || wfEvs[0].EventType != EventNew || wfEvs[0].Payload.Name != "kueue-job-1" ||
		wfEvs[1].EventType != EventDeleted || wfEvs[1].Payload.Name != "kueue-job-1" {
		t.Fatalf("expected strictly [New(kueue-job-1), Deleted(kueue-job-1)], got %+v", wfEvs)
	}

	// 3. Real-time Pod watch emits New immediately, and a stale periodic Pods().List() snapshot taken
	// BEFORE the pod bound does NOT emit a false Deleted event!
	boundPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "rt-pod-1",
			Namespace:         "ai-lab",
			CreationTimestamp: metav1.NewTime(t0.Add(10 * time.Second)),
			Labels:            map[string]string{KueueQueueLabel: "lq-main"},
		},
		Spec: corev1.PodSpec{
			NodeName:   "node-1",
			Containers: []corev1.Container{{Name: "c", Image: "busybox"}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	scraper.handlePodWatchEventAt(watch.Added, boundPod, t0.Add(12*time.Second), false)
	// Simulate scrapeScheduledAndRunningPods where listStartedAt would be before firstNoticeTime:
	// pass empty prelistedPods with now == t0+11s (< firstNoticeTime t0+12s).
	scraper.scrapeScheduledAndRunningPodsWithList(context.Background(), t0.Add(11*time.Second), []corev1.Pod{})
	_ = scraper.infraLog.Sync()

	rawInfra, err := os.ReadFile(scraper.cfg.InfraFile)
	if err != nil {
		t.Fatalf("read infra.json: %v", err)
	}
	infEvs := readJSONLines[InfraEvent](t, rawInfra)
	if len(infEvs) != 1 || infEvs[0].EventType != EventNew {
		t.Fatalf("expected real-time Pod New with zero false Deleted from stale list, got %+v", infEvs)
	}
}

func TestExtractPodEndTimeIgnoresInitContainersAndDeletionGraceTimestamp(t *testing.T) {
	t0 := time.Date(2026, 3, 25, 12, 0, 0, 0, time.UTC)
	initFinished := metav1.NewTime(t0.Add(-7190 * time.Second))
	scrapeDeleteNow := t0.Add(600 * time.Second)
	futureGraceTs := metav1.NewTime(scrapeDeleteNow.Add(30 * time.Second))

	// Case 1 & 2 repro: long-running pod with terminated init container from startup (2h ago) and
	// DeletionTimestamp (+30s grace in the future) deleted while its main container is still Running.
	runningWithInitPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "long-running-pod",
			Namespace:         "ai-lab",
			CreationTimestamp: metav1.NewTime(t0.Add(-7200 * time.Second)),
			DeletionTimestamp: &futureGraceTs,
		},
		Spec: corev1.PodSpec{NodeName: "node-0"},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			InitContainerStatuses: []corev1.ContainerStatus{{
				Name: "init-setup",
				State: corev1.ContainerState{
					Terminated: &corev1.ContainerStateTerminated{
						ExitCode:   0,
						FinishedAt: initFinished,
					},
				},
			}},
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: "main-trainer",
				State: corev1.ContainerState{
					Running: &corev1.ContainerStateRunning{
						StartedAt: metav1.NewTime(t0.Add(-7189 * time.Second)),
					},
				},
			}},
		},
	}
	if got := ExtractPodEndTime(runningWithInitPod, scrapeDeleteNow); !got.Equal(scrapeDeleteNow) {
		t.Fatalf("expected fallback event time %s when main container is still running, got %s", scrapeDeleteNow, got)
	}

	// Multi-container pod where 1 main container finished 1h ago and 2nd main container is still Running.
	partialTermPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "multi-container-pod",
			Namespace:         "ai-lab",
			DeletionTimestamp: &futureGraceTs,
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			ContainerStatuses: []corev1.ContainerStatus{
				{
					Name: "helper",
					State: corev1.ContainerState{
						Terminated: &corev1.ContainerStateTerminated{
							FinishedAt: metav1.NewTime(t0.Add(-3600 * time.Second)),
						},
					},
				},
				{
					Name: "worker",
					State: corev1.ContainerState{
						Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(t0)},
					},
				},
			},
		},
	}
	if got := ExtractPodEndTime(partialTermPod, scrapeDeleteNow); !got.Equal(scrapeDeleteNow) {
		t.Fatalf("expected fallback event time %s when any main container has not terminated, got %s", scrapeDeleteNow, got)
	}

	// Succeeded pod where all main containers have terminated returns the latest main container FinishedAt.
	mainFinished := t0.Add(595 * time.Second)
	succeededPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "done-pod", Namespace: "ai-lab"},
		Status: corev1.PodStatus{
			Phase: corev1.PodSucceeded,
			InitContainerStatuses: []corev1.ContainerStatus{{
				Name: "init-setup",
				State: corev1.ContainerState{
					Terminated: &corev1.ContainerStateTerminated{FinishedAt: initFinished},
				},
			}},
			ContainerStatuses: []corev1.ContainerStatus{
				{
					Name: "c1",
					State: corev1.ContainerState{
						Terminated: &corev1.ContainerStateTerminated{FinishedAt: metav1.NewTime(t0.Add(590 * time.Second))},
					},
				},
				{
					Name: "c2",
					State: corev1.ContainerState{
						Terminated: &corev1.ContainerStateTerminated{FinishedAt: metav1.NewTime(mainFinished)},
					},
				},
			},
		},
	}
	if got := ExtractPodEndTime(succeededPod, scrapeDeleteNow); !got.Equal(mainFinished) {
		t.Fatalf("expected latest main container FinishedAt %s, got %s", mainFinished, got)
	}
}

func TestResolveWorkloadOwnerPreservesLWSAndStatefulSetOverGroupAnnotation(t *testing.T) {
	hasher := NoopHasher{}

	// 1. LeaderWorkerSet group workload (carries is-group-workload="true" AND non-controller Pod + LWS OwnerReferences)
	lwsWl := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "lws-serving-0-abcde",
			Namespace: "ai-lab",
			Annotations: map[string]string{
				KueueIsGroupWorkloadAnnotation: "true",
				KueueJobOwnerGVKAnnotation:     "leaderworkerset.x-k8s.io/v1, Kind=LeaderWorkerSet",
				KueueJobOwnerNameAnnotation:    "lws-serving",
			},
			OwnerReferences: []metav1.OwnerReference{
				{APIVersion: "v1", Kind: "Pod", Name: "lws-serving-0-0"},
				{APIVersion: "leaderworkerset.x-k8s.io/v1", Kind: "LeaderWorkerSet", Name: "lws-serving"},
			},
		},
	}
	kind, name, apiVer := resolveWorkloadOwner(lwsWl, hasher)
	if kind != "LeaderWorkerSet" || name != "lws-serving" || apiVer != "leaderworkerset.x-k8s.io/v1" {
		t.Fatalf("expected LeaderWorkerSet/lws-serving/leaderworkerset.x-k8s.io/v1, got %q/%q/%q", kind, name, apiVer)
	}

	// 2. StatefulSet group workload (carries is-group-workload="true" AND non-controller Pod + StatefulSet OwnerReferences)
	stsWl := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "statefulset-db-12345",
			Namespace: "ai-lab",
			Annotations: map[string]string{
				KueueIsGroupWorkloadAnnotation: "true",
			},
			OwnerReferences: []metav1.OwnerReference{
				{APIVersion: "v1", Kind: "Pod", Name: "db-0"},
				{APIVersion: "apps/v1", Kind: "StatefulSet", Name: "db"},
			},
		},
	}
	kind, name, apiVer = resolveWorkloadOwner(stsWl, hasher)
	if kind != "StatefulSet" || name != "db" || apiVer != "apps/v1" {
		t.Fatalf("expected StatefulSet/db/apps/v1, got %q/%q/%q", kind, name, apiVer)
	}

	// 3. StatefulSet group workload after GC cleared OwnerReferences (retains job-owner annotations)
	stsGCWl := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "statefulset-db-12345",
			Namespace: "ai-lab",
			Annotations: map[string]string{
				KueueIsGroupWorkloadAnnotation: "true",
				KueueJobOwnerGVKAnnotation:     "apps/v1, Kind=StatefulSet",
				KueueJobOwnerNameAnnotation:    "db",
			},
		},
	}
	kind, name, apiVer = resolveWorkloadOwner(stsGCWl, hasher)
	if kind != "StatefulSet" || name != "db" || apiVer != "apps/v1" {
		t.Fatalf("expected StatefulSet/db/apps/v1 from job-owner annotations, got %q/%q/%q", kind, name, apiVer)
	}

	// 4. Plain PodGroup Workload (is-group-workload="true" with only member Pod OwnerReferences) stays PodGroup!
	pgWl := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "my-pod-group",
			Namespace: "ai-lab",
			Annotations: map[string]string{
				KueueIsGroupWorkloadAnnotation: "true",
			},
			OwnerReferences: []metav1.OwnerReference{
				{APIVersion: "v1", Kind: "Pod", Name: "pg-worker-0"},
				{APIVersion: "v1", Kind: "Pod", Name: "pg-worker-1"},
			},
		},
	}
	kind, name, apiVer = resolveWorkloadOwner(pgWl, hasher)
	if kind != "PodGroup" || name != "my-pod-group" || apiVer != "v1" {
		t.Fatalf("expected PodGroup/my-pod-group/v1 for plain pod group, got %q/%q/%q", kind, name, apiVer)
	}
}

func TestWorkloadUsesTAS(t *testing.T) {
	const rack = "corp.io/rack"
	// Only the middle PodSet gets a topology request or assignment, so a helper
	// that checks only the first or the last PodSet fails.
	workload := func(request *kueuev1beta2.PodSetTopologyRequest, admission *kueuev1beta2.Admission) *kueuev1beta2.Workload {
		return &kueuev1beta2.Workload{
			Spec: kueuev1beta2.WorkloadSpec{PodSets: []kueuev1beta2.PodSet{
				{Name: "leader"},
				{Name: "worker", TopologyRequest: request},
				{Name: "launcher"},
			}},
			Status: kueuev1beta2.WorkloadStatus{Admission: admission},
		}
	}
	admitted := func(assignment *kueuev1beta2.TopologyAssignment) *kueuev1beta2.Admission {
		return &kueuev1beta2.Admission{PodSetAssignments: []kueuev1beta2.PodSetAssignment{
			{Name: "leader"},
			{Name: "worker", TopologyAssignment: assignment},
			{Name: "launcher"},
		}}
	}
	// Kueue sets these index fields even for Workloads that do not request TAS.
	indexOnly := &kueuev1beta2.PodSetTopologyRequest{
		PodIndexLabel:      new(batchv1.JobCompletionIndexAnnotation),
		SubGroupIndexLabel: new(jobsetv1alpha2.JobIndexKey),
		SubGroupCount:      new(int32(2)),
	}

	tests := []struct {
		name string
		wl   *kueuev1beta2.Workload
		want bool
	}{
		{
			name: "nil workload is not TAS",
			wl:   nil,
			want: false,
		},
		{
			name: "index-only request is not TAS",
			wl:   workload(indexOnly, nil),
			want: false,
		},
		{
			name: "index-only request admitted without a topology assignment is not TAS",
			wl:   workload(indexOnly, admitted(nil)),
			want: false,
		},
		{
			// A TAS-only ClusterQueue assigns a topology even when no PodSet requests one.
			name: "index-only request with a topology assignment is TAS",
			wl:   workload(indexOnly, admitted(&kueuev1beta2.TopologyAssignment{Levels: []string{rack}})),
			want: true,
		},
		{
			name: "topology assignment without a request is TAS",
			wl:   workload(nil, admitted(&kueuev1beta2.TopologyAssignment{Levels: []string{rack}})),
			want: true,
		},
		{
			name: "required topology is TAS",
			wl:   workload(&kueuev1beta2.PodSetTopologyRequest{Required: new(rack)}, nil),
			want: true,
		},
		{
			// Kueue can set status.admission without a TopologyAssignment when the
			// ClusterQueue has a MultiKueue or ProvisioningRequest AdmissionCheck.
			name: "required topology with an admission but no topology assignment is TAS",
			wl:   workload(&kueuev1beta2.PodSetTopologyRequest{Required: new(rack)}, admitted(nil)),
			want: true,
		},
		{
			name: "preferred topology is TAS",
			wl:   workload(&kueuev1beta2.PodSetTopologyRequest{Preferred: new(rack)}, nil),
			want: true,
		},
		{
			name: "unconstrained topology is TAS",
			wl:   workload(&kueuev1beta2.PodSetTopologyRequest{Unconstrained: new(true)}, nil),
			want: true,
		},
		{
			name: "slice topology is TAS",
			wl: workload(&kueuev1beta2.PodSetTopologyRequest{
				PodSetSliceRequiredTopology: new(rack),
				PodSetSliceSize:             new(int32(2)),
			}, nil),
			want: true,
		},
		{
			name: "slice topology constraints are TAS",
			wl: workload(&kueuev1beta2.PodSetTopologyRequest{
				PodsetSliceRequiredTopologyConstraints: []kueuev1beta2.PodsetSliceRequiredTopologyConstraint{{Topology: rack, Size: 2}},
			}, nil),
			want: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := workloadUsesTAS(tc.wl); got != tc.want {
				t.Errorf("workloadUsesTAS() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestResolvePodWorkloadLinkagePodGroupNameAnnotation(t *testing.T) {
	s := newTestScraper(t, Config{}, nil, nil, nil)

	// Annotation-only pod-group-name (Kueue v0.18+ standard).
	podAnn := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pg-pod-0",
			Namespace: "ai-lab",
			Labels: map[string]string{
				KueueQueueLabel:   "lq-a",
				KueueManagedLabel: "true",
			},
			Annotations: map[string]string{
				KueuePodGroupNameLabel: "pg-from-annotation",
			},
		},
	}
	s.mu.Lock()
	link := s.resolvePodWorkloadLinkageLocked(podAnn)
	s.mu.Unlock()
	if link.RawWorkloadName != "pg-from-annotation" || link.OwnerKind != "PodGroup" || link.RawOwnerName != "pg-from-annotation" {
		t.Fatalf("expected PodGroup/pg-from-annotation from annotation, got %+v", link)
	}

	// Annotation takes precedence over legacy label when both are present.
	podBoth := podAnn.DeepCopy()
	podBoth.Labels[KueuePodGroupNameLabel] = "pg-from-label"
	s.mu.Lock()
	linkBoth := s.resolvePodWorkloadLinkageLocked(podBoth)
	s.mu.Unlock()
	if linkBoth.RawWorkloadName != "pg-from-annotation" || linkBoth.RawOwnerName != "pg-from-annotation" {
		t.Fatalf("expected annotation pod-group-name to take precedence over label, got %+v", linkBoth)
	}
}

func TestSanitizeDeploymentStripsRevisionAnnotationAndManageWithoutQueueName(t *testing.T) {
	deploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "web",
			Namespace: "ai-lab",
			Annotations: map[string]string{
				"deployment.kubernetes.io/revision": "3",
				"kueue.x-k8s.io/custom":             "keep",
			},
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: ptr.To[int32](1),
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "pause:3.9"}}},
			},
		},
	}
	san := SanitizeDeployment(deploy, "pause:3.9", NoopHasher{})
	meta, _ := san["metadata"].(map[string]any)
	anns, _ := meta["annotations"].(map[string]any)
	if _, hasRev := anns["deployment.kubernetes.io/revision"]; hasRev {
		t.Fatalf("expected deployment.kubernetes.io/revision to be stripped, got annotations=%+v", anns)
	}
	if anns["kueue.x-k8s.io/custom"] != "keep" {
		t.Fatalf("expected non-denied kueue annotation to be preserved, got %+v", anns)
	}

	s := newTestScraper(t, Config{}, nil, nil, nil)
	if !s.shouldSkipDeployment(deploy) {
		t.Fatalf("expected Deployment without queue label to be skipped when manageJobsWithoutQueueName=false")
	}
	s.mu.Lock()
	s.manageJobsWithoutQueueName = true
	s.mu.Unlock()
	if s.shouldSkipDeployment(deploy) {
		t.Fatalf("expected non-system Deployment without queue label to be tracked when manageJobsWithoutQueueName=true")
	}
	sysDeploy := deploy.DeepCopy()
	sysDeploy.Namespace = "kube-system"
	if !s.shouldSkipDeployment(sysDeploy) {
		t.Fatalf("expected kube-system Deployment to stay skipped even when manageJobsWithoutQueueName=true")
	}
}

func TestDeploymentTrailingWorkloadEventsDoNotReviveDeletedIncarnationState(t *testing.T) {
	s := newTestScraper(t, Config{}, nil, nil, nil)
	t0 := time.Date(2026, 8, 1, 10, 0, 0, 0, time.UTC)
	const oKey = "Deployment/ai-lab/web"

	mkDep := func(uid string, created time.Time, ready int32) *appsv1.Deployment {
		return &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "web",
				Namespace:         "ai-lab",
				UID:               k8stypes.UID(uid),
				CreationTimestamp: metav1.NewTime(created),
				Labels:            map[string]string{KueueQueueLabel: "lq-main"},
			},
			Spec: appsv1.DeploymentSpec{
				Replicas: ptr.To[int32](1),
				Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web"}},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "web"}},
					Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "app:v1"}}},
				},
			},
			Status: appsv1.DeploymentStatus{Replicas: 1, ReadyReplicas: ready},
		}
	}
	// Both incarnations use the same pod template, so both get the ReplicaSet name "web-7d9f".
	mkWl := func(podSuffix, jobUID string, created time.Time, ownerNotFound bool) *kueuev1beta2.Workload {
		conds := []metav1.Condition{{
			Type:               kueuev1beta2.WorkloadAdmitted,
			Status:             metav1.ConditionTrue,
			Reason:             "Admitted",
			LastTransitionTime: metav1.NewTime(created),
		}}
		if ownerNotFound {
			conds = append(conds, metav1.Condition{
				Type:               kueuev1beta2.WorkloadFinished,
				Status:             metav1.ConditionTrue,
				Reason:             kueuev1beta2.WorkloadFinishedReasonOwnerNotFound,
				LastTransitionTime: metav1.NewTime(created.Add(11 * time.Second)),
			})
		}
		return &kueuev1beta2.Workload{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "pod-web-7d9f-" + podSuffix,
				Namespace:         "ai-lab",
				CreationTimestamp: metav1.NewTime(created),
				Labels:            map[string]string{KueueJobUIDLabel: jobUID},
				OwnerReferences:   []metav1.OwnerReference{{APIVersion: "v1", Kind: "Pod", Name: "web-7d9f-" + podSuffix}},
			},
			Spec: kueuev1beta2.WorkloadSpec{
				QueueName: "lq-main",
				PodSets:   []kueuev1beta2.PodSet{{Name: "main", Count: 1}},
			},
			Status: kueuev1beta2.WorkloadStatus{
				Admission:  &kueuev1beta2.Admission{ClusterQueue: "cq-main"},
				Conditions: conds,
			},
		}
	}
	mkRS := func(depUID string) *appsv1.ReplicaSet {
		return &appsv1.ReplicaSet{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "web-7d9f",
				Namespace: "ai-lab",
				OwnerReferences: []metav1.OwnerReference{
					{APIVersion: "apps/v1", Kind: "Deployment", Name: "web", UID: k8stypes.UID(depUID)},
				},
			},
		}
	}
	ownerState := func() (WorkloadState, bool) {
		s.mu.Lock()
		defer s.mu.Unlock()
		st, ok := s.ownerStates[oKey]
		return st, ok
	}

	// Incarnation 0 runs one admitted replica, created at t0 (same 1s bucket as delete+recreate below!).
	s.handleDeploymentWatchEventAt(watch.Added, mkDep("uid-inc0", t0, 1), t0)
	s.handleReplicaSetWatchEvent(watch.Added, mkRS("uid-inc0"))
	s.handleWorkloadWatchEventAt(watch.Added, mkWl("aaaaa", "uid-inc0", t0, false), t0)
	if st, ok := ownerState(); !ok || st != WorkloadStateAdmitted {
		t.Fatalf("expected incarnation 0 owner state Admitted, got %q (present=%v)", st, ok)
	}

	// Kubernetes deletes the Deployment at t0+200ms (same 1s RFC3339 second as t0!) before RS/Pod/Workload.
	delAt := t0.Add(200 * time.Millisecond)
	s.handleDeploymentWatchEventAt(watch.Deleted, mkDep("uid-inc0", t0, 1), delAt)

	// Verify RS and Pod caches were pruned atomically on Deployment deletion.
	s.mu.Lock()
	_, rsStillCached := s.replicaSetToDeployment["ai-lab/web-7d9f"]
	_, podStillCached := s.podToDeployment["ai-lab/web-7d9f-aaaaa"]
	s.mu.Unlock()
	if rsStillCached || podStillCached {
		t.Fatalf("expected RS/Pod deployment caches to be pruned on delete, got rs=%v pod=%v", rsStillCached, podStillCached)
	}

	// 1. A trailing event of the old Workload (same 1s CreationTimestamp t0, still Admitted=True) must not revive state.
	s.handleWorkloadWatchEventAt(watch.Modified, mkWl("aaaaa", "uid-inc0", t0, false), delAt.Add(100*time.Millisecond))
	if st, ok := ownerState(); ok {
		t.Fatalf("trailing Workload event revived ownerStates[%s]=%q after Deployment deletion", oKey, st)
	}
	s.mu.Lock()
	_, wlMapRevived := s.deploymentWlStates[oKey]
	_, ownerWlRevived := s.ownerToWorkload[oKey]
	s.mu.Unlock()
	if wlMapRevived || ownerWlRevived {
		t.Fatalf("trailing Workload event revived state: deploymentWlStates=%v ownerToWorkload=%v", wlMapRevived, ownerWlRevived)
	}

	// 2. Same-second recreate (CreationTimestamp == t0!): Deployment starts with 0 ready replicas -> NotAdmitted.
	recreatedAt := t0.Add(500 * time.Millisecond)
	s.handleDeploymentWatchEventAt(watch.Added, mkDep("uid-inc1", t0, 0), recreatedAt)

	// 3. Dying incarnation-0 Workload (same 1s CreationTimestamp t0!) reports Admitted=True then OwnerNotFound.
	//    Neither event may leak into incarnation 1.
	s.handleWorkloadWatchEventAt(watch.Modified, mkWl("aaaaa", "uid-inc0", t0, false), recreatedAt.Add(50*time.Millisecond))
	s.handleWorkloadWatchEventAt(watch.Modified, mkWl("aaaaa", "uid-inc0", t0, true), recreatedAt.Add(100*time.Millisecond))
	if st, ok := ownerState(); ok {
		t.Fatalf("incarnation-0 Workload leaked into incarnation 1: ownerStates[%s]=%q", oKey, st)
	}

	// 4. Incarnation 1's own Workload sets owner state even with same-second CreationTimestamp t0.
	s.handleReplicaSetWatchEvent(watch.Added, mkRS("uid-inc1"))
	s.handleWorkloadWatchEventAt(watch.Added, mkWl("bbbbb", "uid-inc1", t0, false), recreatedAt.Add(150*time.Millisecond))
	if st, ok := ownerState(); !ok || st != WorkloadStateAdmitted {
		t.Fatalf("expected incarnation 1 owner state Admitted from its own Workload, got %q (present=%v)", st, ok)
	}
	s.mu.Lock()
	wlMap := s.deploymentWlStates[oKey]
	s.mu.Unlock()
	if len(wlMap) != 1 || wlMap["pod-web-7d9f-bbbbb"] != WorkloadStateAdmitted {
		t.Fatalf("expected only the incarnation-1 Workload in deploymentWlStates, got %v", wlMap)
	}

	// 5. Same-second delete + out-of-order recreate where Incarnation 2's RS+Workload arrive BEFORE
	//    Deployment watch delivers Incarnation 2: brand-new Workload must NOT be falsely dropped!
	delAt2 := t0.Add(700 * time.Millisecond)
	s.handleDeploymentWatchEventAt(watch.Deleted, mkDep("uid-inc1", t0, 1), delAt2)
	s.handleReplicaSetWatchEvent(watch.Added, mkRS("uid-inc2"))
	s.handleWorkloadWatchEventAt(watch.Added, mkWl("ccccc", "uid-inc2", t0, false), delAt2.Add(50*time.Millisecond))
	if st, ok := ownerState(); !ok || st != WorkloadStateAdmitted {
		t.Fatalf("expected out-of-order brand-new incarnation-2 Workload NOT to be dropped, got %q (present=%v)", st, ok)
	}

	rawWf, err := os.ReadFile(s.cfg.WorkflowsFile)
	if err != nil {
		t.Fatalf("read workflows.json: %v", err)
	}
	var newStates []WorkloadState
	for _, ev := range readJSONLines[WorkflowEvent](t, rawWf) {
		if ev.EventType == EventNew && ev.Payload.ObjectKind == "Deployment" && ev.Payload.Name == "web" {
			newStates = append(newStates, ev.WorkloadState)
		}
	}
	if len(newStates) != 2 || newStates[1] != WorkloadStateNotAdmitted {
		t.Fatalf("expected recreated Deployment to start as NotAdmitted, got New states %v", newStates)
	}
}

func TestUnlabeledDeploymentPendingStateWithManageJobsWithoutQueueName(t *testing.T) {
	t0 := time.Date(2026, 8, 1, 10, 0, 0, 0, time.UTC)
	mkDep := func(ns string) *appsv1.Deployment {
		return &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: ns, UID: "uid-web", CreationTimestamp: metav1.NewTime(t0)},
			Spec: appsv1.DeploymentSpec{
				Replicas: ptr.To[int32](2),
				Template: corev1.PodTemplateSpec{
					Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "app:v1"}}},
				},
			},
			// The gated pods exist but none is ready, and no Workload was seen yet.
			Status: appsv1.DeploymentStatus{Replicas: 2, ReadyReplicas: 0},
		}
	}
	newState := func(s *Scraper) WorkloadState {
		t.Helper()
		rawWf, err := os.ReadFile(s.cfg.WorkflowsFile)
		if err != nil {
			t.Fatalf("read workflows.json: %v", err)
		}
		evs := readJSONLines[WorkflowEvent](t, rawWf)
		if len(evs) != 1 || evs[0].EventType != EventNew {
			t.Fatalf("expected exactly one New Deployment event, got %+v", evs)
		}
		return evs[0].WorkloadState
	}

	s := newTestScraper(t, Config{}, nil, nil, nil)
	s.mu.Lock()
	s.manageJobsWithoutQueueName = true
	s.mu.Unlock()
	s.handleDeploymentWatchEventAt(watch.Added, mkDep("ai-lab"), t0)
	if got := newState(s); got != WorkloadStateNotAdmitted {
		t.Fatalf("expected unlabeled pending Deployment under manageJobsWithoutQueueName to be NotAdmitted, got %q", got)
	}

	// infra-pods must stay excluded even when manageJobsWithoutQueueName=true.
	if !s.shouldSkipDeployment(mkDep("infra-pods")) {
		t.Fatalf("expected infra-pods Deployment to be skipped when manageJobsWithoutQueueName=true")
	}

	// managedJobsNamespaceSelector from Kueue Configuration scopes unlabeled Deployments accurately.
	sel := parseManagedJobsNamespaceSelectorYAML(`
apiVersion: config.kueue.x-k8s.io/v1beta2
kind: Configuration
manageJobsWithoutQueueName: true
managedJobsNamespaceSelector:
  matchExpressions:
    - key: kubernetes.io/metadata.name
      operator: NotIn
      values: [monitoring, cert-manager]
`)
	if sel == nil {
		t.Fatalf("expected managedJobsNamespaceSelector to parse cleanly")
	}
	s.mu.Lock()
	s.managedJobsNamespaceSelector = sel
	s.mu.Unlock()
	if !s.shouldSkipDeployment(mkDep("monitoring")) {
		t.Fatalf("expected Deployment in namespace excluded by managedJobsNamespaceSelector to be skipped")
	}
	if s.shouldSkipDeployment(mkDep("team-ml")) {
		t.Fatalf("expected Deployment in namespace matched by managedJobsNamespaceSelector to be tracked")
	}
}
