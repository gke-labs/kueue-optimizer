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
	"slices"
	"testing"
	"time"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/utils/ptr"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	leaderworkersetv1 "sigs.k8s.io/lws/api/leaderworkerset/v1"
)

func TestStandalonePodWorkloadDeletionCleansOwnerStatesOnRecreate(t *testing.T) {
	scraper := newTestScraper(t, Config{}, nil, nil, nil)
	t0 := time.Date(2026, 8, 1, 10, 0, 0, 0, time.UTC)

	mkStandalonePod := func(ts time.Time, gated bool) *corev1.Pod {
		opts := []func(*corev1.Pod){
			withPodCreated(ts),
			withPodLabels(map[string]string{KueueQueueLabel: "lq-main", KueueManagedLabel: "true"}),
			withPodContainer("c", DefaultPauseImage),
			withPodPhase(corev1.PodPending),
		}
		if gated {
			opts = append(opts, withPodGated())
		}
		return testPod("ai-lab", "solo-worker", opts...)
	}

	wlInc0 := testWorkload("ai-lab", "pod-solo-worker-inc0",
		withWlCreated(t0),
		withWlOwner("v1", "Pod", "solo-worker", false),
		withWlQueue("lq-main"),
		withWlPodSets(kueuev1beta2.PodSet{Name: "main", Count: 1}),
		withWlAdmitted("cq-main", t0.Add(time.Second)),
	)

	// Incarnation 0: Pod created gated -> Workload admitted -> Pod deleted -> Workload deleted.
	scraper.handlePodWatchEventAt(watch.Added, mkStandalonePod(t0, true), t0, false)
	scraper.handleWorkloadWatchEventAt(watch.Added, wlInc0, t0.Add(time.Second))
	if _, exists := scraper.ownerStates["Pod/ai-lab/solo-worker"]; !exists {
		t.Fatalf("expected Pod/ai-lab/solo-worker in ownerStates while Workload is admitted")
	}
	scraper.handlePodWatchEventAt(watch.Deleted, mkStandalonePod(t0, false), t0.Add(5*time.Second), false)
	scraper.handleWorkloadWatchEventAt(watch.Deleted, wlInc0, t0.Add(5*time.Second))

	if st, leaked := scraper.ownerStates["Pod/ai-lab/solo-worker"]; leaked {
		t.Fatalf("expected ownerStates[Pod/ai-lab/solo-worker] to be deleted on Workload deletion, got leaked state %q", st)
	}
	if wl, leaked := scraper.ownerToWorkload["Pod/ai-lab/solo-worker"]; leaked {
		t.Fatalf("expected ownerToWorkload[Pod/ai-lab/solo-worker] to be deleted, got %q", wl)
	}

	// Incarnation 1: Same-name standalone Kueue Pod re-created gated -> must emit EventNew with WorkloadStateNotAdmitted!
	scraper.handlePodWatchEventAt(watch.Added, mkStandalonePod(t0.Add(8*time.Second), true), t0.Add(8*time.Second), false)

	var newStates []WorkloadState
	for _, ev := range readWorkflowEvents(t, scraper) {
		if ev.EventType == EventNew && ev.Payload.ObjectKind == "Pod" && ev.Payload.Name == "solo-worker" {
			newStates = append(newStates, ev.WorkloadState)
		}
	}
	wantNewStates := []WorkloadState{WorkloadStateNotAdmitted, WorkloadStateNotAdmitted}
	if !slices.Equal(newStates, wantNewStates) {
		t.Fatalf("expected both standalone Pod incarnations to start as NotAdmitted, got %v", newStates)
	}
}

func TestStaleWorkflowDeleteDoesNotWipeLiveMaps(t *testing.T) {
	t0 := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)

	t.Run("JobSet and child Job", func(t *testing.T) {
		s := newTestScraper(t, Config{}, nil, nil, nil)
		mkJS := func(uid string) *jobsetv1alpha2.JobSet {
			return testJobSet("ai-lab", "js-1", "lq-main",
				withJSUID(uid),
				withJSAnnotations(map[string]string{"kueue-optimizer.gke.io/true-execution-time-seconds": "42"}),
				withJSSuspend(true),
			)
		}
		mkJob := func(uid string) *batchv1.Job {
			return testJob("ai-lab", "js-1-workers-0", "",
				withJobUID(uid),
				withJobOwner("jobset.x-k8s.io/v1alpha2", "JobSet", "js-1", false),
				withJobSuspend(true),
			)
		}

		// Live incarnation 2 is tracked with active owner/linkage maps.
		s.handleJobSetWatchEventAt(watch.Added, mkJS("js-uid-2"), t0, false)
		s.handleJobWatchEventAt(watch.Added, mkJob("job-uid-2"), t0, false)

		// Delayed watch.Deleted for old incarnation 1 arrives for both JobSet and Job.
		s.handleJobSetWatchEventAt(watch.Deleted, mkJS("js-uid-1"), t0.Add(time.Second), false)
		s.handleJobWatchEventAt(watch.Deleted, mkJob("job-uid-1"), t0.Add(time.Second), false)

		s.mu.Lock()
		_, jsTracked := s.workflowStates["JobSet/ai-lab/js-1"]
		_, jobTracked := s.workflowStates["Job/ai-lab/js-1-workers-0"]
		lq := s.jobSetQueues["ai-lab/js-1"]
		parentJS := s.jobToJobSet["ai-lab/js-1-workers-0"]
		_, hasHints := s.ownerDurationHints["JobSet/ai-lab/js-1"]
		jsUID := s.ownerUIDs["JobSet/ai-lab/js-1"]
		s.mu.Unlock()

		if !jsTracked || !jobTracked {
			t.Fatalf("expected live JobSet/Job workflowStates preserved, got js=%v job=%v", jsTracked, jobTracked)
		}
		if lq != "lq-main" || parentJS != "js-1" || !hasHints || jsUID != "js-uid-2" {
			t.Fatalf("stale watch.Deleted wiped live maps: lq=%q parentJS=%q hasHints=%v jsUID=%q", lq, parentJS, hasHints, jsUID)
		}
	})

	t.Run("Deployment", func(t *testing.T) {
		s := newTestScraper(t, Config{}, nil, nil, nil)
		mkDep := func(uid string) *appsv1.Deployment {
			return testDeployment("ai-lab", "web", "lq-main", 1, withDeployUID(uid), withDeployReady(1, 1))
		}

		s.handleDeploymentWatchEventAt(watch.Added, mkDep("dep-uid-2"), t0)
		s.mu.Lock()
		s.deploymentWlStates["Deployment/ai-lab/web"] = map[string]WorkloadState{"wl-2": WorkloadStateAdmitted}
		s.ownerStates["Deployment/ai-lab/web"] = WorkloadStateAdmitted
		s.ownerToWorkload["Deployment/ai-lab/web"] = "wl-2"
		s.mu.Unlock()

		s.handleDeploymentWatchEventAt(watch.Deleted, mkDep("dep-uid-1"), t0.Add(time.Second))

		s.mu.Lock()
		_, tracked := s.workflowStates["Deployment/ai-lab/web"]
		activeUID := s.activeDeploymentUID["Deployment/ai-lab/web"]
		wlMap := s.deploymentWlStates["Deployment/ai-lab/web"]
		ownerSt := s.ownerStates["Deployment/ai-lab/web"]
		ownerWl := s.ownerToWorkload["Deployment/ai-lab/web"]
		s.mu.Unlock()

		if !tracked || activeUID != "dep-uid-2" || wlMap["wl-2"] != WorkloadStateAdmitted || ownerSt != WorkloadStateAdmitted || ownerWl != "wl-2" {
			t.Fatalf("stale Deployment watch.Deleted wiped live state: tracked=%v activeUID=%q wlMap=%v ownerSt=%q ownerWl=%q",
				tracked, activeUID, wlMap, ownerSt, ownerWl)
		}
	})

	t.Run("LeaderWorkerSet", func(t *testing.T) {
		s := newTestScraper(t, Config{}, nil, nil, nil)
		mkLWS := func(uid string) *leaderworkersetv1.LeaderWorkerSet {
			return testLWS("ai-lab", "lws-1", "lq-main", 1, withLWSUID(uid), withLWSReady(1, 1), func(l *leaderworkersetv1.LeaderWorkerSet) {
				l.Spec.LeaderWorkerTemplate.WorkerTemplate = corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: DefaultPauseImage}}}}
			})
		}

		s.handleLeaderWorkerSetWatchEventAt(watch.Added, mkLWS("lws-uid-2"), t0)
		s.mu.Lock()
		s.lwsWlStates["LeaderWorkerSet/ai-lab/lws-1"] = map[string]WorkloadState{"wl-2": WorkloadStateAdmitted}
		s.ownerStates["LeaderWorkerSet/ai-lab/lws-1"] = WorkloadStateAdmitted
		s.ownerToWorkload["LeaderWorkerSet/ai-lab/lws-1"] = "wl-2"
		s.mu.Unlock()

		s.handleLeaderWorkerSetWatchEventAt(watch.Deleted, mkLWS("lws-uid-1"), t0.Add(time.Second))

		s.mu.Lock()
		_, tracked := s.workflowStates["LeaderWorkerSet/ai-lab/lws-1"]
		activeUID := s.activeLWSUID["LeaderWorkerSet/ai-lab/lws-1"]
		wlMap := s.lwsWlStates["LeaderWorkerSet/ai-lab/lws-1"]
		ownerSt := s.ownerStates["LeaderWorkerSet/ai-lab/lws-1"]
		ownerWl := s.ownerToWorkload["LeaderWorkerSet/ai-lab/lws-1"]
		s.mu.Unlock()

		if !tracked || activeUID != "lws-uid-2" || wlMap["wl-2"] != WorkloadStateAdmitted || ownerSt != WorkloadStateAdmitted || ownerWl != "wl-2" {
			t.Fatalf("stale LWS watch.Deleted wiped live state: tracked=%v activeUID=%q wlMap=%v ownerSt=%q ownerWl=%q",
				tracked, activeUID, wlMap, ownerSt, ownerWl)
		}
	})
}

func TestStandaloneJobAndRayClusterDeleteClearsOwnerStatesAndPreventsRecreatedMisclassification(t *testing.T) {
	t0 := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)

	t.Run("standalone Job deleted before Workload GC does not leak ownerStates or misclassify recreated suspended Job", func(t *testing.T) {
		s := newTestScraper(t, Config{}, nil, nil, nil)
		job1 := testJob("ai-lab", "solo-job", "lq-a", withJobUID("job-uid-1"), withJobCreated(t0), withJobSuspend(false))
		wl1 := testWorkload("ai-lab", "job-solo-job-11111",
			withWlUID("wl-uid-1"), withWlCreated(t0),
			withWlOwner("batch/v1", "Job", "solo-job", true),
			withWlQueue("lq-a"), withWlAdmitted("cq-a", t0.Add(time.Second)),
		)

		s.handleJobWatchEventAt(watch.Added, job1, t0, false)
		s.handleWorkloadWatchEventAt(watch.Added, wl1, t0.Add(time.Second))
		// Normal K8s GC order: Job deleted first, Workload deleted milliseconds later.
		s.handleJobWatchEventAt(watch.Deleted, job1, t0.Add(10*time.Second), false)
		s.handleWorkloadWatchEventAt(watch.Deleted, wl1, t0.Add(11*time.Second))

		oKey := "Job/ai-lab/solo-job"
		s.mu.Lock()
		_, leakedState := s.ownerStates[oKey]
		_, leakedWl := s.ownerToWorkload[oKey]
		s.mu.Unlock()
		if leakedState || leakedWl {
			t.Fatalf("expected ownerStates & ownerToWorkload cleaned for %s, got leakedState=%v leakedWl=%v", oKey, leakedState, leakedWl)
		}

		// Recreated suspended Job with the same name must start as NotAdmitted, not AdmissionInProgress.
		job2 := job1.DeepCopy()
		job2.UID = "job-uid-2"
		job2.CreationTimestamp = metav1.NewTime(t0.Add(20 * time.Second))
		job2.Spec.Suspend = ptr.To(true)
		s.handleJobWatchEventAt(watch.Added, job2, t0.Add(20*time.Second), false)

		evs := readWorkflowEvents(t, s)
		last := evs[len(evs)-1]
		if last.EventType != EventNew || last.WorkloadState != WorkloadStateNotAdmitted {
			t.Fatalf("recreated suspended Job = (%s, %s), want (New, NotAdmitted)", last.EventType, last.WorkloadState)
		}
	})

	t.Run("standalone RayCluster delete and relist workflow deletions clear ownerStates", func(t *testing.T) {
		s := newTestScraper(t, Config{}, nil, nil, nil)
		rc := testRayCluster("ai-lab", "solo-rc", "lq-a", func(r *rayv1.RayCluster) {
			r.UID = "rc-uid-1"
			r.CreationTimestamp = metav1.NewTime(t0)
			r.Spec.Suspend = ptr.To(false)
		})
		wl := testWorkload("ai-lab", "rc-solo-rc-11111",
			withWlUID("wl-rc-1"), withWlCreated(t0),
			withWlOwner(rayv1.GroupVersion.String(), "RayCluster", "solo-rc", true),
			withWlQueue("lq-a"), withWlAdmitted("cq-a", t0.Add(time.Second)),
		)
		s.handleRayClusterWatchEventAt(watch.Added, rc, t0)
		s.handleWorkloadWatchEventAt(watch.Added, wl, t0.Add(time.Second))
		s.handleRayClusterWatchEventAt(watch.Deleted, rc, t0.Add(5*time.Second))
		s.handleWorkloadWatchEventAt(watch.Deleted, wl, t0.Add(6*time.Second))

		s.mu.Lock()
		_, leakedRC := s.ownerStates["RayCluster/ai-lab/solo-rc"]
		s.mu.Unlock()
		if leakedRC {
			t.Fatalf("expected RayCluster ownerStates cleaned on GC delete")
		}

		// Relist deletion of a tracked Job must also clear ownerStates.
		jobRelist := testJob("ai-lab", "relist-job", "lq-a", withJobUID("rj-1"), withJobCreated(t0), withJobSuspend(false))
		s.handleJobWatchEventAt(watch.Added, jobRelist, t0, false)
		s.mu.Lock()
		s.ownerStates["Job/ai-lab/relist-job"] = WorkloadStateAdmitted
		s.mu.Unlock()
		s.reconcileWorkflowDeletionsOnRelist("Job", map[string]bool{}, t0.Add(15*time.Second))
		s.mu.Lock()
		_, leakedRelist := s.ownerStates["Job/ai-lab/relist-job"]
		s.mu.Unlock()
		if leakedRelist {
			t.Fatalf("expected reconcileWorkflowDeletionsOnRelist to clear ownerStates for deleted Job")
		}
	})
}
