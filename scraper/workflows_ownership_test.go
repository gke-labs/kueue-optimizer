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
	"os"
	"slices"
	"testing"
	"time"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"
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
		var gates []corev1.PodSchedulingGate
		if gated {
			gates = []corev1.PodSchedulingGate{{Name: KueueAdmissionGateName}}
		}
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "solo-worker",
				Namespace:         "ai-lab",
				CreationTimestamp: metav1.NewTime(ts),
				Labels: map[string]string{
					KueueQueueLabel:   "lq-main",
					KueueManagedLabel: "true",
				},
			},
			Spec: corev1.PodSpec{
				SchedulingGates: gates,
				Containers:      []corev1.Container{{Name: "c", Image: "pause:3.9"}},
			},
			Status: corev1.PodStatus{Phase: corev1.PodPending},
		}
	}

	wlInc0 := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "pod-solo-worker-inc0",
			Namespace:         "ai-lab",
			CreationTimestamp: metav1.NewTime(t0),
			OwnerReferences: []metav1.OwnerReference{
				{APIVersion: "v1", Kind: "Pod", Name: "solo-worker"},
			},
		},
		Spec: kueuev1beta2.WorkloadSpec{
			QueueName: "lq-main",
			PodSets:   []kueuev1beta2.PodSet{{Name: "main", Count: 1}},
		},
		Status: kueuev1beta2.WorkloadStatus{
			Admission: &kueuev1beta2.Admission{ClusterQueue: "cq-main"},
			Conditions: []metav1.Condition{
				{
					Type:               kueuev1beta2.WorkloadAdmitted,
					Status:             metav1.ConditionTrue,
					Reason:             "Admitted",
					LastTransitionTime: metav1.NewTime(t0.Add(time.Second)),
				},
			},
		},
	}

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

	rawWf, err := os.ReadFile(scraper.cfg.WorkflowsFile)
	if err != nil {
		t.Fatalf("read workflows.json: %v", err)
	}
	wfEvents := readJSONLines[WorkflowEvent](t, rawWf)
	var newStates []WorkloadState
	for _, ev := range wfEvents {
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
			return &jobsetv1alpha2.JobSet{
				ObjectMeta: metav1.ObjectMeta{
					Name:        "js-1",
					Namespace:   "ai-lab",
					UID:         k8stypes.UID(uid),
					Labels:      map[string]string{KueueQueueLabel: "lq-main"},
					Annotations: map[string]string{"kueue-optimizer.gke.io/true-execution-time-seconds": "42"},
				},
				Spec: jobsetv1alpha2.JobSetSpec{
					Suspend: ptr.To(true),
					ReplicatedJobs: []jobsetv1alpha2.ReplicatedJob{{
						Name: "workers",
						Template: batchv1.JobTemplateSpec{
							Spec: batchv1.JobSpec{
								Template: corev1.PodTemplateSpec{
									Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "img"}}},
								},
							},
						},
					}},
				},
			}
		}
		mkJob := func(uid string) *batchv1.Job {
			return &batchv1.Job{
				ObjectMeta: metav1.ObjectMeta{
					Name:            "js-1-workers-0",
					Namespace:       "ai-lab",
					UID:             k8stypes.UID(uid),
					OwnerReferences: []metav1.OwnerReference{{APIVersion: "jobset.x-k8s.io/v1alpha2", Kind: "JobSet", Name: "js-1"}},
				},
				Spec: batchv1.JobSpec{
					Suspend: ptr.To(true),
					Template: corev1.PodTemplateSpec{
						Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "img"}}},
					},
				},
			}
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
			return &appsv1.Deployment{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "web",
					Namespace: "ai-lab",
					UID:       k8stypes.UID(uid),
					Labels:    map[string]string{KueueQueueLabel: "lq-main"},
				},
				Spec: appsv1.DeploymentSpec{
					Replicas: ptr.To[int32](1),
					Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web"}},
					Template: corev1.PodTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "web"}},
						Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "img"}}},
					},
				},
				Status: appsv1.DeploymentStatus{Replicas: 1, ReadyReplicas: 1},
			}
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
			return &leaderworkersetv1.LeaderWorkerSet{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "lws-1",
					Namespace: "ai-lab",
					UID:       k8stypes.UID(uid),
					Labels:    map[string]string{KueueQueueLabel: "lq-main"},
				},
				Spec: leaderworkersetv1.LeaderWorkerSetSpec{
					Replicas: ptr.To[int32](1),
					LeaderWorkerTemplate: leaderworkersetv1.LeaderWorkerTemplate{
						WorkerTemplate: corev1.PodTemplateSpec{
							Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "img"}}},
						},
					},
				},
				Status: leaderworkersetv1.LeaderWorkerSetStatus{Replicas: 1, ReadyReplicas: 1},
			}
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
		job1 := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "solo-job",
				Namespace:         "ai-lab",
				UID:               "job-uid-1",
				CreationTimestamp: metav1.NewTime(t0),
				Labels:            map[string]string{KueueQueueLabel: "lq-a"},
			},
			Spec: batchv1.JobSpec{
				Suspend:  ptr.To(false),
				Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: DefaultPauseImage}}}},
			},
		}
		wl1 := &kueuev1beta2.Workload{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "job-solo-job-11111",
				Namespace:         "ai-lab",
				UID:               "wl-uid-1",
				CreationTimestamp: metav1.NewTime(t0),
				OwnerReferences:   []metav1.OwnerReference{{APIVersion: "batch/v1", Kind: "Job", Name: "solo-job", Controller: ptr.To(true)}},
			},
			Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-a"},
			Status: kueuev1beta2.WorkloadStatus{
				Admission: &kueuev1beta2.Admission{ClusterQueue: "cq-a"},
				Conditions: []metav1.Condition{
					{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0.Add(time.Second))},
				},
			},
		}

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

		evs := readJSONLines[WorkflowEvent](t, mustReadFile(t, s.cfg.WorkflowsFile))
		last := evs[len(evs)-1]
		if last.EventType != EventNew || last.WorkloadState != WorkloadStateNotAdmitted {
			t.Fatalf("recreated suspended Job = (%s, %s), want (New, NotAdmitted)", last.EventType, last.WorkloadState)
		}
	})

	t.Run("standalone RayCluster delete and relist workflow deletions clear ownerStates", func(t *testing.T) {
		s := newTestScraper(t, Config{}, nil, nil, nil)
		rc := &rayv1.RayCluster{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "solo-rc",
				Namespace:         "ai-lab",
				UID:               "rc-uid-1",
				CreationTimestamp: metav1.NewTime(t0),
				Labels:            map[string]string{KueueQueueLabel: "lq-a"},
			},
			Spec: rayv1.RayClusterSpec{Suspend: ptr.To(false)},
		}
		wl := &kueuev1beta2.Workload{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "rc-solo-rc-11111",
				Namespace:         "ai-lab",
				UID:               "wl-rc-1",
				CreationTimestamp: metav1.NewTime(t0),
				OwnerReferences:   []metav1.OwnerReference{{APIVersion: rayv1.GroupVersion.String(), Kind: "RayCluster", Name: "solo-rc", Controller: ptr.To(true)}},
			},
			Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-a"},
			Status: kueuev1beta2.WorkloadStatus{
				Admission: &kueuev1beta2.Admission{ClusterQueue: "cq-a"},
				Conditions: []metav1.Condition{
					{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0.Add(time.Second))},
				},
			},
		}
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
		jobRelist := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{Name: "relist-job", Namespace: "ai-lab", UID: "rj-1", CreationTimestamp: metav1.NewTime(t0), Labels: map[string]string{KueueQueueLabel: "lq-a"}},
			Spec:       batchv1.JobSpec{Suspend: ptr.To(false), Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: DefaultPauseImage}}}}},
		}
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
