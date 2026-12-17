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
	"slices"
	"strings"
	"testing"
	"time"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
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

func TestMultiKueueManagementToWorkerWorkloadLinkage(t *testing.T) {
	sharedSalt := []byte("shared-cross-cluster-session-salt")
	for _, hashNames := range []bool{false, true} {
		t.Run(fmt.Sprintf("hashNames=%t", hashNames), func(t *testing.T) {
			t0 := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)

			mgrScraper := newTestScraper(t, Config{
				ClusterName: "management",
				HashNames:   hashNames,
				HashSalt:    sharedSalt,
			}, nil, nil, nil)
			workerScraper := newTestScraper(t, Config{
				ClusterName: "worker-01",
				HashNames:   hashNames,
				HashSalt:    sharedSalt,
			}, nil, nil, nil)

			rawJSName := testSecretNamePrefix + "js"
			rawWlName := "jobset-" + rawJSName + "-abcde"
			rawMgrUID := "mgr-uid-9999-8888"
			rawWlUID := "wl-uid-1111-2222"

			// --- Management Cluster Sequence ---
			mgrJS := &jobsetv1alpha2.JobSet{
				ObjectMeta: metav1.ObjectMeta{
					Name:              rawJSName,
					Namespace:         "ai-lab",
					UID:               k8stypes.UID(rawMgrUID),
					CreationTimestamp: metav1.NewTime(t0),
					Labels: map[string]string{
						KueueQueueLabel: "ai-lab-lq",
					},
				},
				Spec: jobsetv1alpha2.JobSetSpec{
					ManagedBy: ptr.To(KueueMultiKueueControllerName),
					Suspend:   ptr.To(true),
					ReplicatedJobs: []jobsetv1alpha2.ReplicatedJob{
						{
							Name:     "workers",
							Replicas: 1,
							Template: batchv1.JobTemplateSpec{
								Spec: batchv1.JobSpec{
									Template: corev1.PodTemplateSpec{
										Spec: corev1.PodSpec{
											Containers: []corev1.Container{{Name: "trainer", Image: testSecretImage}},
										},
									},
								},
							},
						},
					},
				},
			}
			mgrScraper.handleJobSetWatchEventAt(watch.Added, mgrJS, t0, false)

			// Management Workload first gets nominated clusters + Pending MultiKueue AdmissionCheck.
			mgrWl := &kueuev1beta2.Workload{
				ObjectMeta: metav1.ObjectMeta{
					Name:              rawWlName,
					Namespace:         "ai-lab",
					UID:               k8stypes.UID(rawWlUID),
					CreationTimestamp: metav1.NewTime(t0),
					OwnerReferences: []metav1.OwnerReference{
						{APIVersion: "jobset.x-k8s.io/v1alpha2", Kind: "JobSet", Name: rawJSName, UID: k8stypes.UID(rawMgrUID), Controller: ptr.To(true)},
					},
				},
				Spec: kueuev1beta2.WorkloadSpec{QueueName: "ai-lab-lq"},
				Status: kueuev1beta2.WorkloadStatus{
					NominatedClusterNames: []string{"worker-01", "worker-02"},
					Admission:             &kueuev1beta2.Admission{ClusterQueue: "fleet-cq"},
					AdmissionChecks: []kueuev1beta2.AdmissionCheckState{
						{
							Name:               "multikueue-ac",
							State:              kueuev1beta2.CheckStatePending,
							LastTransitionTime: metav1.NewTime(t0.Add(1 * time.Second)),
							Message:            "secret internal failure detail https://10.128.99.42",
						},
					},
					Conditions: []metav1.Condition{
						{Type: kueuev1beta2.WorkloadQuotaReserved, Status: metav1.ConditionTrue, Reason: "QuotaReserved", LastTransitionTime: metav1.NewTime(t0.Add(1 * time.Second))},
					},
				},
			}
			mgrScraper.handleWorkloadWatchEventAt(watch.Added, mgrWl, t0.Add(1*time.Second))

			// Management Workload admitted on worker-01 (ClusterName set, NominatedClusterNames cleared, AC Ready).
			// Include sensitive Message & PodSetUpdates directly on the EMITTED Admitted AdmissionChecks
			// so leak checks below are non-vacuous for both hashNames=false and hashNames=true.
			mgrWlAdmit := mgrWl.DeepCopy()
			mgrWlAdmit.Status.ClusterName = ptr.To("worker-01")
			mgrWlAdmit.Status.NominatedClusterNames = nil
			mgrWlAdmit.Status.AdmissionChecks = []kueuev1beta2.AdmissionCheckState{
				{
					Name:               "multikueue-ac",
					State:              kueuev1beta2.CheckStateReady,
					LastTransitionTime: metav1.NewTime(t0.Add(3 * time.Second)),
					Message:            `The workload was admitted on "worker-01" (secret internal failure detail https://10.128.99.42)`,
					PodSetUpdates: []kueuev1beta2.PodSetUpdate{
						{
							Name:        "workers",
							Annotations: map[string]string{"corp.internal/token": "leaked-podset-update-token"},
						},
					},
				},
			}
			mgrWlAdmit.Status.Conditions = append(mgrWlAdmit.Status.Conditions, metav1.Condition{
				Type:               kueuev1beta2.WorkloadAdmitted,
				Status:             metav1.ConditionTrue,
				Reason:             "Admitted",
				LastTransitionTime: metav1.NewTime(t0.Add(3 * time.Second)),
			})
			mgrScraper.handleWorkloadWatchEventAt(watch.Modified, mgrWlAdmit, t0.Add(3*time.Second))

			mgrJSSynced := mgrJS.DeepCopy()
			mgrScraper.handleJobSetWatchEventAt(watch.Modified, mgrJSSynced, t0.Add(4*time.Second), false)

			mgrWlDone := mgrWlAdmit.DeepCopy()
			mgrWlDone.Status.Conditions = append(mgrWlDone.Status.Conditions, metav1.Condition{
				Type:               kueuev1beta2.WorkloadFinished,
				Status:             metav1.ConditionTrue,
				Reason:             kueuev1beta2.WorkloadFinishedReasonSucceeded,
				LastTransitionTime: metav1.NewTime(t0.Add(23 * time.Second)),
			})
			mgrScraper.handleWorkloadWatchEventAt(watch.Modified, mgrWlDone, t0.Add(23*time.Second))

			// --- Worker Cluster Sequence ---
			// Step 1: Management cloneForCreate creates remote Workload WITHOUT OwnerReferences first and worker Kueue admits it!
			workerWlInit := &kueuev1beta2.Workload{
				ObjectMeta: metav1.ObjectMeta{
					Name:              rawWlName,
					Namespace:         "ai-lab",
					UID:               "worker-wl-uid-5555",
					CreationTimestamp: metav1.NewTime(t0.Add(2 * time.Second)),
					Labels: map[string]string{
						KueueMultiKueueOriginLabel: "corp-mk",
					},
				},
				Spec: kueuev1beta2.WorkloadSpec{QueueName: "ai-lab-lq"},
				Status: kueuev1beta2.WorkloadStatus{
					Admission: &kueuev1beta2.Admission{ClusterQueue: "worker-cq"},
					Conditions: []metav1.Condition{
						{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0.Add(3 * time.Second))},
					},
				},
			}
			workerScraper.handleWorkloadWatchEventAt(watch.Modified, workerWlInit, t0.Add(3*time.Second))

			// Step 2: Management SyncJob creates remote JobSet with prebuilt-workload-name + multikueue-origin + origin-uid.
			workerJS := &jobsetv1alpha2.JobSet{
				ObjectMeta: metav1.ObjectMeta{
					Name:              rawJSName,
					Namespace:         "ai-lab",
					UID:               "worker-js-uid-7777",
					CreationTimestamp: metav1.NewTime(t0.Add(3 * time.Second)),
					Labels: map[string]string{
						KueueQueueLabel:            "ai-lab-lq",
						KueueMultiKueueOriginLabel: "corp-mk",
						KueuePrebuiltWorkloadLabel: rawWlName,
					},
					Annotations: map[string]string{
						KueueMultiKueueOriginUIDAnnotation: rawMgrUID,
					},
				},
				Spec: jobsetv1alpha2.JobSetSpec{
					Suspend: ptr.To(false),
					ReplicatedJobs: []jobsetv1alpha2.ReplicatedJob{
						{
							Name:     "workers",
							Replicas: 1,
							Template: batchv1.JobTemplateSpec{
								Spec: batchv1.JobSpec{
									Template: corev1.PodTemplateSpec{
										Spec: corev1.PodSpec{
											Containers: []corev1.Container{{Name: "trainer", Image: testSecretImage}},
										},
									},
								},
							},
						},
					},
				},
			}
			workerScraper.handleJobSetWatchEventAt(watch.Added, workerJS, t0.Add(4*time.Second), false)

			// Step 2b: Worker JobSet controller creates child batch/v1 Job with controller-uid labels and job-key.
			rawChildJobUID := "child-job-uid-314159-26535"
			rawJobKey := "jobkey-deadbeef-01234567"
			workerChildJob := &batchv1.Job{
				ObjectMeta: metav1.ObjectMeta{
					Name:              rawJSName + "-workers-0",
					Namespace:         "ai-lab",
					UID:               k8stypes.UID(rawChildJobUID),
					CreationTimestamp: metav1.NewTime(t0.Add(4 * time.Second)),
					OwnerReferences: []metav1.OwnerReference{
						{APIVersion: "jobset.x-k8s.io/v1alpha2", Kind: "JobSet", Name: rawJSName, UID: "worker-js-uid-7777", Controller: ptr.To(true)},
					},
					Labels: map[string]string{
						"jobset.sigs.k8s.io/jobset-name": rawJSName,
						"jobset.sigs.k8s.io/job-key":     rawJobKey,
					},
					Annotations: map[string]string{
						"jobset.sigs.k8s.io/jobset-name": rawJSName,
						"jobset.sigs.k8s.io/job-key":     rawJobKey,
					},
				},
				Spec: batchv1.JobSpec{
					Suspend: ptr.To(false),
					Selector: &metav1.LabelSelector{
						MatchLabels: map[string]string{
							"batch.kubernetes.io/controller-uid": rawChildJobUID,
							"controller-uid":                     rawChildJobUID,
						},
					},
					Template: corev1.PodTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{
							Labels: map[string]string{
								"batch.kubernetes.io/controller-uid": rawChildJobUID,
								"controller-uid":                     rawChildJobUID,
								"batch.kubernetes.io/job-name":       rawJSName + "-workers-0",
								"jobset.sigs.k8s.io/job-key":         rawJobKey,
							},
							Annotations: map[string]string{
								"jobset.sigs.k8s.io/job-key": rawJobKey,
								KueueWorkloadAnnot:           rawWlName,
							},
						},
						Spec: corev1.PodSpec{
							Containers: []corev1.Container{{Name: "trainer", Image: testSecretImage}},
						},
					},
				},
			}
			workerScraper.handleJobWatchEventAt(watch.Added, workerChildJob, t0.Add(5*time.Second), false)

			// Step 3: Worker Workload adopts OwnerReference & finishes cleanly.
			workerWlDone := workerWlInit.DeepCopy()
			workerWlDone.OwnerReferences = []metav1.OwnerReference{
				{APIVersion: "jobset.x-k8s.io/v1alpha2", Kind: "JobSet", Name: rawJSName, UID: "worker-js-uid-7777", Controller: ptr.To(true)},
			}
			workerWlDone.Status.Conditions = append(workerWlDone.Status.Conditions, metav1.Condition{
				Type:               kueuev1beta2.WorkloadFinished,
				Status:             metav1.ConditionTrue,
				Reason:             kueuev1beta2.WorkloadFinishedReasonSucceeded,
				LastTransitionTime: metav1.NewTime(t0.Add(22 * time.Second)),
			})
			workerScraper.handleWorkloadWatchEventAt(watch.Modified, workerWlDone, t0.Add(22*time.Second))

			mgrScraper.syncLogs()
			workerScraper.syncLogs()

			mgrExecRaw, err := os.ReadFile(mgrScraper.cfg.ExecutionTimeFile)
			if err != nil {
				t.Fatalf("read mgr execution-time.json: %v", err)
			}
			workerExecRaw, err := os.ReadFile(workerScraper.cfg.ExecutionTimeFile)
			if err != nil {
				t.Fatalf("read worker execution-time.json: %v", err)
			}
			mgrWfRaw, err := os.ReadFile(mgrScraper.cfg.WorkflowsFile)
			if err != nil {
				t.Fatalf("read mgr workflows.json: %v", err)
			}
			workerWfRaw, err := os.ReadFile(workerScraper.cfg.WorkflowsFile)
			if err != nil {
				t.Fatalf("read worker workflows.json: %v", err)
			}

			mgrExec := readJSONLines[ExecutionTimeEvent](t, mgrExecRaw)
			workerExec := readJSONLines[ExecutionTimeEvent](t, workerExecRaw)
			mgrWfs := readJSONLines[WorkflowEvent](t, mgrWfRaw)
			workerWfs := readJSONLines[WorkflowEvent](t, workerWfRaw)

			if len(mgrExec) != 2 || len(workerExec) != 2 {
				t.Fatalf("expected 2 execution events (Admitted + FullExecution) on both manager (%d) and worker (%d)\nmgr:\n%s\nworker:\n%s", len(mgrExec), len(workerExec), mgrExecRaw, workerExecRaw)
			}
			if mgrExec[0].ClusterName != "management" || workerExec[0].ClusterName != "worker-01" {
				t.Fatalf("clusterName mismatch: mgr=%q worker=%q", mgrExec[0].ClusterName, workerExec[0].ClusterName)
			}

			// Verify ClusterName is envelope-only (not duplicated inside payload JSON).
			for name, raw := range map[string][]byte{"mgrExec": mgrExecRaw, "workerExec": workerExecRaw, "mgrWf": mgrWfRaw, "workerWf": workerWfRaw} {
				for _, line := range readJSONLines[map[string]any](t, raw) {
					if pl, ok := line["payload"].(map[string]any); ok {
						if _, dup := pl["clusterName"]; dup {
							t.Errorf("%s payload must not duplicate envelope clusterName: %+v", name, pl)
						}
					}
				}
			}

			mgrFull := mgrExec[1].Payload
			wrkFull := workerExec[1].Payload
			if mgrFull.AssignedClusterName != "worker-01" {
				t.Errorf("expected manager AssignedClusterName='worker-01', got %q", mgrFull.AssignedClusterName)
			}
			if !slices.Equal(mgrFull.NominatedClusterNames, []string{"worker-01", "worker-02"}) {
				t.Errorf("expected preserved NominatedClusterNames=[worker-01 worker-02], got %v", mgrFull.NominatedClusterNames)
			}
			if len(mgrFull.AdmissionChecks) != 1 || mgrFull.AdmissionChecks[0].Name != "multikueue-ac" || mgrFull.AdmissionChecks[0].State != "Ready" {
				t.Errorf("unexpected manager AdmissionChecks: %+v", mgrFull.AdmissionChecks)
			}
			if wrkFull.MultiKueueOrigin != "corp-mk" {
				t.Errorf("expected worker MultiKueueOrigin='corp-mk', got %q", wrkFull.MultiKueueOrigin)
			}
			if wrkFull.OwnerKind != "JobSet" || wrkFull.OwnerName != mgrFull.OwnerName {
				t.Errorf("expected worker backfilled owner matching manager (%s/%s), got (%s/%s)", mgrFull.OwnerKind, mgrFull.OwnerName, wrkFull.OwnerKind, wrkFull.OwnerName)
			}
			if mgrFull.Namespace != wrkFull.Namespace || mgrFull.WorkloadName != wrkFull.WorkloadName {
				t.Errorf("failed primary cross-cluster Workload join: mgr=(%s/%s) vs worker=(%s/%s)", mgrFull.Namespace, mgrFull.WorkloadName, wrkFull.Namespace, wrkFull.WorkloadName)
			}
			if len(mgrWfs) < 2 || len(workerWfs) < 2 {
				t.Fatalf("expected workflow events on manager (%d) and worker (%d)", len(mgrWfs), len(workerWfs))
			}
			mgrWfLast := mgrWfs[len(mgrWfs)-1].Payload
			wrkWf := workerWfs[0].Payload
			wrkChildJobWf := workerWfs[1].Payload
			if mgrWfLast.AssignedClusterName != "worker-01" || mgrWfLast.ManagedBy != KueueMultiKueueControllerName {
				t.Errorf("expected manager workflow Update with AssignedClusterName='worker-01' & ManagedBy, got %+v", mgrWfLast)
			}
			if wrkWf.PrebuiltWorkloadName != mgrFull.WorkloadName || wrkWf.MultiKueueOrigin != "corp-mk" {
				t.Errorf("worker workflow linkage mismatch: %+v vs manager workload %q", wrkWf, mgrFull.WorkloadName)
			}
			if wrkChildJobWf.ObjectKind != "Job" || wrkChildJobWf.WorkloadName != mgrFull.WorkloadName || wrkChildJobWf.PrebuiltWorkloadName != mgrFull.WorkloadName || wrkChildJobWf.MultiKueueOrigin != "corp-mk" || wrkChildJobWf.MultiKueueOriginUID != mgrWfLast.MultiKueueOriginUID {
				t.Errorf("expected worker child Job to inherit workloadName, prebuiltWorkloadName, multiKueueOrigin, and multiKueueOriginUID: %+v", wrkChildJobWf)
			}
			if wrkWf.MultiKueueOriginUID == "" || wrkWf.MultiKueueOriginUID != mgrWfLast.MultiKueueOriginUID {
				t.Errorf("expected matching MultiKueueOriginUID across worker (%q) and manager (%q)", wrkWf.MultiKueueOriginUID, mgrWfLast.MultiKueueOriginUID)
			}

			// Always-stripped AdmissionCheck free-form Message & PodSetUpdates must never leak in EITHER mode.
			combined := string(mgrExecRaw) + string(workerExecRaw) + string(mgrWfRaw) + string(workerWfRaw)
			for _, alwaysStripped := range []string{
				"10.128.99.42",
				"secret internal failure",
				`The workload was admitted on`,
				"podSetUpdates",
				"leaked-podset-update-token",
				testSecretImage,
			} {
				if strings.Contains(combined, alwaysStripped) {
					t.Errorf("MultiKueue traces (hashNames=%t) leaked always-stripped content %q", hashNames, alwaysStripped)
				}
			}

			if hashNames {
				for _, leak := range []string{rawJSName, rawWlName, rawMgrUID, rawWlUID, rawChildJobUID, rawJobKey} {
					if strings.Contains(combined, leak) {
						t.Errorf("hashed MultiKueue traces leaked %q", leak)
					}
				}
			}
		})
	}
}

func TestPR28ComposableJobMultiKueueAndChildPropagation(t *testing.T) {
	t0 := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)
	s := newTestScraper(t, Config{ClusterName: "management"}, nil, nil, nil)

	// 1. Management standalone Pod keeping kueue.x-k8s.io/admission gate while Workload is Admitted.
	mgrPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "mk-solo-pod",
			Namespace:         "ai-lab",
			UID:               "pod-uid-1",
			CreationTimestamp: metav1.NewTime(t0),
			Labels:            map[string]string{KueueQueueLabel: "lq"},
		},
		Spec: corev1.PodSpec{
			SchedulingGates: []corev1.PodSchedulingGate{{Name: KueueAdmissionGateName}},
			Containers:      []corev1.Container{{Name: "c", Image: "img:1"}},
		},
	}
	s.handlePodWatchEventAt(watch.Added, mgrPod, t0, false)
	podWl := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "pod-mk-solo-pod-abc",
			Namespace:         "ai-lab",
			UID:               "pod-wl-uid-1",
			CreationTimestamp: metav1.NewTime(t0),
			OwnerReferences:   []metav1.OwnerReference{{APIVersion: "v1", Kind: "Pod", Name: "mk-solo-pod", Controller: ptr.To(true)}},
		},
		Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq"},
		Status: kueuev1beta2.WorkloadStatus{
			ClusterName: ptr.To("worker-01"),
			Admission:   &kueuev1beta2.Admission{ClusterQueue: "cq"},
			Conditions:  []metav1.Condition{{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0.Add(time.Second))}},
		},
	}
	s.handleWorkloadWatchEventAt(watch.Added, podWl, t0.Add(time.Second))

	// 2. Management PodGroup member Pod resolves state via PodGroup/ns/wlName.
	pgPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "pg-member-0",
			Namespace:         "ai-lab",
			UID:               "pg-pod-uid-0",
			CreationTimestamp: metav1.NewTime(t0),
			Labels: map[string]string{
				KueueQueueLabel:        "lq",
				KueuePodGroupNameLabel: "pg-wl-1",
			},
		},
		Spec: corev1.PodSpec{
			SchedulingGates: []corev1.PodSchedulingGate{{Name: KueueAdmissionGateName}},
			Containers:      []corev1.Container{{Name: "c", Image: "img:1"}},
		},
	}
	s.handlePodWatchEventAt(watch.Added, pgPod, t0, false)
	pgWl := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "pg-wl-1",
			Namespace:         "ai-lab",
			UID:               "pg-wl-uid-1",
			CreationTimestamp: metav1.NewTime(t0),
			OwnerReferences:   []metav1.OwnerReference{{APIVersion: "v1", Kind: "Pod", Name: "pg-member-0"}},
		},
		Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq"},
		Status: kueuev1beta2.WorkloadStatus{
			ClusterName: ptr.To("worker-01"),
			Admission:   &kueuev1beta2.Admission{ClusterQueue: "cq"},
			Conditions:  []metav1.Condition{{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0.Add(2 * time.Second))}},
		},
	}
	s.handleWorkloadWatchEventAt(watch.Added, pgWl, t0.Add(2*time.Second))

	// 3. Multi-Workload management LeaderWorkerSet emits synthetic Admitted Update with linkage and avoids single-entry clobber.
	lws := &leaderworkersetv1.LeaderWorkerSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "mk-lws",
			Namespace:         "ai-lab",
			UID:               "lws-uid-42",
			CreationTimestamp: metav1.NewTime(t0),
			Labels:            map[string]string{KueueQueueLabel: "lq"},
		},
		Spec: leaderworkersetv1.LeaderWorkerSetSpec{
			Replicas: ptr.To[int32](2),
			LeaderWorkerTemplate: leaderworkersetv1.LeaderWorkerTemplate{
				WorkerTemplate: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "w", Image: "img:1"}}}},
			},
		},
	}
	s.handleLeaderWorkerSetWatchEventAt(watch.Added, lws, t0)
	lwsWl0 := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "lws-mk-lws-0",
			Namespace:         "ai-lab",
			UID:               "lws-wl-0",
			CreationTimestamp: metav1.NewTime(t0),
			OwnerReferences:   []metav1.OwnerReference{{APIVersion: "leaderworkerset.x-k8s.io/v1", Kind: "LeaderWorkerSet", Name: "mk-lws", Controller: ptr.To(true)}},
		},
		Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq"},
		Status: kueuev1beta2.WorkloadStatus{
			ClusterName: ptr.To("worker-01"),
			Admission:   &kueuev1beta2.Admission{ClusterQueue: "cq"},
			Conditions:  []metav1.Condition{{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0.Add(3 * time.Second))}},
		},
	}
	lwsWl1Pending := lwsWl0.DeepCopy()
	lwsWl1Pending.Name = "lws-mk-lws-1"
	lwsWl1Pending.UID = "lws-wl-1"
	lwsWl1Pending.Status = kueuev1beta2.WorkloadStatus{}
	s.handleWorkloadWatchEventAt(watch.Added, lwsWl0, t0.Add(3*time.Second))
	// Pending sibling Workload must NOT clobber ownerStates["LeaderWorkerSet/ai-lab/mk-lws"] back to NotAdmitted!
	s.handleWorkloadWatchEventAt(watch.Added, lwsWl1Pending, t0.Add(4*time.Second))

	s.mu.Lock()
	lwsState := s.ownerStates["LeaderWorkerSet/ai-lab/mk-lws"]
	s.mu.Unlock()
	if lwsState != WorkloadStateAdmitted {
		t.Errorf("expected multi-Workload LWS ownerState to remain Admitted while 1 replica is admitted, got %q", lwsState)
	}

	// 4. Worker-side: RayCluster inherits parent RayJob MultiKueue linkage; ScrapedPodPayload populates MultiKueueOrigin + annotation prebuilt fallback.
	ws := newTestScraper(t, Config{ClusterName: "worker-01"}, nil, nil, nil)
	rj := &rayv1.RayJob{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "mk-rayjob",
			Namespace:         "ai-lab",
			CreationTimestamp: metav1.NewTime(t0),
			Labels: map[string]string{
				KueueQueueLabel:            "lq",
				KueueMultiKueueOriginLabel: "fleet-mk",
				KueuePrebuiltWorkloadLabel: "rayjob-mk-rayjob-123",
			},
			Annotations: map[string]string{
				KueueMultiKueueOriginUIDAnnotation: "mgr-rayjob-uid-1",
			},
		},
		Spec: rayv1.RayJobSpec{
			Suspend: true,
			RayClusterSpec: &rayv1.RayClusterSpec{
				HeadGroupSpec: rayv1.HeadGroupSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "head", Image: "img:1"}}}}},
			},
		},
	}
	ws.handleRayJobWatchEventAt(watch.Added, rj, t0, false)
	rc := &rayv1.RayCluster{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "mk-rayjob-raycluster-xyz",
			Namespace:         "ai-lab",
			CreationTimestamp: metav1.NewTime(t0.Add(time.Second)),
			OwnerReferences:   []metav1.OwnerReference{{APIVersion: "ray.io/v1", Kind: "RayJob", Name: "mk-rayjob", Controller: ptr.To(true)}},
		},
		Spec: rayv1.RayClusterSpec{
			HeadGroupSpec: rayv1.HeadGroupSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "head", Image: "img:1"}}}}},
		},
	}
	ws.handleRayClusterWatchEventAt(watch.Added, rc, t0.Add(time.Second))

	// Worker Pod carrying prebuilt-workload-name via ANNOTATION (v0.20.4 fallback) and resolving MultiKueueOrigin via ownerMultiKueue fallback!
	rcPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "mk-rayjob-head-0",
			Namespace:         "ai-lab",
			UID:               "rc-pod-uid-0",
			CreationTimestamp: metav1.NewTime(t0.Add(2 * time.Second)),
			OwnerReferences:   []metav1.OwnerReference{{APIVersion: "ray.io/v1", Kind: "RayCluster", Name: "mk-rayjob-raycluster-xyz", Controller: ptr.To(true)}},
			Annotations:       map[string]string{KueuePrebuiltWorkloadLabel: "rayjob-mk-rayjob-123"},
		},
		Spec: corev1.PodSpec{
			NodeName:   "node-0",
			Containers: []corev1.Container{{Name: "head", Image: "img:1"}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	ws.handlePodWatchEventAt(watch.Added, rcPod, t0.Add(2*time.Second), false)

	s.syncLogs()
	ws.syncLogs()

	mgrWfs := readJSONLines[WorkflowEvent](t, mustReadFile(t, s.cfg.WorkflowsFile))
	sawPodAdmit, sawPGAdmit, sawLWSAdmit := false, false, false
	for _, ev := range mgrWfs {
		if ev.Payload.ObjectKind == "Pod" && ev.Payload.Name == "mk-solo-pod" && ev.WorkloadState == WorkloadStateAdmitted && ev.Payload.AssignedClusterName == "worker-01" {
			sawPodAdmit = true
		}
		if ev.Payload.ObjectKind == "Pod" && ev.Payload.Name == "pg-member-0" && ev.WorkloadState == WorkloadStateAdmitted {
			sawPGAdmit = true
		}
		if ev.Payload.ObjectKind == "LeaderWorkerSet" && ev.Payload.Name == "mk-lws" && ev.WorkloadState == WorkloadStateAdmitted && ev.Payload.AssignedClusterName == "worker-01" && ev.Payload.MultiKueueOriginUID == "lws-uid-42" {
			sawLWSAdmit = true
		}
	}
	if !sawPodAdmit || !sawPGAdmit || !sawLWSAdmit {
		t.Errorf("expected synthetic Admitted workflow updates for Pod=%v, PodGroup=%v, LWS=%v", sawPodAdmit, sawPGAdmit, sawLWSAdmit)
	}

	wrkWfs := readJSONLines[WorkflowEvent](t, mustReadFile(t, ws.cfg.WorkflowsFile))
	sawChildRC := false
	for _, ev := range wrkWfs {
		if ev.Payload.ObjectKind == "RayCluster" && ev.Payload.Name == "mk-rayjob-raycluster-xyz" {
			if ev.Payload.WorkloadName == "rayjob-mk-rayjob-123" && ev.Payload.PrebuiltWorkloadName == "rayjob-mk-rayjob-123" && ev.Payload.MultiKueueOrigin == "fleet-mk" && ev.Payload.MultiKueueOriginUID == "mgr-rayjob-uid-1" {
				sawChildRC = true
			}
		}
	}
	if !sawChildRC {
		t.Errorf("expected child RayCluster to inherit RayJob MultiKueue metadata, got %+v", wrkWfs)
	}

	wrkInfra := readJSONLines[map[string]any](t, mustReadFile(t, ws.cfg.InfraFile))
	sawPodOrigin := false
	for _, ev := range wrkInfra {
		pl, _ := ev["payload"].(map[string]any)
		if pl["kind"] == "Pod" && pl["name"] == "mk-rayjob-head-0" {
			if pl["workloadName"] == "rayjob-mk-rayjob-123" && pl["multiKueueOrigin"] == "fleet-mk" {
				sawPodOrigin = true
			}
		}
	}
	if !sawPodOrigin {
		t.Errorf("expected worker Pod ScrapedPodPayload to populate workloadName (annotation fallback) and multiKueueOrigin (ownerMultiKueue fallback), got %+v", wrkInfra)
	}
}
