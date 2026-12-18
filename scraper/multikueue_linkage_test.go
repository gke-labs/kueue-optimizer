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
	"slices"
	"strings"
	"testing"
	"time"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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
			mgrJS := testJobSet("ai-lab", rawJSName, "ai-lab-lq",
				withJSUID(rawMgrUID),
				withJSCreated(t0),
				withJSManagedBy(KueueMultiKueueControllerName),
				withJSSuspend(true),
				func(js *jobsetv1alpha2.JobSet) {
					js.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec.Containers = []corev1.Container{{Name: "trainer", Image: testSecretImage}}
				},
			)
			mgrScraper.handleJobSetWatchEventAt(watch.Added, mgrJS, t0, false)

			// Management Workload first gets nominated clusters + Pending MultiKueue AdmissionCheck.
			mgrWl := testWorkload("ai-lab", rawWlName,
				withWlUID(rawWlUID),
				withWlCreated(t0),
				withWlOwner("jobset.x-k8s.io/v1alpha2", "JobSet", rawJSName, true, rawMgrUID),
				withWlQueue("ai-lab-lq"),
				withWlNominated("worker-01", "worker-02"),
				withWlAdmission("fleet-cq"),
				withWlCond(kueuev1beta2.WorkloadQuotaReserved, metav1.ConditionTrue, "QuotaReserved", t0.Add(time.Second)),
				func(w *kueuev1beta2.Workload) {
					w.Status.AdmissionChecks = []kueuev1beta2.AdmissionCheckState{{
						Name:               "multikueue-ac",
						State:              kueuev1beta2.CheckStatePending,
						LastTransitionTime: metav1.NewTime(t0.Add(time.Second)),
						Message:            "secret internal failure detail https://10.128.99.42",
					}}
				},
			)
			mgrScraper.handleWorkloadWatchEventAt(watch.Added, mgrWl, t0.Add(time.Second))

			// Management Workload admitted on worker-01 (ClusterName set, NominatedClusterNames cleared, AC Ready).
			// Include sensitive Message & PodSetUpdates directly on the EMITTED Admitted AdmissionChecks
			// so leak checks below are non-vacuous for both hashNames=false and hashNames=true.
			mgrWlAdmit := mgrWl.DeepCopy()
			mgrWlAdmit.Status.ClusterName = ptr.To("worker-01")
			mgrWlAdmit.Status.NominatedClusterNames = nil
			mgrWlAdmit.Status.AdmissionChecks = []kueuev1beta2.AdmissionCheckState{{
				Name:               "multikueue-ac",
				State:              kueuev1beta2.CheckStateReady,
				LastTransitionTime: metav1.NewTime(t0.Add(3 * time.Second)),
				Message:            `The workload was admitted on "worker-01" (secret internal failure detail https://10.128.99.42)`,
				PodSetUpdates: []kueuev1beta2.PodSetUpdate{{
					Name:        "workers",
					Annotations: map[string]string{"corp.internal/token": "leaked-podset-update-token"},
				}},
			}}
			mgrWlAdmit.Status.Conditions = append(mgrWlAdmit.Status.Conditions,
				wlCond(kueuev1beta2.WorkloadAdmitted, metav1.ConditionTrue, "Admitted", t0.Add(3*time.Second)))
			mgrScraper.handleWorkloadWatchEventAt(watch.Modified, mgrWlAdmit, t0.Add(3*time.Second))

			mgrScraper.handleJobSetWatchEventAt(watch.Modified, mgrJS.DeepCopy(), t0.Add(4*time.Second), false)

			mgrWlDone := mgrWlAdmit.DeepCopy()
			mgrWlDone.Status.Conditions = append(mgrWlDone.Status.Conditions,
				wlCond(kueuev1beta2.WorkloadFinished, metav1.ConditionTrue, kueuev1beta2.WorkloadFinishedReasonSucceeded, t0.Add(23*time.Second)))
			mgrScraper.handleWorkloadWatchEventAt(watch.Modified, mgrWlDone, t0.Add(23*time.Second))

			// --- Worker Cluster Sequence ---
			// Step 1: Management cloneForCreate creates remote Workload WITHOUT OwnerReferences first and worker Kueue admits it!
			workerWlInit := testWorkload("ai-lab", rawWlName,
				withWlUID("worker-wl-uid-5555"),
				withWlCreated(t0.Add(2*time.Second)),
				withWlLabels(map[string]string{KueueMultiKueueOriginLabel: "corp-mk"}),
				withWlQueue("ai-lab-lq"),
				withWlAdmitted("worker-cq", t0.Add(3*time.Second)),
			)
			workerScraper.handleWorkloadWatchEventAt(watch.Modified, workerWlInit, t0.Add(3*time.Second))

			// Step 2: Management SyncJob creates remote JobSet with prebuilt-workload-name + multikueue-origin + origin-uid.
			workerJS := testJobSet("ai-lab", rawJSName, "ai-lab-lq",
				withJSUID("worker-js-uid-7777"),
				withJSCreated(t0.Add(3*time.Second)),
				withJSLabels(map[string]string{
					KueueMultiKueueOriginLabel: "corp-mk",
					KueuePrebuiltWorkloadLabel: rawWlName,
				}),
				withJSAnnotations(map[string]string{KueueMultiKueueOriginUIDAnnotation: rawMgrUID}),
				withJSSuspend(false),
				func(js *jobsetv1alpha2.JobSet) {
					js.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec.Containers = []corev1.Container{{Name: "trainer", Image: testSecretImage}}
				},
			)
			workerScraper.handleJobSetWatchEventAt(watch.Added, workerJS, t0.Add(4*time.Second), false)

			// Step 2b: Worker JobSet controller creates child batch/v1 Job with controller-uid labels and job-key.
			rawChildJobUID := "child-job-uid-314159-26535"
			rawJobKey := "jobkey-deadbeef-01234567"
			workerChildJob := testJob("ai-lab", rawJSName+"-workers-0", "",
				withJobUID(rawChildJobUID),
				withJobCreated(t0.Add(4*time.Second)),
				withJobOwner("jobset.x-k8s.io/v1alpha2", "JobSet", rawJSName, true, "worker-js-uid-7777"),
				withJobLabels(map[string]string{
					"jobset.sigs.k8s.io/jobset-name": rawJSName,
					"jobset.sigs.k8s.io/job-key":     rawJobKey,
				}),
				withJobSuspend(false),
				func(j *batchv1.Job) {
					j.Annotations = map[string]string{
						"jobset.sigs.k8s.io/jobset-name": rawJSName,
						"jobset.sigs.k8s.io/job-key":     rawJobKey,
					}
					j.Spec.Selector = &metav1.LabelSelector{
						MatchLabels: map[string]string{
							"batch.kubernetes.io/controller-uid": rawChildJobUID,
							"controller-uid":                     rawChildJobUID,
						},
					}
					j.Spec.Template = corev1.PodTemplateSpec{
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
						Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "trainer", Image: testSecretImage}}},
					}
				},
			)
			workerScraper.handleJobWatchEventAt(watch.Added, workerChildJob, t0.Add(5*time.Second), false)

			// Step 3: Worker Workload adopts OwnerReference & finishes cleanly.
			workerWlDone := workerWlInit.DeepCopy()
			workerWlDone.OwnerReferences = []metav1.OwnerReference{testOwnerRef("jobset.x-k8s.io/v1alpha2", "JobSet", rawJSName, true, "worker-js-uid-7777")}
			workerWlDone.Status.Conditions = append(workerWlDone.Status.Conditions,
				wlCond(kueuev1beta2.WorkloadFinished, metav1.ConditionTrue, kueuev1beta2.WorkloadFinishedReasonSucceeded, t0.Add(22*time.Second)))
			workerScraper.handleWorkloadWatchEventAt(watch.Modified, workerWlDone, t0.Add(22*time.Second))

			mgrScraper.syncLogs()
			workerScraper.syncLogs()

			mgrExecRaw := mustReadFile(t, mgrScraper.cfg.ExecutionTimeFile)
			workerExecRaw := mustReadFile(t, workerScraper.cfg.ExecutionTimeFile)
			mgrWfRaw := mustReadFile(t, mgrScraper.cfg.WorkflowsFile)
			workerWfRaw := mustReadFile(t, workerScraper.cfg.WorkflowsFile)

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
	mgrPod := testPod("ai-lab", "mk-solo-pod", withPodUID("pod-uid-1"), withPodCreated(t0), withPodQueue("lq"), withPodGated())
	s.handlePodWatchEventAt(watch.Added, mgrPod, t0, false)
	podWl := testWorkload("ai-lab", "pod-mk-solo-pod-abc",
		withWlUID("pod-wl-uid-1"), withWlCreated(t0),
		withWlOwner("v1", "Pod", "mk-solo-pod", true),
		withWlQueue("lq"), withWlCluster("worker-01"), withWlAdmitted("cq", t0.Add(time.Second)),
	)
	s.handleWorkloadWatchEventAt(watch.Added, podWl, t0.Add(time.Second))

	// 2. Management PodGroup member Pod resolves state via PodGroup/ns/wlName.
	pgPod := testPod("ai-lab", "pg-member-0",
		withPodUID("pg-pod-uid-0"), withPodCreated(t0),
		withPodLabels(map[string]string{KueueQueueLabel: "lq", KueuePodGroupNameLabel: "pg-wl-1"}),
		withPodGated(),
	)
	s.handlePodWatchEventAt(watch.Added, pgPod, t0, false)
	pgWl := testWorkload("ai-lab", "pg-wl-1",
		withWlUID("pg-wl-uid-1"), withWlCreated(t0),
		withWlOwner("v1", "Pod", "pg-member-0", false),
		withWlQueue("lq"), withWlCluster("worker-01"), withWlAdmitted("cq", t0.Add(2*time.Second)),
	)
	s.handleWorkloadWatchEventAt(watch.Added, pgWl, t0.Add(2*time.Second))

	// 3. Multi-Workload management LeaderWorkerSet emits synthetic Admitted Update with linkage and avoids single-entry clobber.
	lws := testLWS("ai-lab", "mk-lws", "lq", 2, withLWSUID("lws-uid-42"), withLWSCreated(t0), func(l *leaderworkersetv1.LeaderWorkerSet) {
		l.Spec.LeaderWorkerTemplate.WorkerTemplate = corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "w", Image: DefaultPauseImage}}}}
	})
	s.handleLeaderWorkerSetWatchEventAt(watch.Added, lws, t0)
	lwsWl0 := testWorkload("ai-lab", "lws-mk-lws-0",
		withWlUID("lws-wl-0"), withWlCreated(t0),
		withWlOwner("leaderworkerset.x-k8s.io/v1", "LeaderWorkerSet", "mk-lws", true),
		withWlQueue("lq"), withWlCluster("worker-01"), withWlAdmitted("cq", t0.Add(3*time.Second)),
	)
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
	rj := testRayJob("ai-lab", "mk-rayjob", "lq", func(r *rayv1.RayJob) {
		r.CreationTimestamp = metav1.NewTime(t0)
		r.Labels[KueueMultiKueueOriginLabel] = "fleet-mk"
		r.Labels[KueuePrebuiltWorkloadLabel] = "rayjob-mk-rayjob-123"
		r.Annotations = map[string]string{KueueMultiKueueOriginUIDAnnotation: "mgr-rayjob-uid-1"}
		r.Spec.Suspend = true
	})
	ws.handleRayJobWatchEventAt(watch.Added, rj, t0, false)
	rc := testRayCluster("ai-lab", "mk-rayjob-raycluster-xyz", "", func(r *rayv1.RayCluster) {
		r.CreationTimestamp = metav1.NewTime(t0.Add(time.Second))
		r.OwnerReferences = []metav1.OwnerReference{testOwnerRef("ray.io/v1", "RayJob", "mk-rayjob", true)}
	})
	ws.handleRayClusterWatchEventAt(watch.Added, rc, t0.Add(time.Second))

	// Worker Pod carrying prebuilt-workload-name via ANNOTATION (v0.20.4 fallback) and resolving MultiKueueOrigin via ownerMultiKueue fallback!
	rcPod := testPod("ai-lab", "mk-rayjob-head-0",
		withPodUID("rc-pod-uid-0"), withPodCreated(t0.Add(2*time.Second)),
		withPodOwner("ray.io/v1", "RayCluster", "mk-rayjob-raycluster-xyz", true),
		withPodAnnotations(map[string]string{KueuePrebuiltWorkloadLabel: "rayjob-mk-rayjob-123"}),
		withPodRunning("node-0"),
	)
	ws.handlePodWatchEventAt(watch.Added, rcPod, t0.Add(2*time.Second), false)

	s.syncLogs()
	ws.syncLogs()

	mgrWfs := readWorkflowEvents(t, s)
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

	wrkWfs := readWorkflowEvents(t, ws)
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

	wrkInfra := readInfraMaps(t, ws)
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
