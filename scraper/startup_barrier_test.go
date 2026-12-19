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
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kubefake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/utils/ptr"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"
	jobsetfake "sigs.k8s.io/jobset/client-go/clientset/versioned/fake"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	kueuefake "sigs.k8s.io/kueue/client-go/clientset/versioned/fake"
)

func TestRunStartupBarrierLinksKueuePodsAndSeparatesInfraPods(t *testing.T) {
	t0 := time.Date(2026, 11, 20, 10, 0, 0, 0, time.UTC)
	secretJSName := testSecretNamePrefix + "train-js"
	secretJobName := secretJSName + "-worker-0"
	secretWlName := "jobset-" + secretJSName + "-abcde"
	secretJSPodName := secretJobName + "-0-xyz"
	secretPGName := testSecretNamePrefix + "pg-group"
	secretPGPodName := secretPGName + "-0"
	secretDeployName := testSecretNamePrefix + "serving-deploy"
	secretRSName := secretDeployName + "-7f89c"
	secretDeployWl := "deployment-" + secretDeployName + "-11111"
	secretDeployPodName := secretRSName + "-p0"
	unmanagedSysPodName := "fluentbit-ds-node0"
	unmanagedJobName := testSecretNamePrefix + "cron-clean"
	unmanagedJobPodName := unmanagedJobName + "-p0"

	node := testNode("tpu-node-0",
		withNodeLabels(map[string]string{"kubernetes.io/hostname": "tpu-node-0", "corp.io/rack": testSecretValue}),
		withNodePhase(corev1.NodeRunning),
		withNodeResources("google.com/tpu", "8"),
	)

	js := testJobSet("ai-lab", secretJSName, "tpu-lq",
		withJSCreated(t0),
		withJSLabels(map[string]string{KueuePriorityClassLabel: "high-prio"}),
		withJSSuspend(false),
		func(j *jobsetv1alpha2.JobSet) {
			j.Spec.ReplicatedJobs = []jobsetv1alpha2.ReplicatedJob{{
				Name:     "worker",
				Replicas: 1,
				Template: batchv1.JobTemplateSpec{
					Spec: batchv1.JobSpec{
						Parallelism: ptr.To[int32](1),
						Completions: ptr.To[int32](1),
						Template: corev1.PodTemplateSpec{
							ObjectMeta: metav1.ObjectMeta{
								Annotations: map[string]string{KueuePodSetRequiredTopologyAnnot: "corp.io/rack"},
							},
							Spec: corev1.PodSpec{
								Containers: []corev1.Container{{
									Name:      "trainer",
									Image:     testSecretImage,
									Resources: corev1.ResourceRequirements{Requests: testResList("google.com/tpu", "4")},
								}},
							},
						},
					},
				},
			}}
		},
	)
	childJob := testJob("ai-lab", secretJobName, "",
		withJobCreated(t0),
		withJobLabels(map[string]string{"jobset.sigs.k8s.io/jobset-name": secretJSName}),
		withJobOwner("jobset.x-k8s.io/v1alpha2", "JobSet", secretJSName, true),
		withJobSuspend(false),
		func(j *batchv1.Job) { j.Spec.Template.Spec.Containers[0].Image = testSecretImage },
	)
	jsWl := testWorkload("ai-lab", secretWlName,
		withWlCreated(t0),
		withWlOwner("jobset.x-k8s.io/v1alpha2", "JobSet", secretJSName, true),
		withWlQueue("tpu-lq"),
		withWlAdmitted("", t0),
		func(w *kueuev1beta2.Workload) {
			w.Spec.PriorityClassRef = kueuev1beta2.NewWorkloadPriorityClassRef("high-prio")
			w.Spec.Priority = ptr.To[int32](500)
			w.Spec.PodSets = []kueuev1beta2.PodSet{{
				Name:            "worker",
				Count:           1,
				TopologyRequest: &kueuev1beta2.PodSetTopologyRequest{Required: ptr.To("corp.io/rack")},
			}}
			w.Status.Admission = &kueuev1beta2.Admission{
				ClusterQueue: "tpu-cq",
				PodSetAssignments: []kueuev1beta2.PodSetAssignment{{
					Name:          "worker",
					Count:         ptr.To[int32](1),
					Flavors:       map[corev1.ResourceName]kueuev1beta2.ResourceFlavorReference{"google.com/tpu": "tpu-rf"},
					ResourceUsage: corev1.ResourceList{"google.com/tpu": resource.MustParse("4")},
					TopologyAssignment: &kueuev1beta2.TopologyAssignment{
						Levels: []string{"corp.io/rack", "kubernetes.io/hostname"},
						Slices: []kueuev1beta2.TopologyAssignmentSlice{{
							DomainCount: 1,
							ValuesPerLevel: []kueuev1beta2.TopologyAssignmentSliceLevelValues{
								{Universal: ptr.To(testSecretValue)},
								{Universal: ptr.To("tpu-node-0")},
							},
							PodCounts: kueuev1beta2.TopologyAssignmentSlicePodCounts{Universal: ptr.To[int32](1)},
						}},
					},
				}},
			}
		},
	)
	jsPod := testPod("ai-lab", secretJSPodName,
		withPodCreated(t0),
		withPodLabels(map[string]string{
			"batch.kubernetes.io/job-name":          secretJobName,
			"jobset.sigs.k8s.io/replicatedjob-name": "worker",
		}),
		withPodOwner("batch/v1", "Job", secretJobName, true),
		withPodContainer("trainer", testSecretImage, testResList("google.com/tpu", "4")),
		withPodRunning("tpu-node-0"),
	)

	pgWl := testWorkload("ai-lab", secretPGName,
		withWlCreated(t0),
		withWlAnnotations(map[string]string{KueueIsGroupWorkloadAnnotation: "true"}),
		withWlOwner("v1", "Pod", secretPGPodName, false),
		withWlQueue("tpu-lq"),
		withWlPodSets(kueuev1beta2.PodSet{Name: "abcd1234", Count: 1}),
		withWlAdmitted("tpu-cq", t0),
	)
	pgPod := testPod("ai-lab", secretPGPodName,
		withPodCreated(t0),
		withPodLabels(map[string]string{
			KueueQueueLabel:        "tpu-lq",
			KueueManagedLabel:      "true",
			KueuePodGroupNameLabel: secretPGName,
		}),
		withPodAnnotations(map[string]string{
			KueueRoleHashAnnotation: "abcd1234",
			KueueWorkloadAnnot:      secretPGName,
		}),
		withPodContainer("w", testSecretImage, testResList("google.com/tpu", "2")),
		withPodRunning("tpu-node-0"),
	)

	deploy := testDeployment("ai-lab", secretDeployName, "tpu-lq", 1,
		withDeployCreated(t0),
		withDeployTemplateLabels(map[string]string{KueueQueueLabel: "tpu-lq"}),
		withDeployReady(1, 1),
		func(d *appsv1.Deployment) {
			d.Spec.Template.Spec.Containers = []corev1.Container{{Name: "srv", Image: testSecretImage}}
		},
	)
	rs := testReplicaSet("ai-lab", secretRSName, secretDeployName)
	deployWl := testWorkload("ai-lab", secretDeployWl,
		withWlCreated(t0),
		withWlOwner("apps/v1", "Deployment", secretDeployName, true),
		withWlQueue("tpu-lq"),
		withWlPodSets(kueuev1beta2.PodSet{Name: "main", Count: 1}),
		withWlAdmitted("tpu-cq", t0),
	)
	deployPod := testPod("ai-lab", secretDeployPodName,
		withPodCreated(t0),
		withPodOwner("apps/v1", "ReplicaSet", secretRSName, true),
		withPodContainer("srv", testSecretImage, testResList("google.com/tpu", "1")),
		withPodRunning("tpu-node-0"),
	)

	unmanagedSysPod := testPod("kube-system", unmanagedSysPodName,
		withPodOwner("apps/v1", "DaemonSet", "fluentbit", true),
		withPodContainer("agent", testSecretImage, testResList("cpu", "100m")),
		withPodRunning("tpu-node-0"),
	)
	unmanagedJob := testJob("ai-lab", unmanagedJobName, "",
		withJobCreated(t0),
		func(j *batchv1.Job) { j.Spec.Template.Spec.Containers[0].Image = testSecretImage },
	)
	unmanagedJobPod := testPod("ai-lab", unmanagedJobPodName,
		withPodLabels(map[string]string{"job-name": unmanagedJobName}),
		withPodContainer("c", testSecretImage, testResList("google.com/tpu", "1")),
		withPodRunning("tpu-node-0"),
	)

	kubeClient := kubefake.NewSimpleClientset(node, childJob, unmanagedJob, deploy, rs, jsPod, pgPod, deployPod, unmanagedSysPod, unmanagedJobPod)
	kueueClient := kueuefake.NewSimpleClientset(jsWl, pgWl, deployWl)
	jobsetClient := jobsetfake.NewSimpleClientset(js)
	scraper := newTestScraperWithJobSet(t, Config{
		HashNames:       true,
		Interval:        10 * time.Hour,
		ExtraHashLabels: []string{"corp.io/*"},
	}, kubeClient, kueueClient, jobsetClient, nil)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- scraper.Run(ctx)
	}()

	// Wait briefly for the synchronous startup barrier + initial infra scrape to flush, then stop Run().
	waitFor(t, 3*time.Second, "startup infra and exec logs", func() bool {
		return scraper.infraLog.Count() >= 6 && scraper.execTimeLog.Count() >= 3
	})
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run() returned unexpected error: %v", err)
	}

	rawInfra := mustReadFile(t, scraper.cfg.InfraFile)
	rawWf := mustReadFile(t, scraper.cfg.WorkflowsFile)
	rawExec := mustReadFile(t, scraper.cfg.ExecutionTimeFile)

	for name, blob := range map[string]string{
		"infra.json":          string(rawInfra),
		"workflows.json":      string(rawWf),
		"execution-time.json": string(rawExec),
	} {
		for _, secret := range testForbiddenSubstrings {
			if strings.Contains(blob, secret) {
				t.Errorf("%s leaked sensitive substring %q:\n%s", name, secret, blob)
			}
		}
	}

	infraEvents := readJSONLines[map[string]any](t, rawInfra)
	podByHashedName := make(map[string]map[string]any)
	for _, ev := range infraEvents {
		pl := ev["payload"].(map[string]any)
		if pl["kind"] == "Pod" && ev["eventType"] == string(EventNew) {
			podByHashedName[pl["name"].(string)] = pl
		}
	}

	// 1. JobSet TAS pod must be linked to hashed JobSet Workload & JobSet owner with isTAS=true.
	gotJSPod := podByHashedName[scraper.hasher.HashName(secretJSPodName)]
	if gotJSPod == nil {
		t.Fatalf("missing JobSet pod in infra.json")
	}
	if gotJSPod["workloadName"] != scraper.hasher.HashName(secretWlName) ||
		gotJSPod["ownerKind"] != "JobSet" ||
		gotJSPod["ownerName"] != scraper.hasher.HashName(secretJSName) ||
		gotJSPod["podSetName"] != "worker" ||
		gotJSPod["isTAS"] != true {
		t.Errorf("unexpected JobSet pod linkage: %+v", gotJSPod)
	}

	// 2. PodGroup pod must be linked to hashed PodGroup Workload & PodGroup owner with role-hash podSetName.
	gotPGPod := podByHashedName[scraper.hasher.HashName(secretPGPodName)]
	if gotPGPod == nil {
		t.Fatalf("missing PodGroup pod in infra.json")
	}
	if gotPGPod["workloadName"] != scraper.hasher.HashName(secretPGName) ||
		gotPGPod["ownerKind"] != "PodGroup" ||
		gotPGPod["ownerName"] != scraper.hasher.HashName(secretPGName) ||
		gotPGPod["podSetName"] != "abcd1234" {
		t.Errorf("unexpected PodGroup pod linkage: %+v", gotPGPod)
	}

	// 3. Kueue-managed Deployment ReplicaSet pod must resolve through ReplicaSet -> Deployment -> Workload.
	gotDeployPod := podByHashedName[scraper.hasher.HashName(secretDeployPodName)]
	if gotDeployPod == nil {
		t.Fatalf("missing Deployment pod in infra.json")
	}
	if gotDeployPod["workloadName"] != scraper.hasher.HashName(secretDeployWl) ||
		gotDeployPod["ownerKind"] != "Deployment" ||
		gotDeployPod["ownerName"] != scraper.hasher.HashName(secretDeployName) ||
		gotDeployPod["podSetName"] != "main" {
		t.Errorf("unexpected Deployment pod linkage: %+v", gotDeployPod)
	}

	// 4. Non-Kueue unmanaged Job pod in in-scope namespace is recorded per pod without workloadName/ownerName linkage,
	// while out-of-scope DaemonSet sys pod in kube-system is emitted only as a per-node aggregate Pod record.
	if gotSysPerPod := podByHashedName[scraper.hasher.HashName(unmanagedSysPodName)]; gotSysPerPod != nil {
		t.Errorf("expected out-of-scope kube-system pod to be omitted as per-pod record, got %+v", gotSysPerPod)
	}
	gotAgg := podByHashedName["unmanaged-pods-tpu-node-0"]
	if gotAgg == nil {
		t.Fatalf("missing per-node aggregate Pod record for kube-system DaemonSet pod in infra.json")
	}
	if gotAgg["namespace"] != "infra-pods" || gotAgg["placement"] != "tpu-node-0" || gotAgg["aggregatedPodCount"] != float64(1) {
		t.Errorf("unexpected per-node aggregate payload: %+v", gotAgg)
	}
	gotUnmanaged := podByHashedName[scraper.hasher.HashName(unmanagedJobPodName)]
	if gotUnmanaged == nil {
		t.Fatalf("missing unmanaged Job pod in infra.json")
	}
	for _, k := range []string{"workloadName", "ownerKind", "ownerName", "podSetName", "isTAS"} {
		if _, hasKey := gotUnmanaged[k]; hasKey {
			t.Errorf("expected unmanaged Job pod to omit %q, got %+v", k, gotUnmanaged)
		}
	}

	// 5. Admitted execution-time event must carry priorityClassName, priority, and sanitized TAS podSetAssignments.
	execEvents := readJSONLines[ExecutionTimeEvent](t, rawExec)
	var foundJSAdmit *ExecutionTimePayload
	for i := range execEvents {
		if execEvents[i].EventType == ExecutionEventAdmitted &&
			execEvents[i].Payload.WorkloadName == scraper.hasher.HashName(secretWlName) {
			foundJSAdmit = &execEvents[i].Payload
			break
		}
	}
	if foundJSAdmit == nil {
		t.Fatalf("missing Admitted event for JobSet workload in execution-time.json")
	}
	if foundJSAdmit.PriorityClassName != "high-prio" || foundJSAdmit.Priority == nil || *foundJSAdmit.Priority != 500 {
		t.Errorf("expected priorityClassName=high-prio priority=500, got %+v", foundJSAdmit)
	}
	if len(foundJSAdmit.PodSetAssignments) != 1 || foundJSAdmit.PodSetAssignments[0].TopologyAssignment == nil {
		t.Fatalf("expected PodSetAssignments with TopologyAssignment on Admitted event, got %+v", foundJSAdmit.PodSetAssignments)
	}
	ta := foundJSAdmit.PodSetAssignments[0].TopologyAssignment
	wantRackHash := scraper.hasher.HashName(testSecretValue)
	if ta.Slices[0].ValuesPerLevel[0].Universal == nil || *ta.Slices[0].ValuesPerLevel[0].Universal != wantRackHash {
		t.Errorf("expected corp.io/rack topology value to be hashed to %q, got %+v", wantRackHash, ta.Slices[0].ValuesPerLevel[0])
	}
	if ta.Slices[0].ValuesPerLevel[1].Universal == nil || *ta.Slices[0].ValuesPerLevel[1].Universal != "tpu-node-0" {
		t.Errorf("expected kubernetes.io/hostname topology value to remain plain 'tpu-node-0', got %+v", ta.Slices[0].ValuesPerLevel[1])
	}
}

func TestPR28TwoPhaseT0OrderingAndReadyMarker(t *testing.T) {
	t0 := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)

	kubeClient := kubefake.NewSimpleClientset(
		testNS("custom-ns", map[string]string{"team-managed": "yes"}),
		testKueueConfigMap(`
apiVersion: config.kueue.x-k8s.io/v1beta2
kind: Configuration
manageJobsWithoutQueueName: true
managedJobsNamespaceSelector:
  matchLabels:
    team-managed: "yes"
`),
		// Queue-less t0 Job in custom-labeled namespace.
		testJob("custom-ns", "queueless-job", "", withJobCreated(t0.Add(-10*time.Second)), withJobSuspend(false)),
		// Already-ungated t0 standalone Pod without queue label in custom-labeled namespace.
		testPod("custom-ns", "queueless-pod", withPodUID("uid-queueless-pod"), withPodCreated(t0.Add(-10*time.Second)), withPodRunning("node-0")),
	)

	// Worker t0 prebuilt JobSet + Admitted Workload WITHOUT OwnerReferences yet!
	jsClient := jobsetfake.NewSimpleClientset(
		testJobSet("custom-ns", "mk-t0-js", "lq",
			withJSUID("worker-js-uid"),
			withJSCreated(t0.Add(-15*time.Second)),
			withJSLabels(map[string]string{
				KueueMultiKueueOriginLabel: "multikueue",
				KueuePrebuiltWorkloadLabel: "jobset-mk-t0-js-12345",
			}),
			withJSAnnotations(map[string]string{
				KueueMultiKueueOriginUIDAnnotation:                   "mgr-js-uid-9999",
				"kueue-optimizer.gke.io/true-execution-time-seconds": "120",
				"kueue-optimizer.gke.io/missing-duration-multiplier": "2.5",
			}),
			withJSSuspend(false),
		),
	)
	kueueClient := kueuefake.NewSimpleClientset(
		testWorkload("custom-ns", "jobset-mk-t0-js-12345",
			withWlUID("wl-uid-1"),
			withWlCreated(t0.Add(-16*time.Second)),
			withWlLabels(map[string]string{KueueMultiKueueOriginLabel: "multikueue"}),
			withWlQueue("lq"),
			withWlAdmitted("cq", t0.Add(-14*time.Second)),
		),
	)

	outDir := t.TempDir()
	readyPath := filepath.Join(t.TempDir(), "scraper.ready")
	s := newTestScraperWithJobSet(t, Config{
		ClusterName:       "worker-01",
		Interval:          time.Hour,
		Duration:          40 * time.Millisecond,
		InfraFile:         filepath.Join(outDir, "infra.json"),
		WorkflowsFile:     filepath.Join(outDir, "workflows.json"),
		ExecutionTimeFile: filepath.Join(outDir, "execution-time.json"),
		ReadyFile:         readyPath,
	}, kubeClient, kueueClient, jsClient, nil)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := s.Run(ctx); err != nil {
		t.Fatalf("Scraper.Run: %v", err)
	}

	// Verify ready marker written atomically outside OutputDir, and OutputDir has ONLY the 3 trace files.
	readyBytes := mustReadFile(t, readyPath)
	var marker map[string]any
	if err := json.Unmarshal(readyBytes, &marker); err != nil {
		t.Fatalf("invalid ReadyFile JSON: %v (%s)", err, readyBytes)
	}
	if marker["ready"] != true || marker["clusterName"] != "worker-01" || marker["t0"] == "" {
		t.Errorf("unexpected ReadyFile contents: %+v", marker)
	}
	entries, err := os.ReadDir(outDir)
	if err != nil {
		t.Fatalf("ReadDir(outDir): %v", err)
	}
	if len(entries) != 3 {
		t.Errorf("expected exactly 3 files in OutputDir, got %d", len(entries))
	}

	// Verify t0 Admitted Workload event received backfilled owner, prebuiltWorkloadName, originUID, and duration hints!
	execEvs := readExecEvents(t, s)
	if len(execEvs) < 1 {
		t.Fatalf("expected at least 1 t0 Admitted execution event, got 0")
	}
	admit := execEvs[0].Payload
	if admit.OwnerKind != "JobSet" || admit.OwnerName != "mk-t0-js" || admit.PrebuiltWorkloadName != "jobset-mk-t0-js-12345" || admit.MultiKueueOriginUID != "mgr-js-uid-9999" {
		t.Errorf("expected Phase A pre-indexing to populate t0 Admitted linkage, got %+v", admit)
	}
	if admit.TrueDurationSeconds == nil || *admit.TrueDurationSeconds != 120 || admit.MissingDurationMultiplier == nil || *admit.MissingDurationMultiplier != 2.5 {
		t.Errorf("expected Phase A pre-indexing to populate t0 duration hints (120, 2.5), got %+v", admit)
	}

	// Verify custom-label managedJobsNamespaceSelector captured queue-less t0 Job and ungated standalone Pod!
	wfKinds := map[string]bool{}
	for _, ev := range readWorkflowEvents(t, s) {
		wfKinds[ev.Payload.ObjectKind+"/"+ev.Payload.Name] = true
	}
	if !wfKinds["Job/queueless-job"] || !wfKinds["Pod/queueless-pod"] || !wfKinds["JobSet/mk-t0-js"] {
		t.Errorf("expected queueless-job, queueless-pod, and mk-t0-js at t0, got %v", wfKinds)
	}
}
