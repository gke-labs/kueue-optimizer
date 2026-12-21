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
	"encoding/json"
	"maps"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	nodev1 "k8s.io/api/node/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/utils/ptr"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	leaderworkersetv1 "sigs.k8s.io/lws/api/leaderworkerset/v1"
)

func TestSensitiveDataHardeningL1ToL8(t *testing.T) {
	hasher := NewSensitiveDataHasher(nil, nil)
	noop := NewNoopHasher()

	// L1, L2, L8: WorkingDir, Ports, container names, targetContainerName, SecurityContext localhost profiles & WindowsOptions.
	secretProfile := "profiles/canary-seccomp.json"
	secretAppArmor := "canary-apparmor-profile"
	secretGMSA := "canary-gmsa-cred"
	spec := &corev1.PodSpec{
		SecurityContext: &corev1.PodSecurityContext{
			RunAsNonRoot:    ptr.To(true),
			SeccompProfile:  &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeLocalhost, LocalhostProfile: &secretProfile},
			AppArmorProfile: &corev1.AppArmorProfile{Type: corev1.AppArmorProfileTypeLocalhost, LocalhostProfile: &secretAppArmor},
			WindowsOptions:  &corev1.WindowsSecurityContextOptions{GMSACredentialSpecName: &secretGMSA, RunAsUserName: ptr.To("CORP\\alice")},
		},
		Containers: []corev1.Container{
			{
				Name:       "canary-ctr-inference",
				Image:      testSecretImage,
				WorkingDir: "/home/alice/secret-model",
				Ports:      []corev1.ContainerPort{{Name: "canary-grpc", ContainerPort: 8080}},
				SecurityContext: &corev1.SecurityContext{
					SeccompProfile:  &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeLocalhost, LocalhostProfile: &secretProfile},
					AppArmorProfile: &corev1.AppArmorProfile{Type: corev1.AppArmorProfileTypeRuntimeDefault},
					WindowsOptions:  &corev1.WindowsSecurityContextOptions{GMSACredentialSpec: &secretGMSA},
				},
			},
		},
		InitContainers: []corev1.Container{
			{
				Name:       "canary-init-loader",
				Image:      testSecretImage,
				WorkingDir: "/opt/secret-init",
				Ports:      []corev1.ContainerPort{{Name: "init-port", ContainerPort: 9090}},
			},
		},
		EphemeralContainers: []corev1.EphemeralContainer{
			{
				EphemeralContainerCommon: corev1.EphemeralContainerCommon{
					Name:       "canary-debug-ctr",
					Image:      testSecretImage,
					WorkingDir: "/tmp/secret-debug",
					Ports:      []corev1.ContainerPort{{Name: "debug-port", ContainerPort: 7070}},
				},
				TargetContainerName: "canary-ctr-inference",
			},
		},
	}

	noopSpec := spec.DeepCopy()
	SanitizePodSpec(noopSpec, DefaultPauseImage, noop)
	if noopSpec.Containers[0].WorkingDir != "" || noopSpec.InitContainers[0].WorkingDir != "" || noopSpec.EphemeralContainers[0].WorkingDir != "" {
		t.Errorf("expected WorkingDir to always be stripped even under NoopHasher")
	}
	if len(noopSpec.Containers[0].Ports) != 0 || len(noopSpec.InitContainers[0].Ports) != 0 || len(noopSpec.EphemeralContainers[0].Ports) != 0 {
		t.Errorf("expected container Ports to always be stripped even under NoopHasher")
	}
	if noopSpec.Containers[0].Name != "canary-ctr-inference" {
		t.Errorf("expected NoopHasher to keep container name plain, got %q", noopSpec.Containers[0].Name)
	}

	SanitizePodSpec(spec, DefaultPauseImage, hasher)
	if spec.Containers[0].Name != hasher.HashName("canary-ctr-inference") {
		t.Errorf("expected container name to be hashed, got %q", spec.Containers[0].Name)
	}
	if spec.InitContainers[0].Name != hasher.HashName("canary-init-loader") {
		t.Errorf("expected initContainer name to be hashed, got %q", spec.InitContainers[0].Name)
	}
	if spec.EphemeralContainers[0].Name != hasher.HashName("canary-debug-ctr") ||
		spec.EphemeralContainers[0].TargetContainerName != hasher.HashName("canary-ctr-inference") {
		t.Errorf("expected ephemeralContainer name and targetContainerName to be hashed, got %q -> %q",
			spec.EphemeralContainers[0].Name, spec.EphemeralContainers[0].TargetContainerName)
	}
	if spec.SecurityContext.SeccompProfile != nil || spec.SecurityContext.AppArmorProfile != nil || spec.SecurityContext.WindowsOptions != nil {
		t.Errorf("expected Pod localhost SeccompProfile/AppArmorProfile and WindowsOptions to be stripped, got %+v", spec.SecurityContext)
	}
	if spec.SecurityContext.RunAsNonRoot == nil || !*spec.SecurityContext.RunAsNonRoot {
		t.Errorf("expected non-sensitive RunAsNonRoot to be preserved")
	}
	if spec.Containers[0].SecurityContext.SeccompProfile != nil || spec.Containers[0].SecurityContext.WindowsOptions != nil {
		t.Errorf("expected container localhost SeccompProfile and WindowsOptions to be stripped, got %+v", spec.Containers[0].SecurityContext)
	}
	if spec.Containers[0].SecurityContext.AppArmorProfile == nil || spec.Containers[0].SecurityContext.AppArmorProfile.Type != corev1.AppArmorProfileTypeRuntimeDefault {
		t.Errorf("expected non-localhost RuntimeDefault AppArmorProfile to be preserved, got %+v", spec.Containers[0].SecurityContext.AppArmorProfile)
	}

	// L3: Denied annotations (created-by, seccomp/apparmor prefixes) + hashed kueue.x-k8s.io/podset-group-name.
	filteredAnn := FilterAnnotations(map[string]string{
		"kubernetes.io/created-by":                              `{"kind":"CronJob","name":"canary-cron"}`,
		"seccomp.security.alpha.kubernetes.io/pod":              "localhost/canary-seccomp",
		"container.seccomp.security.alpha.kubernetes.io/my-ctr": "localhost/canary-ctr-seccomp",
		"container.apparmor.security.beta.kubernetes.io/my-ctr": "localhost/canary-apparmor",
		KueuePodSetGroupNameAnnot:                               "canary-ps-group",
		"jobset.sigs.k8s.io/replicatedjob-name":                 "canary-rj-trainer",
		"kueue-optimizer.gke.io/pod-execution-time-seconds":     "10",
	}, hasher)
	for _, k := range []string{
		"kubernetes.io/created-by",
		"seccomp.security.alpha.kubernetes.io/pod",
		"container.seccomp.security.alpha.kubernetes.io/my-ctr",
		"container.apparmor.security.beta.kubernetes.io/my-ctr",
	} {
		if _, exists := filteredAnn[k]; exists {
			t.Errorf("expected annotation %q to be stripped, got %q", k, filteredAnn[k])
		}
	}
	if filteredAnn[KueuePodSetGroupNameAnnot] != hasher.HashName("canary-ps-group") {
		t.Errorf("expected podset-group-name annotation to be hashed, got %q", filteredAnn[KueuePodSetGroupNameAnnot])
	}
	if filteredAnn["jobset.sigs.k8s.io/replicatedjob-name"] != hasher.HashPodSetName("canary-rj-trainer") {
		t.Errorf("expected replicatedjob-name annotation to use HashPodSetName, got %q", filteredAnn["jobset.sigs.k8s.io/replicatedjob-name"])
	}

	// L4: Consistent short PodSet hashing across JobSet spec, RayCluster workerGroupSpecs, PodSetAssignments, and ScrapedPodPayload.
	wantTrainerPS := hasher.HashPodSetName("canary-rj-trainer")
	wantEvalPS := hasher.HashPodSetName("canary-rj-eval")
	if len(wantTrainerPS) != 10 || !strings.HasPrefix(wantTrainerPS, "r-") {
		t.Fatalf("expected 10-char r-<8hex> PodSet hash, got %q", wantTrainerPS)
	}
	for _, fixed := range []string{"main", "head", "leader", "worker", "submitter", "default"} {
		if got := hasher.HashPodSetName(fixed); got != fixed {
			t.Errorf("expected fixed PodSet %q to remain plain, got %q", fixed, got)
		}
	}
	// User-chosen 8-char hex JobSet/Ray PodSet names must NOT bypass HashPodSetName;
	// 8-char hex exemption applies strictly to PodGroup role-hashes.
	if got := hasher.HashPodSetName("deadbeef"); got == "deadbeef" || !strings.HasPrefix(got, "r-") {
		t.Errorf("expected 8-char hex user PodSet name 'deadbeef' to be hashed, got %q", got)
	}
	pgPSAs := SanitizePodSetAssignmentsForPodGroup([]kueuev1beta2.PodSetAssignment{{Name: "a1b2c3d4"}}, true, hasher)
	if string(pgPSAs[0].Name) != "a1b2c3d4" {
		t.Errorf("expected PodGroup 8-char hex role-hash to stay plain, got %q", pgPSAs[0].Name)
	}
	nonPGPSAs := SanitizePodSetAssignmentsForPodGroup([]kueuev1beta2.PodSetAssignment{{Name: "deadbeef"}}, false, hasher)
	if string(nonPGPSAs[0].Name) != hasher.HashPodSetName("deadbeef") {
		t.Errorf("expected non-PodGroup 8-char hex PodSet name to be hashed, got %q", nonPGPSAs[0].Name)
	}
	pgPodPayload := BuildScrapedPodPayloadWithLinkage(
		&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "pg-p0", Namespace: "ai-lab"}},
		time.Now(), nil,
		PodWorkloadLinkage{RawWorkloadName: "wl-pg", OwnerKind: "PodGroup", RawOwnerName: "pg-0", PodSetName: "a1b2c3d4"},
		hasher,
	)
	if pgPodPayload.PodSetName != "a1b2c3d4" {
		t.Errorf("expected PodGroup ScrapedPodPayload role-hash to stay plain, got %q", pgPodPayload.PodSetName)
	}

	js := &jobsetv1alpha2.JobSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "canary-js-name",
			Namespace: "ai-lab",
			UID:       "11111111-2222-3333-4444-555555555555",
			OwnerReferences: []metav1.OwnerReference{
				{APIVersion: "v1", Kind: "Job", Name: "canary-owner", UID: "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"},
			},
		},
		Spec: jobsetv1alpha2.JobSetSpec{
			Coordinator:   &jobsetv1alpha2.Coordinator{ReplicatedJob: "canary-rj-trainer", JobIndex: 0, PodIndex: 0},
			SuccessPolicy: &jobsetv1alpha2.SuccessPolicy{Operator: jobsetv1alpha2.OperatorAll, TargetReplicatedJobs: []string{"canary-rj-trainer"}},
			FailurePolicy: &jobsetv1alpha2.FailurePolicy{
				MaxRestarts: 1,
				Rules: []jobsetv1alpha2.FailurePolicyRule{
					{
						Name:                        "CanaryFailureRule",
						Action:                      jobsetv1alpha2.RestartJob,
						OnJobFailureMessagePatterns: []string{".*canary-secret-err.*"},
						TargetReplicatedJobs:        []string{"canary-rj-eval"},
					},
				},
			},
			ReplicatedJobs: []jobsetv1alpha2.ReplicatedJob{
				{
					Name:      "canary-rj-trainer",
					GroupName: "canary-group",
					Replicas:  1,
					Template: batchv1.JobTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{
							Labels: map[string]string{
								"jobset.sigs.k8s.io/replicatedjob-name": "canary-rj-trainer",
								"jobset.sigs.k8s.io/group-name":         "canary-group",
								"kueue.x-k8s.io/podset":                 "canary-rj-trainer",
							},
						},
						Spec: batchv1.JobSpec{
							Template: corev1.PodTemplateSpec{
								Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "trainer", Image: "img:1"}}},
							},
						},
					},
				},
				{
					Name:      "canary-rj-eval",
					GroupName: "default",
					Replicas:  1,
					DependsOn: []jobsetv1alpha2.DependsOn{{Name: "canary-rj-trainer", Status: jobsetv1alpha2.DependencyReady}},
					Template: batchv1.JobTemplateSpec{
						Spec: batchv1.JobSpec{
							Template: corev1.PodTemplateSpec{
								Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "eval", Image: "img:1"}}},
							},
						},
					},
				},
			},
		},
	}
	jsMap := SanitizeJobSet(js, DefaultPauseImage, hasher)
	jsBytes, err := json.Marshal(jsMap)
	if err != nil {
		t.Fatalf("marshal sanitized JobSet: %v", err)
	}
	jsJSON := string(jsBytes)
	for _, leak := range []string{
		"canary-rj-trainer", "canary-rj-eval", "canary-group", "CanaryFailureRule", "canary-secret-err",
		"11111111-2222-3333-4444-555555555555", "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
	} {
		if strings.Contains(jsJSON, leak) {
			t.Errorf("SanitizeJobSet leaked %q in %s", leak, jsJSON)
		}
	}
	// Verify FailurePolicyRule.Name matches JobSet regex ^[A-Za-z]([A-Za-z0-9_,:]*[A-Za-z0-9_])?$ (no hyphens).
	wantRuleName := strings.ReplaceAll(hasher.HashName("CanaryFailureRule"), "-", "_")
	if !strings.Contains(jsJSON, `"`+wantRuleName+`"`) {
		t.Errorf("expected hyphen-free hashed FailurePolicyRule.Name %q in %s", wantRuleName, jsJSON)
	}
	if !strings.Contains(jsJSON, `"`+wantTrainerPS+`"`) || !strings.Contains(jsJSON, `"`+wantEvalPS+`"`) {
		t.Errorf("expected hashed ReplicatedJob names %q and %q in %s", wantTrainerPS, wantEvalPS, jsJSON)
	}
	if !strings.Contains(jsJSON, `"groupName":"default"`) {
		t.Errorf("expected default ReplicatedJob.GroupName to remain 'default' in %s", jsJSON)
	}
	if strings.Contains(jsJSON, `"coordinator"`) {
		t.Errorf("expected JobSet.spec.coordinator to be cleared under --hash-names (avoids >63-byte coordinator label error), got %s", jsJSON)
	}

	// Verify PodSetAssignments and ScrapedPodPayload match JobSet's hashed ReplicatedJob name.
	psas := SanitizePodSetAssignments([]kueuev1beta2.PodSetAssignment{
		{Name: "canary-rj-trainer"},
		{Name: "main"},
	}, hasher)
	if string(psas[0].Name) != wantTrainerPS || string(psas[1].Name) != "main" {
		t.Errorf("unexpected sanitized PodSetAssignment names: %q, %q", psas[0].Name, psas[1].Name)
	}
	podPayload := BuildScrapedPodPayloadWithLinkage(
		&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p1", Namespace: "ai-lab"}},
		time.Now(), nil,
		PodWorkloadLinkage{RawWorkloadName: "wl1", OwnerKind: "JobSet", RawOwnerName: "canary-js-name", PodSetName: "canary-rj-trainer"},
		hasher,
	)
	if podPayload.PodSetName != wantTrainerPS {
		t.Errorf("expected ScrapedPodPayload.PodSetName %q, got %q", wantTrainerPS, podPayload.PodSetName)
	}

	// Verify RayCluster workerGroupSpecs[].groupName and ray.io/group label stay consistent.
	wantRayGroup := hasher.HashPodSetName("canary-gpu-workers")
	rc := &rayv1.RayCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "canary-rc", Namespace: "ai-lab"},
		Spec: rayv1.RayClusterSpec{
			WorkerGroupSpecs: []rayv1.WorkerGroupSpec{
				{
					GroupName: "canary-gpu-workers",
					Labels:    map[string]string{"ray.io/group": "canary-gpu-workers"},
					Template:  corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "ray-worker", Image: "img:1"}}}},
				},
			},
		},
	}
	rcBytes, _ := json.Marshal(SanitizeRayCluster(rc, DefaultPauseImage, hasher))
	if strings.Contains(string(rcBytes), "canary-gpu-workers") || !strings.Contains(string(rcBytes), wantRayGroup) {
		t.Errorf("expected RayCluster groupName and ray.io/group label to hash to %q, got %s", wantRayGroup, string(rcBytes))
	}

	// L6: Node.Status.Conditions[].Message and ExecutionTimePayload.Message are fully redacted
	// under --hash-names, and scrub embedded URLs/IPv4s/tokens while preserving diagnostic text
	// under NoopHasher.
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-0", UID: "99999999-8888-7777-6666-555555555555"},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{
				{Type: corev1.NodeReady, Status: corev1.ConditionTrue, Reason: "KubeletReady", Message: "kubelet on secret-host-10.1.2.3 https://internal.corp/api Bearer tok_abc123 is ready"},
			},
		},
	}
	nodeHashedBytes, _ := json.Marshal(SanitizeNode(node, hasher))
	if strings.Contains(string(nodeHashedBytes), "secret-host") || strings.Contains(string(nodeHashedBytes), "10.1.2.3") || strings.Contains(string(nodeHashedBytes), "99999999-8888-7777-6666-555555555555") {
		t.Errorf("expected SanitizeNode with hasher to redact condition message and UID, got %s", string(nodeHashedBytes))
	}
	if !strings.Contains(string(nodeHashedBytes), "KubeletReady") {
		t.Errorf("expected SanitizeNode with hasher to preserve condition Reason, got %s", string(nodeHashedBytes))
	}
	nodePlainBytes, _ := json.Marshal(SanitizeNode(node, noop))
	if !strings.Contains(string(nodePlainBytes), "kubelet on secret-host-") || !strings.Contains(string(nodePlainBytes), "is ready") {
		t.Errorf("expected SanitizeNode with NoopHasher to preserve non-secret condition text, got %s", string(nodePlainBytes))
	}
	for _, leak := range []string{"10.1.2.3", "https://internal.corp/api", "tok_abc123"} {
		if strings.Contains(string(nodePlainBytes), leak) {
			t.Errorf("expected SanitizeNode with NoopHasher to scrub %q from condition message, got %s", leak, string(nodePlainBytes))
		}
	}

	// Verify ExecutionTimePayload.Message is redacted when HashNames=true and preserved when HashNames=false.
	t0 := time.Date(2026, 11, 25, 10, 0, 0, 0, time.UTC)
	runWL := func(hashNames bool) []ExecutionTimeEvent {
		s := newTestScraper(t, Config{HashNames: hashNames}, nil, nil, nil)
		wl := &kueuev1beta2.Workload{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "wl-msg-test",
				Namespace:         "ai-lab",
				CreationTimestamp: metav1.NewTime(t0),
				OwnerReferences:   []metav1.OwnerReference{{APIVersion: "batch/v1", Kind: "Job", Name: "job-msg", Controller: ptr.To(true)}},
			},
			Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq"},
			Status: kueuev1beta2.WorkloadStatus{
				Admission: &kueuev1beta2.Admission{ClusterQueue: "cq"},
				Conditions: []metav1.Condition{
					{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", Message: "admitted secret-uid-1", LastTransitionTime: metav1.NewTime(t0.Add(time.Second))},
				},
			},
		}
		s.handleWorkloadWatchEvent(watch.Added, wl)
		wl2 := wl.DeepCopy()
		wl2.Status.Conditions = []metav1.Condition{
			{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionFalse, Reason: "NoReservation", LastTransitionTime: metav1.NewTime(t0.Add(5 * time.Second))},
			{Type: kueuev1beta2.WorkloadPreempted, Status: metav1.ConditionTrue, Reason: kueuev1beta2.InClusterQueueReason, Message: "Preempted to accommodate UID: secret-uid-2", LastTransitionTime: metav1.NewTime(t0.Add(5 * time.Second))},
		}
		s.handleWorkloadWatchEvent(watch.Modified, wl2)
		raw, err := os.ReadFile(s.cfg.ExecutionTimeFile)
		if err != nil {
			t.Fatalf("read execution-time.json: %v", err)
		}
		return readJSONLines[ExecutionTimeEvent](t, raw)
	}
	hashedEvs := runWL(true)
	if len(hashedEvs) != 2 {
		t.Fatalf("expected 2 hashed events, got %d", len(hashedEvs))
	}
	for i, ev := range hashedEvs {
		if ev.Payload.Message != "" {
			t.Errorf("hashed event[%d] expected redacted Message, got %q", i, ev.Payload.Message)
		}
		if ev.Payload.Reason == "" {
			t.Errorf("hashed event[%d] expected Reason preserved", i)
		}
	}
	plainEvs := runWL(false)
	if len(plainEvs) != 2 || plainEvs[1].Payload.Message == "" {
		t.Errorf("expected plain events to preserve Message, got %+v", plainEvs)
	}
}

func TestSanitizationHardeningAnnotationsAndSelectors(t *testing.T) {
	hasher := NewSensitiveDataHasher([]string{"corp.io/*"}, []byte("pr28-unit-test-hash-salt-abcdef12"))
	noop := NewNoopHasher()

	deniedLabels := map[string]string{
		"cloud.google.com/gke-cluster-name": "internal-gke-cluster-1",
		"cloud.google.com/project":          "secret-gcp-project",
		"project.cloud.google.com/id":       "secret-project-id",
		"topology.gke.io/cluster":           "secret-gke-topo",
		"iam.gke.io/node-service-account":   "sa-secret@proj.iam",
		"topology.kubernetes.io/zone":       "us-central1-a",
	}

	// 1. Cloud/cluster labels stripped across ALL non-MultiKueue infra CRs, selectors, and workflows.
	infraObjs := map[string]map[string]any{
		"Namespace": SanitizeNamespace(&corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{Name: "ai-lab", Labels: maps.Clone(deniedLabels)},
			Spec:       corev1.NamespaceSpec{Finalizers: []corev1.FinalizerName{"kubernetes"}},
		}, hasher),
		"ClusterQueue": SanitizeClusterQueue(&kueuev1beta2.ClusterQueue{
			ObjectMeta: metav1.ObjectMeta{Name: "cq-1", Labels: maps.Clone(deniedLabels)},
			Spec: kueuev1beta2.ClusterQueueSpec{
				NamespaceSelector: &metav1.LabelSelector{
					MatchLabels: map[string]string{
						"cloud.google.com/gke-cluster-name": "internal-gke-cluster-1",
						"env":                               "prod",
					},
					MatchExpressions: []metav1.LabelSelectorRequirement{
						{Key: "topology.gke.io/cluster", Operator: metav1.LabelSelectorOpIn, Values: []string{"secret-gke-topo"}},
						{Key: "env", Operator: metav1.LabelSelectorOpIn, Values: []string{"prod"}},
					},
				},
			},
		}, hasher),
		"Cohort": SanitizeCohort(&kueuev1beta2.Cohort{
			ObjectMeta: metav1.ObjectMeta{Name: "cohort-1", Labels: maps.Clone(deniedLabels)},
		}, hasher),
		"LocalQueue": SanitizeLocalQueue(&kueuev1beta2.LocalQueue{
			ObjectMeta: metav1.ObjectMeta{Name: "lq-1", Namespace: "ai-lab", Labels: maps.Clone(deniedLabels)},
		}, hasher),
		"ResourceFlavor": SanitizeResourceFlavor(&kueuev1beta2.ResourceFlavor{
			ObjectMeta: metav1.ObjectMeta{Name: "rf-1", Labels: maps.Clone(deniedLabels)},
			Spec:       kueuev1beta2.ResourceFlavorSpec{NodeLabels: maps.Clone(deniedLabels)},
		}, hasher),
		"Topology": SanitizeTopology(&kueuev1beta2.Topology{
			ObjectMeta: metav1.ObjectMeta{Name: "topo-1", Labels: maps.Clone(deniedLabels)},
		}, hasher),
		"WorkloadPriorityClass": SanitizeWorkloadPriorityClass(&kueuev1beta2.WorkloadPriorityClass{
			ObjectMeta: metav1.ObjectMeta{Name: "wpc-1", Labels: maps.Clone(deniedLabels)},
		}, hasher),
		"RuntimeClass": SanitizeRuntimeClass(&nodev1.RuntimeClass{
			ObjectMeta: metav1.ObjectMeta{Name: "rc-1", Labels: maps.Clone(deniedLabels)},
		}, hasher),
		"PriorityClass": SanitizePriorityClass(&schedulingv1.PriorityClass{
			ObjectMeta: metav1.ObjectMeta{Name: "pc-1", Labels: maps.Clone(deniedLabels)},
		}, hasher),
	}
	for kind, m := range infraObjs {
		raw, err := json.Marshal(m)
		if err != nil {
			t.Fatalf("json.Marshal(%s): %v", kind, err)
		}
		s := string(raw)
		for _, leak := range []string{"internal-gke-cluster-1", "secret-gcp-project", "secret-project-id", "secret-gke-topo", "sa-secret@proj.iam", "cloud.google.com/gke-cluster-name", "cloud.google.com/project"} {
			if strings.Contains(s, leak) {
				t.Errorf("%s leaked denied cloud label %q: %s", kind, leak, s)
			}
		}
		if !strings.Contains(s, "us-central1-a") {
			t.Errorf("%s unexpectedly dropped topology.kubernetes.io/zone: %s", kind, s)
		}
	}
	if nsSpec, ok := infraObjs["Namespace"]["spec"].(map[string]any); ok {
		if fin, hasFin := nsSpec["finalizers"]; hasFin && fin != nil {
			t.Errorf("expected Namespace.spec.finalizers to be cleared, got %+v", fin)
		}
	}

	// 2. SanitizePodSetAssignmentsForPodGroup strips denied cloud topology levels and preserves len(valuesPerLevel)==len(levels).
	psas := SanitizePodSetAssignmentsForPodGroup([]kueuev1beta2.PodSetAssignment{
		{
			Name: "workers",
			TopologyAssignment: &kueuev1beta2.TopologyAssignment{
				Levels: []string{"topology.gke.io/cluster", "cloud.google.com/gke-nodepool", "kubernetes.io/hostname"},
				Slices: []kueuev1beta2.TopologyAssignmentSlice{
					{
						DomainCount: 1,
						ValuesPerLevel: []kueuev1beta2.TopologyAssignmentSliceLevelValues{
							{Universal: ptr.To("secret-gke-topo")},
							{Universal: ptr.To("gpu-pool")},
							{Universal: ptr.To("node-0")},
						},
						PodCounts: kueuev1beta2.TopologyAssignmentSlicePodCounts{Universal: ptr.To[int32](1)},
					},
				},
			},
		},
		{
			Name: "only-denied",
			TopologyAssignment: &kueuev1beta2.TopologyAssignment{
				Levels: []string{"cloud.google.com/gke-cluster-name"},
				Slices: []kueuev1beta2.TopologyAssignmentSlice{
					{
						DomainCount: 1,
						ValuesPerLevel: []kueuev1beta2.TopologyAssignmentSliceLevelValues{
							{Universal: ptr.To("secret-only-cluster")},
						},
						PodCounts: kueuev1beta2.TopologyAssignmentSlicePodCounts{Universal: ptr.To[int32](1)},
					},
				},
			},
		},
	}, false, hasher)
	if ta := psas[0].TopologyAssignment; ta == nil || !slices.Equal(ta.Levels, []string{"cloud.google.com/gke-nodepool", "kubernetes.io/hostname"}) || len(ta.Slices[0].ValuesPerLevel) != 2 {
		t.Fatalf("unexpected filtered TopologyAssignment: %+v", ta)
	}
	if psas[1].TopologyAssignment != nil {
		t.Errorf("expected all-denied TopologyAssignment to become nil, got %+v", psas[1].TopologyAssignment)
	}

	// 3. RayCluster strips workersToDelete, collectorOptions.resources.claims, and HeadService.spec.loadBalancerClass.
	lbClass := "corp.io/internal-ilb"
	rc := &rayv1.RayCluster{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "ray-1",
			Namespace: "ai-lab",
			Annotations: map[string]string{
				"kueue-optimizer.gke.io/long-running-pod": "true",
			},
		},
		Spec: rayv1.RayClusterSpec{
			HeadGroupSpec: rayv1.HeadGroupSpec{
				HeadService: &corev1.Service{
					Spec: corev1.ServiceSpec{
						LoadBalancerClass: &lbClass,
					},
				},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{
						Annotations: map[string]string{"kueue-optimizer.gke.io/long-running-pod": "true"},
					},
					Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "head", Image: testSecretImage}}},
				},
			},
			WorkerGroupSpecs: []rayv1.WorkerGroupSpec{
				{
					GroupName: "gpu-workers",
					ScaleStrategy: rayv1.ScaleStrategy{
						WorkersToDelete: []string{"secret-worker-pod-0", "secret-worker-pod-1"},
					},
					Template: corev1.PodTemplateSpec{
						Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "worker", Image: testSecretImage}}},
					},
				},
			},
			HistoryServerOptions: &rayv1.HistoryServerOptions{
				CollectorOptions: &rayv1.CollectorOptions{
					Image: ptr.To(testSecretImage),
					Resources: &corev1.ResourceRequirements{
						Claims: []corev1.ResourceClaim{{Name: "secret-dra-claim"}},
					},
				},
			},
		},
	}
	rcBytes, err := json.Marshal(SanitizeRayCluster(rc, DefaultPauseImage, hasher))
	if err != nil {
		t.Fatalf("json.Marshal(SanitizeRayCluster): %v", err)
	}
	for _, leak := range []string{"secret-worker-pod-0", "secret-dra-claim", "corp.io/internal-ilb", "long-running-pod"} {
		if strings.Contains(string(rcBytes), leak) {
			t.Errorf("SanitizeRayCluster leaked %q: %s", leak, rcBytes)
		}
	}

	// 4. KueueJobUIDLabel & LWS group-key/subgroup-key annotations hashed under --hash-names.
	lws := &leaderworkersetv1.LeaderWorkerSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "lws-secret",
			Namespace: "ai-lab",
			Annotations: map[string]string{
				KueueJobUIDLabel:                                     "raw-job-uid-1234",
				"leaderworkerset.sigs.k8s.io/group-key":              "raw-group-key-1234",
				"leaderworkerset.sigs.k8s.io/subgroup-key":           "raw-subgroup-key-1234",
				"leaderworkerset.sigs.k8s.io/group-restart-counts":   `{"lws-secret-0":2}`,
				"leaderworkerset.sigs.k8s.io/group-recreate-pending": "true",
				"kueue-optimizer.gke.io/long-running-pod":            "true",
			},
		},
		Spec: leaderworkersetv1.LeaderWorkerSetSpec{
			LeaderWorkerTemplate: leaderworkersetv1.LeaderWorkerTemplate{
				WorkerTemplate: corev1.PodTemplateSpec{
					Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "w", Image: testSecretImage}}},
				},
			},
		},
	}
	lwsBytes, err := json.Marshal(SanitizeLeaderWorkerSet(lws, DefaultPauseImage, hasher))
	if err != nil {
		t.Fatalf("json.Marshal(SanitizeLeaderWorkerSet): %v", err)
	}
	lwsJSON := string(lwsBytes)
	for _, leak := range []string{"raw-job-uid-1234", "raw-group-key-1234", "raw-subgroup-key-1234", "group-restart-counts", "group-recreate-pending", "long-running-pod"} {
		if strings.Contains(lwsJSON, leak) {
			t.Errorf("SanitizeLeaderWorkerSet leaked %q: %s", leak, lwsJSON)
		}
	}
	for _, wantHash := range []string{hasher.HashName("raw-job-uid-1234"), hasher.HashName("raw-group-key-1234"), hasher.HashName("raw-subgroup-key-1234")} {
		if !strings.Contains(lwsJSON, wantHash) {
			t.Errorf("SanitizeLeaderWorkerSet missing expected hash %q: %s", wantHash, lwsJSON)
		}
	}

	// 5. ComputePodTemplateRevisionHash delegates to ANY custom SensitiveDataHasher (never unsalted SHA-256).
	tmpl := &corev1.PodTemplateSpec{
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: "img:v1"}}},
	}
	hPlain := ComputePodTemplateRevisionHash(tmpl, noop)
	hCustom1 := ComputePodTemplateRevisionHash(tmpl, customTestHasher{prefix: "salt-A"})
	hCustom2 := ComputePodTemplateRevisionHash(tmpl, customTestHasher{prefix: "salt-B"})
	if !strings.HasPrefix(hCustom1, "th-") || hCustom1 == hPlain || hCustom1 == hCustom2 {
		t.Errorf("expected custom SensitiveDataHasher template hash to be salted and distinct: plain=%q c1=%q c2=%q", hPlain, hCustom1, hCustom2)
	}

	// 6. Nil guards on all 7 workflow sanitizers + BuildScrapedPodPayloadWithLinkage + nil hasher.
	if SanitizeJob(nil, DefaultPauseImage, nil) != nil ||
		SanitizeJobSet(nil, DefaultPauseImage, nil) != nil ||
		SanitizeLeaderWorkerSet(nil, DefaultPauseImage, nil) != nil ||
		SanitizeDeployment(nil, DefaultPauseImage, nil) != nil ||
		SanitizeRayJob(nil, DefaultPauseImage, nil) != nil ||
		SanitizeRayCluster(nil, DefaultPauseImage, nil) != nil ||
		SanitizeStandaloneKueuePod(nil, DefaultPauseImage, nil) != nil {
		t.Errorf("expected nil workflow input to return nil map without panic")
	}
	emptyPodPl := BuildScrapedPodPayloadWithLinkage(nil, time.Now(), nil, PodWorkloadLinkage{}, nil)
	if emptyPodPl.Name != "" {
		t.Errorf("expected empty ScrapedPodPayload for nil pod, got %+v", emptyPodPl)
	}

	// 7. long-running-pod preserved on Deployment, stripped on non-Deployment workflows & standalone Pod;
	//    Kueue admission-injected template fields stripped on JobSet/Job templates (Review 2 item 6).
	dep := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "svc-dep",
			Namespace:   "ai-lab",
			Annotations: map[string]string{"kueue-optimizer.gke.io/long-running-pod": "true"},
		},
		Spec: appsv1.DeploymentSpec{
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Annotations: map[string]string{
						"kueue-optimizer.gke.io/long-running-pod":   "true",
						"kueue-optimizer.gke.io/t0-completion-hold": "true",
					},
				},
				Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "srv", Image: testSecretImage}}},
			},
		},
	}
	depBytes, _ := json.Marshal(SanitizeDeployment(dep, DefaultPauseImage, noop))
	if !strings.Contains(string(depBytes), "kueue-optimizer.gke.io/long-running-pod") {
		t.Errorf("expected Deployment to preserve kueue-optimizer.gke.io/long-running-pod: %s", depBytes)
	}
	if strings.Contains(string(depBytes), "t0-completion-hold") {
		t.Errorf("expected Deployment to strip chamber hold annotation: %s", depBytes)
	}

	jsT0 := &jobsetv1alpha2.JobSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "t0-js",
			Namespace: "ai-lab",
			Annotations: map[string]string{
				"kueue-optimizer.gke.io/t0-completion-hold":         "true",
				"kueue-optimizer.gke.io/t0-bootstrap-hold":          "true",
				"kueue-optimizer.gke.io/long-running-pod":           "true",
				"kueue-optimizer.gke.io/original-name":              "secret-orig-name",
				"kueue-optimizer.gke.io/original-namespace":         "secret-orig-ns",
				"kueue-optimizer.gke.io/pod-execution-time-seconds": "42",
			},
		},
		Spec: jobsetv1alpha2.JobSetSpec{
			ReplicatedJobs: []jobsetv1alpha2.ReplicatedJob{
				{
					Name:     "workers",
					Replicas: 1,
					Template: batchv1.JobTemplateSpec{
						Spec: batchv1.JobSpec{
							Template: corev1.PodTemplateSpec{
								ObjectMeta: metav1.ObjectMeta{
									Labels: map[string]string{
										"kueue.x-k8s.io/workload":           "stale-wl-name",
										"kueue.x-k8s.io/cluster-queue-name": "stale-cq",
										"kueue.x-k8s.io/local-queue-name":   "stale-lq",
										"kueue.x-k8s.io/podset":             "workers",
									},
									Annotations: map[string]string{
										"kueue.x-k8s.io/workload":                           "stale-wl-name",
										"kueue-optimizer.gke.io/long-running-pod":           "true",
										"kueue-optimizer.gke.io/pod-execution-time-seconds": "42",
									},
								},
								Spec: corev1.PodSpec{
									SchedulingGates: []corev1.PodSchedulingGate{
										{Name: "kueue.x-k8s.io/topology"},
										{Name: "kueue.x-k8s.io/admission"},
									},
									Containers: []corev1.Container{{Name: "trainer", Image: testSecretImage}},
								},
							},
						},
					},
				},
			},
		},
	}
	jsBytes, err := json.Marshal(SanitizeJobSet(jsT0, DefaultPauseImage, noop))
	if err != nil {
		t.Fatalf("json.Marshal(SanitizeJobSet): %v", err)
	}
	jsJSON := string(jsBytes)
	for _, stripped := range []string{
		"t0-completion-hold", "t0-bootstrap-hold", "long-running-pod",
		"secret-orig-name", "secret-orig-ns",
		"stale-wl-name", "stale-cq", "stale-lq",
		"kueue.x-k8s.io/topology", "kueue.x-k8s.io/podset",
	} {
		if strings.Contains(jsJSON, stripped) {
			t.Errorf("SanitizeJobSet leaked %q: %s", stripped, jsJSON)
		}
	}
	if !strings.Contains(jsJSON, `"kueue-optimizer.gke.io/pod-execution-time-seconds":"42"`) || !strings.Contains(jsJSON, "kueue.x-k8s.io/admission") {
		t.Errorf("SanitizeJobSet dropped expected execution-time annotation or admission gate: %s", jsJSON)
	}
}
