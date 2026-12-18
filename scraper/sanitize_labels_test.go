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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
)

func TestShouldKeepAnnotation(t *testing.T) {
	tests := []struct {
		key  string
		want bool
	}{
		// Allowed official domains and subdomains.
		{key: "kubernetes.io/psp", want: true},
		{key: "batch.kubernetes.io/job-tracking", want: true},
		{key: "cluster-autoscaler.kubernetes.io/safe-to-evict", want: true},
		{key: "k8s.io/custom", want: true},
		{key: "jobset.sigs.k8s.io/jobset-name", want: true},
		{key: "kueue.x-k8s.io/queue-name", want: true},
		{key: "alpha.jobset.x-k8s.io/exclusive-topology", want: true},
		{key: "leaderworkerset.x-k8s.io/exclusive-topology", want: true},
		{key: "kwok.x-k8s.io/node", want: true},
		{key: "kueue-optimizer.gke.io/pod-execution-time-seconds", want: true},
		{key: "sub.kueue-optimizer.gke.io/metric", want: true},
		{key: "KUEUE.X-K8S.IO/Queue-Name", want: true},

		// Explicitly denied sensitive Kubernetes annotations.
		{key: corev1.LastAppliedConfigAnnotation, want: false},
		{key: "Kubectl.Kubernetes.io/Last-Applied-Configuration", want: false},
		{key: "kubectl.kubernetes.io/default-container", want: false},
		{key: "kubectl.kubernetes.io/default-logs-container", want: false},
		{key: "kubernetes.io/change-cause", want: false},
		{key: "kubernetes.io/created-by", want: false},
		{key: "kubernetes.io/description", want: false},
		{key: "kubernetes.io/service-account.name", want: false},
		{key: "kubernetes.io/service-account.uid", want: false},
		{key: "pod.alpha.kubernetes.io/init-containers", want: false},
		{key: "pod.beta.kubernetes.io/init-containers", want: false},
		{key: "pod.alpha.kubernetes.io/init-container-statuses", want: false},
		{key: "pod.beta.kubernetes.io/init-container-statuses", want: false},
		{key: "csi.volume.kubernetes.io/nodeid", want: false},
		{key: "alpha.kubernetes.io/provided-node-ip", want: false},
		{key: "seccomp.security.alpha.kubernetes.io/pod", want: false},
		{key: "container.seccomp.security.alpha.kubernetes.io/secret-ctr", want: false},
		{key: "apparmor.security.beta.kubernetes.io/pod", want: false},
		{key: "container.apparmor.security.beta.kubernetes.io/secret-ctr", want: false},
		{key: "kueue.x-k8s.io/multikueue-origin-uid", want: false},
		{key: "kueue.x-k8s.io/podset-topology-spreading", want: false},
		{key: "leaderworkerset.sigs.k8s.io/group-restart-counts", want: false},
		{key: "leaderworkerset.sigs.k8s.io/group-recreate-pending", want: false},
		{key: "kueue-optimizer.gke.io/t0-completion-hold", want: false},
		{key: "kueue-optimizer.gke.io/t0-released", want: false},
		{key: "kueue-optimizer.gke.io/t0-bootstrap-hold", want: false},
		{key: "kueue-optimizer.gke.io/testrunner", want: false},
		{key: "kueue-optimizer.gke.io/preempted-t0-resubmit", want: false},
		{key: "kueue-optimizer.gke.io/original-name", want: false},
		{key: "kueue-optimizer.gke.io/original-namespace", want: false},
		{key: "kueue-optimizer.gke.io/original-owner-name", want: false},
		{key: "kueue-optimizer.gke.io/original-owner-kind", want: false},
		{key: "cluster.x-k8s.io/cluster-name", want: false},
		{key: "infrastructure.cluster.x-k8s.io/cluster-id", want: false},
		{key: "multicluster.x-k8s.io/cluster-profile", want: false},
		{key: "scheduler.alpha.kubernetes.io/node-selector", want: false},
		{key: "provreq.kueue.x-k8s.io/ValidUntilSeconds", want: false},
		{key: "provreq.kueue.x-k8s.io/reservation-name", want: false},

		// Custom/third-party domains that contain "k8s", "kubernetes", "x-k8s", or "kueue-optimizer" as substrings.
		{key: "k8s.client-domain.com/owner", want: false},
		{key: "kubernetes.client-domain.com/owner", want: false},
		{key: "x-k8s.client-domain.com/owner", want: false},
		{key: "kueue-optimizer.client-domain.com/owner", want: false},
		{key: "client-domain.com/k8s-owner", want: false},
		{key: "client-domain.com/kubernetes-secret", want: false},
		{key: "client-domain.com/kueue-optimizer", want: false},
		{key: "fake-k8s.io/owner", want: false},
		{key: "notkubernetes.io/owner", want: false},
		{key: "myx-k8s.io/owner", want: false},
		{key: "not-kueue-optimizer.gke.io/owner", want: false},
		{key: "k8s.io.client-domain.com/owner", want: false},
		{key: "kubernetes.io.client-domain.com/owner", want: false},

		// Unprefixed and malformed annotation keys.
		{key: "k8s-owner", want: false},
		{key: "kubernetes-admin", want: false},
		{key: "kueue-optimizer", want: false},
		{key: "kubernetes.io/", want: false},
		{key: "/kubernetes.io", want: false},
		{key: ".kubernetes.io/foo", want: false},
		{key: "kubernetes.io/nested/slash", want: false},
		{key: "", want: false},
	}

	for _, tc := range tests {
		if got := ShouldKeepAnnotation(tc.key); got != tc.want {
			t.Errorf("ShouldKeepAnnotation(%q) = %v, want %v", tc.key, got, tc.want)
		}
	}
}

func TestNodeLabelSanitization(t *testing.T) {
	savedLabels := map[string]string{
		"instance":                            "gpu",
		"role":                                "worker",
		"type":                                "kwok",
		"kubernetes.io/hostname":              "kwok-node-0",
		"kubernetes.io/arch":                  "amd64",
		"node.kubernetes.io/instance-type":    "a2-highgpu-8g",
		"topology.kubernetes.io/zone":         "us-central1-a",
		"cloud.google.com/gke-accelerator":    "nvidia-tesla-a100",
		"cloud.google.com/gke-nodepool":       "gpu-pool",
		"cloud.google.com/gke-topology-block": "block-1",
	}
	omittedNodeLabels := []string{
		"cloud.google.com/gke-cluster-name",
		"CLOUD.GOOGLE.COM/GKE-BOOT-DISK",
		"cloud.google.com/project",
		"project.cloud.google.com/id",
		"iam.gke.io/node-service-account",
		"topology.gke.io/cluster",
		"alpha.eksctl.io/cluster-name",
		"alpha.eksctl.io/instance-id",
		"eks.amazonaws.com/nodegroup-image",
		"kubernetes.azure.com/cluster",
		"kubernetes.azure.com/subscription-id",
	}

	input := make(map[string]string, len(savedLabels)+len(omittedNodeLabels))
	for k, v := range savedLabels {
		input[k] = v
	}
	for _, k := range omittedNodeLabels {
		input[k] = testSecretValue
	}

	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "kwok-node-0",
			Labels: input,
		},
		Status: corev1.NodeStatus{
			DaemonEndpoints: corev1.NodeDaemonEndpoints{
				KubeletEndpoint: corev1.DaemonEndpoint{Port: 10250},
			},
			NodeInfo: corev1.NodeSystemInfo{
				MachineID: testSecretValue,
			},
		},
	}
	sanitizedMap := SanitizeNode(node, NewSensitiveDataHasher(nil, nil))
	if status, ok := sanitizedMap["status"].(map[string]any); ok {
		if _, hasNodeInfo := status["nodeInfo"]; hasNodeInfo {
			t.Errorf("expected SanitizeNode to strip status.nodeInfo, got %v", status["nodeInfo"])
		}
		if _, hasDaemonEndpoints := status["daemonEndpoints"]; hasDaemonEndpoints {
			t.Errorf("expected SanitizeNode to strip status.daemonEndpoints, got %v", status["daemonEndpoints"])
		}
	} else {
		t.Fatalf("expected SanitizeNode map to contain status map, got %T", sanitizedMap["status"])
	}
	sanitizedBytes, err := json.Marshal(sanitizedMap)
	if err != nil {
		t.Fatalf("marshal sanitized node: %v", err)
	}
	var sanitized corev1.Node
	if err := json.Unmarshal(sanitizedBytes, &sanitized); err != nil {
		t.Fatalf("unmarshal sanitized node: %v", err)
	}

	for k, want := range savedLabels {
		if got := sanitized.Labels[k]; got != want {
			t.Errorf("expected node label %q=%q to be saved, got %q", k, want, got)
		}
	}
	for _, k := range omittedNodeLabels {
		if got, exists := sanitized.Labels[k]; exists {
			t.Errorf("expected node label %q to be omitted, got %q", k, got)
		}
	}
}

func TestFilterLabels(t *testing.T) {
	filtered := FilterLabels(map[string]string{
		"keep-key":        "ok",
		"Custom.Deny/Key": testSecretValue,
		"exact.deny/key":  testSecretValue,
	}, []string{"custom.deny/key", "exact.deny/key"})
	if filtered["keep-key"] != "ok" {
		t.Errorf("expected keep-key to be saved, got %v", filtered)
	}
	for _, omitted := range []string{"Custom.Deny/Key", "custom.deny/key", "exact.deny/key"} {
		if _, exists := filtered[omitted]; exists {
			t.Errorf("expected %q to be omitted", omitted)
		}
	}
	if got := FilterLabels(map[string]string{"only-denied": "v"}, []string{"only-denied"}); got != nil {
		t.Errorf("expected nil when all labels are omitted, got %v", got)
	}
}

func TestSanitizationListsAreLowercase(t *testing.T) {
	for _, list := range []struct {
		name  string
		items []string
	}{
		{"deniedAnnotationPrefixes", deniedAnnotationPrefixes},
		{"allowedAnnotationDomains", allowedAnnotationDomains},
		{"deniedAnnotationDomains", deniedAnnotationDomains},
	} {
		for _, item := range list.items {
			if item != strings.ToLower(item) {
				t.Errorf("%s entry %q must be lowercase", list.name, item)
			}
		}
	}
	for _, m := range []struct {
		name string
		keys map[string]bool
	}{
		{"deniedNodeLabelKeys", deniedNodeLabelKeys},
		{"hashedLabelKeys", hashedLabelKeys},
		{"fullAnonymizationHashedLabelKeys", fullAnonymizationHashedLabelKeys},
		{"infraWorkloadLabelKeys", infraWorkloadLabelKeys},
		{"deniedAnnotationKeys", deniedAnnotationKeys},
		{"protectedLabelKeys", protectedLabelKeys},
		{"workflowHashedLabelKeys", workflowHashedLabelKeys},
		{"appHelmHashedLabelKeys", appHelmHashedLabelKeys},
		{"labelKeysHoldingWorkloadNames", labelKeysHoldingWorkloadNames},
		{"labelKeysHoldingPodSetNames", labelKeysHoldingPodSetNames},
		{"annotationKeysHoldingWorkloadNames", annotationKeysHoldingWorkloadNames},
		{"annotationKeysHoldingPodSetNames", annotationKeysHoldingPodSetNames},
		{"fixedPodSetNames", fixedPodSetNames},
		{"kueueAdmissionInjectedTemplateKeys", kueueAdmissionInjectedTemplateKeys},
		{"nonHashedKinds", nonHashedKinds},
	} {
		for k := range m.keys {
			if k != strings.ToLower(k) {
				t.Errorf("%s key %q must be lowercase", m.name, k)
			}
		}
	}
	for k := range allowedAdmissionCheckParamRefs {
		if k.apiGroup != strings.ToLower(k.apiGroup) || k.kind != strings.ToLower(k.kind) {
			t.Errorf("allowedAdmissionCheckParamRefs entry %+v must be lowercase", k)
		}
	}
}

func TestSanitizeLabels(t *testing.T) {
	savedPlain := map[string]string{
		KueueQueueLabel:         "main-lq",
		KueueManagedLabel:       "true",
		KueuePriorityClassLabel: "high-priority",
		"tier":                  "batch",
	}
	hashedWorkloadLabels := []string{
		"app",
		"app.kubernetes.io/name",
		"app.kubernetes.io/instance",
		"job-name",
		"batch.kubernetes.io/job-name",
		"jobset.sigs.k8s.io/jobset-name",
		"jobset.sigs.k8s.io/coordinator",
		"alpha.jobset.sigs.k8s.io/namespaced-job",
		"leaderworkerset.sigs.k8s.io/name",
		"leaderworkerset.sigs.k8s.io/leader-name",
		"ray.io/cluster",
		KueuePrebuiltWorkloadLabel,
		KueuePodGroupNameLabel,
		KueueMultiKueueOriginUIDAnnotation,
	}
	deniedCloudLabels := []string{
		"cloud.google.com/gke-cluster-name",
		"cloud.google.com/project",
		"project.cloud.google.com/id",
		"topology.gke.io/cluster",
	}
	hashedValueLabels := []string{
		"owner",
		"TEAM",
		"customer",
		"cost-center",
		"project",
		"email",
		"service",
		"app.kubernetes.io/part-of",
		"app.kubernetes.io/component",
		"app.kubernetes.io/managed-by",
		"helm.sh/chart",
		"release",
		"tenant",
		"model",
		"experiment",
		"workload",
		"run-id",
		"custom-unprefixed",
		"corp.io/owner",
		"k8s.io/owner",
		"kueue-optimizer.gke.io/team",
		"corp.io/custom-tag",
		"sub.wildcard.io/secret-tag",
	}

	rawWorkloadRef := testSecretNamePrefix + "workload"
	input := make(map[string]string)
	for k, v := range savedPlain {
		input[k] = v
	}
	for _, k := range hashedWorkloadLabels {
		input[k] = rawWorkloadRef
	}
	for _, k := range hashedValueLabels {
		input[k] = testSecretValue
	}
	for _, k := range deniedCloudLabels {
		input[k] = "prod-secret-cluster-1"
	}

	hasher := NewSensitiveDataHasher([]string{
		"Corp.IO/Custom-Tag",
		"custom-unprefixed",
		"wildcard.io/*",
		KueueQueueLabel,         // protected control-plane key must never be hashed
		KueuePriorityClassLabel, // protected priority-class key must never be hashed
	}, nil)
	sanitized := SanitizeLabels(input, hasher)

	for k, v := range sanitized {
		if errs := validation.IsQualifiedName(k); len(errs) > 0 {
			t.Errorf("sanitized label key %q is not a valid Kubernetes label key: %v", k, errs)
		}
		if errs := validation.IsValidLabelValue(v); len(errs) > 0 {
			t.Errorf("sanitized label %q=%q is not a valid Kubernetes label value: %v", k, v, errs)
		}
	}

	for _, k := range deniedCloudLabels {
		if _, exists := sanitized[k]; exists {
			t.Errorf("expected denied cloud label %q to be stripped before hashing, got %q", k, sanitized[k])
		}
	}
	for k, want := range savedPlain {
		if got := sanitized[k]; got != want {
			t.Errorf("expected label %q=%q to be preserved in plain text, got %q", k, want, got)
		}
	}
	wantWorkloadHash := hasher.HashName(rawWorkloadRef)
	for _, k := range hashedWorkloadLabels {
		if got := sanitized[k]; got != wantWorkloadHash {
			t.Errorf("expected workload-name label %q to be hashed to %q, got %q", k, wantWorkloadHash, got)
		}
	}
	wantSecretHash := hasher.HashName(testSecretValue)
	for _, k := range hashedValueLabels {
		if got := sanitized[k]; got != wantSecretHash {
			t.Errorf("expected sensitive label %q to keep its key and have hashed value %q, got %q", k, wantSecretHash, got)
		}
	}

	// Verify NoopHasher leaves non-denied workload-referencing and sensitive label values in plain text,
	// while still stripping denied cloud/cluster-identifying labels.
	noopSanitized := SanitizeLabels(input, NewNoopHasher())
	for _, k := range deniedCloudLabels {
		if _, exists := noopSanitized[k]; exists {
			t.Errorf("expected NoopHasher to still strip denied cloud label %q, got %q", k, noopSanitized[k])
		}
	}
	for k, want := range input {
		if deniedNodeLabelKeys[strings.ToLower(k)] {
			continue
		}
		if got := noopSanitized[k]; got != want {
			t.Errorf("expected NoopHasher to leave label %q=%q in plain text, got %q", k, want, got)
		}
	}
}

func TestSaltedLabelHashingPreventsDictionaryAndCrossRunCorrelation(t *testing.T) {
	lowEntropyVal := "ai"
	unsaltedSum := sha256.Sum256([]byte(lowEntropyVal))
	unsaltedDigest := "h-" + hex.EncodeToString(unsaltedSum[:16])

	run1 := NewSensitiveDataHasher(nil, nil)
	run2 := NewSensitiveDataHasher(nil, nil)

	h1 := run1.HashName(lowEntropyVal)
	h2 := run2.HashName(lowEntropyVal)

	if len(h1) != 34 || !strings.HasPrefix(h1, "h-") {
		t.Errorf("expected 34-char h-<32-hex> HMAC-SHA256 digest, got %q", h1)
	}
	if h1 == unsaltedDigest || h2 == unsaltedDigest {
		t.Errorf("expected salted HMAC-SHA256 digest to differ from unsalted SHA-256 %q", unsaltedDigest)
	}
	if h1 == h2 {
		t.Errorf("expected independent per-run CSPRNG salts to produce distinct digests, both produced %q", h1)
	}
	// Within the same run, hashing the same value is deterministic.
	if run1.HashName(lowEntropyVal) != h1 {
		t.Errorf("expected deterministic digest within the same SensitiveDataHasher run")
	}
}

func TestNoopHasherPreservesPlainNamesAndLabels(t *testing.T) {
	rawName := "jobset-train-01"
	rawLabelVal := "ai"
	noop := NewNoopHasher()

	if noop.HashName(rawName) != rawName || noop.HashNameForKind("JobSet", rawName) != rawName {
		t.Errorf("expected NoopHasher to preserve plain name %q", rawName)
	}
	if noop.HashName(rawLabelVal) != rawLabelVal {
		t.Errorf("expected NoopHasher to preserve plain label value %q", rawLabelVal)
	}
	if noop.ShouldHashLabel("team") || noop.ShouldHashWorkloadLabel("app") {
		t.Errorf("expected NoopHasher ShouldHashLabel/ShouldHashWorkloadLabel to return false")
	}
}

func TestHashNameForKind(t *testing.T) {
	hasher := NewSensitiveDataHasher(nil, nil)
	rawName := "sample-object-name"

	infraKinds := []string{
		"Namespace",
		"Node",
		"ClusterQueue",
		"Cohort",
		"LocalQueue",
		"ResourceFlavor",
		"Topology",
		"WorkloadPriorityClass",
		"RuntimeClass",
		"PriorityClass",
		"AdmissionCheck",
		"MultiKueueConfig",
		"MultiKueueCluster",
	}
	for _, kind := range infraKinds {
		if got := hasher.HashNameForKind(kind, rawName); got != rawName {
			t.Errorf("HashNameForKind(%q, %q) = %q, want plain %q", kind, rawName, got, rawName)
		}
		if got := hasher.HashNameForKind(kind, ""); got != "" {
			t.Errorf("HashNameForKind(%q, \"\") = %q, want empty string", kind, got)
		}
	}

	wantHashed := hasher.HashName(rawName)
	workloadKinds := []string{
		"Workload",
		"Pod",
		"Job",
		"JobSet",
		"LeaderWorkerSet",
		"Deployment",
		"RayJob",
		"RayCluster",
	}
	for _, kind := range workloadKinds {
		if got := hasher.HashNameForKind(kind, rawName); got != wantHashed {
			t.Errorf("HashNameForKind(%q, %q) = %q, want hashed %q", kind, rawName, got, wantHashed)
		}
		if got := hasher.HashNameForKind(kind, ""); got != "" {
			t.Errorf("HashNameForKind(%q, \"\") = %q, want empty string", kind, got)
		}
	}
}

func TestFilterAnnotations(t *testing.T) {
	secretJobName := testSecretNamePrefix + "job"
	secretReplacedSlice := testSecretNamePrefix + "old-slice"
	secretCoordinator := testSecretNamePrefix + "jobset-leader-0-0." + testSecretNamePrefix + "jobset"
	secretLeaderPod := testSecretNamePrefix + "lws-0"
	secretLeaderAddr := testSecretNamePrefix + "lws-0." + testSecretNamePrefix + "lws"
	ann := map[string]string{
		"business.corp.com/cost-center":                     testSecretValue,
		"team.internal/owner":                               testSecretEmail,
		"k8s.client-domain.com/owner":                       testSecretEmail,
		"kubernetes.client-domain.com/team":                 testSecretEmail,
		"client-domain.com/k8s-owner":                       testSecretEmail,
		"k8s-unprefixed-owner":                              testSecretEmail,
		corev1.LastAppliedConfigAnnotation:                  `{"image":"` + testSecretImage + `","secret":"` + testSecretValue + `"}`,
		"kubernetes.io/change-cause":                        "kubectl set image job/" + secretJobName + " main=" + testSecretImage + " --record",
		"kubernetes.io/description":                         testSecretValue,
		"kubernetes.io/service-account.name":                testSecretValue,
		"kubernetes.io/service-account.uid":                 testSecretValue,
		"kueue.x-k8s.io/queue-name":                         "main-lq",
		"kueue-optimizer.gke.io/pod-execution-time-seconds": "15",
		"kubernetes.io/psp":                                 "restricted",
		"k8s.io/custom":                                     "yes",
		"kueue.x-k8s.io/job-owner-name":                     secretJobName,
		KueueWorkloadSliceReplacementForAnnot:               secretReplacedSlice,
		"jobset.sigs.k8s.io/coordinator":                    secretCoordinator,
		"alpha.jobset.sigs.k8s.io/namespaced-job":           "ai-lab/" + secretJobName,
		"leaderworkerset.sigs.k8s.io/leader-name":           secretLeaderPod,
		"leaderworkerset.sigs.k8s.io/leader-address":        secretLeaderAddr,
	}

	hasher := NewSensitiveDataHasher(nil, nil)
	filtered := FilterAnnotations(ann, hasher)
	for _, strippedKey := range []string{
		"business.corp.com/cost-center",
		"team.internal/owner",
		"k8s.client-domain.com/owner",
		"kubernetes.client-domain.com/team",
		"client-domain.com/k8s-owner",
		"k8s-unprefixed-owner",
		corev1.LastAppliedConfigAnnotation,
		"kubernetes.io/change-cause",
		"kubernetes.io/description",
		"kubernetes.io/service-account.name",
		"kubernetes.io/service-account.uid",
	} {
		if _, exists := filtered[strippedKey]; exists {
			t.Errorf("expected annotation %q to be stripped, got value %q", strippedKey, filtered[strippedKey])
		}
	}
	if filtered["kueue.x-k8s.io/queue-name"] != "main-lq" {
		t.Errorf("expected queue-name annotation to be preserved unhashed, got %q", filtered["kueue.x-k8s.io/queue-name"])
	}
	if filtered["kueue-optimizer.gke.io/pod-execution-time-seconds"] != "15" {
		t.Errorf("expected kueue-optimizer annotation to be preserved, got %q", filtered["kueue-optimizer.gke.io/pod-execution-time-seconds"])
	}
	if filtered["kubernetes.io/psp"] != "restricted" {
		t.Errorf("expected kubernetes annotation to be preserved")
	}
	if filtered["k8s.io/custom"] != "yes" {
		t.Errorf("expected k8s annotation to be preserved")
	}
	for k, rawVal := range map[string]string{
		"kueue.x-k8s.io/job-owner-name":              secretJobName,
		KueueWorkloadSliceReplacementForAnnot:        secretReplacedSlice,
		"jobset.sigs.k8s.io/coordinator":             secretCoordinator,
		"alpha.jobset.sigs.k8s.io/namespaced-job":    "ai-lab/" + secretJobName,
		"leaderworkerset.sigs.k8s.io/leader-name":    secretLeaderPod,
		"leaderworkerset.sigs.k8s.io/leader-address": secretLeaderAddr,
	} {
		if filtered[k] != hasher.HashName(rawVal) {
			t.Errorf("expected %q annotation value to be HMAC-SHA256 hashed, got %q", k, filtered[k])
		}
	}

	// Verify NoopHasher preserves name-holding annotations unhashed while still stripping disallowed annotations.
	noopFiltered := FilterAnnotations(ann, NewNoopHasher())
	if noopFiltered["kueue.x-k8s.io/job-owner-name"] != secretJobName {
		t.Errorf("expected NoopHasher to leave job-owner-name plain %q, got %q", secretJobName, noopFiltered["kueue.x-k8s.io/job-owner-name"])
	}
	if _, exists := noopFiltered[corev1.LastAppliedConfigAnnotation]; exists {
		t.Errorf("expected sensitive annotation to still be stripped under NoopHasher")
	}
}
