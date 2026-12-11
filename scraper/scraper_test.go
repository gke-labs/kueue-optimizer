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
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	nodev1 "k8s.io/api/node/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	schedulingv1alpha3 "k8s.io/api/scheduling/v1alpha3"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/dynamic"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes"
	kubefake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"
	jobsetfake "sigs.k8s.io/jobset/client-go/clientset/versioned/fake"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	kueueclientset "sigs.k8s.io/kueue/client-go/clientset/versioned"
	kueuefake "sigs.k8s.io/kueue/client-go/clientset/versioned/fake"
	leaderworkersetv1 "sigs.k8s.io/lws/api/leaderworkerset/v1"
)

// Predefined sensitive sentinel constants reused across sanitization test fixtures (annotations,
// labels, raw resource names, cloud/system IDs, container images, commands/args, env vars, volumes,
// and IPs/CIDRs). Always reuse these constants when adding test cases so testForbiddenSubstrings
// stays small, consistent, and easy to follow.
const (
	testSecretValue      = "SENSITIVE_SECRET_VALUE"
	testSecretImage      = "registry.internal/SENSITIVE_SECRET_IMAGE:v1"
	testSecretEmail      = "owner@sensitive-client.internal"
	testSecretIP         = "10.128.99.42"
	testSecretCIDR       = "10.244.99.0/24"
	testSecretNamePrefix = "secret-name-"
)

var testForbiddenSubstrings = []string{
	testSecretValue,
	testSecretImage,
	testSecretEmail,
	testSecretIP,
	testSecretCIDR,
	testSecretNamePrefix,
}

func readJSONLines[T any](t *testing.T, raw []byte) []T {
	t.Helper()
	var results []T
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	if len(lines) == 1 && lines[0] == "" {
		return nil
	}
	for i, line := range lines {
		if !strings.HasPrefix(line, "{") || !strings.HasSuffix(line, "}") {
			t.Fatalf("line %d is not a single-line JSON object: %q", i+1, line)
		}
		var item T
		if err := json.Unmarshal([]byte(line), &item); err != nil {
			t.Fatalf("unmarshal line %d: %v\nline:\n%s", i+1, err, line)
		}
		results = append(results, item)
	}
	return results
}

func newTestScraper(
	t *testing.T,
	cfg Config,
	kubeClient kubernetes.Interface,
	kueueClient kueueclientset.Interface,
	dynamicClient dynamic.Interface,
) *Scraper {
	t.Helper()
	tmpDir := t.TempDir()
	if cfg.Interval == 0 {
		cfg.Interval = 60 * time.Second
	}
	if cfg.PauseImage == "" {
		cfg.PauseImage = DefaultPauseImage
	}
	if cfg.InfraFile == "" {
		cfg.InfraFile = filepath.Join(tmpDir, "infra.json")
	}
	if cfg.WorkflowsFile == "" {
		cfg.WorkflowsFile = filepath.Join(tmpDir, "workflows.json")
	}
	if cfg.ExecutionTimeFile == "" {
		cfg.ExecutionTimeFile = filepath.Join(tmpDir, "execution-time.json")
	}
	if kubeClient == nil {
		kubeClient = kubefake.NewSimpleClientset()
	}
	if kueueClient == nil {
		kueueClient = kueuefake.NewSimpleClientset()
	}

	infraLog, err := NewJSONEventLog(cfg.InfraFile)
	if err != nil {
		t.Fatalf("create infraLog: %v", err)
	}
	t.Cleanup(func() { _ = infraLog.Close() })

	workflowsLog, err := NewJSONEventLog(cfg.WorkflowsFile)
	if err != nil {
		t.Fatalf("create workflowsLog: %v", err)
	}
	t.Cleanup(func() { _ = workflowsLog.Close() })

	execTimeLog, err := NewJSONEventLog(cfg.ExecutionTimeFile)
	if err != nil {
		t.Fatalf("create execTimeLog: %v", err)
	}
	t.Cleanup(func() { _ = execTimeLog.Close() })

	return NewScraper(
		cfg,
		kubeClient,
		kueueClient,
		jobsetfake.NewSimpleClientset(),
		dynamicClient,
		infraLog,
		workflowsLog,
		execTimeLog,
	)
}

func TestStartupBanner(t *testing.T) {
	var buf bytes.Buffer
	cfg := Config{
		Interval:            60 * time.Second,
		HashNames:           true,
		UsingSharedHashSalt: true,
		HashSalt:            []byte("super-secret-salt-value-1234567890"),
		PauseImage:          DefaultPauseImage,
		InfraFile:           "infra.json",
		WorkflowsFile:       "workflows.json",
		ExecutionTimeFile:   "execution-time.json",
	}
	PrintStartupBanner(&buf, cfg)
	out := buf.String()

	requiredSubstrings := []string{
		"Periodic Scrape Interval : 1m0s",
		"infra.json",
		"workflows.json",
		"execution-time.json",
		"Nodes (v1/Node)                                        : Sanitized scheduling-relevant spec & status (watch)",
		"Namespaces (v1/Namespace)                              : Sanitized object information without status (watch)",
		"RuntimeClasses (node.k8s.io/v1)                        : Sanitized object information without status (periodic)",
		"PriorityClasses (scheduling.k8s.io/v1)                 : Sanitized object information without description/status (periodic)",
		"Kueue Configuration (config.kueue.x-k8s.io/v1beta2)    : Scheduling policy only (including MultiKueue dispatcher/origin/timeouts; periodic)",
		"ClusterQueues (kueue.x-k8s.io/v1beta2)                 : Sanitized object information without status (watch)",
		"Cohorts (kueue.x-k8s.io/v1beta2)                       : Sanitized object information without status (watch)",
		"LocalQueues (kueue.x-k8s.io/v1beta2)                   : Sanitized object information without status (watch)",
		"ResourceFlavors (kueue.x-k8s.io/v1beta2)               : Sanitized object information without status (watch)",
		"Topologies (kueue.x-k8s.io/v1beta2)                    : Sanitized object information without status (watch)",
		"WorkloadPriorityClasses (kueue.x-k8s.io/v1beta2)       : Sanitized object information without status (watch)",
		"AdmissionChecks (kueue.x-k8s.io/v1beta2)",
		"MultiKueueConfigs (kueue.x-k8s.io/v1beta2)             : Worker cluster list without status (watch)",
		"MultiKueueClusters (kueue.x-k8s.io/v1beta2)",
		"ClusterProfile",
		"Scheduled & Running Pods (v1/Pod)",
		"Information Omitted / Sanitized",
		"SHA-256 Name Replacement",
		"Enabled                            : true",
		"Hash Salt Source                   : shared (KUEUE_OPTIMIZER_HASH_SALT)",
		"Workloads, Pods, Jobs, JobSets, LeaderWorkerSets, Deployments, RayJobs, RayClusters",
		"Namespaces, Nodes, ClusterQueues, Cohorts, LocalQueues, ResourceFlavors, Topologies, WorkloadPriorityClasses, RuntimeClasses, PriorityClasses, AdmissionChecks, MultiKueueConfigs, MultiKueueClusters",
		"cloud.google.com/gke-nodepool",
		"topology.kubernetes.io/{region,zone}",
	}
	for _, sub := range requiredSubstrings {
		if !strings.Contains(out, sub) {
			t.Errorf("startup banner missing expected text %q:\n%s", sub, out)
		}
	}
	if strings.Contains(out, "super-secret-salt-value") {
		t.Errorf("startup banner leaked raw hash salt:\n%s", out)
	}

	var disabledBuf bytes.Buffer
	PrintStartupBanner(&disabledBuf, Config{
		Interval:           30 * time.Second,
		DisableKueueConfig: true,
		PauseImage:         DefaultPauseImage,
		InfraFile:          "infra.json",
		WorkflowsFile:      "workflows.json",
		ExecutionTimeFile:  "execution-time.json",
	})
	if !strings.Contains(disabledBuf.String(), "Kueue Configuration Read : disabled") {
		t.Errorf("expected disabled Kueue Configuration Read line in banner:\n%s", disabledBuf.String())
	}
}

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

func TestStartupBannerDoesNotLeakHashSalt(t *testing.T) {
	customSalt := []byte("super-secret-salt-must-not-print")
	var banner bytes.Buffer
	PrintStartupBanner(&banner, Config{
		Interval:        60 * time.Second,
		HashNames:       true,
		PauseImage:      DefaultPauseImage,
		ExtraHashLabels: []string{"corp.io/team"},
		HashSalt:        customSalt,
	})
	bannerStr := banner.String()
	if strings.Contains(bannerStr, string(customSalt)) || strings.Contains(bannerStr, hex.EncodeToString(customSalt)) {
		t.Errorf("startup banner leaked HashSalt:\n%s", bannerStr)
	}
}

func TestSelectorAndPodAffinityLabelHashingConsistency(t *testing.T) {
	hasher := NewSensitiveDataHasher([]string{"corp.io/*"}, nil)
	rawDeployName := testSecretNamePrefix + "ranker"
	wantDeployHash := hasher.HashName(rawDeployName)
	wantSecretHash := hasher.HashName(testSecretValue)

	// Deployment selecting pods ONLY via sensitive/hashed labels must keep a non-empty valid selector
	// (with original keys and hashed values) that matches its sanitized PodTemplateSpec labels, and PodSpec
	// affinities/spread constraints must match too.
	deploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      rawDeployName,
			Namespace: "ai-lab",
			Labels: map[string]string{
				"team":            testSecretValue,
				"project":         testSecretValue,
				"corp.io/service": testSecretValue,
			},
		},
		Spec: appsv1.DeploymentSpec{
			Selector: &metav1.LabelSelector{
				MatchLabels: map[string]string{
					"team":            testSecretValue,
					"project":         testSecretValue,
					"corp.io/service": testSecretValue,
				},
				MatchExpressions: []metav1.LabelSelectorRequirement{
					{
						Key:      "corp.io/tier",
						Operator: metav1.LabelSelectorOpIn,
						Values:   []string{testSecretValue},
					},
				},
			},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{
						"app":             rawDeployName,
						"team":            testSecretValue,
						"project":         testSecretValue,
						"corp.io/service": testSecretValue,
						"corp.io/tier":    testSecretValue,
					},
					Annotations: map[string]string{
						KueueOptimizerDeploymentNameAnnot:            rawDeployName,
						"kueue-optimizer.gke.io/original-owner-name": testSecretValue,
					},
				},
				Spec: corev1.PodSpec{
					Affinity: &corev1.Affinity{
						PodAntiAffinity: &corev1.PodAntiAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{
								{
									LabelSelector: &metav1.LabelSelector{
										MatchLabels: map[string]string{
											"app":  rawDeployName,
											"team": testSecretValue,
										},
									},
									MatchLabelKeys:    []string{"corp.io/service", "app"},
									MismatchLabelKeys: []string{"corp.io/tier"},
									TopologyKey:       "corp.io/team",
								},
							},
						},
					},
					TopologySpreadConstraints: []corev1.TopologySpreadConstraint{
						{
							MaxSkew:           1,
							TopologyKey:       "corp.io/team",
							WhenUnsatisfiable: corev1.DoNotSchedule,
							LabelSelector: &metav1.LabelSelector{
								MatchLabels: map[string]string{
									"app":             rawDeployName,
									"corp.io/service": testSecretValue,
								},
							},
							MatchLabelKeys: []string{"corp.io/tier"},
						},
					},
					Containers: []corev1.Container{{Name: "main", Image: testSecretImage}},
				},
			},
		},
	}

	sanitizedMap := SanitizeDeployment(deploy, DefaultPauseImage, hasher)
	rawJSON, err := json.Marshal(sanitizedMap)
	if err != nil {
		t.Fatalf("marshal sanitized deployment: %v", err)
	}
	jsonStr := string(rawJSON)
	for _, secret := range testForbiddenSubstrings {
		if strings.Contains(jsonStr, secret) {
			t.Errorf("sanitized Deployment leaked %q:\n%s", secret, jsonStr)
		}
	}

	var roundTrip appsv1.Deployment
	if err := json.Unmarshal(rawJSON, &roundTrip); err != nil {
		t.Fatalf("unmarshal sanitized deployment: %v", err)
	}
	if roundTrip.Name != wantDeployHash || roundTrip.Spec.Template.Labels["app"] != wantDeployHash {
		t.Errorf("expected sanitized Deployment.Name and template app label to equal %q; got name=%q app=%q", wantDeployHash, roundTrip.Name, roundTrip.Spec.Template.Labels["app"])
	}
	if got := roundTrip.Spec.Template.Annotations[KueueOptimizerDeploymentNameAnnot]; got != wantDeployHash {
		t.Errorf("expected sanitized %s=%q, got %q", KueueOptimizerDeploymentNameAnnot, wantDeployHash, got)
	}
	if _, ok := roundTrip.Spec.Template.Annotations["kueue-optimizer.gke.io/original-owner-name"]; ok {
		t.Errorf("expected sanitized Deployment template to strip kueue-optimizer.gke.io/original-owner-name")
	}
	// Explicitly verify exact hashed selector values so a tautological/always-true selector cannot pass silently.
	for _, key := range []string{"team", "project", "corp.io/service"} {
		if got := roundTrip.Spec.Selector.MatchLabels[key]; got != wantSecretHash {
			t.Errorf("expected Deployment.Spec.Selector.MatchLabels[%q]=%q, got %q", key, wantSecretHash, got)
		}
	}
	if len(roundTrip.Spec.Selector.MatchExpressions) != 1 ||
		roundTrip.Spec.Selector.MatchExpressions[0].Key != "corp.io/tier" ||
		!slices.Equal(roundTrip.Spec.Selector.MatchExpressions[0].Values, []string{wantSecretHash}) {
		t.Errorf("unexpected Deployment.Spec.Selector.MatchExpressions: %+v", roundTrip.Spec.Selector.MatchExpressions)
	}

	sel, err := metav1.LabelSelectorAsSelector(roundTrip.Spec.Selector)
	if err != nil {
		t.Fatalf("Deployment.Spec.Selector invalid after sanitization: %v", err)
	}
	podLabels := labels.Set(roundTrip.Spec.Template.Labels)
	if !sel.Matches(podLabels) {
		t.Errorf("sanitized Deployment selector %v does not match sanitized pod template labels %v", roundTrip.Spec.Selector, podLabels)
	}
	if sel.Matches(labels.Set{"team": "other"}) {
		t.Errorf("sanitized Deployment selector %v unexpectedly matched unrelated labels", roundTrip.Spec.Selector)
	}

	antiTerm := roundTrip.Spec.Template.Spec.Affinity.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution[0]
	if antiTerm.LabelSelector.MatchLabels["app"] != wantDeployHash || antiTerm.LabelSelector.MatchLabels["team"] != wantSecretHash {
		t.Errorf("unexpected PodAntiAffinity MatchLabels: %v", antiTerm.LabelSelector.MatchLabels)
	}
	antiSel, err := metav1.LabelSelectorAsSelector(antiTerm.LabelSelector)
	if err != nil || !antiSel.Matches(podLabels) {
		t.Errorf("sanitized PodAntiAffinity labelSelector %v failed to match pod labels %v (err=%v)", antiTerm.LabelSelector, podLabels, err)
	}
	tsc := roundTrip.Spec.Template.Spec.TopologySpreadConstraints[0]
	if tsc.LabelSelector.MatchLabels["app"] != wantDeployHash || tsc.LabelSelector.MatchLabels["corp.io/service"] != wantSecretHash {
		t.Errorf("unexpected TopologySpreadConstraint MatchLabels: %v", tsc.LabelSelector.MatchLabels)
	}
	tscSel, err := metav1.LabelSelectorAsSelector(tsc.LabelSelector)
	if err != nil || !tscSel.Matches(podLabels) {
		t.Errorf("sanitized TopologySpreadConstraint labelSelector %v failed to match pod labels %v (err=%v)", tsc.LabelSelector, podLabels, err)
	}
	if antiTerm.TopologyKey != "corp.io/team" || tsc.TopologyKey != "corp.io/team" {
		t.Errorf("expected topology keys to remain 'corp.io/team'; got anti=%q tsc=%q", antiTerm.TopologyKey, tsc.TopologyKey)
	}
}

func TestInfraAndWorkloadLabelHashingConsistency(t *testing.T) {
	hasher := NewSensitiveDataHasher([]string{"corp.io/*"}, nil)
	wantSecretHash := hasher.HashName(testSecretValue)

	podSpec := &corev1.PodSpec{
		NodeSelector: map[string]string{
			"cloud.google.com/gke-cluster-name": testSecretValue,
			"corp.io/team":                      testSecretValue,
			"instance":                          "gpu",
		},
		Affinity: &corev1.Affinity{
			NodeAffinity: &corev1.NodeAffinity{
				RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
					NodeSelectorTerms: []corev1.NodeSelectorTerm{
						{
							MatchExpressions: []corev1.NodeSelectorRequirement{
								{
									Key:      "cloud.google.com/gke-cluster-name",
									Operator: corev1.NodeSelectorOpIn,
									Values:   []string{testSecretValue},
								},
								{
									Key:      "corp.io/team",
									Operator: corev1.NodeSelectorOpIn,
									Values:   []string{testSecretValue},
								},
							},
						},
					},
				},
			},
			PodAntiAffinity: &corev1.PodAntiAffinity{
				RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{
					{
						NamespaceSelector: &metav1.LabelSelector{
							MatchLabels: map[string]string{
								"corp.io/tenant": testSecretValue,
							},
						},
						TopologyKey: "corp.io/team",
					},
				},
			},
		},
		Containers: []corev1.Container{{Name: "main", Image: testSecretImage}},
	}
	SanitizePodSpec(podSpec, DefaultPauseImage, hasher)

	nsMap := SanitizeNamespace(&corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "ai-lab",
			Labels: map[string]string{
				"team":           testSecretValue,
				"corp.io/tenant": testSecretValue,
			},
		},
	}, hasher)
	cqMap := SanitizeClusterQueue(&kueuev1beta2.ClusterQueue{
		ObjectMeta: metav1.ObjectMeta{Name: "ai-lab-cq"},
		Spec: kueuev1beta2.ClusterQueueSpec{
			NamespaceSelector: &metav1.LabelSelector{
				MatchLabels: map[string]string{
					"team":           testSecretValue,
					"corp.io/tenant": testSecretValue,
				},
			},
		},
	}, hasher)
	nsBytes, _ := json.Marshal(nsMap)
	cqBytes, _ := json.Marshal(cqMap)
	var cleanNS corev1.Namespace
	var cleanCQ kueuev1beta2.ClusterQueue
	_ = json.Unmarshal(nsBytes, &cleanNS)
	_ = json.Unmarshal(cqBytes, &cleanCQ)
	if cleanNS.Labels["team"] != wantSecretHash || cleanCQ.Spec.NamespaceSelector.MatchLabels["team"] != wantSecretHash {
		t.Errorf("expected default sensitive key 'team' to have hashed value %q across Namespace and ClusterQueue, got ns=%v cq=%v", wantSecretHash, cleanNS.Labels, cleanCQ.Spec.NamespaceSelector)
	}
	cqNsSel, err := metav1.LabelSelectorAsSelector(cleanCQ.Spec.NamespaceSelector)
	if err != nil || !cqNsSel.Matches(labels.Set(cleanNS.Labels)) {
		t.Errorf("sanitized ClusterQueue.Spec.NamespaceSelector %v does not match sanitized Namespace labels %v (err=%v)", cleanCQ.Spec.NamespaceSelector, cleanNS.Labels, err)
	}
	antiTerm := podSpec.Affinity.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution[0]
	antiNsSel, err := metav1.LabelSelectorAsSelector(antiTerm.NamespaceSelector)
	if err != nil || !antiNsSel.Matches(labels.Set(cleanNS.Labels)) {
		t.Errorf("sanitized PodAntiAffinity.NamespaceSelector %v does not match sanitized Namespace labels %v (err=%v)", antiTerm.NamespaceSelector, cleanNS.Labels, err)
	}

	nodeMap := SanitizeNode(&corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "node-0",
			Labels: map[string]string{
				"corp.io/team": testSecretValue,
				"instance":     "gpu",
			},
		},
	}, hasher)
	rfMap := SanitizeResourceFlavor(&kueuev1beta2.ResourceFlavor{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-rf"},
		Spec: kueuev1beta2.ResourceFlavorSpec{
			NodeLabels: map[string]string{
				"corp.io/team": testSecretValue,
				"instance":     "gpu",
			},
		},
	}, hasher)
	topoMap := SanitizeTopology(&kueuev1beta2.Topology{
		ObjectMeta: metav1.ObjectMeta{Name: "team-topo"},
		Spec: kueuev1beta2.TopologySpec{
			Levels: []kueuev1beta2.TopologyLevel{{NodeLabel: "corp.io/team"}},
		},
	}, hasher)
	rcMap := SanitizeRuntimeClass(&nodev1.RuntimeClass{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-runtime"},
		Handler:    "nvidia",
		Scheduling: &nodev1.Scheduling{
			NodeSelector: map[string]string{
				"cloud.google.com/gke-cluster-name": testSecretValue,
				"corp.io/team":                      testSecretValue,
				"instance":                          "gpu",
			},
		},
	}, hasher)
	nodeBytes, _ := json.Marshal(nodeMap)
	rfBytes, _ := json.Marshal(rfMap)
	topoBytes, _ := json.Marshal(topoMap)
	rcBytes, _ := json.Marshal(rcMap)
	var cleanNode corev1.Node
	var cleanRF kueuev1beta2.ResourceFlavor
	var cleanTopo kueuev1beta2.Topology
	var cleanRC nodev1.RuntimeClass
	_ = json.Unmarshal(nodeBytes, &cleanNode)
	_ = json.Unmarshal(rfBytes, &cleanRF)
	_ = json.Unmarshal(topoBytes, &cleanTopo)
	_ = json.Unmarshal(rcBytes, &cleanRC)

	if cleanNode.Labels["corp.io/team"] != wantSecretHash {
		t.Errorf("expected preserved key 'corp.io/team' with hashed value on Node, got %v", cleanNode.Labels)
	}
	if cleanRF.Spec.NodeLabels["corp.io/team"] != cleanNode.Labels["corp.io/team"] {
		t.Errorf("ResourceFlavor.Spec.NodeLabels %v out of sync with Node.Labels %v", cleanRF.Spec.NodeLabels, cleanNode.Labels)
	}
	if cleanRC.Scheduling == nil || cleanRC.Scheduling.NodeSelector["corp.io/team"] != cleanNode.Labels["corp.io/team"] {
		t.Errorf("RuntimeClass.Scheduling.NodeSelector %v out of sync with Node.Labels %v", cleanRC.Scheduling, cleanNode.Labels)
	}
	if _, leaked := cleanRC.Scheduling.NodeSelector["cloud.google.com/gke-cluster-name"]; leaked {
		t.Errorf("RuntimeClass.Scheduling.NodeSelector must strip cloud-identifying label")
	}
	if cleanTopo.Spec.Levels[0].NodeLabel != "corp.io/team" {
		t.Errorf("expected Topology level NodeLabel to remain 'corp.io/team', got %q", cleanTopo.Spec.Levels[0].NodeLabel)
	}
	for k, v := range podSpec.NodeSelector {
		if cleanNode.Labels[k] != v {
			t.Errorf("PodSpec.NodeSelector[%q]=%q does not match Node.Labels %v", k, v, cleanNode.Labels)
		}
	}
	nodeTerms := podSpec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms
	if len(nodeTerms) != 1 || len(nodeTerms[0].MatchExpressions) != 1 ||
		nodeTerms[0].MatchExpressions[0].Key != "corp.io/team" ||
		!slices.Equal(nodeTerms[0].MatchExpressions[0].Values, []string{wantSecretHash}) {
		t.Errorf("unexpected sanitized NodeAffinity terms: %+v", nodeTerms)
	}
}

func TestDefaultSensitiveNodeAndResourceFlavorLabelHashing(t *testing.T) {
	defaultHasher := NewSensitiveDataHasher(nil, nil)
	wantHash := defaultHasher.HashName(testSecretValue)

	nodeMap := SanitizeNode(&corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "node-default",
			Labels: map[string]string{"team": testSecretValue, "instance": "gpu"},
		},
	}, defaultHasher)
	rfMap := SanitizeResourceFlavor(&kueuev1beta2.ResourceFlavor{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-rf"},
		Spec: kueuev1beta2.ResourceFlavorSpec{
			NodeLabels: map[string]string{"team": testSecretValue, "instance": "gpu"},
		},
	}, defaultHasher)
	nodeBytes, _ := json.Marshal(nodeMap)
	rfBytes, _ := json.Marshal(rfMap)
	var cleanNode corev1.Node
	var cleanRF kueuev1beta2.ResourceFlavor
	_ = json.Unmarshal(nodeBytes, &cleanNode)
	_ = json.Unmarshal(rfBytes, &cleanRF)

	if cleanNode.Labels["team"] != wantHash {
		t.Errorf("expected default 'team' label on Node to be hashed to %q without --extra-hash-labels, got %v", wantHash, cleanNode.Labels)
	}
	if cleanRF.Spec.NodeLabels["team"] != wantHash {
		t.Errorf("expected default 'team' label on ResourceFlavor to be hashed to %q without --extra-hash-labels, got %v", wantHash, cleanRF.Spec.NodeLabels)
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

func TestPodSpecProbesLifecycleAndIdentitySanitization(t *testing.T) {
	secretProbe := &corev1.Probe{
		ProbeHandler: corev1.ProbeHandler{
			Exec: &corev1.ExecAction{Command: []string{"/bin/check", testSecretValue}},
			HTTPGet: &corev1.HTTPGetAction{
				Path:        "/" + testSecretValue,
				HTTPHeaders: []corev1.HTTPHeader{{Name: "Authorization", Value: testSecretValue}},
			},
		},
	}
	secretLifecycle := &corev1.Lifecycle{
		PostStart: &corev1.LifecycleHandler{
			Exec: &corev1.ExecAction{Command: []string{"/bin/post-start", testSecretValue}},
		},
		PreStop: &corev1.LifecycleHandler{
			HTTPGet: &corev1.HTTPGetAction{
				HTTPHeaders: []corev1.HTTPHeader{{Name: "X-Auth-Token", Value: testSecretValue}},
			},
		},
	}

	spec := &corev1.PodSpec{
		ServiceAccountName:       testSecretValue,
		DeprecatedServiceAccount: testSecretValue,
		Hostname:                 testSecretValue,
		HostnameOverride:         ptr.To(testSecretValue),
		Subdomain:                testSecretValue,
		HostAliases:              []corev1.HostAlias{{IP: testSecretIP, Hostnames: []string{testSecretValue}}},
		DNSConfig:                &corev1.PodDNSConfig{Nameservers: []string{testSecretIP}, Searches: []string{testSecretValue}},
		Containers: []corev1.Container{
			{
				Name:           "main",
				Image:          testSecretImage,
				LivenessProbe:  secretProbe.DeepCopy(),
				ReadinessProbe: secretProbe.DeepCopy(),
				StartupProbe:   secretProbe.DeepCopy(),
				Lifecycle:      secretLifecycle.DeepCopy(),
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")},
				},
			},
		},
		InitContainers: []corev1.Container{
			{
				Name:           "init",
				Image:          testSecretImage,
				LivenessProbe:  secretProbe.DeepCopy(),
				ReadinessProbe: secretProbe.DeepCopy(),
				StartupProbe:   secretProbe.DeepCopy(),
				Lifecycle:      secretLifecycle.DeepCopy(),
			},
		},
		EphemeralContainers: []corev1.EphemeralContainer{
			{
				EphemeralContainerCommon: corev1.EphemeralContainerCommon{
					Name:           "debug",
					Image:          testSecretImage,
					LivenessProbe:  secretProbe.DeepCopy(),
					ReadinessProbe: secretProbe.DeepCopy(),
					StartupProbe:   secretProbe.DeepCopy(),
					Lifecycle:      secretLifecycle.DeepCopy(),
				},
			},
		},
	}

	SanitizePodSpec(spec, DefaultPauseImage, NewSensitiveDataHasher(nil, nil))

	for _, f := range []struct {
		name  string
		value string
	}{
		{"ServiceAccountName", spec.ServiceAccountName},
		{"DeprecatedServiceAccount", spec.DeprecatedServiceAccount},
		{"Hostname", spec.Hostname},
		{"Subdomain", spec.Subdomain},
	} {
		if f.value != "" {
			t.Errorf("expected PodSpec.%s to be cleared, got %q", f.name, f.value)
		}
	}
	if spec.HostnameOverride != nil {
		t.Errorf("expected PodSpec.HostnameOverride to be nil, got %q", *spec.HostnameOverride)
	}
	if len(spec.HostAliases) > 0 {
		t.Errorf("expected PodSpec.HostAliases to be nil, got %v", spec.HostAliases)
	}
	if spec.DNSConfig != nil {
		t.Errorf("expected PodSpec.DNSConfig to be nil, got %v", spec.DNSConfig)
	}

	for _, c := range append(slices.Clone(spec.Containers), spec.InitContainers...) {
		for _, f := range []struct {
			name  string
			isNil bool
		}{
			{"LivenessProbe", c.LivenessProbe == nil},
			{"ReadinessProbe", c.ReadinessProbe == nil},
			{"StartupProbe", c.StartupProbe == nil},
			{"Lifecycle", c.Lifecycle == nil},
		} {
			if !f.isNil {
				t.Errorf("container %q expected %s to be nil", c.Name, f.name)
			}
		}
	}
	for _, ec := range spec.EphemeralContainers {
		for _, f := range []struct {
			name  string
			isNil bool
		}{
			{"LivenessProbe", ec.LivenessProbe == nil},
			{"ReadinessProbe", ec.ReadinessProbe == nil},
			{"StartupProbe", ec.StartupProbe == nil},
			{"Lifecycle", ec.Lifecycle == nil},
		} {
			if !f.isNil {
				t.Errorf("ephemeralContainer %q expected %s to be nil", ec.Name, f.name)
			}
		}
	}
	if gotCPU := spec.Containers[0].Resources.Requests[corev1.ResourceCPU]; !gotCPU.Equal(resource.MustParse("1")) {
		t.Errorf("expected container CPU request to be preserved, got %v", gotCPU)
	}
}

func TestComputePodResourceRequest(t *testing.T) {
	container := func(name string, requests corev1.ResourceList) corev1.Container {
		return corev1.Container{Name: name, Resources: corev1.ResourceRequirements{Requests: requests}}
	}
	sidecar := func(name string, requests corev1.ResourceList) corev1.Container {
		c := container(name, requests)
		c.RestartPolicy = new(corev1.ContainerRestartPolicyAlways)
		return c
	}
	cpu := func(v string) corev1.ResourceList {
		return corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(v)}
	}
	cpuMem := func(c, m string) corev1.ResourceList {
		return corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(c), corev1.ResourceMemory: resource.MustParse(m)}
	}

	tests := []struct {
		name string
		pod  *corev1.Pod
		want corev1.ResourceList
	}{
		{
			name: "nil pod has no requests",
			pod:  nil,
			want: corev1.ResourceList{},
		},
		{
			name: "sidecar listed after an init container does not add to its peak",
			pod: &corev1.Pod{Spec: corev1.PodSpec{
				InitContainers: []corev1.Container{container("init", cpuMem("4", "1Gi")), sidecar("sidecar", cpuMem("1", "2Gi"))},
				Containers:     []corev1.Container{container("main", cpuMem("1", "1Gi"))},
			}},
			want: cpuMem("4", "3Gi"),
		},
		{
			name: "sidecar listed before an init container adds to its peak",
			pod: &corev1.Pod{Spec: corev1.PodSpec{
				InitContainers: []corev1.Container{sidecar("sidecar", cpu("1")), container("init", cpu("4"))},
				Containers:     []corev1.Container{container("main", cpu("1"))},
			}},
			want: cpu("5"),
		},
		{
			name: "sidecar adds to the regular containers",
			pod: &corev1.Pod{Spec: corev1.PodSpec{
				InitContainers: []corev1.Container{sidecar("sidecar", cpu("2"))},
				Containers:     []corev1.Container{container("main", cpu("1"))},
			}},
			want: cpu("3"),
		},
		{
			name: "pod overhead is added",
			pod: &corev1.Pod{Spec: corev1.PodSpec{
				Containers: []corev1.Container{container("main", cpu("1"))},
				Overhead:   cpu("250m"),
			}},
			want: cpu("1250m"),
		},
		{
			name: "zero overhead entry adds no resource",
			pod: &corev1.Pod{Spec: corev1.PodSpec{
				Containers: []corev1.Container{container("main", cpu("1"))},
				Overhead:   corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("0")},
			}},
			want: cpu("1"),
		},
		{
			name: "pod-level request sets its resource",
			pod: &corev1.Pod{Spec: corev1.PodSpec{
				Containers: []corev1.Container{container("main", cpuMem("1", "1Gi"))},
				Resources:  &corev1.ResourceRequirements{Requests: cpu("4")},
			}},
			want: cpuMem("4", "1Gi"),
		},
	}

	asStrings := func(l corev1.ResourceList) map[corev1.ResourceName]string {
		out := make(map[corev1.ResourceName]string, len(l))
		for rName, qty := range l {
			out[rName] = qty.String()
		}
		return out
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, want := asStrings(ComputePodResourceRequest(tc.pod)), asStrings(tc.want)
			if !maps.Equal(got, want) {
				t.Errorf("ComputePodResourceRequest() = %v, want %v", got, want)
			}
		})
	}
}

func TestInfraScrapeAndPodWatchEvents(t *testing.T) {
	schedTime := metav1.NewTime(time.Date(2026, 10, 30, 10, 0, 0, 0, time.UTC))
	rawPodName := testSecretNamePrefix + "train-pod-0"

	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "kwok-node-0",
			Labels: map[string]string{
				"instance":                          "gpu",
				"kubernetes.io/hostname":            "kwok-node-0",
				"cloud.google.com/gke-accelerator":  "nvidia-tesla-a100",
				"cloud.google.com/gke-cluster-name": testSecretValue,
			},
			Annotations: map[string]string{
				"kwok.x-k8s.io/node":                   "fake",
				"container.googleapis.com/instance_id": testSecretValue,
				"csi.volume.kubernetes.io/nodeid":      testSecretValue,
				"alpha.kubernetes.io/provided-node-ip": testSecretIP,
				corev1.LastAppliedConfigAnnotation:     testSecretValue,
			},
		},
		Spec: corev1.NodeSpec{
			PodCIDR:       testSecretCIDR,
			PodCIDRs:      []string{testSecretCIDR},
			ProviderID:    "gce://" + testSecretValue + "/us-central1-a/kwok-node-0",
			Unschedulable: false,
			Taints: []corev1.Taint{
				{Key: "kwok.x-k8s.io/node", Value: "fake", Effect: corev1.TaintEffectNoSchedule},
			},
		},
		Status: corev1.NodeStatus{
			Phase: corev1.NodeRunning,
			Capacity: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("8"),
				corev1.ResourceMemory: resource.MustParse("32Gi"),
			},
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("8"),
				corev1.ResourceMemory: resource.MustParse("32Gi"),
			},
			Conditions: []corev1.NodeCondition{
				{Type: corev1.NodeReady, Status: corev1.ConditionTrue, Reason: "KubeletReady"},
			},
			Images: []corev1.ContainerImage{
				{Names: []string{testSecretImage}, SizeBytes: 1024},
			},
			Addresses: []corev1.NodeAddress{
				{Type: corev1.NodeInternalIP, Address: testSecretIP},
				{Type: corev1.NodeInternalDNS, Address: testSecretValue},
			},
			NodeInfo: corev1.NodeSystemInfo{
				MachineID:  testSecretValue,
				SystemUUID: testSecretValue,
				BootID:     testSecretValue,
			},
			VolumesInUse: []corev1.UniqueVolumeName{corev1.UniqueVolumeName(testSecretValue)},
			VolumesAttached: []corev1.AttachedVolume{
				{Name: corev1.UniqueVolumeName(testSecretValue), DevicePath: "/dev/sdb"},
			},
		},
	}
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "ai-lab",
			Labels: map[string]string{"team": testSecretValue, "environment": "prod"},
			Annotations: map[string]string{
				"corp.internal/owner":              testSecretEmail,
				"k8s.io/ns-note":                   "keep-ns-annot",
				corev1.LastAppliedConfigAnnotation: testSecretValue,
			},
		},
		Status: corev1.NamespaceStatus{Phase: corev1.NamespaceActive},
	}
	runningPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      rawPodName,
			Namespace: "ai-lab",
			Labels:    map[string]string{"secret-label": testSecretValue},
			Annotations: map[string]string{
				"secret-annotation": testSecretValue,
			},
		},
		Spec: corev1.PodSpec{
			NodeName:         "kwok-node-0",
			ImagePullSecrets: []corev1.LocalObjectReference{{Name: testSecretValue}},
			Volumes:          []corev1.Volume{{Name: testSecretValue}},
			Containers: []corev1.Container{
				{
					Name:    "trainer",
					Image:   testSecretImage,
					Command: []string{"python", testSecretValue},
					Args:    []string{testSecretValue},
					Env:     []corev1.EnvVar{{Name: "API_KEY", Value: testSecretValue}},
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("4"),
							corev1.ResourceMemory: resource.MustParse("16Gi"),
						},
					},
				},
			},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			Conditions: []corev1.PodCondition{
				{
					Type:               corev1.PodScheduled,
					Status:             corev1.ConditionTrue,
					LastTransitionTime: schedTime,
				},
			},
		},
	}

	cq := &kueuev1beta2.ClusterQueue{
		ObjectMeta: metav1.ObjectMeta{
			Name: "ai-lab-cq",
			Annotations: map[string]string{
				"finance.corp.com/cost-center": testSecretValue,
				"kueue.x-k8s.io/cq-note":       "keep-cq-annot",
			},
		},
		Spec: kueuev1beta2.ClusterQueueSpec{
			CohortName: "main-cohort",
		},
		Status: kueuev1beta2.ClusterQueueStatus{
			AdmittedWorkloads: 5,
		},
	}
	cohort := &kueuev1beta2.Cohort{
		ObjectMeta: metav1.ObjectMeta{
			Name: "main-cohort",
			Labels: map[string]string{
				"team": testSecretValue,
				"tier": "shared",
			},
			Annotations: map[string]string{
				"finance.corp.com/cost-center":     testSecretValue,
				corev1.LastAppliedConfigAnnotation: testSecretValue,
				"kueue.x-k8s.io/cohort-note":       "keep-cohort-annot",
			},
		},
		Spec: kueuev1beta2.CohortSpec{
			ParentName: "root-cohort",
			FairSharing: &kueuev1beta2.FairSharing{
				Weight: ptr.To(resource.MustParse("2")),
			},
			ResourceGroups: []kueuev1beta2.ResourceGroup{
				{
					CoveredResources: []corev1.ResourceName{corev1.ResourceCPU},
					Flavors: []kueuev1beta2.FlavorQuotas{
						{
							Name: "default-flavor",
							Resources: []kueuev1beta2.ResourceQuota{
								{
									Name:           corev1.ResourceCPU,
									NominalQuota:   resource.MustParse("16"),
									BorrowingLimit: ptr.To(resource.MustParse("8")),
									LendingLimit:   ptr.To(resource.MustParse("4")),
								},
							},
						},
					},
				},
			},
		},
		Status: kueuev1beta2.CohortStatus{
			FairSharing: &kueuev1beta2.FairSharingStatus{
				WeightedShare: 100,
			},
		},
	}
	lq := &kueuev1beta2.LocalQueue{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "ai-lab-lq",
			Namespace: "ai-lab",
			Annotations: map[string]string{
				"corp.internal/owner": testSecretEmail,
			},
		},
		Spec: kueuev1beta2.LocalQueueSpec{
			ClusterQueue: "ai-lab-cq",
		},
		Status: kueuev1beta2.LocalQueueStatus{
			AdmittedWorkloads: 5,
		},
	}
	rf := &kueuev1beta2.ResourceFlavor{
		ObjectMeta: metav1.ObjectMeta{
			Name: "default-flavor",
			Annotations: map[string]string{
				"k8s.client-domain.com/owner": testSecretEmail,
			},
		},
		Spec: kueuev1beta2.ResourceFlavorSpec{
			NodeLabels: map[string]string{"instance": "gpu"},
		},
	}
	topo := &kueuev1beta2.Topology{
		ObjectMeta: metav1.ObjectMeta{
			Name: "default-topology",
			Annotations: map[string]string{
				"corp.internal/doc": testSecretValue,
			},
		},
		Spec: kueuev1beta2.TopologySpec{
			Levels: []kueuev1beta2.TopologyLevel{{NodeLabel: "kubernetes.io/hostname"}},
		},
	}
	wpc := &kueuev1beta2.WorkloadPriorityClass{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "high-priority",
			Labels: map[string]string{"team": testSecretValue},
			Annotations: map[string]string{
				"corp.internal/owner": testSecretEmail,
				"kueue.x-k8s.io/note": "keep-wpc-annot",
			},
		},
		Value:       1000,
		Description: testSecretValue,
	}
	runtimeClass := &nodev1.RuntimeClass{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "gvisor",
			Labels: map[string]string{"team": testSecretValue},
			Annotations: map[string]string{
				"corp.internal/owner": testSecretEmail,
				"k8s.io/rc-note":      "keep-rc-annot",
			},
		},
		Handler: "runsc",
		Overhead: &nodev1.Overhead{
			PodFixed: corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("250m"),
			},
		},
		Scheduling: &nodev1.Scheduling{
			NodeSelector: map[string]string{
				"instance":                          "gpu",
				"team":                              testSecretValue,
				"cloud.google.com/gke-cluster-name": testSecretValue,
			},
		},
	}

	kubeClient := kubefake.NewSimpleClientset(node, ns, runtimeClass, runningPod)
	kueueClient := kueuefake.NewSimpleClientset(cq, cohort, lq, rf, topo, wpc)
	scraper := newTestScraper(t, Config{HashNames: true}, kubeClient, kueueClient, nil)

	ctx := context.Background()
	scraper.ScrapeOnce(ctx)

	// Simulate watch deletion of the running pod.
	scraper.handlePodWatchEvent(watch.Deleted, runningPod)

	rawInfra, err := os.ReadFile(scraper.cfg.InfraFile)
	if err != nil {
		t.Fatalf("read infra.json: %v", err)
	}
	events := readJSONLines[map[string]any](t, rawInfra)

	if len(events) != 11 {
		t.Fatalf("expected 11 infra events (9 infra objects + 1 pod new + 1 pod deleted), got %d", len(events))
	}

	seenKinds := make(map[string]int)
	for _, ev := range events {
		if len(ev) != 3 {
			t.Errorf("expected InfraEvent to have strictly 3 top-level keys (timestamp, eventType, payload), got %v", ev)
		}
		evType := ev["eventType"].(string)
		if evType == "" || evType[0] < 'A' || evType[0] > 'Z' {
			t.Errorf("expected eventType to start with uppercase letter, got %q", evType)
		}
		payload := ev["payload"].(map[string]any)
		kind := payload["kind"].(string)
		seenKinds[kind]++

		switch kind {
		case "Node":
			meta := payload["metadata"].(map[string]any)
			name := meta["name"].(string)
			if name != "kwok-node-0" {
				t.Errorf("Node name must not be hashed, got %q", name)
			}
			status, hasStatus := payload["status"].(map[string]any)
			if !hasStatus {
				t.Errorf("Node payload must include status")
			} else {
				if _, hasNodeInfo := status["nodeInfo"]; hasNodeInfo {
					t.Errorf("Node payload status must NOT include zero-valued nodeInfo, got %v", status["nodeInfo"])
				}
				if _, hasDaemonEndpoints := status["daemonEndpoints"]; hasDaemonEndpoints {
					t.Errorf("Node payload status must NOT include zero-valued daemonEndpoints, got %v", status["daemonEndpoints"])
				}
			}
		case "Namespace", "RuntimeClass", "ClusterQueue", "Cohort", "LocalQueue", "ResourceFlavor", "Topology", "WorkloadPriorityClass":
			meta := payload["metadata"].(map[string]any)
			name := meta["name"].(string)
			if _, hasStatus := payload["status"]; hasStatus {
				t.Errorf("%s payload must NOT include status", kind)
			}
			if strings.HasPrefix(name, "h-") && len(name) == 34 {
				t.Errorf("%s name must not be hashed, got %q", kind, name)
			}
			if kind == "WorkloadPriorityClass" {
				if gotVal, _ := payload["value"].(float64); gotVal != 1000 {
					t.Errorf("WorkloadPriorityClass expected value=1000, got %v", payload["value"])
				}
				if _, hasDesc := payload["description"]; hasDesc {
					t.Errorf("WorkloadPriorityClass must strip free-form description, got %v", payload["description"])
				}
			}
			if kind == "RuntimeClass" {
				if payload["handler"] != "runsc" {
					t.Errorf("RuntimeClass expected handler=runsc, got %v", payload["handler"])
				}
			}
		case "Pod":
			name := payload["name"].(string)
			expectedHash := scraper.hasher.HashName(rawPodName)
			if name != expectedHash {
				t.Errorf("Pod name should be HMAC-SHA256 hashed to %q, got %q", expectedHash, name)
			}
			if payload["placement"] != "kwok-node-0" {
				t.Errorf("Pod placement must be kwok-node-0 (unhashed), got %v", payload["placement"])
			}
			// Ensure NO forbidden fields exist in Pod payload.
			for _, forbidden := range []string{"spec", "status", "containers", "volumes", "secrets", "annotations", "labels", "command", "args", "env"} {
				if _, exists := payload[forbidden]; exists {
					t.Errorf("Pod payload must not contain %q", forbidden)
				}
			}
			if evType == string(EventDeleted) && payload["deletionTime"] == nil {
				t.Errorf("Deleted Pod event must record deletionTime")
			}
		}
	}

	// Ensure none of the predefined sensitive sentinel constants leaked anywhere into infra.json.
	infraStr := string(rawInfra)
	for _, secret := range testForbiddenSubstrings {
		if strings.Contains(infraStr, secret) {
			t.Errorf("infra.json leaked sensitive information %q:\n%s", secret, infraStr)
		}
	}

	// Ensure scheduling-relevant Node/Namespace/Cohort/RuntimeClass/WorkloadPriorityClass fields and allowed annotations WERE preserved in infra.json.
	for _, expected := range []string{
		"kwok.x-k8s.io/node",
		"nvidia-tesla-a100",
		"KubeletReady",
		"keep-ns-annot",
		"keep-cq-annot",
		"keep-cohort-annot",
		"root-cohort",
		"keep-wpc-annot",
		"keep-rc-annot",
		"high-priority",
		"gvisor",
		"runsc",
		`"environment":"prod"`,
		`"team":"` + scraper.hasher.HashName(testSecretValue) + `"`,
	} {
		if !strings.Contains(infraStr, expected) {
			t.Errorf("infra.json missing expected sanitized field/value %q:\n%s", expected, infraStr)
		}
	}
	for _, k := range []string{"Node", "Namespace", "RuntimeClass", "ClusterQueue", "Cohort", "LocalQueue", "ResourceFlavor", "Topology", "WorkloadPriorityClass"} {
		if seenKinds[k] != 1 {
			t.Errorf("expected 1 %s event in infra.json, got %d", k, seenKinds[k])
		}
	}
	if strings.Contains(infraStr, `"nodeInfo"`) || strings.Contains(infraStr, `"daemonEndpoints"`) {
		t.Errorf("infra.json must not contain zero-valued nodeInfo or daemonEndpoints:\n%s", infraStr)
	}
}

func TestWorkflowsSanitizationAndRecording(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = leaderworkersetv1.AddToScheme(scheme)
	_ = rayv1.AddToScheme(scheme)
	dynClient := dynamicfake.NewSimpleDynamicClient(scheme)

	scraper := newTestScraper(t, Config{
		HashNames:       true,
		ExtraHashLabels: []string{"corp.io/custom-hashed"},
	}, nil, nil, dynClient)

	createTime := metav1.NewTime(time.Date(2026, 10, 30, 10, 5, 0, 0, time.UTC))

	secretPodTemplate := corev1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{
			Annotations: map[string]string{
				"kueue-optimizer.gke.io/pod-execution-time-seconds": "20",
				"corp.internal/secret-note":                         testSecretValue,
			},
			Labels: map[string]string{
				KueueQueueLabel:         "team-a-lq",
				"owner":                 testSecretEmail,
				"team":                  testSecretValue,
				"customer":              testSecretValue,
				"corp.io/custom-hashed": testSecretValue,
			},
		},
		Spec: corev1.PodSpec{
			ServiceAccountName:       testSecretValue,
			DeprecatedServiceAccount: testSecretValue,
			Hostname:                 testSecretValue,
			HostnameOverride:         ptr.To(testSecretValue),
			Subdomain:                testSecretValue,
			Volumes:                  []corev1.Volume{{Name: testSecretValue}},
			ImagePullSecrets:         []corev1.LocalObjectReference{{Name: testSecretValue}},
			Containers: []corev1.Container{
				{
					Name:         "worker",
					Image:        testSecretImage,
					Command:      []string{testSecretValue},
					Args:         []string{testSecretValue},
					Env:          []corev1.EnvVar{{Name: "API_KEY", Value: testSecretValue}},
					EnvFrom:      []corev1.EnvFromSource{{Prefix: testSecretValue}},
					VolumeMounts: []corev1.VolumeMount{{Name: testSecretValue, MountPath: "/mnt"}},
					LivenessProbe: &corev1.Probe{
						ProbeHandler: corev1.ProbeHandler{
							Exec: &corev1.ExecAction{Command: []string{testSecretValue}},
						},
					},
					ReadinessProbe: &corev1.Probe{
						ProbeHandler: corev1.ProbeHandler{
							HTTPGet: &corev1.HTTPGetAction{
								HTTPHeaders: []corev1.HTTPHeader{{Name: "Authorization", Value: testSecretValue}},
							},
						},
					},
					StartupProbe: &corev1.Probe{
						ProbeHandler: corev1.ProbeHandler{
							Exec: &corev1.ExecAction{Command: []string{testSecretValue}},
						},
					},
					Lifecycle: &corev1.Lifecycle{
						PostStart: &corev1.LifecycleHandler{
							Exec: &corev1.ExecAction{Command: []string{testSecretValue}},
						},
						PreStop: &corev1.LifecycleHandler{
							Exec: &corev1.ExecAction{Command: []string{testSecretValue}},
						},
					},
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU: resource.MustParse("2"),
						},
					},
				},
			},
		},
	}

	// 1. Job
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:              testSecretNamePrefix + "batch-job",
			Namespace:         "ai-lab",
			CreationTimestamp: createTime,
			Labels:            map[string]string{KueueQueueLabel: "team-a-lq"},
			Annotations: map[string]string{
				"business.org/project":             testSecretValue,
				"k8s.client-domain.com/owner":      testSecretEmail,
				"kubernetes.io/change-cause":       "kubectl apply -f " + testSecretValue + " --record",
				corev1.LastAppliedConfigAnnotation: `{"apiVersion":"batch/v1","kind":"Job","metadata":{"annotations":{"k8s.client-domain.com/owner":"` + testSecretEmail + `"}},"spec":{"template":{"spec":{"containers":[{"image":"` + testSecretImage + `","env":[{"name":"API_SECRET","value":"` + testSecretValue + `"}]}]}}}}`,
				"k8s.io/keep-me":                   "true",
			},
		},
		Spec: batchv1.JobSpec{
			Template: secretPodTemplate,
		},
	}
	scraper.handleJobWatchEvent(watch.Added, job)

	// 2. JobSet
	js := &jobsetv1alpha2.JobSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:              testSecretNamePrefix + "jobset",
			Namespace:         "ai-lab",
			CreationTimestamp: createTime,
			Labels:            map[string]string{KueueQueueLabel: "team-a-lq"},
			Annotations: map[string]string{
				"business.org/owner":                  testSecretEmail,
				"kueue-optimizer.gke.io/pod-count":    "4",
				"kueue.x-k8s.io/workload-slice-name":  testSecretNamePrefix + "jobset",
				KueueWorkloadSliceReplacementForAnnot: testSecretNamePrefix + "old-jobset",
			},
		},
		Spec: jobsetv1alpha2.JobSetSpec{
			VolumeClaimPolicies: []jobsetv1alpha2.VolumeClaimPolicy{{}},
			Network: &jobsetv1alpha2.Network{
				EnableDNSHostnames: ptr.To(true),
				Subdomain:          testSecretNamePrefix + "custom-subdomain",
			},
			ReplicatedJobs: []jobsetv1alpha2.ReplicatedJob{
				{
					Name:     "workers",
					Replicas: 1,
					Template: batchv1.JobTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{
							Annotations: map[string]string{
								"business.corp/custom": testSecretValue,
								"kubernetes.io/info":   "keep-me",
							},
						},
						Spec: batchv1.JobSpec{
							Template: secretPodTemplate,
						},
					},
				},
			},
		},
	}
	scraper.handleJobSetWatchEvent(watch.Added, js)

	// 3. LeaderWorkerSet
	lws := &leaderworkersetv1.LeaderWorkerSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:              testSecretNamePrefix + "lws",
			Namespace:         "ai-lab",
			CreationTimestamp: createTime,
			Labels:            map[string]string{KueueQueueLabel: "team-a-lq"},
		},
		Spec: leaderworkersetv1.LeaderWorkerSetSpec{
			Replicas: ptr.To[int32](2),
			LeaderWorkerTemplate: leaderworkersetv1.LeaderWorkerTemplate{
				LeaderTemplate:       secretPodTemplate.DeepCopy(),
				WorkerTemplate:       secretPodTemplate,
				VolumeClaimTemplates: []corev1.PersistentVolumeClaim{{ObjectMeta: metav1.ObjectMeta{Name: testSecretValue}}},
			},
		},
	}
	scraper.handleLeaderWorkerSetWatchEvent(watch.Added, lws)

	// 4. Deployment
	deployTpl := secretPodTemplate
	deployTpl.Labels = map[string]string{
		KueueQueueLabel:          "team-a-lq",
		"app":                    testSecretNamePrefix + "deployment",
		"app.kubernetes.io/name": testSecretNamePrefix + "deployment",
		"owner":                  testSecretEmail,
		"corp.io/custom-hashed":  testSecretValue,
	}
	deployTpl.Spec.TopologySpreadConstraints = []corev1.TopologySpreadConstraint{
		{
			MaxSkew:           1,
			TopologyKey:       "kubernetes.io/hostname",
			WhenUnsatisfiable: corev1.DoNotSchedule,
			LabelSelector: &metav1.LabelSelector{
				MatchLabels: map[string]string{
					"app":   testSecretNamePrefix + "deployment",
					"owner": testSecretEmail,
				},
			},
		},
	}
	deploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:              testSecretNamePrefix + "deployment",
			Namespace:         "ai-lab",
			CreationTimestamp: createTime,
			Labels: map[string]string{
				KueueQueueLabel:          "team-a-lq",
				"app":                    testSecretNamePrefix + "deployment",
				"app.kubernetes.io/name": testSecretNamePrefix + "deployment",
				"customer":               testSecretValue,
			},
		},
		Spec: appsv1.DeploymentSpec{
			Selector: &metav1.LabelSelector{
				MatchLabels: map[string]string{
					"app":   testSecretNamePrefix + "deployment",
					"owner": testSecretEmail,
				},
			},
			Template: deployTpl,
		},
	}
	scraper.handleDeploymentWatchEvent(watch.Added, deploy)

	// 5. RayJob
	rj := &rayv1.RayJob{
		ObjectMeta: metav1.ObjectMeta{
			Name:              testSecretNamePrefix + "rayjob",
			Namespace:         "ai-lab",
			CreationTimestamp: createTime,
			Labels:            map[string]string{KueueQueueLabel: "team-a-lq"},
		},
		Spec: rayv1.RayJobSpec{
			Entrypoint:           testSecretValue,
			RuntimeEnvYAML:       testSecretValue,
			JobId:                testSecretNamePrefix + "custom-job-id",
			Metadata:             map[string]string{"owner": testSecretEmail},
			ClusterSelector:      map[string]string{"ray.io/cluster": testSecretNamePrefix + "raycluster", "owner": testSecretEmail},
			SubmitterPodTemplate: secretPodTemplate.DeepCopy(),
			RayClusterSpec: &rayv1.RayClusterSpec{
				AutoscalerOptions: &rayv1.AutoscalerOptions{
					Image:        ptr.To(testSecretImage),
					Command:      []string{testSecretValue},
					Args:         []string{testSecretValue},
					Env:          []corev1.EnvVar{{Name: "TOKEN", Value: testSecretValue}},
					EnvFrom:      []corev1.EnvFromSource{{Prefix: testSecretValue}},
					VolumeMounts: []corev1.VolumeMount{{Name: testSecretValue, MountPath: "/mnt"}},
					Resources: &corev1.ResourceRequirements{
						Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("500m")},
					},
				},
				HistoryServerOptions: &rayv1.HistoryServerOptions{
					CollectorOptions: &rayv1.CollectorOptions{
						Image: ptr.To(testSecretImage),
						Env:   []corev1.EnvVar{{Name: "COLLECTOR_KEY", Value: testSecretValue}},
					},
				},
				GcsFaultToleranceOptions: &rayv1.GcsFaultToleranceOptions{
					RedisAddress:             testSecretIP + ":6379",
					ExternalStorageNamespace: testSecretValue,
					RedisUsername:            &rayv1.RedisCredential{Value: testSecretValue},
					RedisPassword:            &rayv1.RedisCredential{Value: testSecretValue},
				},
				AuthOptions: &rayv1.AuthOptions{
					Mode:       rayv1.AuthModeToken,
					SecretName: ptr.To(testSecretValue),
				},
				HeadGroupSpec: rayv1.HeadGroupSpec{
					Labels:        map[string]string{"owner": testSecretEmail, "corp.io/custom-hashed": testSecretValue},
					EnableIngress: ptr.To(true),
					IngressOptions: &rayv1.IngressOptions{
						Host: ptr.To(testSecretValue),
						Path: ptr.To("/" + testSecretValue),
						TLS:  []networkingv1.IngressTLS{{Hosts: []string{testSecretValue}, SecretName: testSecretValue}},
					},
					HeadService: &corev1.Service{
						ObjectMeta: metav1.ObjectMeta{Name: testSecretNamePrefix + "ray-head-svc"},
						Spec: corev1.ServiceSpec{
							Selector:                 map[string]string{"ray.io/cluster": testSecretNamePrefix + "raycluster", "owner": testSecretEmail},
							ClusterIP:                testSecretIP,
							ClusterIPs:               []string{testSecretIP},
							ExternalIPs:              []string{testSecretIP},
							LoadBalancerIP:           testSecretIP,
							LoadBalancerSourceRanges: []string{testSecretCIDR},
							ExternalName:             testSecretValue,
						},
					},
					RayStartParams: map[string]string{
						testSecretValue:  "1",
						"redis-password": testSecretValue,
					},
					Template: secretPodTemplate,
				},
			},
		},
	}
	scraper.handleRayJobWatchEvent(watch.Added, rj)

	// 6. RayCluster (including headless HeadService with ClusterIP="None" preserved)
	rc := &rayv1.RayCluster{
		ObjectMeta: metav1.ObjectMeta{
			Name:              testSecretNamePrefix + "raycluster",
			Namespace:         "ai-lab",
			CreationTimestamp: createTime,
			Labels:            map[string]string{KueueQueueLabel: "team-a-lq"},
		},
		Spec: rayv1.RayClusterSpec{
			HeadGroupSpec: rayv1.HeadGroupSpec{
				Labels:         map[string]string{"owner": testSecretEmail},
				RayStartParams: map[string]string{"redis-password": testSecretValue},
				HeadService: &corev1.Service{
					ObjectMeta: metav1.ObjectMeta{Name: testSecretNamePrefix + "headless-svc"},
					Spec: corev1.ServiceSpec{
						ClusterIP:  corev1.ClusterIPNone,
						ClusterIPs: []string{corev1.ClusterIPNone},
					},
				},
				Template: secretPodTemplate,
			},
			WorkerGroupSpecs: []rayv1.WorkerGroupSpec{
				{
					GroupName:      "gpu-group",
					Labels:         map[string]string{"team": testSecretValue},
					RayStartParams: map[string]string{"token": testSecretValue},
					Template:       secretPodTemplate,
				},
			},
		},
	}
	scraper.handleRayClusterWatchEvent(watch.Added, rc)

	// 7. Standalone Kueue-managed Pod (should be recorded) vs Job-owned Pod (should NOT be recorded in workflows.json)
	standalonePod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              testSecretNamePrefix + "standalone-kueue-pod",
			Namespace:         "ai-lab",
			CreationTimestamp: createTime,
			Labels:            map[string]string{KueueQueueLabel: "team-a-lq"},
			Annotations:       secretPodTemplate.Annotations,
		},
		Spec: secretPodTemplate.Spec,
	}
	scraper.handlePodWatchEvent(watch.Added, standalonePod)

	jobOwnedPod := standalonePod.DeepCopy()
	jobOwnedPod.Name = testSecretNamePrefix + "job-owned-pod"
	jobOwnedPod.OwnerReferences = []metav1.OwnerReference{
		{APIVersion: "batch/v1", Kind: "Job", Name: testSecretNamePrefix + "batch-job"},
	}
	scraper.handlePodWatchEvent(watch.Added, jobOwnedPod)

	// Also verify unstructured conversion for Dynamic watchers (LWS, RayJob, RayCluster).
	uMap, _ := runtime.DefaultUnstructuredConverter.ToUnstructured(lws)
	scraper.handleLeaderWorkerSetUnstructured(watch.Modified, &unstructured.Unstructured{Object: uMap})

	rawWorkflows, err := os.ReadFile(scraper.cfg.WorkflowsFile)
	if err != nil {
		t.Fatalf("read workflows.json: %v", err)
	}
	wfEvents := readJSONLines[WorkflowEvent](t, rawWorkflows)

	if len(wfEvents) != 7 {
		t.Fatalf("expected 7 workflow events (Job, JobSet, LWS, Deployment, RayJob, RayCluster, standalone Pod), got %d", len(wfEvents))
	}

	for _, ev := range wfEvents {
		if ev.EventType == "" || ev.EventType[0] < 'A' || ev.EventType[0] > 'Z' {
			t.Errorf("expected eventType to start with uppercase letter, got %q", ev.EventType)
		}
		if ev.WorkloadState != WorkloadStateAdmitted && ev.WorkloadState != WorkloadStateAdmissionInProgress && ev.WorkloadState != WorkloadStateNotAdmitted {
			t.Errorf("%s expected valid workloadState, got %q", ev.Payload.ObjectKind, ev.WorkloadState)
		}
		if ev.Payload.LocalQueueName != "team-a-lq" {
			t.Errorf("%s expected localQueueName 'team-a-lq', got %q", ev.Payload.ObjectKind, ev.Payload.LocalQueueName)
		}
		if ev.Payload.CreationTime.IsZero() {
			t.Errorf("%s expected non-zero creationTime", ev.Payload.ObjectKind)
		}
		if len(ev.Payload.Name) != 34 || !strings.HasPrefix(ev.Payload.Name, "h-") {
			t.Errorf("%s expected 34-char h-<32-hex> HMAC-SHA256 hashed name, got %q", ev.Payload.ObjectKind, ev.Payload.Name)
		}
	}

	wfStr := string(rawWorkflows)
	// Verify none of the predefined sensitive sentinel constants or raw names leaked into workflows.json.
	for _, secret := range testForbiddenSubstrings {
		if strings.Contains(wfStr, secret) {
			t.Errorf("workflows.json leaked sensitive information %q:\n%s", secret, wfStr)
		}
	}

	// Verify pause image and k8s/kubernetes/k8s-x annotations WERE preserved.
	for _, expected := range []string{
		DefaultPauseImage,
		"kueue-optimizer.gke.io/pod-execution-time-seconds",
		"k8s.io/keep-me",
		"kubernetes.io/info",
		"team-a-lq",
		`"clusterIP":"None"`,
	} {
		if !strings.Contains(wfStr, expected) {
			t.Errorf("workflows.json missing expected sanitized value %q:\n%s", expected, wfStr)
		}
	}
}

func TestWorkloadExecutionTimeTracking(t *testing.T) {
	scraper := newTestScraper(t, Config{HashNames: true}, nil, nil, nil)

	t0 := time.Date(2026, 10, 30, 10, 0, 0, 0, time.UTC)
	tAdmit1 := t0.Add(5 * time.Second)
	tPreempt := t0.Add(20 * time.Second) // 15s partial execution
	tAdmit2 := t0.Add(30 * time.Second)
	tFinish := t0.Add(75 * time.Second) // 45s full execution

	wl := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "jobset-train-01-wl",
			Namespace:         "ai-lab",
			CreationTimestamp: metav1.NewTime(t0),
			OwnerReferences: []metav1.OwnerReference{
				{
					APIVersion: "jobset.x-k8s.io/v1alpha2",
					Kind:       "JobSet",
					Name:       "jobset-train-01",
					Controller: ptr.To(true),
				},
			},
		},
		Spec: kueuev1beta2.WorkloadSpec{
			QueueName: "ai-lab-lq",
		},
		Status: kueuev1beta2.WorkloadStatus{
			Admission: &kueuev1beta2.Admission{
				ClusterQueue: "ai-lab-cq",
			},
			Conditions: []metav1.Condition{
				{
					Type:               kueuev1beta2.WorkloadAdmitted,
					Status:             metav1.ConditionTrue,
					Reason:             "Admitted",
					LastTransitionTime: metav1.NewTime(tAdmit1),
				},
			},
		},
	}

	// 1. Workload gets admitted.
	scraper.handleWorkloadWatchEvent(watch.Added, wl)

	// 2. Workload gets preempted after 15s.
	wlPreempted := wl.DeepCopy()
	wlPreempted.Status.Conditions = []metav1.Condition{
		{
			Type:               kueuev1beta2.WorkloadAdmitted,
			Status:             metav1.ConditionFalse,
			Reason:             "NoReservation",
			LastTransitionTime: metav1.NewTime(tPreempt),
		},
		{
			Type:               kueuev1beta2.WorkloadPreempted,
			Status:             metav1.ConditionTrue,
			Reason:             kueuev1beta2.InClusterQueueReason,
			Message:            "Preempted by higher-priority workload",
			LastTransitionTime: metav1.NewTime(tPreempt),
		},
	}
	scraper.handleWorkloadWatchEvent(watch.Modified, wlPreempted)

	// 3. Workload gets re-admitted at tAdmit2.
	wlReadmitted := wl.DeepCopy()
	wlReadmitted.Status.Conditions = []metav1.Condition{
		{
			Type:               kueuev1beta2.WorkloadAdmitted,
			Status:             metav1.ConditionTrue,
			Reason:             "Admitted",
			LastTransitionTime: metav1.NewTime(tAdmit2),
		},
	}
	scraper.handleWorkloadWatchEvent(watch.Modified, wlReadmitted)

	// 4. Workload finishes without preemption at tFinish (45s execution).
	wlFinished := wlReadmitted.DeepCopy()
	wlFinished.Status.Conditions = append(wlFinished.Status.Conditions, metav1.Condition{
		Type:               kueuev1beta2.WorkloadFinished,
		Status:             metav1.ConditionTrue,
		Reason:             kueuev1beta2.WorkloadFinishedReasonSucceeded,
		Message:            "JobSet completed successfully",
		LastTransitionTime: metav1.NewTime(tFinish),
	})
	scraper.handleWorkloadWatchEvent(watch.Modified, wlFinished)

	// 5. Subsequent metadata/finalizer update on finished workload must NOT re-emit Admitted.
	scraper.handleWorkloadWatchEvent(watch.Modified, wlFinished)

	rawExec, err := os.ReadFile(scraper.cfg.ExecutionTimeFile)
	if err != nil {
		t.Fatalf("read execution-time.json: %v", err)
	}
	execEvents := readJSONLines[ExecutionTimeEvent](t, rawExec)

	if len(execEvents) != 4 {
		t.Fatalf("expected 4 execution-time events (Admitted, PartialExecution, Admitted, FullExecution), got %d", len(execEvents))
	}

	if execEvents[0].EventType != ExecutionEventAdmitted || execEvents[0].WorkloadState != WorkloadStateAdmitted {
		t.Errorf("event[0] expected Admitted with workloadState=Admitted, got %+v", execEvents[0])
	}
	if execEvents[1].EventType != ExecutionEventPartial || execEvents[1].WorkloadState != WorkloadStateNotAdmitted || execEvents[1].Payload.ExecutionType != "Partial" || !execEvents[1].Payload.Preempted {
		t.Errorf("event[1] expected PartialExecution with workloadState=NotAdmitted and preempted=true, got %+v", execEvents[1])
	}
	if execEvents[1].Payload.ExecutionDurationSeconds == nil || *execEvents[1].Payload.ExecutionDurationSeconds != 15.0 {
		t.Errorf("event[1] expected 15s partial execution duration, got %v", execEvents[1].Payload.ExecutionDurationSeconds)
	}
	if execEvents[2].EventType != ExecutionEventAdmitted || execEvents[2].WorkloadState != WorkloadStateAdmitted {
		t.Errorf("event[2] expected second Admitted event with workloadState=Admitted, got %+v", execEvents[2])
	}
	if execEvents[3].EventType != ExecutionEventFull || execEvents[3].WorkloadState != WorkloadStateAdmitted || execEvents[3].Payload.ExecutionType != "Full" || execEvents[3].Payload.Preempted {
		t.Errorf("event[3] expected FullExecution with workloadState=Admitted and preempted=false, got %+v", execEvents[3])
	}
	if execEvents[3].Payload.ExecutionDurationSeconds == nil || *execEvents[3].Payload.ExecutionDurationSeconds != 45.0 {
		t.Errorf("event[3] expected 45s full execution duration, got %v", execEvents[3].Payload.ExecutionDurationSeconds)
	}

	// Verify workload and owner names are hashed, while namespace and queue names are unhashed.
	for _, ev := range execEvents {
		if ev.EventType == "" || ev.EventType[0] < 'A' || ev.EventType[0] > 'Z' {
			t.Errorf("expected eventType to start with uppercase letter, got %q", ev.EventType)
		}
		if ev.Payload.WorkloadName != scraper.hasher.HashName("jobset-train-01-wl") {
			t.Errorf("expected hashed workloadName, got %q", ev.Payload.WorkloadName)
		}
		if ev.Payload.OwnerName != scraper.hasher.HashName("jobset-train-01") {
			t.Errorf("expected hashed ownerName, got %q", ev.Payload.OwnerName)
		}
		if ev.Payload.Namespace != "ai-lab" || ev.Payload.LocalQueueName != "ai-lab-lq" || ev.Payload.ClusterQueueName != "ai-lab-cq" {
			t.Errorf("expected unhashed namespace/queues, got ns=%q lq=%q cq=%q", ev.Payload.Namespace, ev.Payload.LocalQueueName, ev.Payload.ClusterQueueName)
		}
	}

	// Verify workflow state progression: NotAdmitted -> AdmissionInProgress -> Admitted.
	jsSuspended := &jobsetv1alpha2.JobSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "jobset-state-test",
			Namespace:         "ai-lab",
			CreationTimestamp: metav1.NewTime(t0),
			Labels:            map[string]string{KueueQueueLabel: "ai-lab-lq"},
		},
		Spec: jobsetv1alpha2.JobSetSpec{
			Suspend: ptr.To(true),
		},
	}
	scraper.handleJobSetWatchEvent(watch.Added, jsSuspended)

	jsUnsuspended := jsSuspended.DeepCopy()
	jsUnsuspended.Spec.Suspend = ptr.To(false)
	scraper.handleJobSetWatchEvent(watch.Modified, jsUnsuspended)

	childJobSuspended := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "jobset-state-test-workers-0",
			Namespace:         "ai-lab",
			CreationTimestamp: metav1.NewTime(t0),
			OwnerReferences: []metav1.OwnerReference{
				{APIVersion: "jobset.x-k8s.io/v1alpha2", Kind: "JobSet", Name: "jobset-state-test"},
			},
		},
		Spec: batchv1.JobSpec{
			Suspend: ptr.To(true),
		},
	}
	scraper.handleJobWatchEvent(watch.Added, childJobSuspended)

	childJobUnsuspended := childJobSuspended.DeepCopy()
	childJobUnsuspended.Spec.Suspend = ptr.To(false)
	scraper.handleJobWatchEvent(watch.Modified, childJobUnsuspended)

	rawWf, err := os.ReadFile(scraper.cfg.WorkflowsFile)
	if err != nil {
		t.Fatalf("read workflows.json: %v", err)
	}
	wfEvents := readJSONLines[WorkflowEvent](t, rawWf)
	if len(wfEvents) != 4 {
		t.Fatalf("expected 4 workflow events, got %d", len(wfEvents))
	}
	expectedStates := []WorkloadState{
		WorkloadStateNotAdmitted,
		WorkloadStateAdmitted,
		WorkloadStateAdmissionInProgress,
		WorkloadStateAdmitted,
	}
	for i, want := range expectedStates {
		if wfEvents[i].WorkloadState != want {
			t.Errorf("wfEvents[%d] expected workloadState=%q, got %q", i, want, wfEvents[i].WorkloadState)
		}
	}
}

func TestParseFlags(t *testing.T) {
	var errBuf bytes.Buffer
	cfg, qps, burst, err := parseFlags("cluster-scraper", []string{
		"--output-dir", "./traces/run-basic-dev",
		"--kubeconfig", "/tmp/test-kubeconfig",
		"-n", "15",
		"--duration", "5m",
		"--sha256-names",
		"--extra-hash-labels", "Corp.IO/Custom-Hashed, billing-code",
		"--extra-hash-labels", "extra-tag",
		"--qps", "150",
		"--burst", "300",
	}, &errBuf)
	if err != nil {
		t.Fatalf("parseFlags returned unexpected error: %v", err)
	}
	if !slices.Equal(cfg.ExtraHashLabels, []string{"corp.io/custom-hashed", "billing-code", "extra-tag"}) {
		t.Errorf("unexpected ExtraHashLabels: %v", cfg.ExtraHashLabels)
	}
	if cfg.Kubeconfig != "/tmp/test-kubeconfig" {
		t.Errorf("expected Kubeconfig=/tmp/test-kubeconfig, got %q", cfg.Kubeconfig)
	}
	if cfg.Interval != 15*time.Second {
		t.Errorf("expected Interval=15s, got %s", cfg.Interval)
	}
	if cfg.Duration != 5*time.Minute {
		t.Errorf("expected Duration=5m, got %s", cfg.Duration)
	}
	if !cfg.HashNames {
		t.Errorf("expected HashNames=true when --sha256-names is set")
	}
	if cfg.InfraFile != filepath.Join("traces", "run-basic-dev", "infra.json") {
		t.Errorf("unexpected InfraFile: %q", cfg.InfraFile)
	}
	if cfg.WorkflowsFile != filepath.Join("traces", "run-basic-dev", "workflows.json") {
		t.Errorf("unexpected WorkflowsFile: %q", cfg.WorkflowsFile)
	}
	if cfg.ExecutionTimeFile != filepath.Join("traces", "run-basic-dev", "execution-time.json") {
		t.Errorf("unexpected ExecutionTimeFile: %q", cfg.ExecutionTimeFile)
	}
	if qps != 150.0 || burst != 300 {
		t.Errorf("expected qps=150, burst=300; got qps=%v, burst=%d", qps, burst)
	}

	// Verify --extra-hash-labels without --hash-names returns an error.
	errBuf.Reset()
	_, _, _, err = parseFlags("cluster-scraper", []string{"--extra-hash-labels", "corp.io/team"}, &errBuf)
	if err == nil {
		t.Errorf("expected error when --extra-hash-labels is set without --hash-names")
	}

	// Verify --help returns flag.ErrHelp cleanly without panicking.
	errBuf.Reset()
	_, _, _, err = parseFlags("cluster-scraper", []string{"--help"}, &errBuf)
	if !errors.Is(err, flag.ErrHelp) {
		t.Errorf("expected flag.ErrHelp on --help, got %v", err)
	}

	// Verify invalid interval returns an error and writes message to errOut.
	errBuf.Reset()
	_, _, _, err = parseFlags("cluster-scraper", []string{"--interval", "-5s"}, &errBuf)
	if err == nil {
		t.Errorf("expected error for negative interval, got nil")
	}
}

func TestScraperUsesNoopHasherWhenHashNamesDisabled(t *testing.T) {
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "ai-lab",
			Labels: map[string]string{"team": "research-alpha"},
		},
	}
	scraper := newTestScraper(t, Config{HashNames: false}, kubefake.NewSimpleClientset(ns), nil, nil)
	scraper.ScrapeOnce(context.Background())

	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "plain-job-name",
			Namespace: "ai-lab",
			Labels: map[string]string{
				KueueQueueLabel: "team-a-lq",
				"team":          "research-alpha",
				"app":           "plain-job-name",
			},
		},
		Spec: batchv1.JobSpec{
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: "main", Image: testSecretImage}},
				},
			},
		},
	}
	scraper.handleJobWatchEvent(watch.Added, job)

	rawInfra, _ := os.ReadFile(scraper.cfg.InfraFile)
	if !strings.Contains(string(rawInfra), `"team":"research-alpha"`) {
		t.Errorf("expected plain label value in infra.json when HashNames=false, got:\n%s", string(rawInfra))
	}
	rawWf, _ := os.ReadFile(scraper.cfg.WorkflowsFile)
	for _, want := range []string{`"name":"plain-job-name"`, `"team":"research-alpha"`, `"app":"plain-job-name"`} {
		if !strings.Contains(string(rawWf), want) {
			t.Errorf("expected %s in workflows.json when HashNames=false, got:\n%s", want, string(rawWf))
		}
	}
	if strings.Contains(string(rawWf), testSecretImage) {
		t.Errorf("container image must still be replaced with pause image even when HashNames=false")
	}
}

func TestCanonicalDigestIgnoresResourceVersion(t *testing.T) {
	nodeV1 := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "kwok-node-0",
			ResourceVersion: "100",
			Labels:          map[string]string{"role": "worker"},
		},
		Spec: corev1.NodeSpec{PodCIDR: "10.0.0.0/24"},
	}
	nodeV2 := nodeV1.DeepCopy()
	nodeV2.ResourceVersion = "205"

	hasher := NewSensitiveDataHasher(nil, nil)
	payloadV1 := SanitizeNode(nodeV1, hasher)
	payloadV2 := SanitizeNode(nodeV2, hasher)

	digestV1 := canonicalDigest(payloadV1)
	digestV2 := canonicalDigest(payloadV2)
	if digestV1 == "" {
		t.Fatalf("expected non-empty digest")
	}
	if digestV1 != digestV2 {
		t.Errorf("expected identical digest when only metadata.resourceVersion changes: got %q vs %q", digestV1, digestV2)
	}

	// Verify that changing a non-resourceVersion field changes the digest.
	nodeV3 := nodeV2.DeepCopy()
	nodeV3.Labels["role"] = "gpu-worker"
	digestV3 := canonicalDigest(SanitizeNode(nodeV3, hasher))
	if digestV3 == digestV1 {
		t.Errorf("expected digest to change when metadata.labels changes")
	}
}

func TestCohortScrapeLifecycle(t *testing.T) {
	const (
		initialCohortWeight = "2"
		updatedCohortWeight = "5"
	)

	cohort := &kueuev1beta2.Cohort{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "main-cohort",
			ResourceVersion: "1",
			ManagedFields: []metav1.ManagedFieldsEntry{
				{Manager: "kueue-controller", Operation: metav1.ManagedFieldsOperationApply},
			},
			Labels: map[string]string{
				"team":             testSecretValue,
				"corp.io/org-unit": testSecretValue,
				"tier":             "shared",
			},
			Annotations: map[string]string{
				"corp.internal/owner":              testSecretEmail,
				corev1.LastAppliedConfigAnnotation: testSecretValue,
				"kueue.x-k8s.io/cohort-note":       "keep-cohort-annot",
			},
		},
		Spec: kueuev1beta2.CohortSpec{
			ParentName: "root-cohort",
			FairSharing: &kueuev1beta2.FairSharing{
				Weight: ptr.To(resource.MustParse(initialCohortWeight)),
			},
			ResourceGroups: []kueuev1beta2.ResourceGroup{
				{
					CoveredResources: []corev1.ResourceName{corev1.ResourceCPU},
					Flavors: []kueuev1beta2.FlavorQuotas{
						{
							Name: "default-flavor",
							Resources: []kueuev1beta2.ResourceQuota{
								{
									Name:           corev1.ResourceCPU,
									NominalQuota:   resource.MustParse("32"),
									BorrowingLimit: ptr.To(resource.MustParse("16")),
									LendingLimit:   ptr.To(resource.MustParse("8")),
								},
							},
						},
					},
				},
			},
		},
		Status: kueuev1beta2.CohortStatus{
			FairSharing: &kueuev1beta2.FairSharingStatus{
				WeightedShare: 50,
			},
		},
	}

	kueueClient := kueuefake.NewSimpleClientset(cohort)
	scraper := newTestScraper(t, Config{
		HashNames:       true,
		ExtraHashLabels: []string{"corp.io/org-unit"},
	}, nil, kueueClient, nil)

	if got := SanitizeCohort(nil, scraper.hasher); got != nil {
		t.Errorf("expected SanitizeCohort(nil, hasher) == nil, got %v", got)
	}

	ctx := context.Background()

	// 1. Initial scrape emits "New" for Cohort.
	scraper.ScrapeOnce(ctx)

	// 2. Second scrape with only ResourceVersion and Status modified must NOT emit an Update.
	modifiedMeta := cohort.DeepCopy()
	modifiedMeta.ResourceVersion = "2"
	modifiedMeta.Status.FairSharing.WeightedShare = 99
	if _, err := kueueClient.KueueV1beta2().Cohorts().Update(ctx, modifiedMeta, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("update cohort status/resourceVersion: %v", err)
	}
	scraper.ScrapeOnce(ctx)

	// 3. Updating Spec.FairSharing.Weight emits "Update".
	modifiedSpec := modifiedMeta.DeepCopy()
	modifiedSpec.Spec.FairSharing.Weight = ptr.To(resource.MustParse(updatedCohortWeight))
	if _, err := kueueClient.KueueV1beta2().Cohorts().Update(ctx, modifiedSpec, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("update cohort spec: %v", err)
	}
	scraper.ScrapeOnce(ctx)

	// 4. Deleting the Cohort emits "Deleted".
	if err := kueueClient.KueueV1beta2().Cohorts().Delete(ctx, cohort.Name, metav1.DeleteOptions{}); err != nil {
		t.Fatalf("delete cohort: %v", err)
	}
	scraper.ScrapeOnce(ctx)

	rawInfra, err := os.ReadFile(scraper.cfg.InfraFile)
	if err != nil {
		t.Fatalf("read infra.json: %v", err)
	}
	events := readJSONLines[InfraEvent](t, rawInfra)
	if len(events) != 3 {
		t.Fatalf("expected 3 Cohort lifecycle events (New, Update, Deleted), got %d:\n%s", len(events), string(rawInfra))
	}

	wantEventTypes := []EventType{EventNew, EventUpdate, EventDeleted}
	wantWeights := []string{initialCohortWeight, updatedCohortWeight, updatedCohortWeight}
	for i, wantType := range wantEventTypes {
		if events[i].EventType != wantType {
			t.Errorf("events[%d].EventType = %q, want %q", i, events[i].EventType, wantType)
		}
		payloadMap, ok := events[i].Payload.(map[string]any)
		if !ok {
			t.Fatalf("events[%d].Payload is not a map", i)
		}
		if payloadMap["apiVersion"] != kueuev1beta2.SchemeGroupVersion.String() || payloadMap["kind"] != "Cohort" {
			t.Errorf("events[%d] unexpected apiVersion/kind: %v / %v", i, payloadMap["apiVersion"], payloadMap["kind"])
		}
		if _, hasStatus := payloadMap["status"]; hasStatus {
			t.Errorf("events[%d] Cohort payload must omit status", i)
		}
		meta := payloadMap["metadata"].(map[string]any)
		if meta["name"] != "main-cohort" {
			t.Errorf("events[%d] Cohort name must remain plain 'main-cohort', got %v", i, meta["name"])
		}
		if _, hasManagedFields := meta["managedFields"]; hasManagedFields {
			t.Errorf("events[%d] Cohort metadata must omit managedFields", i)
		}
		spec := payloadMap["spec"].(map[string]any)
		fairSharing := spec["fairSharing"].(map[string]any)
		if fairSharing["weight"] != wantWeights[i] {
			t.Errorf("events[%d] Cohort spec.fairSharing.weight = %v, want %q", i, fairSharing["weight"], wantWeights[i])
		}
	}

	// Verify hashed label values, preserved spec fields, and zero secret leaks.
	infraStr := string(rawInfra)
	for _, secret := range testForbiddenSubstrings {
		if strings.Contains(infraStr, secret) {
			t.Errorf("infra.json leaked sensitive information %q:\n%s", secret, infraStr)
		}
	}
	wantSecretHash := scraper.hasher.HashName(testSecretValue)
	for _, expected := range []string{
		`"team":"` + wantSecretHash + `"`,
		`"corp.io/org-unit":"` + wantSecretHash + `"`,
		`"tier":"shared"`,
		`"kueue.x-k8s.io/cohort-note":"keep-cohort-annot"`,
		`"parentName":"root-cohort"`,
		`"nominalQuota":"32"`,
		`"borrowingLimit":"16"`,
		`"lendingLimit":"8"`,
		`"weight":"` + initialCohortWeight + `"`,
		`"weight":"` + updatedCohortWeight + `"`,
	} {
		if !strings.Contains(infraStr, expected) {
			t.Errorf("infra.json missing expected Cohort content %q:\n%s", expected, infraStr)
		}
	}
}

func TestCohortScrapeMissingCRD(t *testing.T) {
	cqOnlyClient := kueuefake.NewSimpleClientset(&kueuev1beta2.ClusterQueue{
		ObjectMeta: metav1.ObjectMeta{Name: "ai-lab-cq"},
	})
	cqOnlyClient.PrependReactor("list", "cohorts", func(action k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewNotFound(schema.GroupResource{Group: "kueue.x-k8s.io", Resource: "cohorts"}, "")
	})
	scraper := newTestScraper(t, Config{}, nil, cqOnlyClient, nil)
	scraper.ScrapeOnce(context.Background())

	rawMissing, err := os.ReadFile(scraper.cfg.InfraFile)
	if err != nil {
		t.Fatalf("read missing-CRD infra.json: %v", err)
	}
	missingEvents := readJSONLines[InfraEvent](t, rawMissing)
	if len(missingEvents) != 1 {
		t.Fatalf("expected 1 ClusterQueue event when Cohort CRD is absent, got %d", len(missingEvents))
	}
	cqPayload := missingEvents[0].Payload.(map[string]any)
	if cqPayload["kind"] != "ClusterQueue" {
		t.Errorf("expected ClusterQueue event, got %v", cqPayload["kind"])
	}
}

func TestSuppressStaleAdmittedDuringActiveEvictionAndPreemption(t *testing.T) {
	scraper := newTestScraper(t, Config{}, nil, nil, nil)

	t0 := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
	tAdmit1 := t0.Add(5 * time.Second)
	tPreempt := t0.Add(20 * time.Second)
	tAdmit2 := t0.Add(35 * time.Second)

	wl := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "wl-stale-admit",
			Namespace:         "ai-lab",
			CreationTimestamp: metav1.NewTime(t0),
			OwnerReferences: []metav1.OwnerReference{
				{
					APIVersion: "jobset.x-k8s.io/v1alpha2",
					Kind:       "JobSet",
					Name:       "jobset-stale-admit",
					Controller: ptr.To(true),
				},
			},
		},
		Spec: kueuev1beta2.WorkloadSpec{QueueName: "ai-lab-lq"},
		Status: kueuev1beta2.WorkloadStatus{
			Admission: &kueuev1beta2.Admission{ClusterQueue: "ai-lab-cq"},
			Conditions: []metav1.Condition{
				{
					Type:               kueuev1beta2.WorkloadAdmitted,
					Status:             metav1.ConditionTrue,
					Reason:             "Admitted",
					LastTransitionTime: metav1.NewTime(tAdmit1),
				},
			},
		},
	}

	// 1. Initial admission at tAdmit1.
	scraper.handleWorkloadWatchEvent(watch.Added, wl)

	// 2. Preemption starts at tPreempt while Admitted=True (tAdmit1) is STILL latched during two-phase eviction.
	wlEvicting := wl.DeepCopy()
	wlEvicting.Status.Conditions = []metav1.Condition{
		{
			Type:               kueuev1beta2.WorkloadAdmitted,
			Status:             metav1.ConditionTrue,
			Reason:             "Admitted",
			LastTransitionTime: metav1.NewTime(tAdmit1),
		},
		{
			Type:               kueuev1beta2.WorkloadEvicted,
			Status:             metav1.ConditionTrue,
			Reason:             kueuev1beta2.WorkloadEvictedByPreemption,
			Message:            "Preempted to accommodate higher-priority workload",
			LastTransitionTime: metav1.NewTime(tPreempt),
		},
		{
			Type:               kueuev1beta2.WorkloadPreempted,
			Status:             metav1.ConditionTrue,
			Reason:             kueuev1beta2.InClusterQueueReason,
			Message:            "Preempted in ClusterQueue",
			LastTransitionTime: metav1.NewTime(tPreempt),
		},
	}
	scraper.handleWorkloadWatchEvent(watch.Modified, wlEvicting)

	// 3. Additional pod/condition updates arrive while eviction is STILL active and Admitted=True (tAdmit1) remains latched.
	wlEvictingUpdate := wlEvicting.DeepCopy()
	wlEvictingUpdate.Status.Conditions = append(wlEvictingUpdate.Status.Conditions, metav1.Condition{
		Type:               kueuev1beta2.WorkloadPodsReady,
		Status:             metav1.ConditionFalse,
		Reason:             "PodsTerminating",
		LastTransitionTime: metav1.NewTime(tPreempt.Add(1 * time.Second)),
	})
	scraper.handleWorkloadWatchEvent(watch.Modified, wlEvictingUpdate)
	if !scraper.workloadStates["ai-lab/wl-stale-admit"].currentlyAdmitted {
		t.Errorf("expected currentlyAdmitted to stay consistent with Kueue Admitted=True while eviction is in flight")
	}

	// 4. Eviction completes and Kueue flips Admitted=False -> currentlyAdmitted becomes false.
	wlEvictedDone := wlEvicting.DeepCopy()
	wlEvictedDone.Status.Conditions[0].Status = metav1.ConditionFalse
	wlEvictedDone.Status.Conditions[0].Reason = kueuev1beta2.WorkloadAdmittedReasonNoReservation
	wlEvictedDone.Status.Conditions[0].LastTransitionTime = metav1.NewTime(tPreempt.Add(2 * time.Second))
	scraper.handleWorkloadWatchEvent(watch.Modified, wlEvictedDone)
	if scraper.workloadStates["ai-lab/wl-stale-admit"].currentlyAdmitted {
		t.Errorf("expected currentlyAdmitted=false once Kueue sets Admitted=False")
	}

	// 5. Even if Preempted/Evicted are cleared before Admitted updates its LastTransitionTime away from tAdmit1,
	// stale tAdmit1 must NOT re-emit Admitted.
	wlStaleAdmittedTimestamp := wl.DeepCopy()
	wlStaleAdmittedTimestamp.Status.Conditions = []metav1.Condition{
		{
			Type:               kueuev1beta2.WorkloadAdmitted,
			Status:             metav1.ConditionTrue,
			Reason:             "Admitted",
			LastTransitionTime: metav1.NewTime(tAdmit1),
		},
	}
	scraper.handleWorkloadWatchEvent(watch.Modified, wlStaleAdmittedTimestamp)

	// 6. Genuine re-admission at tAdmit2 emits a fresh Admitted event.
	wlReadmitted := wl.DeepCopy()
	wlReadmitted.Status.Conditions = []metav1.Condition{
		{
			Type:               kueuev1beta2.WorkloadAdmitted,
			Status:             metav1.ConditionTrue,
			Reason:             "Admitted",
			LastTransitionTime: metav1.NewTime(tAdmit2),
		},
	}
	scraper.handleWorkloadWatchEvent(watch.Modified, wlReadmitted)

	// 7. Non-preemption eviction (e.g. PodsReadyTimeout) while Admitted=True (tAdmit2) is still latched must NOT emit
	// duplicate Admitted, and must record a deduplicated PartialExecution with interruptionReason=PodsReadyTimeout.
	wlNonPreemptEvict := wlReadmitted.DeepCopy()
	wlNonPreemptEvict.Status.Conditions = append(wlNonPreemptEvict.Status.Conditions, metav1.Condition{
		Type:               kueuev1beta2.WorkloadEvicted,
		Status:             metav1.ConditionTrue,
		Reason:             kueuev1beta2.WorkloadEvictedByPodsReadyTimeout,
		LastTransitionTime: metav1.NewTime(tAdmit2.Add(10 * time.Second)),
	})
	scraper.handleWorkloadWatchEvent(watch.Modified, wlNonPreemptEvict)
	scraper.handleWorkloadWatchEvent(watch.Modified, wlNonPreemptEvict)

	rawExec, err := os.ReadFile(scraper.cfg.ExecutionTimeFile)
	if err != nil {
		t.Fatalf("read execution-time.json: %v", err)
	}
	execEvents := readJSONLines[ExecutionTimeEvent](t, rawExec)
	if len(execEvents) != 4 {
		t.Fatalf("expected strictly 4 events (Admitted@tAdmit1, PartialExecution@tPreempt, Admitted@tAdmit2, PartialExecution@PodsReadyTimeout), got %d:\n%s", len(execEvents), string(rawExec))
	}
	if execEvents[0].EventType != ExecutionEventAdmitted || !execEvents[0].Payload.AdmittedTime.Time.Equal(tAdmit1) {
		t.Errorf("event[0] expected Admitted at %v, got %+v", tAdmit1, execEvents[0])
	}
	if execEvents[1].EventType != ExecutionEventPartial || *execEvents[1].Payload.ExecutionDurationSeconds != 15.0 ||
		execEvents[1].Payload.InterruptionReason != InterruptionReasonPreempted || !execEvents[1].Payload.Preempted {
		t.Errorf("event[1] expected PartialExecution (15s, Preempted), got %+v", execEvents[1])
	}
	if execEvents[2].EventType != ExecutionEventAdmitted || !execEvents[2].Payload.AdmittedTime.Time.Equal(tAdmit2) || execEvents[2].Payload.PreemptionCount != 1 {
		t.Errorf("event[2] expected Admitted at %v with preemptionCount=1, got %+v", tAdmit2, execEvents[2])
	}
	if execEvents[3].EventType != ExecutionEventPartial || *execEvents[3].Payload.ExecutionDurationSeconds != 10.0 ||
		execEvents[3].Payload.InterruptionReason != InterruptionReasonPodsReadyTimeout || execEvents[3].Payload.Preempted {
		t.Errorf("event[3] expected PartialExecution (10s, PodsReadyTimeout, preempted=false), got %+v", execEvents[3])
	}
}

func TestFullExecutionWhenCompletionWinsPreemptionRace(t *testing.T) {
	t0 := time.Date(2026, 11, 1, 13, 0, 0, 0, time.UTC)
	tAdmit := t0.Add(5 * time.Second)
	tPreempt := t0.Add(24 * time.Second)
	tFinish := t0.Add(25 * time.Second)

	ownerRef := []metav1.OwnerReference{
		{
			APIVersion: "jobset.x-k8s.io/v1alpha2",
			Kind:       "JobSet",
			Name:       "jobset-preempt-race",
			Controller: ptr.To(true),
		},
	}

	wlAdmitted := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "wl-preempt-race",
			Namespace:         "ai-lab",
			CreationTimestamp: metav1.NewTime(t0),
			OwnerReferences:   ownerRef,
		},
		Spec: kueuev1beta2.WorkloadSpec{QueueName: "ai-lab-lq"},
		Status: kueuev1beta2.WorkloadStatus{
			Admission: &kueuev1beta2.Admission{ClusterQueue: "ai-lab-cq"},
			Conditions: []metav1.Condition{
				{
					Type:               kueuev1beta2.WorkloadAdmitted,
					Status:             metav1.ConditionTrue,
					Reason:             "Admitted",
					LastTransitionTime: metav1.NewTime(tAdmit),
				},
			},
		},
	}

	wlPreempting := wlAdmitted.DeepCopy()
	wlPreempting.Status.Conditions = append(wlPreempting.Status.Conditions, metav1.Condition{
		Type:               kueuev1beta2.WorkloadPreempted,
		Status:             metav1.ConditionTrue,
		Reason:             kueuev1beta2.InClusterQueueReason,
		LastTransitionTime: metav1.NewTime(tPreempt),
	})

	wlSucceededWithLatchedPreempted := wlPreempting.DeepCopy()
	wlSucceededWithLatchedPreempted.Status.Conditions = append(wlSucceededWithLatchedPreempted.Status.Conditions, metav1.Condition{
		Type:               kueuev1beta2.WorkloadFinished,
		Status:             metav1.ConditionTrue,
		Reason:             kueuev1beta2.WorkloadFinishedReasonSucceeded,
		Message:            "Job completed successfully before eviction",
		LastTransitionTime: metav1.NewTime(tFinish),
	})

	wlFailedPreempted := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "wl-preempt-failed",
			Namespace:         "ai-lab",
			CreationTimestamp: metav1.NewTime(t0),
			OwnerReferences:   ownerRef,
		},
		Spec: kueuev1beta2.WorkloadSpec{QueueName: "ai-lab-lq"},
		Status: kueuev1beta2.WorkloadStatus{
			Conditions: []metav1.Condition{
				{
					Type:               kueuev1beta2.WorkloadAdmitted,
					Status:             metav1.ConditionFalse,
					Reason:             kueuev1beta2.WorkloadAdmittedReasonNoReservation,
					LastTransitionTime: metav1.NewTime(tPreempt),
				},
				{
					Type:               kueuev1beta2.WorkloadPreempted,
					Status:             metav1.ConditionTrue,
					Reason:             kueuev1beta2.InClusterQueueReason,
					LastTransitionTime: metav1.NewTime(tPreempt),
				},
				{
					Type:               kueuev1beta2.WorkloadFinished,
					Status:             metav1.ConditionTrue,
					Reason:             kueuev1beta2.WorkloadFinishedReasonFailed,
					LastTransitionTime: metav1.NewTime(tFinish),
				},
			},
		},
	}

	wlUnowned := wlSucceededWithLatchedPreempted.DeepCopy()
	wlUnowned.Name = "wl-unowned"
	wlUnowned.OwnerReferences = nil

	type watchStep struct {
		eventType watch.EventType
		workload  *kueuev1beta2.Workload
	}
	type wantExec struct {
		eventType ExecutionEventType
		durSec    *float64
	}

	tests := []struct {
		name  string
		steps []watchStep
		want  []wantExec
	}{
		{
			name: "two-step race emits FullExecution after Preempted=True when Succeeded wins",
			steps: []watchStep{
				{watch.Added, wlAdmitted},
				{watch.Modified, wlPreempting},
				{watch.Modified, wlSucceededWithLatchedPreempted},
			},
			want: []wantExec{
				{ExecutionEventAdmitted, nil},
				{ExecutionEventPartial, ptr.To(19.0)},
				{ExecutionEventFull, ptr.To(20.0)},
			},
		},
		{
			name: "coalesced single-event race emits Admitted and FullExecution without PartialExecution",
			steps: []watchStep{
				{watch.Added, wlSucceededWithLatchedPreempted},
			},
			want: []wantExec{
				{ExecutionEventAdmitted, nil},
				{ExecutionEventFull, ptr.To(20.0)},
			},
		},
		{
			name: "preempted and failed workload emits PartialExecution without FullExecution",
			steps: []watchStep{
				{watch.Added, wlFailedPreempted},
			},
			want: []wantExec{
				{ExecutionEventPartial, ptr.To(24.0)},
			},
		},
		{
			name: "workload without owner is ignored",
			steps: []watchStep{
				{watch.Added, wlUnowned},
			},
			want: nil,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			scraper := newTestScraper(t, Config{}, nil, nil, nil)
			for _, step := range tc.steps {
				scraper.handleWorkloadWatchEvent(step.eventType, step.workload)
			}

			rawExec, err := os.ReadFile(scraper.cfg.ExecutionTimeFile)
			if err != nil {
				t.Fatalf("read execution-time.json: %v", err)
			}
			got := readJSONLines[ExecutionTimeEvent](t, rawExec)
			if len(got) != len(tc.want) {
				t.Fatalf("expected %d events, got %d:\n%s", len(tc.want), len(got), string(rawExec))
			}
			for i, want := range tc.want {
				if got[i].EventType != want.eventType {
					t.Errorf("event[%d].EventType = %q, want %q", i, got[i].EventType, want.eventType)
				}
				if want.durSec != nil {
					if got[i].Payload.ExecutionDurationSeconds == nil || *got[i].Payload.ExecutionDurationSeconds != *want.durSec {
						t.Errorf("event[%d].ExecutionDurationSeconds = %v, want %v", i, got[i].Payload.ExecutionDurationSeconds, *want.durSec)
					}
				}
			}
		})
	}
}

func TestSubSecondPartialExecutionDoesNotUseCumulativePastSeconds(t *testing.T) {
	scraper := newTestScraper(t, Config{}, nil, nil, nil)

	t0 := time.Date(2026, 11, 1, 14, 0, 0, 0, time.UTC)
	tAdmit1 := t0.Add(5 * time.Second)
	tPreempt1 := t0.Add(25 * time.Second) // 20s first run
	tAdmit2 := t0.Add(40 * time.Second)
	tPreempt2 := t0.Add(40 * time.Second) // sub-second second run in same RFC3339 second

	wl := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "wl-subsec-preempt",
			Namespace:         "ai-lab",
			CreationTimestamp: metav1.NewTime(t0),
			OwnerReferences: []metav1.OwnerReference{
				{
					APIVersion: "jobset.x-k8s.io/v1alpha2",
					Kind:       "JobSet",
					Name:       "jobset-subsec-preempt",
					Controller: ptr.To(true),
				},
			},
		},
		Spec: kueuev1beta2.WorkloadSpec{QueueName: "ai-lab-lq"},
		Status: kueuev1beta2.WorkloadStatus{
			Admission: &kueuev1beta2.Admission{ClusterQueue: "ai-lab-cq"},
			Conditions: []metav1.Condition{
				{
					Type:               kueuev1beta2.WorkloadAdmitted,
					Status:             metav1.ConditionTrue,
					Reason:             "Admitted",
					LastTransitionTime: metav1.NewTime(tAdmit1),
				},
			},
		},
	}

	// Cycle 1: Admitted at tAdmit1, preempted at tPreempt1 (20s).
	scraper.handleWorkloadWatchEvent(watch.Added, wl)

	wlPreempt1 := wl.DeepCopy()
	wlPreempt1.Status.AccumulatedPastExecutionTimeSeconds = ptr.To[int32](20)
	wlPreempt1.Status.Conditions = []metav1.Condition{
		{
			Type:               kueuev1beta2.WorkloadAdmitted,
			Status:             metav1.ConditionFalse,
			Reason:             kueuev1beta2.WorkloadAdmittedReasonNoReservation,
			LastTransitionTime: metav1.NewTime(tPreempt1),
		},
		{
			Type:               kueuev1beta2.WorkloadPreempted,
			Status:             metav1.ConditionTrue,
			Reason:             kueuev1beta2.InClusterQueueReason,
			LastTransitionTime: metav1.NewTime(tPreempt1),
		},
	}
	scraper.handleWorkloadWatchEvent(watch.Modified, wlPreempt1)

	// Cycle 2: Re-admitted at tAdmit2, then preempted within the same second (tPreempt2 == tAdmit2)
	// while cumulative AccumulatedPastExecutionTimeSeconds is still 20 from Cycle 1.
	wlAdmit2 := wl.DeepCopy()
	wlAdmit2.Status.AccumulatedPastExecutionTimeSeconds = ptr.To[int32](20)
	wlAdmit2.Status.Conditions = []metav1.Condition{
		{
			Type:               kueuev1beta2.WorkloadAdmitted,
			Status:             metav1.ConditionTrue,
			Reason:             "Admitted",
			LastTransitionTime: metav1.NewTime(tAdmit2),
		},
	}
	scraper.handleWorkloadWatchEvent(watch.Modified, wlAdmit2)

	wlPreempt2 := wlAdmit2.DeepCopy()
	wlPreempt2.Status.Conditions = []metav1.Condition{
		{
			Type:               kueuev1beta2.WorkloadAdmitted,
			Status:             metav1.ConditionFalse,
			Reason:             kueuev1beta2.WorkloadAdmittedReasonNoReservation,
			LastTransitionTime: metav1.NewTime(tPreempt2),
		},
		{
			Type:               kueuev1beta2.WorkloadPreempted,
			Status:             metav1.ConditionTrue,
			Reason:             kueuev1beta2.InClusterQueueReason,
			LastTransitionTime: metav1.NewTime(tPreempt2),
		},
	}
	scraper.handleWorkloadWatchEvent(watch.Modified, wlPreempt2)

	rawExec, err := os.ReadFile(scraper.cfg.ExecutionTimeFile)
	if err != nil {
		t.Fatalf("read execution-time.json: %v", err)
	}
	execEvents := readJSONLines[ExecutionTimeEvent](t, rawExec)
	if len(execEvents) != 4 {
		t.Fatalf("expected 4 execution-time events, got %d:\n%s", len(execEvents), string(rawExec))
	}
	if execEvents[1].EventType != ExecutionEventPartial || *execEvents[1].Payload.ExecutionDurationSeconds != 20.0 {
		t.Errorf("cycle 1 expected 20s PartialExecution, got %+v", execEvents[1].Payload)
	}
	if execEvents[3].EventType != ExecutionEventPartial || execEvents[3].Payload.ExecutionDurationSeconds == nil || *execEvents[3].Payload.ExecutionDurationSeconds != 0.0 || execEvents[3].Payload.ExecutionDuration != "0s" {
		t.Errorf("cycle 2 sub-second preemption expected 0s PartialExecution (must NOT substitute cumulative 20s), got %+v", execEvents[3].Payload)
	}
}

func TestHandleDeploymentWatchEventFiltersUnqueuedDeployments(t *testing.T) {
	mkDeploy := func(ns, name string, deployLabels, podLabels map[string]string) *appsv1.Deployment {
		tplLabels := map[string]string{"app": name}
		for k, v := range podLabels {
			tplLabels[k] = v
		}
		return &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{
				Name:              name,
				Namespace:         ns,
				CreationTimestamp: metav1.NewTime(time.Date(2026, 11, 1, 15, 0, 0, 0, time.UTC)),
				Labels:            deployLabels,
			},
			Spec: appsv1.DeploymentSpec{
				Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": name}},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: tplLabels},
					Spec: corev1.PodSpec{
						Containers: []corev1.Container{{Name: "main", Image: testSecretImage}},
					},
				},
			},
		}
	}

	scraper := newTestScraper(t, Config{}, nil, nil, nil)

	// Unqueued Deployments must be skipped regardless of namespace (both system and user namespaces).
	scraper.handleDeploymentWatchEvent(watch.Added, mkDeploy("kube-system", "coredns", nil, nil))
	scraper.handleDeploymentWatchEvent(watch.Added, mkDeploy("gmp-system", "collector", nil, nil))
	scraper.handleDeploymentWatchEvent(watch.Added, mkDeploy("ai-lab", "unqueued-user-web", nil, nil))

	// Queued / Kueue-managed Deployments in in-scope namespaces are recorded; out-of-scope namespaces (kueue-system) are skipped.
	queuedUser := mkDeploy("ai-lab", "serving-pool", map[string]string{KueueQueueLabel: "serving-lq"}, nil)
	queuedTemplate := mkDeploy("ai-lab", "template-queued", nil, map[string]string{KueueQueueLabel: "serving-lq"})
	managedUser := mkDeploy("ai-lab", "managed-pool", map[string]string{KueueManagedLabel: "true"}, nil)
	queuedInScope := mkDeploy("monitoring", "queued-canary", map[string]string{KueueQueueLabel: "system-lq"}, nil)
	queuedOutOfScope := mkDeploy("kueue-system", "queued-system-canary", map[string]string{KueueQueueLabel: "system-lq"}, nil)

	scraper.handleDeploymentWatchEvent(watch.Added, queuedUser)
	scraper.handleDeploymentWatchEvent(watch.Added, queuedTemplate)
	scraper.handleDeploymentWatchEvent(watch.Added, managedUser)
	scraper.handleDeploymentWatchEvent(watch.Added, queuedInScope)
	scraper.handleDeploymentWatchEvent(watch.Added, queuedOutOfScope)

	// Once tracked, a Deployment that later loses its queue label or is deleted still records lifecycle events.
	unlabeledTracked := queuedUser.DeepCopy()
	unlabeledTracked.Labels = nil
	scraper.handleDeploymentWatchEvent(watch.Deleted, unlabeledTracked)

	rawWf, err := os.ReadFile(scraper.cfg.WorkflowsFile)
	if err != nil {
		t.Fatalf("read workflows.json: %v", err)
	}
	wfEvents := readJSONLines[WorkflowEvent](t, rawWf)

	type recorded struct {
		eventType EventType
		key       string
	}
	var got []recorded
	for _, ev := range wfEvents {
		got = append(got, recorded{
			eventType: ev.EventType,
			key:       ev.Payload.Namespace + "/" + ev.Payload.Name,
		})
	}
	want := []recorded{
		{EventNew, "ai-lab/serving-pool"},
		{EventNew, "ai-lab/template-queued"},
		{EventNew, "ai-lab/managed-pool"},
		{EventNew, "monitoring/queued-canary"},
		{EventDeleted, "ai-lab/serving-pool"},
	}
	if !slices.Equal(got, want) {
		t.Errorf("unexpected recorded Deployment events:\ngot:  %+v\nwant: %+v", got, want)
	}
}

func TestRunStartupBarrierLinksKueuePodsAndSeparatesInfraPods(t *testing.T) {
	t0 := metav1.NewTime(time.Date(2026, 11, 20, 10, 0, 0, 0, time.UTC))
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

	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "tpu-node-0",
			Labels: map[string]string{
				"kubernetes.io/hostname": "tpu-node-0",
				"corp.io/rack":           testSecretValue,
			},
		},
		Status: corev1.NodeStatus{
			Phase:       corev1.NodeRunning,
			Capacity:    corev1.ResourceList{"google.com/tpu": resource.MustParse("8")},
			Allocatable: corev1.ResourceList{"google.com/tpu": resource.MustParse("8")},
		},
	}

	js := &jobsetv1alpha2.JobSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:              secretJSName,
			Namespace:         "ai-lab",
			CreationTimestamp: t0,
			Labels: map[string]string{
				KueueQueueLabel:         "tpu-lq",
				KueuePriorityClassLabel: "high-prio",
			},
		},
		Spec: jobsetv1alpha2.JobSetSpec{
			Suspend: ptr.To(false),
			ReplicatedJobs: []jobsetv1alpha2.ReplicatedJob{
				{
					Name:     "worker",
					Replicas: 1,
					Template: batchv1.JobTemplateSpec{
						Spec: batchv1.JobSpec{
							Parallelism: ptr.To[int32](1),
							Completions: ptr.To[int32](1),
							Template: corev1.PodTemplateSpec{
								ObjectMeta: metav1.ObjectMeta{
									Annotations: map[string]string{
										KueuePodSetRequiredTopologyAnnot: "corp.io/rack",
									},
								},
								Spec: corev1.PodSpec{
									Containers: []corev1.Container{{
										Name:  "trainer",
										Image: testSecretImage,
										Resources: corev1.ResourceRequirements{
											Requests: corev1.ResourceList{"google.com/tpu": resource.MustParse("4")},
										},
									}},
								},
							},
						},
					},
				},
			},
		},
	}
	childJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:              secretJobName,
			Namespace:         "ai-lab",
			CreationTimestamp: t0,
			Labels:            map[string]string{"jobset.sigs.k8s.io/jobset-name": secretJSName},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "jobset.x-k8s.io/v1alpha2",
				Kind:       "JobSet",
				Name:       secretJSName,
				Controller: ptr.To(true),
			}},
		},
		Spec: batchv1.JobSpec{
			Suspend:  ptr.To(false),
			Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: testSecretImage}}}},
		},
	}
	jsWl := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              secretWlName,
			Namespace:         "ai-lab",
			CreationTimestamp: t0,
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "jobset.x-k8s.io/v1alpha2",
				Kind:       "JobSet",
				Name:       secretJSName,
				Controller: ptr.To(true),
			}},
		},
		Spec: kueuev1beta2.WorkloadSpec{
			QueueName:        "tpu-lq",
			PriorityClassRef: kueuev1beta2.NewWorkloadPriorityClassRef("high-prio"),
			Priority:         ptr.To[int32](500),
			PodSets: []kueuev1beta2.PodSet{{
				Name:  "worker",
				Count: 1,
				TopologyRequest: &kueuev1beta2.PodSetTopologyRequest{
					Required: ptr.To("corp.io/rack"),
				},
			}},
		},
		Status: kueuev1beta2.WorkloadStatus{
			Admission: &kueuev1beta2.Admission{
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
			},
			Conditions: []metav1.Condition{{
				Type:               kueuev1beta2.WorkloadAdmitted,
				Status:             metav1.ConditionTrue,
				Reason:             "Admitted",
				LastTransitionTime: t0,
			}},
		},
	}
	jsPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              secretJSPodName,
			Namespace:         "ai-lab",
			CreationTimestamp: t0,
			Labels: map[string]string{
				"batch.kubernetes.io/job-name":          secretJobName,
				"jobset.sigs.k8s.io/replicatedjob-name": "worker",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1",
				Kind:       "Job",
				Name:       secretJobName,
				Controller: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{
			NodeName: "tpu-node-0",
			Containers: []corev1.Container{{
				Name:  "trainer",
				Image: testSecretImage,
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{"google.com/tpu": resource.MustParse("4")},
				},
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}

	pgWl := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              secretPGName,
			Namespace:         "ai-lab",
			CreationTimestamp: t0,
			Annotations:       map[string]string{KueueIsGroupWorkloadAnnotation: "true"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "v1",
				Kind:       "Pod",
				Name:       secretPGPodName,
			}},
		},
		Spec: kueuev1beta2.WorkloadSpec{
			QueueName: "tpu-lq",
			PodSets:   []kueuev1beta2.PodSet{{Name: "abcd1234", Count: 1}},
		},
		Status: kueuev1beta2.WorkloadStatus{
			Admission: &kueuev1beta2.Admission{ClusterQueue: "tpu-cq"},
			Conditions: []metav1.Condition{{
				Type:               kueuev1beta2.WorkloadAdmitted,
				Status:             metav1.ConditionTrue,
				Reason:             "Admitted",
				LastTransitionTime: t0,
			}},
		},
	}
	pgPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              secretPGPodName,
			Namespace:         "ai-lab",
			CreationTimestamp: t0,
			Labels: map[string]string{
				KueueQueueLabel:        "tpu-lq",
				KueueManagedLabel:      "true",
				KueuePodGroupNameLabel: secretPGName,
			},
			Annotations: map[string]string{
				KueueRoleHashAnnotation: "abcd1234",
				KueueWorkloadAnnot:      secretPGName,
			},
		},
		Spec: corev1.PodSpec{
			NodeName: "tpu-node-0",
			Containers: []corev1.Container{{
				Name:      "w",
				Image:     testSecretImage,
				Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{"google.com/tpu": resource.MustParse("2")}},
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}

	deploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:              secretDeployName,
			Namespace:         "ai-lab",
			CreationTimestamp: t0,
			Labels:            map[string]string{KueueQueueLabel: "tpu-lq"},
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: ptr.To[int32](1),
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": secretDeployName}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": secretDeployName, KueueQueueLabel: "tpu-lq"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "srv", Image: testSecretImage}}},
			},
		},
		Status: appsv1.DeploymentStatus{Replicas: 1, ReadyReplicas: 1},
	}
	rs := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      secretRSName,
			Namespace: "ai-lab",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1",
				Kind:       "Deployment",
				Name:       secretDeployName,
				Controller: ptr.To(true),
			}},
		},
	}
	deployWl := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              secretDeployWl,
			Namespace:         "ai-lab",
			CreationTimestamp: t0,
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1",
				Kind:       "Deployment",
				Name:       secretDeployName,
				Controller: ptr.To(true),
			}},
		},
		Spec: kueuev1beta2.WorkloadSpec{
			QueueName: "tpu-lq",
			PodSets:   []kueuev1beta2.PodSet{{Name: "main", Count: 1}},
		},
		Status: kueuev1beta2.WorkloadStatus{
			Admission: &kueuev1beta2.Admission{ClusterQueue: "tpu-cq"},
			Conditions: []metav1.Condition{{
				Type:               kueuev1beta2.WorkloadAdmitted,
				Status:             metav1.ConditionTrue,
				Reason:             "Admitted",
				LastTransitionTime: t0,
			}},
		},
	}
	deployPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              secretDeployPodName,
			Namespace:         "ai-lab",
			CreationTimestamp: t0,
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1",
				Kind:       "ReplicaSet",
				Name:       secretRSName,
				Controller: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{
			NodeName: "tpu-node-0",
			Containers: []corev1.Container{{
				Name:      "srv",
				Image:     testSecretImage,
				Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{"google.com/tpu": resource.MustParse("1")}},
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}

	unmanagedSysPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      unmanagedSysPodName,
			Namespace: "kube-system",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1",
				Kind:       "DaemonSet",
				Name:       "fluentbit",
				Controller: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{
			NodeName: "tpu-node-0",
			Containers: []corev1.Container{{
				Name:      "agent",
				Image:     testSecretImage,
				Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m")}},
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	unmanagedJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: unmanagedJobName, Namespace: "ai-lab", CreationTimestamp: t0},
		Spec:       batchv1.JobSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: testSecretImage}}}}},
	}
	unmanagedJobPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      unmanagedJobPodName,
			Namespace: "ai-lab",
			Labels:    map[string]string{"job-name": unmanagedJobName},
		},
		Spec: corev1.PodSpec{
			NodeName: "tpu-node-0",
			Containers: []corev1.Container{{
				Name:      "c",
				Image:     testSecretImage,
				Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{"google.com/tpu": resource.MustParse("1")}},
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}

	kubeClient := kubefake.NewSimpleClientset(node, childJob, unmanagedJob, deploy, rs, jsPod, pgPod, deployPod, unmanagedSysPod, unmanagedJobPod)
	kueueClient := kueuefake.NewSimpleClientset(jsWl, pgWl, deployWl)
	jobsetClient := jobsetfake.NewSimpleClientset(js)
	scraper := newTestScraper(t, Config{
		HashNames:       true,
		Interval:        10 * time.Hour,
		ExtraHashLabels: []string{"corp.io/*"},
	}, kubeClient, kueueClient, nil)
	scraper.jobsetClient = jobsetClient

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- scraper.Run(ctx)
	}()

	// Wait briefly for the synchronous startup barrier + initial ScrapeOnce to flush, then stop Run().
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if scraper.infraLog.Count() >= 6 && scraper.execTimeLog.Count() >= 3 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run() returned unexpected error: %v", err)
	}

	rawInfra, err := os.ReadFile(scraper.cfg.InfraFile)
	if err != nil {
		t.Fatalf("read infra.json: %v", err)
	}
	rawWf, err := os.ReadFile(scraper.cfg.WorkflowsFile)
	if err != nil {
		t.Fatalf("read workflows.json: %v", err)
	}
	rawExec, err := os.ReadFile(scraper.cfg.ExecutionTimeFile)
	if err != nil {
		t.Fatalf("read execution-time.json: %v", err)
	}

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

func TestVanillaAndChamberT0ParityBoundPendingAndTerminalPodDeletion(t *testing.T) {
	t0 := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)

	// 1. Vanilla K8s bound Pod in PodPending ("ContainerCreating") at t0 -> MUST be captured in infra.json at t0!
	vanillaBoundPendingPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "vanilla-job-0-abc",
			Namespace:         "team-ns",
			CreationTimestamp: metav1.NewTime(t0.Add(-10 * time.Second)),
			Labels: map[string]string{
				"job-name":               "vanilla-job",
				"kueue.x-k8s.io/managed": "true",
				KueueQueueLabel:          "team-lq",
			},
			OwnerReferences: []metav1.OwnerReference{
				{APIVersion: "batch/v1", Kind: "Job", Name: "vanilla-job", Controller: ptr.To(true)},
			},
		},
		Spec: corev1.PodSpec{
			NodeName: "worker-0",
			Containers: []corev1.Container{
				{
					Name:  "train",
					Image: "gcr.io/corp/secret:v1",
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU:                    resource.MustParse("4"),
							corev1.ResourceMemory:                 resource.MustParse("16Gi"),
							corev1.ResourceName("google.com/tpu"): resource.MustParse("4"),
						},
					},
				},
			},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodPending,
		},
	}

	// 2. Chamber pre-admitted t0 PodGroup pod ("t0pg-init-0") at t0 -> MUST link to PodGroup Workload!
	chamberPGPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "init-0-w-0",
			Namespace:         "team-ns",
			CreationTimestamp: metav1.NewTime(t0.Add(-5 * time.Second)),
			Labels: map[string]string{
				KueueManagedLabel:                    "true",
				KueueQueueLabel:                      "team-lq",
				KueuePodGroupNameLabel:               "t0pg-init-0",
				"kueue-optimizer.gke.io/initial-pod": "true",
			},
		},
		Spec: corev1.PodSpec{
			NodeName: "worker-1",
			Containers: []corev1.Container{
				{
					Name:  "pause",
					Image: DefaultPauseImage,
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU:                    resource.MustParse("4"),
							corev1.ResourceName("google.com/tpu"): resource.MustParse("4"),
						},
					},
				},
			},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
		},
	}

	// 3. Historical pre-t0 already-Succeeded Job & Pod -> MUST be skipped at initial sync!
	histDoneTime := metav1.NewTime(t0.Add(-120 * time.Second))
	historicalCompletedJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "old-finished-job",
			Namespace:         "team-ns",
			CreationTimestamp: metav1.NewTime(t0.Add(-300 * time.Second)),
			Labels:            map[string]string{KueueQueueLabel: "team-lq"},
		},
		Spec: batchv1.JobSpec{
			Suspend: ptr.To(false),
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					RestartPolicy: corev1.RestartPolicyNever,
					Containers:    []corev1.Container{{Name: "c", Image: "busybox"}},
				},
			},
		},
		Status: batchv1.JobStatus{
			CompletionTime: &histDoneTime,
			Conditions: []batchv1.JobCondition{
				{Type: batchv1.JobComplete, Status: corev1.ConditionTrue},
			},
		},
	}
	historicalSucceededPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "old-standalone-pod",
			Namespace:         "team-ns",
			CreationTimestamp: metav1.NewTime(t0.Add(-300 * time.Second)),
			Labels:            map[string]string{KueueQueueLabel: "team-lq", KueueManagedLabel: "true"},
		},
		Spec: corev1.PodSpec{
			NodeName:   "worker-0",
			Containers: []corev1.Container{{Name: "c", Image: "busybox"}},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodSucceeded,
		},
	}

	activeVanillaJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "vanilla-job",
			Namespace:         "team-ns",
			CreationTimestamp: metav1.NewTime(t0.Add(-10 * time.Second)),
			Labels:            map[string]string{KueueQueueLabel: "team-lq"},
		},
		Spec: batchv1.JobSpec{
			Suspend: ptr.To(false),
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					RestartPolicy: corev1.RestartPolicyNever,
					Containers:    []corev1.Container{{Name: "train", Image: "gcr.io/corp/secret:v1"}},
				},
			},
		},
	}

	vanillaWl := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "job-vanilla-job-12345",
			Namespace:         "team-ns",
			CreationTimestamp: metav1.NewTime(t0.Add(-10 * time.Second)),
			OwnerReferences: []metav1.OwnerReference{
				{APIVersion: "batch/v1", Kind: "Job", Name: "vanilla-job", Controller: ptr.To(true)},
			},
		},
		Spec: kueuev1beta2.WorkloadSpec{
			QueueName: "team-lq",
			PodSets:   []kueuev1beta2.PodSet{{Name: "main", Count: 1}},
		},
		Status: kueuev1beta2.WorkloadStatus{
			Admission: &kueuev1beta2.Admission{ClusterQueue: "team-cq"},
			Conditions: []metav1.Condition{
				{Type: kueuev1beta2.WorkloadQuotaReserved, Status: metav1.ConditionTrue, LastTransitionTime: metav1.NewTime(t0.Add(-9 * time.Second))},
				{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, LastTransitionTime: metav1.NewTime(t0.Add(-9 * time.Second))},
			},
		},
	}
	chamberPGWl := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "t0pg-init-0",
			Namespace:         "team-ns",
			CreationTimestamp: metav1.NewTime(t0.Add(-5 * time.Second)),
			Annotations:       map[string]string{"kueue.x-k8s.io/is-group-workload": "true"},
		},
		Spec: kueuev1beta2.WorkloadSpec{
			QueueName: "team-lq",
			PodSets:   []kueuev1beta2.PodSet{{Name: "main", Count: 1}},
		},
		Status: kueuev1beta2.WorkloadStatus{
			Admission: &kueuev1beta2.Admission{ClusterQueue: "team-cq"},
			Conditions: []metav1.Condition{
				{Type: kueuev1beta2.WorkloadQuotaReserved, Status: metav1.ConditionTrue, LastTransitionTime: metav1.NewTime(t0.Add(-5 * time.Second))},
				{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, LastTransitionTime: metav1.NewTime(t0.Add(-5 * time.Second))},
			},
		},
	}

	kubeClient := kubefake.NewClientset(
		&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "worker-0"}},
		&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "worker-1"}},
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team-ns"}},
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

	rawInfra, err := os.ReadFile(scraper.cfg.InfraFile)
	if err != nil {
		t.Fatalf("read infra.json: %v", err)
	}
	rawWf, err := os.ReadFile(scraper.cfg.WorkflowsFile)
	if err != nil {
		t.Fatalf("read workflows.json: %v", err)
	}

	infraEvents := readJSONLines[map[string]any](t, rawInfra)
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
	wfEvents := readJSONLines[map[string]any](t, rawWf)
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

	watchRaw, err := os.ReadFile(watchLogPath)
	if err != nil {
		t.Fatalf("read watch-infra.json: %v", err)
	}
	watchEvs := readJSONLines[map[string]any](t, watchRaw)
	if len(watchEvs) != 1 || watchEvs[0]["eventType"] != string(EventDeleted) {
		t.Fatalf("expected exactly 1 Deleted event across PodSucceeded -> GC Deleted, got %d: %+v", len(watchEvs), watchEvs)
	}
	delPl := watchEvs[0]["payload"].(map[string]any)
	if delPl["deletionTime"] != tPodDone.Format(time.RFC3339) {
		t.Errorf("expected deletionTime=%q from container Terminated.FinishedAt, got %v", tPodDone.Format(time.RFC3339), delPl["deletionTime"])
	}
}

func TestNodeWatchRealTimeFailureRecoveryDeletionAndHeartbeatSuppression(t *testing.T) {
	scraper := newTestScraper(t, Config{}, nil, nil, nil)
	t0 := time.Date(2026, 11, 22, 1, 0, 0, 0, time.UTC)

	makeNode := func(name string, ready corev1.ConditionStatus, hb time.Time, trans time.Time, taints []corev1.Taint) *corev1.Node {
		return &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name:            name,
				ResourceVersion: hb.Format(time.RFC3339Nano),
				Labels: map[string]string{
					"kubernetes.io/hostname": name,
				},
			},
			Spec: corev1.NodeSpec{
				Taints: taints,
			},
			Status: corev1.NodeStatus{
				Phase: corev1.NodeRunning,
				Conditions: []corev1.NodeCondition{
					{
						Type:               corev1.NodeReady,
						Status:             ready,
						LastHeartbeatTime:  metav1.NewTime(hb),
						LastTransitionTime: metav1.NewTime(trans),
					},
				},
			},
		}
	}

	// 1. Initial Added -> EventNew
	n0 := makeNode("st-node-00", corev1.ConditionTrue, t0, t0, nil)
	scraper.handleNodeWatchEventAt(watch.Added, n0, t0)

	// 2. Pure heartbeat update (only LastHeartbeatTime and ResourceVersion changed) -> MUST NOT emit Update!
	n0Heartbeat := makeNode("st-node-00", corev1.ConditionTrue, t0.Add(10*time.Second), t0, nil)
	scraper.handleNodeWatchEventAt(watch.Modified, n0Heartbeat, t0.Add(10*time.Second))

	// 3. Node failure (Ready=False + NoExecute taint) -> EventUpdate
	n0Failed := makeNode("st-node-00", corev1.ConditionFalse, t0.Add(15*time.Second), t0.Add(15*time.Second), []corev1.Taint{
		{Key: "node.kubernetes.io/unreachable", Effect: corev1.TaintEffectNoExecute},
	})
	scraper.handleNodeWatchEventAt(watch.Modified, n0Failed, t0.Add(15*time.Second))

	// 4. Node recovery (Ready=True, taints cleared) -> EventUpdate
	n0Recovered := makeNode("st-node-00", corev1.ConditionTrue, t0.Add(25*time.Second), t0.Add(25*time.Second), nil)
	scraper.handleNodeWatchEventAt(watch.Modified, n0Recovered, t0.Add(25*time.Second))

	// 5. Node deletion -> EventDeleted
	scraper.handleNodeWatchEventAt(watch.Deleted, n0Recovered, t0.Add(35*time.Second))

	_ = scraper.infraLog.Sync()
	rawInfra, err := os.ReadFile(scraper.cfg.InfraFile)
	if err != nil {
		t.Fatalf("read infra.json: %v", err)
	}
	evs := readJSONLines[InfraEvent](t, rawInfra)
	wantTypes := []EventType{EventNew, EventUpdate, EventUpdate, EventDeleted}
	if len(evs) != len(wantTypes) {
		t.Fatalf("expected %d Node events (heartbeat suppressed), got %d:\n%s", len(wantTypes), len(evs), string(rawInfra))
	}
	for i, wt := range wantTypes {
		if evs[i].EventType != wt {
			t.Errorf("evs[%d].EventType = %q, want %q", i, evs[i].EventType, wt)
		}
	}
}

func TestPartialExecutionNodeFailurePodsReadyTimeoutFailedAndScrapeEndedFlush(t *testing.T) {
	scraper := newTestScraper(t, Config{}, nil, nil, nil)
	t0 := time.Date(2026, 11, 22, 2, 0, 0, 0, time.UTC)

	ownerRef := func(name string) []metav1.OwnerReference {
		return []metav1.OwnerReference{
			{
				APIVersion: "batch/v1",
				Kind:       "Job",
				Name:       name,
				Controller: ptr.To(true),
			},
		}
	}

	// A. TAS Hot-Swap (unhealthyNodes populated transiently, then cleared by Kueue while staying Admitted -> FullExecution retains unhealthyNodes!)
	wlHotSwap := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "wl-hotswap",
			Namespace:         "ai-lab",
			CreationTimestamp: metav1.NewTime(t0),
			OwnerReferences:   ownerRef("job-hotswap"),
		},
		Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-main"},
		Status: kueuev1beta2.WorkloadStatus{
			Admission: &kueuev1beta2.Admission{ClusterQueue: "cq-main"},
			Conditions: []metav1.Condition{
				{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0)},
			},
		},
	}
	scraper.handleWorkloadWatchEventAt(watch.Added, wlHotSwap, t0)

	wlHotSwapFault := wlHotSwap.DeepCopy()
	wlHotSwapFault.Status.UnhealthyNodes = []kueuev1beta2.UnhealthyNode{{Name: "st-node-00"}}
	scraper.handleWorkloadWatchEventAt(watch.Modified, wlHotSwapFault, t0.Add(5*time.Second))

	wlHotSwapDone := wlHotSwap.DeepCopy()
	wlHotSwapDone.Status.UnhealthyNodes = nil // Kueue clears unhealthyNodes after swapping
	wlHotSwapDone.Status.Conditions = append(wlHotSwapDone.Status.Conditions, metav1.Condition{
		Type: kueuev1beta2.WorkloadFinished, Status: metav1.ConditionTrue, Reason: kueuev1beta2.WorkloadFinishedReasonSucceeded,
		LastTransitionTime: metav1.NewTime(t0.Add(16 * time.Second)),
	})
	scraper.handleWorkloadWatchEventAt(watch.Modified, wlHotSwapDone, t0.Add(16*time.Second))

	// B. NodeFailure Eviction with trueDurationSeconds & missingDurationMultiplier annotations
	wlNodeFail := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "wl-nodefail",
			Namespace:         "ai-lab",
			CreationTimestamp: metav1.NewTime(t0),
			OwnerReferences:   ownerRef("job-nodefail"),
			Annotations: map[string]string{
				"kueue-optimizer.gke.io/true-execution-time-seconds": "42.5",
				"kueue-optimizer.gke.io/missing-duration-multiplier": "2.5",
			},
		},
		Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-main"},
		Status: kueuev1beta2.WorkloadStatus{
			Admission:      &kueuev1beta2.Admission{ClusterQueue: "cq-main"},
			UnhealthyNodes: []kueuev1beta2.UnhealthyNode{{Name: "st-node-01"}},
			Conditions: []metav1.Condition{
				{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0)},
				{Type: kueuev1beta2.WorkloadEvicted, Status: metav1.ConditionTrue, Reason: kueuev1beta2.WorkloadEvictedDueToNodeFailures, LastTransitionTime: metav1.NewTime(t0.Add(7 * time.Second))},
			},
		},
	}
	scraper.handleWorkloadWatchEventAt(watch.Added, wlNodeFail, t0.Add(7*time.Second))

	// C. Terminal Failed Workload (must emit PartialExecution with InterruptionReasonFailed, NEVER FullExecution!)
	wlFailed := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "wl-failed",
			Namespace:         "ai-lab",
			CreationTimestamp: metav1.NewTime(t0),
			OwnerReferences:   ownerRef("job-failed"),
		},
		Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-main"},
		Status: kueuev1beta2.WorkloadStatus{
			Admission: &kueuev1beta2.Admission{ClusterQueue: "cq-main"},
			Conditions: []metav1.Condition{
				{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0.Add(2 * time.Second))},
			},
		},
	}
	scraper.handleWorkloadWatchEventAt(watch.Added, wlFailed, t0.Add(2*time.Second))
	wlFailedTerm := wlFailed.DeepCopy()
	wlFailedTerm.Status.Conditions = append(wlFailedTerm.Status.Conditions, metav1.Condition{
		Type: kueuev1beta2.WorkloadFinished, Status: metav1.ConditionTrue, Reason: kueuev1beta2.WorkloadFinishedReasonFailed,
		LastTransitionTime: metav1.NewTime(t0.Add(11 * time.Second)),
	})
	scraper.handleWorkloadWatchEventAt(watch.Modified, wlFailedTerm, t0.Add(11*time.Second))

	// D. In-Flight Admitted Workload flushed on Shutdown -> PartialExecution (InterruptionReasonScrapeEnded)
	wlInFlight := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "wl-inflight",
			Namespace:         "ai-lab",
			CreationTimestamp: metav1.NewTime(t0.Add(5 * time.Second)),
			OwnerReferences:   ownerRef("job-inflight"),
		},
		Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-main"},
		Status: kueuev1beta2.WorkloadStatus{
			Admission: &kueuev1beta2.Admission{ClusterQueue: "cq-main"},
			Conditions: []metav1.Condition{
				{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0.Add(5 * time.Second))},
			},
		},
	}
	scraper.handleWorkloadWatchEventAt(watch.Added, wlInFlight, t0.Add(5*time.Second))
	scraper.flushInFlightWorkloadsAsPartial(t0.Add(25 * time.Second))
	_ = scraper.execTimeLog.Sync()

	rawExec, err := os.ReadFile(scraper.cfg.ExecutionTimeFile)
	if err != nil {
		t.Fatalf("read execution-time.json: %v", err)
	}
	execEvs := readJSONLines[ExecutionTimeEvent](t, rawExec)

	byWl := make(map[string][]ExecutionTimeEvent)
	for _, ev := range execEvs {
		byWl[ev.Payload.WorkloadName] = append(byWl[ev.Payload.WorkloadName], ev)
	}

	// Verify A (wl-hotswap): Admitted + FullExecution(16s) with unhealthyNodes=["st-node-00"] and 0 PartialExecution
	hsEvs := byWl["wl-hotswap"]
	if len(hsEvs) != 2 || hsEvs[0].EventType != ExecutionEventAdmitted || hsEvs[1].EventType != ExecutionEventFull {
		t.Fatalf("wl-hotswap expected [Admitted, FullExecution], got %+v", hsEvs)
	}
	if len(hsEvs[1].Payload.UnhealthyNodes) != 1 || hsEvs[1].Payload.UnhealthyNodes[0] != "st-node-00" {
		t.Errorf("wl-hotswap FullExecution expected unhealthyNodes=[st-node-00], got %+v", hsEvs[1].Payload.UnhealthyNodes)
	}

	// Verify B (wl-nodefail): PartialExecution(7s, NodeFailure, preempted=false, trueDuration=42.5, mult=2.5)
	nfEvs := byWl["wl-nodefail"]
	if len(nfEvs) != 1 || nfEvs[0].EventType != ExecutionEventPartial || nfEvs[0].Payload.InterruptionReason != InterruptionReasonNodeFailure || nfEvs[0].Payload.Preempted {
		t.Fatalf("wl-nodefail expected [PartialExecution(NodeFailure, preempted=false)], got %+v", nfEvs)
	}
	if nfEvs[0].Payload.TrueDurationSeconds == nil || *nfEvs[0].Payload.TrueDurationSeconds != 42.5 ||
		nfEvs[0].Payload.MissingDurationMultiplier == nil || *nfEvs[0].Payload.MissingDurationMultiplier != 2.5 {
		t.Errorf("wl-nodefail missing trueDurationSeconds/missingDurationMultiplier: %+v", nfEvs[0].Payload)
	}

	// Verify C (wl-failed): Admitted + PartialExecution(9s, Failed), NO FullExecution
	flEvs := byWl["wl-failed"]
	if len(flEvs) != 2 || flEvs[1].EventType != ExecutionEventPartial || flEvs[1].Payload.InterruptionReason != InterruptionReasonFailed || *flEvs[1].Payload.ExecutionDurationSeconds != 9.0 {
		t.Fatalf("wl-failed expected [Admitted, PartialExecution(9s, Failed)], got %+v", flEvs)
	}

	// Verify D (wl-inflight): Admitted + PartialExecution(20s, ScrapeEnded, workloadState=Admitted)
	ifEvs := byWl["wl-inflight"]
	if len(ifEvs) != 2 || ifEvs[1].EventType != ExecutionEventPartial || ifEvs[1].Payload.InterruptionReason != InterruptionReasonScrapeEnded ||
		ifEvs[1].WorkloadState != WorkloadStateAdmitted || *ifEvs[1].Payload.ExecutionDurationSeconds != 20.0 {
		t.Fatalf("wl-inflight expected [Admitted, PartialExecution(20s, ScrapeEnded, state=Admitted)], got %+v", ifEvs)
	}
}

func TestScrapeAndSanitizeKueueConfiguration(t *testing.T) {
	rawYAML := `apiVersion: config.kueue.x-k8s.io/v1beta2
kind: Configuration
namespace: ` + testSecretValue + `
health:
  healthProbeBindAddress: :8081
metrics:
  bindAddress: :8443
  enableClusterQueueResources: true
webhook:
  port: 9443
leaderElection:
  leaderElect: true
  resourceName: ` + testSecretValue + `
internalCertManagement:
  enable: true
  webhookSecretName: ` + testSecretValue + `
clientConnection:
  qps: 50
  burst: 100
manageJobsWithoutQueueName: true
fairSharing:
  preemptionStrategies:
  - LessThanOrEqualToFinalShare
admissionFairSharing:
  usageHalfLifeTime: 20s
  usageSamplingInterval: 1s
  resourceWeights:
    google.com/tpu: 1
    cpu: 0
waitForPodsReady:
  timeout: 30s
  blockAdmission: true
featureGates:
  TASReplaceMultipleFailedNodes: true
`
	sanitized, ok := SanitizeKueueConfigurationYAML(rawYAML)
	if !ok {
		t.Fatalf("expected SanitizeKueueConfigurationYAML to accept valid Configuration YAML")
	}
	encoded, err := json.Marshal(sanitized)
	if err != nil {
		t.Fatalf("marshal sanitized Configuration: %v", err)
	}
	for _, secret := range testForbiddenSubstrings {
		if strings.Contains(string(encoded), secret) {
			t.Errorf("sanitized Configuration leaked %q: %s", secret, string(encoded))
		}
	}
	for _, forbiddenKey := range []string{"namespace", "health", "metrics", "webhook", "leaderElection", "internalCertManagement", "clientConnection"} {
		if _, exists := sanitized[forbiddenKey]; exists {
			t.Errorf("expected internal field %q to be stripped from sanitized Configuration: %s", forbiddenKey, string(encoded))
		}
	}
	for _, wantKey := range []string{"fairSharing", "admissionFairSharing", "waitForPodsReady", "featureGates", "manageJobsWithoutQueueName"} {
		if _, exists := sanitized[wantKey]; !exists {
			t.Errorf("expected scheduling policy field %q to be retained in sanitized Configuration: %s", wantKey, string(encoded))
		}
	}

	// Legacy v1beta1 fairSharing.enable: false must normalize to fairSharing omitted,
	// and legacy waitForPodsReady.enable: false must set featureGates.DisableWaitForPodsReady=true.
	legacyDisabledYAML := `apiVersion: config.kueue.x-k8s.io/v1beta1
kind: Configuration
fairSharing:
  enable: false
  preemptionStrategies:
  - LessThanOrEqualToFinalShare
waitForPodsReady:
  enable: false
  timeout: 10m
`
	legacySanitized, ok := SanitizeKueueConfigurationYAML(legacyDisabledYAML)
	if !ok {
		t.Fatalf("expected legacy v1beta1 Configuration to parse")
	}
	if _, hasFS := legacySanitized["fairSharing"]; hasFS {
		t.Errorf("expected legacy fairSharing.enable=false to omit fairSharing, got %+v", legacySanitized)
	}
	if _, hasWFPR := legacySanitized["waitForPodsReady"]; hasWFPR {
		t.Errorf("expected legacy waitForPodsReady.enable=false to omit waitForPodsReady, got %+v", legacySanitized)
	}
	fgSan, _ := legacySanitized["featureGates"].(map[string]any)
	if fgSan["DisableWaitForPodsReady"] != true {
		t.Errorf("expected legacy waitForPodsReady.enable=false to set featureGates.DisableWaitForPodsReady=true, got %+v", legacySanitized)
	}

	// Integration test: missing ConfigMap is a graceful no-op; adding/updating/deleting emits New -> suppressed -> Update -> Deleted.
	t0 := time.Date(2026, 11, 22, 3, 0, 0, 0, time.UTC)
	scraper := newTestScraper(t, Config{}, nil, nil, nil)
	scraper.scrapeKueueConfiguration(context.Background(), t0)

	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      DefaultKueueConfigMapName,
			Namespace: DefaultKueueNamespace,
		},
		Data: map[string]string{
			"controller_manager_config.yaml": rawYAML,
		},
	}
	if _, err := scraper.kubeClient.CoreV1().ConfigMaps(DefaultKueueNamespace).Create(context.Background(), cm, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create kueue-manager-config: %v", err)
	}
	scraper.scrapeKueueConfiguration(context.Background(), t0.Add(5*time.Second))
	// Identical tick must not emit a duplicate event.
	scraper.scrapeKueueConfiguration(context.Background(), t0.Add(10*time.Second))

	// Update ConfigMap to globally disable FairSharing and AdmissionFairSharing.
	cmDisabled := cm.DeepCopy()
	cmDisabled.Data["controller_manager_config.yaml"] = "apiVersion: config.kueue.x-k8s.io/v1beta2\nkind: Configuration\nmetrics:\n  bindAddress: :8443\n"
	if _, err := scraper.kubeClient.CoreV1().ConfigMaps(DefaultKueueNamespace).Update(context.Background(), cmDisabled, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("update kueue-manager-config: %v", err)
	}
	scraper.scrapeKueueConfiguration(context.Background(), t0.Add(15*time.Second))

	// Delete ConfigMap -> emits Deleted.
	if err := scraper.kubeClient.CoreV1().ConfigMaps(DefaultKueueNamespace).Delete(context.Background(), DefaultKueueConfigMapName, metav1.DeleteOptions{}); err != nil {
		t.Fatalf("delete kueue-manager-config: %v", err)
	}
	scraper.scrapeKueueConfiguration(context.Background(), t0.Add(20*time.Second))
	_ = scraper.infraLog.Sync()

	rawInfra, err := os.ReadFile(scraper.cfg.InfraFile)
	if err != nil {
		t.Fatalf("read infra.json: %v", err)
	}
	evs := readJSONLines[InfraEvent](t, rawInfra)
	if len(evs) != 3 {
		t.Fatalf("expected [New, Update, Deleted] Configuration events, got %d:\n%s", len(evs), string(rawInfra))
	}
	if evs[0].EventType != EventNew || evs[1].EventType != EventUpdate || evs[2].EventType != EventDeleted {
		t.Errorf("unexpected Configuration event sequence: %+v", evs)
	}
	updMap, ok := evs[1].Payload.(map[string]any)
	if !ok {
		t.Fatalf("expected Update payload map, got %T", evs[1].Payload)
	}
	if _, hasFS := updMap["fairSharing"]; hasFS {
		t.Errorf("expected Update payload to omit fairSharing when disabled globally, got %+v", updMap)
	}
}

func TestDeletedAdmittedWorkloadEmitsDeletedPartialAndClearsScrapeEnded(t *testing.T) {
	scraper := newTestScraper(t, Config{}, nil, nil, nil)
	t0 := time.Date(2026, 11, 22, 10, 0, 0, 0, time.UTC)

	wl := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "wl-deleted-running",
			Namespace:         "ai-lab",
			CreationTimestamp: metav1.NewTime(t0),
			OwnerReferences: []metav1.OwnerReference{
				{
					APIVersion: "batch/v1",
					Kind:       "Job",
					Name:       "job-deleted-running",
					Controller: ptr.To(true),
				},
			},
		},
		Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-main"},
		Status: kueuev1beta2.WorkloadStatus{
			Admission: &kueuev1beta2.Admission{ClusterQueue: "cq-main"},
			Conditions: []metav1.Condition{
				{
					Type:               kueuev1beta2.WorkloadAdmitted,
					Status:             metav1.ConditionTrue,
					Reason:             "Admitted",
					LastTransitionTime: metav1.NewTime(t0.Add(10 * time.Second)),
				},
			},
		},
	}

	// Admitted at t0+10s, deleted at t0+60s, scraper stops 2 hours later (t0+7200s).
	scraper.handleWorkloadWatchEventAt(watch.Added, wl, t0.Add(10*time.Second))
	scraper.handleWorkloadWatchEventAt(watch.Deleted, wl, t0.Add(60*time.Second))
	scraper.flushInFlightWorkloadsAsPartial(t0.Add(7200 * time.Second))
	_ = scraper.execTimeLog.Sync()

	rawExec, err := os.ReadFile(scraper.cfg.ExecutionTimeFile)
	if err != nil {
		t.Fatalf("read execution-time.json: %v", err)
	}
	evs := readJSONLines[ExecutionTimeEvent](t, rawExec)
	if len(evs) != 2 {
		t.Fatalf("expected strictly 2 events [Admitted, PartialExecution(Deleted)], got %d:\n%s", len(evs), string(rawExec))
	}
	if evs[1].EventType != ExecutionEventPartial || evs[1].Payload.InterruptionReason != InterruptionReasonDeleted {
		t.Fatalf("expected PartialExecution with InterruptionReason=%q, got %+v", InterruptionReasonDeleted, evs[1])
	}
	if evs[1].Payload.ExecutionDurationSeconds == nil || *evs[1].Payload.ExecutionDurationSeconds != 50.0 {
		t.Errorf("expected 50s deleted partial duration (not 7190s ScrapeEnded), got %v", evs[1].Payload.ExecutionDurationSeconds)
	}
}

func TestNeverAdmittedEvictedWorkloadEmitsZeroPartialExecution(t *testing.T) {
	scraper := newTestScraper(t, Config{}, nil, nil, nil)
	t0 := time.Date(2026, 11, 22, 10, 0, 0, 0, time.UTC)

	ownerRef := []metav1.OwnerReference{
		{
			APIVersion: "batch/v1",
			Kind:       "Job",
			Name:       "job-never-admitted",
			Controller: ptr.To(true),
		},
	}
	// 1. Workload evicted by AdmissionCheck 30m after creation without ever being admitted.
	wlPendingEvicted := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "wl-ac-evicted",
			Namespace:         "ai-lab",
			CreationTimestamp: metav1.NewTime(t0),
			OwnerReferences:   ownerRef,
		},
		Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-main"},
		Status: kueuev1beta2.WorkloadStatus{
			Conditions: []metav1.Condition{
				{
					Type:               kueuev1beta2.WorkloadAdmitted,
					Status:             metav1.ConditionFalse,
					Reason:             "UnsatisfiedChecks",
					LastTransitionTime: metav1.NewTime(t0),
				},
				{
					Type:               kueuev1beta2.WorkloadEvicted,
					Status:             metav1.ConditionTrue,
					Reason:             "AdmissionCheck",
					Message:            "ProvisioningRequest timed out",
					LastTransitionTime: metav1.NewTime(t0.Add(1800 * time.Second)),
				},
			},
		},
	}
	scraper.handleWorkloadWatchEventAt(watch.Added, wlPendingEvicted, t0.Add(1800*time.Second))

	// 2. Startup-pending workload with latched historical Preempted=True and zero observed admission / past seconds.
	wlLatchedPreemptPending := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "wl-latched-pending",
			Namespace:         "ai-lab",
			CreationTimestamp: metav1.NewTime(t0.Add(-3600 * time.Second)),
			OwnerReferences: []metav1.OwnerReference{
				{APIVersion: "batch/v1", Kind: "Job", Name: "job-latched", Controller: ptr.To(true)},
			},
		},
		Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-main"},
		Status: kueuev1beta2.WorkloadStatus{
			Conditions: []metav1.Condition{
				{
					Type:               kueuev1beta2.WorkloadAdmitted,
					Status:             metav1.ConditionFalse,
					Reason:             kueuev1beta2.WorkloadAdmittedReasonNoReservation,
					LastTransitionTime: metav1.NewTime(t0.Add(-600 * time.Second)),
				},
				{
					Type:               kueuev1beta2.WorkloadPreempted,
					Status:             metav1.ConditionTrue,
					Reason:             kueuev1beta2.InClusterQueueReason,
					LastTransitionTime: metav1.NewTime(t0.Add(-600 * time.Second)),
				},
			},
		},
	}
	scraper.handleWorkloadWatchEventAt(watch.Added, wlLatchedPreemptPending, t0)
	_ = scraper.execTimeLog.Sync()

	rawExec, err := os.ReadFile(scraper.cfg.ExecutionTimeFile)
	if err != nil {
		t.Fatalf("read execution-time.json: %v", err)
	}
	evs := readJSONLines[ExecutionTimeEvent](t, rawExec)
	if len(evs) != 0 {
		t.Fatalf("expected 0 PartialExecution events for never-admitted / unmeasured pre-scrape pending workloads, got %d:\n%s", len(evs), string(rawExec))
	}
}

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

func TestScrapePriorityClassesDeploymentFeatureGatesAndInfraWatch(t *testing.T) {
	scraper := newTestScraper(t, Config{}, nil, nil, nil)
	t0 := time.Date(2026, 11, 22, 12, 0, 0, 0, time.UTC)

	// Custom ConfigMap name discovered from Deployment --config volume + --feature-gates CLI override.
	customCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "custom-kueue-cfg", Namespace: DefaultKueueNamespace},
		Data: map[string]string{
			"config.yaml": "apiVersion: config.kueue.x-k8s.io/v1beta2\nkind: Configuration\nmanageJobsWithoutQueueName: true\n",
		},
	}
	deploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "kueue-controller-manager", Namespace: DefaultKueueNamespace},
		Spec: appsv1.DeploymentSpec{
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					Volumes: []corev1.Volume{
						{
							Name:         "cfg-vol",
							VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: "custom-kueue-cfg"}}},
						},
					},
					Containers: []corev1.Container{
						{
							Name:         "manager",
							Args:         []string{"--config=/etc/custom/config.yaml", "--feature-gates=TopologyAwareScheduling=true,MultiKueue=false"},
							VolumeMounts: []corev1.VolumeMount{{Name: "cfg-vol", MountPath: "/etc/custom"}},
						},
					},
				},
			},
		},
	}
	_, _ = scraper.kubeClient.CoreV1().ConfigMaps(DefaultKueueNamespace).Create(context.Background(), customCM, metav1.CreateOptions{})
	_, _ = scraper.kubeClient.AppsV1().Deployments(DefaultKueueNamespace).Create(context.Background(), deploy, metav1.CreateOptions{})

	// System PriorityClass is skipped; user PriorityClass is recorded.
	_, _ = scraper.kubeClient.SchedulingV1().PriorityClasses().Create(context.Background(), &schedulingv1.PriorityClass{
		ObjectMeta: metav1.ObjectMeta{Name: "system-node-critical"},
		Value:      2000001000,
	}, metav1.CreateOptions{})
	_, _ = scraper.kubeClient.SchedulingV1().PriorityClasses().Create(context.Background(), &schedulingv1.PriorityClass{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-high-prio"},
		Value:      5000,
	}, metav1.CreateOptions{})

	scraper.scrapeKueueConfiguration(context.Background(), t0)
	scraper.scrapePriorityClasses(context.Background(), t0)

	// Real-time ClusterQueue watch update when nominalQuota changes.
	cq1 := &kueuev1beta2.ClusterQueue{
		ObjectMeta: metav1.ObjectMeta{Name: "cq-dyn"},
		Spec:       kueuev1beta2.ClusterQueueSpec{CohortName: "main-cohort"},
	}
	cq2 := cq1.DeepCopy()
	cq2.Spec.CohortName = "expanded-cohort"
	scraper.handleInfraObjectWatchEventAt(watch.Added, "ClusterQueue", "cq-dyn", "cq-dyn", "", SanitizeClusterQueue(cq1, scraper.hasher), t0.Add(1*time.Second))
	scraper.handleInfraObjectWatchEventAt(watch.Modified, "ClusterQueue", "cq-dyn", "cq-dyn", "", SanitizeClusterQueue(cq1, scraper.hasher), t0.Add(2*time.Second))
	scraper.handleInfraObjectWatchEventAt(watch.Modified, "ClusterQueue", "cq-dyn", "cq-dyn", "", SanitizeClusterQueue(cq2, scraper.hasher), t0.Add(3*time.Second))
	_ = scraper.infraLog.Sync()

	rawInfra, err := os.ReadFile(scraper.cfg.InfraFile)
	if err != nil {
		t.Fatalf("read infra.json: %v", err)
	}
	evs := readJSONLines[InfraEvent](t, rawInfra)
	if len(evs) != 4 {
		t.Fatalf("expected 4 infra events [Configuration(New), PriorityClass(New), ClusterQueue(New), ClusterQueue(Update)], got %d:\n%s", len(evs), string(rawInfra))
	}
	cfgMap, _ := evs[0].Payload.(map[string]any)
	fgMap, _ := cfgMap["featureGates"].(map[string]any)
	if fgMap["TopologyAwareScheduling"] != true || fgMap["MultiKueue"] != false || cfgMap["manageJobsWithoutQueueName"] != true {
		t.Errorf("unexpected merged Configuration payload: %+v", cfgMap)
	}
	if evs[3].EventType != EventUpdate {
		t.Errorf("expected ClusterQueue Update event, got %+v", evs[3])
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

func TestDeploymentLifecycleScrapingAndOwnership(t *testing.T) {
	t0 := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)
	createMeta := metav1.NewTime(t0)

	scraper := newTestScraper(t, Config{}, nil, nil, nil)

	// 1. Index ReplicaSet -> Deployment and 2 running Pods -> ReplicaSet, then emit 2 per-Pod Kueue Workloads.
	rs := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "infer-srv-7f8d9c",
			Namespace: "ai-lab",
			OwnerReferences: []metav1.OwnerReference{
				{APIVersion: "apps/v1", Kind: "Deployment", Name: "infer-srv", Controller: ptr.To(true)},
			},
		},
	}
	scraper.handleReplicaSetWatchEvent(watch.Added, rs)

	mkPod := func(podName, nodeName string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              podName,
				Namespace:         "ai-lab",
				CreationTimestamp: createMeta,
				Labels: map[string]string{
					KueueQueueLabel:   "serving-lq",
					KueueManagedLabel: "true",
				},
				Annotations: map[string]string{
					KueueSuspendedByParentAnnot: "deployment",
				},
				OwnerReferences: []metav1.OwnerReference{
					{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "infer-srv-7f8d9c", Controller: ptr.To(true)},
				},
			},
			Spec: corev1.PodSpec{
				NodeName: nodeName,
				Containers: []corev1.Container{
					{
						Name:  "srv",
						Image: "registry.corp.internal/secret-model:v1",
						Resources: corev1.ResourceRequirements{
							Requests: corev1.ResourceList{
								corev1.ResourceCPU:    resource.MustParse("2"),
								corev1.ResourceMemory: resource.MustParse("8Gi"),
							},
						},
					},
				},
			},
			Status: corev1.PodStatus{
				Phase: corev1.PodRunning,
			},
		}
	}

	mkPodWl := func(wlName, podName string, admitted bool, preempted bool, ts time.Time) *kueuev1beta2.Workload {
		var conds []metav1.Condition
		if admitted {
			conds = append(conds, metav1.Condition{
				Type:               kueuev1beta2.WorkloadAdmitted,
				Status:             metav1.ConditionTrue,
				Reason:             "Admitted",
				LastTransitionTime: metav1.NewTime(ts),
			})
		}
		if preempted {
			conds = append(conds, metav1.Condition{
				Type:               kueuev1beta2.WorkloadPreempted,
				Status:             metav1.ConditionTrue,
				Reason:             "InClusterQueue",
				LastTransitionTime: metav1.NewTime(ts),
			})
		}
		return &kueuev1beta2.Workload{
			ObjectMeta: metav1.ObjectMeta{
				Name:              wlName,
				Namespace:         "ai-lab",
				CreationTimestamp: createMeta,
				OwnerReferences: []metav1.OwnerReference{
					{APIVersion: "v1", Kind: "Pod", Name: podName, Controller: ptr.To(true)},
				},
			},
			Spec: kueuev1beta2.WorkloadSpec{
				QueueName: "serving-lq",
				PodSets: []kueuev1beta2.PodSet{
					{Name: "main", Count: 1},
				},
			},
			Status: kueuev1beta2.WorkloadStatus{
				Admission: &kueuev1beta2.Admission{
					ClusterQueue: "serving-cq",
				},
				Conditions: conds,
			},
		}
	}

	scraper.handleWorkloadWatchEventAt(watch.Added, mkPodWl("pod-infer-srv-7f8d9c-aa111-w1", "infer-srv-7f8d9c-aa111", true, false, t0), t0)
	scraper.handleWorkloadWatchEventAt(watch.Added, mkPodWl("pod-infer-srv-7f8d9c-bb222-w2", "infer-srv-7f8d9c-bb222", true, false, t0), t0)
	scraper.handlePodWatchEventAt(watch.Added, mkPod("infer-srv-7f8d9c-aa111", "node-0"), t0, false)
	scraper.handlePodWatchEventAt(watch.Added, mkPod("infer-srv-7f8d9c-bb222", "node-1"), t0, false)

	// 2. Emit t0 Deployment with partial readiness (replicas=4, readyReplicas=2) -> ScaleUp -> Upgrade (image-only!) -> Paused -> Resumed -> ScaleDown(0) -> Deleted.
	mkDeploy := func(replicas, ready int32, paused bool, image, secretEnv string) *appsv1.Deployment {
		return &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "infer-srv",
				Namespace:         "ai-lab",
				UID:               "uid-infer-srv-0",
				CreationTimestamp: createMeta,
				Labels:            map[string]string{KueueQueueLabel: "serving-lq"},
			},
			Spec: appsv1.DeploymentSpec{
				Replicas: ptr.To(replicas),
				Paused:   paused,
				Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "infer-srv"}},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{
						Labels: map[string]string{"app": "infer-srv", KueueManagedLabel: "true"},
					},
					Spec: corev1.PodSpec{
						Containers: []corev1.Container{
							{
								Name:  "srv",
								Image: image,
								Env:   []corev1.EnvVar{{Name: "API_SECRET", Value: secretEnv}},
							},
						},
					},
				},
			},
			Status: appsv1.DeploymentStatus{
				Replicas:      replicas,
				ReadyReplicas: ready,
			},
		}
	}

	scraper.handleDeploymentWatchEventAt(watch.Added, mkDeploy(4, 2, false, "registry.corp.internal/model:v1", "SUPER_SECRET_V1"), t0)
	// Status-only ReadyReplicas change (2 -> 3) must NOT emit a spurious workflows.json Update!
	scraper.handleDeploymentWatchEventAt(watch.Modified, mkDeploy(4, 3, false, "registry.corp.internal/model:v1", "SUPER_SECRET_V1"), t0.Add(2*time.Second))
	// ScaleUp 4 -> 6
	scraper.handleDeploymentWatchEventAt(watch.Modified, mkDeploy(6, 4, false, "registry.corp.internal/model:v1", "SUPER_SECRET_V1"), t0.Add(5*time.Second))
	// Rolling Upgrade (image/env only — must change templateHash without leaking image or secret!)
	scraper.handleDeploymentWatchEventAt(watch.Modified, mkDeploy(6, 6, false, "registry.corp.internal/model:v2", "SUPER_SECRET_V2"), t0.Add(10*time.Second))
	// Paused -> Resumed -> ScaleDown to 0 -> Deleted
	scraper.handleDeploymentWatchEventAt(watch.Modified, mkDeploy(6, 6, true, "registry.corp.internal/model:v2", "SUPER_SECRET_V2"), t0.Add(15*time.Second))
	scraper.handleDeploymentWatchEventAt(watch.Modified, mkDeploy(6, 6, false, "registry.corp.internal/model:v2", "SUPER_SECRET_V2"), t0.Add(20*time.Second))
	scraper.handleDeploymentWatchEventAt(watch.Modified, mkDeploy(0, 0, false, "registry.corp.internal/model:v2", "SUPER_SECRET_V2"), t0.Add(25*time.Second))

	// Preempting 1 of the 2 replica Workloads keeps aggregate ownerStates["Deployment/ai-lab/infer-srv"] == Admitted!
	scraper.handleWorkloadWatchEventAt(watch.Modified, mkPodWl("pod-infer-srv-7f8d9c-aa111-w1", "infer-srv-7f8d9c-aa111", false, true, t0.Add(26*time.Second)), t0.Add(26*time.Second))
	if gotOwnerSt := scraper.ownerStates["Deployment/ai-lab/infer-srv"]; gotOwnerSt != WorkloadStateAdmitted {
		t.Fatalf("expected Deployment ownerState to remain Admitted while 2nd replica is Admitted, got %q", gotOwnerSt)
	}
	scraper.handleWorkloadWatchEventAt(watch.Modified, mkPodWl("pod-infer-srv-7f8d9c-bb222-w2", "infer-srv-7f8d9c-bb222", false, true, t0.Add(27*time.Second)), t0.Add(27*time.Second))
	if gotOwnerSt := scraper.ownerStates["Deployment/ai-lab/infer-srv"]; gotOwnerSt != WorkloadStateNotAdmitted {
		t.Fatalf("expected Deployment ownerState to flip to NotAdmitted when all replicas are preempted, got %q", gotOwnerSt)
	}

	scraper.handleDeploymentWatchEventAt(watch.Deleted, mkDeploy(0, 0, false, "registry.corp.internal/model:v2", "SUPER_SECRET_V2"), t0.Add(30*time.Second))

	rawWf, err := os.ReadFile(scraper.cfg.WorkflowsFile)
	if err != nil {
		t.Fatalf("read workflows.json: %v", err)
	}
	if strings.Contains(string(rawWf), "SUPER_SECRET") || strings.Contains(string(rawWf), "registry.corp.internal") {
		t.Fatalf("workflows.json leaked unsanitized container image or env: %s", string(rawWf))
	}
	wfEvents := readJSONLines[WorkflowEvent](t, rawWf)
	if len(wfEvents) != 7 {
		t.Fatalf("expected 7 Deployment workflow events (New, ScaleUp, Upgrade, Paused, Resumed, ScaleDown, Deleted), got %d", len(wfEvents))
	}
	if wfEvents[0].EventType != EventNew || *wfEvents[0].Payload.Replicas != 4 || *wfEvents[0].Payload.ReadyReplicas != 2 {
		t.Fatalf("unexpected t0 New event payload: %+v", wfEvents[0].Payload)
	}
	if !slices.Equal(wfEvents[1].Payload.UpdateTypes, []string{DeploymentUpdateScaleUp}) || *wfEvents[1].Payload.Replicas != 6 {
		t.Fatalf("expected ScaleUp to 6, got %+v", wfEvents[1].Payload)
	}
	if !slices.Equal(wfEvents[2].Payload.UpdateTypes, []string{DeploymentUpdateUpgrade}) ||
		wfEvents[2].Payload.TemplateHash == "" ||
		wfEvents[2].Payload.TemplateHash == wfEvents[1].Payload.TemplateHash {
		t.Fatalf("expected Upgrade with changed TemplateHash, got prev=%q new=%+v", wfEvents[1].Payload.TemplateHash, wfEvents[2].Payload)
	}
	if !slices.Equal(wfEvents[3].Payload.UpdateTypes, []string{DeploymentUpdatePaused}) || !*wfEvents[3].Payload.Paused {
		t.Fatalf("expected Paused=true update, got %+v", wfEvents[3].Payload)
	}
	if !slices.Equal(wfEvents[4].Payload.UpdateTypes, []string{DeploymentUpdateResumed}) || *wfEvents[4].Payload.Paused {
		t.Fatalf("expected Resumed (Paused=false) update, got %+v", wfEvents[4].Payload)
	}
	if !slices.Contains(wfEvents[5].Payload.UpdateTypes, DeploymentUpdateScaleDown) || *wfEvents[5].Payload.Replicas != 0 {
		t.Fatalf("expected ScaleDown to 0, got %+v", wfEvents[5].Payload)
	}
	if wfEvents[6].EventType != EventDeleted {
		t.Fatalf("expected final Deleted event, got %+v", wfEvents[6])
	}

	// Verify execution-time.json resolved ownerKind="Deployment" and ownerName="infer-srv" for both per-Pod Workloads.
	rawExec, err := os.ReadFile(scraper.cfg.ExecutionTimeFile)
	if err != nil {
		t.Fatalf("read execution-time.json: %v", err)
	}
	execEvents := readJSONLines[ExecutionTimeEvent](t, rawExec)
	if len(execEvents) != 4 {
		t.Fatalf("expected 4 execution-time events (2 Admitted + 2 Preempted Partial), got %d", len(execEvents))
	}
	for _, ex := range execEvents {
		if ex.Payload.OwnerKind != "Deployment" || ex.Payload.OwnerName != "infer-srv" || ex.Payload.OwnerAPIVersion != "apps/v1" {
			t.Fatalf("expected Deployment/infer-srv/apps/v1 on Workload %s, got %+v", ex.Payload.WorkloadName, ex.Payload)
		}
	}

	// Verify infra.json kept distinct per-Pod Workload names on the 2 Deployment pods!
	rawInfra, err := os.ReadFile(scraper.cfg.InfraFile)
	if err != nil {
		t.Fatalf("read infra.json: %v", err)
	}
	infraEvents := readJSONLines[InfraEvent](t, rawInfra)
	var podWlNames []string
	for _, ie := range infraEvents {
		pm, ok := ie.Payload.(map[string]any)
		if ok && pm["kind"] == "Pod" {
			if pm["ownerKind"] != "Deployment" || pm["ownerName"] != "infer-srv" {
				t.Fatalf("expected Pod linkage owner Deployment/infer-srv, got %+v", pm)
			}
			podWlNames = append(podWlNames, pm["workloadName"].(string))
		}
	}
	slices.Sort(podWlNames)
	wantWlNames := []string{"pod-infer-srv-7f8d9c-aa111-w1", "pod-infer-srv-7f8d9c-bb222-w2"}
	if !slices.Equal(podWlNames, wantWlNames) {
		t.Fatalf("expected distinct per-pod workloadNames %v, got %v", wantWlNames, podWlNames)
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

func TestDeploymentOwnerNotFoundNonTASAndReplicaSetRace(t *testing.T) {
	scraper := newTestScraper(t, Config{}, nil, nil, nil)

	t0 := time.Date(2026, 6, 1, 13, 0, 0, 0, time.UTC)
	createMeta := metav1.NewTime(t0)

	// 1. Deployment arrives BEFORE ReplicaSet informer has seen new ReplicaSet "srv-pool-5bbdc7598f".
	dep := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "srv-pool",
			Namespace:         "ai-lab",
			UID:               "uid-srv-pool",
			CreationTimestamp: createMeta,
			Labels:            map[string]string{KueueQueueLabel: "serving-lq"},
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: ptr.To(int32(1)),
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "srv-pool"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{"app": "srv-pool", KueueManagedLabel: "true"},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: "srv", Image: "pause:3.9"}},
				},
			},
		},
	}
	scraper.handleDeploymentWatchEventAt(watch.Added, dep, t0)

	// 2. Pod arrives BEFORE ReplicaSet and Workload watch events; pod-template-hash fallback must link Deployment on EventNew!
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "srv-pool-5bbdc7598f-x9k2p",
			Namespace:         "ai-lab",
			CreationTimestamp: createMeta,
			Labels: map[string]string{
				"app":               "srv-pool",
				"pod-template-hash": "5bbdc7598f",
				KueueQueueLabel:     "serving-lq",
				KueueManagedLabel:   "true",
			},
			OwnerReferences: []metav1.OwnerReference{
				{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "srv-pool-5bbdc7598f", Controller: ptr.To(true)},
			},
		},
		Spec: corev1.PodSpec{
			NodeName:   "node-0",
			Containers: []corev1.Container{{Name: "srv", Image: "pause:3.9"}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	scraper.handlePodWatchEventAt(watch.Added, pod, t0.Add(time.Second), false)

	// 3. Workload has PodIndexLabel-only TopologyRequest (non-TAS!) and later finishes with OwnerNotFound on scale-down.
	mkWl := func(ownerNotFound bool, ts time.Time) *kueuev1beta2.Workload {
		conds := []metav1.Condition{
			{
				Type:               kueuev1beta2.WorkloadAdmitted,
				Status:             metav1.ConditionTrue,
				Reason:             "Admitted",
				LastTransitionTime: metav1.NewTime(t0.Add(time.Second)),
			},
		}
		if ownerNotFound {
			conds = append(conds, metav1.Condition{
				Type:               kueuev1beta2.WorkloadFinished,
				Status:             metav1.ConditionTrue,
				Reason:             kueuev1beta2.WorkloadFinishedReasonOwnerNotFound,
				Message:            "The workload's owner no longer exists",
				LastTransitionTime: metav1.NewTime(ts),
			})
		}
		return &kueuev1beta2.Workload{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "pod-srv-pool-5bbdc7598f-x9k2p-11111",
				Namespace:         "ai-lab",
				CreationTimestamp: createMeta,
				OwnerReferences: []metav1.OwnerReference{
					{APIVersion: "v1", Kind: "Pod", Name: "srv-pool-5bbdc7598f-x9k2p"},
				},
			},
			Spec: kueuev1beta2.WorkloadSpec{
				QueueName: "serving-lq",
				PodSets: []kueuev1beta2.PodSet{
					{
						Name:  "main",
						Count: 1,
						TopologyRequest: &kueuev1beta2.PodSetTopologyRequest{
							PodIndexLabel: ptr.To("batch.kubernetes.io/job-completion-index"),
						},
					},
				},
			},
			Status: kueuev1beta2.WorkloadStatus{
				Admission:  &kueuev1beta2.Admission{ClusterQueue: "serving-cq"},
				Conditions: conds,
			},
		}
	}
	scraper.handleWorkloadWatchEventAt(watch.Added, mkWl(false, t0.Add(time.Second)), t0.Add(time.Second))
	scraper.handlePodWatchEventAt(watch.Modified, pod, t0.Add(2*time.Second), false)
	scraper.handleWorkloadWatchEventAt(watch.Modified, mkWl(true, t0.Add(11*time.Second)), t0.Add(11*time.Second))
	// Subsequent GC watch.Deleted must NOT emit a duplicate PartialExecution event.
	scraper.handleWorkloadWatchEventAt(watch.Deleted, mkWl(true, t0.Add(11*time.Second)), t0.Add(12*time.Second))

	rawInfra, err := os.ReadFile(scraper.cfg.InfraFile)
	if err != nil {
		t.Fatalf("read infra.json: %v", err)
	}
	infraEvents := readJSONLines[InfraEvent](t, rawInfra)
	var sawPodNew bool
	for _, ie := range infraEvents {
		pm, ok := ie.Payload.(map[string]any)
		if !ok || pm["kind"] != "Pod" {
			continue
		}
		if ie.EventType == EventNew {
			sawPodNew = true
			if pm["ownerKind"] != "Deployment" || pm["ownerName"] != "srv-pool" {
				t.Fatalf("expected immediate Deployment/srv-pool linkage on Pod EventNew before ReplicaSet informer, got %+v", pm)
			}
		}
		if _, hasTAS := pm["isTAS"]; hasTAS && pm["isTAS"] == true {
			t.Fatalf("expected non-TAS PodIndexLabel-only Workload to keep isTAS=false, got %+v", pm)
		}
	}
	if !sawPodNew {
		t.Fatalf("expected Pod EventNew in infra.json")
	}

	rawExec, err := os.ReadFile(scraper.cfg.ExecutionTimeFile)
	if err != nil {
		t.Fatalf("read execution-time.json: %v", err)
	}
	execEvents := readJSONLines[ExecutionTimeEvent](t, rawExec)
	if len(execEvents) != 2 {
		t.Fatalf("expected 2 execution-time events (Admitted + single Deleted PartialExecution), got %d", len(execEvents))
	}
	if execEvents[1].EventType != ExecutionEventPartial ||
		execEvents[1].Payload.InterruptionReason != InterruptionReasonDeleted ||
		execEvents[1].Payload.Reason != kueuev1beta2.WorkloadFinishedReasonOwnerNotFound {
		t.Fatalf("expected OwnerNotFound to classify as InterruptionReasonDeleted, got %+v", execEvents[1].Payload)
	}
}

func TestComputePodTemplateRevisionHashUsesPerRunSalt(t *testing.T) {
	tpl := &corev1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{
			Labels: map[string]string{"app": "infer-srv"},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{
				{
					Name:  "srv",
					Image: "registry.corp.internal/secret-model:v1",
					Env:   []corev1.EnvVar{{Name: "API_TOKEN", Value: "secret-123"}},
				},
			},
		},
	}

	saltA := []byte("0123456789abcdef0123456789abcdef")
	saltB := []byte("fedcba9876543210fedcba9876543210")

	hashNoop := ComputePodTemplateRevisionHash(tpl, NewNoopHasher())
	hashSaltA1 := ComputePodTemplateRevisionHash(tpl, NewSensitiveDataHasher(nil, saltA))
	hashSaltA2 := ComputePodTemplateRevisionHash(tpl, NewSensitiveDataHasher(nil, saltA))
	hashSaltB := ComputePodTemplateRevisionHash(tpl, NewSensitiveDataHasher(nil, saltB))

	if !strings.HasPrefix(hashNoop, "th-") || !strings.HasPrefix(hashSaltA1, "th-") || !strings.HasPrefix(hashSaltB, "th-") {
		t.Fatalf("expected th- prefixed revision hashes, got noop=%q saltA=%q saltB=%q", hashNoop, hashSaltA1, hashSaltB)
	}
	if hashSaltA1 != hashSaltA2 {
		t.Fatalf("expected deterministic hash for identical salt, got %q vs %q", hashSaltA1, hashSaltA2)
	}
	if hashSaltA1 == hashNoop {
		t.Fatalf("expected salted templateHash %q to differ from unsalted NoopHasher %q", hashSaltA1, hashNoop)
	}
	if hashSaltA1 == hashSaltB {
		t.Fatalf("expected distinct salts to produce distinct templateHashes, both produced %q", hashSaltA1)
	}

	deploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "infer-srv", Namespace: "ai-lab"},
		Spec: appsv1.DeploymentSpec{
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "infer-srv"}},
			Template: *tpl.DeepCopy(),
		},
	}
	sanA := SanitizeDeployment(deploy, "pause:3.9", NewSensitiveDataHasher(nil, saltA))
	sanB := SanitizeDeployment(deploy, "pause:3.9", NewSensitiveDataHasher(nil, saltB))
	gotAnnA := sanA["spec"].(map[string]any)["template"].(map[string]any)["metadata"].(map[string]any)["annotations"].(map[string]any)[KueueOptimizerTemplateHashAnnot]
	gotAnnB := sanB["spec"].(map[string]any)["template"].(map[string]any)["metadata"].(map[string]any)["annotations"].(map[string]any)[KueueOptimizerTemplateHashAnnot]
	if gotAnnA != hashSaltA1 || gotAnnB != hashSaltB || gotAnnA == gotAnnB {
		t.Fatalf("expected SanitizeDeployment to stamp distinct salted templateHashes, got A=%v B=%v", gotAnnA, gotAnnB)
	}
}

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

func TestSanitizeKueueConfigurationV1Beta1OmittedEnableDefaults(t *testing.T) {
	// 1. v1beta1 with omitted enable on both fairSharing and waitForPodsReady -> both disabled.
	omittedEnableYAML := `apiVersion: config.kueue.x-k8s.io/v1beta1
kind: Configuration
fairSharing:
  preemptionStrategies:
  - LessThanOrEqualToFinalShare
waitForPodsReady:
  timeout: 5m
`
	san, ok := SanitizeKueueConfigurationYAML(omittedEnableYAML)
	if !ok {
		t.Fatalf("expected v1beta1 Configuration to parse")
	}
	if _, hasFS := san["fairSharing"]; hasFS {
		t.Errorf("expected v1beta1 fairSharing without enable=true to be omitted, got %+v", san)
	}
	if _, hasWFPR := san["waitForPodsReady"]; hasWFPR {
		t.Errorf("expected v1beta1 waitForPodsReady without enable=true to be omitted, got %+v", san)
	}
	fg, _ := san["featureGates"].(map[string]any)
	if fg["DisableWaitForPodsReady"] != true {
		t.Errorf("expected v1beta1 waitForPodsReady without enable=true to set DisableWaitForPodsReady=true, got %+v", san)
	}

	// 2. v1beta1 with no waitForPodsReady block at all -> DisableWaitForPodsReady=true.
	minimalV1Beta1 := `apiVersion: config.kueue.x-k8s.io/v1beta1
kind: Configuration
`
	sanMin, ok := SanitizeKueueConfigurationYAML(minimalV1Beta1)
	if !ok {
		t.Fatalf("expected minimal v1beta1 Configuration to parse")
	}
	fgMin, _ := sanMin["featureGates"].(map[string]any)
	if fgMin["DisableWaitForPodsReady"] != true {
		t.Errorf("expected minimal v1beta1 Configuration to set DisableWaitForPodsReady=true, got %+v", sanMin)
	}

	// 3. v1beta1 with explicit enable: true -> both retained cleanly and DisableWaitForPodsReady not set.
	enabledV1Beta1 := `apiVersion: config.kueue.x-k8s.io/v1beta1
kind: Configuration
fairSharing:
  enable: true
waitForPodsReady:
  enable: true
  timeout: 5m
`
	sanEn, ok := SanitizeKueueConfigurationYAML(enabledV1Beta1)
	if !ok {
		t.Fatalf("expected enabled v1beta1 Configuration to parse")
	}
	if _, hasFS := sanEn["fairSharing"]; !hasFS {
		t.Errorf("expected fairSharing.enable=true to retain fairSharing, got %+v", sanEn)
	}
	wfprEn, _ := sanEn["waitForPodsReady"].(map[string]any)
	if wfprEn["timeout"] != "5m" {
		t.Errorf("expected waitForPodsReady.enable=true to retain timeout=5m, got %+v", sanEn)
	}
	if _, hasEnableKey := wfprEn["enable"]; hasEnableKey {
		t.Errorf("expected deprecated enable key stripped from v1beta2 output, got %+v", wfprEn)
	}
	if fgEn, _ := sanEn["featureGates"].(map[string]any); fgEn["DisableWaitForPodsReady"] == true {
		t.Errorf("did not expect DisableWaitForPodsReady=true when enable=true, got %+v", sanEn)
	}
}

func TestSyncInitialWorkloadsSkipsPreFinishedWorkloads(t *testing.T) {
	t0 := time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC)
	preFinTime := metav1.NewTime(t0.Add(-10 * time.Minute))
	admitTime := metav1.NewTime(t0.Add(-1 * time.Minute))
	ctrlTrue := true

	preFinishedWl := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "job-old-failed-11111",
			Namespace:         "ai-lab",
			UID:               "uid-old-finished",
			CreationTimestamp: metav1.NewTime(t0.Add(-20 * time.Minute)),
			OwnerReferences: []metav1.OwnerReference{
				{APIVersion: "batch/v1", Kind: "Job", Name: "old-failed", Controller: &ctrlTrue},
			},
		},
		Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-a"},
		Status: kueuev1beta2.WorkloadStatus{
			Admission: &kueuev1beta2.Admission{ClusterQueue: "cq-a"},
			Conditions: []metav1.Condition{
				{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, LastTransitionTime: metav1.NewTime(t0.Add(-19 * time.Minute))},
				{Type: kueuev1beta2.WorkloadFinished, Status: metav1.ConditionTrue, Reason: kueuev1beta2.WorkloadFinishedReasonFailed, LastTransitionTime: preFinTime},
			},
		},
	}
	activeWl := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "job-active-22222",
			Namespace:         "ai-lab",
			UID:               "uid-active",
			CreationTimestamp: admitTime,
			OwnerReferences: []metav1.OwnerReference{
				{APIVersion: "batch/v1", Kind: "Job", Name: "active-job", Controller: &ctrlTrue},
			},
		},
		Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-a"},
		Status: kueuev1beta2.WorkloadStatus{
			Admission: &kueuev1beta2.Admission{ClusterQueue: "cq-a"},
			Conditions: []metav1.Condition{
				{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, LastTransitionTime: admitTime},
			},
		},
	}

	kueueClient := kueuefake.NewSimpleClientset(preFinishedWl, activeWl)
	s := newTestScraper(t, Config{}, nil, kueueClient, nil)
	s.syncInitialWorkloads(context.Background(), t0)

	// Subsequent Modified and Deleted events for the same pre-finished UID must also be ignored.
	s.handleWorkloadWatchEventAt(watch.Modified, preFinishedWl, t0.Add(5*time.Second))
	s.handleWorkloadWatchEventAt(watch.Deleted, preFinishedWl, t0.Add(10*time.Second))

	rawExec, err := os.ReadFile(s.cfg.ExecutionTimeFile)
	if err != nil {
		t.Fatalf("read execution-time.json: %v", err)
	}
	events := readJSONLines[ExecutionTimeEvent](t, rawExec)
	if len(events) != 1 {
		t.Fatalf("expected exactly 1 execution-time event (only active workload), got %d: %+v", len(events), events)
	}
	if events[0].Payload.WorkloadName != "job-active-22222" {
		t.Fatalf("expected active workload event, got %q", events[0].Payload.WorkloadName)
	}

	// Recreating the same Workload name with a new UID must resume tracking normally.
	recreatedWl := activeWl.DeepCopy()
	recreatedWl.Name = preFinishedWl.Name
	recreatedWl.UID = "uid-recreated-new"
	s.handleWorkloadWatchEventAt(watch.Added, recreatedWl, t0.Add(15*time.Second))

	rawExec, err = os.ReadFile(s.cfg.ExecutionTimeFile)
	if err != nil {
		t.Fatalf("re-read execution-time.json: %v", err)
	}
	events = readJSONLines[ExecutionTimeEvent](t, rawExec)
	if len(events) != 2 || events[1].Payload.WorkloadName != preFinishedWl.Name {
		t.Fatalf("expected recreated workload with new UID to be tracked, got %+v", events)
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

func TestDeploymentDeleteAndRelistClearsStaleOwnershipAndAllowsCleanRecreate(t *testing.T) {
	s := newTestScraper(t, Config{}, nil, nil, nil)
	t0 := time.Date(2026, 8, 1, 10, 0, 0, 0, time.UTC)

	mkDep := func(uid string, ts time.Time, ready int32) *appsv1.Deployment {
		return &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "web",
				Namespace:         "ai-lab",
				UID:               k8stypes.UID("uid-" + uid),
				CreationTimestamp: metav1.NewTime(ts),
				Labels:            map[string]string{KueueQueueLabel: "lq-main"},
			},
			Spec: appsv1.DeploymentSpec{
				Replicas: ptr.To[int32](2),
				Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web"}},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "web"}},
					Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "app:v1"}}},
				},
			},
			Status: appsv1.DeploymentStatus{Replicas: 2, ReadyReplicas: ready},
		}
	}

	dep0 := mkDep("inc0", t0, 2)
	s.handleDeploymentWatchEventAt(watch.Added, dep0, t0)
	s.mu.Lock()
	s.deploymentWlStates["Deployment/ai-lab/web"] = map[string]WorkloadState{"pod-web-rs0-aaa": WorkloadStateAdmitted}
	s.ownerStates["Deployment/ai-lab/web"] = WorkloadStateAdmitted
	s.ownerToWorkload["Deployment/ai-lab/web"] = "pod-web-rs0-aaa"
	s.mu.Unlock()

	// Delete Deployment while old replica Workload has not yet been GC'd.
	s.handleDeploymentWatchEventAt(watch.Deleted, dep0, t0.Add(10*time.Second))

	s.mu.Lock()
	if _, ok := s.deploymentWlStates["Deployment/ai-lab/web"]; ok {
		s.mu.Unlock()
		t.Fatalf("expected deploymentWlStates to be cleared on Deployment deletion")
	}
	if _, ok := s.ownerStates["Deployment/ai-lab/web"]; ok {
		s.mu.Unlock()
		t.Fatalf("expected ownerStates to be cleared on Deployment deletion")
	}
	s.mu.Unlock()

	// Recreate same-name Deployment with 0 ready replicas -> must emit New NotAdmitted, not stale Admitted.
	dep1 := mkDep("inc1", t0.Add(10*time.Second+100*time.Millisecond), 0)
	s.handleDeploymentWatchEventAt(watch.Added, dep1, t0.Add(10*time.Second+100*time.Millisecond))

	rawWf, err := os.ReadFile(s.cfg.WorkflowsFile)
	if err != nil {
		t.Fatalf("read workflows.json: %v", err)
	}
	evs := readJSONLines[WorkflowEvent](t, rawWf)
	var newStates []WorkloadState
	for _, ev := range evs {
		if ev.EventType == EventNew && ev.Payload.ObjectKind == "Deployment" && ev.Payload.Name == "web" {
			newStates = append(newStates, ev.WorkloadState)
		}
	}
	if len(newStates) != 2 || newStates[1] != WorkloadStateNotAdmitted {
		t.Fatalf("expected recreated Deployment to start as NotAdmitted, got newStates=%v", newStates)
	}

	// Relist deletion must also clean deploymentUIDToKey, deploymentWlStates, ownerStates, and ownerToWorkload.
	s.mu.Lock()
	s.deploymentWlStates["Deployment/ai-lab/web"] = map[string]WorkloadState{"pod-web-rs1-bbb": WorkloadStateAdmitted}
	s.ownerStates["Deployment/ai-lab/web"] = WorkloadStateAdmitted
	s.ownerToWorkload["Deployment/ai-lab/web"] = "pod-web-rs1-bbb"
	s.mu.Unlock()
	s.reconcileWorkflowDeletionsOnRelist("Deployment", map[string]bool{}, t0.Add(20*time.Second))
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.deploymentUIDToKey["uid-inc1"]; ok {
		t.Fatalf("expected relist deletion to clear deploymentUIDToKey")
	}
	if _, ok := s.deploymentWlStates["Deployment/ai-lab/web"]; ok {
		t.Fatalf("expected relist deletion to clear deploymentWlStates")
	}
	if _, ok := s.ownerStates["Deployment/ai-lab/web"]; ok {
		t.Fatalf("expected relist deletion to clear ownerStates")
	}
}

func TestDeploymentOwnershipNoPoisonOnTransientRSGetErrorAndPodTemplateHashFallback(t *testing.T) {
	t0 := time.Date(2026, 8, 1, 10, 0, 0, 0, time.UTC)
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "web-5bbdc7598f-ccccc",
			Namespace: "ai-lab",
			Labels:    map[string]string{"pod-template-hash": "5bbdc7598f"},
			OwnerReferences: []metav1.OwnerReference{
				{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "web-5bbdc7598f"},
			},
		},
	}
	rs := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "web-5bbdc7598f",
			Namespace: "ai-lab",
			OwnerReferences: []metav1.OwnerReference{
				{APIVersion: "apps/v1", Kind: "Deployment", Name: "web"},
			},
		},
	}
	kubeClient := kubefake.NewSimpleClientset(pod, rs)
	var rsGetCalls int
	kubeClient.PrependReactor("get", "replicasets", func(action k8stesting.Action) (bool, runtime.Object, error) {
		rsGetCalls++
		if rsGetCalls == 1 {
			return true, nil, errors.New("transient apiserver timeout")
		}
		return false, nil, nil
	})
	s := newTestScraper(t, Config{}, kubeClient, nil, nil)

	// First call hits transient ReplicaSets.Get error -> must NOT poison nonDeploymentPods.
	if got, _ := s.resolveDeploymentOwnerForPodWorkload("ai-lab", pod.Name, nil); got != "" {
		t.Fatalf("expected empty owner on transient RS error, got %q", got)
	}
	s.mu.Lock()
	poisoned := s.nonDeploymentPods["ai-lab/"+pod.Name]
	s.mu.Unlock()
	if poisoned {
		t.Fatalf("expected transient RS Get error NOT to poison nonDeploymentPods")
	}

	// Second call retries ReplicaSets.Get after API recovers and resolves Deployment/web.
	if got, _ := s.resolveDeploymentOwnerForPodWorkload("ai-lab", pod.Name, nil); got != "web" {
		t.Fatalf("expected retry to resolve Deployment 'web', got %q (rsGetCalls=%d)", got, rsGetCalls)
	}
	if rsGetCalls != 2 {
		t.Fatalf("expected 2 ReplicaSets.Get calls across transient error + retry, got %d", rsGetCalls)
	}

	// Already-deleted RS (NotFound) falls back to pod-template-hash against tracked Deployment.
	podGoneRS := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "api-7f8b9c-ddddd",
			Namespace: "ai-lab",
			Labels:    map[string]string{"pod-template-hash": "7f8b9c"},
			OwnerReferences: []metav1.OwnerReference{
				{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "api-7f8b9c"},
			},
		},
	}
	kubeClient2 := kubefake.NewSimpleClientset(podGoneRS)
	s2 := newTestScraper(t, Config{}, kubeClient2, nil, nil)
	s2.handleDeploymentWatchEventAt(watch.Added, &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "api",
			Namespace:         "ai-lab",
			CreationTimestamp: metav1.NewTime(t0),
			Labels:            map[string]string{KueueQueueLabel: "lq-main"},
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: ptr.To[int32](1),
			Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "pause:3.9"}}}},
		},
	}, t0)
	if got, _ := s2.resolveDeploymentOwnerForPodWorkload("ai-lab", podGoneRS.Name, nil); got != "api" {
		t.Fatalf("expected pod-template-hash fallback to resolve Deployment 'api' when RS is NotFound, got %q", got)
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

func TestPR19ReviewCompletenessGaps(t *testing.T) {
	hasher := NewSensitiveDataHasher([]string{"corp.example.com/pool"}, nil)
	noop := NewNoopHasher()

	// 1. Job & JobSet PodFailurePolicy.OnExitCodes.ContainerName + JobTemplate ObjectMeta + unconditional OnJobFailureMessagePatterns.
	ctrName := "canary-trainer-ctr"
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "canary-job",
			Namespace:  "ai-lab",
			Finalizers: []string{"corp.example.com/secret-cleanup"},
		},
		Spec: batchv1.JobSpec{
			PodFailurePolicy: &batchv1.PodFailurePolicy{
				Rules: []batchv1.PodFailurePolicyRule{
					{
						Action: batchv1.PodFailurePolicyActionFailJob,
						OnExitCodes: &batchv1.PodFailurePolicyOnExitCodesRequirement{
							ContainerName: ptr.To(ctrName),
							Operator:      batchv1.PodFailurePolicyOnExitCodesOpIn,
							Values:        []int32{42},
						},
					},
				},
			},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Annotations: map[string]string{
						"kubectl.kubernetes.io/default-container":      ctrName,
						"kubectl.kubernetes.io/default-logs-container": ctrName,
						"kueue.x-k8s.io/multikueue-origin-uid":         "deadbeef-1111-2222-3333-444444444444",
						"scheduler.alpha.kubernetes.io/node-selector":  `{"owner":"canary-raw-ns"}`,
						"provreq.kueue.x-k8s.io/reservation-name":      "canary-reservation",
					},
				},
				Spec: corev1.PodSpec{
					ResourceClaims: []corev1.PodResourceClaim{
						{Name: "canary-claim", ResourceClaimTemplateName: ptr.To("canary-claim-tpl")},
					},
					Resources: &corev1.ResourceRequirements{
						Claims: []corev1.ResourceClaim{{Name: "canary-claim", Request: "canary-req"}},
					},
					SchedulingGroup: &corev1.PodSchedulingGroup{PodGroupName: ptr.To("canary-sched-group")},
					SchedulingGates: []corev1.PodSchedulingGate{
						{Name: KueueAdmissionGateName},
						{Name: "corp.example.com/secret-gate"},
					},
					ReadinessGates: []corev1.PodReadinessGate{{ConditionType: "corp.example.com/secret-ready"}},
					SecurityContext: &corev1.PodSecurityContext{
						SELinuxOptions: &corev1.SELinuxOptions{User: "canary-selinux-user"},
						Sysctls:        []corev1.Sysctl{{Name: "net.core.canary", Value: "1"}},
					},
					Tolerations: []corev1.Toleration{
						{Key: "tenant", Operator: corev1.TolerationOpEqual, Value: "acme-secret", Effect: corev1.TaintEffectNoSchedule},
						{Key: "corp.example.com/pool", Operator: corev1.TolerationOpEqual, Value: "pool-secret", Effect: corev1.TaintEffectNoSchedule},
						{Key: "kwok.x-k8s.io/node", Operator: corev1.TolerationOpEqual, Value: "fake", Effect: corev1.TaintEffectNoSchedule},
					},
					Containers: []corev1.Container{
						{
							Name:                   ctrName,
							Image:                  testSecretImage,
							TerminationMessagePath: "/var/log/canary-term.log",
							Resources: corev1.ResourceRequirements{
								Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")},
								Claims:   []corev1.ResourceClaim{{Name: "canary-claim", Request: "canary-req"}},
							},
							SecurityContext: &corev1.SecurityContext{
								SELinuxOptions: &corev1.SELinuxOptions{Role: "canary-selinux-role"},
							},
						},
					},
				},
			},
		},
	}
	jobBytes, _ := json.Marshal(SanitizeJob(job, DefaultPauseImage, hasher))
	jobJSON := string(jobBytes)
	for _, leak := range []string{
		ctrName, "secret-cleanup", "deadbeef-1111", "canary-raw-ns", "canary-reservation",
		"canary-claim", "canary-req", "canary-sched-group", "secret-gate", "secret-ready",
		"canary-selinux-user", "canary-selinux-role", "net.core.canary", "canary-term.log",
		"acme-secret", "pool-secret",
	} {
		if strings.Contains(jobJSON, leak) {
			t.Errorf("SanitizeJob leaked %q in %s", leak, jobJSON)
		}
	}
	wantCtrHash := hasher.HashName(ctrName)
	if !strings.Contains(jobJSON, `"containerName":"`+wantCtrHash+`"`) {
		t.Errorf("expected PodFailurePolicy onExitCodes.containerName to match hashed container name %q in %s", wantCtrHash, jobJSON)
	}
	if !strings.Contains(jobJSON, KueueAdmissionGateName) {
		t.Errorf("expected Kueue scheduling gate to be preserved in %s", jobJSON)
	}
	if !strings.Contains(jobJSON, `"podGroupName":"`+hasher.HashName("canary-sched-group")+`"`) {
		t.Errorf("expected SchedulingGroup.PodGroupName to be hashed in %s", jobJSON)
	}

	// JobSet: unconditional OnJobFailureMessagePatterns stripping (even under NoopHasher),
	// rj.Template.ObjectMeta sanitization, and rj.Template.Spec.PodFailurePolicy containerName hashing.
	js := &jobsetv1alpha2.JobSet{
		ObjectMeta: metav1.ObjectMeta{Name: "canary-js", Namespace: "ai-lab"},
		Spec: jobsetv1alpha2.JobSetSpec{
			FailurePolicy: &jobsetv1alpha2.FailurePolicy{
				Rules: []jobsetv1alpha2.FailurePolicyRule{
					{
						Name:                        "RuleA",
						Action:                      jobsetv1alpha2.RestartJobSet,
						OnJobFailureMessagePatterns: []string{".*canary-app-err.*"},
					},
				},
			},
			ReplicatedJobs: []jobsetv1alpha2.ReplicatedJob{
				{
					Name: "deadbeef",
					Template: batchv1.JobTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{
							Name:         "canary-tpl-name",
							GenerateName: "canary-tpl-gen-",
							Finalizers:   []string{"corp.example.com/tpl-fin"},
							OwnerReferences: []metav1.OwnerReference{
								{APIVersion: "v1", Kind: "Job", Name: "canary-tpl-owner", UID: "12345678-1234-1234-1234-123456789012"},
							},
						},
						Spec: batchv1.JobSpec{
							PodFailurePolicy: job.Spec.PodFailurePolicy.DeepCopy(),
							Template:         corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: ctrName, Image: "img:1"}}}},
						},
					},
				},
			},
		},
	}
	jsNoopBytes, _ := json.Marshal(SanitizeJobSet(js, DefaultPauseImage, noop))
	if strings.Contains(string(jsNoopBytes), "canary-app-err") {
		t.Errorf("expected OnJobFailureMessagePatterns to be stripped even under NoopHasher, got %s", string(jsNoopBytes))
	}
	jsHashBytes, _ := json.Marshal(SanitizeJobSet(js, DefaultPauseImage, hasher))
	jsHashJSON := string(jsHashBytes)
	for _, leak := range []string{ctrName, "deadbeef", "canary-tpl-name", "canary-tpl-gen-", "tpl-fin", "canary-tpl-owner", "12345678-1234"} {
		if strings.Contains(jsHashJSON, leak) {
			t.Errorf("SanitizeJobSet leaked %q in %s", leak, jsHashJSON)
		}
	}
	if !strings.Contains(jsHashJSON, `"containerName":"`+wantCtrHash+`"`) {
		t.Errorf("expected JobSet PodFailurePolicy onExitCodes.containerName to match %q in %s", wantCtrHash, jsHashJSON)
	}

	// 2. Ray sanitization: AutoscalerOptions.SecurityContext, HeadService.Spec.Ports, EntrypointResources, logical Resources.
	secretProfile := "profiles/canary-ray-seccomp.json"
	rayJob := &rayv1.RayJob{
		ObjectMeta: metav1.ObjectMeta{Name: "canary-rayjob", Namespace: "ai-lab"},
		Spec: rayv1.RayJobSpec{
			EntrypointResources: `{"canary_custom_gpu": 2}`,
			RayClusterSpec: &rayv1.RayClusterSpec{
				AutoscalerOptions: &rayv1.AutoscalerOptions{
					SecurityContext: &corev1.SecurityContext{
						SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeLocalhost, LocalhostProfile: &secretProfile},
						SELinuxOptions: &corev1.SELinuxOptions{User: "canary-ray-selinux"},
					},
					Resources: &corev1.ResourceRequirements{
						Claims: []corev1.ResourceClaim{{Name: "canary-ray-claim"}},
					},
				},
				HeadGroupSpec: rayv1.HeadGroupSpec{
					Resources: map[string]string{"canary_head_res": "1"},
					HeadService: &corev1.Service{
						ObjectMeta: metav1.ObjectMeta{Name: "canary-head-svc"},
						Spec: corev1.ServiceSpec{
							Ports: []corev1.ServicePort{{Name: "canary-dashboard-port", Port: 8265}},
						},
					},
					Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "ray-head", Image: "img:1"}}}},
				},
				WorkerGroupSpecs: []rayv1.WorkerGroupSpec{
					{
						GroupName: "abc12345",
						Resources: map[string]string{"canary_worker_res": "4"},
						Template:  corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "ray-worker", Image: "img:1"}}}},
					},
				},
			},
		},
	}
	rjBytes, _ := json.Marshal(SanitizeRayJob(rayJob, DefaultPauseImage, hasher))
	rjJSON := string(rjBytes)
	for _, leak := range []string{
		"canary_custom_gpu", "canary-ray-seccomp", "canary-ray-selinux", "canary-ray-claim",
		"canary_head_res", "canary_worker_res", "canary-dashboard-port", "abc12345",
	} {
		if strings.Contains(rjJSON, leak) {
			t.Errorf("SanitizeRayJob leaked %q in %s", leak, rjJSON)
		}
	}

	// 3. Taints & Tolerations consistency across Node, ResourceFlavor, RuntimeClass, and Pod + Infra OwnerReferences/Finalizers + hardware label preservation.
	wantTenantHash := hasher.HashName("acme-secret")
	wantPoolHash := hasher.HashName("pool-secret")
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "node-0",
			Finalizers: []string{"corp.example.com/node-fin"},
			OwnerReferences: []metav1.OwnerReference{
				{APIVersion: "v1", Kind: "Machine", Name: "canary-machine-0", UID: "eeeeeeee-ffff-0000-1111-222222222222"},
			},
			Labels: map[string]string{
				"tenant":                   "acme-secret",
				"corp.example.com/pool":    "pool-secret",
				"gpu.nvidia.com/model":     "h100-80gb",
				"accelerator.k8s.io/model": "v6e",
				"kubernetes.io/component":  "kubelet",
			},
		},
		Spec: corev1.NodeSpec{
			Taints: []corev1.Taint{
				{Key: "tenant", Value: "acme-secret", Effect: corev1.TaintEffectNoSchedule},
				{Key: "corp.example.com/pool", Value: "pool-secret", Effect: corev1.TaintEffectNoSchedule},
				{Key: "kwok.x-k8s.io/node", Value: "fake", Effect: corev1.TaintEffectNoSchedule},
			},
		},
	}
	nodeBytes, _ := json.Marshal(SanitizeNode(node, hasher))
	nodeJSON := string(nodeBytes)
	for _, leak := range []string{"acme-secret", "pool-secret", "node-fin", "canary-machine-0", "eeeeeeee-ffff"} {
		if strings.Contains(nodeJSON, leak) {
			t.Errorf("SanitizeNode leaked %q in %s", leak, nodeJSON)
		}
	}
	for _, preserved := range []string{"h100-80gb", "v6e", "kubelet", wantTenantHash, wantPoolHash, `"value":"fake"`} {
		if !strings.Contains(nodeJSON, preserved) {
			t.Errorf("SanitizeNode expected %q to be present in %s", preserved, nodeJSON)
		}
	}

	rf := &kueuev1beta2.ResourceFlavor{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "rf-tenant",
			Finalizers: []string{"kueue.x-k8s.io/resource-in-use"},
			OwnerReferences: []metav1.OwnerReference{
				{APIVersion: "v1", Kind: "HelmRelease", Name: "canary-helm-rel", UID: "99999999-0000-1111-2222-333333333333"},
			},
		},
		Spec: kueuev1beta2.ResourceFlavorSpec{
			NodeLabels: map[string]string{"tenant": "acme-secret", "gpu.nvidia.com/model": "h100-80gb"},
			NodeTaints: []corev1.Taint{{Key: "tenant", Value: "acme-secret", Effect: corev1.TaintEffectNoSchedule}},
			Tolerations: []corev1.Toleration{
				{Key: "corp.example.com/pool", Operator: corev1.TolerationOpEqual, Value: "pool-secret", Effect: corev1.TaintEffectNoSchedule},
			},
		},
	}
	rfBytes, _ := json.Marshal(SanitizeResourceFlavor(rf, hasher))
	rfJSON := string(rfBytes)
	for _, leak := range []string{"acme-secret", "pool-secret", "canary-helm-rel", "99999999-0000", "finalizers"} {
		if strings.Contains(rfJSON, leak) {
			t.Errorf("SanitizeResourceFlavor leaked %q in %s", leak, rfJSON)
		}
	}
	for _, preserved := range []string{"h100-80gb", wantTenantHash, wantPoolHash} {
		if !strings.Contains(rfJSON, preserved) {
			t.Errorf("SanitizeResourceFlavor expected %q in %s", preserved, rfJSON)
		}
	}

	rc := &nodev1.RuntimeClass{
		ObjectMeta: metav1.ObjectMeta{Name: "rc-tenant"},
		Scheduling: &nodev1.Scheduling{
			NodeSelector: map[string]string{"tenant": "acme-secret", "gpu.nvidia.com/model": "h100-80gb"},
			Tolerations: []corev1.Toleration{
				{Key: "tenant", Operator: corev1.TolerationOpEqual, Value: "acme-secret", Effect: corev1.TaintEffectNoSchedule},
			},
		},
	}
	rcBytes, _ := json.Marshal(SanitizeRuntimeClass(rc, hasher))
	rcJSON := string(rcBytes)
	if strings.Contains(rcJSON, "acme-secret") || !strings.Contains(rcJSON, wantTenantHash) || !strings.Contains(rcJSON, "h100-80gb") {
		t.Errorf("SanitizeRuntimeClass taint/label hashing mismatch: %s", rcJSON)
	}
}

func TestParseFlagsClusterNameAndBackwardCompat(t *testing.T) {
	cfg, _, _, err := parseFlags("cluster-scraper", []string{"--cluster-name", " management "}, nil)
	if err != nil {
		t.Fatalf("parseFlags failed: %v", err)
	}
	if cfg.ClusterName != "management" {
		t.Fatalf("expected ClusterName='management', got %q", cfg.ClusterName)
	}

	evOmitted, err := json.Marshal(InfraEvent{
		Timestamp: time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC),
		EventType: EventNew,
		Payload:   map[string]any{"kind": "Node"},
	})
	if err != nil {
		t.Fatalf("marshal InfraEvent: %v", err)
	}
	if strings.Contains(string(evOmitted), "clusterName") {
		t.Errorf("expected clusterName to be omitted when unset for backward compatibility, got %s", evOmitted)
	}
}

func TestMultiKueueSanitizationStripsCredentialsAndConnections(t *testing.T) {
	hasher := NewSensitiveDataHasher([]string{"corp.io/*"}, []byte("fixed-unit-test-hash-salt-123456"))

	// 1. MultiKueueCluster with Secret kubeconfig, Path kubeconfig, ClusterProfileRef, status endpoint error, and cloud labels.
	mcSecret := &kueuev1beta2.MultiKueueCluster{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "worker-01",
			UID:        "11112222-3333-4444-5555-666677778888",
			Finalizers: []string{"kueue.x-k8s.io/resource-in-use"},
			Labels: map[string]string{
				"cloud.google.com/gke-cluster-name": "internal-prod-cluster-xyz",
				"topology.gke.io/cluster":           "gke-internal-1",
				"project.cloud.google.com/id":       "secret-gcp-project-999",
				"tenant":                            testSecretValue,
				"topology.kubernetes.io/region":     "us-central1",
			},
			Annotations: map[string]string{
				"kubectl.kubernetes.io/last-applied-configuration": `{"secret":"kubeconfig"}`,
				"kueue.x-k8s.io/multikueue-origin-uid":             "raw-origin-uid",
				"custom.internal.io/endpoint":                      "https://10.128.99.42:6443",
				"kueue.x-k8s.io/scheduling-hint":                   "keep-me",
			},
		},
		Spec: kueuev1beta2.MultiKueueClusterSpec{
			ClusterSource: kueuev1beta2.ClusterSource{
				KubeConfig: &kueuev1beta2.KubeConfig{
					Location:     "worker-01-secret-kubeconfig",
					LocationType: kueuev1beta2.SecretLocationType,
				},
				ClusterProfileRef: &kueuev1beta2.ClusterProfileReference{
					Name: "secret-cluster-profile",
				},
			},
		},
		Status: kueuev1beta2.MultiKueueClusterStatus{
			Conditions: []metav1.Condition{
				{
					Type:    "Active",
					Status:  metav1.ConditionFalse,
					Reason:  "ClientConnectionFailed",
					Message: "dial tcp https://10.128.99.42:6443: x509 certificate token bearer-abc",
				},
			},
		},
	}
	mcMap := SanitizeMultiKueueCluster(mcSecret, hasher)
	if _, hasSpec := mcMap["spec"]; hasSpec {
		t.Errorf("SanitizeMultiKueueCluster must omit spec, got %+v", mcMap["spec"])
	}
	if _, hasStatus := mcMap["status"]; hasStatus {
		t.Errorf("SanitizeMultiKueueCluster must omit status, got %+v", mcMap["status"])
	}
	mcMeta, ok := mcMap["metadata"].(map[string]any)
	if !ok || mcMeta["name"] != "worker-01" {
		t.Fatalf("SanitizeMultiKueueCluster unexpected metadata: %+v", mcMap["metadata"])
	}
	mcLabels, _ := mcMeta["labels"].(map[string]any)
	if mcLabels["topology.kubernetes.io/region"] != "us-central1" || mcLabels["tenant"] != hasher.HashName(testSecretValue) {
		t.Errorf("SanitizeMultiKueueCluster unexpected labels: %+v", mcLabels)
	}
	mcBytes, err := json.Marshal(mcMap)
	if err != nil {
		t.Fatalf("json.Marshal(mcMap): %v", err)
	}
	mcJSON := string(mcBytes)
	for _, forbidden := range []string{
		"clusterSource", "kubeConfig", "clusterProfileRef", "worker-01-secret-kubeconfig",
		"secret-cluster-profile", "Secret", "10.128.99.42", "bearer-abc", `"status"`, `"spec"`,
		"internal-prod-cluster-xyz", "gke-internal-1", "secret-gcp-project-999", testSecretValue,
		"11112222-3333", "finalizers", "raw-origin-uid", "custom.internal.io",
	} {
		if strings.Contains(mcJSON, forbidden) {
			t.Errorf("SanitizeMultiKueueCluster leaked %q in %s", forbidden, mcJSON)
		}
	}
	if !strings.Contains(mcJSON, `"name":"worker-01"`) || !strings.Contains(mcJSON, "us-central1") || !strings.Contains(mcJSON, `"keep-me"`) {
		t.Errorf("SanitizeMultiKueueCluster lost expected plain cluster name or scheduling metadata: %s", mcJSON)
	}

	// 2. MultiKueueCluster with Path locationType.
	mcPath := &kueuev1beta2.MultiKueueCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "worker-02"},
		Spec: kueuev1beta2.MultiKueueClusterSpec{
			ClusterSource: kueuev1beta2.ClusterSource{
				KubeConfig: &kueuev1beta2.KubeConfig{
					Location:     "/etc/kueue/secrets/worker-02.kubeconfig",
					LocationType: kueuev1beta2.PathLocationType,
				},
			},
		},
	}
	mcPathBytes, err := json.Marshal(SanitizeMultiKueueCluster(mcPath, NoopHasher{}))
	if err != nil {
		t.Fatalf("json.Marshal(mcPath): %v", err)
	}
	if strings.Contains(string(mcPathBytes), "worker-02.kubeconfig") || strings.Contains(string(mcPathBytes), "clusterSource") {
		t.Errorf("SanitizeMultiKueueCluster leaked kubeconfig path: %s", mcPathBytes)
	}

	// 3. MultiKueueConfig keeps plain worker cluster list even under --hash-names.
	mkCfg := &kueuev1beta2.MultiKueueConfig{
		ObjectMeta: metav1.ObjectMeta{Name: "mk-cfg"},
		Spec: kueuev1beta2.MultiKueueConfigSpec{
			Clusters: []string{"worker-01", "worker-02"},
		},
	}
	mkCfgBytes, err := json.Marshal(SanitizeMultiKueueConfig(mkCfg, hasher))
	if err != nil {
		t.Fatalf("json.Marshal(mkCfg): %v", err)
	}
	mkCfgJSON := string(mkCfgBytes)
	if !strings.Contains(mkCfgJSON, `"clusters":["worker-01","worker-02"]`) || !strings.Contains(mkCfgJSON, `"name":"mk-cfg"`) {
		t.Errorf("SanitizeMultiKueueConfig unexpected output: %s", mkCfgJSON)
	}

	// 4. AdmissionCheck uses a fail-closed (apiGroup, kind) allowlist:
	//    - kueue.x-k8s.io/MultiKueueConfig: kept plain
	//    - kueue.x-k8s.io/ProvisioningRequestConfig: kept with name hashed under --hash-names
	//    - Secret/ConfigMap/ClusterProfile and third-party CRDs: stripped
	acSafe := &kueuev1beta2.AdmissionCheck{
		ObjectMeta: metav1.ObjectMeta{Name: "multikueue-ac"},
		Spec: kueuev1beta2.AdmissionCheckSpec{
			ControllerName: kueuev1beta2.MultiKueueControllerName,
			Parameters: &kueuev1beta2.AdmissionCheckParametersReference{
				APIGroup: "kueue.x-k8s.io",
				Kind:     "MultiKueueConfig",
				Name:     "mk-cfg",
			},
		},
		Status: kueuev1beta2.AdmissionCheckStatus{
			Conditions: []metav1.Condition{{Type: "Active", Status: metav1.ConditionTrue, Message: "internal-msg"}},
		},
	}
	acSafeMap := SanitizeAdmissionCheck(acSafe, hasher)
	acSafeSpec, _ := acSafeMap["spec"].(map[string]any)
	acSafeParams, _ := acSafeSpec["parameters"].(map[string]any)
	if acSafeParams["name"] != "mk-cfg" || acSafeParams["kind"] != "MultiKueueConfig" {
		t.Errorf("SanitizeAdmissionCheck unexpected MultiKueueConfig parameters: %+v", acSafeParams)
	}
	acSafeBytes, err := json.Marshal(acSafeMap)
	if err != nil {
		t.Fatalf("json.Marshal(acSafe): %v", err)
	}
	acSafeJSON := string(acSafeBytes)
	if !strings.Contains(acSafeJSON, `"controllerName":"kueue.x-k8s.io/multikueue"`) || !strings.Contains(acSafeJSON, `"name":"mk-cfg"`) {
		t.Errorf("SanitizeAdmissionCheck missing scheduling spec: %s", acSafeJSON)
	}
	if strings.Contains(acSafeJSON, `"status"`) || strings.Contains(acSafeJSON, "internal-msg") {
		t.Errorf("SanitizeAdmissionCheck leaked status: %s", acSafeJSON)
	}

	acProv := &kueuev1beta2.AdmissionCheck{
		ObjectMeta: metav1.ObjectMeta{Name: "provreq-ac"},
		Spec: kueuev1beta2.AdmissionCheckSpec{
			ControllerName: "kueue.x-k8s.io/provisioning-request",
			Parameters: &kueuev1beta2.AdmissionCheckParametersReference{
				APIGroup: "kueue.x-k8s.io",
				Kind:     "ProvisioningRequestConfig",
				Name:     "secret-dws-template-cfg",
			},
		},
	}
	acProvHashed := SanitizeAdmissionCheck(acProv, hasher)
	provParamsHashed, _ := acProvHashed["spec"].(map[string]any)["parameters"].(map[string]any)
	if provParamsHashed["name"] != hasher.HashName("secret-dws-template-cfg") {
		t.Errorf("expected ProvisioningRequestConfig parameters.name to be hashed to %q, got %+v", hasher.HashName("secret-dws-template-cfg"), provParamsHashed)
	}
	acProvPlain := SanitizeAdmissionCheck(acProv, NoopHasher{})
	provParamsPlain, _ := acProvPlain["spec"].(map[string]any)["parameters"].(map[string]any)
	if provParamsPlain["name"] != "secret-dws-template-cfg" {
		t.Errorf("expected ProvisioningRequestConfig parameters.name plain under NoopHasher, got %+v", provParamsPlain)
	}

	for _, bad := range []struct {
		apiGroup string
		kind     string
	}{
		{"", "Secret"},
		{"", "ConfigMap"},
		{"multicluster.x-k8s.io", "ClusterProfile"},
		{"secrets-store.csi.x-k8s.io", "SecretProviderClass"},
		{"external-secrets.io", "ExternalSecret"},
		{"external-secrets.io", "ClusterSecretStore"},
		{"corp.example.com", "CustomAuthConfig"},
		{"corp.example.com", "MultiKueueConfig"}, // wrong apiGroup must be rejected
	} {
		acBad := &kueuev1beta2.AdmissionCheck{
			ObjectMeta: metav1.ObjectMeta{Name: "bad-ac"},
			Spec: kueuev1beta2.AdmissionCheckSpec{
				ControllerName: "custom.io/check",
				Parameters: &kueuev1beta2.AdmissionCheckParametersReference{
					APIGroup: bad.apiGroup,
					Kind:     bad.kind,
					Name:     "sensitive-ref-" + strings.ToLower(bad.kind),
				},
			},
		}
		acBadMap := SanitizeAdmissionCheck(acBad, hasher)
		if specMap, ok := acBadMap["spec"].(map[string]any); ok {
			if _, hasParams := specMap["parameters"]; hasParams {
				t.Errorf("SanitizeAdmissionCheck did not strip %s/%s parameter ref: %+v", bad.apiGroup, bad.kind, specMap)
			}
		}
		acBadBytes, err := json.Marshal(acBadMap)
		if err != nil {
			t.Fatalf("json.Marshal(acBad): %v", err)
		}
		if strings.Contains(string(acBadBytes), "parameters") || strings.Contains(string(acBadBytes), "sensitive-ref") {
			t.Errorf("SanitizeAdmissionCheck leaked %s/%s parameter ref: %s", bad.apiGroup, bad.kind, acBadBytes)
		}
	}

	// 5. Configuration multiKueue sanitization keeps scheduling fields and strips clusterProfile/execConfig.
	cfgYAML := `
apiVersion: config.kueue.x-k8s.io/v1beta2
kind: Configuration
clientConnection:
  qps: 100
multiKueue:
  gcInterval: 1m
  origin: prod-mk
  workerLostTimeout: 15m
  dispatcherName: kueue.x-k8s.io/multikueue-dispatcher-incremental
  externalFrameworks:
    - name: TrainJob.trainer.kubeflow.org/v1alpha1
  incrementalDispatcherConfig:
    stepSize: 2
  clusterProfile:
    accessProviders:
      - name: gke-secret-provider
        execConfig:
          command: /usr/bin/gke-gcloud-auth-plugin
          args: ["--cluster=https://10.128.99.42"]
    credentialsProviders:
      - name: legacy-cred
`
	sanCfg, ok := SanitizeKueueConfigurationYAML(cfgYAML)
	if !ok {
		t.Fatalf("SanitizeKueueConfigurationYAML returned ok=false")
	}
	sanCfgBytes, err := json.Marshal(sanCfg)
	if err != nil {
		t.Fatalf("json.Marshal(sanCfg): %v", err)
	}
	sanCfgJSON := string(sanCfgBytes)
	for _, want := range []string{"prod-mk", "multikueue-dispatcher-incremental", "workerLostTimeout", "gcInterval", "stepSize", "TrainJob"} {
		if !strings.Contains(sanCfgJSON, want) {
			t.Errorf("SanitizeKueueConfigurationYAML missing %q in %s", want, sanCfgJSON)
		}
	}
	for _, leak := range []string{"clusterProfile", "accessProviders", "credentialsProviders", "execConfig", "gke-gcloud-auth-plugin", "10.128.99.42", "clientConnection"} {
		if strings.Contains(sanCfgJSON, leak) {
			t.Errorf("SanitizeKueueConfigurationYAML leaked %q in %s", leak, sanCfgJSON)
		}
	}
}

func TestMultiKueueInfraScrapingAndZeroSecretReads(t *testing.T) {
	t0 := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)

	for _, hashNames := range []bool{false, true} {
		t.Run(fmt.Sprintf("hashNames=%t", hashNames), func(t *testing.T) {
			kubeClient := kubefake.NewSimpleClientset(
				&corev1.Secret{
					ObjectMeta: metav1.ObjectMeta{Name: "worker-01-kubeconfig", Namespace: "kueue-system"},
					Data:       map[string][]byte{"kubeconfig": []byte("server: https://10.128.99.42:6443 token: super-secret-token")},
				},
				&corev1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{Name: "worker-connection-cm", Namespace: "kueue-system"},
					Data:       map[string]string{"kubeconfig": "token: another-secret"},
				},
				&corev1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{Name: DefaultKueueConfigMapName, Namespace: DefaultKueueNamespace},
					Data: map[string]string{
						"controller_manager_config.yaml": `
apiVersion: config.kueue.x-k8s.io/v1beta2
kind: Configuration
multiKueue:
  origin: fleet-mgr
  dispatcherName: kueue.x-k8s.io/multikueue-dispatcher-all-at-once
  clusterProfile:
    accessProviders:
      - name: secret-provider
        execConfig:
          command: /secret/auth
`,
					},
				},
			)

			kueueClient := kueuefake.NewSimpleClientset(
				&kueuev1beta2.AdmissionCheck{
					ObjectMeta: metav1.ObjectMeta{Name: "multikueue-ac"},
					Spec: kueuev1beta2.AdmissionCheckSpec{
						ControllerName: kueuev1beta2.MultiKueueControllerName,
						Parameters: &kueuev1beta2.AdmissionCheckParametersReference{
							APIGroup: "kueue.x-k8s.io",
							Kind:     "MultiKueueConfig",
							Name:     "multikueue-cfg",
						},
					},
				},
				&kueuev1beta2.MultiKueueConfig{
					ObjectMeta: metav1.ObjectMeta{Name: "multikueue-cfg"},
					Spec: kueuev1beta2.MultiKueueConfigSpec{
						Clusters: []string{"worker-01", "worker-02"},
					},
				},
				&kueuev1beta2.MultiKueueCluster{
					ObjectMeta: metav1.ObjectMeta{Name: "worker-01"},
					Spec: kueuev1beta2.MultiKueueClusterSpec{
						ClusterSource: kueuev1beta2.ClusterSource{
							KubeConfig: &kueuev1beta2.KubeConfig{
								Location:     "worker-01-kubeconfig",
								LocationType: kueuev1beta2.SecretLocationType,
							},
						},
					},
					Status: kueuev1beta2.MultiKueueClusterStatus{
						Conditions: []metav1.Condition{{Type: "Active", Status: metav1.ConditionTrue, Message: "Connected https://10.128.99.42:6443"}},
					},
				},
				&kueuev1beta2.ClusterQueue{
					ObjectMeta: metav1.ObjectMeta{Name: "fleet-cq"},
					Spec: kueuev1beta2.ClusterQueueSpec{
						AdmissionChecksStrategy: &kueuev1beta2.AdmissionChecksStrategy{
							AdmissionChecks: []kueuev1beta2.AdmissionCheckStrategyRule{
								{Name: "multikueue-ac"},
							},
						},
					},
				},
			)

			// Seed a ClusterProfile in dynamicClient to assert the scraper NEVER reads clusterprofiles.
			dynScheme := runtime.NewScheme()
			clusterProfileGVR := schema.GroupVersionResource{Group: "multicluster.x-k8s.io", Version: "v1alpha1", Resource: "clusterprofiles"}
			dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
				dynScheme,
				map[schema.GroupVersionResource]string{
					clusterProfileGVR: "ClusterProfileList",
					lwsGVR:            "LeaderWorkerSetList",
					rayJobGVR:         "RayJobList",
					rayClusterGVR:     "RayClusterList",
				},
				&unstructured.Unstructured{
					Object: map[string]any{
						"apiVersion": "multicluster.x-k8s.io/v1alpha1",
						"kind":       "ClusterProfile",
						"metadata":   map[string]any{"name": "worker-01-profile", "namespace": "kueue-system"},
						"spec":       map[string]any{"displayName": "secret-cluster-profile"},
					},
				},
			)

			scraper := newTestScraper(t, Config{
				ClusterName: "management",
				HashNames:   hashNames,
				HashSalt:    []byte("fixed-unit-test-hash-salt-123456"),
			}, kubeClient, kueueClient, dynClient)
			scraper.scrapeOnceAt(context.Background(), t0, nil)

			// Simulate watch Update & Deleted on MultiKueueCluster / MultiKueueConfig.
			scraper.handleInfraObjectWatchEventAt(
				watch.Modified,
				"MultiKueueConfig",
				"multikueue-cfg",
				"multikueue-cfg",
				"",
				SanitizeMultiKueueConfig(&kueuev1beta2.MultiKueueConfig{
					ObjectMeta: metav1.ObjectMeta{Name: "multikueue-cfg"},
					Spec:       kueuev1beta2.MultiKueueConfigSpec{Clusters: []string{"worker-01"}},
				}, scraper.hasher),
				t0.Add(5*time.Second),
			)
			scraper.handleInfraObjectWatchEventAt(
				watch.Deleted,
				"MultiKueueCluster",
				"worker-01",
				"worker-01",
				"",
				SanitizeMultiKueueCluster(&kueuev1beta2.MultiKueueCluster{ObjectMeta: metav1.ObjectMeta{Name: "worker-01"}}, scraper.hasher),
				t0.Add(6*time.Second),
			)
			scraper.syncLogs()

			// Assert NEVER accessed Secrets, ClusterProfiles, or non-kueue-manager-config ConfigMaps.
			for _, act := range kubeClient.Actions() {
				if act.GetResource().Resource == "secrets" {
					t.Fatalf("scraper must NEVER issue API actions on secrets, saw %s", act.GetVerb())
				}
				if act.GetResource().Resource == "configmaps" {
					if getAct, ok := act.(k8stesting.GetAction); ok && getAct.GetName() != DefaultKueueConfigMapName {
						t.Fatalf("scraper accessed unexpected ConfigMap %q", getAct.GetName())
					}
					if act.GetVerb() == "list" || act.GetVerb() == "watch" {
						t.Fatalf("scraper must not list or watch arbitrary ConfigMaps")
					}
				}
			}
			for _, act := range dynClient.Actions() {
				if act.GetResource().Resource == "clusterprofiles" {
					t.Fatalf("scraper must NEVER issue API actions on clusterprofiles, saw %s", act.GetVerb())
				}
			}

			rawInfra, err := os.ReadFile(scraper.cfg.InfraFile)
			if err != nil {
				t.Fatalf("read infra.json: %v", err)
			}
			if strings.Contains(string(rawInfra), "super-secret-token") || strings.Contains(string(rawInfra), "worker-01-kubeconfig") || strings.Contains(string(rawInfra), "secret-cluster-profile") || strings.Contains(string(rawInfra), "10.128.99.42") || strings.Contains(string(rawInfra), "clusterSource") || strings.Contains(string(rawInfra), "clusterProfile") {
				t.Fatalf("infra.json leaked credential/connection data:\n%s", rawInfra)
			}

			events := readJSONLines[InfraEvent](t, rawInfra)
			seenKinds := map[string]int{}
			for _, ev := range events {
				if ev.ClusterName != "management" {
					t.Errorf("expected infra event clusterName='management', got %q", ev.ClusterName)
				}
				m, _ := ev.Payload.(map[string]any)
				k, _ := m["kind"].(string)
				seenKinds[k]++
			}
			for _, reqKind := range []string{"Configuration", "ClusterQueue", "AdmissionCheck", "MultiKueueConfig", "MultiKueueCluster"} {
				if seenKinds[reqKind] == 0 {
					t.Errorf("expected %s event(s) in infra.json, counts=%v", reqKind, seenKinds)
				}
			}
			if seenKinds["MultiKueueConfig"] != 2 || seenKinds["MultiKueueCluster"] != 2 {
				t.Errorf("expected initial New + watch Update/Deleted for MultiKueue CRs, got counts=%v", seenKinds)
			}
		})
	}

	// Verify DisableKueueConfig (e.g., --kueue-namespace "" or --kueue-configmap "") issues zero ConfigMap or Deployment reads.
	t.Run("disableKueueConfig", func(t *testing.T) {
		kubeClient := kubefake.NewSimpleClientset(
			&corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: DefaultKueueConfigMapName, Namespace: DefaultKueueNamespace},
				Data:       map[string]string{"controller_manager_config.yaml": "apiVersion: config.kueue.x-k8s.io/v1beta2\nkind: Configuration\n"},
			},
		)
		s := newTestScraper(t, Config{DisableKueueConfig: true}, kubeClient, nil, nil)
		s.scrapeKueueConfiguration(context.Background(), t0)
		for _, act := range kubeClient.Actions() {
			if act.GetResource().Resource == "configmaps" || act.GetResource().Resource == "deployments" {
				t.Fatalf("expected zero configmaps/deployments reads when DisableKueueConfig=true, saw %s %s", act.GetVerb(), act.GetResource().Resource)
			}
		}
	})
}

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

func TestRunWatchLoopHandles410BookmarksAndClosedChannels(t *testing.T) {
	tests := []struct {
		name      string
		initialRV string
		scenario  func(t *testing.T, cancel context.CancelFunc) (relist func(context.Context) (string, error), watchFn func(context.Context, metav1.ListOptions) (watch.Interface, error), wantRelists int, wantWatchRVs []string, wantEvents int)
	}{
		{
			name:      "410 Gone returned as watch error triggers relist and resumes from new RV",
			initialRV: "10",
			scenario: func(t *testing.T, cancel context.CancelFunc) (func(context.Context) (string, error), func(context.Context, metav1.ListOptions) (watch.Interface, error), int, []string, int) {
				var relistCalls int
				var watchCalls int
				relist := func(ctx context.Context) (string, error) {
					relistCalls++
					return "20", nil
				}
				watchFn := func(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error) {
					watchCalls++
					if watchCalls == 1 {
						return nil, apierrors.NewGone("too old resource version: 10 (20)")
					}
					fw := watch.NewFake()
					go func() {
						fw.Add(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p1", ResourceVersion: "21"}})
						cancel()
					}()
					return fw, nil
				}
				return relist, watchFn, 1, []string{"10", "20"}, 1
			},
		},
		{
			name:      "410 Gone delivered as watch.Error status event triggers relist",
			initialRV: "10",
			scenario: func(t *testing.T, cancel context.CancelFunc) (func(context.Context) (string, error), func(context.Context, metav1.ListOptions) (watch.Interface, error), int, []string, int) {
				var watchCalls int
				relist := func(ctx context.Context) (string, error) {
					return "30", nil
				}
				watchFn := func(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error) {
					watchCalls++
					fw := watch.NewFake()
					if watchCalls == 1 {
						go func() {
							status := apierrors.NewResourceExpired("too old resource version").Status()
							fw.Error(&status)
						}()
						return fw, nil
					}
					go func() {
						fw.Add(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p2", ResourceVersion: "31"}})
						cancel()
					}()
					return fw, nil
				}
				return relist, watchFn, 1, []string{"10", "30"}, 1
			},
		},
		{
			name:      "bookmark advances RV and closed channel reconnects without relist",
			initialRV: "10",
			scenario: func(t *testing.T, cancel context.CancelFunc) (func(context.Context) (string, error), func(context.Context, metav1.ListOptions) (watch.Interface, error), int, []string, int) {
				var watchCalls int
				relist := func(ctx context.Context) (string, error) {
					t.Errorf("unexpected relist on bookmark + clean channel close")
					return "99", nil
				}
				watchFn := func(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error) {
					watchCalls++
					fw := watch.NewFake()
					if watchCalls == 1 {
						go func() {
							fw.Action(watch.Bookmark, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{ResourceVersion: "15"}})
							fw.Stop() // closes ResultChan cleanly
						}()
						return fw, nil
					}
					go func() {
						fw.Add(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p3", ResourceVersion: "16"}})
						cancel()
					}()
					return fw, nil
				}
				return relist, watchFn, 0, []string{"10", "15"}, 1
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			baseRelist, baseWatch, wantRelists, wantWatchRVs, wantEvents := tc.scenario(t, cancel)
			var gotRelists int
			var gotWatchRVs []string
			var gotEvents int

			runWatchLoop(ctx, watchLoopConfig{
				name:         "TestPods",
				initialRV:    tc.initialRV,
				retryBackoff: time.Millisecond,
				sleep:        func(context.Context, time.Duration) {},
				relist: func(ctx context.Context) (string, error) {
					gotRelists++
					return baseRelist(ctx)
				},
				watch: func(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error) {
					gotWatchRVs = append(gotWatchRVs, opts.ResourceVersion)
					return baseWatch(ctx, opts)
				},
				handleEvent: func(ev watch.Event) {
					gotEvents++
				},
			})

			if gotRelists != wantRelists {
				t.Errorf("relist count = %d, want %d", gotRelists, wantRelists)
			}
			if !slices.Equal(gotWatchRVs, wantWatchRVs) {
				t.Errorf("watch RVs = %v, want %v", gotWatchRVs, wantWatchRVs)
			}
			if gotEvents != wantEvents {
				t.Errorf("handled events = %d, want %d", gotEvents, wantEvents)
			}
		})
	}
}

type customTestHasher struct {
	prefix string
}

func (c customTestHasher) IsEnabled() bool { return true }
func (c customTestHasher) HashName(val string) string {
	if val == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(c.prefix + ":" + val))
	return "h-" + hex.EncodeToString(sum[:16])
}
func (c customTestHasher) HashPodSetName(val string) string {
	sum := sha256.Sum256([]byte(c.prefix + ":ps:" + val))
	return "r-" + hex.EncodeToString(sum[:4])
}
func (c customTestHasher) HashNameForKind(kind, name string) string { return c.HashName(name) }
func (c customTestHasher) ShouldHashLabel(string) bool              { return false }
func (c customTestHasher) ShouldHashWorkloadLabel(string) bool      { return false }

func TestPR28SanitizationHardeningC1AndC54(t *testing.T) {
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

func TestPR28NodeDigestSuppressesVolatileFailureNoiseReview2Item6(t *testing.T) {
	t1 := metav1.NewTime(time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC))
	t2 := metav1.NewTime(time.Date(2026, 7, 1, 12, 1, 0, 0, time.UTC))

	n1 := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-0", ResourceVersion: "100"},
		Spec: corev1.NodeSpec{
			Taints: []corev1.Taint{
				{Key: "node.kubernetes.io/unreachable", Effect: corev1.TaintEffectNoExecute, TimeAdded: &t1},
				{Key: "node.kubernetes.io/not-ready", Effect: corev1.TaintEffectNoSchedule, TimeAdded: &t1},
			},
		},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{
				{Type: corev1.NodeReady, Status: corev1.ConditionFalse, Reason: "KubeletStopped", LastHeartbeatTime: t1, LastTransitionTime: t1},
				{Type: corev1.NodeDiskPressure, Status: corev1.ConditionFalse, Reason: "KubeletHasNoDiskPressure", LastHeartbeatTime: t1, LastTransitionTime: t1},
			},
		},
	}
	n2 := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-0", ResourceVersion: "105"},
		Spec: corev1.NodeSpec{
			// Reordered taints with updated TimeAdded -> MUST produce identical digest.
			Taints: []corev1.Taint{
				{Key: "node.kubernetes.io/not-ready", Effect: corev1.TaintEffectNoSchedule, TimeAdded: &t2},
				{Key: "node.kubernetes.io/unreachable", Effect: corev1.TaintEffectNoExecute, TimeAdded: &t2},
			},
		},
		Status: corev1.NodeStatus{
			// Reordered conditions with updated LastHeartbeatTime & LastTransitionTime -> MUST produce identical digest.
			Conditions: []corev1.NodeCondition{
				{Type: corev1.NodeDiskPressure, Status: corev1.ConditionFalse, Reason: "KubeletHasNoDiskPressure", LastHeartbeatTime: t2, LastTransitionTime: t2},
				{Type: corev1.NodeReady, Status: corev1.ConditionFalse, Reason: "KubeletStopped", LastHeartbeatTime: t2, LastTransitionTime: t2},
			},
		},
	}
	d1 := canonicalDigest(SanitizeNode(n1, NoopHasher{}))
	d2 := canonicalDigest(SanitizeNode(n2, NoopHasher{}))
	if d1 != d2 {
		t.Errorf("expected identical Node digest across TimeAdded/LastTransitionTime/reordering noise, got %s vs %s", d1, d2)
	}

	// Changing Ready condition status MUST change the digest.
	n3 := n2.DeepCopy()
	n3.Status.Conditions[1].Status = corev1.ConditionTrue
	if d3 := canonicalDigest(SanitizeNode(n3, NoopHasher{})); d3 == d1 {
		t.Errorf("expected Node digest to change when Ready condition flips to True")
	}
}

func TestPR28TwoPhaseT0OrderingAndReadyMarker(t *testing.T) {
	t0 := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)

	kubeClient := kubefake.NewSimpleClientset(
		&corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				Name:   "custom-ns",
				Labels: map[string]string{"team-managed": "yes"},
			},
		},
		&corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: DefaultKueueConfigMapName, Namespace: DefaultKueueNamespace},
			Data: map[string]string{
				"controller_manager_config.yaml": `
apiVersion: config.kueue.x-k8s.io/v1beta2
kind: Configuration
manageJobsWithoutQueueName: true
managedJobsNamespaceSelector:
  matchLabels:
    team-managed: "yes"
`,
			},
		},
		// Queue-less t0 Job in custom-labeled namespace.
		&batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "queueless-job",
				Namespace:         "custom-ns",
				CreationTimestamp: metav1.NewTime(t0.Add(-10 * time.Second)),
			},
			Spec: batchv1.JobSpec{
				Suspend: ptr.To(false),
				Template: corev1.PodTemplateSpec{
					Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "img:1"}}},
				},
			},
		},
		// Already-ungated t0 standalone Pod without queue label in custom-labeled namespace.
		&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "queueless-pod",
				Namespace:         "custom-ns",
				UID:               "uid-queueless-pod",
				CreationTimestamp: metav1.NewTime(t0.Add(-10 * time.Second)),
			},
			Spec: corev1.PodSpec{
				NodeName:   "node-0",
				Containers: []corev1.Container{{Name: "c", Image: "img:1"}},
			},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		},
	)

	// Worker t0 prebuilt JobSet + Admitted Workload WITHOUT OwnerReferences yet!
	jsClient := jobsetfake.NewSimpleClientset(
		&jobsetv1alpha2.JobSet{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "mk-t0-js",
				Namespace:         "custom-ns",
				UID:               "worker-js-uid",
				CreationTimestamp: metav1.NewTime(t0.Add(-15 * time.Second)),
				Labels: map[string]string{
					KueueQueueLabel:            "lq",
					KueueMultiKueueOriginLabel: "multikueue",
					KueuePrebuiltWorkloadLabel: "jobset-mk-t0-js-12345",
				},
				Annotations: map[string]string{
					KueueMultiKueueOriginUIDAnnotation:                   "mgr-js-uid-9999",
					"kueue-optimizer.gke.io/true-execution-time-seconds": "120",
					"kueue-optimizer.gke.io/missing-duration-multiplier": "2.5",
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
									Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "w", Image: "img:1"}}},
								},
							},
						},
					},
				},
			},
		},
	)
	kueueClient := kueuefake.NewSimpleClientset(
		&kueuev1beta2.Workload{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "jobset-mk-t0-js-12345",
				Namespace:         "custom-ns",
				UID:               "wl-uid-1",
				CreationTimestamp: metav1.NewTime(t0.Add(-16 * time.Second)),
				Labels:            map[string]string{KueueMultiKueueOriginLabel: "multikueue"},
			},
			Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq"},
			Status: kueuev1beta2.WorkloadStatus{
				Admission: &kueuev1beta2.Admission{ClusterQueue: "cq"},
				Conditions: []metav1.Condition{
					{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0.Add(-14 * time.Second))},
				},
			},
		},
	)

	outDir := t.TempDir()
	readyDir := t.TempDir()
	readyPath := filepath.Join(readyDir, "scraper.ready")

	infraLog, err := NewJSONEventLog(filepath.Join(outDir, "infra.json"))
	if err != nil {
		t.Fatalf("NewJSONEventLog(infra): %v", err)
	}
	wfLog, err := NewJSONEventLog(filepath.Join(outDir, "workflows.json"))
	if err != nil {
		t.Fatalf("NewJSONEventLog(wf): %v", err)
	}
	execLog, err := NewJSONEventLog(filepath.Join(outDir, "execution-time.json"))
	if err != nil {
		t.Fatalf("NewJSONEventLog(exec): %v", err)
	}
	t.Cleanup(func() {
		_ = infraLog.Close()
		_ = wfLog.Close()
		_ = execLog.Close()
	})

	s := NewScraper(Config{
		ClusterName:       "worker-01",
		Interval:          time.Hour,
		Duration:          40 * time.Millisecond,
		InfraFile:         filepath.Join(outDir, "infra.json"),
		WorkflowsFile:     filepath.Join(outDir, "workflows.json"),
		ExecutionTimeFile: filepath.Join(outDir, "execution-time.json"),
		ReadyFile:         readyPath,
		PauseImage:        DefaultPauseImage,
	}, kubeClient, kueueClient, jsClient, nil, infraLog, wfLog, execLog)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := s.Run(ctx); err != nil {
		t.Fatalf("Scraper.Run: %v", err)
	}

	// Verify ready marker written atomically outside OutputDir, and OutputDir has ONLY the 3 trace files.
	readyBytes, err := os.ReadFile(readyPath)
	if err != nil {
		t.Fatalf("expected ReadyFile at %s: %v", readyPath, err)
	}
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
	execRaw, err := os.ReadFile(s.cfg.ExecutionTimeFile)
	if err != nil {
		t.Fatalf("read execution-time.json: %v", err)
	}
	execEvs := readJSONLines[ExecutionTimeEvent](t, execRaw)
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
	wfRaw, err := os.ReadFile(s.cfg.WorkflowsFile)
	if err != nil {
		t.Fatalf("read workflows.json: %v", err)
	}
	wfKinds := map[string]bool{}
	for _, ev := range readJSONLines[WorkflowEvent](t, wfRaw) {
		wfKinds[ev.Payload.ObjectKind+"/"+ev.Payload.Name] = true
	}
	if !wfKinds["Job/queueless-job"] || !wfKinds["Pod/queueless-pod"] || !wfKinds["JobSet/mk-t0-js"] {
		t.Errorf("expected queueless-job, queueless-pod, and mk-t0-js at t0, got %v", wfKinds)
	}
}

func TestPR28MultiKueueFailoverUIDReuseAndSameSecondReadmission(t *testing.T) {
	t0 := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)
	s := newTestScraper(t, Config{ClusterName: "management"}, nil, nil, nil)

	js := &jobsetv1alpha2.JobSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "failover-js",
			Namespace:         "ai-lab",
			UID:               "js-uid-1",
			CreationTimestamp: metav1.NewTime(t0),
			Labels:            map[string]string{KueueQueueLabel: "lq"},
		},
		Spec: jobsetv1alpha2.JobSetSpec{
			ManagedBy: ptr.To(KueueMultiKueueControllerName),
			Suspend:   ptr.To(true),
			ReplicatedJobs: []jobsetv1alpha2.ReplicatedJob{
				{Name: "w", Replicas: 1, Template: batchv1.JobTemplateSpec{Spec: batchv1.JobSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "img:1"}}}}}}},
			},
		},
	}
	s.handleJobSetWatchEventAt(watch.Added, js, t0, false)

	// 1. Admitted on worker-01 at t0+1s.
	wl1 := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "wl-failover",
			Namespace:         "ai-lab",
			UID:               "wl-uid-v1",
			CreationTimestamp: metav1.NewTime(t0),
			OwnerReferences:   []metav1.OwnerReference{{APIVersion: "jobset.x-k8s.io/v1alpha2", Kind: "JobSet", Name: "failover-js", Controller: ptr.To(true)}},
		},
		Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq"},
		Status: kueuev1beta2.WorkloadStatus{
			ClusterName: ptr.To("worker-01"),
			Admission:   &kueuev1beta2.Admission{ClusterQueue: "cq"},
			Conditions: []metav1.Condition{
				{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0.Add(1 * time.Second))},
			},
		},
	}
	s.handleWorkloadWatchEventAt(watch.Added, wl1, t0.Add(1*time.Second))

	// 2. Evicted via WorkloadEvictedOnManagerCluster at SAME 1s second (t0+1s), ClusterName cleared, nominated worker-02.
	wlEvict := wl1.DeepCopy()
	wlEvict.Status.ClusterName = nil
	wlEvict.Status.NominatedClusterNames = []string{"worker-02"}
	wlEvict.Status.Conditions = []metav1.Condition{
		{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionFalse, Reason: kueuev1beta2.WorkloadEvictedOnManagerCluster, LastTransitionTime: metav1.NewTime(t0.Add(1 * time.Second))},
		{Type: kueuev1beta2.WorkloadEvicted, Status: metav1.ConditionTrue, Reason: kueuev1beta2.WorkloadEvictedOnManagerCluster, LastTransitionTime: metav1.NewTime(t0.Add(1 * time.Second))},
	}
	s.handleWorkloadWatchEventAt(watch.Modified, wlEvict, t0.Add(1*time.Second+200*time.Millisecond))

	// Workflow update during nomination must NOT co-emit stale assignedClusterName="worker-01" with nominatedClusterNames=["worker-02"]!
	jsNom := js.DeepCopy()
	s.handleJobSetWatchEventAt(watch.Modified, jsNom, t0.Add(1*time.Second+300*time.Millisecond), false)

	// 3. Re-admitted within the SAME 1s LastTransitionTime (t0+1s) on worker-02!
	wlReAdmit := wl1.DeepCopy()
	wlReAdmit.Status.ClusterName = ptr.To("worker-02")
	wlReAdmit.Status.NominatedClusterNames = nil
	wlReAdmit.Status.Conditions = []metav1.Condition{
		{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0.Add(1 * time.Second))},
	}
	s.handleWorkloadWatchEventAt(watch.Modified, wlReAdmit, t0.Add(1*time.Second+500*time.Millisecond))

	// 4. Finishes cleanly at t0+10s.
	wlDone := wlReAdmit.DeepCopy()
	wlDone.Status.Conditions = append(wlDone.Status.Conditions, metav1.Condition{
		Type: kueuev1beta2.WorkloadFinished, Status: metav1.ConditionTrue, Reason: kueuev1beta2.WorkloadFinishedReasonSucceeded, LastTransitionTime: metav1.NewTime(t0.Add(10 * time.Second)),
	})
	s.handleWorkloadWatchEventAt(watch.Modified, wlDone, t0.Add(10*time.Second))

	// 5. Same (ns, name) recreated with a NEW UID -> state must reset and emit fresh Admitted + FullExecution!
	wlUID2 := wl1.DeepCopy()
	wlUID2.UID = "wl-uid-v2"
	wlUID2.Status.ClusterName = ptr.To("worker-02")
	wlUID2.Status.Conditions = []metav1.Condition{
		{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0.Add(20 * time.Second))},
	}
	s.handleWorkloadWatchEventAt(watch.Added, wlUID2, t0.Add(20*time.Second))
	wlUID2Done := wlUID2.DeepCopy()
	wlUID2Done.Status.Conditions = append(wlUID2Done.Status.Conditions, metav1.Condition{
		Type: kueuev1beta2.WorkloadFinished, Status: metav1.ConditionTrue, Reason: kueuev1beta2.WorkloadFinishedReasonSucceeded, LastTransitionTime: metav1.NewTime(t0.Add(25 * time.Second)),
	})
	s.handleWorkloadWatchEventAt(watch.Modified, wlUID2Done, t0.Add(25*time.Second))
	s.syncLogs()

	execRaw, err := os.ReadFile(s.cfg.ExecutionTimeFile)
	if err != nil {
		t.Fatalf("read execution-time.json: %v", err)
	}
	execEvs := readJSONLines[ExecutionTimeEvent](t, execRaw)
	// Expect: 1) Admitted(worker-01), 2) PartialExecution(worker-01, Evicted), 3) Admitted(worker-02, same-second!), 4) FullExecution(worker-02), 5) Admitted(v2), 6) FullExecution(v2).
	if len(execEvs) != 6 {
		t.Fatalf("expected 6 execution events across failover + same-second re-admit + UID reuse, got %d:\n%s", len(execEvs), execRaw)
	}
	if execEvs[1].EventType != ExecutionEventPartial || execEvs[1].Payload.AssignedClusterName != "worker-01" {
		t.Errorf("expected PartialExecution to record evicted cluster worker-01, got %+v", execEvs[1])
	}
	if execEvs[2].EventType != ExecutionEventAdmitted || execEvs[2].Payload.AssignedClusterName != "worker-02" {
		t.Errorf("expected same-second re-Admitted on worker-02, got %+v", execEvs[2])
	}
	if execEvs[4].EventType != ExecutionEventAdmitted || execEvs[4].Payload.WorkloadUID != "wl-uid-v2" || execEvs[5].EventType != ExecutionEventFull {
		t.Errorf("expected recreated UID v2 to emit Admitted + FullExecution, got %+v / %+v", execEvs[4], execEvs[5])
	}

	wfRaw, err := os.ReadFile(s.cfg.WorkflowsFile)
	if err != nil {
		t.Fatalf("read workflows.json: %v", err)
	}
	for _, ev := range readJSONLines[WorkflowEvent](t, wfRaw) {
		if ev.Payload.AssignedClusterName == "worker-01" && slices.Contains(ev.Payload.NominatedClusterNames, "worker-02") {
			t.Errorf("workflow event co-emitted stale assignedClusterName='worker-01' alongside nominatedClusterNames=['worker-02']: %+v", ev.Payload)
		}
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

func TestPR28WatchReliabilityRelistAndNegativeRSCache(t *testing.T) {
	t0 := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)

	// 1. reconcileInfraKindAt RV & listStartedAt freshness guards.
	s := newTestScraper(t, Config{}, nil, nil, nil)
	s.handleNodeWatchEventAt(watch.Added, &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-0", ResourceVersion: "100"},
		Spec:       corev1.NodeSpec{Unschedulable: false},
	}, t0.Add(10*time.Second))
	// Stale periodic list started at t0+5s with RV=90 and Unschedulable=true must NOT overwrite RV=100!
	// And a node added by watch at t0+10s must NOT be spuriously deleted by a list started at t0+5s!
	s.reconcileInfraKindAt("Node", t0.Add(11*time.Second), t0.Add(5*time.Second), 0, map[string]cachedObject{})
	s.mu.Lock()
	if _, stillPresent := s.infraCache["Node"]["node-0"]; !stillPresent {
		t.Errorf("stale periodic list (listStartedAt < observedAt) spuriously deleted watch-added node-0")
	}
	s.mu.Unlock()

	staleNode := SanitizeNode(&corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-0", ResourceVersion: "90"},
		Spec:       corev1.NodeSpec{Unschedulable: true},
	}, s.hasher)
	s.reconcileInfraKindAt("Node", t0.Add(12*time.Second), t0.Add(12*time.Second), 90, map[string]cachedObject{
		"node-0": {name: "node-0", digest: canonicalDigest(staleNode), resourceVersion: "90", payload: staleNode},
	})
	s.mu.Lock()
	if gotRV := s.infraCache["Node"]["node-0"].resourceVersion; gotRV != "100" {
		t.Errorf("stale RV=90 overwrote newer RV=100: got %q", gotRV)
	}
	s.mu.Unlock()

	// 2. extractWatchRVAndExpired distinguishes 410 Gone from non-410 watch.Error.
	if _, expired, err := extractWatchRVAndExpired(watch.Event{
		Type:   watch.Error,
		Object: &metav1.Status{Code: 410, Reason: metav1.StatusReasonExpired, Message: "too old"},
	}); !expired || err == nil {
		t.Errorf("expected 410 Gone -> expired=true, err!=nil; got expired=%v err=%v", expired, err)
	}
	if _, expired, err := extractWatchRVAndExpired(watch.Event{
		Type:   watch.Error,
		Object: &metav1.Status{Code: 403, Reason: metav1.StatusReasonForbidden, Message: "forbidden"},
	}); expired || err == nil {
		t.Errorf("expected 403 Forbidden -> expired=false, err!=nil; got expired=%v err=%v", expired, err)
	}

	// 3. Negative RS cache prevents N+1 ReplicaSets.Get storms on standalone RS, while retrying transient 500 errors.
	rsGets := 0
	kubeClient := kubefake.NewSimpleClientset(
		&appsv1.ReplicaSet{
			ObjectMeta: metav1.ObjectMeta{Name: "standalone-rs", Namespace: "ai-lab"},
		},
	)
	kubeClient.PrependReactor("get", "replicasets", func(action k8stesting.Action) (bool, runtime.Object, error) {
		rsGets++
		getAct := action.(k8stesting.GetAction)
		if getAct.GetName() == "transient-rs" && rsGets <= 2 {
			return true, nil, apierrors.NewInternalError(errors.New("apiserver overloaded"))
		}
		return false, nil, nil
	})
	sRS := newTestScraper(t, Config{}, kubeClient, nil, nil)
	for i := 0; i < 3; i++ {
		sRS.ensurePodDeploymentOwnership(context.Background(), &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:            fmt.Sprintf("standalone-rs-pod-%d", i),
				Namespace:       "ai-lab",
				OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "standalone-rs", Controller: ptr.To(true)}},
			},
		})
	}
	if rsGets != 1 {
		t.Errorf("expected negative RS cache to limit ReplicaSets.Get on standalone-rs to 1 call across 3 pods, got %d", rsGets)
	}
	// Transient 500 error must NOT be negatively cached.
	sRS.ensurePodDeploymentOwnership(context.Background(), &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "transient-rs-pod-0",
			Namespace:       "ai-lab",
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "transient-rs", Controller: ptr.To(true)}},
		},
	})
	sRS.mu.Lock()
	negCached := sRS.nonDeploymentReplicaSets["ai-lab/transient-rs"]
	sRS.mu.Unlock()
	if negCached {
		t.Errorf("transient 500 error must not be negatively cached in nonDeploymentReplicaSets")
	}

	// 4. scrapeKueueConfiguration resets manageJobsWithoutQueueName & selector on NotFound.
	cfgClient := kubefake.NewSimpleClientset(
		&corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: DefaultKueueConfigMapName, Namespace: DefaultKueueNamespace},
			Data: map[string]string{
				"controller_manager_config.yaml": "apiVersion: config.kueue.x-k8s.io/v1beta2\nkind: Configuration\nmanageJobsWithoutQueueName: true\nmanagedJobsNamespaceSelector:\n  matchLabels:\n    env: prod\n",
			},
		},
	)
	sCfg := newTestScraper(t, Config{}, cfgClient, nil, nil)
	sCfg.scrapeKueueConfiguration(context.Background(), t0)
	sCfg.mu.Lock()
	if !sCfg.manageJobsWithoutQueueName || sCfg.managedJobsNamespaceSelector == nil {
		t.Fatalf("expected ConfigMap scrape to set manageJobsWithoutQueueName=true and selector")
	}
	sCfg.mu.Unlock()
	_ = cfgClient.CoreV1().ConfigMaps(DefaultKueueNamespace).Delete(context.Background(), DefaultKueueConfigMapName, metav1.DeleteOptions{})
	sCfg.scrapeKueueConfiguration(context.Background(), t0.Add(time.Minute))
	sCfg.mu.Lock()
	if sCfg.manageJobsWithoutQueueName || sCfg.managedJobsNamespaceSelector != nil {
		t.Errorf("expected NotFound ConfigMap to reset manageJobsWithoutQueueName=false and selector=nil")
	}
	sCfg.mu.Unlock()

	// 5. Recreated same-name Pod with a new UID is NOT permanently silenced if watch.Deleted was missed.
	sPod := newTestScraper(t, Config{}, nil, nil, nil)
	podV1 := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "recreated-pod", Namespace: "ai-lab", UID: "pod-uid-v1", CreationTimestamp: metav1.NewTime(t0)},
		Spec:       corev1.PodSpec{NodeName: "node-0", Containers: []corev1.Container{{Name: "c", Image: "img:1"}}},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning},
	}
	sPod.handlePodWatchEventAt(watch.Added, podV1, t0, false)
	podV1Done := podV1.DeepCopy()
	podV1Done.Status.Phase = corev1.PodSucceeded
	sPod.handlePodWatchEventAt(watch.Modified, podV1Done, t0.Add(5*time.Second), false)
	// Simulate watch.Deleted missed; same-name pod recreated with new UID!
	podV2 := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "recreated-pod", Namespace: "ai-lab", UID: "pod-uid-v2", CreationTimestamp: metav1.NewTime(t0.Add(10 * time.Second))},
		Spec:       corev1.PodSpec{NodeName: "node-1", Containers: []corev1.Container{{Name: "c", Image: "img:1"}}},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning},
	}
	sPod.handlePodWatchEventAt(watch.Added, podV2, t0.Add(10*time.Second), false)
	sPod.syncLogs()
	podEvs := readJSONLines[InfraEvent](t, mustReadFile(t, sPod.cfg.InfraFile))
	newCount := 0
	for _, ev := range podEvs {
		if ev.EventType == EventNew {
			newCount++
		}
	}
	if newCount != 2 {
		t.Errorf("expected 2 Pod New events across v1 -> Succeeded -> recreated v2 with new UID, got %d (%+v)", newCount, podEvs)
	}
}

func TestPR28CLIFlagsEnvConfigAndEnvelopeOnlyClusterName(t *testing.T) {
	// 1. parseIntervalArg rejects NaN, +Inf, -Inf, sub-1ns floats, 0, and negative values.
	for _, bad := range []string{"NaN", "+Inf", "-Inf", "Inf", "1e-10", "0", "-5", "-5s", "abc"} {
		if d, err := parseIntervalArg(bad); err == nil {
			t.Errorf("parseIntervalArg(%q) = %v, want error", bad, d)
		}
	}
	for raw, want := range map[string]time.Duration{"30s": 30 * time.Second, "60": 60 * time.Second, "1.5": 1500 * time.Millisecond} {
		if got, err := parseIntervalArg(raw); err != nil || got != want {
			t.Errorf("parseIntervalArg(%q) = (%v, %v), want (%v, nil)", raw, got, err, want)
		}
	}

	// 2. parseFlags rejects negative --duration and preserves explicit "" for --kueue-namespace / --kueue-configmap.
	var errBuf bytes.Buffer
	if _, _, _, err := parseFlags("cluster-scraper", []string{"--duration", "-10s"}, &errBuf); err == nil {
		t.Errorf("expected error for negative --duration")
	}
	cfgNS, _, _, err := parseFlags("cluster-scraper", []string{"--kueue-namespace", ""}, &errBuf)
	if err != nil || !cfgNS.DisableKueueConfig {
		t.Errorf("expected --kueue-namespace \"\" to set DisableKueueConfig=true, got cfg=%+v err=%v", cfgNS, err)
	}
	cfgCM, _, _, err := parseFlags("cluster-scraper", []string{"--kueue-configmap", ""}, &errBuf)
	if err != nil || !cfgCM.DisableKueueConfig {
		t.Errorf("expected --kueue-configmap \"\" to set DisableKueueConfig=true, got cfg=%+v err=%v", cfgCM, err)
	}

	// 3. applyEnvConfig validates KUEUE_OPTIMIZER_HASH_SALT & KUEUE_OPTIMIZER_READY_FILE.
	envFrom := func(m map[string]string) func(string) string {
		return func(k string) string { return m[k] }
	}
	// Rejects whitespace-only and short (<16 char) salts when --hash-names=true.
	for _, badSalt := range []string{"   \t  ", "dev", "too-short-15chr"} {
		c := Config{HashNames: true}
		if err := applyEnvConfig(&c, envFrom(map[string]string{EnvHashSalt: badSalt}), &errBuf); err == nil {
			t.Errorf("expected applyEnvConfig to reject weak/blank salt %q", badSalt)
		}
	}
	// Accepts valid >=16 char salt (trimmed, normalized to deterministic 32-byte key) and ready file.
	cOK := Config{HashNames: true}
	if err := applyEnvConfig(&cOK, envFrom(map[string]string{
		EnvHashSalt:  "  0123456789abcdef0123456789abcdef  ",
		EnvReadyFile: "  /tmp/ready.json  ",
	}), &errBuf); err != nil {
		t.Fatalf("unexpected error for valid env config: %v", err)
	}
	wantKey := sha256.Sum256([]byte("0123456789abcdef0123456789abcdef"))
	if !cOK.UsingSharedHashSalt || !bytes.Equal(cOK.HashSalt, wantKey[:]) || cOK.ReadyFile != "/tmp/ready.json" {
		t.Errorf("unexpected applied env config: %+v", cOK)
	}
	// Warns and ignores KUEUE_OPTIMIZER_HASH_SALT when --hash-names=false.
	var warnBuf bytes.Buffer
	cNoHash := Config{HashNames: false}
	if err := applyEnvConfig(&cNoHash, envFrom(map[string]string{EnvHashSalt: "0123456789abcdef"}), &warnBuf); err != nil {
		t.Fatalf("expected warning (not error) when --hash-names=false: %v", err)
	}
	if cNoHash.UsingSharedHashSalt || len(cNoHash.HashSalt) != 0 || !strings.Contains(warnBuf.String(), "WARN") {
		t.Errorf("expected salt ignored with WARN when --hash-names=false, got cfg=%+v warn=%q", cNoHash, warnBuf.String())
	}
}

func mustReadFile(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("os.ReadFile(%q): %v", path, err)
	}
	return b
}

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

func TestWorkloadSliceReplacedRecordedAsPartialExecution(t *testing.T) {
	t0 := time.Date(2026, 11, 25, 8, 0, 0, 0, time.UTC)

	tests := []struct {
		name           string
		finishedReason string
		wantEventType  ExecutionEventType
		wantIntReason  string
	}{
		{
			name:           "WorkloadSliceReplaced emits PartialExecution not FullExecution",
			finishedReason: kueuev1beta2.WorkloadSliceReplaced,
			wantEventType:  ExecutionEventPartial,
			wantIntReason:  InterruptionReasonSliceReplaced,
		},
		{
			name:           "Succeeded still emits FullExecution",
			finishedReason: kueuev1beta2.WorkloadFinishedReasonSucceeded,
			wantEventType:  ExecutionEventFull,
			wantIntReason:  "",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			s := newTestScraper(t, Config{}, nil, nil, nil)
			wl := &kueuev1beta2.Workload{
				ObjectMeta: metav1.ObjectMeta{
					Name:              "job-elastic-1a2b3",
					Namespace:         "ai-lab",
					CreationTimestamp: metav1.NewTime(t0),
					OwnerReferences: []metav1.OwnerReference{
						{APIVersion: "batch/v1", Kind: "Job", Name: "elastic", Controller: ptr.To(true)},
					},
				},
				Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-main"},
				Status: kueuev1beta2.WorkloadStatus{
					Admission: &kueuev1beta2.Admission{ClusterQueue: "cq-main"},
					Conditions: []metav1.Condition{
						{
							Type:               kueuev1beta2.WorkloadAdmitted,
							Status:             metav1.ConditionTrue,
							Reason:             "Admitted",
							LastTransitionTime: metav1.NewTime(t0),
						},
					},
				},
			}
			s.handleWorkloadWatchEventAt(watch.Added, wl, t0)

			wlDone := wl.DeepCopy()
			wlDone.Status.Conditions = append(wlDone.Status.Conditions, metav1.Condition{
				Type:               kueuev1beta2.WorkloadFinished,
				Status:             metav1.ConditionTrue,
				Reason:             tc.finishedReason,
				Message:            "Workload finished with " + tc.finishedReason,
				LastTransitionTime: metav1.NewTime(t0.Add(20 * time.Second)),
			})
			s.handleWorkloadWatchEventAt(watch.Modified, wlDone, t0.Add(20*time.Second))
			// Shutdown flush must NOT emit a duplicate ScrapeEnded for finished/replaced slice.
			s.flushInFlightWorkloadsAsPartial(t0.Add(60 * time.Second))

			rawExec, err := os.ReadFile(s.cfg.ExecutionTimeFile)
			if err != nil {
				t.Fatalf("read execution-time.json: %v", err)
			}
			evs := readJSONLines[ExecutionTimeEvent](t, rawExec)
			if len(evs) != 2 {
				t.Fatalf("expected 2 events [Admitted, %s], got %d:\n%s", tc.wantEventType, len(evs), string(rawExec))
			}
			if evs[1].EventType != tc.wantEventType {
				t.Errorf("evs[1].EventType = %q, want %q", evs[1].EventType, tc.wantEventType)
			}
			if evs[1].Payload.InterruptionReason != tc.wantIntReason {
				t.Errorf("evs[1].Payload.InterruptionReason = %q, want %q", evs[1].Payload.InterruptionReason, tc.wantIntReason)
			}
			if evs[1].Payload.Reason != tc.finishedReason {
				t.Errorf("evs[1].Payload.Reason = %q, want %q", evs[1].Payload.Reason, tc.finishedReason)
			}
			if evs[1].Payload.Preempted {
				t.Errorf("expected Preempted=false for %s", tc.finishedReason)
			}
		})
	}
}

func TestLeaderWorkerSetMultiGroupAggregateWorkloadState(t *testing.T) {
	t0 := time.Date(2026, 11, 25, 8, 30, 0, 0, time.UTC)

	mkGroupWl := func(name string, admitted, quotaReserved bool) *kueuev1beta2.Workload {
		var conds []metav1.Condition
		if admitted {
			conds = append(conds, metav1.Condition{
				Type:               kueuev1beta2.WorkloadAdmitted,
				Status:             metav1.ConditionTrue,
				Reason:             "Admitted",
				LastTransitionTime: metav1.NewTime(t0),
			})
		}
		if quotaReserved {
			conds = append(conds, metav1.Condition{
				Type:               kueuev1beta2.WorkloadQuotaReserved,
				Status:             metav1.ConditionTrue,
				Reason:             "QuotaReserved",
				LastTransitionTime: metav1.NewTime(t0),
			})
		}
		return &kueuev1beta2.Workload{
			ObjectMeta: metav1.ObjectMeta{
				Name:              name,
				Namespace:         "ai-lab",
				CreationTimestamp: metav1.NewTime(t0),
				Annotations: map[string]string{
					KueueIsGroupWorkloadAnnotation: "true",
					KueueJobOwnerGVKAnnotation:     "leaderworkerset.x-k8s.io/v1, Kind=LeaderWorkerSet",
					KueueJobOwnerNameAnnotation:    "serve",
				},
				OwnerReferences: []metav1.OwnerReference{
					{APIVersion: "leaderworkerset.x-k8s.io/v1", Kind: "LeaderWorkerSet", Name: "serve"},
				},
			},
			Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-main"},
			Status: kueuev1beta2.WorkloadStatus{
				Conditions: conds,
			},
		}
	}

	mkLWS := func(ready, replicas int32) *leaderworkersetv1.LeaderWorkerSet {
		return &leaderworkersetv1.LeaderWorkerSet{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "serve",
				Namespace:         "ai-lab",
				CreationTimestamp: metav1.NewTime(t0),
				Labels:            map[string]string{KueueQueueLabel: "lq-main"},
			},
			Spec: leaderworkersetv1.LeaderWorkerSetSpec{
				Replicas: ptr.To(replicas),
			},
			Status: leaderworkersetv1.LeaderWorkerSetStatus{
				Replicas:      replicas,
				ReadyReplicas: ready,
			},
		}
	}

	tests := []struct {
		name          string
		group0Admit   bool
		group0Reserve bool
		group1Admit   bool
		group1Reserve bool
		deleteGroup1  bool
		readyReplicas int32
		wantState     WorkloadState
	}{
		{
			name:          "group 0 Admitted and group 1 NotAdmitted stays Admitted",
			group0Admit:   true,
			group1Admit:   false,
			readyReplicas: 1,
			wantState:     WorkloadStateAdmitted,
		},
		{
			name:          "group 0 NotAdmitted and group 1 AdmissionInProgress is AdmissionInProgress",
			group0Admit:   false,
			group1Reserve: true,
			readyReplicas: 0,
			wantState:     WorkloadStateAdmissionInProgress,
		},
		{
			name:          "all groups NotAdmitted is NotAdmitted",
			group0Admit:   false,
			group1Admit:   false,
			readyReplicas: 0,
			wantState:     WorkloadStateNotAdmitted,
		},
		{
			name:          "deleting group 1 preserves group 0 Admitted state",
			group0Admit:   true,
			group1Admit:   false,
			deleteGroup1:  true,
			readyReplicas: 1,
			wantState:     WorkloadStateAdmitted,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			s := newTestScraper(t, Config{}, nil, nil, nil)
			wl0 := mkGroupWl("lws-serve-0", tc.group0Admit, tc.group0Reserve)
			wl1 := mkGroupWl("lws-serve-1", tc.group1Admit, tc.group1Reserve)
			s.handleWorkloadWatchEventAt(watch.Added, wl0, t0)
			s.handleWorkloadWatchEventAt(watch.Added, wl1, t0.Add(time.Second))
			if tc.deleteGroup1 {
				s.handleWorkloadWatchEventAt(watch.Deleted, wl1, t0.Add(2*time.Second))
			}

			s.handleLeaderWorkerSetWatchEventAt(watch.Added, mkLWS(tc.readyReplicas, 2), t0.Add(3*time.Second))

			rawWf, err := os.ReadFile(s.cfg.WorkflowsFile)
			if err != nil {
				t.Fatalf("read workflows.json: %v", err)
			}
			evs := readJSONLines[WorkflowEvent](t, rawWf)
			if len(evs) != 1 || evs[0].EventType != EventNew {
				t.Fatalf("expected 1 New LWS event, got %+v", evs)
			}
			if evs[0].WorkloadState != tc.wantState {
				t.Errorf("LWS workloadState = %q, want %q", evs[0].WorkloadState, tc.wantState)
			}
		})
	}
}

func TestEmptyKueueNamespaceOrConfigMapDisablesConfigurationScraping(t *testing.T) {
	tests := []struct {
		name             string
		args             []string
		wantNamespace    string
		wantConfigMap    string
		wantDisabled     bool
		wantConfigEvents int
	}{
		{
			name:             "default flags scrape kueue-system/kueue-manager-config",
			args:             nil,
			wantNamespace:    DefaultKueueNamespace,
			wantConfigMap:    DefaultKueueConfigMapName,
			wantDisabled:     false,
			wantConfigEvents: 1,
		},
		{
			name:             "explicit empty --kueue-namespace disables Configuration scraping",
			args:             []string{"--kueue-namespace="},
			wantNamespace:    "",
			wantConfigMap:    DefaultKueueConfigMapName,
			wantDisabled:     true,
			wantConfigEvents: 0,
		},
		{
			name:             "explicit empty --kueue-configmap disables Configuration scraping",
			args:             []string{"--kueue-configmap="},
			wantNamespace:    DefaultKueueNamespace,
			wantConfigMap:    "",
			wantDisabled:     true,
			wantConfigEvents: 0,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var errBuf bytes.Buffer
			fullArgs := append([]string{"--output-dir", t.TempDir()}, tc.args...)
			cfg, _, _, err := parseFlags("cluster-scraper", fullArgs, &errBuf)
			if err != nil {
				t.Fatalf("parseFlags(%v) error: %v", tc.args, err)
			}
			if cfg.KueueNamespace != tc.wantNamespace || cfg.KueueConfigMapName != tc.wantConfigMap || cfg.DisableKueueConfig != tc.wantDisabled {
				t.Fatalf("parsed cfg = {ns:%q cm:%q disabled:%v}, want {ns:%q cm:%q disabled:%v}",
					cfg.KueueNamespace, cfg.KueueConfigMapName, cfg.DisableKueueConfig,
					tc.wantNamespace, tc.wantConfigMap, tc.wantDisabled)
			}

			cm := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: DefaultKueueConfigMapName, Namespace: DefaultKueueNamespace},
				Data: map[string]string{
					"controller_manager_config.yaml": "apiVersion: config.kueue.x-k8s.io/v1beta2\nkind: Configuration\nmanageJobsWithoutQueueName: true\n",
				},
			}
			kubeClient := kubefake.NewSimpleClientset(cm)
			s := newTestScraper(t, cfg, kubeClient, nil, nil)
			if s.cfg.KueueNamespace != tc.wantNamespace {
				t.Fatalf("NewScraper mutated KueueNamespace to %q, want %q", s.cfg.KueueNamespace, tc.wantNamespace)
			}

			s.scrapeKueueConfiguration(context.Background(), time.Date(2026, 11, 25, 9, 0, 0, 0, time.UTC))

			rawInfra, err := os.ReadFile(s.cfg.InfraFile)
			if err != nil {
				t.Fatalf("read infra.json: %v", err)
			}
			evs := readJSONLines[InfraEvent](t, rawInfra)
			if len(evs) != tc.wantConfigEvents {
				t.Fatalf("expected %d Configuration events, got %d:\n%s", tc.wantConfigEvents, len(evs), string(rawInfra))
			}
		})
	}
}

func TestSuppressOrphanDeletedForUnseenPreT0TerminalWorkflows(t *testing.T) {
	t0 := time.Date(2026, 11, 25, 9, 15, 0, 0, time.UTC)

	tests := []struct {
		name string
		run  func(s *Scraper)
	}{
		{
			name: "pre-t0 terminal Job deleted later emits no orphan Deleted",
			run: func(s *Scraper) {
				job := &batchv1.Job{
					ObjectMeta: metav1.ObjectMeta{
						Name:              "old-finished",
						Namespace:         "ai-lab",
						CreationTimestamp: metav1.NewTime(t0.Add(-time.Hour)),
						Labels:            map[string]string{KueueQueueLabel: "lq-main"},
					},
					Spec: batchv1.JobSpec{
						Suspend: ptr.To(false),
						Template: corev1.PodTemplateSpec{
							Spec: corev1.PodSpec{
								RestartPolicy: corev1.RestartPolicyNever,
								Containers:    []corev1.Container{{Name: "c", Image: "pause:3.10"}},
							},
						},
					},
					Status: batchv1.JobStatus{
						Conditions: []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}},
					},
				}
				// Skipped during initial sync, then GC'd later via watch.Deleted.
				s.handleJobWatchEventAt(watch.Added, job, t0, true)
				s.handleJobWatchEventAt(watch.Deleted, job, t0.Add(10*time.Second), false)
			},
		},
		{
			name: "unseen Deployment deleted via watch emits no orphan Deleted",
			run: func(s *Scraper) {
				deploy := &appsv1.Deployment{
					ObjectMeta: metav1.ObjectMeta{
						Name:              "unseen-deploy",
						Namespace:         "ai-lab",
						CreationTimestamp: metav1.NewTime(t0),
						Labels:            map[string]string{KueueQueueLabel: "lq-main"},
					},
					Spec: appsv1.DeploymentSpec{
						Replicas: ptr.To[int32](1),
						Template: corev1.PodTemplateSpec{
							Spec: corev1.PodSpec{
								Containers: []corev1.Container{{Name: "c", Image: "pause:3.10"}},
							},
						},
					},
				}
				s.handleDeploymentWatchEventAt(watch.Deleted, deploy, t0.Add(5*time.Second))
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			s := newTestScraper(t, Config{}, nil, nil, nil)
			tc.run(s)

			rawWf, err := os.ReadFile(s.cfg.WorkflowsFile)
			if err != nil {
				t.Fatalf("read workflows.json: %v", err)
			}
			evs := readJSONLines[WorkflowEvent](t, rawWf)
			if len(evs) != 0 {
				t.Fatalf("expected 0 workflow events (no orphan Deleted), got %d:\n%s", len(evs), string(rawWf))
			}
		})
	}
}

func TestRunPropagatesOutputLogWriteSyncAndCloseIOErrors(t *testing.T) {
	t.Run("mid-run watch write error triggers cancelRun and aborts Run promptly", func(t *testing.T) {
		kubeClient := kubefake.NewSimpleClientset()
		fw := watch.NewFake()
		watchReady := make(chan struct{})
		var readyOnce sync.Once
		kubeClient.PrependWatchReactor("nodes", func(action k8stesting.Action) (bool, watch.Interface, error) {
			readyOnce.Do(func() { close(watchReady) })
			return true, fw, nil
		})

		s := newTestScraper(t, Config{Interval: time.Hour}, kubeClient, nil, nil)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		runDone := make(chan error, 1)
		go func() {
			runDone <- s.Run(ctx)
		}()

		select {
		case <-watchReady:
		case err := <-runDone:
			t.Fatalf("Run exited prematurely during startup before watchers became live: %v", err)
		case <-ctx.Done():
			t.Fatalf("timed out waiting for node watcher to start")
		}

		if err := s.ioError(); err != nil {
			t.Fatalf("expected healthy startup with nil ioError, got %v", err)
		}

		// Break infraLog fd ONLY after startup succeeded and watchers are live.
		s.infraLog.mu.Lock()
		closeErr := s.infraLog.file.Close()
		s.infraLog.mu.Unlock()
		if closeErr != nil {
			t.Fatalf("close underlying infraLog fd: %v", closeErr)
		}

		// Emit a live watch event; the resulting Append failure must call cancelRun() and abort Run().
		fw.Add(&corev1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: "node-io-fail", ResourceVersion: "10"},
			Status:     corev1.NodeStatus{Phase: corev1.NodeRunning},
		})

		select {
		case err := <-runDone:
			if err == nil {
				t.Fatalf("expected Run to return non-nil I/O error when mid-run watch write fails, got nil")
			}
			if ctx.Err() != nil {
				t.Fatalf("expected Run to abort via internal cancelRun before parent ctx expired, got ctx.Err()=%v", ctx.Err())
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("Run did not abort promptly after mid-run watch write failure")
		}
	})

	t.Run("post-startup shutdown syncLogs error propagates from Run", func(t *testing.T) {
		kubeClient := kubefake.NewSimpleClientset()
		fw := watch.NewFake()
		watchReady := make(chan struct{})
		var readyOnce sync.Once
		kubeClient.PrependWatchReactor("nodes", func(action k8stesting.Action) (bool, watch.Interface, error) {
			readyOnce.Do(func() { close(watchReady) })
			return true, fw, nil
		})

		s := newTestScraper(t, Config{Interval: time.Hour}, kubeClient, nil, nil)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		runDone := make(chan error, 1)
		go func() {
			runDone <- s.Run(ctx)
		}()

		select {
		case <-watchReady:
		case err := <-runDone:
			t.Fatalf("Run exited prematurely during startup before watchers became live: %v", err)
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting for node watcher to start")
		}

		if err := s.ioError(); err != nil {
			t.Fatalf("expected healthy startup with nil ioError, got %v", err)
		}

		// Break execTimeLog fd after startup succeeded, right before cancelling ctx so shutdown syncLogs() fails.
		s.execTimeLog.mu.Lock()
		closeErr := s.execTimeLog.file.Close()
		s.execTimeLog.mu.Unlock()
		if closeErr != nil {
			t.Fatalf("close underlying execTimeLog fd: %v", closeErr)
		}

		cancel()

		select {
		case err := <-runDone:
			if err == nil {
				t.Fatalf("expected Run to return non-nil I/O error when shutdown syncLogs fails, got nil")
			}
			if !strings.Contains(err.Error(), "sync") {
				t.Fatalf("expected shutdown sync error mentioning sync, got: %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("Run did not exit promptly after context cancellation")
		}
	})

	t.Run("JSONEventLog Close returns underlying sync/close error", func(t *testing.T) {
		logPath := filepath.Join(t.TempDir(), "close-err.json")
		l, err := NewJSONEventLog(logPath)
		if err != nil {
			t.Fatalf("NewJSONEventLog: %v", err)
		}
		// Close underlying fd so JSONEventLog.Close() hits both Sync() and Close() OS errors.
		if err := l.file.Close(); err != nil {
			t.Fatalf("close underlying fd: %v", err)
		}
		if err := l.Close(); err == nil {
			t.Fatalf("expected JSONEventLog.Close() to return non-nil error on broken fd")
		}
		if l.Err() == nil {
			t.Fatalf("expected JSONEventLog.Err() to record close error")
		}
		// Subsequent Close() is idempotent.
		if err := l.Close(); err != nil {
			t.Fatalf("expected second Close() to be nil, got %v", err)
		}
	})
}

func TestTombstonePruningAndAbsentDeletedPodEviction(t *testing.T) {
	t0 := time.Date(2026, 11, 25, 10, 0, 0, 0, time.UTC)

	t.Run("scrapePeriodicOnly prunes expired deletedPods and deletedInfra tombstones while keeping fresh ones", func(t *testing.T) {
		s := newTestScraper(t, Config{}, kubefake.NewSimpleClientset(), nil, nil)
		s.tombstoneRetention = 5 * time.Minute

		s.mu.Lock()
		s.deletedPods["ai-lab/old-pod"] = podDeletionTombstone{uid: "u-old", deletedAt: t0, rv: 10}
		s.deletedPods["ai-lab/fresh-pod"] = podDeletionTombstone{uid: "u-fresh", deletedAt: t0.Add(4 * time.Minute), rv: 20}
		s.deletedInfra["Node"] = map[string]infraTombstone{
			"old-node":   {deletedAt: t0, rv: 11},
			"fresh-node": {deletedAt: t0.Add(4 * time.Minute), rv: 21},
		}
		s.deletedInfra["ClusterQueue"] = map[string]infraTombstone{
			"old-cq": {deletedAt: t0, rv: 12},
		}
		s.mu.Unlock()

		// Tick at t0+6m: cutoff is t0+1m -> old-* expired, fresh-* retained, empty ClusterQueue map deleted.
		s.scrapePeriodicOnly(context.Background(), t0.Add(6*time.Minute))

		s.mu.Lock()
		defer s.mu.Unlock()
		if _, exists := s.deletedPods["ai-lab/old-pod"]; exists {
			t.Errorf("expected expired deletedPods entry ai-lab/old-pod to be pruned")
		}
		if _, exists := s.deletedPods["ai-lab/fresh-pod"]; !exists {
			t.Errorf("expected fresh deletedPods entry ai-lab/fresh-pod to be retained")
		}
		if _, exists := s.deletedInfra["Node"]["old-node"]; exists {
			t.Errorf("expected expired deletedInfra[Node][old-node] to be pruned")
		}
		if _, exists := s.deletedInfra["Node"]["fresh-node"]; !exists {
			t.Errorf("expected fresh deletedInfra[Node][fresh-node] to be retained")
		}
		if _, exists := s.deletedInfra["ClusterQueue"]; exists {
			t.Errorf("expected empty deletedInfra[ClusterQueue] map to be deleted after pruning")
		}
	})

	t.Run("size guard prunes expired tombstones when map exceeds threshold", func(t *testing.T) {
		s := newTestScraper(t, Config{}, nil, nil, nil)
		s.tombstoneRetention = 5 * time.Minute

		s.mu.Lock()
		for i := range tombstonePruneThreshold {
			s.deletedPods[fmt.Sprintf("ai-lab/expired-%d", i)] = podDeletionTombstone{
				uid:       fmt.Sprintf("u-%d", i),
				deletedAt: t0,
				rv:        uint64(i + 1),
			}
		}
		s.mu.Unlock()

		// Deleting one more pod at t0+10m pushes len(deletedPods) > tombstonePruneThreshold and triggers pruning.
		freshPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "fresh-del", Namespace: "ai-lab", UID: "u-fresh", ResourceVersion: "9999"},
			Spec:       corev1.PodSpec{NodeName: "n1"},
			Status:     corev1.PodStatus{Phase: corev1.PodRunning},
		}
		s.handlePodWatchEventAt(watch.Deleted, freshPod, t0.Add(10*time.Minute), false)

		s.mu.Lock()
		defer s.mu.Unlock()
		if len(s.deletedPods) != 1 {
			t.Fatalf("expected size-guard pruning to leave only 1 fresh tombstone, got %d", len(s.deletedPods))
		}
		if _, ok := s.deletedPods["ai-lab/fresh-del"]; !ok {
			t.Errorf("expected ai-lab/fresh-del tombstone to remain")
		}
	})

	t.Run("absent st.deleted Pod is evicted from podStates during fresh relist and bounded by tombstone TTL", func(t *testing.T) {
		s := newTestScraper(t, Config{}, nil, nil, nil)
		s.tombstoneRetention = 5 * time.Minute

		podRunning := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "term-pod", Namespace: "ai-lab", UID: "uid-term", ResourceVersion: "10"},
			Spec:       corev1.PodSpec{NodeName: "n1", Containers: []corev1.Container{{Name: "c", Image: "pause:3.10"}}},
			Status:     corev1.PodStatus{Phase: corev1.PodRunning},
		}
		podSucceeded := podRunning.DeepCopy()
		podSucceeded.ResourceVersion = "20"
		podSucceeded.Status.Phase = corev1.PodSucceeded

		// 1. Pod runs then transitions to Succeeded via watch -> stays in podStates with st.deleted=true.
		s.handlePodWatchEventAt(watch.Added, podRunning, t0, false)
		s.handlePodWatchEventAt(watch.Modified, podSucceeded, t0.Add(10*time.Second), false)

		// 2. Stale empty snapshot (listRV=15 < st.lastRV=20) must NOT evict st from podStates.
		s.scrapeScheduledAndRunningPodsWithSnapshot(context.Background(), t0.Add(15*time.Second), t0.Add(15*time.Second), 15, []corev1.Pod{})
		s.mu.Lock()
		if st, ok := s.podStates["ai-lab/term-pod"]; !ok || !st.deleted {
			s.mu.Unlock()
			t.Fatalf("expected stale snapshot not to evict st.deleted pod from podStates")
		}
		s.mu.Unlock()

		// 3. Fresh snapshot still containing Succeeded pod keeps st.deleted in podStates without duplicate Deleted.
		s.scrapeScheduledAndRunningPodsWithSnapshot(context.Background(), t0.Add(20*time.Second), t0.Add(20*time.Second), 25, []corev1.Pod{*podSucceeded})
		s.mu.Lock()
		if st, ok := s.podStates["ai-lab/term-pod"]; !ok || !st.deleted {
			s.mu.Unlock()
			t.Fatalf("expected terminal pod still in etcd to remain in podStates as deleted")
		}
		s.mu.Unlock()

		// 4. Pod is GC'd during a 410 gap -> fresh relist with empty list evicts st from podStates and records tombstone.
		s.scrapeScheduledAndRunningPodsWithSnapshot(context.Background(), t0.Add(30*time.Second), t0.Add(30*time.Second), 30, []corev1.Pod{})
		s.mu.Lock()
		if _, exists := s.podStates["ai-lab/term-pod"]; exists {
			s.mu.Unlock()
			t.Fatalf("expected absent st.deleted pod to be evicted from podStates on fresh relist")
		}
		tomb, hasTomb := s.deletedPods["ai-lab/term-pod"]
		s.mu.Unlock()
		if !hasTomb || tomb.uid != "uid-term" || tomb.rv != 30 {
			t.Fatalf("expected tombstone {uid:uid-term, rv:30}, got hasTomb=%v %+v", hasTomb, tomb)
		}

		// 5. After TTL expires, tombstone is pruned too.
		s.scrapePeriodicOnly(context.Background(), t0.Add(10*time.Minute))
		s.mu.Lock()
		_, stillTomb := s.deletedPods["ai-lab/term-pod"]
		s.mu.Unlock()
		if stillTomb {
			t.Errorf("expected expired tombstone for ai-lab/term-pod to be pruned")
		}

		// 6. Exactly [New, Deleted] emitted in infra.json (no duplicate Deleted).
		rawInfra, err := os.ReadFile(s.cfg.InfraFile)
		if err != nil {
			t.Fatalf("read infra.json: %v", err)
		}
		evs := readJSONLines[InfraEvent](t, rawInfra)
		if len(evs) != 2 || evs[0].EventType != EventNew || evs[1].EventType != EventDeleted {
			t.Fatalf("expected strictly [New, Deleted], got %d events:\n%s", len(evs), string(rawInfra))
		}
	})
}

func TestIsSnapshotStaleRVPrecedenceAndStaleUIDRejection(t *testing.T) {
	t0 := time.Date(2026, 11, 25, 10, 30, 0, 0, time.UTC)

	t.Run("isSnapshotStale prioritizes positive RVs over wall-clock skew", func(t *testing.T) {
		tests := []struct {
			name          string
			listStartedAt time.Time
			listRV        uint64
			eventTime     time.Time
			eventRV       uint64
			want          bool
		}{
			{
				name:          "newer listRV overrides earlier listStartedAt",
				listStartedAt: t0,
				listRV:        200,
				eventTime:     t0.Add(5 * time.Second),
				eventRV:       100,
				want:          false,
			},
			{
				name:          "older listRV overrides later listStartedAt",
				listStartedAt: t0.Add(5 * time.Second),
				listRV:        100,
				eventTime:     t0,
				eventRV:       200,
				want:          true,
			},
			{
				name:          "equal RVs fall back to wall-clock (stale)",
				listStartedAt: t0,
				listRV:        100,
				eventTime:     t0.Add(time.Second),
				eventRV:       100,
				want:          true,
			},
			{
				name:          "equal RVs fall back to wall-clock (fresh)",
				listStartedAt: t0.Add(time.Second),
				listRV:        100,
				eventTime:     t0,
				eventRV:       100,
				want:          false,
			},
			{
				name:          "zero listRV falls back to wall-clock (stale)",
				listStartedAt: t0,
				listRV:        0,
				eventTime:     t0.Add(time.Second),
				eventRV:       100,
				want:          true,
			},
			{
				name:          "zero eventRV falls back to wall-clock (fresh)",
				listStartedAt: t0.Add(time.Second),
				listRV:        100,
				eventTime:     t0,
				eventRV:       0,
				want:          false,
			},
		}
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				if got := isSnapshotStale(tc.listStartedAt, tc.listRV, tc.eventTime, tc.eventRV); got != tc.want {
					t.Errorf("isSnapshotStale(%v, %d, %v, %d) = %v, want %v",
						tc.listStartedAt, tc.listRV, tc.eventTime, tc.eventRV, got, tc.want)
				}
			})
		}
	})

	t.Run("stale older-UID Pod snapshot is rejected after newer-UID tombstone or active replacement", func(t *testing.T) {
		mkPod := func(uid, rv string) *corev1.Pod {
			return &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:            "worker-0",
					Namespace:       "ai-lab",
					UID:             k8stypes.UID(uid),
					ResourceVersion: rv,
				},
				Spec: corev1.PodSpec{
					NodeName:   "n1",
					Containers: []corev1.Container{{Name: "c", Image: "pause:3.10"}},
				},
				Status: corev1.PodStatus{Phase: corev1.PodRunning},
			}
		}

		s := newTestScraper(t, Config{}, nil, nil, nil)
		p1 := mkPod("uid-1", "10")
		p2 := mkPod("uid-2", "20")

		// 1. uid-1 starts and is deleted; uid-2 starts at RV=20.
		s.handlePodWatchEventAt(watch.Added, p1, t0, false)
		s.handlePodWatchEventAt(watch.Deleted, p1, t0.Add(5*time.Second), false)
		s.handlePodWatchEventAt(watch.Added, p2, t0.Add(10*time.Second), false)

		// 2. Stale snapshot (RV=10) carrying uid-1 arrives while uid-2 (RV=20) is active -> must be ignored.
		s.scrapeScheduledAndRunningPodsWithSnapshot(context.Background(), t0.Add(2*time.Second), t0.Add(2*time.Second), 10, []corev1.Pod{*p1})

		// 3. uid-2 is deleted at RV=25 -> tombstone records uid-2, rv=25.
		p2Del := p2.DeepCopy()
		p2Del.ResourceVersion = "25"
		s.handlePodWatchEventAt(watch.Deleted, p2Del, t0.Add(20*time.Second), false)

		// 4. Stale snapshot (RV=10) carrying older uid-1 arrives after uid-2 tombstone -> must NOT resurrect uid-1!
		s.scrapeScheduledAndRunningPodsWithSnapshot(context.Background(), t0.Add(2*time.Second), t0.Add(2*time.Second), 10, []corev1.Pod{*p1})

		rawInfra, err := os.ReadFile(s.cfg.InfraFile)
		if err != nil {
			t.Fatalf("read infra.json: %v", err)
		}
		evs := readJSONLines[InfraEvent](t, rawInfra)
		wantTypes := []EventType{EventNew, EventDeleted, EventNew, EventDeleted}
		if len(evs) != len(wantTypes) {
			t.Fatalf("expected strictly 4 events [New(1), Deleted(1), New(2), Deleted(2)], got %d:\n%s", len(evs), string(rawInfra))
		}
		for i, want := range wantTypes {
			if evs[i].EventType != want {
				t.Errorf("evs[%d].EventType = %q, want %q", i, evs[i].EventType, want)
			}
		}
	})
}

func TestWorkloadSliceReplacedPredecessorAndLatchedPreempted(t *testing.T) {
	t0 := time.Date(2026, 11, 25, 11, 0, 0, 0, time.UTC)

	mkSlice := func(name string, conds ...metav1.Condition) *kueuev1beta2.Workload {
		return &kueuev1beta2.Workload{
			ObjectMeta: metav1.ObjectMeta{
				Name:              name,
				Namespace:         "ai-lab",
				CreationTimestamp: metav1.NewTime(t0),
				OwnerReferences: []metav1.OwnerReference{
					{APIVersion: "batch/v1", Kind: "Job", Name: "elastic-job", Controller: ptr.To(true)},
				},
			},
			Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-main"},
			Status: kueuev1beta2.WorkloadStatus{
				Admission:  &kueuev1beta2.Admission{ClusterQueue: "cq-main"},
				Conditions: conds,
			},
		}
	}

	t.Run("predecessor WorkloadSliceReplaced and GC delete do not clobber active replacement slice", func(t *testing.T) {
		s := newTestScraper(t, Config{}, nil, nil, nil)
		oKey := "Job/ai-lab/elastic-job"

		// 1. slice1 is admitted, then replacement slice2 is admitted first (standard Kueue elastic handoff).
		slice1 := mkSlice("job-elastic-slice1", metav1.Condition{
			Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0),
		})
		slice2 := mkSlice("job-elastic-slice2", metav1.Condition{
			Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0.Add(15 * time.Second)),
		})
		s.handleWorkloadWatchEventAt(watch.Added, slice1, t0)
		s.handleWorkloadWatchEventAt(watch.Added, slice2, t0.Add(15*time.Second))

		// 2. slice1 transitions to Finished=True (WorkloadSliceReplaced) AFTER slice2 is already Admitted.
		slice1Replaced := slice1.DeepCopy()
		slice1Replaced.Status.Conditions = append(slice1Replaced.Status.Conditions, metav1.Condition{
			Type:               kueuev1beta2.WorkloadFinished,
			Status:             metav1.ConditionTrue,
			Reason:             kueuev1beta2.WorkloadSliceReplaced,
			Message:            "Replaced by slice2",
			LastTransitionTime: metav1.NewTime(t0.Add(16 * time.Second)),
		})
		s.handleWorkloadWatchEventAt(watch.Modified, slice1Replaced, t0.Add(16*time.Second))

		s.mu.Lock()
		gotWl := s.ownerToWorkload[oKey]
		gotState := s.ownerStates[oKey]
		s.mu.Unlock()
		if gotWl != "job-elastic-slice2" || gotState != WorkloadStateAdmitted {
			t.Fatalf("after predecessor WorkloadSliceReplaced: ownerToWorkload=%q ownerState=%q, want job-elastic-slice2 / Admitted", gotWl, gotState)
		}

		// 3. GC deletes slice1 -> must NOT wipe slice2's ownerToWorkload or ownerStates.
		s.handleWorkloadWatchEventAt(watch.Deleted, slice1Replaced, t0.Add(20*time.Second))

		s.mu.Lock()
		gotWl = s.ownerToWorkload[oKey]
		gotState = s.ownerStates[oKey]
		s.mu.Unlock()
		if gotWl != "job-elastic-slice2" || gotState != WorkloadStateAdmitted {
			t.Fatalf("after predecessor GC delete: ownerToWorkload=%q ownerState=%q, want job-elastic-slice2 / Admitted", gotWl, gotState)
		}

		rawExec, err := os.ReadFile(s.cfg.ExecutionTimeFile)
		if err != nil {
			t.Fatalf("read execution-time.json: %v", err)
		}
		evs := readJSONLines[ExecutionTimeEvent](t, rawExec)
		if len(evs) != 3 {
			t.Fatalf("expected 3 events [Admitted(slice1), Admitted(slice2), PartialExecution(slice1)], got %d:\n%s", len(evs), string(rawExec))
		}
		if evs[2].EventType != ExecutionEventPartial || evs[2].Payload.InterruptionReason != InterruptionReasonSliceReplaced || evs[2].Payload.WorkloadName != "job-elastic-slice1" {
			t.Errorf("evs[2] = %+v, want PartialExecution(WorkloadSliceReplaced) for slice1", evs[2])
		}
	})

	t.Run("latched Preempted=True does not suppress terminal WorkloadSliceReplaced or leak ScrapeEnded", func(t *testing.T) {
		s := newTestScraper(t, Config{}, nil, nil, nil)

		// 1. Initial admission at t0.
		slice1 := mkSlice("job-elastic-latched", metav1.Condition{
			Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0),
		})
		s.handleWorkloadWatchEventAt(watch.Added, slice1, t0)

		// 2. Preempted at t0+10s.
		preemptCond := metav1.Condition{
			Type:               kueuev1beta2.WorkloadPreempted,
			Status:             metav1.ConditionTrue,
			Reason:             kueuev1beta2.InClusterQueueReason,
			Message:            "Preempted in ClusterQueue",
			LastTransitionTime: metav1.NewTime(t0.Add(10 * time.Second)),
		}
		slice1Preempted := mkSlice("job-elastic-latched",
			metav1.Condition{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionFalse, Reason: kueuev1beta2.WorkloadAdmittedReasonNoReservation, LastTransitionTime: metav1.NewTime(t0.Add(10 * time.Second))},
			preemptCond,
		)
		s.handleWorkloadWatchEventAt(watch.Modified, slice1Preempted, t0.Add(10*time.Second))

		// 3. Re-admitted at t0+20s (Preempted cleared on re-admission).
		slice1Readmitted := mkSlice("job-elastic-latched",
			metav1.Condition{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0.Add(20 * time.Second))},
		)
		s.handleWorkloadWatchEventAt(watch.Modified, slice1Readmitted, t0.Add(20*time.Second))

		// 4. Finished=True (WorkloadSliceReplaced) at t0+35s while old Preempted=True (t0+10s) is still latched.
		slice1Replaced := mkSlice("job-elastic-latched",
			metav1.Condition{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0.Add(20 * time.Second))},
			preemptCond,
			metav1.Condition{
				Type:               kueuev1beta2.WorkloadFinished,
				Status:             metav1.ConditionTrue,
				Reason:             kueuev1beta2.WorkloadSliceReplaced,
				Message:            "Superseded by scaled slice",
				LastTransitionTime: metav1.NewTime(t0.Add(35 * time.Second)),
			},
		)
		s.handleWorkloadWatchEventAt(watch.Modified, slice1Replaced, t0.Add(35*time.Second))

		// 5. Shutdown flush must NOT emit a bogus ScrapeEnded.
		s.flushInFlightWorkloadsAsPartial(t0.Add(60 * time.Second))

		rawExec, err := os.ReadFile(s.cfg.ExecutionTimeFile)
		if err != nil {
			t.Fatalf("read execution-time.json: %v", err)
		}
		evs := readJSONLines[ExecutionTimeEvent](t, rawExec)
		if len(evs) != 4 {
			t.Fatalf("expected 4 events [Admitted, Partial(Preempted), Admitted, Partial(WorkloadSliceReplaced)], got %d:\n%s", len(evs), string(rawExec))
		}
		last := evs[3]
		if last.EventType != ExecutionEventPartial || last.Payload.InterruptionReason != InterruptionReasonSliceReplaced {
			t.Errorf("evs[3] = %+v, want PartialExecution(WorkloadSliceReplaced)", last)
		}
		if last.Payload.Preempted {
			t.Errorf("expected Preempted=false on WorkloadSliceReplaced override, got true")
		}
		if last.Payload.PreemptionCount != 1 || last.Payload.InterruptionCount != 2 {
			t.Errorf("expected preemptionCount=1 interruptionCount=2, got %d / %d", last.Payload.PreemptionCount, last.Payload.InterruptionCount)
		}
		if last.Payload.ExecutionDurationSeconds == nil || *last.Payload.ExecutionDurationSeconds != 15.0 {
			t.Errorf("expected 15s duration for second slice run, got %v", last.Payload.ExecutionDurationSeconds)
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

func TestLeaderWorkerSetRejectsStaleOwnerNotFoundAfterDeletion(t *testing.T) {
	t0 := time.Date(2026, 11, 25, 12, 0, 0, 0, time.UTC)

	mkLWS := func() *leaderworkersetv1.LeaderWorkerSet {
		return &leaderworkersetv1.LeaderWorkerSet{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "serve",
				Namespace:         "ai-lab",
				CreationTimestamp: metav1.NewTime(t0),
				Labels:            map[string]string{KueueQueueLabel: "lq-main"},
			},
			Spec:   leaderworkersetv1.LeaderWorkerSetSpec{Replicas: ptr.To[int32](1)},
			Status: leaderworkersetv1.LeaderWorkerSetStatus{Replicas: 1, ReadyReplicas: 1},
		}
	}
	mkLWSWl := func(name string, conds ...metav1.Condition) *kueuev1beta2.Workload {
		return &kueuev1beta2.Workload{
			ObjectMeta: metav1.ObjectMeta{
				Name:              name,
				Namespace:         "ai-lab",
				CreationTimestamp: metav1.NewTime(t0),
				Annotations: map[string]string{
					KueueIsGroupWorkloadAnnotation: "true",
					KueueJobOwnerGVKAnnotation:     "leaderworkerset.x-k8s.io/v1, Kind=LeaderWorkerSet",
					KueueJobOwnerNameAnnotation:    "serve",
				},
				OwnerReferences: []metav1.OwnerReference{
					{APIVersion: "leaderworkerset.x-k8s.io/v1", Kind: "LeaderWorkerSet", Name: "serve"},
				},
			},
			Spec:   kueuev1beta2.WorkloadSpec{QueueName: "lq-main"},
			Status: kueuev1beta2.WorkloadStatus{Conditions: conds},
		}
	}

	s := newTestScraper(t, Config{}, nil, nil, nil)
	oKey := "LeaderWorkerSet/ai-lab/serve"

	// 1. LWS and its group Workload are active and Admitted.
	s.handleWorkloadWatchEventAt(watch.Added, mkLWSWl("lws-serve-0", metav1.Condition{
		Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0),
	}), t0)
	s.handleLeaderWorkerSetWatchEventAt(watch.Added, mkLWS(), t0)

	// 2. LWS is deleted via watch -> all owner/lws maps and workflowState cleared atomically.
	s.handleLeaderWorkerSetWatchEventAt(watch.Deleted, mkLWS(), t0.Add(10*time.Second))

	s.mu.Lock()
	if _, ok := s.lwsWlStates[oKey]; ok {
		s.mu.Unlock()
		t.Fatalf("expected lwsWlStates[%s] cleared on LWS delete", oKey)
	}
	if _, ok := s.ownerStates[oKey]; ok {
		s.mu.Unlock()
		t.Fatalf("expected ownerStates[%s] cleared on LWS delete", oKey)
	}
	if _, ok := s.ownerToWorkload[oKey]; ok {
		s.mu.Unlock()
		t.Fatalf("expected ownerToWorkload[%s] cleared on LWS delete", oKey)
	}
	s.mu.Unlock()

	// 3. Stale Finished=True (OwnerNotFound) Workload arrives after LWS deletion -> must NOT repopulate maps.
	staleWl := mkLWSWl("lws-serve-0", metav1.Condition{
		Type:               kueuev1beta2.WorkloadFinished,
		Status:             metav1.ConditionTrue,
		Reason:             kueuev1beta2.WorkloadFinishedReasonOwnerNotFound,
		LastTransitionTime: metav1.NewTime(t0.Add(12 * time.Second)),
	})
	s.handleWorkloadWatchEventAt(watch.Modified, staleWl, t0.Add(12*time.Second))

	s.mu.Lock()
	_, hasLWSMap := s.lwsWlStates[oKey]
	_, hasOwnerState := s.ownerStates[oKey]
	_, hasOwnerWl := s.ownerToWorkload[oKey]
	s.mu.Unlock()
	if hasLWSMap || hasOwnerState || hasOwnerWl {
		t.Fatalf("stale OwnerNotFound Workload repopulated LWS maps: lwsWlStates=%v ownerStates=%v ownerToWorkload=%v",
			hasLWSMap, hasOwnerState, hasOwnerWl)
	}

	// 4. Recreated same-name LWS gets active Workload lws-serve-new-0; another stale OwnerNotFound Workload must not pollute it.
	s.handleWorkloadWatchEventAt(watch.Added, mkLWSWl("lws-serve-new-0", metav1.Condition{
		Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0.Add(20 * time.Second)),
	}), t0.Add(20*time.Second))
	s.handleWorkloadWatchEventAt(watch.Modified, mkLWSWl("lws-serve-old-1", metav1.Condition{
		Type:               kueuev1beta2.WorkloadFinished,
		Status:             metav1.ConditionTrue,
		Reason:             kueuev1beta2.WorkloadFinishedReasonOwnerNotFound,
		LastTransitionTime: metav1.NewTime(t0.Add(21 * time.Second)),
	}), t0.Add(21*time.Second))

	s.mu.Lock()
	gotWl := s.ownerToWorkload[oKey]
	gotState := s.ownerStates[oKey]
	_, pollutedOld := s.lwsWlStates[oKey]["lws-serve-old-1"]
	s.mu.Unlock()
	if gotWl != "lws-serve-new-0" || gotState != WorkloadStateAdmitted || pollutedOld {
		t.Fatalf("unexpected LWS state after stale OwnerNotFound: ownerWl=%q state=%q pollutedOld=%v", gotWl, gotState, pollutedOld)
	}
}

func TestRunWatchLoopBackoffAndNon410WatchError(t *testing.T) {
	t.Run("non-410 watch.Error logs WARN unless silentWatchErr and backs off before reconnect", func(t *testing.T) {
		for _, silent := range []bool{false, true} {
			t.Run(fmt.Sprintf("silentWatchErr=%v", silent), func(t *testing.T) {
				var logBuf bytes.Buffer
				origOut := log.Writer()
				log.SetOutput(&logBuf)
				defer log.SetOutput(origOut)

				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()

				var watchCalls int
				var sleeps []time.Duration
				runWatchLoop(ctx, watchLoopConfig{
					name:           "TestNodes",
					initialRV:      "10",
					retryBackoff:   10 * time.Millisecond,
					silentWatchErr: silent,
					sleep: func(_ context.Context, d time.Duration) {
						sleeps = append(sleeps, d)
					},
					relist: func(context.Context) (string, error) {
						t.Errorf("unexpected relist on non-410 watch.Error")
						return "99", nil
					},
					watch: func(_ context.Context, opts metav1.ListOptions) (watch.Interface, error) {
						watchCalls++
						fw := watch.NewFake()
						if watchCalls == 1 {
							go func() {
								st := apierrors.NewInternalError(errors.New("apiserver temporary failure")).Status()
								fw.Error(&st)
							}()
							return fw, nil
						}
						go func() {
							fw.Add(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "ok", ResourceVersion: "11"}})
							cancel()
						}()
						return fw, nil
					},
					handleEvent: func(watch.Event) {},
				})

				if len(sleeps) != 1 || sleeps[0] <= 0 {
					t.Fatalf("expected 1 positive backoff sleep after non-410 watch.Error, got %v", sleeps)
				}
				logged := logBuf.String()
				if silent && strings.Contains(logged, "WARN watch TestNodes received error") {
					t.Errorf("expected WARN log suppressed when silentWatchErr=true, got:\n%s", logged)
				}
				if !silent && !strings.Contains(logged, "WARN watch TestNodes received error") {
					t.Errorf("expected WARN log on non-410 watch.Error when silentWatchErr=false, got:\n%s", logged)
				}
			})
		}
	})

	t.Run("immediate empty channel close backs off before reconnecting", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		var watchCalls int
		var sleeps []time.Duration
		runWatchLoop(ctx, watchLoopConfig{
			name:         "EmptyClose",
			initialRV:    "10",
			retryBackoff: 10 * time.Millisecond,
			sleep: func(_ context.Context, d time.Duration) {
				sleeps = append(sleeps, d)
			},
			relist: func(context.Context) (string, error) {
				t.Errorf("unexpected relist on clean channel close")
				return "99", nil
			},
			watch: func(_ context.Context, _ metav1.ListOptions) (watch.Interface, error) {
				watchCalls++
				fw := watch.NewFake()
				if watchCalls <= 2 {
					fw.Stop() // closes ResultChan immediately with 0 events
					return fw, nil
				}
				go func() {
					fw.Add(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "ok", ResourceVersion: "11"}})
					cancel()
				}()
				return fw, nil
			},
			handleEvent: func(watch.Event) {},
		})

		if len(sleeps) != 2 || sleeps[0] <= 0 || sleeps[1] <= 0 {
			t.Fatalf("expected 2 backoff sleeps for 2 immediate empty closes, got %v", sleeps)
		}
	})

	t.Run("consecutive immediate 410 relists back off starting on second immediate 410", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		var watchCalls, relistCalls int
		var sleeps []time.Duration
		runWatchLoop(ctx, watchLoopConfig{
			name:         "Fast410s",
			initialRV:    "10",
			retryBackoff: 10 * time.Millisecond,
			sleep: func(_ context.Context, d time.Duration) {
				sleeps = append(sleeps, d)
			},
			relist: func(context.Context) (string, error) {
				relistCalls++
				return fmt.Sprintf("%d", 20+relistCalls), nil
			},
			watch: func(_ context.Context, _ metav1.ListOptions) (watch.Interface, error) {
				watchCalls++
				fw := watch.NewFake()
				if watchCalls <= 3 {
					go func() {
						st := apierrors.NewResourceExpired("too old RV").Status()
						fw.Error(&st)
					}()
					return fw, nil
				}
				go func() {
					fw.Add(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "ok", ResourceVersion: "30"}})
					cancel()
				}()
				return fw, nil
			},
			handleEvent: func(watch.Event) {},
		})

		if relistCalls != 3 {
			t.Errorf("relistCalls = %d, want 3", relistCalls)
		}
		// 1st immediate 410 relists immediately; 2nd and 3rd consecutive immediate 410s must sleep.
		if len(sleeps) != 2 || sleeps[0] <= 0 || sleeps[1] <= 0 {
			t.Fatalf("expected 2 backoff sleeps on 2nd and 3rd consecutive immediate 410s, got %v", sleeps)
		}
	})
}

func TestStaleTerminalPodSnapshotDoesNotDeleteNewerSameNamePod(t *testing.T) {
	t0 := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)
	s := newTestScraper(t, Config{}, nil, nil, nil)

	// 1. Newer live incarnation uid-new is already tracked at RV=12 via real-time Pod watch.
	liveNew := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "worker-0",
			Namespace:       "ai-lab",
			UID:             "uid-new",
			ResourceVersion: "12",
		},
		Spec:   corev1.PodSpec{NodeName: "node-2"},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	s.handlePodWatchEventAt(watch.Added, liveNew, t0.Add(2*time.Second), false)

	// 2. Older Pods().List() (listRV=10) observed the terminated old incarnation uid-old.
	oldTerm := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "worker-0",
			Namespace:       "ai-lab",
			UID:             "uid-old",
			ResourceVersion: "10",
		},
		Spec:   corev1.PodSpec{NodeName: "node-1"},
		Status: corev1.PodStatus{Phase: corev1.PodSucceeded},
	}
	s.scrapeScheduledAndRunningPodsWithSnapshot(
		context.Background(),
		t0.Add(3*time.Second),
		t0,
		10,
		[]corev1.Pod{*oldTerm},
	)

	s.mu.Lock()
	st := s.podStates["ai-lab/worker-0"]
	s.mu.Unlock()
	if st == nil || st.deleted || st.uid != "uid-new" || st.lastRV != 12 {
		t.Fatalf("stale terminal Pod snapshot clobbered live uid-new: st=%+v", st)
	}
	infraBytes, err := os.ReadFile(s.cfg.InfraFile)
	if err != nil {
		t.Fatalf("read infra file: %v", err)
	}
	for _, ev := range readJSONLines[InfraEvent](t, infraBytes) {
		if ev.EventType == EventDeleted {
			t.Fatalf("unexpected EventDeleted emitted for live uid-new from stale terminal snapshot: %+v", ev)
		}
	}
}

func TestPR28R2DelayedPodOldUIDGuards(t *testing.T) {
	t0 := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

	// Scenario A: podV1 -> Succeeded -> recreated podV2 -> delayed watch.Deleted(podV1) must NOT wipe podV2.
	s := newTestScraper(t, Config{}, nil, nil, nil)
	mkPod := func(uid k8stypes.UID, phase corev1.PodPhase, node string, gated bool) *corev1.Pod {
		p := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "web-0",
				Namespace:         "ai-lab",
				UID:               uid,
				CreationTimestamp: metav1.NewTime(t0),
				Labels:            map[string]string{KueueQueueLabel: "lq-a"},
			},
			Spec: corev1.PodSpec{
				NodeName:   node,
				Containers: []corev1.Container{{Name: "c", Image: "img:1"}},
			},
			Status: corev1.PodStatus{Phase: phase},
		}
		if gated {
			p.Spec.SchedulingGates = []corev1.PodSchedulingGate{{Name: KueueAdmissionGateName}}
		}
		return p
	}
	s.handlePodWatchEventAt(watch.Added, mkPod("uid-v1", corev1.PodRunning, "node-0", false), t0, false)
	s.handlePodWatchEventAt(watch.Modified, mkPod("uid-v1", corev1.PodSucceeded, "node-0", false), t0.Add(2*time.Second), false)
	s.handlePodWatchEventAt(watch.Added, mkPod("uid-v2", corev1.PodRunning, "node-1", false), t0.Add(5*time.Second), false)
	// Delayed watch.Deleted for old uid-v1 arrives AFTER uid-v2 is active.
	s.handlePodWatchEventAt(watch.Deleted, mkPod("uid-v1", corev1.PodSucceeded, "node-0", false), t0.Add(6*time.Second), false)
	// Delayed terminal watch.Modified for old uid-v1 also must be ignored.
	s.handlePodWatchEventAt(watch.Modified, mkPod("uid-v1", corev1.PodFailed, "node-0", false), t0.Add(7*time.Second), false)
	// PR #32: the delayed terminal Modified(uid-v1) must not rewrite the workflow identity back to uid-v1
	// (checked before the next Modified(uid-v2) can restore it).
	s.mu.Lock()
	midRawUID := ""
	if midWf, midOK := s.workflowStates["Pod/ai-lab/web-0"]; midOK && midWf != nil {
		midRawUID = midWf.rawUID
	}
	midOwnerUID := s.ownerUIDs["Pod/ai-lab/web-0"]
	s.mu.Unlock()
	if midRawUID != "uid-v2" || midOwnerUID != "uid-v2" {
		t.Fatalf("expected workflow identity to stay uid-v2 right after delayed terminal Modified(uid-v1), got rawUID=%q ownerUID=%q", midRawUID, midOwnerUID)
	}
	// Subsequent harmless watch.Modified for uid-v2 must NOT emit a duplicate EventNew.
	s.handlePodWatchEventAt(watch.Modified, mkPod("uid-v2", corev1.PodRunning, "node-1", false), t0.Add(8*time.Second), false)

	s.mu.Lock()
	st, ok := s.podStates["ai-lab/web-0"]
	wfSt, wfOK := s.workflowStates["Pod/ai-lab/web-0"]
	s.mu.Unlock()
	if !ok || st.uid != "uid-v2" {
		t.Fatalf("expected active podStates to retain uid-v2 after delayed uid-v1 events, got ok=%v st=%+v", ok, st)
	}
	if !wfOK || wfSt.rawUID != "uid-v2" {
		t.Fatalf("expected active workflowStates to retain uid-v2 after delayed uid-v1 delete, got ok=%v st=%+v", wfOK, wfSt)
	}
	infraEvs := readJSONLines[InfraEvent](t, mustReadFile(t, s.cfg.InfraFile))
	var newCount, delCount int
	for _, ev := range infraEvs {
		switch ev.EventType {
		case EventNew:
			newCount++
		case EventDeleted:
			delCount++
		}
	}
	if newCount != 2 || delCount != 1 {
		t.Errorf("expected exactly 2 New (v1, v2) and 1 Deleted (v1), got new=%d del=%d (%+v)", newCount, delCount, infraEvs)
	}

	// Scenario B: force-deleted uid-A replaced directly by uid-B (never hit Succeeded) -> uid-B
	// replacement cleanly closes uid-A (1 Deleted using uid-A's firstNoticeTime), and delayed
	// watch.Deleted(uid-A) must NOT emit a second Deleted or wipe uid-B.
	s2 := newTestScraper(t, Config{}, nil, nil, nil)
	s2.handlePodWatchEventAt(watch.Added, mkPod("uid-A", corev1.PodRunning, "node-0", false), t0, false)
	s2.handlePodWatchEventAt(watch.Added, mkPod("uid-B", corev1.PodRunning, "node-1", false), t0.Add(3*time.Second), false)
	s2.handlePodWatchEventAt(watch.Deleted, mkPod("uid-A", corev1.PodRunning, "node-0", false), t0.Add(4*time.Second), false)
	s2.mu.Lock()
	st2, ok2 := s2.podStates["ai-lab/web-0"]
	s2.mu.Unlock()
	if !ok2 || st2.deleted || st2.uid != "uid-B" {
		t.Fatalf("expected active podStates to retain uid-B after delayed uid-A delete, got ok=%v st=%+v", ok2, st2)
	}
	infraEvs2 := readJSONLines[InfraEvent](t, mustReadFile(t, s2.cfg.InfraFile))
	var delCount2 int
	for _, ev := range infraEvs2 {
		if ev.EventType == EventDeleted {
			delCount2++
			pl := ev.Payload.(map[string]any)
			if pl["placement"] != "node-0" {
				t.Errorf("expected single EventDeleted to belong to old uid-A (node-0), got %+v", pl)
			}
		}
	}
	if delCount2 != 1 {
		t.Errorf("expected exactly 1 EventDeleted (for replaced uid-A, none for delayed watch.Deleted), got %d (%+v)", delCount2, infraEvs2)
	}
}

func TestStalePodWatchDeletedDoesNotClobberNewerSameNamePod(t *testing.T) {
	t0 := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)
	s := newTestScraper(t, Config{}, nil, nil, nil)

	// 1. Newer live incarnation uid-new is active in s.podStates at RV=20.
	liveNew := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "worker-0",
			Namespace:       "ai-lab",
			UID:             "uid-new",
			ResourceVersion: "20",
		},
		Spec:   corev1.PodSpec{NodeName: "node-2"},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	s.handlePodWatchEventAt(watch.Added, liveNew, t0.Add(2*time.Second), false)

	// 2. Delayed watch.Deleted arrives for old incarnation uid-old (RV=15).
	oldDeleted := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "worker-0",
			Namespace:       "ai-lab",
			UID:             "uid-old",
			ResourceVersion: "15",
		},
		Spec:   corev1.PodSpec{NodeName: "node-1"},
		Status: corev1.PodStatus{Phase: corev1.PodFailed},
	}
	s.handlePodWatchEventAt(watch.Deleted, oldDeleted, t0.Add(3*time.Second), false)

	s.mu.Lock()
	st := s.podStates["ai-lab/worker-0"]
	_, hasTomb := s.deletedPods["ai-lab/worker-0"]
	s.mu.Unlock()
	if st == nil || st.deleted || st.uid != "uid-new" || st.lastRV != 20 {
		t.Fatalf("delayed watch.Deleted for uid-old clobbered uid-new: st=%+v", st)
	}
	if hasTomb {
		t.Fatalf("delayed watch.Deleted for uid-old should not write deletedPods tombstone over active uid-new")
	}
	infraBytes, err := os.ReadFile(s.cfg.InfraFile)
	if err != nil {
		t.Fatalf("read infra file: %v", err)
	}
	for _, ev := range readJSONLines[InfraEvent](t, infraBytes) {
		if ev.EventType == EventDeleted {
			t.Fatalf("unexpected EventDeleted emitted for uid-new on stale uid-old watch.Deleted: %+v", ev)
		}
	}
}

func TestReconcileInfraKindAtPreservesPrevRVOnZeroListRVTombstone(t *testing.T) {
	t0 := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)
	s := newTestScraper(t, Config{}, nil, nil, nil)

	// Seed a Node at RV=42, then reconcile deletion from an unversioned list (listRV=0) with newer timestamp.
	s.reconcileInfraKindAt("Node", t0, t0, 42, map[string]cachedObject{
		"node-1": {name: "node-1", digest: "d1", payload: map[string]any{"kind": "Node"}, observedAt: t0, rv: 42},
	})
	s.reconcileInfraKindAt("Node", t0.Add(5*time.Second), t0.Add(5*time.Second), 0, map[string]cachedObject{})

	s.mu.Lock()
	tomb, ok := s.deletedInfra["Node"]["node-1"]
	s.mu.Unlock()
	if !ok {
		t.Fatalf("expected deletion tombstone for node-1")
	}
	if tomb.rv != 42 {
		t.Fatalf("expected tombstone rv=42 (max(prev.rv, listRV)), got %d", tomb.rv)
	}
}

func TestUnrecordedLatchedPreemptionDoesNotMaskLaterFinishedEvent(t *testing.T) {
	t0 := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)
	cases := []struct {
		name              string
		finishedReason    string
		wantInterruption  string
		finishedAtOffset  time.Duration
		preemptedAtOffset time.Duration
	}{
		{
			name:              "WorkloadSliceReplaced overrides unrecorded earlier Preempted",
			finishedReason:    kueuev1beta2.WorkloadSliceReplaced,
			wantInterruption:  InterruptionReasonSliceReplaced,
			preemptedAtOffset: 10 * time.Second,
			finishedAtOffset:  35 * time.Second,
		},
		{
			name:              "Later Failed overrides unrecorded earlier Preempted",
			finishedReason:    "Failed",
			wantInterruption:  InterruptionReasonFailed,
			preemptedAtOffset: 10 * time.Second,
			finishedAtOffset:  35 * time.Second,
		},
		{
			name:              "Later OwnerNotFound overrides unrecorded earlier Preempted",
			finishedReason:    kueuev1beta2.WorkloadFinishedReasonOwnerNotFound,
			wantInterruption:  InterruptionReasonDeleted,
			preemptedAtOffset: 10 * time.Second,
			finishedAtOffset:  35 * time.Second,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := newTestScraper(t, Config{}, nil, nil, nil)
			// First time scraper sees this Workload (e.g., after t0 or 410 gap):
			// Preempted=True at t+10s is still latched, re-admitted at t+20s, and Finished=True at t+35s.
			wl := &kueuev1beta2.Workload{
				ObjectMeta: metav1.ObjectMeta{
					Name:              "job-wl-1",
					Namespace:         "ai-lab",
					CreationTimestamp: metav1.NewTime(t0),
					OwnerReferences: []metav1.OwnerReference{
						{APIVersion: "batch/v1", Kind: "Job", Name: "job-1", Controller: ptr.To(true)},
					},
				},
				Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-1"},
				Status: kueuev1beta2.WorkloadStatus{
					Admission: &kueuev1beta2.Admission{ClusterQueue: "cq-1"},
					Conditions: []metav1.Condition{
						{
							Type:               kueuev1beta2.WorkloadPreempted,
							Status:             metav1.ConditionTrue,
							Reason:             "InClusterQueue",
							LastTransitionTime: metav1.NewTime(t0.Add(tc.preemptedAtOffset)),
						},
						{
							Type:               kueuev1beta2.WorkloadAdmitted,
							Status:             metav1.ConditionTrue,
							Reason:             "Admitted",
							LastTransitionTime: metav1.NewTime(t0.Add(20 * time.Second)),
						},
						{
							Type:               kueuev1beta2.WorkloadFinished,
							Status:             metav1.ConditionTrue,
							Reason:             tc.finishedReason,
							LastTransitionTime: metav1.NewTime(t0.Add(tc.finishedAtOffset)),
						},
					},
				},
			}
			s.handleWorkloadWatchEventAt(watch.Added, wl, t0.Add(tc.finishedAtOffset))

			execBytes, err := os.ReadFile(s.cfg.ExecutionTimeFile)
			if err != nil {
				t.Fatalf("read exec time file: %v", err)
			}
			evs := readJSONLines[ExecutionTimeEvent](t, execBytes)
			if len(evs) != 1 {
				t.Fatalf("expected 1 terminal PartialExecution event, got %d: %+v", len(evs), evs)
			}
			if evs[0].EventType != ExecutionEventPartial {
				t.Fatalf("expected PartialExecution, got %q", evs[0].EventType)
			}
			if evs[0].Payload.InterruptionReason != tc.wantInterruption {
				t.Fatalf("expected InterruptionReason=%q, got %q (reason=%q)",
					tc.wantInterruption, evs[0].Payload.InterruptionReason, evs[0].Payload.Reason)
			}
			if evs[0].Payload.ExecutionDurationSeconds == nil || *evs[0].Payload.ExecutionDurationSeconds != 15 {
				t.Fatalf("expected duration 15s (t+35s - t+20s), got %v", evs[0].Payload.ExecutionDurationSeconds)
			}
		})
	}
}

func TestLeaderWorkerSetUIDReplacementDropsPreviousIncarnationDurationHints(t *testing.T) {
	t0 := time.Date(2026, 11, 25, 12, 0, 0, 0, time.UTC)
	mkLWS := func(ann map[string]string) *leaderworkersetv1.LeaderWorkerSet {
		return &leaderworkersetv1.LeaderWorkerSet{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "serve",
				Namespace:         "ai-lab",
				CreationTimestamp: metav1.NewTime(t0),
				Labels:            map[string]string{KueueQueueLabel: "lq-main"},
				Annotations:       ann,
			},
			Spec:   leaderworkersetv1.LeaderWorkerSetSpec{Replicas: ptr.To[int32](1)},
			Status: leaderworkersetv1.LeaderWorkerSetStatus{Replicas: 1, ReadyReplicas: 1},
		}
	}

	s := newTestScraper(t, Config{}, nil, nil, nil)
	oKey := "LeaderWorkerSet/ai-lab/serve"

	// 1. The first incarnation carries a true-execution-time hint.
	first := mkLWS(map[string]string{"kueue-optimizer.gke.io/true-execution-time-seconds": "10"})
	first.UID = "lws-uid-1"
	s.handleLeaderWorkerSetWatchEventAt(watch.Added, first, t0)
	s.mu.Lock()
	_, hadHint := s.ownerDurationHints[oKey]
	s.mu.Unlock()
	if !hadHint {
		t.Fatalf("expected ownerDurationHints[%s] recorded for the first LWS incarnation", oKey)
	}

	// 2. The same name reappears with a new UID and no hint before any Deleted event is observed.
	second := mkLWS(nil)
	second.UID = "lws-uid-2"
	s.handleLeaderWorkerSetWatchEventAt(watch.Added, second, t0.Add(10*time.Second))

	s.mu.Lock()
	defer s.mu.Unlock()
	if h, ok := s.ownerDurationHints[oKey]; ok {
		t.Errorf("expected the previous incarnation's duration hints dropped on LWS UID replacement, got %+v", h)
	}
	if got := s.ownerUIDs[oKey]; got != "lws-uid-2" {
		t.Errorf("ownerUIDs[%s] = %q, want lws-uid-2", oKey, got)
	}
}

func TestTrailingNonOwnerNotFoundLWSWorkloadDoesNotRepopulateDeletedLWS(t *testing.T) {
	t0 := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)
	s := newTestScraper(t, Config{}, nil, nil, nil)

	oKey := "LeaderWorkerSet/ai-lab/lws-serve"
	mkLWS := func(uid string, ts time.Time) *leaderworkersetv1.LeaderWorkerSet {
		return &leaderworkersetv1.LeaderWorkerSet{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "lws-serve",
				Namespace:         "ai-lab",
				UID:               k8stypes.UID(uid),
				CreationTimestamp: metav1.NewTime(ts),
				Labels:            map[string]string{KueueQueueLabel: "lq-serve"},
			},
			Spec: leaderworkersetv1.LeaderWorkerSetSpec{
				Replicas: ptr.To(int32(2)),
			},
		}
	}
	mkLWSWl := func(wlName, lwsUID string, conds ...metav1.Condition) *kueuev1beta2.Workload {
		return &kueuev1beta2.Workload{
			ObjectMeta: metav1.ObjectMeta{
				Name:      wlName,
				Namespace: "ai-lab",
				OwnerReferences: []metav1.OwnerReference{
					{
						APIVersion: "leaderworkerset.x-k8s.io/v1",
						Kind:       "LeaderWorkerSet",
						Name:       "lws-serve",
						UID:        k8stypes.UID(lwsUID),
					},
				},
			},
			Spec:   kueuev1beta2.WorkloadSpec{QueueName: "lq-serve"},
			Status: kueuev1beta2.WorkloadStatus{Conditions: conds},
		}
	}

	// 1. Create LWS incarnation lws-uid-1 and admit its Workload.
	s.handleLeaderWorkerSetWatchEventAt(watch.Added, mkLWS("lws-uid-1", t0), t0)
	s.handleWorkloadWatchEventAt(watch.Added, mkLWSWl("lws-serve-old-0", "lws-uid-1", metav1.Condition{
		Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0.Add(1 * time.Second)),
	}), t0.Add(1*time.Second))

	// 2. Delete LWS lws-uid-1.
	s.handleLeaderWorkerSetWatchEventAt(watch.Deleted, mkLWS("lws-uid-1", t0), t0.Add(5*time.Second))

	// 3. Trailing non-OwnerNotFound MODIFIED update (e.g., Evicted=True during teardown) arrives for lws-uid-1.
	s.handleWorkloadWatchEventAt(watch.Modified, mkLWSWl("lws-serve-old-0", "lws-uid-1", metav1.Condition{
		Type: kueuev1beta2.WorkloadEvicted, Status: metav1.ConditionTrue, Reason: "Deactivated", LastTransitionTime: metav1.NewTime(t0.Add(6 * time.Second)),
	}), t0.Add(6*time.Second))

	s.mu.Lock()
	_, hasLWSMap := s.lwsWlStates[oKey]
	_, hasOwnerState := s.ownerStates[oKey]
	_, hasOwnerWl := s.ownerToWorkload[oKey]
	s.mu.Unlock()
	if hasLWSMap || hasOwnerState || hasOwnerWl {
		t.Fatalf("trailing non-OwnerNotFound update repopulated deleted LWS maps: lwsWlStates=%v ownerStates=%v ownerToWorkload=%v",
			hasLWSMap, hasOwnerState, hasOwnerWl)
	}

	// 4. Recreated LWS lws-uid-2 gets its own active Workload; trailing updates for lws-uid-1 must not clobber it.
	s.handleLeaderWorkerSetWatchEventAt(watch.Added, mkLWS("lws-uid-2", t0.Add(10*time.Second)), t0.Add(10*time.Second))
	s.handleWorkloadWatchEventAt(watch.Added, mkLWSWl("lws-serve-new-0", "lws-uid-2", metav1.Condition{
		Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0.Add(11 * time.Second)),
	}), t0.Add(11*time.Second))
	s.handleWorkloadWatchEventAt(watch.Modified, mkLWSWl("lws-serve-old-0", "lws-uid-1", metav1.Condition{
		Type: kueuev1beta2.WorkloadEvicted, Status: metav1.ConditionTrue, Reason: "Deactivated", LastTransitionTime: metav1.NewTime(t0.Add(12 * time.Second)),
	}), t0.Add(12*time.Second))

	s.mu.Lock()
	gotWl := s.ownerToWorkload[oKey]
	gotState := s.ownerStates[oKey]
	_, pollutedOld := s.lwsWlStates[oKey]["lws-serve-old-0"]
	s.mu.Unlock()
	if gotWl != "lws-serve-new-0" || gotState != WorkloadStateAdmitted || pollutedOld {
		t.Fatalf("trailing old LWS Workload polluted recreated LWS: ownerWl=%q state=%q pollutedOld=%v", gotWl, gotState, pollutedOld)
	}
}

func TestPrintStartupBannerIncludesPriorityClassesAndKueueConfig(t *testing.T) {
	var buf bytes.Buffer
	PrintStartupBanner(&buf, Config{
		InfraFile:         "infra.json",
		WorkflowsFile:     "workflows.json",
		ExecutionTimeFile: "execution-time.json",
	})
	banner := buf.String()
	for _, want := range []string{
		"Namespace Scope",
		"managedJobsNamespaceSelector",
		"PriorityClasses (scheduling.k8s.io/v1)",
		"Kueue Configuration (config.kueue.x-k8s.io/v1beta2)",
	} {
		if !strings.Contains(banner, want) {
			t.Fatalf("expected startup banner to contain %q, got:\n%s", want, banner)
		}
	}
}

func TestParseFlagsAndEnvFullAnonymizationAndDictionary(t *testing.T) {
	workDir := t.TempDir()
	outDir := t.TempDir()
	t.Chdir(workDir)

	// 1. --full-anonymization implies HashNames=true and resolves relative --dictionary-file against cwd (outside --output-dir).
	var stderr bytes.Buffer
	cfg, _, _, err := parseFlags("cluster-scraper", []string{
		"--full-anonymization",
		"--output-dir", outDir,
		"--dictionary-file", "mapping.dict",
	}, &stderr)
	if err != nil {
		t.Fatalf("parseFlags failed: %v (stderr=%s)", err, stderr.String())
	}
	if !cfg.HashNames || !cfg.FullAnonymization {
		t.Fatalf("expected HashNames=true and FullAnonymization=true, got %+v", cfg)
	}
	if cfg.DictionaryFile != "mapping.dict" {
		t.Fatalf("expected DictionaryFile=%q (cwd-relative), got %q", "mapping.dict", cfg.DictionaryFile)
	}

	// Shared salt env var works when only --full-anonymization was passed.
	const sharedSalt = "full-anonymization-shared-salt-0123456789"
	if err := applyEnvConfig(&cfg, func(k string) string {
		if k == EnvHashSalt {
			return sharedSalt
		}
		return ""
	}, &stderr); err != nil {
		t.Fatalf("applyEnvConfig failed: %v", err)
	}
	if !cfg.UsingSharedHashSalt || len(cfg.HashSalt) != 32 {
		t.Fatalf("expected UsingSharedHashSalt=true and 32-byte salt, got %+v", cfg)
	}

	var bannerBuf bytes.Buffer
	PrintStartupBanner(&bannerBuf, cfg)
	banner := bannerBuf.String()
	for _, want := range []string{
		"Enabled                            : true",
		"Full Anonymization                 : true",
		"ClusterQueues, Cohorts, LocalQueues, ResourceFlavors, Nodes, Topologies, and non-system Namespaces",
		"Objects NEVER hashed (plain names) : WorkloadPriorityClasses",
		"Plaintext topology/infra fields    : topology.kubernetes.io/{region,zone} and MultiKueueCluster.metadata.name stay plaintext",
		"Deanonymization Dictionary         : mapping.dict",
	} {
		if !strings.Contains(banner, want) {
			t.Errorf("expected startup banner to contain %q, got:\n%s", want, banner)
		}
	}
	if strings.Contains(banner, "Objects NEVER hashed (plain names) : Nodes, Topologies") {
		t.Errorf("full-anonymization banner must not list Nodes/Topologies as NEVER hashed:\n%s", banner)
	}
	if strings.Contains(banner, sharedSalt) {
		t.Fatalf("startup banner leaked hash salt!")
	}

	// 2. Absolute --dictionary-file outside --output-dir is preserved.
	absDict := filepath.Join(t.TempDir(), "abs.dict")
	cfgAbs, _, _, err := parseFlags("cluster-scraper", []string{
		"--hash-names",
		"--output-dir", outDir,
		"--dictionary-file", absDict,
	}, &stderr)
	if err != nil {
		t.Fatalf("parseFlags with --hash-names and absolute --dictionary-file failed: %v", err)
	}
	if cfgAbs.FullAnonymization || !cfgAbs.HashNames || cfgAbs.DictionaryFile != absDict {
		t.Fatalf("unexpected config for --hash-names + abs --dictionary-file: %+v", cfgAbs)
	}

	// 3. --dictionary-file without hashing is rejected.
	stderr.Reset()
	if _, _, _, err := parseFlags("cluster-scraper", []string{
		"--dictionary-file", "dict.txt",
	}, &stderr); err == nil {
		t.Fatalf("expected error when --dictionary-file is set without --hash-names or --full-anonymization")
	}

	// 4. --dictionary-file inside --output-dir or trace output directories is rejected.
	customTraceDir := filepath.Join(t.TempDir(), "traces")
	badCases := []struct {
		name string
		args []string
	}{
		{
			name: "inside output-dir directly",
			args: []string{"--full-anonymization", "--output-dir", outDir, "--dictionary-file", filepath.Join(outDir, "mapping.dict")},
		},
		{
			name: "nested inside output-dir",
			args: []string{"--full-anonymization", "--output-dir", outDir, "--dictionary-file", filepath.Join(outDir, "sub", "mapping.dict")},
		},
		{
			name: "same path as output-dir",
			args: []string{"--full-anonymization", "--output-dir", outDir, "--dictionary-file", outDir},
		},
		{
			name: "relative dict in default dot output-dir",
			args: []string{"--full-anonymization", "--dictionary-file", "mapping.dict"},
		},
		{
			name: "inside custom infra-file directory",
			args: []string{
				"--full-anonymization",
				"--output-dir", outDir,
				"--infra-file", filepath.Join(customTraceDir, "infra.json"),
				"--dictionary-file", filepath.Join(customTraceDir, "mapping.dict"),
			},
		},
	}
	for _, tc := range badCases {
		stderr.Reset()
		if _, _, _, err := parseFlags("cluster-scraper", tc.args, &stderr); err == nil {
			t.Errorf("%s: expected error when --dictionary-file resides inside output directory", tc.name)
		}
	}
}

func TestFullAnonymizationScrapeConsistencyAndDictionaryRoundTrip(t *testing.T) {
	t0 := time.Date(2026, 8, 1, 9, 0, 0, 0, time.UTC)
	tmpDir := t.TempDir()
	dictDir := t.TempDir()
	dictPath := filepath.Join(dictDir, "anon.dict")
	readyPath := filepath.Join(dictDir, "scraper.ready")

	const (
		rawNSAlpha        = testSecretNamePrefix + "ns-alpha"
		rawNSBeta         = testSecretNamePrefix + "ns-beta"
		rawPostNS         = testSecretNamePrefix + "ns-post-t0"
		rawCQAlpha        = testSecretNamePrefix + "cq-alpha"
		rawCQBeta         = testSecretNamePrefix + "cq-beta"
		rawPostCQ         = testSecretNamePrefix + "cq-post-t0"
		rawCohort         = testSecretNamePrefix + "cohort-ml"
		rawParentCohort   = testSecretNamePrefix + "cohort-root"
		rawLQAlpha        = testSecretNamePrefix + "lq-alpha"
		rawLQBeta         = testSecretNamePrefix + "lq-beta"
		rawPostLQ         = testSecretNamePrefix + "lq-post-t0"
		rawFlavorGPU      = testSecretNamePrefix + "flavor-h100"
		rawFlavorTPU      = testSecretNamePrefix + "flavor-tpu7x"
		rawTopology       = testSecretNamePrefix + "topo-rack"
		rawUnrefTopology  = testSecretNamePrefix + "topo-unref"
		rawNode0          = testSecretNamePrefix + "node-0"
		rawNodePool       = testSecretNamePrefix + "pool-h100"
		rawReservation    = testSecretNamePrefix + "resv-alpha"
		rawJobSetName     = testSecretNamePrefix + "js-train"
		rawJobSetRJ       = testSecretNamePrefix + "trainer"
		rawFailRule       = testSecretNamePrefix + "failrule"
		rawJobSetWl       = testSecretNamePrefix + "wl-js-train"
		rawJobSetPod      = testSecretNamePrefix + "pod-js-0"
		rawJobName        = testSecretNamePrefix + "job-eval"
		rawJobWl          = testSecretNamePrefix + "wl-job-eval"
		rawJobPod         = testSecretNamePrefix + "pod-eval-0"
		rawPostJob        = testSecretNamePrefix + "job-post-t0"
		rawDeployName     = testSecretNamePrefix + "deploy-serve"
		rawDeployRS       = testSecretNamePrefix + "deploy-serve-rs1"
		rawDeployWl       = testSecretNamePrefix + "wl-deploy-serve"
		rawDeployPod      = testSecretNamePrefix + "pod-serve-0"
		rawSysInfraPod    = testSecretNamePrefix + "infra-bg-pod"
		rawKubeSysPod     = testSecretNamePrefix + "coredns-0"
		rawSensitiveTeam  = testSecretNamePrefix + "org-team-alpha"
		rawSharedSaltSeed = "shared-full-anonymization-unit-test-salt-987654321"
	)

	// Namespaces (both tenant and preserved system namespaces).
	nsAlpha := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: rawNSAlpha,
			Labels: map[string]string{
				"kubernetes.io/metadata.name":           rawNSAlpha,
				"name":                                  rawNSAlpha,
				"app.kubernetes.io/name":                rawNSAlpha,
				"kustomize.toolkit.fluxcd.io/namespace": rawNSAlpha,
				"team":                                  rawSensitiveTeam,
				"cloud.google.com/gke-cluster-name":     "internal-prod-cluster",
			},
		},
	}
	nsBeta := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: rawNSBeta,
			Labels: map[string]string{
				"kubernetes.io/metadata.name": rawNSBeta,
			},
		},
	}
	nsInfra := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "infra-pods"}}
	nsDefault := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "default"}}
	nsKubeSys := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "kube-system"}}

	node0 := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: rawNode0,
			Labels: map[string]string{
				"type":                              "kwok",
				"accelerator":                       "h100",
				"kubernetes.io/hostname":            rawNode0,
				"cloud.google.com/gke-nodepool":     rawNodePool,
				"cloud.google.com/reservation-name": rawReservation,
				"topology.kubernetes.io/zone":       "us-central1-a",
				"dedicated":                         rawNSAlpha,
				"dedicated-host":                    rawNode0,
				"topo-hint":                         rawUnrefTopology,
			},
		},
		Spec: corev1.NodeSpec{
			Taints: []corev1.Taint{{
				Key:    "dedicated",
				Value:  rawNSAlpha,
				Effect: corev1.TaintEffectNoSchedule,
			}},
		},
		Status: corev1.NodeStatus{
			Capacity: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("64"),
				corev1.ResourceMemory: resource.MustParse("256Gi"),
				"nvidia.com/gpu":      resource.MustParse("8"),
			},
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("64"),
				corev1.ResourceMemory: resource.MustParse("256Gi"),
				"nvidia.com/gpu":      resource.MustParse("8"),
			},
		},
	}

	topoRack := &kueuev1beta2.Topology{
		ObjectMeta: metav1.ObjectMeta{Name: rawTopology},
		Spec: kueuev1beta2.TopologySpec{
			Levels: []kueuev1beta2.TopologyLevel{{NodeLabel: "kubernetes.io/hostname"}},
		},
	}
	topoUnref := &kueuev1beta2.Topology{
		ObjectMeta: metav1.ObjectMeta{Name: rawUnrefTopology},
		Spec: kueuev1beta2.TopologySpec{
			Levels: []kueuev1beta2.TopologyLevel{{NodeLabel: "kubernetes.io/hostname"}},
		},
	}
	rfGPU := &kueuev1beta2.ResourceFlavor{
		ObjectMeta: metav1.ObjectMeta{Name: rawFlavorGPU, Labels: map[string]string{"owner": rawSensitiveTeam}},
		Spec: kueuev1beta2.ResourceFlavorSpec{
			NodeLabels:   map[string]string{"accelerator": "h100", "cloud.google.com/gke-nodepool": rawNodePool},
			TopologyName: ptr.To(kueuev1beta2.TopologyReference(rawTopology)),
		},
	}
	rfTPU := &kueuev1beta2.ResourceFlavor{
		ObjectMeta: metav1.ObjectMeta{Name: rawFlavorTPU},
		Spec:       kueuev1beta2.ResourceFlavorSpec{NodeLabels: map[string]string{"accelerator": "tpu7x"}},
	}
	cohort := &kueuev1beta2.Cohort{
		ObjectMeta: metav1.ObjectMeta{Name: rawCohort},
		Spec: kueuev1beta2.CohortSpec{
			ParentName: kueuev1beta2.CohortReference(rawParentCohort),
			ResourceGroups: []kueuev1beta2.ResourceGroup{{
				CoveredResources: []corev1.ResourceName{"cpu"},
				Flavors: []kueuev1beta2.FlavorQuotas{{
					Name: kueuev1beta2.ResourceFlavorReference(rawFlavorGPU),
					Resources: []kueuev1beta2.ResourceQuota{{
						Name:         "cpu",
						NominalQuota: resource.MustParse("16"),
					}},
				}},
			}},
		},
	}
	cqAlpha := &kueuev1beta2.ClusterQueue{
		ObjectMeta: metav1.ObjectMeta{Name: rawCQAlpha},
		Spec: kueuev1beta2.ClusterQueueSpec{
			CohortName: kueuev1beta2.CohortReference(rawCohort),
			NamespaceSelector: &metav1.LabelSelector{
				MatchLabels: map[string]string{
					"kubernetes.io/metadata.name":           rawNSAlpha,
					"name":                                  rawNSAlpha,
					"app.kubernetes.io/name":                rawNSAlpha,
					"kustomize.toolkit.fluxcd.io/namespace": rawNSAlpha,
					"team":                                  rawSensitiveTeam,
				},
				MatchExpressions: []metav1.LabelSelectorRequirement{
					{
						Key:      "kubernetes.io/metadata.name",
						Operator: metav1.LabelSelectorOpIn,
						Values:   []string{rawNSAlpha, rawNSBeta, "default"},
					},
					{
						Key:      "kustomize.toolkit.fluxcd.io/namespace",
						Operator: metav1.LabelSelectorOpIn,
						Values:   []string{rawNSAlpha, "default"},
					},
				},
			},
			ResourceGroups: []kueuev1beta2.ResourceGroup{{
				CoveredResources: []corev1.ResourceName{"cpu", "nvidia.com/gpu"},
				Flavors: []kueuev1beta2.FlavorQuotas{{
					Name: kueuev1beta2.ResourceFlavorReference(rawFlavorGPU),
					Resources: []kueuev1beta2.ResourceQuota{
						{Name: "cpu", NominalQuota: resource.MustParse("32")},
						{Name: "nvidia.com/gpu", NominalQuota: resource.MustParse("4")},
					},
				}},
			}},
			AdmissionChecksStrategy: &kueuev1beta2.AdmissionChecksStrategy{
				AdmissionChecks: []kueuev1beta2.AdmissionCheckStrategyRule{{
					Name:      "mk-check",
					OnFlavors: []kueuev1beta2.ResourceFlavorReference{kueuev1beta2.ResourceFlavorReference(rawFlavorGPU)},
				}},
			},
		},
	}
	cqBeta := &kueuev1beta2.ClusterQueue{
		ObjectMeta: metav1.ObjectMeta{Name: rawCQBeta},
		Spec: kueuev1beta2.ClusterQueueSpec{
			CohortName:        kueuev1beta2.CohortReference(rawCohort),
			NamespaceSelector: &metav1.LabelSelector{},
			ResourceGroups: []kueuev1beta2.ResourceGroup{{
				CoveredResources: []corev1.ResourceName{"cpu", "google.com/tpu"},
				Flavors: []kueuev1beta2.FlavorQuotas{{
					Name: kueuev1beta2.ResourceFlavorReference(rawFlavorTPU),
					Resources: []kueuev1beta2.ResourceQuota{
						{Name: "cpu", NominalQuota: resource.MustParse("32")},
						{Name: "google.com/tpu", NominalQuota: resource.MustParse("4")},
					},
				}},
			}},
		},
	}
	lqAlpha := &kueuev1beta2.LocalQueue{
		ObjectMeta: metav1.ObjectMeta{Name: rawLQAlpha, Namespace: rawNSAlpha},
		Spec:       kueuev1beta2.LocalQueueSpec{ClusterQueue: kueuev1beta2.ClusterQueueReference(rawCQAlpha)},
	}
	lqBeta := &kueuev1beta2.LocalQueue{
		ObjectMeta: metav1.ObjectMeta{Name: rawLQBeta, Namespace: rawNSBeta},
		Spec:       kueuev1beta2.LocalQueueSpec{ClusterQueue: kueuev1beta2.ClusterQueueReference(rawCQBeta)},
	}

	jsObj := &jobsetv1alpha2.JobSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:              rawJobSetName,
			Namespace:         rawNSAlpha,
			CreationTimestamp: metav1.NewTime(t0.Add(-5 * time.Second)),
			Labels: map[string]string{
				KueueQueueLabel: rawLQAlpha,
				"team":          rawSensitiveTeam,
			},
			Annotations: map[string]string{
				KueueQueueLabel: rawLQAlpha,
			},
		},
		Spec: jobsetv1alpha2.JobSetSpec{
			Suspend: ptr.To(false),
			SuccessPolicy: &jobsetv1alpha2.SuccessPolicy{
				Operator:             jobsetv1alpha2.OperatorAll,
				TargetReplicatedJobs: []string{rawJobSetRJ, "worker"},
			},
			FailurePolicy: &jobsetv1alpha2.FailurePolicy{
				MaxRestarts: 1,
				Rules: []jobsetv1alpha2.FailurePolicyRule{{
					Name:                 rawFailRule,
					Action:               jobsetv1alpha2.FailJobSet,
					TargetReplicatedJobs: []string{rawJobSetRJ},
				}},
			},
			ReplicatedJobs: []jobsetv1alpha2.ReplicatedJob{{
				Name:     rawJobSetRJ,
				Replicas: 1,
				Template: batchv1.JobTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{
						Labels: map[string]string{KueueQueueLabel: rawLQAlpha},
					},
					Spec: batchv1.JobSpec{
						Template: corev1.PodTemplateSpec{
							ObjectMeta: metav1.ObjectMeta{
								Labels: map[string]string{"app": rawJobSetName, KueueQueueLabel: rawLQAlpha},
							},
							Spec: corev1.PodSpec{
								RestartPolicy: corev1.RestartPolicyNever,
								Affinity: &corev1.Affinity{
									PodAffinity: &corev1.PodAffinity{
										RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{{
											TopologyKey: "kubernetes.io/hostname",
											Namespaces:  []string{rawNSAlpha, "default"},
											NamespaceSelector: &metav1.LabelSelector{
												MatchLabels: map[string]string{"kubernetes.io/metadata.name": rawNSAlpha},
											},
											LabelSelector: &metav1.LabelSelector{
												MatchLabels: map[string]string{KueueQueueLabel: rawLQAlpha},
											},
										}},
									},
								},
								Containers: []corev1.Container{{
									Name:    "trainer-ctr",
									Image:   testSecretImage,
									Command: []string{"python", "-c", testSecretValue},
									Resources: corev1.ResourceRequirements{
										Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")},
									},
								}},
							},
						},
					},
				},
			}},
		},
	}
	jsWl := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              rawJobSetWl,
			Namespace:         rawNSAlpha,
			UID:               "uid-js-wl",
			CreationTimestamp: metav1.NewTime(t0.Add(-5 * time.Second)),
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "jobset.x-k8s.io/v1alpha2",
				Kind:       "JobSet",
				Name:       rawJobSetName,
				Controller: ptr.To(true),
			}},
		},
		Spec: kueuev1beta2.WorkloadSpec{
			QueueName: kueuev1beta2.LocalQueueName(rawLQAlpha),
			PodSets:   []kueuev1beta2.PodSet{{Name: kueuev1beta2.PodSetReference(rawJobSetRJ), Count: 1}},
		},
		Status: kueuev1beta2.WorkloadStatus{
			Admission: &kueuev1beta2.Admission{
				ClusterQueue: kueuev1beta2.ClusterQueueReference(rawCQAlpha),
				PodSetAssignments: []kueuev1beta2.PodSetAssignment{{
					Name:  kueuev1beta2.PodSetReference(rawJobSetRJ),
					Count: ptr.To(int32(1)),
					Flavors: map[corev1.ResourceName]kueuev1beta2.ResourceFlavorReference{
						"cpu":            kueuev1beta2.ResourceFlavorReference(rawFlavorGPU),
						"nvidia.com/gpu": kueuev1beta2.ResourceFlavorReference(rawFlavorGPU),
					},
					TopologyAssignment: &kueuev1beta2.TopologyAssignment{
						Levels: []string{"kubernetes.io/hostname"},
						Slices: []kueuev1beta2.TopologyAssignmentSlice{{
							DomainCount:    1,
							ValuesPerLevel: []kueuev1beta2.TopologyAssignmentSliceLevelValues{{Universal: ptr.To(rawNode0)}},
							PodCounts:      kueuev1beta2.TopologyAssignmentSlicePodCounts{Universal: ptr.To[int32](1)},
						}},
					},
				}},
			},
			UnhealthyNodes: []kueuev1beta2.UnhealthyNode{{Name: rawNode0}},
			Conditions: []metav1.Condition{{
				Type:               kueuev1beta2.WorkloadAdmitted,
				Status:             metav1.ConditionTrue,
				Reason:             "Admitted",
				Message:            "admitted in " + rawCQAlpha,
				LastTransitionTime: metav1.NewTime(t0.Add(-4 * time.Second)),
			}},
		},
	}
	jsPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      rawJobSetPod,
			Namespace: rawNSAlpha,
			Labels: map[string]string{
				"jobset.sigs.k8s.io/jobset-name":        rawJobSetName,
				"jobset.sigs.k8s.io/replicatedjob-name": rawJobSetRJ,
				KueueQueueLabel:                         rawLQAlpha,
			},
			Annotations: map[string]string{
				KueueWorkloadAnnot: rawJobSetWl,
			},
		},
		Spec: corev1.PodSpec{
			NodeName: rawNode0,
			Containers: []corev1.Container{{
				Name:  "trainer-ctr",
				Image: testSecretImage,
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")},
				},
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}

	jobObj := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:              rawJobName,
			Namespace:         rawNSBeta,
			CreationTimestamp: metav1.NewTime(t0.Add(2 * time.Second)),
			Labels: map[string]string{
				"kueue.x-k8s.io/cluster-queue-name": rawCQBeta,
				"kueue.x-k8s.io/local-queue-name":   rawLQBeta,
			},
			Annotations: map[string]string{
				KueueQueueLabel:                     rawLQBeta,
				"kueue.x-k8s.io/cluster-queue-name": rawCQBeta,
			},
		},
		Spec: batchv1.JobSpec{
			Suspend: ptr.To(true),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: rawNSBeta,
					Labels: map[string]string{
						"kueue.x-k8s.io/cluster-queue-name": rawCQBeta,
						"kueue.x-k8s.io/local-queue-name":   rawLQBeta,
						"dedicated":                         rawNSAlpha,
					},
					Annotations: map[string]string{
						"k8s.io/pinned-host": rawNode0,
					},
				},
				Spec: corev1.PodSpec{
					RestartPolicy: corev1.RestartPolicyNever,
					NodeSelector: map[string]string{
						"kubernetes.io/hostname":        rawNode0,
						"cloud.google.com/gke-nodepool": rawNodePool,
						"dedicated-host":                rawNode0,
					},
					Affinity: &corev1.Affinity{
						NodeAffinity: &corev1.NodeAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
								NodeSelectorTerms: []corev1.NodeSelectorTerm{{
									MatchFields: []corev1.NodeSelectorRequirement{{
										Key:      "metadata.name",
										Operator: corev1.NodeSelectorOpIn,
										Values:   []string{rawNode0},
									}},
								}},
							},
						},
					},
					Tolerations: []corev1.Toleration{{
						Key:      "dedicated",
						Operator: corev1.TolerationOpEqual,
						Value:    rawNSAlpha,
						Effect:   corev1.TaintEffectNoSchedule,
					}},
					Containers: []corev1.Container{{
						Name:  "eval",
						Image: testSecretImage,
						Resources: corev1.ResourceRequirements{
							Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")},
						},
					}},
				},
			},
		},
	}
	jobWl := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              rawJobWl,
			Namespace:         rawNSBeta,
			UID:               "uid-job-wl",
			CreationTimestamp: metav1.NewTime(t0.Add(2 * time.Second)),
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1",
				Kind:       "Job",
				Name:       rawJobName,
				Controller: ptr.To(true),
			}},
		},
		Spec: kueuev1beta2.WorkloadSpec{
			QueueName: kueuev1beta2.LocalQueueName(rawLQBeta),
			PodSets:   []kueuev1beta2.PodSet{{Name: "main", Count: 1}},
		},
		Status: kueuev1beta2.WorkloadStatus{
			Admission: &kueuev1beta2.Admission{
				ClusterQueue: kueuev1beta2.ClusterQueueReference(rawCQBeta),
				PodSetAssignments: []kueuev1beta2.PodSetAssignment{{
					Name:  "main",
					Count: ptr.To(int32(1)),
					Flavors: map[corev1.ResourceName]kueuev1beta2.ResourceFlavorReference{
						"cpu": kueuev1beta2.ResourceFlavorReference(rawFlavorTPU),
					},
				}},
			},
			Conditions: []metav1.Condition{
				{
					Type:               kueuev1beta2.WorkloadAdmitted,
					Status:             metav1.ConditionTrue,
					Reason:             "Admitted",
					Message:            "admitted",
					LastTransitionTime: metav1.NewTime(t0.Add(3 * time.Second)),
				},
			},
		},
	}
	jobPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      rawJobPod,
			Namespace: rawNSBeta,
			Labels:    map[string]string{"batch.kubernetes.io/job-name": rawJobName},
			Annotations: map[string]string{
				KueueWorkloadAnnot: rawJobWl,
			},
		},
		Spec: corev1.PodSpec{
			NodeName: rawNode0,
			Containers: []corev1.Container{{
				Name:  "eval",
				Image: testSecretImage,
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")},
				},
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}

	deployObj := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:              rawDeployName,
			Namespace:         rawNSBeta,
			UID:               "uid-deploy",
			CreationTimestamp: metav1.NewTime(t0.Add(-2 * time.Second)),
			Labels:            map[string]string{KueueQueueLabel: rawLQBeta, "app": rawDeployName},
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: ptr.To(int32(1)),
			Selector: &metav1.LabelSelector{
				MatchLabels: map[string]string{"app": rawDeployName, KueueQueueLabel: rawLQBeta},
			},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{"app": rawDeployName, KueueQueueLabel: rawLQBeta},
					Annotations: map[string]string{
						KueueOptimizerDeploymentNameAnnot:            rawDeployName,
						"kueue-optimizer.gke.io/original-owner-name": rawJobName,
					},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{
						Name:    "srv",
						Image:   testSecretImage,
						Command: []string{"serve", testSecretValue},
						Resources: corev1.ResourceRequirements{
							Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")},
						},
					}},
				},
			},
		},
	}
	deployRS := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      rawDeployRS,
			Namespace: rawNSBeta,
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1",
				Kind:       "Deployment",
				Name:       rawDeployName,
				UID:        "uid-deploy",
				Controller: ptr.To(true),
			}},
		},
	}
	deployPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      rawDeployPod,
			Namespace: rawNSBeta,
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1",
				Kind:       "ReplicaSet",
				Name:       rawDeployRS,
				Controller: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{
			NodeName: rawNode0,
			Containers: []corev1.Container{{
				Name:  "srv",
				Image: testSecretImage,
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")},
				},
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	deployWl := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              rawDeployWl,
			Namespace:         rawNSBeta,
			UID:               "uid-deploy-wl",
			CreationTimestamp: metav1.NewTime(t0.Add(-2 * time.Second)),
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "v1",
				Kind:       "Pod",
				Name:       rawDeployPod,
			}},
		},
		Spec: kueuev1beta2.WorkloadSpec{
			QueueName: kueuev1beta2.LocalQueueName(rawLQBeta),
			PodSets:   []kueuev1beta2.PodSet{{Name: "main", Count: 1}},
		},
		Status: kueuev1beta2.WorkloadStatus{
			Admission: &kueuev1beta2.Admission{
				ClusterQueue: kueuev1beta2.ClusterQueueReference(rawCQBeta),
				PodSetAssignments: []kueuev1beta2.PodSetAssignment{{
					Name:  "main",
					Count: ptr.To(int32(1)),
					Flavors: map[corev1.ResourceName]kueuev1beta2.ResourceFlavorReference{
						"cpu": kueuev1beta2.ResourceFlavorReference(rawFlavorTPU),
					},
				}},
			},
			Conditions: []metav1.Condition{{
				Type:               kueuev1beta2.WorkloadAdmitted,
				Status:             metav1.ConditionTrue,
				Reason:             "Admitted",
				LastTransitionTime: metav1.NewTime(t0.Add(-1 * time.Second)),
			}},
		},
	}

	infraBgPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: rawSysInfraPod, Namespace: "infra-pods"},
		Spec: corev1.PodSpec{
			NodeName:   rawNode0,
			Containers: []corev1.Container{{Name: "pause", Image: DefaultPauseImage}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	kubeSysPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: rawKubeSysPod, Namespace: "kube-system"},
		Spec: corev1.PodSpec{
			NodeName:   rawNode0,
			Containers: []corev1.Container{{Name: "coredns", Image: testSecretImage}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}

	kubeClient := kubefake.NewSimpleClientset(
		nsAlpha, nsBeta, nsInfra, nsDefault, nsKubeSys,
		node0, deployObj, deployRS, deployPod, jsPod, jobObj, jobPod, infraBgPod, kubeSysPod,
	)
	kueueClient := kueuefake.NewSimpleClientset(rfGPU, rfTPU, topoRack, topoUnref, cohort, cqAlpha, cqBeta, lqAlpha, lqBeta, jsWl, jobWl, deployWl)
	jobsetClient := jobsetfake.NewSimpleClientset(jsObj)

	infraLog, err := NewJSONEventLog(filepath.Join(tmpDir, "infra.json"))
	if err != nil {
		t.Fatalf("NewJSONEventLog infra: %v", err)
	}
	wfLog, err := NewJSONEventLog(filepath.Join(tmpDir, "workflows.json"))
	if err != nil {
		t.Fatalf("NewJSONEventLog workflows: %v", err)
	}
	execLog, err := NewJSONEventLog(filepath.Join(tmpDir, "execution-time.json"))
	if err != nil {
		t.Fatalf("NewJSONEventLog exec: %v", err)
	}

	saltSum := sha256.Sum256([]byte(rawSharedSaltSeed))
	cfg := Config{
		Interval:           40 * time.Millisecond,
		HashNames:          true,
		FullAnonymization:  true,
		DictionaryFile:     dictPath,
		ReadyFile:          readyPath,
		HashSalt:           saltSum[:],
		InfraFile:          filepath.Join(tmpDir, "infra.json"),
		WorkflowsFile:      filepath.Join(tmpDir, "workflows.json"),
		ExecutionTimeFile:  filepath.Join(tmpDir, "execution-time.json"),
		DisableKueueConfig: true,
	}
	scraper := NewScraper(cfg, kubeClient, kueueClient, jobsetClient, nil, infraLog, wfLog, execLog)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- scraper.Run(ctx) }()

	deadline := time.Now().Add(5 * time.Second)
	readySeen := false
	for time.Now().Before(deadline) {
		if _, err := os.Stat(readyPath); err == nil && scraper.infraLog.Count() >= 10 && scraper.workflowsLog.Count() >= 3 && scraper.execTimeLog.Count() >= 3 {
			readySeen = true
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !readySeen {
		t.Fatalf("timed out waiting for t0 readiness marker and initial logs")
	}
	t0DictBytes, err := os.ReadFile(dictPath)
	if err != nil || !strings.Contains(string(t0DictBytes), rawNSAlpha) {
		t.Fatalf("expected t0 dictionary on disk right after ready marker, err=%v content=%q", err, string(t0DictBytes))
	}

	finishedJobWl := jobWl.DeepCopy()
	finishedJobWl.Status.Conditions = append(finishedJobWl.Status.Conditions, metav1.Condition{
		Type:               kueuev1beta2.WorkloadFinished,
		Status:             metav1.ConditionTrue,
		Reason:             "Succeeded",
		Message:            "job " + rawJobName + " finished",
		LastTransitionTime: metav1.NewTime(t0.Add(11 * time.Second)),
	})
	if _, err := kueueClient.KueueV1beta2().Workloads(rawNSBeta).UpdateStatus(ctx, finishedJobWl, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("UpdateStatus finished jobWl: %v", err)
	}
	deadlineFull := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadlineFull) {
		if scraper.execTimeLog.Count() >= 4 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Emit workflow Update & Deleted events for jobObj (verifying Namespace/LocalQueueName anonymization on Update/Delete).
	updJob := jobObj.DeepCopy()
	updJob.ResourceVersion = "10"
	updJob.Spec.Parallelism = ptr.To(int32(2))
	if _, err := kubeClient.BatchV1().Jobs(rawNSBeta).Update(ctx, updJob, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("Update jobObj: %v", err)
	}

	// Create new post-t0 infra + workflow objects and assert mid-run dictionary append BEFORE shutdown.
	postNS := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: rawPostNS}}
	postCQ := &kueuev1beta2.ClusterQueue{ObjectMeta: metav1.ObjectMeta{Name: rawPostCQ}}
	postLQ := &kueuev1beta2.LocalQueue{
		ObjectMeta: metav1.ObjectMeta{Name: rawPostLQ, Namespace: rawPostNS},
		Spec:       kueuev1beta2.LocalQueueSpec{ClusterQueue: kueuev1beta2.ClusterQueueReference(rawPostCQ)},
	}
	postJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:              rawPostJob,
			Namespace:         rawPostNS,
			CreationTimestamp: metav1.NewTime(t0.Add(15 * time.Second)),
			Labels:            map[string]string{KueueQueueLabel: rawPostLQ, "dedicated": rawPostNS},
		},
		Spec: jobObj.Spec,
	}
	if _, err := kubeClient.CoreV1().Namespaces().Create(ctx, postNS, metav1.CreateOptions{}); err != nil {
		t.Fatalf("Create postNS: %v", err)
	}
	if _, err := kueueClient.KueueV1beta2().ClusterQueues().Create(ctx, postCQ, metav1.CreateOptions{}); err != nil {
		t.Fatalf("Create postCQ: %v", err)
	}
	if _, err := kueueClient.KueueV1beta2().LocalQueues(rawPostNS).Create(ctx, postLQ, metav1.CreateOptions{}); err != nil {
		t.Fatalf("Create postLQ: %v", err)
	}
	if _, err := kubeClient.BatchV1().Jobs(rawPostNS).Create(ctx, postJob, metav1.CreateOptions{}); err != nil {
		t.Fatalf("Create postJob: %v", err)
	}

	midRunUpdated := false
	deadlinePost := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadlinePost) {
		curDict, _ := os.ReadFile(dictPath)
		s := string(curDict)
		if scraper.workflowsLog.Count() >= 5 &&
			strings.Contains(s, rawPostNS) &&
			strings.Contains(s, rawPostCQ) &&
			strings.Contains(s, rawPostLQ) &&
			strings.Contains(s, rawPostJob) {
			midRunUpdated = true
			if !strings.HasPrefix(s, string(t0DictBytes)) {
				t.Errorf("expected post-t0 dictionary update to preserve t0 prefix cleanly")
			}
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !midRunUpdated {
		curDict, _ := os.ReadFile(dictPath)
		t.Fatalf("dictionary file was not updated mid-run after t0 objects arrived; dict=%q", string(curDict))
	}

	if err := kubeClient.BatchV1().Jobs(rawNSBeta).Delete(ctx, rawJobName, metav1.DeleteOptions{}); err != nil {
		t.Fatalf("Delete jobObj: %v", err)
	}
	deadlineDel := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadlineDel) {
		if scraper.workflowsLog.Count() >= 6 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	cancel()
	if err := <-done; err != nil {
		t.Fatalf("scraper.Run returned error: %v", err)
	}
	if err := errors.Join(infraLog.Close(), wfLog.Close(), execLog.Close()); err != nil {
		t.Fatalf("closing event logs: %v", err)
	}

	rawInfra, _ := os.ReadFile(cfg.InfraFile)
	rawWf, _ := os.ReadFile(cfg.WorkflowsFile)
	rawExec, _ := os.ReadFile(cfg.ExecutionTimeFile)
	rawDict, err := os.ReadFile(dictPath)
	if err != nil {
		t.Fatalf("read dictionary file: %v", err)
	}

	// Verify 0600 permissions on dictionary file.
	dictInfo, err := os.Stat(dictPath)
	if err != nil {
		t.Fatalf("stat dictionary file: %v", err)
	}
	if dictInfo.Mode().Perm() != 0o600 {
		t.Errorf("expected dictionary permissions 0600, got %o", dictInfo.Mode().Perm())
	}

	// 1. Assert zero plaintext leakage across all 3 NDJSON logs (every testSecret* & raw infra identifier).
	secretTokens := []string{
		rawNSAlpha, rawNSBeta, rawPostNS, rawCQAlpha, rawCQBeta, rawPostCQ, rawCohort, rawParentCohort,
		rawLQAlpha, rawLQBeta, rawPostLQ, rawFlavorGPU, rawFlavorTPU, rawTopology, rawUnrefTopology,
		rawNode0, rawNodePool, rawReservation,
		rawJobSetName, rawJobSetRJ, rawFailRule, rawJobSetWl, rawJobSetPod,
		rawJobName, rawJobWl, rawJobPod, rawPostJob, rawDeployName, rawDeployRS, rawDeployWl, rawDeployPod,
		rawSysInfraPod, rawKubeSysPod, rawSensitiveTeam, testSecretValue, testSecretImage,
		"internal-prod-cluster",
	}
	for fname, content := range map[string]string{
		"infra.json":          string(rawInfra),
		"workflows.json":      string(rawWf),
		"execution-time.json": string(rawExec),
	} {
		for _, tok := range secretTokens {
			if strings.Contains(content, tok) {
				t.Errorf("%s leaked plaintext token %q\n%s", fname, tok, content)
			}
		}
	}

	// 2. Assert dictionary format and completeness for deanonymization.
	if strings.Contains(string(rawDict), "deployment-template:") {
		t.Errorf("dictionary file polluted with internal deployment-template digest key:\n%s", string(rawDict))
	}
	anonToOrig := make(map[string]string)
	origToAnon := make(map[string]string)
	for _, line := range strings.Split(strings.TrimSuffix(string(rawDict), "\n"), "\n") {
		fields := strings.SplitN(line, " ", 2)
		if len(fields) != 2 || fields[0] == "" || fields[1] == "" {
			t.Fatalf("invalid dictionary line %q", line)
		}
		anonToOrig[fields[0]] = fields[1]
		origToAnon[fields[1]] = fields[0]
	}
	mustMapped := []string{
		rawNSAlpha, rawNSBeta, rawCQAlpha, rawCQBeta, rawCohort, rawParentCohort,
		rawLQAlpha, rawLQBeta, rawPostLQ, rawFlavorGPU, rawFlavorTPU, rawTopology, rawUnrefTopology,
		rawNode0, rawNodePool, rawReservation,
		rawJobSetName, rawJobSetRJ, rawFailRule, rawJobSetWl, rawJobSetPod,
		rawJobName, rawJobWl, rawJobPod, rawPostJob, rawDeployName, rawDeployWl, rawDeployPod,
		rawSysInfraPod, rawSensitiveTeam,
		rawNSAlpha, rawNSBeta, rawPostNS, rawCQAlpha, rawCQBeta, rawPostCQ,
	}
	for _, orig := range mustMapped {
		anon, ok := origToAnon[orig]
		if !ok || anon == "" || anon == orig {
			t.Errorf("dictionary missing mapping for %q (got %q)", orig, anon)
			continue
		}
		if len(validation.IsDNS1123Label(anon)) > 0 && !strings.HasPrefix(anon, "h_") && !strings.HasPrefix(anon, "r-") {
			t.Errorf("anonymized name %q for %q is not a valid DNS label", anon, orig)
		}
	}
	// Verify NO <original> token from the dictionary appears anywhere in the 3 trace JSON files.
	for _, orig := range func() []string {
		vals := make([]string, 0, len(origToAnon))
		for k := range origToAnon {
			vals = append(vals, k)
		}
		return vals
	}() {
		for fname, content := range map[string]string{
			"infra.json":          string(rawInfra),
			"workflows.json":      string(rawWf),
			"execution-time.json": string(rawExec),
		} {
			if strings.Contains(content, orig) {
				t.Errorf("%s contains plaintext dictionary original %q", fname, orig)
			}
		}
	}
	for _, preserved := range []string{"default", "infra-pods", "kube-system", "worker", "main"} {
		if _, leaked := origToAnon[preserved]; leaked {
			t.Errorf("preserved token %q should NOT appear anonymized in dictionary", preserved)
		}
	}
	if _, mapped := origToAnon[rawKubeSysPod]; mapped {
		t.Errorf("out-of-scope pod %q should NOT appear in dictionary", rawKubeSysPod)
	}

	// 3. Assert cross-file referential integrity across infra.json, workflows.json, execution-time.json.
	infraEvs := readJSONLines[map[string]any](t, rawInfra)
	seenNS := make(map[string]map[string]any)
	seenCQ := make(map[string]map[string]any)
	seenLQ := make(map[string]map[string]any)
	seenRF := make(map[string]map[string]any)
	seenTopologies := make(map[string]map[string]any)
	seenCohort := make(map[string]map[string]any)
	seenNodes := make(map[string]map[string]any)
	seenPods := make(map[string]map[string]any)
	for _, ev := range infraEvs {
		pl := ev["payload"].(map[string]any)
		kind, _ := pl["kind"].(string)
		switch kind {
		case "Node":
			meta := pl["metadata"].(map[string]any)
			seenNodes[meta["name"].(string)] = pl
		case "Namespace":
			meta := pl["metadata"].(map[string]any)
			seenNS[meta["name"].(string)] = pl
		case "ClusterQueue":
			meta := pl["metadata"].(map[string]any)
			seenCQ[meta["name"].(string)] = pl
		case "LocalQueue":
			meta := pl["metadata"].(map[string]any)
			seenLQ[meta["namespace"].(string)+"/"+meta["name"].(string)] = pl
		case "ResourceFlavor":
			meta := pl["metadata"].(map[string]any)
			seenRF[meta["name"].(string)] = pl
		case "Topology":
			meta := pl["metadata"].(map[string]any)
			seenTopologies[meta["name"].(string)] = pl
		case "Cohort":
			meta := pl["metadata"].(map[string]any)
			seenCohort[meta["name"].(string)] = pl
		case "Pod":
			if ev["eventType"] == string(EventNew) {
				seenPods[pl["name"].(string)] = pl
			}
		}
	}

	// Tenant namespaces anonymized; in-scope preserved system namespaces kept; out-of-scope kube-system omitted.
	for _, sysNS := range []string{"default", "infra-pods"} {
		if seenNS[sysNS] == nil {
			t.Errorf("expected preserved system Namespace %q in infra.json", sysNS)
		}
	}
	if seenNS["kube-system"] != nil {
		t.Errorf("expected out-of-scope Namespace \"kube-system\" to be omitted from infra.json, got %+v", seenNS["kube-system"])
	}
	anonNSAlpha := origToAnon[rawNSAlpha]
	anonNSBeta := origToAnon[rawNSBeta]
	nsAlphaLabels := (seenNS[anonNSAlpha]["metadata"].(map[string]any))["labels"].(map[string]any)
	for _, k := range []string{"kubernetes.io/metadata.name", "name", "app.kubernetes.io/name", "kustomize.toolkit.fluxcd.io/namespace"} {
		if nsAlphaLabels[k] != anonNSAlpha {
			t.Errorf("Namespace label %s = %v, want %q", k, nsAlphaLabels[k], anonNSAlpha)
		}
	}
	if nsAlphaLabels["team"] != origToAnon[rawSensitiveTeam] {
		t.Errorf("Namespace label team = %v, want %q", nsAlphaLabels["team"], origToAnon[rawSensitiveTeam])
	}

	// Node name, hostname/nodepool/reservation labels, and dedicated label/taint matching protected NS name are hashed identically.
	anonNode0 := origToAnon[rawNode0]
	anonNodePool := origToAnon[rawNodePool]
	anonReservation := origToAnon[rawReservation]
	gotNode := seenNodes[anonNode0]
	if gotNode == nil {
		t.Fatalf("missing anonymized Node %q in infra.json", anonNode0)
	}
	nodeLabels := (gotNode["metadata"].(map[string]any))["labels"].(map[string]any)
	if nodeLabels["kubernetes.io/hostname"] != anonNode0 {
		t.Errorf("Node label kubernetes.io/hostname = %v, want %q", nodeLabels["kubernetes.io/hostname"], anonNode0)
	}
	if nodeLabels["cloud.google.com/gke-nodepool"] != anonNodePool {
		t.Errorf("Node label cloud.google.com/gke-nodepool = %v, want %q", nodeLabels["cloud.google.com/gke-nodepool"], anonNodePool)
	}
	if nodeLabels["cloud.google.com/reservation-name"] != anonReservation {
		t.Errorf("Node label cloud.google.com/reservation-name = %v, want %q", nodeLabels["cloud.google.com/reservation-name"], anonReservation)
	}
	if nodeLabels["topology.kubernetes.io/zone"] != "us-central1-a" {
		t.Errorf("Node label topology.kubernetes.io/zone = %v, want \"us-central1-a\"", nodeLabels["topology.kubernetes.io/zone"])
	}
	if nodeLabels["dedicated"] != anonNSAlpha {
		t.Errorf("Node label dedicated = %v, want %q", nodeLabels["dedicated"], anonNSAlpha)
	}
	if nodeLabels["dedicated-host"] != anonNode0 {
		t.Errorf("Node label dedicated-host = %v, want %q", nodeLabels["dedicated-host"], anonNode0)
	}
	anonUnrefTopology := origToAnon[rawUnrefTopology]
	if nodeLabels["topo-hint"] != anonUnrefTopology {
		t.Errorf("Node label topo-hint = %v, want %q (Phase A Topology pre-registration)", nodeLabels["topo-hint"], anonUnrefTopology)
	}
	nodeTaintVal := (((gotNode["spec"].(map[string]any))["taints"].([]any))[0].(map[string]any))["value"]
	if nodeTaintVal != anonNSAlpha {
		t.Errorf("Node taint dedicated value = %v, want %q", nodeTaintVal, anonNSAlpha)
	}

	// ResourceFlavors, Topologies, Cohort, ClusterQueues, and LocalQueues cross-reference identically.
	anonRFGPU := origToAnon[rawFlavorGPU]
	anonRFTPU := origToAnon[rawFlavorTPU]
	anonTopology := origToAnon[rawTopology]
	if seenRF[anonRFGPU] == nil || seenRF[anonRFTPU] == nil {
		t.Fatalf("missing anonymized ResourceFlavors in infra.json: seen=%v", seenRF)
	}
	if seenTopologies[anonTopology] == nil || seenTopologies[anonUnrefTopology] == nil {
		t.Fatalf("missing anonymized Topologies (%q, %q) in infra.json: seen=%v", anonTopology, anonUnrefTopology, seenTopologies)
	}
	rfGPUSpec := seenRF[anonRFGPU]["spec"].(map[string]any)
	if rfGPUSpec["topologyName"] != anonTopology {
		t.Errorf("ResourceFlavor topologyName = %v, want %q", rfGPUSpec["topologyName"], anonTopology)
	}
	if rfGPUNodeLbls := rfGPUSpec["nodeLabels"].(map[string]any); rfGPUNodeLbls["cloud.google.com/gke-nodepool"] != anonNodePool {
		t.Errorf("ResourceFlavor nodeLabels[gke-nodepool] = %v, want %q", rfGPUNodeLbls["cloud.google.com/gke-nodepool"], anonNodePool)
	}
	anonCohort := origToAnon[rawCohort]
	cohortDoc := seenCohort[anonCohort]
	if cohortDoc == nil {
		t.Fatalf("missing anonymized Cohort %q", anonCohort)
	}
	cohortSpec := cohortDoc["spec"].(map[string]any)
	if cohortSpec["parentName"] != origToAnon[rawParentCohort] {
		t.Errorf("Cohort parentName = %v, want %q", cohortSpec["parentName"], origToAnon[rawParentCohort])
	}
	anonCQAlpha := origToAnon[rawCQAlpha]
	cqAlphaSpec := seenCQ[anonCQAlpha]["spec"].(map[string]any)
	if cqAlphaSpec["cohortName"] != anonCohort {
		t.Errorf("ClusterQueue cohortName = %v, want %q", cqAlphaSpec["cohortName"], anonCohort)
	}
	nsSel := cqAlphaSpec["namespaceSelector"].(map[string]any)
	ml := nsSel["matchLabels"].(map[string]any)
	for _, k := range []string{"kubernetes.io/metadata.name", "name", "app.kubernetes.io/name", "kustomize.toolkit.fluxcd.io/namespace"} {
		if ml[k] != anonNSAlpha {
			t.Errorf("ClusterQueue namespaceSelector matchLabels[%s] = %v, want %q", k, ml[k], anonNSAlpha)
		}
	}
	if ml["team"] != origToAnon[rawSensitiveTeam] {
		t.Errorf("ClusterQueue namespaceSelector matchLabels[team] = %v, want %q", ml["team"], origToAnon[rawSensitiveTeam])
	}
	exprs := nsSel["matchExpressions"].([]any)
	me0 := exprs[0].(map[string]any)["values"].([]any)
	if me0[0] != anonNSAlpha || me0[1] != anonNSBeta || me0[2] != "default" {
		t.Errorf("ClusterQueue namespaceSelector matchExpressions[0] values = %v", me0)
	}
	me1 := exprs[1].(map[string]any)["values"].([]any)
	if me1[0] != anonNSAlpha || me1[1] != "default" {
		t.Errorf("ClusterQueue namespaceSelector matchExpressions[1] values = %v", me1)
	}
	cqFlavors := (((cqAlphaSpec["resourceGroups"].([]any)[0].(map[string]any))["flavors"].([]any))[0].(map[string]any))["name"]
	if cqFlavors != anonRFGPU {
		t.Errorf("ClusterQueue ResourceGroup flavor = %v, want %q", cqFlavors, anonRFGPU)
	}
	acOnFlavors := (((cqAlphaSpec["admissionChecksStrategy"].(map[string]any))["admissionChecks"].([]any)[0].(map[string]any))["onFlavors"].([]any))[0]
	if acOnFlavors != anonRFGPU {
		t.Errorf("ClusterQueue AdmissionChecksStrategy onFlavors[0] = %v, want %q", acOnFlavors, anonRFGPU)
	}

	anonCQBeta := origToAnon[rawCQBeta]
	anonLQAlpha := origToAnon[rawLQAlpha]
	anonLQBeta := origToAnon[rawLQBeta]
	lqAlphaDoc := seenLQ[anonNSAlpha+"/"+anonLQAlpha]
	if lqAlphaDoc == nil || (lqAlphaDoc["spec"].(map[string]any))["clusterQueue"] != anonCQAlpha {
		t.Errorf("LocalQueue lqAlpha cross-reference mismatch: %+v", lqAlphaDoc)
	}
	anonPostCQ := origToAnon[rawPostCQ]
	anonPostNS := origToAnon[rawPostNS]
	anonPostLQ := origToAnon[rawPostLQ]
	if seenCQ[anonPostCQ] == nil || seenLQ[anonPostNS+"/"+anonPostLQ] == nil {
		t.Errorf("missing post-t0 anonymized CQ/LQ in infra.json: seenCQ=%v seenLQ=%v", seenCQ[anonPostCQ] != nil, seenLQ[anonPostNS+"/"+anonPostLQ] != nil)
	}

	// Pods in infra.json: tenant pods in anonymized namespaces; infra-pods & kube-system preserved; placements anonymized.
	if p := seenPods[origToAnon[rawJobSetPod]]; p == nil || p["namespace"] != anonNSAlpha || p["workloadName"] != origToAnon[rawJobSetWl] || p["placement"] != anonNode0 {
		t.Errorf("JobSet pod payload mismatch: %+v", p)
	}
	if p := seenPods[origToAnon[rawSysInfraPod]]; p == nil || p["namespace"] != "infra-pods" || p["placement"] != anonNode0 {
		t.Errorf("infra-pods pod namespace/placement mismatch: %+v", p)
	}
	if p := seenPods["unmanaged-pods-"+anonNode0]; p == nil || p["namespace"] != "infra-pods" || p["placement"] != anonNode0 || p["aggregatedPodCount"] != float64(1) {
		t.Errorf("kube-system aggregate pod payload mismatch: %+v", p)
	}
	if origToAnon[rawKubeSysPod] != "" && seenPods[origToAnon[rawKubeSysPod]] != nil {
		t.Errorf("expected kube-system pod NOT to appear per-pod: %+v", seenPods[origToAnon[rawKubeSysPod]])
	}

	// Workflows in workflows.json reference anonymized queues, namespaces, selectors, templates, Update & Deleted events.
	wfEvs := readJSONLines[map[string]any](t, rawWf)
	wfByKey := make(map[string]map[string]any)
	var sawJobUpdate, sawJobDeleted, sawPostJobNew bool
	for _, ev := range wfEvs {
		pl := ev["payload"].(map[string]any)
		evType, _ := ev["eventType"].(string)
		wfByKey[evType+"/"+pl["objectKind"].(string)+"/"+pl["name"].(string)] = pl
		if pl["objectKind"] == "Job" && pl["name"] == origToAnon[rawJobName] {
			switch evType {
			case string(EventUpdate):
				sawJobUpdate = true
				if pl["namespace"] != anonNSBeta || pl["localQueueName"] != anonLQBeta {
					t.Errorf("Job Update event leaked raw namespace/lq: %+v", pl)
				}
			case string(EventDeleted):
				sawJobDeleted = true
				if pl["namespace"] != anonNSBeta || pl["localQueueName"] != anonLQBeta {
					t.Errorf("Job Deleted event leaked raw namespace/lq: %+v", pl)
				}
			}
		}
		if pl["objectKind"] == "Job" && pl["name"] == origToAnon[rawPostJob] && evType == string(EventNew) {
			sawPostJobNew = true
			if pl["namespace"] != anonPostNS || pl["localQueueName"] != anonPostLQ {
				t.Errorf("Post-t0 Job New event mismatch: %+v", pl)
			}
		}
	}
	if !sawJobUpdate || !sawJobDeleted || !sawPostJobNew {
		t.Fatalf("missing workflow lifecycle events: sawJobUpdate=%v sawJobDeleted=%v sawPostJobNew=%v", sawJobUpdate, sawJobDeleted, sawPostJobNew)
	}
	gotJS := wfByKey[string(EventNew)+"/JobSet/"+origToAnon[rawJobSetName]]
	if gotJS["namespace"] != anonNSAlpha || gotJS["localQueueName"] != anonLQAlpha || gotJS["name"] != origToAnon[rawJobSetName] {
		t.Errorf("JobSet WorkflowPayload mismatch: %+v", gotJS)
	}
	jsRawObj := gotJS["object"].(map[string]any)
	jsMeta := jsRawObj["metadata"].(map[string]any)
	if jsMeta["namespace"] != anonNSAlpha {
		t.Errorf("JobSet object.metadata.namespace = %v, want %q", jsMeta["namespace"], anonNSAlpha)
	}
	if jsLbl := jsMeta["labels"].(map[string]any); jsLbl[KueueQueueLabel] != anonLQAlpha {
		t.Errorf("JobSet queue label = %v, want %q", jsLbl[KueueQueueLabel], anonLQAlpha)
	}
	if jsAnn := jsMeta["annotations"].(map[string]any); jsAnn[KueueQueueLabel] != anonLQAlpha {
		t.Errorf("JobSet queue annotation = %v, want %q", jsAnn[KueueQueueLabel], anonLQAlpha)
	}
	jsSpecMap := jsRawObj["spec"].(map[string]any)
	failRule := (((jsSpecMap["failurePolicy"].(map[string]any))["rules"].([]any))[0]).(map[string]any)
	if failRule["name"] != origToAnon[rawFailRule] {
		t.Errorf("JobSet failurePolicy rule name = %v, want %q", failRule["name"], origToAnon[rawFailRule])
	}
	rj0 := (jsSpecMap["replicatedJobs"].([]any))[0].(map[string]any)
	if rj0["name"] != origToAnon[rawJobSetRJ] {
		t.Errorf("JobSet replicatedJob name = %v, want %q", rj0["name"], origToAnon[rawJobSetRJ])
	}
	podTerm := (((((((rj0["template"].(map[string]any))["spec"].(map[string]any))["template"].(map[string]any))["spec"].(map[string]any))["affinity"].(map[string]any))["podAffinity"].(map[string]any))["requiredDuringSchedulingIgnoredDuringExecution"].([]any))[0].(map[string]any)
	termNS := podTerm["namespaces"].([]any)
	if termNS[0] != anonNSAlpha || termNS[1] != "default" {
		t.Errorf("PodAffinityTerm.Namespaces = %v, want [%q, \"default\"]", termNS, anonNSAlpha)
	}
	termNSSel := (podTerm["namespaceSelector"].(map[string]any))["matchLabels"].(map[string]any)
	if termNSSel["kubernetes.io/metadata.name"] != anonNSAlpha {
		t.Errorf("PodAffinityTerm.NamespaceSelector = %v, want %q", termNSSel, anonNSAlpha)
	}
	termLblSel := (podTerm["labelSelector"].(map[string]any))["matchLabels"].(map[string]any)
	if termLblSel[KueueQueueLabel] != anonLQAlpha {
		t.Errorf("PodAffinityTerm.LabelSelector = %v, want %q", termLblSel, anonLQAlpha)
	}

	gotJobNew := wfByKey[string(EventNew)+"/Job/"+origToAnon[rawJobName]]
	jobTopMeta := (gotJobNew["object"].(map[string]any))["metadata"].(map[string]any)
	jobTopLbls := jobTopMeta["labels"].(map[string]any)
	jobTopAnns := jobTopMeta["annotations"].(map[string]any)
	if jobTopLbls["kueue.x-k8s.io/cluster-queue-name"] != anonCQBeta ||
		jobTopLbls["kueue.x-k8s.io/local-queue-name"] != anonLQBeta ||
		jobTopAnns["kueue.x-k8s.io/cluster-queue-name"] != anonCQBeta {
		t.Errorf("Job top-level queue labels/annotations mismatch: lbls=%+v anns=%+v", jobTopLbls, jobTopAnns)
	}
	jobTpl := ((gotJobNew["object"].(map[string]any))["spec"].(map[string]any))["template"].(map[string]any)
	jobTplMeta := jobTpl["metadata"].(map[string]any)
	if jobTplMeta["namespace"] != anonNSBeta {
		t.Errorf("Job PodTemplate metadata.namespace = %v, want %q", jobTplMeta["namespace"], anonNSBeta)
	}
	jobTplLbls := jobTplMeta["labels"].(map[string]any)
	if jobTplLbls["dedicated"] != anonNSAlpha {
		t.Errorf("Job PodTemplate labels mismatch: %+v", jobTplLbls)
	}
	jobTplAnns := jobTplMeta["annotations"].(map[string]any)
	if jobTplAnns["k8s.io/pinned-host"] != anonNode0 {
		t.Errorf("Job PodTemplate annotation k8s.io/pinned-host = %v, want %q", jobTplAnns["k8s.io/pinned-host"], anonNode0)
	}
	jobTplSpec := jobTpl["spec"].(map[string]any)
	jobTplNodeSel := jobTplSpec["nodeSelector"].(map[string]any)
	if jobTplNodeSel["kubernetes.io/hostname"] != anonNode0 ||
		jobTplNodeSel["cloud.google.com/gke-nodepool"] != anonNodePool ||
		jobTplNodeSel["dedicated-host"] != anonNode0 {
		t.Errorf("Job PodTemplate nodeSelector mismatch: %+v", jobTplNodeSel)
	}
	jobMatchFields := ((((((jobTplSpec["affinity"].(map[string]any))["nodeAffinity"].(map[string]any))["requiredDuringSchedulingIgnoredDuringExecution"].(map[string]any))["nodeSelectorTerms"].([]any))[0].(map[string]any))["matchFields"].([]any))[0].(map[string]any)
	if vals := jobMatchFields["values"].([]any); len(vals) != 1 || vals[0] != anonNode0 {
		t.Errorf("Job PodTemplate nodeAffinity matchFields = %v, want [%q]", vals, anonNode0)
	}
	jobTplTol := ((jobTplSpec["tolerations"].([]any))[0]).(map[string]any)
	if jobTplTol["value"] != anonNSAlpha {
		t.Errorf("Job PodTemplate toleration dedicated value = %v, want %q", jobTplTol["value"], anonNSAlpha)
	}

	gotDep := wfByKey[string(EventNew)+"/Deployment/"+origToAnon[rawDeployName]]
	depObjMap := gotDep["object"].(map[string]any)
	depSel := (((depObjMap["spec"].(map[string]any))["selector"].(map[string]any))["matchLabels"].(map[string]any))
	if depSel[KueueQueueLabel] != anonLQBeta || depSel["app"] != origToAnon[rawDeployName] {
		t.Errorf("Deployment selector mismatch: %v", depSel)
	}
	depTplAnn := (((depObjMap["spec"].(map[string]any))["template"].(map[string]any))["metadata"].(map[string]any))["annotations"].(map[string]any)
	if depTplAnn[KueueOptimizerDeploymentNameAnnot] != origToAnon[rawDeployName] {
		t.Errorf("Deployment template annotation %s = %v, want %q", KueueOptimizerDeploymentNameAnnot, depTplAnn[KueueOptimizerDeploymentNameAnnot], origToAnon[rawDeployName])
	}
	if _, leaked := depTplAnn["kueue-optimizer.gke.io/original-owner-name"]; leaked {
		t.Errorf("Deployment template leaked original-owner-name annotation: %v", depTplAnn)
	}

	// ExecutionTimeEvents reference anonymized namespaces, localQueues, clusterQueues, and flavors.
	execEvs := readJSONLines[ExecutionTimeEvent](t, rawExec)
	var sawJSExec, sawJobFullExec bool
	for _, ev := range execEvs {
		switch ev.Payload.WorkloadName {
		case origToAnon[rawJobSetWl]:
			sawJSExec = true
			if ev.Payload.Namespace != anonNSAlpha ||
				ev.Payload.LocalQueueName != anonLQAlpha ||
				ev.Payload.ClusterQueueName != anonCQAlpha ||
				ev.Payload.PodSetAssignments[0].Flavors["nvidia.com/gpu"] != kueuev1beta2.ResourceFlavorReference(anonRFGPU) {
				t.Errorf("JobSet ExecutionTimePayload mismatch: %+v", ev.Payload)
			}
			if !slices.Equal(ev.Payload.UnhealthyNodes, []string{anonNode0}) {
				t.Errorf("JobSet ExecutionTimePayload.UnhealthyNodes = %v, want [%q]", ev.Payload.UnhealthyNodes, anonNode0)
			}
			if ta := ev.Payload.PodSetAssignments[0].TopologyAssignment; ta == nil ||
				len(ta.Slices) == 0 ||
				ta.Slices[0].ValuesPerLevel[0].Universal == nil ||
				*ta.Slices[0].ValuesPerLevel[0].Universal != anonNode0 {
				t.Errorf("JobSet ExecutionTimePayload TopologyAssignment hostname mismatch: %+v", ta)
			}
		case origToAnon[rawJobWl]:
			if ev.EventType == ExecutionEventFull {
				sawJobFullExec = true
			}
			if ev.Payload.Namespace != anonNSBeta ||
				ev.Payload.LocalQueueName != anonLQBeta ||
				ev.Payload.ClusterQueueName != anonCQBeta ||
				ev.Payload.PodSetAssignments[0].Flavors["cpu"] != kueuev1beta2.ResourceFlavorReference(anonRFTPU) {
				t.Errorf("Job ExecutionTimePayload mismatch: %+v", ev.Payload)
			}
		}
	}
	if !sawJSExec || !sawJobFullExec {
		t.Fatalf("missing expected ExecutionTimeEvents: sawJSExec=%v sawJobFullExec=%v", sawJSExec, sawJobFullExec)
	}

	// 4. Plain --hash-names (FullAnonymization=false) MUST leave CQ/LQ/RF/Cohort/NS plaintext.
	plainInfraHasher := NewSensitiveDataHasherWithOptions(HasherOptions{
		Salt:              saltSum[:],
		FullAnonymization: false,
	})
	plainCQ := SanitizeClusterQueue(cqAlpha, plainInfraHasher)
	if (plainCQ["metadata"].(map[string]any))["name"] != rawCQAlpha {
		t.Errorf("plain --hash-names must NOT hash ClusterQueue name: got %v", plainCQ["metadata"])
	}
	plainLQ := SanitizeLocalQueue(lqAlpha, plainInfraHasher)
	if meta := plainLQ["metadata"].(map[string]any); meta["name"] != rawLQAlpha || meta["namespace"] != rawNSAlpha {
		t.Errorf("plain --hash-names must NOT hash LocalQueue name/ns: got %v", meta)
	}
}

func TestSanitizeLabelsSelectorsAnnotationsAcrossModes(t *testing.T) {
	salt := bytes.Repeat([]byte{0x42}, 32)
	hashOnly := NewSensitiveDataHasherWithOptions(HasherOptions{Salt: salt, FullAnonymization: false})
	fullAnon := NewSensitiveDataHasherWithOptions(HasherOptions{Salt: salt, FullAnonymization: true})

	const (
		rawNS      = testSecretNamePrefix + "ns"
		rawCQ      = testSecretNamePrefix + "cq"
		rawLQ      = testSecretNamePrefix + "lq"
		rawRayJob  = testSecretNamePrefix + "rayjob"
		rawTenantV = testSecretNamePrefix + "ns" // protected value repeated under unmapped key
	)
	registerProtectedName(fullAnon, "Namespace", rawNS)
	registerProtectedName(fullAnon, "ClusterQueue", rawCQ)
	registerProtectedName(fullAnon, "LocalQueue", rawLQ)

	type modeCase struct {
		name               string
		hasher             SensitiveDataHasher
		expectRayHashed    bool
		expectQueueHashed  bool
		expectTenantHashed bool
	}
	modes := []modeCase{
		{name: "noop", hasher: NewNoopHasher()},
		{name: "hash-names", hasher: hashOnly, expectRayHashed: true},
		{name: "full-anonymization", hasher: fullAnon, expectRayHashed: true, expectQueueHashed: true, expectTenantHashed: true},
	}

	wantVal := func(h SensitiveDataHasher, raw string, hashed bool) string {
		if !hashed {
			return raw
		}
		return h.HashName(raw)
	}

	for _, tc := range modes {
		t.Run(tc.name, func(t *testing.T) {
			inLabels := map[string]string{
				"kueue.x-k8s.io/queue-name":             rawLQ,
				"kueue.x-k8s.io/local-queue-name":       rawLQ,
				"kueue.x-k8s.io/cluster-queue-name":     rawCQ,
				"kubernetes.io/metadata.name":           rawNS,
				"kustomize.toolkit.fluxcd.io/namespace": rawNS,
				"ray.io/originated-from-cr-name":        rawRayJob,
				"dedicated":                             rawTenantV,
				"topology.kubernetes.io/zone":           rawCQ, // protectedValueMatchingDisabledKey keeps hardware/zone plain
			}
			gotLabels := SanitizeLabels(inLabels, tc.hasher)
			if gotLabels["kueue.x-k8s.io/queue-name"] != wantVal(tc.hasher, rawLQ, tc.expectQueueHashed) {
				t.Errorf("queue-name = %q", gotLabels["kueue.x-k8s.io/queue-name"])
			}
			if gotLabels["kueue.x-k8s.io/local-queue-name"] != wantVal(tc.hasher, rawLQ, tc.expectQueueHashed) {
				t.Errorf("local-queue-name = %q", gotLabels["kueue.x-k8s.io/local-queue-name"])
			}
			if gotLabels["kueue.x-k8s.io/cluster-queue-name"] != wantVal(tc.hasher, rawCQ, tc.expectQueueHashed) {
				t.Errorf("cluster-queue-name = %q", gotLabels["kueue.x-k8s.io/cluster-queue-name"])
			}
			if gotLabels["kubernetes.io/metadata.name"] != wantVal(tc.hasher, rawNS, tc.expectTenantHashed) {
				t.Errorf("kubernetes.io/metadata.name = %q", gotLabels["kubernetes.io/metadata.name"])
			}
			if gotLabels["kustomize.toolkit.fluxcd.io/namespace"] != wantVal(tc.hasher, rawNS, tc.expectTenantHashed) {
				t.Errorf("kustomize.toolkit.fluxcd.io/namespace = %q", gotLabels["kustomize.toolkit.fluxcd.io/namespace"])
			}
			if gotLabels["ray.io/originated-from-cr-name"] != wantVal(tc.hasher, rawRayJob, tc.expectRayHashed) {
				t.Errorf("ray.io/originated-from-cr-name label = %q", gotLabels["ray.io/originated-from-cr-name"])
			}
			if gotLabels["dedicated"] != wantVal(tc.hasher, rawTenantV, tc.expectTenantHashed) {
				t.Errorf("dedicated label = %q", gotLabels["dedicated"])
			}
			if gotLabels["topology.kubernetes.io/zone"] != rawCQ {
				t.Errorf("topology.kubernetes.io/zone should remain plain, got %q", gotLabels["topology.kubernetes.io/zone"])
			}

			sel := &metav1.LabelSelector{
				MatchLabels: map[string]string{
					"kueue.x-k8s.io/cluster-queue-name": rawCQ,
					"kueue.x-k8s.io/local-queue-name":   rawLQ,
					"dedicated":                         rawNS,
				},
				MatchExpressions: []metav1.LabelSelectorRequirement{
					{Key: "kueue.x-k8s.io/queue-name", Operator: metav1.LabelSelectorOpIn, Values: []string{rawLQ}},
					{Key: "kueue.x-k8s.io/local-queue-name", Operator: metav1.LabelSelectorOpIn, Values: []string{rawLQ}},
					{Key: "kueue.x-k8s.io/cluster-queue-name", Operator: metav1.LabelSelectorOpIn, Values: []string{rawCQ}},
					{Key: "dedicated", Operator: metav1.LabelSelectorOpIn, Values: []string{rawNS}},
				},
			}
			gotSel := SanitizeLabelSelector(sel, tc.hasher)
			if gotSel.MatchLabels["kueue.x-k8s.io/cluster-queue-name"] != wantVal(tc.hasher, rawCQ, tc.expectQueueHashed) {
				t.Errorf("selector matchLabels cluster-queue-name = %q", gotSel.MatchLabels["kueue.x-k8s.io/cluster-queue-name"])
			}
			if gotSel.MatchExpressions[0].Values[0] != wantVal(tc.hasher, rawLQ, tc.expectQueueHashed) {
				t.Errorf("selector matchExpressions queue-name = %q", gotSel.MatchExpressions[0].Values[0])
			}
			if gotSel.MatchExpressions[1].Values[0] != wantVal(tc.hasher, rawLQ, tc.expectQueueHashed) {
				t.Errorf("selector matchExpressions local-queue-name = %q", gotSel.MatchExpressions[1].Values[0])
			}
			if gotSel.MatchExpressions[2].Values[0] != wantVal(tc.hasher, rawCQ, tc.expectQueueHashed) {
				t.Errorf("selector matchExpressions cluster-queue-name = %q", gotSel.MatchExpressions[2].Values[0])
			}
			if gotSel.MatchExpressions[3].Values[0] != wantVal(tc.hasher, rawNS, tc.expectTenantHashed) {
				t.Errorf("selector matchExpressions dedicated = %q", gotSel.MatchExpressions[3].Values[0])
			}

			nsSel := SanitizeNamespaceLabelSelector(&metav1.LabelSelector{
				MatchLabels: map[string]string{"name": rawNS, "app.kubernetes.io/name": rawNS},
				MatchExpressions: []metav1.LabelSelectorRequirement{
					{Key: "name", Operator: metav1.LabelSelectorOpIn, Values: []string{rawNS, "default"}},
				},
			}, tc.hasher)
			if nsSel.MatchLabels["name"] != wantVal(tc.hasher, rawNS, tc.expectTenantHashed) ||
				nsSel.MatchLabels["app.kubernetes.io/name"] != wantVal(tc.hasher, rawNS, tc.expectTenantHashed) {
				t.Errorf("namespaceSelector name/app.kubernetes.io/name = %+v", nsSel.MatchLabels)
			}
			if nsSel.MatchExpressions[0].Values[0] != wantVal(tc.hasher, rawNS, tc.expectTenantHashed) || nsSel.MatchExpressions[0].Values[1] != "default" {
				t.Errorf("namespaceSelector matchExpressions = %+v", nsSel.MatchExpressions[0].Values)
			}

			gotAnn := FilterAnnotations(map[string]string{
				"kueue.x-k8s.io/queue-name":         rawLQ,
				"kueue.x-k8s.io/local-queue-name":   rawLQ,
				"kueue.x-k8s.io/cluster-queue-name": rawCQ,
				"k8s.io/tenant-hint":                rawNS,
			}, tc.hasher)
			if gotAnn["kueue.x-k8s.io/cluster-queue-name"] != wantVal(tc.hasher, rawCQ, tc.expectQueueHashed) ||
				gotAnn["kueue.x-k8s.io/local-queue-name"] != wantVal(tc.hasher, rawLQ, tc.expectQueueHashed) ||
				gotAnn["kueue.x-k8s.io/queue-name"] != wantVal(tc.hasher, rawLQ, tc.expectQueueHashed) ||
				gotAnn["k8s.io/tenant-hint"] != wantVal(tc.hasher, rawNS, tc.expectTenantHashed) {
				t.Errorf("FilterAnnotations = %+v", gotAnn)
			}
			// ray.io/originated-from-cr-name is preserved on labels; annotations follow the Kubernetes/Kueue domain allowlist.
			if gotRayAnn := FilterAnnotations(map[string]string{"kueue.x-k8s.io/podset-group-name": rawRayJob}, tc.hasher); gotRayAnn["kueue.x-k8s.io/podset-group-name"] != wantVal(tc.hasher, rawRayJob, tc.expectRayHashed) {
				t.Errorf("FilterAnnotations podset-group-name = %+v", gotRayAnn)
			}
		})
	}
}

func TestNodeAndTopologyAnonymizationAcrossModes(t *testing.T) {
	salt := bytes.Repeat([]byte{0x53}, 32)
	const (
		rawNode      = testSecretNamePrefix + "node-0"
		rawNodeAlt   = testSecretNamePrefix + "node-1"
		rawTopology  = testSecretNamePrefix + "topo-7level"
		rawNodePool  = testSecretNamePrefix + "pool-tpu"
		rawResv      = testSecretNamePrefix + "resv-cust"
		rawFlavor    = testSecretNamePrefix + "rf-tpu"
		rawZone      = "us-central1-a"
		rawHostPfx   = testSecretNamePrefix + "rack-"
		rawHostRootA = "a"
		rawHostRootB = "b"
		rawHostSfx   = "-0"
	)

	type modeCase struct {
		name       string
		hasher     SensitiveDataHasher
		expectFull bool
	}
	modes := []modeCase{
		{name: "noop", hasher: NewNoopHasher()},
		{name: "hash-names", hasher: NewSensitiveDataHasherWithOptions(HasherOptions{Salt: salt, FullAnonymization: false})},
		{name: "full-anonymization", hasher: NewSensitiveDataHasherWithOptions(HasherOptions{Salt: salt, FullAnonymization: true}), expectFull: true},
	}

	wantVal := func(h SensitiveDataHasher, raw string, hashed bool) string {
		if !hashed {
			return raw
		}
		return h.HashName(raw)
	}

	for _, tc := range modes {
		t.Run(tc.name, func(t *testing.T) {
			nodeObj := &corev1.Node{
				ObjectMeta: metav1.ObjectMeta{
					Name: rawNode,
					Labels: map[string]string{
						"kubernetes.io/hostname":            rawNode,
						"cloud.google.com/gke-nodepool":     rawNodePool,
						"cloud.google.com/reservation-name": rawResv,
						"topology.kubernetes.io/zone":       rawZone,
					},
				},
			}
			sanNode := SanitizeNode(nodeObj, tc.hasher)
			gotNodeName := (sanNode["metadata"].(map[string]any))["name"].(string)
			wantNodeName := wantVal(tc.hasher, rawNode, tc.expectFull)
			if gotNodeName != wantNodeName {
				t.Errorf("SanitizeNode metadata.name = %q, want %q", gotNodeName, wantNodeName)
			}
			gotNodeLabels := (sanNode["metadata"].(map[string]any))["labels"].(map[string]any)
			if gotNodeLabels["kubernetes.io/hostname"] != wantNodeName {
				t.Errorf("SanitizeNode hostname label = %v, want %q", gotNodeLabels["kubernetes.io/hostname"], wantNodeName)
			}
			wantPool := wantVal(tc.hasher, rawNodePool, tc.expectFull)
			if gotNodeLabels["cloud.google.com/gke-nodepool"] != wantPool {
				t.Errorf("SanitizeNode gke-nodepool label = %v, want %q", gotNodeLabels["cloud.google.com/gke-nodepool"], wantPool)
			}
			wantResv := wantVal(tc.hasher, rawResv, tc.expectFull)
			if gotNodeLabels["cloud.google.com/reservation-name"] != wantResv {
				t.Errorf("SanitizeNode reservation-name label = %v, want %q", gotNodeLabels["cloud.google.com/reservation-name"], wantResv)
			}
			if gotNodeLabels["topology.kubernetes.io/zone"] != rawZone {
				t.Errorf("SanitizeNode topology.kubernetes.io/zone = %v, want plain %q", gotNodeLabels["topology.kubernetes.io/zone"], rawZone)
			}

			topoObj := &kueuev1beta2.Topology{
				ObjectMeta: metav1.ObjectMeta{Name: rawTopology},
				Spec: kueuev1beta2.TopologySpec{
					Levels: []kueuev1beta2.TopologyLevel{{NodeLabel: "kubernetes.io/hostname"}},
				},
			}
			sanTopo := SanitizeTopology(topoObj, tc.hasher)
			gotTopoName := (sanTopo["metadata"].(map[string]any))["name"].(string)
			wantTopoName := wantVal(tc.hasher, rawTopology, tc.expectFull)
			if gotTopoName != wantTopoName {
				t.Errorf("SanitizeTopology metadata.name = %q, want %q", gotTopoName, wantTopoName)
			}

			rfObj := &kueuev1beta2.ResourceFlavor{
				ObjectMeta: metav1.ObjectMeta{Name: rawFlavor},
				Spec: kueuev1beta2.ResourceFlavorSpec{
					NodeLabels:   map[string]string{"cloud.google.com/gke-nodepool": rawNodePool},
					TopologyName: ptr.To(kueuev1beta2.TopologyReference(rawTopology)),
				},
			}
			sanRF := SanitizeResourceFlavor(rfObj, tc.hasher)
			rfSpec := sanRF["spec"].(map[string]any)
			if rfSpec["topologyName"] != gotTopoName {
				t.Errorf("ResourceFlavor spec.topologyName = %v, want %q", rfSpec["topologyName"], gotTopoName)
			}
			if (rfSpec["nodeLabels"].(map[string]any))["cloud.google.com/gke-nodepool"] != wantPool {
				t.Errorf("ResourceFlavor spec.nodeLabels[gke-nodepool] = %v, want %q", rfSpec["nodeLabels"], wantPool)
			}

			podSpec := &corev1.PodSpec{
				NodeName: rawNode,
				NodeSelector: map[string]string{
					"kubernetes.io/hostname":            rawNode,
					"cloud.google.com/gke-nodepool":     rawNodePool,
					"cloud.google.com/reservation-name": rawResv,
				},
				Affinity: &corev1.Affinity{
					NodeAffinity: &corev1.NodeAffinity{
						RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
							NodeSelectorTerms: []corev1.NodeSelectorTerm{{
								MatchExpressions: []corev1.NodeSelectorRequirement{{
									Key:      "kubernetes.io/hostname",
									Operator: corev1.NodeSelectorOpIn,
									Values:   []string{rawNode},
								}},
								MatchFields: []corev1.NodeSelectorRequirement{
									{
										Key:      "metadata.name",
										Operator: corev1.NodeSelectorOpIn,
										Values:   []string{rawNode, rawNodeAlt},
									},
									{
										Key:      "status.phase",
										Operator: corev1.NodeSelectorOpIn,
										Values:   []string{"Running"},
									},
								},
							}},
						},
					},
				},
				Containers: []corev1.Container{{Name: "c", Image: "img:1"}},
			}
			SanitizePodSpec(podSpec, DefaultPauseImage, tc.hasher)
			if podSpec.NodeName != wantNodeName {
				t.Errorf("SanitizePodSpec NodeName = %q, want %q", podSpec.NodeName, wantNodeName)
			}
			if podSpec.NodeSelector["kubernetes.io/hostname"] != wantNodeName ||
				podSpec.NodeSelector["cloud.google.com/gke-nodepool"] != wantPool ||
				podSpec.NodeSelector["cloud.google.com/reservation-name"] != wantResv {
				t.Errorf("SanitizePodSpec NodeSelector = %+v", podSpec.NodeSelector)
			}
			term := podSpec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms[0]
			if term.MatchExpressions[0].Values[0] != wantNodeName {
				t.Errorf("NodeAffinity matchExpressions[0] = %v, want %q", term.MatchExpressions[0].Values, wantNodeName)
			}
			if term.MatchFields[0].Values[0] != wantNodeName || term.MatchFields[0].Values[1] != wantVal(tc.hasher, rawNodeAlt, tc.expectFull) {
				t.Errorf("NodeAffinity matchFields[metadata.name] = %v", term.MatchFields[0].Values)
			}
			if term.MatchFields[1].Values[0] != "Running" {
				t.Errorf("NodeAffinity matchFields[status.phase] mutated: %v", term.MatchFields[1].Values)
			}

			podPayload := BuildScrapedPodPayload(&corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "p0", Namespace: "default"},
				Spec:       corev1.PodSpec{NodeName: rawNode},
			}, time.Unix(100, 0).UTC(), nil, tc.hasher)
			if podPayload.Placement != wantNodeName {
				t.Errorf("BuildScrapedPodPayload Placement = %q, want %q", podPayload.Placement, wantNodeName)
			}

			psas := SanitizePodSetAssignments([]kueuev1beta2.PodSetAssignment{{
				Name:  "worker",
				Count: ptr.To[int32](2),
				TopologyAssignment: &kueuev1beta2.TopologyAssignment{
					Levels: []string{"kubernetes.io/hostname"},
					Slices: []kueuev1beta2.TopologyAssignmentSlice{
						{
							DomainCount:    1,
							ValuesPerLevel: []kueuev1beta2.TopologyAssignmentSliceLevelValues{{Universal: ptr.To(rawNode)}},
							PodCounts:      kueuev1beta2.TopologyAssignmentSlicePodCounts{Universal: ptr.To[int32](1)},
						},
						{
							DomainCount: 2,
							ValuesPerLevel: []kueuev1beta2.TopologyAssignmentSliceLevelValues{{
								Individual: &kueuev1beta2.TopologyAssignmentSliceLevelIndividualValues{
									Prefix: ptr.To(rawHostPfx),
									Suffix: ptr.To(rawHostSfx),
									Roots:  []string{rawHostRootA, rawHostRootB},
								},
							}},
							PodCounts: kueuev1beta2.TopologyAssignmentSlicePodCounts{Universal: ptr.To[int32](1)},
						},
					},
				},
			}}, tc.hasher)
			ta := psas[0].TopologyAssignment
			if *ta.Slices[0].ValuesPerLevel[0].Universal != wantNodeName {
				t.Errorf("TopologyAssignment Universal hostname = %q, want %q", *ta.Slices[0].ValuesPerLevel[0].Universal, wantNodeName)
			}
			ind := ta.Slices[1].ValuesPerLevel[0].Individual
			if tc.expectFull {
				if ind.Prefix != nil || ind.Suffix != nil {
					t.Errorf("expected nil prefix/suffix under full-anonymization, got prefix=%v suffix=%v", ind.Prefix, ind.Suffix)
				}
				wantA := tc.hasher.HashName(rawHostPfx + rawHostRootA + rawHostSfx)
				wantB := tc.hasher.HashName(rawHostPfx + rawHostRootB + rawHostSfx)
				if !slices.Equal(ind.Roots, []string{wantA, wantB}) {
					t.Errorf("TopologyAssignment Individual roots = %v, want [%q, %q]", ind.Roots, wantA, wantB)
				}
			} else {
				if ind.Prefix == nil || *ind.Prefix != rawHostPfx || ind.Suffix == nil || *ind.Suffix != rawHostSfx || !slices.Equal(ind.Roots, []string{rawHostRootA, rawHostRootB}) {
					t.Errorf("expected Individual values unchanged outside full-anonymization, got %+v", ind)
				}
			}

			if gotShould := tc.hasher.ShouldHashLabel("kubernetes.io/hostname"); gotShould != tc.expectFull {
				t.Errorf("ShouldHashLabel(kubernetes.io/hostname) = %v, want %v", gotShould, tc.expectFull)
			}
			if tc.expectFull {
				if gotNodeName != podPayload.Placement ||
					gotNodeName != podSpec.NodeName ||
					gotNodeName != gotNodeLabels["kubernetes.io/hostname"] ||
					gotNodeName != term.MatchFields[0].Values[0] {
					t.Errorf("full-anonymization node digests diverged: node=%q placement=%q spec=%q label=%v matchFields=%q",
						gotNodeName, podPayload.Placement, podSpec.NodeName, gotNodeLabels["kubernetes.io/hostname"], term.MatchFields[0].Values[0])
				}
			}

			// Protected-value fallback: after SanitizeNode registers the raw node name,
			// an unrelated label repeating the raw node name is hashed under full-anonymization.
			gotDedicated := SanitizeInfraLabels(map[string]string{"dedicated": rawNode}, tc.hasher)["dedicated"]
			if gotDedicated != wantNodeName {
				t.Errorf("SanitizeInfraLabels dedicated = %q, want %q", gotDedicated, wantNodeName)
			}
			gotAnn := FilterAnnotations(map[string]string{"kubernetes.io/hostname": rawNode}, tc.hasher)
			if gotAnn["kubernetes.io/hostname"] != wantNodeName {
				t.Errorf("FilterAnnotations kubernetes.io/hostname = %q, want %q", gotAnn["kubernetes.io/hostname"], wantNodeName)
			}
		})
	}
}

func TestTASLabelKeyAnnotationsStayPlainWhenProtectedNameMatches(t *testing.T) {
	salt := bytes.Repeat([]byte{0x61}, 32)
	const topoAndLabelKey = "rack"

	type modeCase struct {
		name       string
		hasher     SensitiveDataHasher
		expectFull bool
	}
	modes := []modeCase{
		{name: "noop", hasher: NewNoopHasher()},
		{name: "hash-names", hasher: NewSensitiveDataHasherWithOptions(HasherOptions{Salt: salt, FullAnonymization: false})},
		{name: "full-anonymization", hasher: NewSensitiveDataHasherWithOptions(HasherOptions{Salt: salt, FullAnonymization: true}), expectFull: true},
	}

	for _, tc := range modes {
		t.Run(tc.name, func(t *testing.T) {
			topo := &kueuev1beta2.Topology{
				ObjectMeta: metav1.ObjectMeta{Name: topoAndLabelKey},
				Spec: kueuev1beta2.TopologySpec{
					Levels: []kueuev1beta2.TopologyLevel{
						{NodeLabel: topoAndLabelKey},
						{NodeLabel: "kubernetes.io/hostname"},
					},
				},
			}
			sanTopo := SanitizeTopology(topo, tc.hasher)
			levels := (sanTopo["spec"].(map[string]any))["levels"].([]any)
			if got := (levels[0].(map[string]any))["nodeLabel"]; got != topoAndLabelKey {
				t.Errorf("Topology.spec.levels[0].nodeLabel = %v, want plain %q", got, topoAndLabelKey)
			}

			gotAnn := FilterAnnotations(map[string]string{
				KueuePodSetRequiredTopologyAnnot:           topoAndLabelKey,
				KueuePodSetPreferredTopologyAnnot:          topoAndLabelKey,
				KueuePodSetUnconstrainedTopologyAnnot:      "true",
				KueuePodSetSliceRequiredTopologyAnnot:      topoAndLabelKey,
				KueuePodSetSliceConstraintsAnnot:           topoAndLabelKey,
				"kueue.x-k8s.io/pod-group-pod-index-label": topoAndLabelKey,
				"k8s.io/topo-hint":                         topoAndLabelKey,
			}, tc.hasher)

			for _, key := range []string{
				KueuePodSetRequiredTopologyAnnot,
				KueuePodSetPreferredTopologyAnnot,
				KueuePodSetSliceRequiredTopologyAnnot,
				KueuePodSetSliceConstraintsAnnot,
				"kueue.x-k8s.io/pod-group-pod-index-label",
			} {
				if gotAnn[key] != topoAndLabelKey {
					t.Errorf("annotation %s = %q, want plain %q", key, gotAnn[key], topoAndLabelKey)
				}
			}
			if gotAnn[KueuePodSetUnconstrainedTopologyAnnot] != "true" {
				t.Errorf("annotation %s = %q, want \"true\"", KueuePodSetUnconstrainedTopologyAnnot, gotAnn[KueuePodSetUnconstrainedTopologyAnnot])
			}
			wantControl := topoAndLabelKey
			if tc.expectFull {
				wantControl = tc.hasher.HashName(topoAndLabelKey)
			}
			if gotAnn["k8s.io/topo-hint"] != wantControl {
				t.Errorf("control annotation k8s.io/topo-hint = %q, want %q", gotAnn["k8s.io/topo-hint"], wantControl)
			}
		})
	}
}

func TestFullAnonymizationSyntheticUpdateAndRelistDeleted(t *testing.T) {
	t0 := time.Date(2026, 8, 2, 12, 0, 0, 0, time.UTC)
	salt := bytes.Repeat([]byte{0x7a}, 32)
	const (
		rawNS   = testSecretNamePrefix + "syn-ns"
		rawLQ   = testSecretNamePrefix + "syn-lq"
		rawName = testSecretNamePrefix + "syn-job"
	)

	s := NewScraper(Config{
		HashNames:          true,
		FullAnonymization:  true,
		HashSalt:           salt,
		DisableKueueConfig: true,
	}, nil, nil, nil, nil, nil, nil, nil)

	wantNS := s.hasher.HashNameForKind("Namespace", rawNS)
	wantLQ := s.hasher.HashNameForKind("LocalQueue", rawLQ)
	wantName := s.hasher.HashName(rawName)
	wfKey := "LeaderWorkerSet/" + rawNS + "/" + rawName

	s.mu.Lock()
	s.ownerStates[wfKey] = WorkloadStateAdmitted
	s.workflowStates[wfKey] = &trackedWorkflowState{
		kind:           "LeaderWorkerSet",
		name:           wantName,
		rawName:        rawName,
		namespace:      rawNS,
		localQueueName: rawLQ,
		workloadState:  WorkloadStateNotAdmitted,
		creationTime:   metav1.NewTime(t0),
		lastPayload:    map[string]any{"kind": "LeaderWorkerSet"},
	}
	updates := s.emitSyntheticWorkflowUpdatesLocked(wfKey, "LeaderWorkerSet", rawName, rawNS, t0.Add(1*time.Second))
	s.mu.Unlock()

	if len(updates) != 1 || updates[0].EventType != EventUpdate {
		t.Fatalf("expected 1 synthetic EventUpdate, got %+v", updates)
	}
	if updates[0].Payload.Namespace != wantNS || updates[0].Payload.LocalQueueName != wantLQ {
		t.Errorf("synthetic EventUpdate leaked raw namespace/localQueueName: got (%q, %q), want (%q, %q)",
			updates[0].Payload.Namespace, updates[0].Payload.LocalQueueName, wantNS, wantLQ)
	}

	tmpDir := t.TempDir()
	wfLog, err := NewJSONEventLog(filepath.Join(tmpDir, "workflows.json"))
	if err != nil {
		t.Fatalf("NewJSONEventLog: %v", err)
	}
	s.workflowsLog = wfLog
	s.reconcileWorkflowDeletionsOnRelist("LeaderWorkerSet", map[string]bool{}, t0.Add(2*time.Second))
	_ = wfLog.Close()

	rawWf, err := os.ReadFile(filepath.Join(tmpDir, "workflows.json"))
	if err != nil {
		t.Fatalf("read workflows.json: %v", err)
	}
	evs := readJSONLines[WorkflowEvent](t, rawWf)
	if len(evs) != 1 || evs[0].EventType != EventDeleted {
		t.Fatalf("expected 1 relist EventDeleted, got %+v", evs)
	}
	if evs[0].Payload.Namespace != wantNS || evs[0].Payload.LocalQueueName != wantLQ {
		t.Errorf("relist EventDeleted leaked raw namespace/localQueueName: got (%q, %q), want (%q, %q)",
			evs[0].Payload.Namespace, evs[0].Payload.LocalQueueName, wantNS, wantLQ)
	}
	if strings.Contains(string(rawWf), rawNS) || strings.Contains(string(rawWf), rawLQ) || strings.Contains(string(rawWf), rawName) {
		t.Errorf("workflows.json leaked plaintext tokens:\n%s", string(rawWf))
	}
}

func TestDictionaryWriterPermissionsNewlineRejectionAndIncrementalAppend(t *testing.T) {
	tmpDir := t.TempDir()
	dictPath := filepath.Join(tmpDir, "anon.dict")

	// Pre-create with overly permissive 0644 mode; syncDictionary must reset it strictly to 0600.
	if err := os.WriteFile(dictPath, []byte("old stale\n"), 0o644); err != nil {
		t.Fatalf("seed 0644 file: %v", err)
	}

	salt := bytes.Repeat([]byte{0x55}, 32)
	s := NewScraper(Config{
		HashNames:          true,
		FullAnonymization:  true,
		DictionaryFile:     dictPath,
		HashSalt:           salt,
		DisableKueueConfig: true,
	}, nil, nil, nil, nil, nil, nil, nil)

	// Newlines / CR / NUL in original values must be rejected without forging extra dictionary lines.
	anonA := s.hasher.HashName("alpha")
	_ = s.hasher.HashName("forged\nh-0000 bad-inject")
	_ = s.hasher.HashName("cr\rinject")
	_ = s.hasher.HashName("nul\x00inject")

	if err := s.syncDictionary(); err != nil {
		t.Fatalf("initial syncDictionary failed: %v", err)
	}
	info, err := os.Stat(dictPath)
	if err != nil {
		t.Fatalf("stat dictionary: %v", err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Errorf("expected 0600 permissions even when pre-existing file was 0644, got %o", info.Mode().Perm())
	}
	firstBytes, err := os.ReadFile(dictPath)
	if err != nil {
		t.Fatalf("read firstBytes: %v", err)
	}
	wantFirst := anonA + " alpha\n"
	if string(firstBytes) != wantFirst {
		t.Fatalf("unexpected initial dictionary content:\ngot:  %q\nwant: %q", string(firstBytes), wantFirst)
	}

	// Incremental append: new entry adds only a new line without rewriting earlier lines.
	anonB := s.hasher.HashName("beta")
	if err := s.syncDictionary(); err != nil {
		t.Fatalf("incremental syncDictionary failed: %v", err)
	}
	secondBytes, err := os.ReadFile(dictPath)
	if err != nil {
		t.Fatalf("read secondBytes: %v", err)
	}
	wantSecond := wantFirst + anonB + " beta\n"
	if string(secondBytes) != wantSecond {
		t.Fatalf("unexpected incremental dictionary content:\ngot:  %q\nwant: %q", string(secondBytes), wantSecond)
	}

	// Idempotent no-op when no new entries were recorded.
	if err := s.syncDictionary(); err != nil {
		t.Fatalf("noop syncDictionary failed: %v", err)
	}
	thirdBytes, err := os.ReadFile(dictPath)
	if err != nil {
		t.Fatalf("read thirdBytes: %v", err)
	}
	if string(thirdBytes) != wantSecond {
		t.Fatalf("noop syncDictionary modified file: %q", string(thirdBytes))
	}

	// Refuse writing or appending through a symlink target.
	realTarget := filepath.Join(tmpDir, "real-target.txt")
	if err := os.WriteFile(realTarget, []byte("untouched\n"), 0o600); err != nil {
		t.Fatalf("write realTarget: %v", err)
	}
	symlinkPath := filepath.Join(tmpDir, "symlink.dict")
	if err := os.Symlink(realTarget, symlinkPath); err != nil {
		t.Fatalf("Symlink: %v", err)
	}
	sLink := NewScraper(Config{
		HashNames:          true,
		DictionaryFile:     symlinkPath,
		HashSalt:           salt,
		DisableKueueConfig: true,
	}, nil, nil, nil, nil, nil, nil, nil)
	sLink.hasher.HashName("gamma")
	if err := sLink.syncDictionary(); err == nil {
		t.Errorf("expected error when dictionary path is a symlink")
	}
	if targetData, _ := os.ReadFile(realTarget); string(targetData) != "untouched\n" {
		t.Errorf("symlink target was modified: %q", string(targetData))
	}
}

func TestPR28R2DeletedInfraTombstoneAndScrapeOnceSkipping(t *testing.T) {
	t0 := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

	// 1. Watch-deleted MultiKueueCluster must NOT be resurrected by a stale concurrent List(),
	//    and genuine recreation with a newer RV MUST emit EventNew.
	s := newTestScraper(t, Config{}, nil, nil, nil)
	mkPayload := func(name, rv string) map[string]any {
		return SanitizeMultiKueueCluster(&kueuev1beta2.MultiKueueCluster{
			ObjectMeta: metav1.ObjectMeta{Name: name, ResourceVersion: rv},
		}, NoopHasher{})
	}
	pl100 := mkPayload("worker-02", "100")
	s.handleInfraObjectWatchEventAt(watch.Added, "MultiKueueCluster", "worker-02", "worker-02", "", pl100, t0)
	s.handleInfraObjectWatchEventAt(watch.Deleted, "MultiKueueCluster", "worker-02", "worker-02", "", mkPayload("worker-02", "101"), t0.Add(50*time.Millisecond))

	// Stale ScrapeOnce List started at t0 (before deletion) returns worker-02 at RV=100.
	s.reconcileInfraKindAt("MultiKueueCluster", t0, t0, 100, map[string]cachedObject{
		"worker-02": {name: "worker-02", digest: canonicalDigest(pl100), resourceVersion: "100", observedAt: t0, payload: pl100},
	})
	// Late duplicate watch.Deleted at RV=101 must also be suppressed.
	s.handleInfraObjectWatchEventAt(watch.Deleted, "MultiKueueCluster", "worker-02", "worker-02", "", mkPayload("worker-02", "101"), t0.Add(60*time.Millisecond))

	// Genuine recreation at RV=105 MUST succeed.
	pl105 := mkPayload("worker-02", "105")
	s.reconcileInfraKindAt("MultiKueueCluster", t0.Add(2*time.Second), t0.Add(2*time.Second), 105, map[string]cachedObject{
		"worker-02": {name: "worker-02", digest: canonicalDigest(pl105), resourceVersion: "105", observedAt: t0.Add(2 * time.Second), payload: pl105},
	})

	evs := readJSONLines[InfraEvent](t, mustReadFile(t, s.cfg.InfraFile))
	if len(evs) != 3 || evs[0].EventType != EventNew || evs[1].EventType != EventDeleted || evs[2].EventType != EventNew {
		t.Fatalf("expected [New, Deleted, New] without resurrection or duplicate Deleted, got %+v", evs)
	}

	// 2. ScrapeOnce-deleted Node (listRV=201) followed by late watch.Deleted(RV=201) must emit only ONE EventDeleted.
	sNode := newTestScraper(t, Config{}, nil, nil, nil)
	n200 := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a", ResourceVersion: "200"}}
	sNode.handleNodeWatchEventAt(watch.Added, n200, t0)
	sNode.reconcileInfraKindAt("Node", t0.Add(time.Second), t0.Add(time.Second), 201, map[string]cachedObject{})
	n201 := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a", ResourceVersion: "201"}}
	sNode.handleNodeWatchEventAt(watch.Deleted, n201, t0.Add(1100*time.Millisecond))
	nodeEvs := readJSONLines[InfraEvent](t, mustReadFile(t, sNode.cfg.InfraFile))
	if len(nodeEvs) != 2 || nodeEvs[0].EventType != EventNew || nodeEvs[1].EventType != EventDeleted {
		t.Fatalf("expected [New, Deleted] without duplicate watch.Deleted, got %+v", nodeEvs)
	}

	// 3. ScrapeOnce skips active healthy watched kinds AND respects watchUnavailableBackoff on 403/404.
	kubeClient := kubefake.NewSimpleClientset(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n-0"}})
	kueueClient := kueuefake.NewSimpleClientset(&kueuev1beta2.ClusterQueue{ObjectMeta: metav1.ObjectMeta{Name: "cq-0"}})
	var cohortLists int
	kueueClient.PrependReactor("list", "cohorts", func(action k8stesting.Action) (bool, runtime.Object, error) {
		cohortLists++
		return true, nil, apierrors.NewNotFound(schema.GroupResource{Group: "kueue.x-k8s.io", Resource: "cohorts"}, "")
	})
	sSkip := newTestScraper(t, Config{DisableKueueConfig: true}, kubeClient, kueueClient, nil)
	sSkip.setWatchActive("Node", true)
	sSkip.setWatchActive("ClusterQueue", true)
	sSkip.setWatchActive("Pod", true)
	sSkip.ScrapeOnce(context.Background())
	sSkip.ScrapeOnce(context.Background())

	for _, a := range kubeClient.Actions() {
		if a.GetVerb() == "list" && (a.GetResource().Resource == "nodes" || a.GetResource().Resource == "pods") {
			t.Errorf("expected ScrapeOnce to skip actively watched %s, saw action %+v", a.GetResource().Resource, a)
		}
	}
	for _, a := range kueueClient.Actions() {
		if a.GetVerb() == "list" && a.GetResource().Resource == "clusterqueues" {
			t.Errorf("expected ScrapeOnce to skip actively watched clusterqueues, saw action %+v", a)
		}
	}
	if cohortLists != 1 {
		t.Errorf("expected 404 Cohort list to be backed off after 1st ScrapeOnce, got %d list calls", cohortLists)
	}
}

func TestPR28R2PhaseAPodGroupAndManagementOriginUID(t *testing.T) {
	t0 := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

	// 1. Phase A PodGroup indexing: duration hints + prebuiltWorkloadToOwner indexed under PodGroup,
	//    and deleting one member Pod preserves PodGroup prebuiltWorkloadToOwner for remaining siblings.
	pgPod0 := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "pg-member-0",
			Namespace:         "ai-lab",
			UID:               "pg-pod-uid-0",
			CreationTimestamp: metav1.NewTime(t0.Add(-10 * time.Second)),
			Labels: map[string]string{
				KueueQueueLabel:            "lq-a",
				KueuePodGroupNameLabel:     "pg-alpha",
				KueuePrebuiltWorkloadLabel: "wl-pg-alpha",
			},
			Annotations: map[string]string{
				"kueue-optimizer.gke.io/true-execution-time-seconds": "90",
				"kueue-optimizer.gke.io/missing-duration-multiplier": "1.5",
			},
		},
		Spec:   corev1.PodSpec{NodeName: "node-0", Containers: []corev1.Container{{Name: "c", Image: "img"}}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	pgPod1 := pgPod0.DeepCopy()
	pgPod1.Name = "pg-member-1"
	pgPod1.UID = "pg-pod-uid-1"

	pgWl := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "wl-pg-alpha",
			Namespace:         "ai-lab",
			UID:               "wl-pg-uid-1",
			CreationTimestamp: metav1.NewTime(t0.Add(-10 * time.Second)),
			Labels:            map[string]string{KueueMultiKueueOriginLabel: "multikueue"},
		},
		Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-a"},
		Status: kueuev1beta2.WorkloadStatus{
			Admission: &kueuev1beta2.Admission{ClusterQueue: "cq-a"},
			Conditions: []metav1.Condition{
				{Type: kueuev1beta2.WorkloadQuotaReserved, Status: metav1.ConditionTrue, LastTransitionTime: metav1.NewTime(t0.Add(-8 * time.Second))},
				{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0.Add(-8 * time.Second))},
			},
		},
	}

	// 2. Management LWS and standalone Pod (managedBy == "") admitted to worker-01 must emit
	//    non-empty multiKueueOriginUID on execution-time.json Admitted events.
	mgrPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "mgr-standalone-pod",
			Namespace:         "ai-lab",
			UID:               "mgr-pod-uid-777",
			CreationTimestamp: metav1.NewTime(t0.Add(-10 * time.Second)),
			Labels:            map[string]string{KueueQueueLabel: "lq-a"},
		},
		Spec: corev1.PodSpec{
			SchedulingGates: []corev1.PodSchedulingGate{{Name: KueueAdmissionGateName}},
			Containers:      []corev1.Container{{Name: "c", Image: "img"}},
		},
	}
	mgrPodWl := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "pod-mgr-standalone-pod-abcde",
			Namespace:         "ai-lab",
			UID:               "wl-mgr-pod-uid",
			CreationTimestamp: metav1.NewTime(t0.Add(-9 * time.Second)),
			OwnerReferences:   []metav1.OwnerReference{{APIVersion: "v1", Kind: "Pod", Name: "mgr-standalone-pod", UID: "mgr-pod-uid-777", Controller: ptr.To(true)}},
		},
		Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-a"},
		Status: kueuev1beta2.WorkloadStatus{
			ClusterName: ptr.To("worker-01"),
			Admission:   &kueuev1beta2.Admission{ClusterQueue: "cq-a"},
			Conditions: []metav1.Condition{
				{Type: kueuev1beta2.WorkloadQuotaReserved, Status: metav1.ConditionTrue, LastTransitionTime: metav1.NewTime(t0.Add(-7 * time.Second))},
				{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0.Add(-7 * time.Second))},
			},
		},
	}

	mgrLWS := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": leaderworkersetv1.GroupVersion.String(),
			"kind":       "LeaderWorkerSet",
			"metadata": map[string]any{
				"name":              "mgr-lws",
				"namespace":         "ai-lab",
				"uid":               "mgr-lws-uid-888",
				"creationTimestamp": t0.Add(-10 * time.Second).Format(time.RFC3339),
				"labels":            map[string]any{KueueQueueLabel: "lq-a"},
			},
			"spec": map[string]any{
				"replicas": int64(1),
				"leaderWorkerTemplate": map[string]any{
					"size": int64(2),
					"workerTemplate": map[string]any{
						"spec": map[string]any{
							"containers": []any{map[string]any{"name": "c", "image": "img"}},
						},
					},
				},
			},
		},
	}
	mgrLWSWl := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "lws-mgr-lws-0-abcde",
			Namespace:         "ai-lab",
			UID:               "wl-mgr-lws-uid",
			CreationTimestamp: metav1.NewTime(t0.Add(-9 * time.Second)),
			OwnerReferences:   []metav1.OwnerReference{{APIVersion: leaderworkersetv1.GroupVersion.String(), Kind: "LeaderWorkerSet", Name: "mgr-lws", Controller: ptr.To(true)}},
		},
		Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-a"},
		Status: kueuev1beta2.WorkloadStatus{
			ClusterName: ptr.To("worker-01"),
			Admission:   &kueuev1beta2.Admission{ClusterQueue: "cq-a"},
			Conditions: []metav1.Condition{
				{Type: kueuev1beta2.WorkloadQuotaReserved, Status: metav1.ConditionTrue, LastTransitionTime: metav1.NewTime(t0.Add(-6 * time.Second))},
				{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0.Add(-6 * time.Second))},
			},
		},
	}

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
	execEvs := readJSONLines[ExecutionTimeEvent](t, mustReadFile(t, s.cfg.ExecutionTimeFile))
	byWl := make(map[string]ExecutionTimePayload)
	for _, ev := range execEvs {
		if ev.EventType == ExecutionEventAdmitted {
			byWl[ev.Payload.WorkloadName] = ev.Payload
		}
	}
	if pl, ok := byWl["wl-pg-alpha"]; !ok {
		t.Fatalf("missing Admitted event for wl-pg-alpha: %+v", execEvs)
	} else {
		if pl.OwnerKind != "PodGroup" || pl.OwnerName != "pg-alpha" {
			t.Errorf("expected PodGroup/pg-alpha owner, got %s/%s", pl.OwnerKind, pl.OwnerName)
		}
		if pl.TrueDurationSeconds == nil || *pl.TrueDurationSeconds != 90 || pl.MissingDurationMultiplier == nil || *pl.MissingDurationMultiplier != 1.5 {
			t.Errorf("expected PodGroup duration hints (90, 1.5) from Phase A, got %+v", pl)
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

func TestPR28R2MultiKueueEvictionClearingGracefulAndUIDMismatch(t *testing.T) {
	t0 := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

	// 1. Management standalone Pod graceful eviction (Evicted=True with ClusterName still set,
	//    followed by Evicted=False, Admitted=False, ClusterName=nil, Nominated=nil):
	//    clears assignedClusterName & nominatedClusterNames AND emits synthetic workflows.json Update.
	s := newTestScraper(t, Config{}, nil, nil, nil)
	mgrPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "mk-pod",
			Namespace:         "ai-lab",
			UID:               "mk-pod-uid-1",
			CreationTimestamp: metav1.NewTime(t0),
			Labels:            map[string]string{KueueQueueLabel: "lq-a"},
		},
		Spec: corev1.PodSpec{
			SchedulingGates: []corev1.PodSchedulingGate{{Name: KueueAdmissionGateName}},
			Containers:      []corev1.Container{{Name: "c", Image: "img"}},
		},
	}
	s.handlePodWatchEventAt(watch.Added, mgrPod, t0, false)

	wl := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "pod-mk-pod-12345",
			Namespace:         "ai-lab",
			UID:               "wl-mk-pod-uid-1",
			CreationTimestamp: metav1.NewTime(t0),
			OwnerReferences:   []metav1.OwnerReference{{APIVersion: "v1", Kind: "Pod", Name: "mk-pod", UID: "mk-pod-uid-1", Controller: ptr.To(true)}},
		},
		Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-a"},
		Status: kueuev1beta2.WorkloadStatus{
			ClusterName:           ptr.To("worker-01"),
			NominatedClusterNames: []string{"worker-01"},
			Admission:             &kueuev1beta2.Admission{ClusterQueue: "cq-a"},
			Conditions: []metav1.Condition{
				{Type: kueuev1beta2.WorkloadQuotaReserved, Status: metav1.ConditionTrue, LastTransitionTime: metav1.NewTime(t0.Add(time.Second))},
				{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0.Add(time.Second))},
			},
		},
	}
	s.handleWorkloadWatchEventAt(watch.Added, wl, t0.Add(time.Second))

	// Step 2 (graceful eviction start): Evicted=True while ClusterName is still "worker-01".
	wlEvicting := wl.DeepCopy()
	wlEvicting.Status.Conditions = []metav1.Condition{
		{Type: kueuev1beta2.WorkloadQuotaReserved, Status: metav1.ConditionTrue, LastTransitionTime: metav1.NewTime(t0.Add(time.Second))},
		{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0.Add(time.Second))},
		{Type: kueuev1beta2.WorkloadEvicted, Status: metav1.ConditionTrue, Reason: "Preempted", LastTransitionTime: metav1.NewTime(t0.Add(5 * time.Second))},
	}
	s.handleWorkloadWatchEventAt(watch.Modified, wlEvicting, t0.Add(5*time.Second))

	// Step 3 (graceful eviction complete): ClusterName=nil, Nominated=nil, Evicted=False, Admitted=False.
	wlCleared := wl.DeepCopy()
	wlCleared.Status.ClusterName = nil
	wlCleared.Status.NominatedClusterNames = nil
	wlCleared.Status.Admission = nil
	wlCleared.Status.Conditions = []metav1.Condition{
		{Type: kueuev1beta2.WorkloadQuotaReserved, Status: metav1.ConditionFalse, Reason: "Pending", LastTransitionTime: metav1.NewTime(t0.Add(6 * time.Second))},
		{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionFalse, Reason: "NoReservation", LastTransitionTime: metav1.NewTime(t0.Add(6 * time.Second))},
		{Type: kueuev1beta2.WorkloadEvicted, Status: metav1.ConditionFalse, Reason: "Pending", LastTransitionTime: metav1.NewTime(t0.Add(6 * time.Second))},
	}
	s.handleWorkloadWatchEventAt(watch.Modified, wlCleared, t0.Add(6*time.Second))

	s.mu.Lock()
	mkOwner := s.ownerMultiKueue["Pod/ai-lab/mk-pod"]
	wlState := s.workloadStates["ai-lab/pod-mk-pod-12345"]
	s.mu.Unlock()
	if wlState.assignedClusterName != "" || mkOwner.assignedClusterName != "" || !mkOwner.assignedClusterCleared || len(mkOwner.nominatedClusterNames) != 0 {
		t.Errorf("expected graceful eviction to clear assignedClusterName & nominatedClusterNames, got wlSt=%+v mkOwner=%+v", wlState, mkOwner)
	}

	wfEvs := readJSONLines[WorkflowEvent](t, mustReadFile(t, s.cfg.WorkflowsFile))
	lastWf := wfEvs[len(wfEvs)-1]
	if lastWf.EventType != EventUpdate || lastWf.WorkloadState != WorkloadStateNotAdmitted || lastWf.Payload.AssignedClusterName != "" || len(lastWf.Payload.NominatedClusterNames) != 0 {
		t.Errorf("expected synthetic Update for evicted management standalone Pod clearing cluster & nominations, got %+v", lastWf)
	}

	// 2. PodGroup eviction: subsequent member Pod watch.Modified must NOT resurrect stale AssignedClusterName.
	sPG := newTestScraper(t, Config{}, nil, nil, nil)
	pgPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "pg-w-0",
			Namespace:         "ai-lab",
			UID:               "pg-w-uid-0",
			CreationTimestamp: metav1.NewTime(t0),
			Labels: map[string]string{
				KueueQueueLabel:        "lq-a",
				KueuePodGroupNameLabel: "pg-evict",
			},
		},
		Spec: corev1.PodSpec{
			SchedulingGates: []corev1.PodSchedulingGate{{Name: KueueAdmissionGateName}},
			Containers:      []corev1.Container{{Name: "c", Image: "img"}},
		},
	}
	sPG.handlePodWatchEventAt(watch.Added, pgPod, t0, false)
	pgWl := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "pg-evict",
			Namespace:         "ai-lab",
			UID:               "pg-evict-wl-uid",
			CreationTimestamp: metav1.NewTime(t0),
			Annotations:       map[string]string{KueueIsGroupWorkloadAnnotation: "true"},
			OwnerReferences:   []metav1.OwnerReference{{APIVersion: "v1", Kind: "Pod", Name: "pg-w-0", UID: "pg-w-uid-0"}},
		},
		Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-a"},
		Status: kueuev1beta2.WorkloadStatus{
			ClusterName:           ptr.To("worker-01"),
			NominatedClusterNames: []string{"worker-01"},
			Admission:             &kueuev1beta2.Admission{ClusterQueue: "cq-a"},
			Conditions: []metav1.Condition{
				{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0.Add(time.Second))},
			},
		},
	}
	sPG.handleWorkloadWatchEventAt(watch.Added, pgWl, t0.Add(time.Second))
	pgWlEvicted := pgWl.DeepCopy()
	pgWlEvicted.Status.ClusterName = nil
	pgWlEvicted.Status.NominatedClusterNames = nil
	pgWlEvicted.Status.Admission = nil
	pgWlEvicted.Status.Conditions = []metav1.Condition{
		{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionFalse, Reason: "NoReservation", LastTransitionTime: metav1.NewTime(t0.Add(5 * time.Second))},
		{Type: kueuev1beta2.WorkloadEvicted, Status: metav1.ConditionTrue, Reason: "Preempted", LastTransitionTime: metav1.NewTime(t0.Add(5 * time.Second))},
	}
	sPG.handleWorkloadWatchEventAt(watch.Modified, pgWlEvicted, t0.Add(5*time.Second))
	// Trigger a Pod Modified event (e.g., annotation touch) after eviction.
	pgPodMod := pgPod.DeepCopy()
	pgPodMod.Annotations = map[string]string{"k8s.io/touch": "1"}
	sPG.handlePodWatchEventAt(watch.Modified, pgPodMod, t0.Add(6*time.Second), false)
	pgWfEvs := readJSONLines[WorkflowEvent](t, mustReadFile(t, sPG.cfg.WorkflowsFile))
	lastPGWf := pgWfEvs[len(pgWfEvs)-1]
	if lastPGWf.Payload.AssignedClusterName != "" || len(lastPGWf.Payload.NominatedClusterNames) != 0 {
		t.Errorf("expected PodGroup member Pod update after eviction to keep AssignedClusterName & NominatedClusterNames empty, got %+v", lastPGWf.Payload)
	}

	// 3. Workload UID mismatch must NOT inherit existing.rawOwnerKind/rawOwnerName before reset.
	sUID := newTestScraper(t, Config{}, nil, nil, nil)
	wlOld := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "wl-reused",
			Namespace:         "ai-lab",
			UID:               "wl-uid-1",
			CreationTimestamp: metav1.NewTime(t0),
			OwnerReferences:   []metav1.OwnerReference{{APIVersion: "batch/v1", Kind: "Job", Name: "old-job", Controller: ptr.To(true)}},
		},
		Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-a"},
		Status: kueuev1beta2.WorkloadStatus{
			Admission: &kueuev1beta2.Admission{ClusterQueue: "cq-a"},
			Conditions: []metav1.Condition{
				{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0.Add(time.Second))},
			},
		},
	}
	sUID.handleWorkloadWatchEventAt(watch.Added, wlOld, t0.Add(time.Second))
	wlNewNoOwner := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "wl-reused",
			Namespace:         "ai-lab",
			UID:               "wl-uid-2",
			CreationTimestamp: metav1.NewTime(t0.Add(5 * time.Second)),
			Labels:            map[string]string{KueueMultiKueueOriginLabel: "multikueue"},
		},
		Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-a"},
		Status: kueuev1beta2.WorkloadStatus{
			Admission: &kueuev1beta2.Admission{ClusterQueue: "cq-a"},
			Conditions: []metav1.Condition{
				{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0.Add(6 * time.Second))},
			},
		},
	}
	sUID.handleWorkloadWatchEventAt(watch.Added, wlNewNoOwner, t0.Add(6*time.Second))
	uidEvs := readJSONLines[ExecutionTimeEvent](t, mustReadFile(t, sUID.cfg.ExecutionTimeFile))
	if len(uidEvs) != 3 {
		t.Fatalf("expected 3 events [Admitted(old), PartialExecution(Deleted,old), Admitted(new)] across UID reuse, got %d (%+v)", len(uidEvs), uidEvs)
	}
	if uidEvs[1].EventType != ExecutionEventPartial || uidEvs[1].Payload.InterruptionReason != InterruptionReasonDeleted || uidEvs[1].Payload.WorkloadUID != "wl-uid-1" {
		t.Errorf("expected uidEvs[1] to close out prior admitted UID wl-uid-1 as PartialExecution(Deleted), got %+v", uidEvs[1])
	}
	if uidEvs[2].EventType != ExecutionEventAdmitted || uidEvs[2].Payload.WorkloadUID != "wl-uid-2" {
		t.Errorf("expected uidEvs[2] to be Admitted for wl-uid-2, got %+v", uidEvs[2])
	}
	if uidEvs[2].Payload.OwnerKind != "" || uidEvs[2].Payload.OwnerName != "" {
		t.Errorf("expected new Workload UID without OwnerReferences NOT to inherit old-job, got %s/%s", uidEvs[2].Payload.OwnerKind, uidEvs[2].Payload.OwnerName)
	}
}

func TestPR28R2SanitizationHardeningAndNodeEfficiency(t *testing.T) {
	hasher := NewSensitiveDataHasher(nil, []byte("0123456789abcdef0123456789abcdef"))
	noop := NewNoopHasher()

	// 1. SanitizeAdmissionCheck preserves plain MultiKueueConfig name even with lowercase/mixed-case Kind.
	ac := &kueuev1beta2.AdmissionCheck{
		ObjectMeta: metav1.ObjectMeta{Name: "mk-ac"},
		Spec: kueuev1beta2.AdmissionCheckSpec{
			ControllerName: KueueMultiKueueControllerName,
			Parameters: &kueuev1beta2.AdmissionCheckParametersReference{
				APIGroup: "kueue.x-k8s.io",
				Kind:     "multikueueconfig",
				Name:     "mk-cfg-plain",
			},
		},
	}
	acMap := SanitizeAdmissionCheck(ac, hasher)
	specMap := acMap["spec"].(map[string]any)
	paramsMap := specMap["parameters"].(map[string]any)
	if paramsMap["name"] != "mk-cfg-plain" {
		t.Errorf("expected non-canonical kind multikueueconfig to keep plain parameter name, got %v", paramsMap["name"])
	}

	// 2. SanitizeStandaloneKueuePod strips admission-injected labels/annotations, topology gate,
	//    long-running-pod, and infinite-duration; LWS group-key/subgroup-key & kueue.x-k8s.io/workload labels are hashed.
	standalonePod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "raw-pod-name",
			Namespace: "ai-lab",
			Labels: map[string]string{
				KueueQueueLabel:                            "lq-a",
				KueueWorkloadAnnot:                         "raw-wl-secret",
				"kueue.x-k8s.io/cluster-queue-name":        "cq-a",
				"kueue.x-k8s.io/local-queue-name":          "lq-a",
				"kueue.x-k8s.io/podset":                    "main",
				"leaderworkerset.sigs.k8s.io/group-key":    "raw-lws-group-key",
				"leaderworkerset.sigs.k8s.io/subgroup-key": "raw-lws-subgroup-key",
			},
			Annotations: map[string]string{
				KueueWorkloadAnnot:                  "raw-wl-secret",
				KueueOptimizerLongRunningPodAnnot:   "true",
				KueueOptimizerInfiniteDurationAnnot: "true",
			},
		},
		Spec: corev1.PodSpec{
			SchedulingGates: []corev1.PodSchedulingGate{
				{Name: KueueAdmissionGateName},
				{Name: KueueTopologyGateName},
			},
			Containers: []corev1.Container{{Name: "c", Image: "secret/img:1"}},
		},
	}
	podMap := SanitizeStandaloneKueuePod(standalonePod, DefaultPauseImage, hasher)
	podJSONBytes, err := json.Marshal(podMap)
	if err != nil {
		t.Fatalf("marshal sanitized standalone pod: %v", err)
	}
	podJSON := string(podJSONBytes)
	for _, forbidden := range []string{
		"raw-wl-secret",
		"raw-lws-group-key",
		"raw-lws-subgroup-key",
		KueueTopologyGateName,
		"kueue.x-k8s.io/cluster-queue-name",
		KueueOptimizerLongRunningPodAnnot,
		KueueOptimizerInfiniteDurationAnnot,
	} {
		if strings.Contains(podJSON, forbidden) {
			t.Errorf("SanitizeStandaloneKueuePod leaked/retained %q in %s", forbidden, podJSON)
		}
	}
	if !strings.Contains(podJSON, KueueAdmissionGateName) {
		t.Errorf("expected SanitizeStandaloneKueuePod to keep %q scheduling gate", KueueAdmissionGateName)
	}
	// Verify labelKeysHoldingWorkloadNames hashes kueue.x-k8s.io/workload and LWS group/subgroup keys as labels.
	sanLabels := SanitizeLabels(map[string]string{
		KueueWorkloadAnnot:                         "wl-raw-name",
		"leaderworkerset.sigs.k8s.io/group-key":    "lws-gk-raw",
		"leaderworkerset.sigs.k8s.io/subgroup-key": "lws-sgk-raw",
	}, hasher)
	for k, rawVal := range map[string]string{
		KueueWorkloadAnnot:                         "wl-raw-name",
		"leaderworkerset.sigs.k8s.io/group-key":    "lws-gk-raw",
		"leaderworkerset.sigs.k8s.io/subgroup-key": "lws-sgk-raw",
	} {
		if sanLabels[k] != hasher.HashName(rawVal) {
			t.Errorf("expected label %q to be hashed to %q, got %q", k, hasher.HashName(rawVal), sanLabels[k])
		}
	}

	// Verify infinite-duration is also stripped from Job (non-Deployment) metadata & template.
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "j-inf",
			Namespace:   "ai-lab",
			Annotations: map[string]string{KueueOptimizerInfiniteDurationAnnot: "true"},
		},
		Spec: batchv1.JobSpec{
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{KueueOptimizerInfiniteDurationAnnot: "true"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "img"}}},
			},
		},
	}
	jobBytes, err := json.Marshal(SanitizeJob(job, DefaultPauseImage, noop))
	if err != nil {
		t.Fatalf("marshal sanitized job: %v", err)
	}
	if strings.Contains(string(jobBytes), KueueOptimizerInfiniteDurationAnnot) {
		t.Errorf("expected SanitizeJob to strip %s, got %s", KueueOptimizerInfiniteDurationAnnot, string(jobBytes))
	}

	// 3. scrubConditionMessage scrubs quoted tokens, space-delimited token, Basic, password/secret/apikey,
	//    IPv6 endpoints, and non-HTTP URLs under --hash-names=false (both Node and ExecutionTimePayload).
	//    Construct synthetic credentials dynamically so static secret scanners do not raise false positives.
	basicAuth := base64.StdEncoding.EncodeToString([]byte("user:pass"))
	tokDouble, tokSingle, tokSpace := "tok_double", "tok_single", "tok_space"
	pwVal, secretVal, apiKeyVal := "pw123", "s_val", "k999"
	msg := fmt.Sprintf(
		`dial failed at 12:34:56: %s=%q %s='%s' %s %s %s %s %s=%s %s=%q %s=%s [2001:db8:1::10]:6443 fd00::5 grpc://ctrl.corp:443 tcp://10.0.0.1:6443 wss://internal.corp/watch gs://priv-bkt/obj s3://corp-bkt/ckpt`,
		"token", tokDouble, "token", tokSingle, "token", tokSpace,
		"Basic", basicAuth, "password", pwVal, "secret", secretVal, "api_key", apiKeyVal,
	)
	scrubbed := scrubConditionMessage(msg, noop)
	for _, leak := range []string{
		tokDouble, tokSingle, tokSpace, basicAuth, pwVal, secretVal, apiKeyVal,
		"2001:db8:1::10", "fd00::5", "grpc://ctrl.corp:443", "tcp://10.0.0.1:6443",
		"wss://internal.corp/watch", "gs://priv-bkt/obj", "s3://corp-bkt/ckpt",
	} {
		if strings.Contains(scrubbed, leak) {
			t.Errorf("scrubConditionMessage leaked %q in %q", leak, scrubbed)
		}
	}
	if !strings.Contains(scrubbed, "12:34:56") {
		t.Errorf("expected scrubConditionMessage to preserve benign timestamp 12:34:56, got %q", scrubbed)
	}
	// PR #32: IPv4-mapped / IPv4-embedded IPv6 endpoints are redacted as a whole (no leaked IPv4 tail or prefix).
	for _, tc := range []struct {
		msg   string
		leaks []string
	}{
		{msg: "peer ::ffff:10.20.30.40 failed", leaks: []string{"10.20.30.40", ".20.30.40", "ffff"}},
		{msg: "dial [::ffff:10.20.30.40]:6443 refused", leaks: []string{"10.20.30.40", "ffff", "6443"}},
		{msg: "nat64 64:ff9b::10.20.30.40 unreachable", leaks: []string{"10.20.30.40", ".20.30.40", "ff9b"}},
	} {
		got := scrubConditionMessage(tc.msg, noop)
		for _, leak := range tc.leaks {
			if strings.Contains(got, leak) {
				t.Errorf("scrubConditionMessage(%q) leaked %q in %q", tc.msg, leak, got)
			}
		}
	}
	if got := scrubConditionMessage("ratio [0.5:1.0] at 12:34:56", noop); !strings.Contains(got, "[0.5:1.0]") || !strings.Contains(got, "12:34:56") {
		t.Errorf("expected benign ratio and timestamp to be preserved, got %q", got)
	}

	// Verify ExecutionTimePayload scrubbing under --hash-names=false.
	t0 := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	sExec := newTestScraper(t, Config{HashNames: false}, nil, nil, nil)
	sExec.handleWorkloadWatchEventAt(watch.Added, &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "wl-scrub",
			Namespace:         "ai-lab",
			CreationTimestamp: metav1.NewTime(t0),
			OwnerReferences:   []metav1.OwnerReference{{APIVersion: "batch/v1", Kind: "Job", Name: "j-scrub", Controller: ptr.To(true)}},
		},
		Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq"},
		Status: kueuev1beta2.WorkloadStatus{
			Admission: &kueuev1beta2.Admission{ClusterQueue: "cq"},
			Conditions: []metav1.Condition{
				{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", Message: `connected grpc://internal.corp:443 token="secret_jwt" [2001:db8::1]:6443`, LastTransitionTime: metav1.NewTime(t0.Add(time.Second))},
			},
		},
	}, t0.Add(time.Second))
	execEvs := readJSONLines[ExecutionTimeEvent](t, mustReadFile(t, sExec.cfg.ExecutionTimeFile))
	if len(execEvs) != 1 {
		t.Fatalf("expected 1 exec event, got %d", len(execEvs))
	}
	for _, leak := range []string{"grpc://internal.corp:443", "secret_jwt", "2001:db8::1"} {
		if strings.Contains(execEvs[0].Payload.Message, leak) {
			t.Errorf("ExecutionTimePayload.Message leaked %q: %q", leak, execEvs[0].Payload.Message)
		}
	}

	// 4. SanitizeNode omits images/managedFields/nodeInfo/daemonEndpoints without mutating input Node.
	origNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:          "node-clean",
			ManagedFields: []metav1.ManagedFieldsEntry{{Manager: "kubelet"}},
		},
		Status: corev1.NodeStatus{
			Capacity:        corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("8")},
			Allocatable:     corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("8")},
			Images:          []corev1.ContainerImage{{Names: []string{"secret.registry/model:v1"}}},
			NodeInfo:        corev1.NodeSystemInfo{KernelVersion: "6.6.0-secret"},
			DaemonEndpoints: corev1.NodeDaemonEndpoints{KubeletEndpoint: corev1.DaemonEndpoint{Port: 10250}},
			Conditions:      []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue, Message: "ready at [fd00::1]:10250"}},
		},
	}
	nodeMap := SanitizeNode(origNode, noop)
	if len(origNode.ManagedFields) != 1 || origNode.Status.Conditions[0].Message != "ready at [fd00::1]:10250" {
		t.Errorf("SanitizeNode mutated caller's Node struct")
	}
	nodeStatus := nodeMap["status"].(map[string]any)
	for _, forbiddenKey := range []string{"nodeInfo", "daemonEndpoints", "images"} {
		if _, exists := nodeStatus[forbiddenKey]; exists {
			t.Errorf("expected SanitizeNode status to omit %q", forbiddenKey)
		}
	}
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

func TestPR32NominationWithdrawalAndPeriodicScrapeBackoff(t *testing.T) {
	t0 := time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)

	t.Run("mergeWorkflowLinkMeta keeps withdrawn nominations cleared", func(t *testing.T) {
		prevMeta := workflowLinkMeta{assignedClusterCleared: true, nominatedClusterNames: []string{"worker-02"}}
		// Explicit "cluster cleared" update without nominations: Kueue withdrew them.
		if got := mergeWorkflowLinkMeta(workflowLinkMeta{assignedClusterCleared: true}, prevMeta); len(got.nominatedClusterNames) != 0 {
			t.Errorf("expected withdrawn nominations to stay cleared, got %v", got.nominatedClusterNames)
		}
		// An unrelated update with empty linkage still inherits prev nominations and the cleared flag.
		got := mergeWorkflowLinkMeta(workflowLinkMeta{}, prevMeta)
		if !slices.Equal(got.nominatedClusterNames, []string{"worker-02"}) || !got.assignedClusterCleared {
			t.Errorf("expected empty update to inherit prev nominations and cleared flag, got %+v", got)
		}
	})

	t.Run("withdrawn nominations of a never-assigned Workload are dropped", func(t *testing.T) {
		s := newTestScraper(t, Config{}, nil, nil, nil)
		mgrPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "mk-nom",
				Namespace:         "ai-lab",
				UID:               "mk-nom-uid-1",
				CreationTimestamp: metav1.NewTime(t0),
				Labels:            map[string]string{KueueQueueLabel: "lq-a"},
			},
			Spec: corev1.PodSpec{
				SchedulingGates: []corev1.PodSchedulingGate{{Name: KueueAdmissionGateName}},
				Containers:      []corev1.Container{{Name: "c", Image: "img"}},
			},
		}
		s.handlePodWatchEventAt(watch.Added, mgrPod, t0, false)

		wl := &kueuev1beta2.Workload{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "pod-mk-nom-12345",
				Namespace:         "ai-lab",
				UID:               "wl-mk-nom-uid-1",
				CreationTimestamp: metav1.NewTime(t0),
				OwnerReferences:   []metav1.OwnerReference{{APIVersion: "v1", Kind: "Pod", Name: "mk-nom", UID: "mk-nom-uid-1", Controller: ptr.To(true)}},
			},
			Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-a"},
			Status: kueuev1beta2.WorkloadStatus{
				NominatedClusterNames: []string{"worker-01", "worker-02"},
				Conditions: []metav1.Condition{
					{Type: kueuev1beta2.WorkloadQuotaReserved, Status: metav1.ConditionFalse, Reason: "Pending", LastTransitionTime: metav1.NewTime(t0.Add(time.Second))},
				},
			},
		}
		nominatedOf := func() ([]string, []string) {
			s.mu.Lock()
			defer s.mu.Unlock()
			var wlNominated []string
			if st := s.workloadStates["ai-lab/pod-mk-nom-12345"]; st != nil {
				wlNominated = slices.Clone(st.nominatedClusterNames)
			}
			return wlNominated, slices.Clone(s.ownerMultiKueue["Pod/ai-lab/mk-nom"].nominatedClusterNames)
		}

		s.handleWorkloadWatchEventAt(watch.Added, wl, t0.Add(time.Second))
		wlNom, ownerNom := nominatedOf()
		want := []string{"worker-01", "worker-02"}
		if !slices.Equal(wlNom, want) || !slices.Equal(ownerNom, want) {
			t.Fatalf("setup: expected nominations to be recorded, got workload=%v owner=%v", wlNom, ownerNom)
		}

		// Kueue withdraws NominatedClusterNames while the Workload is still pending and unassigned.
		wlWithdrawn := wl.DeepCopy()
		wlWithdrawn.Status.NominatedClusterNames = nil
		s.handleWorkloadWatchEventAt(watch.Modified, wlWithdrawn, t0.Add(2*time.Second))

		wlNom, ownerNom = nominatedOf()
		if len(wlNom) != 0 || len(ownerNom) != 0 {
			t.Errorf("expected withdrawn nominations to be cleared, got workload=%v owner=%v", wlNom, ownerNom)
		}
		wfEvs := readJSONLines[WorkflowEvent](t, mustReadFile(t, s.cfg.WorkflowsFile))
		lastWf := wfEvs[len(wfEvs)-1]
		if lastWf.EventType != EventUpdate || len(lastWf.Payload.NominatedClusterNames) != 0 {
			t.Errorf("expected synthetic Update without nominations after withdrawal, got %+v", lastWf)
		}

		// A later Pod event must not copy stale nominations back from the Workload state.
		podTouched := mgrPod.DeepCopy()
		podTouched.Annotations = map[string]string{"k8s.io/touch": "1"}
		s.handlePodWatchEventAt(watch.Modified, podTouched, t0.Add(3*time.Second), false)
		wfEvs = readJSONLines[WorkflowEvent](t, mustReadFile(t, s.cfg.WorkflowsFile))
		lastWf = wfEvs[len(wfEvs)-1]
		if len(lastWf.Payload.NominatedClusterNames) != 0 {
			t.Errorf("expected Pod update after withdrawal to carry no nominations, got %+v", lastWf.Payload)
		}
	})

	t.Run("periodic Namespace and Configuration scrapes back off on 403 and clear on recovery", func(t *testing.T) {
		kubeClient := kubefake.NewSimpleClientset(&corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: DefaultKueueConfigMapName, Namespace: DefaultKueueNamespace},
			Data:       map[string]string{"controller_manager_config.yaml": "apiVersion: config.kueue.x-k8s.io/v1beta2\nkind: Configuration\n"},
		})
		forbidden := true
		var nsLists, cmGets int
		kubeClient.PrependReactor("list", "namespaces", func(action k8stesting.Action) (bool, runtime.Object, error) {
			nsLists++
			if forbidden {
				return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "namespaces"}, "", errors.New("rbac denied"))
			}
			return false, nil, nil
		})
		kubeClient.PrependReactor("get", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
			cmGets++
			if forbidden {
				return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "configmaps"}, DefaultKueueConfigMapName, errors.New("rbac denied"))
			}
			return false, nil, nil
		})
		s := newTestScraper(t, Config{}, kubeClient, nil, nil)
		nsLists, cmGets = 0, 0

		s.scrapePeriodicOnly(context.Background(), t0)
		s.scrapePeriodicOnly(context.Background(), t0.Add(time.Second))
		if nsLists != 1 || cmGets != 1 {
			t.Errorf("expected one forbidden Namespace list and one ConfigMap get before backoff, got nsLists=%d cmGets=%d", nsLists, cmGets)
		}
		if s.shouldPeriodicScrapeKind("Namespace") || s.shouldPeriodicScrapeKind("Configuration") {
			t.Errorf("expected Namespace and Configuration periodic scrapes to be backed off after 403")
		}

		// Recovery: once the backoff deadline has passed and the calls succeed, the unavailable state is cleared.
		forbidden = false
		s.mu.Lock()
		s.unavailableUntil["Namespace"] = time.Now().UTC().Add(-time.Second)
		s.unavailableUntil["Configuration"] = time.Now().UTC().Add(-time.Second)
		s.mu.Unlock()
		s.scrapePeriodicOnly(context.Background(), t0.Add(2*time.Second))
		s.mu.Lock()
		_, nsBackoff := s.unavailableUntil["Namespace"]
		_, cfgBackoff := s.unavailableUntil["Configuration"]
		nsLogged, cfgLogged := s.loggedUnavailable["Namespace"], s.loggedUnavailable["Configuration"]
		s.mu.Unlock()
		if nsBackoff || cfgBackoff || nsLogged || cfgLogged {
			t.Errorf("expected recovery to clear unavailable state, got nsBackoff=%v cfgBackoff=%v nsLogged=%v cfgLogged=%v", nsBackoff, cfgBackoff, nsLogged, cfgLogged)
		}
		if nsLists != 2 || cmGets != 2 {
			t.Errorf("expected exactly one more Namespace list and ConfigMap get after recovery, got nsLists=%d cmGets=%d", nsLists, cmGets)
		}
	})
}

func TestRefactorGenericInfraWatchAndNodeDelegation(t *testing.T) {
	t0 := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)

	t.Run("mergeInfraRVs merges kind-keyed maps without clobbering with empty values", func(t *testing.T) {
		fromNil := mergeInfraRVs(nil, map[string]string{"ClusterQueue": "10", "Cohort": ""})
		if want := map[string]string{"ClusterQueue": "10"}; !maps.Equal(fromNil, want) {
			t.Fatalf("mergeInfraRVs(nil, ...) = %v, want %v", fromNil, want)
		}

		merged := mergeInfraRVs(
			map[string]string{"Node": "42", "ClusterQueue": "5"},
			map[string]string{"Node": "", "ClusterQueue": "10", "Cohort": "11", "Topology": ""},
		)
		want := map[string]string{"Node": "42", "ClusterQueue": "10", "Cohort": "11"}
		if !maps.Equal(merged, want) {
			t.Fatalf("mergeInfraRVs(...) = %v, want %v", merged, want)
		}
	})

	t.Run("handleNodeWatchEventAt lazy delete sanitization and tombstone suppression", func(t *testing.T) {
		s := newTestScraper(t, Config{}, nil, nil, nil)

		mkNode := func(name, rv, cpu string) *corev1.Node {
			return &corev1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: name, ResourceVersion: rv},
				Status: corev1.NodeStatus{
					Capacity: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu)},
					NodeInfo: corev1.NodeSystemInfo{KernelVersion: "strip-me"},
				},
			}
		}

		// 1. Deleting an unseen Node lazily sanitizes and emits EventDeleted.
		s.handleNodeWatchEventAt(watch.Deleted, mkNode("node-unseen", "50", "4"), t0)
		// Duplicate same-RV delete must be suppressed by tombstone.
		s.handleNodeWatchEventAt(watch.Deleted, mkNode("node-unseen", "50", "4"), t0.Add(time.Second))

		// 2. Deleting a cached Node reuses cached payload without re-sanitizing.
		s.handleNodeWatchEventAt(watch.Added, mkNode("node-cached", "60", "8"), t0.Add(2*time.Second))
		s.handleNodeWatchEventAt(watch.Deleted, mkNode("node-cached", "61", "99"), t0.Add(3*time.Second))
		// Duplicate same-RV delete of cached Node must also be suppressed by tombstone.
		s.handleNodeWatchEventAt(watch.Deleted, mkNode("node-cached", "61", "99"), t0.Add(4*time.Second))

		evs := readJSONLines[InfraEvent](t, mustReadFile(t, s.cfg.InfraFile))
		if len(evs) != 3 {
			t.Fatalf("expected 3 events [Deleted(unseen), New(cached), Deleted(cached)], got %d: %+v", len(evs), evs)
		}
		if evs[0].EventType != EventDeleted || evs[1].EventType != EventNew || evs[2].EventType != EventDeleted {
			t.Fatalf("unexpected event sequence: %v, %v, %v", evs[0].EventType, evs[1].EventType, evs[2].EventType)
		}

		getNodeCPUAndNodeInfo := func(ev InfraEvent) (string, bool) {
			m, _ := ev.Payload.(map[string]any)
			st, _ := m["status"].(map[string]any)
			capMap, _ := st["capacity"].(map[string]any)
			cpu, _ := capMap["cpu"].(string)
			_, hasNodeInfo := st["nodeInfo"]
			return cpu, hasNodeInfo
		}
		if cpu, hasInfo := getNodeCPUAndNodeInfo(evs[0]); cpu != "4" || hasInfo {
			t.Errorf("unseen Node delete payload not properly sanitized: cpu=%q hasNodeInfo=%v", cpu, hasInfo)
		}
		if cpu, _ := getNodeCPUAndNodeInfo(evs[2]); cpu != "8" {
			t.Errorf("cached Node delete should reuse cached payload cpu=8, got %q", cpu)
		}

		// 3. Direct lazy delPayloadFn verification via handleInfraWatchEventAt.
		var delBuildCalls int
		lazyFn := func() any {
			delBuildCalls++
			return map[string]any{"kind": "Node", "metadata": map[string]any{"name": "lazy-node"}}
		}
		// Cached delete must not invoke delPayloadFn.
		s.handleInfraWatchEventAt(watch.Added, "Node", "lazy-cached", "lazy-cached", "", "70",
			map[string]any{"kind": "Node", "metadata": map[string]any{"name": "lazy-cached", "resourceVersion": "70"}}, nil, t0.Add(5*time.Second))
		s.handleInfraWatchEventAt(watch.Deleted, "Node", "lazy-cached", "lazy-cached", "", "71", nil, lazyFn, t0.Add(6*time.Second))
		if delBuildCalls != 0 {
			t.Errorf("expected 0 delPayloadFn calls for cached delete, got %d", delBuildCalls)
		}
		// Unseen delete invokes delPayloadFn once; duplicate same-RV delete does not invoke it again.
		s.handleInfraWatchEventAt(watch.Deleted, "Node", "lazy-unseen", "lazy-unseen", "", "80", nil, lazyFn, t0.Add(7*time.Second))
		s.handleInfraWatchEventAt(watch.Deleted, "Node", "lazy-unseen", "lazy-unseen", "", "80", nil, lazyFn, t0.Add(8*time.Second))
		if delBuildCalls != 1 {
			t.Errorf("expected exactly 1 delPayloadFn call for unseen+duplicate delete, got %d", delBuildCalls)
		}
	})

	t.Run("watchWorkflowResourceLoop reconciles missed deletions after 410 relist", func(t *testing.T) {
		s := newTestScraper(t, Config{}, nil, nil, nil)
		mkJob := func(name string, created time.Time) *batchv1.Job {
			return &batchv1.Job{
				ObjectMeta: metav1.ObjectMeta{
					Name:              name,
					Namespace:         "ai-lab",
					UID:               k8stypes.UID("uid-" + name),
					CreationTimestamp: metav1.NewTime(created),
					Labels:            map[string]string{KueueQueueLabel: "lq-main"},
				},
				Spec: batchv1.JobSpec{
					Suspend: ptr.To(true),
					Template: corev1.PodTemplateSpec{
						Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "img"}}},
					},
				},
			}
		}

		jobKeep := mkJob("job-keep", t0)
		jobGone := mkJob("job-gone", t0.Add(time.Second))
		jobNew := mkJob("job-new", t0.Add(2*time.Second))

		s.handleJobWatchEventAt(watch.Added, jobKeep, t0, false)
		s.handleJobWatchEventAt(watch.Added, jobGone, t0, false)

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		var (
			listCalls         int
			watchRVs          []string
			readyCalled       bool
			secondWatchOpened = make(chan struct{})
			loopDone          = make(chan struct{})
		)

		go func() {
			defer close(loopDone)
			watchWorkflowResourceLoop(s, ctx, "10", func() { readyCalled = true }, workflowWatchSpec[batchv1.Job, *batchv1.Job]{
				kind:      "Job",
				listLabel: "Jobs",
				list: func(ctx context.Context) ([]batchv1.Job, string, error) {
					listCalls++
					return []batchv1.Job{*jobNew, *jobKeep}, "20", nil
				},
				watch: func(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error) {
					watchRVs = append(watchRVs, opts.ResourceVersion)
					if len(watchRVs) == 1 {
						fw := watch.NewFakeWithChanSize(1, false)
						st := apierrors.NewResourceExpired("rv 10 expired").Status()
						fw.Error(&st)
						return fw, nil
					}
					fw := watch.NewFake()
					if len(watchRVs) == 2 {
						close(secondWatchOpened)
					}
					return fw, nil
				},
				handleEvent: s.handleJobWatchEventAt,
			})
		}()

		select {
		case <-secondWatchOpened:
		case <-time.After(5 * time.Second):
			cancel()
			<-loopDone
			t.Fatal("timed out waiting for 410 relist and watch resume")
		}
		cancel()
		<-loopDone

		if !readyCalled {
			t.Errorf("expected onReady callback to be invoked")
		}
		if listCalls != 1 {
			t.Errorf("expected 1 relist after 410, got %d", listCalls)
		}
		if len(watchRVs) < 2 || watchRVs[0] != "10" || watchRVs[1] != "20" {
			t.Errorf("expected watch RVs [10, 20], got %v", watchRVs)
		}

		s.mu.Lock()
		_, keepTracked := s.workflowStates["Job/ai-lab/job-keep"]
		_, goneTracked := s.workflowStates["Job/ai-lab/job-gone"]
		_, newTracked := s.workflowStates["Job/ai-lab/job-new"]
		watchActive := s.activeWatchKinds["Job"]
		s.mu.Unlock()
		if !keepTracked || goneTracked || !newTracked {
			t.Errorf("unexpected workflowStates after 410 relist: keep=%v gone=%v new=%v", keepTracked, goneTracked, newTracked)
		}
		if watchActive {
			t.Errorf("expected Job watch active flag to be cleared on loop exit")
		}

		wfEvs := readJSONLines[WorkflowEvent](t, mustReadFile(t, s.cfg.WorkflowsFile))
		var sawGoneDeleted, sawNewAdded bool
		for _, ev := range wfEvs {
			if ev.Payload.ObjectKind == "Job" && ev.Payload.Name == "job-gone" && ev.EventType == EventDeleted {
				sawGoneDeleted = true
			}
			if ev.Payload.ObjectKind == "Job" && ev.Payload.Name == "job-new" && ev.EventType == EventNew {
				sawNewAdded = true
			}
		}
		if !sawGoneDeleted || !sawNewAdded {
			t.Errorf("expected reconciled Deleted for job-gone (%v) and New for job-new (%v), events=%+v", sawGoneDeleted, sawNewAdded, wfEvs)
		}
	})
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

func TestSchedulingFieldSanitization(t *testing.T) {
	hasher := NewSensitiveDataHasher(nil, bytes.Repeat([]byte{0x33}, 32))

	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: testSecretNamePrefix + "job", Namespace: "ai-lab"},
		Spec: batchv1.JobSpec{
			Scheduling: &batchv1.JobSchedulingConfiguration{
				SchedulingPolicy: &schedulingv1alpha3.WorkloadPodGroupSchedulingPolicy{
					Gang: &schedulingv1alpha3.WorkloadPodGroupGangSchedulingPolicy{MinCount: ptr.To[int32](2)},
				},
				ResourceClaims: []schedulingv1alpha3.WorkloadPodGroupResourceClaim{
					{Name: testSecretNamePrefix + "claim", ResourceClaimTemplateName: ptr.To(testSecretNamePrefix + "tpl")},
				},
			},
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: testSecretImage}}},
			},
		},
	}
	sanJob := SanitizeJob(job, DefaultPauseImage, hasher)
	jobBytes, _ := json.Marshal(sanJob)
	if strings.Contains(string(jobBytes), testSecretNamePrefix) {
		t.Fatalf("SanitizeJob leaked scheduling resourceClaims: %s", jobBytes)
	}

	js := &jobsetv1alpha2.JobSet{
		ObjectMeta: metav1.ObjectMeta{Name: testSecretNamePrefix + "js", Namespace: "ai-lab"},
		Spec: jobsetv1alpha2.JobSetSpec{
			Scheduling: &jobsetv1alpha2.JobSetScheduling{
				ReplicatedJobs: []jobsetv1alpha2.ReplicatedJobScheduling{{
					TargetReplicatedJobs: []string{testSecretNamePrefix + "rj"},
					Job: &jobsetv1alpha2.JobScheduling{
						ResourceClaims: []schedulingv1alpha3.WorkloadPodGroupResourceClaim{
							{Name: testSecretNamePrefix + "js-claim", ResourceClaimName: ptr.To(testSecretNamePrefix + "rc")},
						},
					},
				}},
			},
			ReplicatedJobs: []jobsetv1alpha2.ReplicatedJob{{
				Name: testSecretNamePrefix + "rj",
				Template: batchv1.JobTemplateSpec{
					Spec: batchv1.JobSpec{
						Template: corev1.PodTemplateSpec{
							Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: testSecretImage}}},
						},
					},
				},
			}},
		},
	}
	sanJS := SanitizeJobSet(js, DefaultPauseImage, hasher)
	jsBytes, _ := json.Marshal(sanJS)
	if strings.Contains(string(jsBytes), testSecretNamePrefix) {
		t.Fatalf("SanitizeJobSet leaked scheduling targetReplicatedJobs or resourceClaims: %s", jsBytes)
	}
	wantRJ := hasher.HashPodSetName(testSecretNamePrefix + "rj")
	specMap := sanJS["spec"].(map[string]any)
	schedMap := specMap["scheduling"].(map[string]any)
	rjSched := schedMap["replicatedJobs"].([]any)[0].(map[string]any)
	gotTarget := rjSched["targetReplicatedJobs"].([]any)[0].(string)
	if gotTarget != wantRJ {
		t.Fatalf("SanitizeJobSet scheduling targetReplicatedJobs[0] = %q, want %q", gotTarget, wantRJ)
	}

	lws := &leaderworkersetv1.LeaderWorkerSet{
		ObjectMeta: metav1.ObjectMeta{Name: testSecretNamePrefix + "lws", Namespace: "ai-lab"},
		Spec: leaderworkersetv1.LeaderWorkerSetSpec{
			Scheduling: &leaderworkersetv1.LeaderWorkerSetScheduling{
				Replica: &leaderworkersetv1.LeaderWorkerSetReplicaScheduling{
					Leader: &leaderworkersetv1.LeaderWorkerSetLeaderScheduling{
						ResourceClaims: []schedulingv1alpha3.WorkloadPodGroupResourceClaim{
							{Name: testSecretNamePrefix + "leader-claim", ResourceClaimTemplateName: ptr.To(testSecretNamePrefix + "leader-tpl")},
						},
					},
					Worker: &leaderworkersetv1.LeaderWorkerSetWorkerScheduling{
						ResourceClaims: []schedulingv1alpha3.WorkloadPodGroupResourceClaim{
							{Name: testSecretNamePrefix + "worker-claim", ResourceClaimName: ptr.To(testSecretNamePrefix + "worker-rc")},
						},
					},
				},
			},
			LeaderWorkerTemplate: leaderworkersetv1.LeaderWorkerTemplate{
				WorkerTemplate: corev1.PodTemplateSpec{
					Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: testSecretImage}}},
				},
			},
		},
	}
	sanLWS := SanitizeLeaderWorkerSet(lws, DefaultPauseImage, hasher)
	lwsBytes, _ := json.Marshal(sanLWS)
	if strings.Contains(string(lwsBytes), testSecretNamePrefix) {
		t.Fatalf("SanitizeLeaderWorkerSet leaked scheduling resourceClaims: %s", lwsBytes)
	}
}

func TestNamespaceSelectorMatchExpressionsPreservesSystemNamespacesWithExtraHashLabels(t *testing.T) {
	salt := bytes.Repeat([]byte{0x44}, 32)
	fullAnon := NewSensitiveDataHasherWithOptions(HasherOptions{
		ExtraLabels:       []string{"kubernetes.io/*", "app.kubernetes.io/name"},
		Salt:              salt,
		FullAnonymization: true,
	})
	registerProtectedName(fullAnon, "Namespace", "tenant-a")

	sel := &metav1.LabelSelector{
		MatchLabels: map[string]string{
			"kubernetes.io/metadata.name": "kube-system",
			"app.kubernetes.io/name":      "default",
		},
		MatchExpressions: []metav1.LabelSelectorRequirement{
			{
				Key:      "kubernetes.io/metadata.name",
				Operator: metav1.LabelSelectorOpIn,
				Values:   []string{"kube-system", "infra-pods", "tenant-a"},
			},
			{
				Key:      "app.kubernetes.io/name",
				Operator: metav1.LabelSelectorOpIn,
				Values:   []string{"default", "tenant-a"},
			},
		},
	}

	got := SanitizeNamespaceLabelSelector(sel, fullAnon)
	if got.MatchLabels["kubernetes.io/metadata.name"] != "kube-system" || got.MatchLabels["app.kubernetes.io/name"] != "default" {
		t.Fatalf("MatchLabels did not preserve system namespaces: %+v", got.MatchLabels)
	}
	wantTenant := fullAnon.HashName("tenant-a")
	wantExpr0 := []string{"kube-system", "infra-pods", wantTenant}
	if !slices.Equal(got.MatchExpressions[0].Values, wantExpr0) {
		t.Fatalf("MatchExpressions[0] = %v, want %v", got.MatchExpressions[0].Values, wantExpr0)
	}
	wantExpr1 := []string{"default", wantTenant}
	if !slices.Equal(got.MatchExpressions[1].Values, wantExpr1) {
		t.Fatalf("MatchExpressions[1] = %v, want %v", got.MatchExpressions[1].Values, wantExpr1)
	}
}

func TestDeletedLWSUIDCapAndEmptyClusterNameClearing(t *testing.T) {
	t0 := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)

	t.Run("deletedLWSUIDs is bounded at maxDeletedDeploymentUID", func(t *testing.T) {
		s := newTestScraper(t, Config{}, nil, nil, nil)
		s.mu.Lock()
		for i := range maxDeletedDeploymentUID + 5 {
			s.clearLWSOwnershipLocked("LeaderWorkerSet/ai-lab/lws", "ai-lab", "lws", fmt.Sprintf("uid-%d", i))
		}
		gotLen := len(s.deletedLWSUIDs)
		s.mu.Unlock()
		if gotLen >= maxDeletedDeploymentUID {
			t.Fatalf("expected deletedLWSUIDs length to be bounded below %d, got %d", maxDeletedDeploymentUID, gotLen)
		}
	})

	t.Run("non-nil empty Status.ClusterName clears assignedClusterName on eviction", func(t *testing.T) {
		s := newTestScraper(t, Config{}, nil, nil, nil)
		wl := &kueuev1beta2.Workload{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "wl-mk",
				Namespace: "ai-lab",
				UID:       "wl-uid-1",
				OwnerReferences: []metav1.OwnerReference{
					{APIVersion: "batch/v1", Kind: "Job", Name: "job-mk", Controller: ptr.To(true)},
				},
			},
			Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-main"},
			Status: kueuev1beta2.WorkloadStatus{
				ClusterName: ptr.To("worker-01"),
				Admission:   &kueuev1beta2.Admission{ClusterQueue: "cq-main"},
				Conditions: []metav1.Condition{{
					Type:               kueuev1beta2.WorkloadAdmitted,
					Status:             metav1.ConditionTrue,
					Reason:             "Admitted",
					LastTransitionTime: metav1.NewTime(t0),
				}},
			},
		}
		s.handleWorkloadWatchEventAt(watch.Added, wl, t0)

		evicted := wl.DeepCopy()
		evicted.Status.ClusterName = ptr.To("")
		evicted.Status.NominatedClusterNames = []string{"worker-02"}
		evicted.Status.Conditions = []metav1.Condition{
			{
				Type:               kueuev1beta2.WorkloadAdmitted,
				Status:             metav1.ConditionFalse,
				Reason:             "EvictedByPreemption",
				LastTransitionTime: metav1.NewTime(t0.Add(5 * time.Second)),
			},
			{
				Type:               kueuev1beta2.WorkloadEvicted,
				Status:             metav1.ConditionTrue,
				Reason:             kueuev1beta2.WorkloadEvictedByPreemption,
				LastTransitionTime: metav1.NewTime(t0.Add(5 * time.Second)),
			},
		}
		s.handleWorkloadWatchEventAt(watch.Modified, evicted, t0.Add(5*time.Second))

		s.mu.Lock()
		st := s.workloadStates["ai-lab/wl-mk"]
		mk := s.ownerMultiKueue["Job/ai-lab/job-mk"]
		s.mu.Unlock()
		if st.assignedClusterName != "" || mk.assignedClusterName != "" || !mk.assignedClusterCleared {
			t.Fatalf("expected assignedClusterName cleared on empty Status.ClusterName pointer, got st=%q mk=%+v", st.assignedClusterName, mk)
		}
	})
}

func TestParseKueueConfigurationYAMLTableDriven(t *testing.T) {
	tests := []struct {
		name            string
		rawYAML         string
		wantOK          bool
		wantFairShare   bool
		wantDisableWPR  bool
		wantHasSelector bool
		wantMKKeys      []string
		forbidMKKeys    []string
	}{
		{
			name:    "empty or non-Configuration rejected",
			rawYAML: "apiVersion: v1\nkind: ConfigMap\n",
			wantOK:  false,
		},
		{
			name: "v1beta1 omitted enable flags default off",
			rawYAML: `
apiVersion: config.kueue.x-k8s.io/v1beta1
kind: Configuration
fairSharing: {}
`,
			wantOK:         true,
			wantFairShare:  false,
			wantDisableWPR: true,
		},
		{
			name: "v1beta2 fairSharing and waitForPodsReady active without enable field and strips clusterProfile",
			rawYAML: `
apiVersion: config.kueue.x-k8s.io/v1beta2
kind: Configuration
fairSharing: {}
waitForPodsReady:
  timeout: 30s
managedJobsNamespaceSelector:
  matchLabels:
    team: ml
multiKueue:
  gcInterval: 10s
  origin: mk-prod
  clusterProfile:
    credentialsProviders:
      - name: secret-provider
clientConnection:
  qps: 100
`,
			wantOK:          true,
			wantFairShare:   true,
			wantDisableWPR:  false,
			wantHasSelector: true,
			wantMKKeys:      []string{"gcInterval", "origin"},
			forbidMKKeys:    []string{"clusterProfile"},
		},
		{
			name: "v1beta2 explicit empty managedJobsNamespaceSelector matches all namespaces",
			rawYAML: `
apiVersion: config.kueue.x-k8s.io/v1beta2
kind: Configuration
managedJobsNamespaceSelector: {}
`,
			wantOK:          true,
			wantHasSelector: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, sel, ok := parseKueueConfigurationYAML(tc.rawYAML)
			if ok != tc.wantOK {
				t.Fatalf("ok = %v, want %v (got=%v)", ok, tc.wantOK, got)
			}
			if !ok {
				return
			}
			if strings.Contains(tc.name, "empty managedJobsNamespaceSelector") {
				if sel == nil || !sel.Matches(labels.Set{"kubernetes.io/metadata.name": "kube-system"}) {
					t.Fatalf("expected explicit {} selector to match kube-system, got sel=%v", sel)
				}
			}
			_, hasFS := got["fairSharing"]
			if hasFS != tc.wantFairShare {
				t.Errorf("has fairSharing = %v, want %v (%+v)", hasFS, tc.wantFairShare, got)
			}
			fg, _ := got["featureGates"].(map[string]any)
			disWPR, _ := fg["DisableWaitForPodsReady"].(bool)
			if disWPR != tc.wantDisableWPR {
				t.Errorf("DisableWaitForPodsReady = %v, want %v (fg=%+v)", disWPR, tc.wantDisableWPR, fg)
			}
			if (sel != nil) != tc.wantHasSelector {
				t.Errorf("selector non-nil = %v, want %v", sel != nil, tc.wantHasSelector)
			}
			mk, _ := got["multiKueue"].(map[string]any)
			for _, k := range tc.wantMKKeys {
				if _, exists := mk[k]; !exists {
					t.Errorf("expected multiKueue key %q in %+v", k, mk)
				}
			}
			for _, k := range tc.forbidMKKeys {
				if _, exists := mk[k]; exists {
					t.Errorf("forbidden multiKueue key %q leaked in %+v", k, mk)
				}
			}
			if _, hasClientConn := got["clientConnection"]; hasClientConn {
				t.Errorf("expected clientConnection stripped, got %+v", got)
			}
		})
	}
}

func TestRunShutdownFlushDictionaryAndReadyMarkerRace(t *testing.T) {
	t0 := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	tmpDir := t.TempDir()
	outDir := filepath.Join(tmpDir, "out")
	dictPath := filepath.Join(tmpDir, "dict.txt")
	readyPath := filepath.Join(tmpDir, "ready.json")

	kubeClient := kubefake.NewSimpleClientset(
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team-alpha"}},
		&corev1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: "node-0"},
			Status:     corev1.NodeStatus{Capacity: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")}},
		},
	)
	kueueClient := kueuefake.NewSimpleClientset(
		&kueuev1beta2.Workload{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "wl-t0",
				Namespace:         "team-alpha",
				UID:               "wl-uid-t0",
				CreationTimestamp: metav1.NewTime(t0),
				OwnerReferences:   []metav1.OwnerReference{{APIVersion: "batch/v1", Kind: "Job", Name: "job-t0", Controller: ptr.To(true)}},
			},
			Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-alpha"},
			Status: kueuev1beta2.WorkloadStatus{
				Admission: &kueuev1beta2.Admission{ClusterQueue: "cq-alpha"},
				Conditions: []metav1.Condition{{
					Type:               kueuev1beta2.WorkloadAdmitted,
					Status:             metav1.ConditionTrue,
					Reason:             "Admitted",
					LastTransitionTime: metav1.NewTime(t0),
				}},
			},
		},
	)

	wlWatcher := watch.NewFake()
	kueueClient.PrependWatchReactor("workloads", func(action k8stesting.Action) (bool, watch.Interface, error) {
		return true, wlWatcher, nil
	})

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

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runErrCh := make(chan error, 1)
	go func() {
		runErrCh <- s.Run(ctx)
	}()

	// Wait for ReadyFile to be written once Phase A/B sync and initial watchers are ready.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(readyPath); err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	readyBytes, err := os.ReadFile(readyPath)
	if err != nil {
		cancel()
		<-runErrCh
		t.Fatalf("expected ReadyFile %s to be written: %v", readyPath, err)
	}
	var readyDoc struct {
		Ready       bool   `json:"ready"`
		ClusterName string `json:"clusterName"`
	}
	if err := json.Unmarshal(readyBytes, &readyDoc); err != nil || !readyDoc.Ready || readyDoc.ClusterName != "cluster-a" {
		cancel()
		<-runErrCh
		t.Fatalf("unexpected ReadyFile content: %s (err=%v)", readyBytes, err)
	}

	// Inject a post-t0 Admitted Workload via the live watch stream, then shut down.
	wlWatcher.Add(&kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "wl-live",
			Namespace:         "team-alpha",
			UID:               "wl-uid-live",
			CreationTimestamp: metav1.NewTime(t0.Add(time.Second)),
			OwnerReferences:   []metav1.OwnerReference{{APIVersion: "batch/v1", Kind: "Job", Name: "job-live", Controller: ptr.To(true)}},
		},
		Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-alpha"},
		Status: kueuev1beta2.WorkloadStatus{
			Admission: &kueuev1beta2.Admission{ClusterQueue: "cq-alpha"},
			Conditions: []metav1.Condition{{
				Type:               kueuev1beta2.WorkloadAdmitted,
				Status:             metav1.ConditionTrue,
				Reason:             "Admitted",
				LastTransitionTime: metav1.NewTime(t0.Add(time.Second)),
			}},
		},
	})
	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		s.mu.Lock()
		_, seenLive := s.workloadStates["team-alpha/wl-live"]
		s.mu.Unlock()
		if seenLive {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	cancel()
	if err := <-runErrCh; err != nil {
		t.Fatalf("Scraper.Run returned error on clean shutdown: %v", err)
	}

	execEvs := readJSONLines[ExecutionTimeEvent](t, mustReadFile(t, cfg.ExecutionTimeFile))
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
		t.Fatalf("expected 2 Admitted and 2 ScrapeEnded PartialExecution events on shutdown, got admitted=%d scrapeEnded=%d (%+v)",
			admittedCount, scrapeEndedCount, execEvs)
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

func TestSanitizeRayClusterSpecClearsKubeRayV18Fields(t *testing.T) {
	newSpec := func() rayv1.RayClusterSpec {
		return rayv1.RayClusterSpec{
			IdleTerminationOptions: &rayv1.IdleTerminationOptions{
				TimeoutSeconds: ptr.To(int32(300)),
			},
			HeadGroupSpec: rayv1.HeadGroupSpec{
				Template: corev1.PodTemplateSpec{
					Spec: corev1.PodSpec{
						Containers: []corev1.Container{{Name: "head", Image: testSecretImage}},
					},
				},
			},
			WorkerGroupSpecs: []rayv1.WorkerGroupSpec{
				{
					GroupName: "workers",
					ScaleStrategy: rayv1.ScaleStrategy{
						WorkersToDelete: []string{"leak-worker-pod-0"},
						ScaleGate:       []rayv1.ScaleGate{{Type: "leak-gate.example.com/hold"}},
					},
					LabelRefs: []rayv1.LabelRef{
						{
							Name: "leak-ray-label",
							ValueFrom: rayv1.LabelRefSource{
								NodeRef: rayv1.NodeFieldRef{
									FieldPath: "metadata.labels['leak-topology.example.com/rack']",
								},
							},
						},
					},
					Template: corev1.PodTemplateSpec{
						Spec: corev1.PodSpec{
							Containers: []corev1.Container{{Name: "worker", Image: testSecretImage}},
						},
					},
				},
			},
			HistoryServerOptions: &rayv1.HistoryServerOptions{
				CollectorOptions: &rayv1.CollectorOptions{
					Image: ptr.To(testSecretImage),
					SecurityContext: &corev1.SecurityContext{
						RunAsNonRoot: ptr.To(true),
						SELinuxOptions: &corev1.SELinuxOptions{
							User:  "leak_selinux_u",
							Level: "s0:c123,c456",
						},
						SeccompProfile: &corev1.SeccompProfile{
							Type:             corev1.SeccompProfileTypeLocalhost,
							LocalhostProfile: ptr.To("profiles/leak-seccomp.json"),
						},
						WindowsOptions: &corev1.WindowsSecurityContextOptions{
							GMSACredentialSpecName: ptr.To("leak-gmsa-spec"),
						},
					},
				},
			},
		}
	}

	cases := []struct {
		name     string
		sanitize func() map[string]any
	}{
		{
			name: "RayCluster",
			sanitize: func() map[string]any {
				spec := newSpec()
				return SanitizeRayCluster(&rayv1.RayCluster{
					ObjectMeta: metav1.ObjectMeta{Name: "rc-v18", Namespace: "ai-lab"},
					Spec:       spec,
				}, DefaultPauseImage, nil)
			},
		},
		{
			name: "RayJob",
			sanitize: func() map[string]any {
				spec := newSpec()
				return SanitizeRayJob(&rayv1.RayJob{
					ObjectMeta: metav1.ObjectMeta{Name: "rj-v18", Namespace: "ai-lab"},
					Spec:       rayv1.RayJobSpec{RayClusterSpec: &spec},
				}, DefaultPauseImage, nil)
			},
		},
	}

	forbidden := []string{
		"leak-",
		"leak_selinux",
		"scaleGate",
		"labelRefs",
		"seLinuxOptions",
		"windowsOptions",
		"localhostProfile",
	}
	required := []string{
		`"runAsNonRoot":true`,
		`"timeoutSeconds":300`,
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw, err := json.Marshal(tc.sanitize())
			if err != nil {
				t.Fatalf("json.Marshal(%s): %v", tc.name, err)
			}
			got := string(raw)
			for _, f := range forbidden {
				if strings.Contains(got, f) {
					t.Errorf("%s leaked %q in %s", tc.name, f, got)
				}
			}
			for _, req := range required {
				if !strings.Contains(got, req) {
					t.Errorf("%s missing expected %q in %s", tc.name, req, got)
				}
			}
		})
	}
}

func TestRayAPIFieldSetReviewedForSanitization(t *testing.T) {
	checks := []struct {
		typ  reflect.Type
		want []string
	}{
		{
			typ: reflect.TypeOf(rayv1.RayClusterSpec{}),
			want: []string{
				"AuthOptions",
				"AutoscalerOptions",
				"EnableInTreeAutoscaling",
				"GcsFaultToleranceOptions",
				"HeadGroupSpec",
				"HeadServiceAnnotations",
				"HistoryServerOptions",
				"IdleSuspend",
				"IdleTerminationOptions",
				"ManagedBy",
				"NetworkPolicy",
				"RayVersion",
				"Suspend",
				"TLSOptions",
				"UpgradeStrategy",
				"WorkerGroupSpecs",
			},
		},
		{
			typ: reflect.TypeOf(rayv1.HeadGroupSpec{}),
			want: []string{
				"EnableIngress",
				"HeadService",
				"IngressOptions",
				"Labels",
				"RayStartParams",
				"Resources",
				"ServiceType",
				"Template",
			},
		},
		{
			typ: reflect.TypeOf(rayv1.WorkerGroupSpec{}),
			want: []string{
				"GroupName",
				"IdleTimeoutSeconds",
				"LabelRefs",
				"Labels",
				"MaxReplicas",
				"MinReplicas",
				"NumOfHosts",
				"Priority",
				"RayStartParams",
				"Replicas",
				"Resources",
				"ScaleStrategy",
				"Suspend",
				"Template",
			},
		},
		{
			typ: reflect.TypeOf(rayv1.ScaleStrategy{}),
			want: []string{
				"ScaleGate",
				"WorkersToDelete",
			},
		},
		{
			typ: reflect.TypeOf(rayv1.AutoscalerOptions{}),
			want: []string{
				"Args",
				"Command",
				"Env",
				"EnvFrom",
				"IdleTimeoutSeconds",
				"Image",
				"ImagePullPolicy",
				"Resources",
				"SecurityContext",
				"UpscalingMode",
				"Version",
				"VolumeMounts",
			},
		},
		{
			typ:  reflect.TypeOf(rayv1.HistoryServerOptions{}),
			want: []string{"CollectorOptions"},
		},
		{
			typ: reflect.TypeOf(rayv1.CollectorOptions{}),
			want: []string{
				"Env",
				"Image",
				"ImagePullPolicy",
				"Resources",
				"SecurityContext",
			},
		},
		{
			typ: reflect.TypeOf(rayv1.AuthOptions{}),
			want: []string{
				"EnableK8sTokenAuth",
				"Mode",
				"SecretName",
			},
		},
		{
			typ:  reflect.TypeOf(rayv1.TLSOptions{}),
			want: []string{"Enabled"},
		},
		{
			typ: reflect.TypeOf(rayv1.IdleTerminationOptions{}),
			want: []string{
				"Policy",
				"TimeoutSeconds",
			},
		},
		{
			typ: reflect.TypeOf(rayv1.RayJobSpec{}),
			want: []string{
				"ActiveDeadlineSeconds",
				"BackoffLimit",
				"ClusterSelector",
				"DeletionStrategy",
				"Entrypoint",
				"EntrypointNumCpus",
				"EntrypointNumGpus",
				"EntrypointResources",
				"JobId",
				"ManagedBy",
				"Metadata",
				"PreRunningDeadlineSeconds",
				"RayClusterSpec",
				"RuntimeEnvYAML",
				"ShutdownAfterJobFinishes",
				"SubmissionMode",
				"SubmitterConfig",
				"SubmitterPodTemplate",
				"Suspend",
				"TTLSecondsAfterFinished",
			},
		},
		{
			typ:  reflect.TypeOf(rayv1.SubmitterConfig{}),
			want: []string{"BackoffLimit"},
		},
		{
			typ: reflect.TypeOf(rayv1.DeletionStrategy{}),
			want: []string{
				"DeletionRules",
				"OnFailure",
				"OnSuccess",
			},
		},
	}

	for _, tc := range checks {
		t.Run(tc.typ.Name(), func(t *testing.T) {
			got := make([]string, 0, tc.typ.NumField())
			for i := 0; i < tc.typ.NumField(); i++ {
				got = append(got, tc.typ.Field(i).Name)
			}
			sort.Strings(got)
			want := append([]string(nil), tc.want...)
			sort.Strings(want)
			if !slices.Equal(got, want) {
				t.Errorf("KubeRay API changed: review the new fields in sanitizeRayClusterSpec / SanitizeRayJob for sensitive content, then update this list (got=%v want=%v)", got, want)
			}
		})
	}
}

func TestNamespaceScopeSelectorTableDriven(t *testing.T) {
	mustSel := func(t *testing.T, ls *metav1.LabelSelector) labels.Selector {
		t.Helper()
		sel, err := metav1.LabelSelectorAsSelector(ls)
		if err != nil {
			t.Fatalf("LabelSelectorAsSelector: %v", err)
		}
		return sel
	}

	tests := []struct {
		name           string
		cfg            Config
		explicitSel    labels.Selector
		cachedLabels   map[string]map[string]string
		preLatched     map[string]bool
		ns             string
		wantInScope    bool
		wantLatched    bool
		afterRelabelNS map[string]string
		wantAfter      bool
	}{
		{
			name:        "default excludes kube-system",
			ns:          "kube-system",
			wantInScope: false,
			wantLatched: false,
		},
		{
			name:        "default excludes default kueue-system",
			ns:          "kueue-system",
			wantInScope: false,
			wantLatched: false,
		},
		{
			name:        "default includes regular namespace without cached labels",
			ns:          "team-a",
			wantInScope: true,
			wantLatched: true,
		},
		{
			name:        "custom KueueNamespace excludes kube-system and custom namespace",
			cfg:         Config{KueueNamespace: "kueue-custom"},
			ns:          "kueue-custom",
			wantInScope: false,
			wantLatched: false,
		},
		{
			name:        "custom KueueNamespace includes kueue-system",
			cfg:         Config{KueueNamespace: "kueue-custom"},
			ns:          "kueue-system",
			wantInScope: true,
			wantLatched: true,
		},
		{
			name:        "DisableKueueConfig with empty KueueNamespace still excludes kueue-system",
			cfg:         Config{DisableKueueConfig: true},
			ns:          "kueue-system",
			wantInScope: false,
			wantLatched: false,
		},
		{
			name:        "explicit empty selector matches everything including kube-system",
			explicitSel: mustSel(t, &metav1.LabelSelector{}),
			ns:          "kube-system",
			wantInScope: true,
			wantLatched: true,
		},
		{
			name:        "explicit matchLabels includes matching namespace",
			explicitSel: mustSel(t, &metav1.LabelSelector{MatchLabels: map[string]string{"team": "ai"}}),
			cachedLabels: map[string]map[string]string{
				"ai-ns": {"kubernetes.io/metadata.name": "ai-ns", "team": "ai"},
			},
			ns:          "ai-ns",
			wantInScope: true,
			wantLatched: true,
		},
		{
			name:        "explicit matchLabels excludes non-matching namespace",
			explicitSel: mustSel(t, &metav1.LabelSelector{MatchLabels: map[string]string{"team": "ai"}}),
			cachedLabels: map[string]map[string]string{
				"other-ns": {"kubernetes.io/metadata.name": "other-ns", "team": "other"},
			},
			ns:          "other-ns",
			wantInScope: false,
			wantLatched: false,
		},
		{
			name: "explicit NotIn with uncached namespace returns false and does not latch",
			explicitSel: mustSel(t, &metav1.LabelSelector{
				MatchExpressions: []metav1.LabelSelectorRequirement{{
					Key:      "kueue.x-k8s.io/exclude",
					Operator: metav1.LabelSelectorOpNotIn,
					Values:   []string{"true"},
				}},
			}),
			ns:             "uncached-ns",
			wantInScope:    false,
			wantLatched:    false,
			afterRelabelNS: map[string]string{"kubernetes.io/metadata.name": "uncached-ns"},
			wantAfter:      true,
		},
		{
			name:        "latched namespace stays in scope even if labels later exclude it",
			explicitSel: mustSel(t, &metav1.LabelSelector{MatchLabels: map[string]string{"team": "ai"}}),
			preLatched:  map[string]bool{"sticky-ns": true},
			cachedLabels: map[string]map[string]string{
				"sticky-ns": {"kubernetes.io/metadata.name": "sticky-ns", "team": "other"},
			},
			ns:             "sticky-ns",
			wantInScope:    true,
			wantLatched:    true,
			afterRelabelNS: map[string]string{"kubernetes.io/metadata.name": "sticky-ns"},
			wantAfter:      true,
		},
		{
			name:        "empty namespace returns true without latching",
			ns:          "",
			wantInScope: true,
			wantLatched: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			s := newTestScraper(t, tc.cfg, nil, nil, nil)
			s.mu.Lock()
			s.managedJobsNamespaceSelector = tc.explicitSel
			if tc.cachedLabels != nil {
				s.namespaceLabels = tc.cachedLabels
			}
			for k, v := range tc.preLatched {
				s.inScopeNamespaces[k] = v
			}
			got := s.isNamespaceInScopeLocked(tc.ns)
			latched := s.inScopeNamespaces[tc.ns]
			s.mu.Unlock()
			if got != tc.wantInScope {
				t.Errorf("isNamespaceInScopeLocked(%q) = %v, want %v", tc.ns, got, tc.wantInScope)
			}
			if latched != tc.wantLatched {
				t.Errorf("inScopeNamespaces[%q] = %v, want %v", tc.ns, latched, tc.wantLatched)
			}
			if tc.afterRelabelNS != nil {
				s.mu.Lock()
				s.namespaceLabels[tc.ns] = tc.afterRelabelNS
				gotAfter := s.isNamespaceInScopeLocked(tc.ns)
				s.mu.Unlock()
				if gotAfter != tc.wantAfter {
					t.Errorf("after relabel isNamespaceInScopeLocked(%q) = %v, want %v", tc.ns, gotAfter, tc.wantAfter)
				}
			}
		})
	}
}

func TestNamespaceScopeLazyLabelFetch(t *testing.T) {
	t.Run("explicit label selector fetches missing namespace once", func(t *testing.T) {
		kubeClient := kubefake.NewSimpleClientset(
			&corev1.Namespace{
				ObjectMeta: metav1.ObjectMeta{
					Name:   "lazy-in",
					Labels: map[string]string{"kubernetes.io/metadata.name": "lazy-in"},
				},
			},
			&corev1.Namespace{
				ObjectMeta: metav1.ObjectMeta{
					Name:   "lazy-out",
					Labels: map[string]string{"kubernetes.io/metadata.name": "lazy-out", "kueue.x-k8s.io/exclude": "true"},
				},
			},
		)
		s := newTestScraper(t, Config{}, kubeClient, nil, nil)
		sel, err := metav1.LabelSelectorAsSelector(&metav1.LabelSelector{
			MatchExpressions: []metav1.LabelSelectorRequirement{{
				Key:      "kueue.x-k8s.io/exclude",
				Operator: metav1.LabelSelectorOpNotIn,
				Values:   []string{"true"},
			}},
		})
		if err != nil {
			t.Fatalf("selector: %v", err)
		}
		s.mu.Lock()
		s.managedJobsNamespaceSelector = sel
		s.mu.Unlock()

		if !s.namespaceInScope("lazy-in") {
			t.Fatalf("expected lazy-in to be in scope after lazy fetch")
		}
		if s.namespaceInScope("lazy-out") {
			t.Fatalf("expected lazy-out to be out of scope after lazy fetch")
		}
		// Repeated calls must hit the cache/latch, not the apiserver.
		_ = s.namespaceInScope("lazy-in")
		_ = s.namespaceInScope("lazy-out")

		var getNSCount int
		for _, act := range kubeClient.Actions() {
			if act.GetVerb() == "get" && act.GetResource().Resource == "namespaces" {
				getNSCount++
			}
		}
		if getNSCount != 2 {
			t.Fatalf("expected 2 lazy namespace get actions (one per uncached namespace), got %d", getNSCount)
		}
	})

	t.Run("default selector performs zero namespace get actions", func(t *testing.T) {
		kubeClient := kubefake.NewSimpleClientset(&corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{Name: "default"},
		})
		s := newTestScraper(t, Config{}, kubeClient, nil, nil)
		if !s.namespaceInScope("default") {
			t.Fatalf("expected default to be in scope")
		}
		if s.namespaceInScope("kube-system") {
			t.Fatalf("expected kube-system to be out of scope")
		}
		for _, act := range kubeClient.Actions() {
			if act.GetVerb() == "get" && act.GetResource().Resource == "namespaces" {
				t.Fatalf("unexpected namespace get action under default selector: %+v", act)
			}
		}
	})

	t.Run("concurrent callers share single in-flight namespace get", func(t *testing.T) {
		kubeClient := kubefake.NewSimpleClientset(&corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				Name:   "concurrent-ns",
				Labels: map[string]string{"kubernetes.io/metadata.name": "concurrent-ns"},
			},
		})
		firstStarted := make(chan struct{})
		releaseGet := make(chan struct{})
		var gateOnce sync.Once
		kubeClient.PrependReactor("get", "namespaces", func(act k8stesting.Action) (bool, runtime.Object, error) {
			gateOnce.Do(func() { close(firstStarted) })
			<-releaseGet
			return false, nil, nil
		})

		s := newTestScraper(t, Config{}, kubeClient, nil, nil)
		sel, err := metav1.LabelSelectorAsSelector(&metav1.LabelSelector{
			MatchExpressions: []metav1.LabelSelectorRequirement{{
				Key:      "kueue.x-k8s.io/exclude",
				Operator: metav1.LabelSelectorOpNotIn,
				Values:   []string{"true"},
			}},
		})
		if err != nil {
			t.Fatalf("selector: %v", err)
		}
		s.mu.Lock()
		s.managedJobsNamespaceSelector = sel
		s.mu.Unlock()

		var wg sync.WaitGroup
		results := make([]bool, 2)
		wg.Add(2)
		go func() {
			defer wg.Done()
			results[0] = s.namespaceInScope("concurrent-ns")
		}()
		<-firstStarted
		go func() {
			defer wg.Done()
			results[1] = s.namespaceInScope("concurrent-ns")
		}()
		// Give the second goroutine a brief moment to block on the singleflight channel before releasing.
		time.Sleep(30 * time.Millisecond)
		close(releaseGet)
		wg.Wait()

		if !results[0] || !results[1] {
			t.Fatalf("expected both concurrent callers to see concurrent-ns in scope, got %v", results)
		}
		var getNSCount int
		for _, act := range kubeClient.Actions() {
			if act.GetVerb() == "get" && act.GetResource().Resource == "namespaces" {
				getNSCount++
			}
		}
		if getNSCount != 1 {
			t.Fatalf("expected 1 singleflight namespace get action, got %d", getNSCount)
		}
	})
}

func TestRunExcludesOutOfScopeNamespacesAndAggregatesNodeUsage(t *testing.T) {
	t0 := metav1.NewTime(time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC))

	kueueCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: DefaultKueueConfigMapName, Namespace: DefaultKueueNamespace},
		Data: map[string]string{
			"controller_manager_config.yaml": `apiVersion: config.kueue.x-k8s.io/v1beta2
kind: Configuration
managedJobsNamespaceSelector:
  matchExpressions:
    - key: kubernetes.io/metadata.name
      operator: NotIn
      values: ["kube-system", "kueue-system"]
    - key: kueue.x-k8s.io/exclude
      operator: NotIn
      values: ["true"]
`,
		},
	}

	nsTeamA := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team-a"}}
	nsExcluded := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "excluded-ns", Labels: map[string]string{"kueue.x-k8s.io/exclude": "true"}}}
	nsKubeSys := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "kube-system"}}
	nsKueueSys := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "kueue-system"}}
	nsInfra := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "infra-pods"}}

	nodeA := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-a"},
		Status: corev1.NodeStatus{
			Capacity:    corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("8"), corev1.ResourceMemory: resource.MustParse("16Gi")},
			Allocatable: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("8"), corev1.ResourceMemory: resource.MustParse("16Gi")},
		},
	}
	nodeB := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-b"},
		Status: corev1.NodeStatus{
			Capacity:    corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("8"), corev1.ResourceMemory: resource.MustParse("16Gi")},
			Allocatable: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("8"), corev1.ResourceMemory: resource.MustParse("16Gi")},
		},
	}

	teamJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "inscope-job",
			Namespace:         "team-a",
			UID:               "uid-team-job",
			CreationTimestamp: t0,
			Labels:            map[string]string{KueueQueueLabel: "team-lq"},
		},
		Spec: batchv1.JobSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: DefaultPauseImage}}}}},
	}
	teamPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "inscope-pod", Namespace: "team-a", UID: "uid-team-pod", CreationTimestamp: t0},
		Spec: corev1.PodSpec{
			NodeName: "node-a",
			Containers: []corev1.Container{{
				Name:      "c",
				Image:     DefaultPauseImage,
				Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("500m")}},
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	excludedJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "excluded-job",
			Namespace:         "excluded-ns",
			UID:               "uid-excl-job",
			CreationTimestamp: t0,
			Labels:            map[string]string{KueueQueueLabel: "excluded-lq"},
		},
		Spec: batchv1.JobSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: DefaultPauseImage}}}}},
	}
	excludedPodA := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "excluded-pod-a", Namespace: "excluded-ns", UID: "uid-excl-pod-a", CreationTimestamp: t0},
		Spec: corev1.PodSpec{
			NodeName: "node-a",
			Containers: []corev1.Container{{
				Name:      "c",
				Image:     DefaultPauseImage,
				Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("200m"), corev1.ResourceMemory: resource.MustParse("256Mi")}},
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	kubeSysPodA := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "kube-sys-pod-a", Namespace: "kube-system", UID: "uid-ks-pod-a", CreationTimestamp: t0},
		Spec: corev1.PodSpec{
			NodeName: "node-a",
			Containers: []corev1.Container{{
				Name:      "c",
				Image:     DefaultPauseImage,
				Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("300m"), corev1.ResourceMemory: resource.MustParse("128Mi")}},
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	excludedPodB := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "excluded-pod-b", Namespace: "excluded-ns", UID: "uid-excl-pod-b", CreationTimestamp: t0},
		Spec: corev1.PodSpec{
			NodeName: "node-b",
			Containers: []corev1.Container{{
				Name:      "c",
				Image:     DefaultPauseImage,
				Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}},
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}

	teamLQ := &kueuev1beta2.LocalQueue{
		ObjectMeta: metav1.ObjectMeta{Name: "team-lq", Namespace: "team-a"},
		Spec:       kueuev1beta2.LocalQueueSpec{ClusterQueue: "cq-main"},
	}
	excludedLQ := &kueuev1beta2.LocalQueue{
		ObjectMeta: metav1.ObjectMeta{Name: "excluded-lq", Namespace: "excluded-ns"},
		Spec:       kueuev1beta2.LocalQueueSpec{ClusterQueue: "cq-main"},
	}
	teamWl := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "inscope-wl",
			Namespace:         "team-a",
			UID:               "uid-team-wl",
			CreationTimestamp: t0,
			OwnerReferences:   []metav1.OwnerReference{{APIVersion: "batch/v1", Kind: "Job", Name: "inscope-job", Controller: ptr.To(true)}},
		},
		Spec: kueuev1beta2.WorkloadSpec{QueueName: "team-lq"},
		Status: kueuev1beta2.WorkloadStatus{
			Admission: &kueuev1beta2.Admission{ClusterQueue: "cq-main"},
			Conditions: []metav1.Condition{{
				Type:               kueuev1beta2.WorkloadAdmitted,
				Status:             metav1.ConditionTrue,
				Reason:             "Admitted",
				LastTransitionTime: t0,
			}},
		},
	}
	excludedWl := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "excluded-wl",
			Namespace:         "excluded-ns",
			UID:               "uid-excl-wl",
			CreationTimestamp: t0,
			OwnerReferences:   []metav1.OwnerReference{{APIVersion: "batch/v1", Kind: "Job", Name: "excluded-job", Controller: ptr.To(true)}},
		},
		Spec: kueuev1beta2.WorkloadSpec{QueueName: "excluded-lq"},
		Status: kueuev1beta2.WorkloadStatus{
			Admission: &kueuev1beta2.Admission{ClusterQueue: "cq-main"},
			Conditions: []metav1.Condition{{
				Type:               kueuev1beta2.WorkloadAdmitted,
				Status:             metav1.ConditionTrue,
				Reason:             "Admitted",
				LastTransitionTime: t0,
			}},
		},
	}

	kubeClient := kubefake.NewSimpleClientset(
		kueueCM, nsTeamA, nsExcluded, nsKubeSys, nsKueueSys, nsInfra,
		nodeA, nodeB, teamJob, teamPod, excludedJob, excludedPodA, kubeSysPodA, excludedPodB,
	)
	kueueClient := kueuefake.NewSimpleClientset(teamLQ, excludedLQ, teamWl, excludedWl)
	jobsetClient := jobsetfake.NewSimpleClientset()

	tmpDir := t.TempDir()
	readyFile := filepath.Join(tmpDir, "ready.json")
	cfg := Config{
		Interval:          5 * time.Second,
		InfraFile:         filepath.Join(tmpDir, "infra.json"),
		WorkflowsFile:     filepath.Join(tmpDir, "workflows.json"),
		ExecutionTimeFile: filepath.Join(tmpDir, "execution-time.json"),
		ReadyFile:         readyFile,
	}
	infraLog, err := NewJSONEventLog(cfg.InfraFile)
	if err != nil {
		t.Fatalf("NewJSONEventLog infra: %v", err)
	}
	wfLog, err := NewJSONEventLog(cfg.WorkflowsFile)
	if err != nil {
		t.Fatalf("NewJSONEventLog workflows: %v", err)
	}
	execLog, err := NewJSONEventLog(cfg.ExecutionTimeFile)
	if err != nil {
		t.Fatalf("NewJSONEventLog exec: %v", err)
	}
	s := NewScraper(cfg, kubeClient, kueueClient, jobsetClient, nil, infraLog, wfLog, execLog)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runDone := make(chan error, 1)
	go func() { runDone <- s.Run(ctx) }()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(readyFile); err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	if err := <-runDone; err != nil {
		t.Fatalf("Scraper.Run returned error: %v", err)
	}

	rawInfra := string(mustReadFile(t, cfg.InfraFile))
	rawWf := string(mustReadFile(t, cfg.WorkflowsFile))
	rawExec := string(mustReadFile(t, cfg.ExecutionTimeFile))

	for _, forbidden := range []string{"excluded-ns", "excluded-job", "excluded-wl", "excluded-lq", "excluded-pod-a", "excluded-pod-b", "kube-sys-pod-a"} {
		for fname, content := range map[string]string{"infra.json": rawInfra, "workflows.json": rawWf, "execution-time.json": rawExec} {
			if strings.Contains(content, forbidden) {
				t.Errorf("%s leaked out-of-scope token %q:\n%s", fname, forbidden, content)
			}
		}
	}

	infraEvents := readJSONLines[map[string]any](t, []byte(rawInfra))
	seenNS := map[string]bool{}
	seenLQ := map[string]bool{}
	podsByName := map[string]map[string]any{}
	for _, ev := range infraEvents {
		pl := ev["payload"].(map[string]any)
		switch pl["kind"] {
		case "Namespace":
			meta := pl["metadata"].(map[string]any)
			seenNS[meta["name"].(string)] = true
		case "LocalQueue":
			meta := pl["metadata"].(map[string]any)
			seenLQ[meta["namespace"].(string)+"/"+meta["name"].(string)] = true
		case "Pod":
			if ev["eventType"] == string(EventNew) {
				podsByName[pl["name"].(string)] = pl
			}
		}
	}
	if !seenNS["team-a"] || seenNS["kube-system"] || seenNS["kueue-system"] || seenNS["excluded-ns"] {
		t.Errorf("unexpected scraped Namespaces: %+v", seenNS)
	}
	if !seenLQ["team-a/team-lq"] || seenLQ["excluded-ns/excluded-lq"] {
		t.Errorf("unexpected scraped LocalQueues: %+v", seenLQ)
	}
	if podsByName["inscope-pod"] == nil {
		t.Errorf("missing inscope-pod in infra.json")
	}

	aggA := podsByName["unmanaged-pods-node-a"]
	if aggA == nil {
		t.Fatalf("missing aggregate pod record for node-a")
	}
	if aggA["namespace"] != "infra-pods" || aggA["placement"] != "node-a" || aggA["aggregatedPodCount"] != float64(2) {
		t.Errorf("unexpected node-a aggregate: %+v", aggA)
	}
	reqsA := aggA["resourceRequest"].(map[string]any)
	if reqsA["cpu"] != "500m" || reqsA["memory"] != "384Mi" {
		t.Errorf("unexpected node-a aggregate requests: %+v", reqsA)
	}
	for _, forbiddenField := range []string{"schedulingTime", "workloadName", "ownerKind", "ownerName", "podSetName"} {
		if _, ok := aggA[forbiddenField]; ok {
			t.Errorf("aggregate pod must omit %q: %+v", forbiddenField, aggA)
		}
	}

	aggB := podsByName["unmanaged-pods-node-b"]
	if aggB == nil || aggB["aggregatedPodCount"] != float64(1) || aggB["placement"] != "node-b" {
		t.Errorf("unexpected node-b aggregate: %+v", aggB)
	}
	reqsB := aggB["resourceRequest"].(map[string]any)
	if reqsB["cpu"] != "1" || reqsB["memory"] != "1Gi" {
		t.Errorf("unexpected node-b aggregate requests: %+v", reqsB)
	}

	if !strings.Contains(rawWf, "inscope-job") {
		t.Errorf("expected inscope-job in workflows.json, got:\n%s", rawWf)
	}
	if !strings.Contains(rawExec, "inscope-wl") {
		t.Errorf("expected inscope-wl in execution-time.json, got:\n%s", rawExec)
	}
}

func TestUnmanagedNodeAggregateLifecycleAndNoDoubleCounting(t *testing.T) {
	s := newTestScraper(t, Config{}, nil, nil, nil)
	t1 := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	t2 := t1.Add(10 * time.Second)
	t3 := t1.Add(20 * time.Second)
	t4 := t1.Add(30 * time.Second)
	t5 := t1.Add(40 * time.Second)

	mkSysPod := func(name, uid, node, cpu, mem string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "kube-system", UID: k8stypes.UID(uid), ResourceVersion: "1"},
			Spec: corev1.PodSpec{
				NodeName: node,
				Containers: []corev1.Container{{
					Name:      "c",
					Image:     DefaultPauseImage,
					Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu), corev1.ResourceMemory: resource.MustParse(mem)}},
				}},
			},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}
	}

	p1 := mkSysPod("sys-1", "uid-1", "n1", "100m", "128Mi")
	p2 := mkSysPod("sys-2", "uid-2", "n1", "200m", "256Mi")

	// 1. Add sys-1 -> flush emits New.
	s.handlePodWatchEventAt(watch.Added, p1, t1, false)
	s.flushUnmanagedNodeUsage(t1)

	// 2. Add sys-2 -> flush emits Update with summed requests & count=2.
	s.handlePodWatchEventAt(watch.Added, p2, t2, false)
	s.flushUnmanagedNodeUsage(t2)

	// 3. Flush again with no change -> no event.
	s.flushUnmanagedNodeUsage(t2.Add(time.Second))

	// 4. Stale Deleted for sys-1 with mismatched UID must not remove sys-1.
	staleP1 := p1.DeepCopy()
	staleP1.UID = "uid-old"
	s.handlePodWatchEventAt(watch.Deleted, staleP1, t2.Add(2*time.Second), false)
	s.flushUnmanagedNodeUsage(t2.Add(2 * time.Second))

	// 5. Real Deleted for sys-1 -> flush emits Update with count=1 and sys-2 requests.
	s.handlePodWatchEventAt(watch.Deleted, p1, t3, false)
	s.flushUnmanagedNodeUsage(t3)

	// 6. List-path rebuild with same active pod p2 must not double-count or emit a spurious Update.
	s.scrapeScheduledAndRunningPodsWithSnapshot(context.Background(), t4, t4, 1, []corev1.Pod{*p2})

	// 7. Deleted sys-2 -> flush emits Deleted with deletionTime.
	s.handlePodWatchEventAt(watch.Deleted, p2, t5, false)
	s.flushUnmanagedNodeUsage(t5)
	s.flushUnmanagedNodeUsage(t5.Add(time.Second))

	evs := readJSONLines[map[string]any](t, mustReadFile(t, s.cfg.InfraFile))
	if len(evs) != 4 {
		t.Fatalf("expected 4 lifecycle events (New, Update, Update, Deleted), got %d:\n%+v", len(evs), evs)
	}
	wantTypes := []string{string(EventNew), string(EventUpdate), string(EventUpdate), string(EventDeleted)}
	wantCounts := []float64{1, 2, 1, 1}
	wantCPUs := []string{"100m", "300m", "200m", "200m"}
	for i, ev := range evs {
		pl := ev["payload"].(map[string]any)
		if ev["eventType"] != wantTypes[i] {
			t.Errorf("event[%d] type = %v, want %s", i, ev["eventType"], wantTypes[i])
		}
		if pl["aggregatedPodCount"] != wantCounts[i] {
			t.Errorf("event[%d] count = %v, want %v", i, pl["aggregatedPodCount"], wantCounts[i])
		}
		reqs := pl["resourceRequest"].(map[string]any)
		if reqs["cpu"] != wantCPUs[i] {
			t.Errorf("event[%d] cpu = %v, want %s", i, reqs["cpu"], wantCPUs[i])
		}
		if i < 3 {
			if _, hasDel := pl["deletionTime"]; hasDel {
				t.Errorf("event[%d] unexpectedly set deletionTime", i)
			}
		} else if pl["deletionTime"] == nil {
			t.Errorf("Deleted event missing deletionTime: %+v", pl)
		}
	}
}

func TestNamespaceEnteringScopeTransitionsPodFromAggregateToPerPod(t *testing.T) {
	kubeClient := kubefake.NewSimpleClientset()
	s := newTestScraper(t, Config{}, kubeClient, nil, nil)
	sel, err := metav1.LabelSelectorAsSelector(&metav1.LabelSelector{MatchLabels: map[string]string{"env": "prod"}})
	if err != nil {
		t.Fatalf("selector: %v", err)
	}
	s.mu.Lock()
	s.managedJobsNamespaceSelector = sel
	s.namespaceLabels["team-enter"] = map[string]string{"kubernetes.io/metadata.name": "team-enter", "env": "staging"}
	s.mu.Unlock()

	t0 := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	t1 := t0.Add(15 * time.Second)
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "p1", Namespace: "team-enter", UID: "uid-p1", ResourceVersion: "1", CreationTimestamp: metav1.NewTime(t0)},
		Spec: corev1.PodSpec{
			NodeName: "n1",
			Containers: []corev1.Container{{
				Name:      "c",
				Image:     DefaultPauseImage,
				Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("250m")}},
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}

	// Initially out of scope: aggregate emitted, no per-pod record.
	s.scrapeScheduledAndRunningPodsWithSnapshot(context.Background(), t0, t0, 1, []corev1.Pod{*pod})

	// Namespace label flips to env=prod, then Pod update arrives and aggregate flushes.
	s.mu.Lock()
	s.namespaceLabels["team-enter"] = map[string]string{"kubernetes.io/metadata.name": "team-enter", "env": "prod"}
	s.mu.Unlock()
	podMod := pod.DeepCopy()
	podMod.ResourceVersion = "2"
	s.handlePodWatchEventAt(watch.Modified, podMod, t1, false)
	s.flushUnmanagedNodeUsage(t1)

	evs := readJSONLines[map[string]any](t, mustReadFile(t, s.cfg.InfraFile))
	var aggNew, aggDel, podNew int
	for _, ev := range evs {
		pl := ev["payload"].(map[string]any)
		if pl["kind"] != "Pod" {
			continue
		}
		switch pl["name"] {
		case "unmanaged-pods-n1":
			if ev["eventType"] == string(EventNew) {
				aggNew++
			} else if ev["eventType"] == string(EventDeleted) {
				aggDel++
			}
		case "p1":
			if ev["eventType"] == string(EventNew) {
				podNew++
			}
		}
	}
	if aggNew != 1 || aggDel != 1 || podNew != 1 {
		t.Fatalf("expected aggregate New(1), Deleted(1), and per-pod p1 New(1); got aggNew=%d aggDel=%d podNew=%d\nevs=%+v", aggNew, aggDel, podNew, evs)
	}
}

func TestUnmanagedNodeAggregateFullAnonymization(t *testing.T) {
	t0 := metav1.NewTime(time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC))
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "secret-node-name"},
		Status: corev1.NodeStatus{
			Capacity:    corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")},
			Allocatable: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")},
		},
	}
	sysPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "sys-daemon", Namespace: "kube-system", UID: "uid-sys", CreationTimestamp: t0},
		Spec: corev1.PodSpec{
			NodeName: "secret-node-name",
			Containers: []corev1.Container{{
				Name:      "c",
				Image:     DefaultPauseImage,
				Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("200m")}},
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}

	kubeClient := kubefake.NewSimpleClientset(
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "infra-pods"}},
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "kube-system"}},
		node,
		sysPod,
	)
	tmpDir := t.TempDir()
	readyFile := filepath.Join(tmpDir, "ready.json")
	saltSum := sha256.Sum256([]byte("test-salt-unmanaged-agg"))
	cfg := Config{
		Interval:          5 * time.Second,
		HashNames:         true,
		FullAnonymization: true,
		HashSalt:          saltSum[:],
		InfraFile:         filepath.Join(tmpDir, "infra.json"),
		WorkflowsFile:     filepath.Join(tmpDir, "workflows.json"),
		ExecutionTimeFile: filepath.Join(tmpDir, "execution-time.json"),
		ReadyFile:         readyFile,
	}
	infraLog, err := NewJSONEventLog(cfg.InfraFile)
	if err != nil {
		t.Fatalf("NewJSONEventLog infra: %v", err)
	}
	wfLog, err := NewJSONEventLog(cfg.WorkflowsFile)
	if err != nil {
		t.Fatalf("NewJSONEventLog workflows: %v", err)
	}
	execLog, err := NewJSONEventLog(cfg.ExecutionTimeFile)
	if err != nil {
		t.Fatalf("NewJSONEventLog exec: %v", err)
	}
	s := NewScraper(cfg, kubeClient, kueuefake.NewSimpleClientset(), jobsetfake.NewSimpleClientset(), nil, infraLog, wfLog, execLog)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runDone := make(chan error, 1)
	go func() { runDone <- s.Run(ctx) }()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(readyFile); err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	if err := <-runDone; err != nil {
		t.Fatalf("Scraper.Run returned error: %v", err)
	}

	rawInfra := string(mustReadFile(t, cfg.InfraFile))
	if strings.Contains(rawInfra, "secret-node-name") {
		t.Fatalf("raw node name leaked in infra.json:\n%s", rawInfra)
	}

	infraEvents := readJSONLines[map[string]any](t, []byte(rawInfra))
	var anonNodeName string
	var aggPod map[string]any
	for _, ev := range infraEvents {
		pl := ev["payload"].(map[string]any)
		switch pl["kind"] {
		case "Node":
			anonNodeName = (pl["metadata"].(map[string]any))["name"].(string)
		case "Pod":
			aggPod = pl
		}
	}
	if anonNodeName == "" || anonNodeName == "secret-node-name" {
		t.Fatalf("expected anonymized Node name, got %q", anonNodeName)
	}
	if aggPod == nil {
		t.Fatalf("missing aggregate pod record in infra.json")
	}
	if aggPod["placement"] != anonNodeName || aggPod["name"] != "unmanaged-pods-"+anonNodeName || aggPod["namespace"] != "infra-pods" {
		t.Errorf("unexpected anonymized aggregate pod record (want node %q): %+v", anonNodeName, aggPod)
	}
}

func TestRunShutdownFlushesPendingUnmanagedNodeAggregate(t *testing.T) {
	t0 := metav1.NewTime(time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC))
	p1 := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "sys-1", Namespace: "kube-system", UID: "uid-1", ResourceVersion: "1", CreationTimestamp: t0},
		Spec: corev1.PodSpec{
			NodeName: "n1",
			Containers: []corev1.Container{{
				Name:      "c",
				Image:     DefaultPauseImage,
				Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m")}},
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	p2 := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "sys-2", Namespace: "kube-system", UID: "uid-2", ResourceVersion: "2", CreationTimestamp: t0},
		Spec: corev1.PodSpec{
			NodeName: "n1",
			Containers: []corev1.Container{{
				Name:      "c",
				Image:     DefaultPauseImage,
				Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("200m")}},
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}

	kubeClient := kubefake.NewSimpleClientset(
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "kube-system"}},
		&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n1"}},
		p1,
	)
	podWatcher := watch.NewFake()
	kubeClient.PrependWatchReactor("pods", k8stesting.DefaultWatchReactor(podWatcher, nil))

	tmpDir := t.TempDir()
	readyFile := filepath.Join(tmpDir, "ready.json")
	cfg := Config{
		Interval:          time.Hour,
		InfraFile:         filepath.Join(tmpDir, "infra.json"),
		WorkflowsFile:     filepath.Join(tmpDir, "workflows.json"),
		ExecutionTimeFile: filepath.Join(tmpDir, "execution-time.json"),
		ReadyFile:         readyFile,
	}
	infraLog, err := NewJSONEventLog(cfg.InfraFile)
	if err != nil {
		t.Fatalf("NewJSONEventLog infra: %v", err)
	}
	wfLog, err := NewJSONEventLog(cfg.WorkflowsFile)
	if err != nil {
		t.Fatalf("NewJSONEventLog workflows: %v", err)
	}
	execLog, err := NewJSONEventLog(cfg.ExecutionTimeFile)
	if err != nil {
		t.Fatalf("NewJSONEventLog exec: %v", err)
	}
	s := NewScraper(cfg, kubeClient, kueuefake.NewSimpleClientset(), jobsetfake.NewSimpleClientset(), nil, infraLog, wfLog, execLog)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runDone := make(chan error, 1)
	go func() { runDone <- s.Run(ctx) }()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(readyFile); err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	podWatcher.Add(p2)
	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		s.mu.Lock()
		n := len(s.unmanagedPods)
		s.mu.Unlock()
		if n == 2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	if err := <-runDone; err != nil {
		t.Fatalf("Scraper.Run returned error: %v", err)
	}

	evs := readJSONLines[map[string]any](t, mustReadFile(t, cfg.InfraFile))
	var aggEvents []map[string]any
	for _, ev := range evs {
		pl := ev["payload"].(map[string]any)
		if pl["kind"] == "Pod" && pl["name"] == "unmanaged-pods-n1" {
			aggEvents = append(aggEvents, ev)
		}
	}
	if len(aggEvents) != 2 {
		t.Fatalf("expected 2 aggregate events (t0 New + shutdown Update), got %d: %+v", len(aggEvents), aggEvents)
	}
	if aggEvents[0]["eventType"] != string(EventNew) || aggEvents[0]["payload"].(map[string]any)["aggregatedPodCount"] != float64(1) {
		t.Errorf("unexpected t0 event: %+v", aggEvents[0])
	}
	if aggEvents[1]["eventType"] != string(EventUpdate) || aggEvents[1]["payload"].(map[string]any)["aggregatedPodCount"] != float64(2) {
		t.Errorf("unexpected shutdown flush event: %+v", aggEvents[1])
	}
}

func TestScrapeOnceAppliesKueueConfigBeforeNamespaceScope(t *testing.T) {
	kueueCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: DefaultKueueConfigMapName, Namespace: DefaultKueueNamespace},
		Data: map[string]string{
			"controller_manager_config.yaml": `apiVersion: config.kueue.x-k8s.io/v1beta2
kind: Configuration
managedJobsNamespaceSelector:
  matchExpressions:
    - key: kueue.x-k8s.io/exclude
      operator: NotIn
      values: ["true"]
`,
		},
	}
	kubeClient := kubefake.NewSimpleClientset(
		kueueCM,
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team-a"}},
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "excluded-ns", Labels: map[string]string{"kueue.x-k8s.io/exclude": "true"}}},
	)
	s := newTestScraper(t, Config{}, kubeClient, kueuefake.NewSimpleClientset(), nil)
	s.ScrapeOnce(context.Background())

	rawInfra := string(mustReadFile(t, s.cfg.InfraFile))
	if strings.Contains(rawInfra, "excluded-ns") {
		t.Fatalf("ScrapeOnce leaked excluded-ns before reading Kueue Config:\n%s", rawInfra)
	}
	if !strings.Contains(rawInfra, `"name":"team-a"`) {
		t.Fatalf("expected team-a Namespace in infra.json, got:\n%s", rawInfra)
	}
	s.mu.Lock()
	latchedExcluded := s.inScopeNamespaces["excluded-ns"]
	s.mu.Unlock()
	if latchedExcluded {
		t.Fatalf("excluded-ns was erroneously latched into inScopeNamespaces during ScrapeOnce")
	}
}

func TestParseFlagsKueueNamespaceValidation(t *testing.T) {
	tests := []struct {
		name        string
		kueueNS     string
		wantDisable bool
		wantErr     bool
	}{
		{name: "valid default name", kueueNS: "kueue-system"},
		{name: "valid custom DNS label", kueueNS: "my-kueue-1"},
		{name: "empty disables config scraping", kueueNS: "", wantDisable: true},
		{name: "invalid slash", kueueNS: "bad/ns", wantErr: true},
		{name: "invalid uppercase", kueueNS: "UPPER", wantErr: true},
		{name: "invalid leading dash", kueueNS: "-leading-dash", wantErr: true},
		{name: "too long (>63 chars)", kueueNS: strings.Repeat("a", 64), wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var stderr bytes.Buffer
			cfg, _, _, err := parseFlags("cluster-scraper", []string{
				"--output-dir", t.TempDir(),
				"--kueue-namespace", tc.kueueNS,
			}, &stderr)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected parseFlags error for %q, got nil", tc.kueueNS)
				}
				if !strings.Contains(err.Error(), "--kueue-namespace") || !strings.Contains(stderr.String(), "--kueue-namespace") {
					t.Errorf("expected error/stderr to mention --kueue-namespace, err=%v stderr=%q", err, stderr.String())
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected parseFlags error for %q: %v (stderr=%s)", tc.kueueNS, err, stderr.String())
			}
			if cfg.DisableKueueConfig != tc.wantDisable {
				t.Errorf("DisableKueueConfig = %v, want %v", cfg.DisableKueueConfig, tc.wantDisable)
			}
		})
	}
}

func TestNewScraperInvalidKueueNamespaceFallsBackWithoutPanic(t *testing.T) {
	s := newTestScraper(t, Config{KueueNamespace: "bad/ns"}, nil, nil, nil)
	if s.cfg.KueueNamespace != DefaultKueueNamespace {
		t.Fatalf("expected cfg.KueueNamespace fallback to %q, got %q", DefaultKueueNamespace, s.cfg.KueueNamespace)
	}
	s.mu.Lock()
	inKubeSys := s.isNamespaceInScopeLocked("kube-system")
	inKueueSys := s.isNamespaceInScopeLocked("kueue-system")
	inTeam := s.isNamespaceInScopeLocked("team-a")
	s.mu.Unlock()
	if inKubeSys || inKueueSys || !inTeam {
		t.Fatalf("expected fallback default selector excluding kube-system and kueue-system and including team-a, got kube-system=%v kueue-system=%v team-a=%v",
			inKubeSys, inKueueSys, inTeam)
	}
}

func TestFullAnonymizationProtectsOutOfScopeNamespaceAndLocalQueueNames(t *testing.T) {
	t0 := metav1.NewTime(time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC))
	kueueCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: DefaultKueueConfigMapName, Namespace: DefaultKueueNamespace},
		Data: map[string]string{
			"controller_manager_config.yaml": `apiVersion: config.kueue.x-k8s.io/v1beta2
kind: Configuration
managedJobsNamespaceSelector:
  matchExpressions:
    - key: kueue.x-k8s.io/exclude
      operator: NotIn
      values: ["true"]
`,
		},
	}
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "n1",
			Labels: map[string]string{
				"upstream-ns": "acme-payments",
				"upstream-lq": "payments-lq",
			},
		},
	}
	nsTeam := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team-a"}}
	nsExcluded := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "acme-payments",
			Labels: map[string]string{"kueue.x-k8s.io/exclude": "true"},
		},
	}
	nsUnusedExcluded := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "unused-excluded",
			Labels: map[string]string{"kueue.x-k8s.io/exclude": "true"},
		},
	}
	lqTeam := &kueuev1beta2.LocalQueue{
		ObjectMeta: metav1.ObjectMeta{Name: "team-lq", Namespace: "team-a", CreationTimestamp: t0},
		Spec:       kueuev1beta2.LocalQueueSpec{ClusterQueue: "cq-main"},
	}
	lqExcluded := &kueuev1beta2.LocalQueue{
		ObjectMeta: metav1.ObjectMeta{Name: "payments-lq", Namespace: "acme-payments", CreationTimestamp: t0},
		Spec:       kueuev1beta2.LocalQueueSpec{ClusterQueue: "cq-main"},
	}
	jobTeam := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "job-1",
			Namespace:         "team-a",
			CreationTimestamp: t0,
			Labels: map[string]string{
				KueueQueueLabel: "team-lq",
				"upstream-ns":   "acme-payments",
				"upstream-lq":   "payments-lq",
			},
		},
		Spec: batchv1.JobSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: DefaultPauseImage}}}}},
	}

	kubeClient := kubefake.NewSimpleClientset(kueueCM, node, nsTeam, nsExcluded, nsUnusedExcluded, jobTeam)
	kueueClient := kueuefake.NewSimpleClientset(lqTeam, lqExcluded)

	tmpDir := t.TempDir()
	dictDir := t.TempDir()
	dictPath := filepath.Join(dictDir, "dict.txt")
	readyPath := filepath.Join(dictDir, "ready.json")
	saltSum := sha256.Sum256([]byte("test-salt-followup-protected"))
	cfg := Config{
		Interval:          5 * time.Second,
		HashNames:         true,
		FullAnonymization: true,
		DictionaryFile:    dictPath,
		ReadyFile:         readyPath,
		HashSalt:          saltSum[:],
		InfraFile:         filepath.Join(tmpDir, "infra.json"),
		WorkflowsFile:     filepath.Join(tmpDir, "workflows.json"),
		ExecutionTimeFile: filepath.Join(tmpDir, "execution-time.json"),
	}
	infraLog, err := NewJSONEventLog(cfg.InfraFile)
	if err != nil {
		t.Fatalf("NewJSONEventLog infra: %v", err)
	}
	wfLog, err := NewJSONEventLog(cfg.WorkflowsFile)
	if err != nil {
		t.Fatalf("NewJSONEventLog workflows: %v", err)
	}
	execLog, err := NewJSONEventLog(cfg.ExecutionTimeFile)
	if err != nil {
		t.Fatalf("NewJSONEventLog exec: %v", err)
	}
	s := NewScraper(cfg, kubeClient, kueueClient, jobsetfake.NewSimpleClientset(), nil, infraLog, wfLog, execLog)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runDone := make(chan error, 1)
	go func() { runDone <- s.Run(ctx) }()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(readyPath); err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	if err := <-runDone; err != nil {
		t.Fatalf("Scraper.Run returned error: %v", err)
	}

	dictStr := string(mustReadFile(t, dictPath))
	origToAnon := make(map[string]string)
	for _, line := range strings.Split(strings.TrimSuffix(dictStr, "\n"), "\n") {
		if line == "" {
			continue
		}
		parts := strings.SplitN(line, " ", 2)
		if len(parts) == 2 {
			origToAnon[parts[1]] = parts[0]
		}
	}

	anonAcme := origToAnon["acme-payments"]
	anonPaymentsLQ := origToAnon["payments-lq"]
	if anonAcme == "" || anonPaymentsLQ == "" {
		t.Fatalf("expected referenced excluded names in dictionary, got dict:\n%s", dictStr)
	}
	if _, exists := origToAnon["unused-excluded"]; exists {
		t.Errorf("unreferenced excluded namespace should not appear in dictionary:\n%s", dictStr)
	}

	rawInfra := string(mustReadFile(t, cfg.InfraFile))
	rawWf := string(mustReadFile(t, cfg.WorkflowsFile))
	for _, secret := range []string{"acme-payments", "payments-lq", "unused-excluded"} {
		if strings.Contains(rawInfra, secret) || strings.Contains(rawWf, secret) {
			t.Errorf("excluded token %q leaked in plaintext (infra=%s wf=%s)", secret, rawInfra, rawWf)
		}
	}
	for fname, blob := range map[string]string{"infra.json": rawInfra, "workflows.json": rawWf} {
		if !strings.Contains(blob, `"upstream-ns":"`+anonAcme+`"`) {
			t.Errorf("%s expected upstream-ns hashed to %q, got:\n%s", fname, anonAcme, blob)
		}
		if !strings.Contains(blob, `"upstream-lq":"`+anonPaymentsLQ+`"`) {
			t.Errorf("%s expected upstream-lq hashed to %q, got:\n%s", fname, anonPaymentsLQ, blob)
		}
	}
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

func TestWatchWorkloadsLoopRelistHonorsPreT0FinishedWorkloads(t *testing.T) {
	t0 := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	preFinished := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "old-finished-wl",
			Namespace:         "ai-lab",
			UID:               "wl-old-uid",
			CreationTimestamp: metav1.NewTime(t0.Add(-1 * time.Hour)),
			OwnerReferences:   []metav1.OwnerReference{{APIVersion: "batch/v1", Kind: "Job", Name: "old-job", Controller: ptr.To(true)}},
		},
		Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-a"},
		Status: kueuev1beta2.WorkloadStatus{
			Admission: &kueuev1beta2.Admission{ClusterQueue: "cq-a"},
			Conditions: []metav1.Condition{
				{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0.Add(-55 * time.Minute))},
				{Type: kueuev1beta2.WorkloadFinished, Status: metav1.ConditionTrue, Reason: kueuev1beta2.WorkloadFinishedReasonSucceeded, LastTransitionTime: metav1.NewTime(t0.Add(-50 * time.Minute))},
			},
		},
	}
	postT0Finished := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "new-finished-wl",
			Namespace:         "ai-lab",
			UID:               "wl-new-uid",
			CreationTimestamp: metav1.NewTime(t0.Add(5 * time.Second)),
			OwnerReferences:   []metav1.OwnerReference{{APIVersion: "batch/v1", Kind: "Job", Name: "new-job", Controller: ptr.To(true)}},
		},
		Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-a"},
		Status: kueuev1beta2.WorkloadStatus{
			Admission: &kueuev1beta2.Admission{ClusterQueue: "cq-a"},
			Conditions: []metav1.Condition{
				{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0.Add(6 * time.Second))},
				{Type: kueuev1beta2.WorkloadFinished, Status: metav1.ConditionTrue, Reason: kueuev1beta2.WorkloadFinishedReasonSucceeded, LastTransitionTime: metav1.NewTime(t0.Add(12 * time.Second))},
			},
		},
	}

	kueueClient := kueuefake.NewSimpleClientset(preFinished, postT0Finished)
	s := newTestScraper(t, Config{}, nil, kueueClient, nil)
	s.mu.Lock()
	s.startupTime = t0
	s.mu.Unlock()

	ctx, cancel := context.WithCancel(context.Background())
	ready := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.watchWorkloadsLoop(ctx, "", func() { close(ready) })
	}()
	select {
	case <-ready:
	case <-time.After(3 * time.Second):
		t.Fatal("watchWorkloadsLoop did not become ready")
	}
	cancel()
	<-done

	evs := readJSONLines[ExecutionTimeEvent](t, mustReadFile(t, s.cfg.ExecutionTimeFile))
	for _, ev := range evs {
		if ev.Payload.WorkloadName == "old-finished-wl" {
			t.Fatalf("pre-t0 Finished=True Workload was replayed on relist: %+v", ev)
		}
	}
	if len(evs) != 2 || evs[0].EventType != ExecutionEventAdmitted || evs[1].EventType != ExecutionEventFull || evs[1].Payload.WorkloadName != "new-finished-wl" {
		t.Fatalf("expected only post-t0 Workload [Admitted, FullExecution], got %+v", evs)
	}
	s.mu.Lock()
	gotPreUID := s.preFinishedWorkloads["ai-lab/old-finished-wl"]
	s.mu.Unlock()
	if gotPreUID != "wl-old-uid" {
		t.Errorf("preFinishedWorkloads[ai-lab/old-finished-wl] = %q, want wl-old-uid", gotPreUID)
	}
}

func TestLocalQueueWatchOutOfScopeDeleteDoesNotBlockInfraWriterOrPolluteTombstones(t *testing.T) {
	nsGetEntered := make(chan struct{})
	nsGetRelease := make(chan struct{})
	kubeClient := kubefake.NewSimpleClientset()
	kubeClient.PrependReactor("get", "namespaces", func(action k8stesting.Action) (bool, runtime.Object, error) {
		close(nsGetEntered)
		<-nsGetRelease
		return true, &corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{Name: "excluded-ns", Labels: map[string]string{"kueue.x-k8s.io/exclude": "true"}},
		}, nil
	})
	lqWatcher := watch.NewFake()
	kueueClient := kueuefake.NewSimpleClientset()
	kueueClient.PrependWatchReactor("localqueues", k8stesting.DefaultWatchReactor(lqWatcher, nil))

	s := newTestScraper(t, Config{}, kubeClient, kueueClient, nil)
	sel, err := metav1.LabelSelectorAsSelector(&metav1.LabelSelector{
		MatchExpressions: []metav1.LabelSelectorRequirement{{
			Key:      "kueue.x-k8s.io/exclude",
			Operator: metav1.LabelSelectorOpNotIn,
			Values:   []string{"true"},
		}},
	})
	if err != nil {
		t.Fatalf("selector: %v", err)
	}
	s.mu.Lock()
	s.managedJobsNamespaceSelector = sel
	s.mu.Unlock()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ready := make(chan struct{})
	var lqBinding kueueInfraBinding
	for _, b := range s.kueueInfraBindings() {
		if b.kind == "LocalQueue" {
			lqBinding = b
			break
		}
	}
	watchDone := make(chan struct{})
	go func() {
		defer close(watchDone)
		lqBinding.watch(ctx, "1", func() { close(ready) })
	}()
	<-ready

	// Send watch.Deleted for an out-of-scope LocalQueue whose lazy Namespace Get is stalled.
	lqWatcher.Delete(&kueuev1beta2.LocalQueue{
		ObjectMeta: metav1.ObjectMeta{Name: "excluded-lq", Namespace: "excluded-ns", ResourceVersion: "10"},
		Spec:       kueuev1beta2.LocalQueueSpec{ClusterQueue: "cq-main"},
	})
	select {
	case <-nsGetEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("expected lazy Namespaces().Get to start for uncached excluded-ns")
	}

	// While Namespaces().Get is stalled, another infra write (Node) MUST NOT be head-of-line blocked.
	nodeDone := make(chan struct{})
	go func() {
		defer close(nodeDone)
		s.handleNodeWatchEventAt(watch.Added, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n1", ResourceVersion: "2"}}, time.Now().UTC())
	}()
	select {
	case <-nodeDone:
	case <-time.After(1 * time.Second):
		close(nsGetRelease)
		t.Fatal("Node infra write was head-of-line blocked by out-of-scope LocalQueue delete")
	}
	close(nsGetRelease)
	cancel()
	<-watchDone

	s.mu.Lock()
	_, polluted := s.deletedInfra["LocalQueue"]["excluded-ns/excluded-lq"]
	s.mu.Unlock()
	if polluted {
		t.Errorf("out-of-scope LocalQueue delete polluted deletedInfra tombstones")
	}
	rawInfra := string(mustReadFile(t, s.cfg.InfraFile))
	if strings.Contains(rawInfra, "excluded-lq") {
		t.Errorf("out-of-scope LocalQueue leaked into infra.json: %s", rawInfra)
	}
}

func TestNamespaceWatchMidRunCreateRelabelDeleteAndUnlatch(t *testing.T) {
	t0 := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	sel, err := metav1.LabelSelectorAsSelector(&metav1.LabelSelector{MatchLabels: map[string]string{"kueue": "enabled"}})
	if err != nil {
		t.Fatalf("selector: %v", err)
	}
	salt := bytes.Repeat([]byte{0x55}, 32)
	s := newTestScraper(t, Config{HashNames: true, FullAnonymization: true, HashSalt: salt}, nil, nil, nil)
	s.mu.Lock()
	s.managedJobsNamespaceSelector = sel
	s.mu.Unlock()

	// 1. Mid-run out-of-scope Namespace is created -> not emitted, but protected name registered.
	ns1 := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "tenant-dyn", ResourceVersion: "1", Labels: map[string]string{"kueue": "disabled"}}}
	s.handleNamespaceWatchEventAt(watch.Added, ns1, t0)
	if !isProtectedValue(s.hasher, "tenant-dyn") {
		t.Fatalf("expected out-of-scope watched Namespace registered in protectedValueSet")
	}
	if s.namespaceInScope("tenant-dyn") {
		t.Fatalf("expected tenant-dyn out of scope before relabel")
	}

	// 2. Relabeled into scope -> immediately emitted to infra.json and latched in scope.
	ns1In := ns1.DeepCopy()
	ns1In.ResourceVersion = "2"
	ns1In.Labels["kueue"] = "enabled"
	s.handleNamespaceWatchEventAt(watch.Modified, ns1In, t0.Add(5*time.Second))
	if !s.namespaceInScope("tenant-dyn") {
		t.Fatalf("expected tenant-dyn in scope immediately after watch Modified")
	}

	// 3. Deleted with no tracked workloads/pods -> emits Deleted and unlatches inScopeNamespaces.
	ns1Del := ns1In.DeepCopy()
	ns1Del.ResourceVersion = "3"
	s.handleNamespaceWatchEventAt(watch.Deleted, ns1Del, t0.Add(10*time.Second))
	s.mu.Lock()
	stillLatched := s.inScopeNamespaces["tenant-dyn"]
	s.mu.Unlock()
	if stillLatched {
		t.Fatalf("expected deleted Namespace with no tracked objects to be unlatched from inScopeNamespaces")
	}

	// 4. Recreated without matching label -> MUST remain out of scope (no stale latch).
	ns1Recreated := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "tenant-dyn", ResourceVersion: "4", Labels: map[string]string{"kueue": "disabled"}}}
	s.handleNamespaceWatchEventAt(watch.Added, ns1Recreated, t0.Add(15*time.Second))
	if s.namespaceInScope("tenant-dyn") {
		t.Fatalf("expected recreated Namespace without matching labels to remain out of scope")
	}

	evs := readJSONLines[map[string]any](t, mustReadFile(t, s.cfg.InfraFile))
	if len(evs) != 2 || evs[0]["eventType"] != string(EventNew) || evs[1]["eventType"] != string(EventDeleted) {
		t.Fatalf("expected exactly [New, Deleted] for tenant-dyn lifecycle, got %d: %+v", len(evs), evs)
	}
}

func TestNamespacePromotionFlushesUnmanagedAggregateImmediatelyAndSkipsPhantomDelete(t *testing.T) {
	t0 := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	t1 := t0.Add(10 * time.Second)
	sel, err := metav1.LabelSelectorAsSelector(&metav1.LabelSelector{MatchLabels: map[string]string{"env": "prod"}})
	if err != nil {
		t.Fatalf("selector: %v", err)
	}

	mkPod := func(name, uid string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "team-enter", UID: k8stypes.UID(uid), ResourceVersion: "1", CreationTimestamp: metav1.NewTime(t0)},
			Spec: corev1.PodSpec{
				NodeName: "n1",
				Containers: []corev1.Container{{
					Name:      "c",
					Image:     DefaultPauseImage,
					Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")}},
				}},
			},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}
	}

	// Subtest 1: Modified after namespace enters scope immediately flushes aggregate BEFORE Pod New (no flushUnmanagedNodeUsage call).
	s := newTestScraper(t, Config{}, nil, nil, nil)
	s.mu.Lock()
	s.managedJobsNamespaceSelector = sel
	s.namespaceLabels["team-enter"] = map[string]string{"kubernetes.io/metadata.name": "team-enter", "env": "staging"}
	s.mu.Unlock()

	p1 := mkPod("p1", "uid-p1")
	s.scrapeScheduledAndRunningPodsWithSnapshot(context.Background(), t0, t0, 1, []corev1.Pod{*p1})

	s.mu.Lock()
	s.namespaceLabels["team-enter"] = map[string]string{"kubernetes.io/metadata.name": "team-enter", "env": "prod"}
	s.mu.Unlock()
	p1Mod := p1.DeepCopy()
	p1Mod.ResourceVersion = "2"
	s.handlePodWatchEventAt(watch.Modified, p1Mod, t1, false)

	evs := readJSONLines[map[string]any](t, mustReadFile(t, s.cfg.InfraFile))
	if len(evs) != 3 {
		t.Fatalf("expected 3 events [agg New, agg Deleted, p1 New] without manual flush, got %d: %+v", len(evs), evs)
	}
	if evs[1]["eventType"] != string(EventDeleted) || evs[1]["payload"].(map[string]any)["name"] != "unmanaged-pods-n1" {
		t.Fatalf("expected aggregate Deleted immediately before promoted Pod New, got evs[1]=%+v", evs[1])
	}
	if evs[2]["eventType"] != string(EventNew) || evs[2]["payload"].(map[string]any)["name"] != "p1" {
		t.Fatalf("expected promoted Pod New after aggregate Deleted, got evs[2]=%+v", evs[2])
	}

	// Subtest 2: Force-deleting a previously-unmanaged Pod right after namespace enters scope emits ONLY aggregate Deleted, no phantom p2 New/Deleted.
	s2 := newTestScraper(t, Config{}, nil, nil, nil)
	s2.mu.Lock()
	s2.managedJobsNamespaceSelector = sel
	s2.namespaceLabels["team-enter"] = map[string]string{"kubernetes.io/metadata.name": "team-enter", "env": "staging"}
	s2.mu.Unlock()

	p2 := mkPod("p2", "uid-p2")
	s2.scrapeScheduledAndRunningPodsWithSnapshot(context.Background(), t0, t0, 1, []corev1.Pod{*p2})
	s2.mu.Lock()
	s2.namespaceLabels["team-enter"] = map[string]string{"kubernetes.io/metadata.name": "team-enter", "env": "prod"}
	s2.mu.Unlock()
	s2.handlePodWatchEventAt(watch.Deleted, p2, t1, false)

	evs2 := readJSONLines[map[string]any](t, mustReadFile(t, s2.cfg.InfraFile))
	if len(evs2) != 2 {
		t.Fatalf("expected 2 events [agg New, agg Deleted] with zero phantom p2 New/Deleted, got %d: %+v", len(evs2), evs2)
	}
	if evs2[1]["eventType"] != string(EventDeleted) || evs2[1]["payload"].(map[string]any)["name"] != "unmanaged-pods-n1" {
		t.Fatalf("expected aggregate Deleted, got %+v", evs2[1])
	}
}

func TestStandalonePodAndWorkloadConcurrentMultiKueueAdmissionNoTOCTOU(t *testing.T) {
	t0 := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	for iter := 0; iter < 40; iter++ {
		s := newTestScraper(t, Config{}, nil, nil, nil)
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "mk-pod",
				Namespace:         "ai-lab",
				UID:               "pod-uid-1",
				CreationTimestamp: metav1.NewTime(t0),
				Labels:            map[string]string{KueueQueueLabel: "lq-mk"},
			},
			Spec: corev1.PodSpec{
				SchedulingGates: []corev1.PodSchedulingGate{{Name: KueueAdmissionGateName}},
				Containers:      []corev1.Container{{Name: "c", Image: DefaultPauseImage}},
			},
		}
		wl := &kueuev1beta2.Workload{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "pod-mk-pod-11111",
				Namespace:         "ai-lab",
				UID:               "wl-uid-1",
				CreationTimestamp: metav1.NewTime(t0),
				OwnerReferences:   []metav1.OwnerReference{{APIVersion: "v1", Kind: "Pod", Name: "mk-pod", Controller: ptr.To(true)}},
			},
			Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-mk"},
			Status: kueuev1beta2.WorkloadStatus{
				ClusterName: ptr.To("worker-01"),
				Admission:   &kueuev1beta2.Admission{ClusterQueue: "cq-mk"},
				Conditions: []metav1.Condition{
					{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0.Add(time.Second))},
				},
			},
		}
		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			s.handleStandalonePodWorkflowEventAt(watch.Added, pod, t0, false)
		}()
		go func() {
			defer wg.Done()
			<-start
			s.handleWorkloadWatchEventAt(watch.Added, wl, t0.Add(time.Second))
		}()
		close(start)
		wg.Wait()

		evs := readJSONLines[WorkflowEvent](t, mustReadFile(t, s.cfg.WorkflowsFile))
		if len(evs) == 0 {
			t.Fatalf("iter %d: expected workflow events, got 0", iter)
		}
		last := evs[len(evs)-1]
		if last.WorkloadState != WorkloadStateAdmitted || last.Payload.AssignedClusterName != "worker-01" {
			t.Fatalf("iter %d: MultiKueue Admitted/assignedClusterName dropped by TOCTOU; events=%+v", iter, evs)
		}
	}
}

func TestEvictedWorkloadFinishedWithoutReadmissionDoesNotEmitPhantomZeroSecPartial(t *testing.T) {
	t0 := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)

	t.Run("Trigger A: Evicted then OwnerNotFound without re-admission emits single PartialExecution", func(t *testing.T) {
		s := newTestScraper(t, Config{}, nil, nil, nil)
		wl := &kueuev1beta2.Workload{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "wl-evict-del",
				Namespace:         "ai-lab",
				UID:               "wl-uid-a",
				CreationTimestamp: metav1.NewTime(t0),
				OwnerReferences:   []metav1.OwnerReference{{APIVersion: "batch/v1", Kind: "Job", Name: "job-a", Controller: ptr.To(true)}},
			},
			Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-a"},
			Status: kueuev1beta2.WorkloadStatus{
				Admission: &kueuev1beta2.Admission{ClusterQueue: "cq-a"},
				Conditions: []metav1.Condition{
					{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0)},
				},
			},
		}
		s.handleWorkloadWatchEventAt(watch.Added, wl, t0)

		evicted := wl.DeepCopy()
		evicted.Status.Conditions = []metav1.Condition{
			{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionFalse, Reason: "NoReservation", LastTransitionTime: metav1.NewTime(t0.Add(10 * time.Second))},
			{Type: kueuev1beta2.WorkloadEvicted, Status: metav1.ConditionTrue, Reason: kueuev1beta2.WorkloadEvictedByPodsReadyTimeout, LastTransitionTime: metav1.NewTime(t0.Add(10 * time.Second))},
		}
		s.handleWorkloadWatchEventAt(watch.Modified, evicted, t0.Add(10*time.Second))

		finished := evicted.DeepCopy()
		finished.Status.Conditions = append(finished.Status.Conditions, metav1.Condition{
			Type: kueuev1beta2.WorkloadFinished, Status: metav1.ConditionTrue, Reason: kueuev1beta2.WorkloadFinishedReasonOwnerNotFound, LastTransitionTime: metav1.NewTime(t0.Add(15 * time.Second)),
		})
		s.handleWorkloadWatchEventAt(watch.Modified, finished, t0.Add(15*time.Second))

		evs := readJSONLines[ExecutionTimeEvent](t, mustReadFile(t, s.cfg.ExecutionTimeFile))
		if len(evs) != 2 {
			t.Fatalf("expected 2 events [Admitted, PartialExecution(10s)], got %d: %+v", len(evs), evs)
		}
		if evs[1].EventType != ExecutionEventPartial || evs[1].Payload.InterruptionCount != 1 || *evs[1].Payload.ExecutionDurationSeconds != 10 {
			t.Fatalf("unexpected PartialExecution event: %+v", evs[1])
		}
	})

	t.Run("Trigger B: coalesced Evicted+Finished followed by finalizer update emits single PartialExecution", func(t *testing.T) {
		s := newTestScraper(t, Config{}, nil, nil, nil)
		wl := &kueuev1beta2.Workload{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "wl-coalesced",
				Namespace:         "ai-lab",
				UID:               "wl-uid-b",
				CreationTimestamp: metav1.NewTime(t0),
				OwnerReferences:   []metav1.OwnerReference{{APIVersion: "batch/v1", Kind: "Job", Name: "job-b", Controller: ptr.To(true)}},
			},
			Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-a"},
			Status: kueuev1beta2.WorkloadStatus{
				AccumulatedPastExecutionTimeSeconds: ptr.To(int32(12)),
				Admission:                           &kueuev1beta2.Admission{ClusterQueue: "cq-a"},
				Conditions: []metav1.Condition{
					{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionFalse, Reason: "NoReservation", LastTransitionTime: metav1.NewTime(t0.Add(12 * time.Second))},
					{Type: kueuev1beta2.WorkloadEvicted, Status: metav1.ConditionTrue, Reason: kueuev1beta2.WorkloadEvictedByPodsReadyTimeout, LastTransitionTime: metav1.NewTime(t0.Add(12 * time.Second))},
					{Type: kueuev1beta2.WorkloadFinished, Status: metav1.ConditionTrue, Reason: kueuev1beta2.WorkloadFinishedReasonOwnerNotFound, LastTransitionTime: metav1.NewTime(t0.Add(15 * time.Second))},
				},
			},
		}
		s.handleWorkloadWatchEventAt(watch.Added, wl, t0.Add(15*time.Second))
		wlFinalizerCleared := wl.DeepCopy()
		wlFinalizerCleared.ResourceVersion = "2"
		s.handleWorkloadWatchEventAt(watch.Modified, wlFinalizerCleared, t0.Add(16*time.Second))

		evs := readJSONLines[ExecutionTimeEvent](t, mustReadFile(t, s.cfg.ExecutionTimeFile))
		if len(evs) != 1 || evs[0].EventType != ExecutionEventPartial || evs[0].Payload.InterruptionCount != 1 {
			t.Fatalf("expected exactly 1 PartialExecution across coalesced+finalizer events, got %d: %+v", len(evs), evs)
		}
	})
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

func TestR4SanitizationAndAnonymizationFixes(t *testing.T) {
	salt := []byte("r4-sanitization-test-salt-0123456789abcdef")

	t.Run("P1a alpha.jobset.sigs.k8s.io/namespaced-job hashed consistently on Node, NodeSelector, NodeAffinity, and Job", func(t *testing.T) {
		for _, fullAnon := range []bool{false, true} {
			h := NewSensitiveDataHasherWithOptions(HasherOptions{FullAnonymization: fullAnon, Salt: salt})
			rawCompound := "secret-ns_secret-job"
			expected := h.HashName(rawCompound)
			rawJS := "secret-jobset"
			expectedJS := h.HashName(rawJS)

			node := &corev1.Node{
				ObjectMeta: metav1.ObjectMeta{
					Name: "node-js-1",
					Labels: map[string]string{
						"alpha.jobset.sigs.k8s.io/namespaced-job": rawCompound,
						"jobset.sigs.k8s.io/jobset-name":          rawJS,
					},
				},
			}
			sanNode := SanitizeNode(node, h)
			nodeMeta := sanNode["metadata"].(map[string]any)
			nodeLabels := nodeMeta["labels"].(map[string]any)
			if nodeLabels["alpha.jobset.sigs.k8s.io/namespaced-job"] != expected {
				t.Errorf("fullAnon=%v: Node namespaced-job=%v, want %s", fullAnon, nodeLabels["alpha.jobset.sigs.k8s.io/namespaced-job"], expected)
			}
			if nodeLabels["jobset.sigs.k8s.io/jobset-name"] != expectedJS {
				t.Errorf("fullAnon=%v: Node jobset-name=%v, want %s", fullAnon, nodeLabels["jobset.sigs.k8s.io/jobset-name"], expectedJS)
			}

			spec := &corev1.PodSpec{
				NodeSelector: map[string]string{
					"alpha.jobset.sigs.k8s.io/namespaced-job": rawCompound,
					"jobset.sigs.k8s.io/jobset-name":          rawJS,
				},
				Affinity: &corev1.Affinity{
					NodeAffinity: &corev1.NodeAffinity{
						RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
							NodeSelectorTerms: []corev1.NodeSelectorTerm{{
								MatchExpressions: []corev1.NodeSelectorRequirement{{
									Key:      "alpha.jobset.sigs.k8s.io/namespaced-job",
									Operator: corev1.NodeSelectorOpIn,
									Values:   []string{rawCompound},
								}},
							}},
						},
					},
				},
				Containers: []corev1.Container{{Name: "c", Image: "img"}},
			}
			SanitizePodSpec(spec, DefaultPauseImage, h)
			if spec.NodeSelector["alpha.jobset.sigs.k8s.io/namespaced-job"] != expected {
				t.Errorf("fullAnon=%v: NodeSelector namespaced-job=%q, want %q", fullAnon, spec.NodeSelector["alpha.jobset.sigs.k8s.io/namespaced-job"], expected)
			}
			if spec.NodeSelector["jobset.sigs.k8s.io/jobset-name"] != expectedJS {
				t.Errorf("fullAnon=%v: NodeSelector jobset-name=%q, want %q", fullAnon, spec.NodeSelector["jobset.sigs.k8s.io/jobset-name"], expectedJS)
			}
			gotAff := spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms[0].MatchExpressions[0].Values[0]
			if gotAff != expected {
				t.Errorf("fullAnon=%v: NodeAffinity namespaced-job=%q, want %q", fullAnon, gotAff, expected)
			}

			job := &batchv1.Job{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "secret-job",
					Namespace: "secret-ns",
					Labels: map[string]string{
						"alpha.jobset.sigs.k8s.io/namespaced-job": rawCompound,
					},
				},
				Spec: batchv1.JobSpec{
					Template: corev1.PodTemplateSpec{
						Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "img"}}},
					},
				},
			}
			sanJob := SanitizeJob(job, DefaultPauseImage, h)
			jobLabels := sanJob["metadata"].(map[string]any)["labels"].(map[string]any)
			if jobLabels["alpha.jobset.sigs.k8s.io/namespaced-job"] != expected {
				t.Errorf("fullAnon=%v: Job namespaced-job=%v, want %s", fullAnon, jobLabels["alpha.jobset.sigs.k8s.io/namespaced-job"], expected)
			}
		}
	})

	t.Run("P1b five KubeRay workload labels and disaggregatedset label are hashed while boolean ray.io/serve stays plain", func(t *testing.T) {
		h := NewSensitiveDataHasher(nil, salt)
		in := map[string]string{
			"ray.io/identifier":                "acme-train-head",
			"ray.io/headless-worker-svc":       "acme-train",
			"ray.io/worker-group-replica-name": "acme-workers-abcde",
			"ray.io/cronjob-name":              "acme-nightly",
			"ray.io/serve":                     "acme-serve-svc",
			"disaggregatedset.x-k8s.io/name":   "acme-disagg",
		}
		out := SanitizeLabels(in, h)
		for k, orig := range in {
			if out[k] != h.HashName(orig) {
				t.Errorf("label %s: got %q, want %q", k, out[k], h.HashName(orig))
			}
		}
		for _, boolVal := range []string{"true", "false", "TRUE", "False"} {
			got := SanitizeLabels(map[string]string{"ray.io/serve": boolVal}, h)
			if got["ray.io/serve"] != boolVal {
				t.Errorf("boolean ray.io/serve=%q should remain plain, got %q", boolVal, got["ray.io/serve"])
			}
		}
		// Ensure dead ray.io/originated-from-cr-name entry was removed from annotationKeysHoldingWorkloadNames.
		if annotationKeysHoldingWorkloadNames["ray.io/originated-from-cr-name"] {
			t.Errorf("expected unreachable ray.io/originated-from-cr-name removed from annotationKeysHoldingWorkloadNames")
		}
	})

	t.Run("P1c kueue.x-k8s.io/workload-allowed-resource-flavors CSV hashed under full-anon and plain under hash-names", func(t *testing.T) {
		ann := map[string]string{
			"kueue.x-k8s.io/workload-allowed-resource-flavors": "acme-tpu-v6e, acme-spot , ",
		}
		hHash := NewSensitiveDataHasher(nil, salt)
		outHash := FilterAnnotations(ann, hHash)
		if outHash["kueue.x-k8s.io/workload-allowed-resource-flavors"] != ann["kueue.x-k8s.io/workload-allowed-resource-flavors"] {
			t.Errorf("hash-names mode should keep flavors plain, got %q", outHash["kueue.x-k8s.io/workload-allowed-resource-flavors"])
		}

		hFull := NewSensitiveDataHasherWithOptions(HasherOptions{FullAnonymization: true, Salt: salt})
		outFull := FilterAnnotations(ann, hFull)
		want := hFull.HashNameForKind("ResourceFlavor", "acme-tpu-v6e") + "," + hFull.HashNameForKind("ResourceFlavor", "acme-spot")
		if outFull["kueue.x-k8s.io/workload-allowed-resource-flavors"] != want {
			t.Errorf("full-anon mode: got %q, want %q", outFull["kueue.x-k8s.io/workload-allowed-resource-flavors"], want)
		}
	})

	t.Run("P1d kueue.x-k8s.io/admission-gated-by stripped in all modes", func(t *testing.T) {
		ann := map[string]string{
			"kueue.x-k8s.io/admission-gated-by":       "corp.example.com/gate,acme.io/approval",
			"kueue.x-k8s.io/podset-required-topology": "topology.kubernetes.io/zone",
		}
		for _, tc := range []struct {
			name string
			h    SensitiveDataHasher
		}{
			{"noop", NoopHasher{}},
			{"hash-names", NewSensitiveDataHasher(nil, salt)},
			{"full-anon", NewSensitiveDataHasherWithOptions(HasherOptions{FullAnonymization: true, Salt: salt})},
		} {
			got := FilterAnnotations(ann, tc.h)
			if _, ok := got["kueue.x-k8s.io/admission-gated-by"]; ok {
				t.Errorf("%s: expected admission-gated-by stripped, got %v", tc.name, got)
			}
			if got["kueue.x-k8s.io/podset-required-topology"] != "topology.kubernetes.io/zone" {
				t.Errorf("%s: expected allowed Kueue annotation retained, got %v", tc.name, got)
			}
		}
	})

	t.Run("P1e K8s v1.37 PodSpec.EvictionResponders cleared by SanitizePodSpec", func(t *testing.T) {
		spec := &corev1.PodSpec{
			EvictionResponders: []corev1.EvictionResponder{
				{Name: "acme.io/graceful-checkpoint", Priority: ptr.To(int32(10000))},
			},
			Containers: []corev1.Container{{Name: "c", Image: "img"}},
		}
		SanitizePodSpec(spec, DefaultPauseImage, NoopHasher{})
		if len(spec.EvictionResponders) != 0 {
			t.Fatalf("expected EvictionResponders cleared, got %+v", spec.EvictionResponders)
		}
	})

	t.Run("P1f and P2-10 exclusive-topology annotations and role/numeric/hardware values stay plain when protected names collide", func(t *testing.T) {
		h := NewSensitiveDataHasherWithOptions(HasherOptions{FullAnonymization: true, Salt: salt})
		for _, name := range []string{"rack", "worker", "leader", "4", "spot", "nvidia-h100-80gb"} {
			registerProtectedName(h, "ResourceFlavor", name)
		}

		ann := map[string]string{
			"alpha.jobset.sigs.k8s.io/exclusive-topology":             "rack",
			"alpha.jobset.x-k8s.io/exclusive-topology":                "rack",
			"leaderworkerset.sigs.k8s.io/exclusive-topology":          "rack",
			"leaderworkerset.x-k8s.io/exclusive-topology":             "rack",
			"leaderworkerset.sigs.k8s.io/subgroup-exclusive-topology": "rack",
			"leaderworkerset.x-k8s.io/subgroup-exclusive-topology":    "rack",
			"kueue.x-k8s.io/podset-slice-size":                        "4",
			"kueue.x-k8s.io/pod-group-total-count":                    "4",
			"kueue.x-k8s.io/max-exec-time-seconds":                    "4",
		}
		gotAnn := FilterAnnotations(ann, h)
		for k, want := range ann {
			if gotAnn[k] != want {
				t.Errorf("annotation %s corrupted: got %q, want %q", k, gotAnn[k], want)
			}
		}

		lbls := map[string]string{
			"ray.io/node-type":                  "worker",
			"leaderworkerset.sigs.k8s.io/role":  "leader",
			"cloud.google.com/gke-provisioning": "spot",
			"nvidia.com/gpu.product":            "nvidia-h100-80gb",
			"custom.example.com/count":          "4",      // pure numeric exempted by isSafeProtectedMatchValue
			"custom.example.com/role":           "worker", // fixedPodSetNames exempted
			"custom.example.com/dedicated":      "rack",   // non-exempt arbitrary value matching protected name MUST still be hashed
		}
		gotLbls := SanitizeInfraLabels(lbls, h)
		for _, plainKey := range []string{
			"ray.io/node-type",
			"leaderworkerset.sigs.k8s.io/role",
			"cloud.google.com/gke-provisioning",
			"nvidia.com/gpu.product",
			"custom.example.com/count",
			"custom.example.com/role",
		} {
			if gotLbls[plainKey] != lbls[plainKey] {
				t.Errorf("label %s corrupted: got %q, want %q", plainKey, gotLbls[plainKey], lbls[plainKey])
			}
		}
		if gotLbls["custom.example.com/dedicated"] != h.HashName("rack") {
			t.Errorf("expected custom label matching protected name 'rack' to be hashed, got %q", gotLbls["custom.example.com/dedicated"])
		}
	})

	t.Run("P1g kueue queue and namespace keys hashed in Taints, Tolerations, NodeAffinity, and TopologyAssignment under full-anon", func(t *testing.T) {
		hFull := NewSensitiveDataHasherWithOptions(HasherOptions{FullAnonymization: true, Salt: salt})
		hHash := NewSensitiveDataHasher(nil, salt)

		wantLQ := hFull.HashNameForKind("LocalQueue", "team-lq")
		wantCQ := hFull.HashNameForKind("ClusterQueue", "team-cq")
		wantNS := hFull.HashNameForKind("Namespace", "team-ns")

		taints := []corev1.Taint{
			{Key: KueueQueueLabel, Value: "team-lq", Effect: corev1.TaintEffectNoSchedule},
			{Key: "kueue.x-k8s.io/cluster-queue-name", Value: "team-cq", Effect: corev1.TaintEffectNoSchedule},
			{Key: "kubernetes.io/metadata.name", Value: "team-ns", Effect: corev1.TaintEffectNoSchedule},
		}
		gotTaintsFull := SanitizeTaints(taints, hFull)
		if gotTaintsFull[0].Value != wantLQ || gotTaintsFull[1].Value != wantCQ || gotTaintsFull[2].Value != wantNS {
			t.Errorf("full-anon taints mismatch: got %+v", gotTaintsFull)
		}
		gotTaintsHash := SanitizeTaints(taints, hHash)
		if gotTaintsHash[0].Value != "team-lq" || gotTaintsHash[1].Value != "team-cq" || gotTaintsHash[2].Value != "team-ns" {
			t.Errorf("hash-names taints should stay plain: got %+v", gotTaintsHash)
		}

		tols := []corev1.Toleration{
			{Key: "kueue.x-k8s.io/local-queue-name", Value: "team-lq", Operator: corev1.TolerationOpEqual},
			{Key: "kueue.x-k8s.io/cluster-queue-name", Value: "team-cq", Operator: corev1.TolerationOpEqual},
		}
		gotTolsFull := SanitizeTolerations(tols, hFull)
		if gotTolsFull[0].Value != wantLQ || gotTolsFull[1].Value != wantCQ {
			t.Errorf("full-anon tolerations mismatch: got %+v", gotTolsFull)
		}
		gotTolsHash := SanitizeTolerations(tols, hHash)
		if gotTolsHash[0].Value != "team-lq" || gotTolsHash[1].Value != "team-cq" {
			t.Errorf("hash-names tolerations should stay plain: got %+v", gotTolsHash)
		}

		aff := &corev1.Affinity{
			NodeAffinity: &corev1.NodeAffinity{
				RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
					NodeSelectorTerms: []corev1.NodeSelectorTerm{{
						MatchExpressions: []corev1.NodeSelectorRequirement{
							{Key: KueueQueueLabel, Operator: corev1.NodeSelectorOpIn, Values: []string{"team-lq"}},
							{Key: "kubernetes.io/metadata.name", Operator: corev1.NodeSelectorOpIn, Values: []string{"team-ns", "kube-system"}},
						},
					}},
				},
			},
		}
		gotAffFull := SanitizeAffinity(aff, hFull)
		exprs := gotAffFull.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms[0].MatchExpressions
		if exprs[0].Values[0] != wantLQ {
			t.Errorf("NodeAffinity queue-name: got %q, want %q", exprs[0].Values[0], wantLQ)
		}
		if exprs[1].Values[0] != wantNS || exprs[1].Values[1] != "kube-system" {
			t.Errorf("NodeAffinity metadata.name: got %v, want [%s kube-system]", exprs[1].Values, wantNS)
		}

		pfx := "team-"
		sfx := ""
		assignments := []kueuev1beta2.PodSetAssignment{{
			Name: "main",
			TopologyAssignment: &kueuev1beta2.TopologyAssignment{
				Levels: []string{"kueue.x-k8s.io/cluster-queue-name", "kueue.x-k8s.io/queue-name"},
				Slices: []kueuev1beta2.TopologyAssignmentSlice{{
					DomainCount: 2,
					ValuesPerLevel: []kueuev1beta2.TopologyAssignmentSliceLevelValues{
						{Universal: ptr.To("team-cq")},
						{Individual: &kueuev1beta2.TopologyAssignmentSliceLevelIndividualValues{
							Prefix: &pfx,
							Suffix: &sfx,
							Roots:  []string{"lq", "lq2"},
						}},
					},
				}},
			},
		}}
		gotTA := SanitizePodSetAssignments(assignments, hFull)
		sl := gotTA[0].TopologyAssignment.Slices[0]
		if sl.ValuesPerLevel[0].Universal == nil || *sl.ValuesPerLevel[0].Universal != wantCQ {
			t.Errorf("TopologyAssignment Universal cluster-queue-name: got %v, want %q", sl.ValuesPerLevel[0].Universal, wantCQ)
		}
		ind := sl.ValuesPerLevel[1].Individual
		if ind == nil || ind.Prefix != nil || ind.Suffix != nil || len(ind.Roots) != 2 || ind.Roots[0] != wantLQ || ind.Roots[1] != hFull.HashNameForKind("LocalQueue", "team-lq2") {
			t.Errorf("TopologyAssignment Individual queue-name: got %+v", ind)
		}
	})

	t.Run("P1h app and Helm labels hashed on Namespace, Queues, Cohort, NamespaceSelectors, and Workflows while Node hardware labels stay plain", func(t *testing.T) {
		h := NewSensitiveDataHasherWithOptions(HasherOptions{FullAnonymization: true, Salt: salt})
		appLabels := map[string]string{
			"k8s-app":                      "gcp-filestore-csi-driver",
			"app.kubernetes.io/part-of":    "kueue-optimizer",
			"app.kubernetes.io/instance":   "prod-release",
			"app.kubernetes.io/component":  "scheduler",
			"app.kubernetes.io/managed-by": "helm",
			"helm.sh/chart":                "acme-chart-1.2.3",
			"app":                          "secret-app",
			"service":                      "billing",
			"release":                      "r42",
		}

		ns := &corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				Name:   "tenant-a",
				Labels: maps.Clone(appLabels),
			},
		}
		sanNS := SanitizeNamespace(ns, h)
		nsLabels := sanNS["metadata"].(map[string]any)["labels"].(map[string]any)
		for k, orig := range appLabels {
			if nsLabels[k] != h.HashName(orig) {
				t.Errorf("Namespace label %s: got %v, want %s", k, nsLabels[k], h.HashName(orig))
			}
		}

		cq := &kueuev1beta2.ClusterQueue{
			ObjectMeta: metav1.ObjectMeta{
				Name:   "cq-a",
				Labels: map[string]string{"app.kubernetes.io/part-of": "kueue-optimizer", "helm.sh/chart": "acme-chart"},
			},
			Spec: kueuev1beta2.ClusterQueueSpec{
				NamespaceSelector: &metav1.LabelSelector{
					MatchLabels: map[string]string{"app.kubernetes.io/part-of": "kueue-optimizer"},
				},
			},
		}
		sanCQ := SanitizeClusterQueue(cq, h)
		cqLabels := sanCQ["metadata"].(map[string]any)["labels"].(map[string]any)
		if cqLabels["app.kubernetes.io/part-of"] != h.HashName("kueue-optimizer") || cqLabels["helm.sh/chart"] != h.HashName("acme-chart") {
			t.Errorf("ClusterQueue app/helm labels not hashed: %+v", cqLabels)
		}
		cqSel := sanCQ["spec"].(map[string]any)["namespaceSelector"].(map[string]any)["matchLabels"].(map[string]any)
		if cqSel["app.kubernetes.io/part-of"] != h.HashName("kueue-optimizer") {
			t.Errorf("ClusterQueue namespaceSelector app.kubernetes.io/part-of not hashed: %+v", cqSel)
		}

		cohort := &kueuev1beta2.Cohort{
			ObjectMeta: metav1.ObjectMeta{
				Name:   "cohort-a",
				Labels: map[string]string{"k8s-app": "my-cohort-app"},
			},
		}
		sanCohort := SanitizeCohort(cohort, h)
		if sanCohort["metadata"].(map[string]any)["labels"].(map[string]any)["k8s-app"] != h.HashName("my-cohort-app") {
			t.Errorf("Cohort k8s-app not hashed: %+v", sanCohort["metadata"])
		}

		lq := &kueuev1beta2.LocalQueue{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "lq-a",
				Namespace: "tenant-a",
				Labels:    map[string]string{"release": "r42"},
			},
		}
		sanLQ := SanitizeLocalQueue(lq, h)
		if sanLQ["metadata"].(map[string]any)["labels"].(map[string]any)["release"] != h.HashName("r42") {
			t.Errorf("LocalQueue release label not hashed: %+v", sanLQ["metadata"])
		}

		// PodAffinityTerm.NamespaceSelector must hash app/Helm labels identically to Namespace labels.
		aff := &corev1.Affinity{
			PodAffinity: &corev1.PodAffinity{
				RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{{
					TopologyKey: "kubernetes.io/hostname",
					NamespaceSelector: &metav1.LabelSelector{
						MatchLabels: map[string]string{"app.kubernetes.io/part-of": "kueue-optimizer"},
					},
				}},
			},
		}
		sanAff := SanitizeAffinity(aff, h)
		if sanAff.PodAffinity.RequiredDuringSchedulingIgnoredDuringExecution[0].NamespaceSelector.MatchLabels["app.kubernetes.io/part-of"] != h.HashName("kueue-optimizer") {
			t.Errorf("PodAffinityTerm.NamespaceSelector app.kubernetes.io/part-of not hashed")
		}

		// Workflow k8s-app label must be hashed too.
		gotWF := SanitizeLabels(map[string]string{"k8s-app": "secret-daemon"}, h)
		if gotWF["k8s-app"] != h.HashName("secret-daemon") {
			t.Errorf("workflow k8s-app not hashed: got %q", gotWF["k8s-app"])
		}

		// Node hardware labels must remain plain.
		node := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name: "hw-node",
				Labels: map[string]string{
					"gpu.nvidia.com/model": "H100",
					"kubernetes.io/os":     "linux",
					"app":                  "infra-node-tag",
				},
			},
		}
		sanNode := SanitizeNode(node, h)
		nLabels := sanNode["metadata"].(map[string]any)["labels"].(map[string]any)
		if nLabels["gpu.nvidia.com/model"] != "H100" || nLabels["kubernetes.io/os"] != "linux" {
			t.Errorf("Node hardware labels corrupted: %+v", nLabels)
		}
	})

	t.Run("P2-9 watch out-of-scope LocalQueue, virtual Cohort ParentName, ClusterQueue OnFlavors, and ScrapeOnce protectedValueSet", func(t *testing.T) {
		k8sClient := kubefake.NewClientset(
			&corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: DefaultKueueConfigMapName, Namespace: DefaultKueueNamespace},
				Data: map[string]string{
					"controller_manager_config.yaml": "apiVersion: config.kueue.x-k8s.io/v1beta2\nkind: Configuration\nmanagedJobsNamespaceSelector:\n  matchLabels:\n    env: ml\n",
				},
			},
			&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "in-scope", Labels: map[string]string{"env": "ml"}}},
			&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "out-of-scope", Labels: map[string]string{"env": "other"}}},
			&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n1", Labels: map[string]string{
				"custom.io/cohort":   "virtual-parent-cohort",
				"custom.io/flavor":   "on-flavor-tpu",
				"custom.io/other-ns": "out-of-scope",
			}}},
		)
		kueueClient := kueuefake.NewSimpleClientset(
			&kueuev1beta2.Cohort{
				ObjectMeta: metav1.ObjectMeta{Name: "child-cohort"},
				Spec: kueuev1beta2.CohortSpec{
					ParentName: "virtual-parent-cohort",
				},
			},
			&kueuev1beta2.ClusterQueue{
				ObjectMeta: metav1.ObjectMeta{Name: "cq-main"},
				Spec: kueuev1beta2.ClusterQueueSpec{
					AdmissionChecksStrategy: &kueuev1beta2.AdmissionChecksStrategy{
						AdmissionChecks: []kueuev1beta2.AdmissionCheckStrategyRule{{
							Name:      "ac-1",
							OnFlavors: []kueuev1beta2.ResourceFlavorReference{"on-flavor-tpu"},
						}},
					},
				},
			},
		)

		s := newTestScraper(t, Config{
			HashNames:          true,
			FullAnonymization:  true,
			HashSalt:           salt,
			KueueNamespace:     DefaultKueueNamespace,
			KueueConfigMapName: DefaultKueueConfigMapName,
		}, k8sClient, kueueClient, nil)

		// ScrapeOnce should register Namespaces & Kueue resources BEFORE sanitizing Nodes.
		s.ScrapeOnce(context.Background())
		infraEvs := readJSONLines[map[string]any](t, mustReadFile(t, s.cfg.InfraFile))
		var nodeLabels map[string]any
		for _, ev := range infraEvs {
			obj, _ := ev["payload"].(map[string]any)
			if obj != nil && obj["kind"] == "Node" {
				nodeLabels = obj["metadata"].(map[string]any)["labels"].(map[string]any)
			}
		}
		if nodeLabels == nil {
			t.Fatalf("expected Node event in ScrapeOnce output")
		}
		if nodeLabels["custom.io/cohort"] != s.hasher.HashName("virtual-parent-cohort") {
			t.Errorf("virtual Cohort.Spec.ParentName not hashed on Node: got %v", nodeLabels["custom.io/cohort"])
		}
		if nodeLabels["custom.io/flavor"] != s.hasher.HashName("on-flavor-tpu") {
			t.Errorf("ClusterQueue OnFlavors not hashed on Node: got %v", nodeLabels["custom.io/flavor"])
		}
		if nodeLabels["custom.io/other-ns"] != s.hasher.HashName("out-of-scope") {
			t.Errorf("out-of-scope Namespace not hashed on Node: got %v", nodeLabels["custom.io/other-ns"])
		}

		// Watch-added out-of-scope LocalQueue must still pre-register its names in protectedValueSet
		// while NOT emitting an infra.json event for the out-of-scope namespace.
		fw := watch.NewFake()
		kueueClient.PrependWatchReactor("localqueues", k8stesting.DefaultWatchReactor(fw, nil))
		bindings := s.kueueInfraBindings()
		var lqBinding kueueInfraBinding
		for _, b := range bindings {
			if b.kind == "LocalQueue" {
				lqBinding = b
			}
		}
		watchCtx, cancel := context.WithCancel(context.Background())
		readyCh := make(chan struct{}, 1)
		doneCh := make(chan struct{})
		go func() {
			defer close(doneCh)
			lqBinding.watch(watchCtx, "1", func() {
				select {
				case readyCh <- struct{}{}:
				default:
				}
			})
		}()
		<-readyCh
		fw.Add(&kueuev1beta2.LocalQueue{
			ObjectMeta: metav1.ObjectMeta{Name: "secret-out-lq", Namespace: "out-of-scope", ResourceVersion: "2"},
			Spec:       kueuev1beta2.LocalQueueSpec{ClusterQueue: "secret-out-cq"},
		})
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) && (!isProtectedValue(s.hasher, "secret-out-lq") || !isProtectedValue(s.hasher, "secret-out-cq")) {
			time.Sleep(5 * time.Millisecond)
		}
		cancel()
		fw.Stop()
		<-doneCh
		if !isProtectedValue(s.hasher, "secret-out-lq") || !isProtectedValue(s.hasher, "secret-out-cq") {
			t.Errorf("expected watch-added out-of-scope LocalQueue names registered in protectedValueSet")
		}
		for _, ev := range readJSONLines[map[string]any](t, mustReadFile(t, s.cfg.InfraFile)) {
			if obj, _ := ev["payload"].(map[string]any); obj != nil && obj["kind"] == "LocalQueue" {
				t.Errorf("expected out-of-scope LocalQueue NOT emitted to infra.json, got %+v", obj)
			}
		}
	})

	t.Run("P2-11 RayCluster HeadService.Status is cleared", func(t *testing.T) {
		rc := &rayv1.RayCluster{
			ObjectMeta: metav1.ObjectMeta{Name: "rc-status", Namespace: "default"},
			Spec: rayv1.RayClusterSpec{
				HeadGroupSpec: rayv1.HeadGroupSpec{
					HeadService: &corev1.Service{
						ObjectMeta: metav1.ObjectMeta{Name: "rc-head-svc"},
						Spec:       corev1.ServiceSpec{Type: corev1.ServiceTypeLoadBalancer},
						Status: corev1.ServiceStatus{
							LoadBalancer: corev1.LoadBalancerStatus{
								Ingress: []corev1.LoadBalancerIngress{{IP: "10.99.88.77", Hostname: "internal.corp.local"}},
							},
						},
					},
					Template: corev1.PodTemplateSpec{
						Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "ray-head", Image: "ray"}}},
					},
				},
			},
		}
		sanRC := SanitizeRayCluster(rc, DefaultPauseImage, NoopHasher{})
		rawBytes, _ := json.Marshal(sanRC)
		raw := string(rawBytes)
		if strings.Contains(raw, "10.99.88.77") || strings.Contains(raw, "internal.corp.local") {
			t.Fatalf("expected HeadService.Status LoadBalancer.Ingress stripped, got %s", raw)
		}
	})

	t.Run("P2-12 SanitizeTopology strips deniedNodeLabelKeys from Spec.Levels", func(t *testing.T) {
		topo := &kueuev1beta2.Topology{
			ObjectMeta: metav1.ObjectMeta{Name: "gke-tas"},
			Spec: kueuev1beta2.TopologySpec{
				Levels: []kueuev1beta2.TopologyLevel{
					{NodeLabel: "topology.gke.io/cluster"},
					{NodeLabel: "cloud.google.com/gke-cluster-name"},
					{NodeLabel: "cloud.google.com/gce-topology-block"},
					{NodeLabel: "kubernetes.io/hostname"},
				},
			},
		}
		san := SanitizeTopology(topo, NoopHasher{})
		levels := san["spec"].(map[string]any)["levels"].([]any)
		if len(levels) != 2 {
			t.Fatalf("expected 2 kept levels after stripping denied keys, got %d: %+v", len(levels), levels)
		}
		if levels[0].(map[string]any)["nodeLabel"] != "cloud.google.com/gce-topology-block" ||
			levels[1].(map[string]any)["nodeLabel"] != "kubernetes.io/hostname" {
			t.Errorf("unexpected remaining levels: %+v", levels)
		}
	})

	t.Run("P2-13 strip-before-hash prevents admission-injected values from polluting dictionary", func(t *testing.T) {
		h := NewSensitiveDataHasherWithOptions(HasherOptions{FullAnonymization: true, Salt: salt, RecordDictionary: true})
		job := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{Name: "j-clean", Namespace: "default"},
			Spec: batchv1.JobSpec{
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{
						Labels: map[string]string{
							"kueue.x-k8s.io/workload":           "phantom-wl-label",
							"kueue.x-k8s.io/cluster-queue-name": "phantom-cq-label",
							"kueue.x-k8s.io/local-queue-name":   "phantom-lq-label",
							"kueue.x-k8s.io/podset":             "phantom-ps-label",
						},
						Annotations: map[string]string{
							"kueue.x-k8s.io/workload":           "phantom-wl-annot",
							"kueue.x-k8s.io/cluster-queue-name": "phantom-cq-annot",
						},
					},
					Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "img"}}},
				},
			},
		}
		_ = SanitizeJob(job, DefaultPauseImage, h)

		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "standalone-clean",
				Namespace: "default",
				Labels: map[string]string{
					KueueQueueLabel:                     "real-lq",
					"kueue.x-k8s.io/workload":           "phantom-pod-wl",
					"kueue.x-k8s.io/cluster-queue-name": "phantom-pod-cq",
				},
				Annotations: map[string]string{
					"kueue.x-k8s.io/podset": "phantom-pod-ps",
				},
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "img"}}},
		}
		_ = SanitizeStandaloneKueuePod(pod, DefaultPauseImage, h)

		entries := DictionaryEntries(h)
		if DictionaryLen(h) != len(entries) {
			t.Errorf("DictionaryLen=%d != len(DictionaryEntries)=%d", DictionaryLen(h), len(entries))
		}
		for _, e := range entries {
			if strings.HasPrefix(e.Original, "phantom-") {
				t.Errorf("stripped admission-injected value %q leaked into dictionary!", e.Original)
			}
		}
	})

	t.Run("P2-14 --extra-hash-labels=kubernetes.io/* without full-anon preserves kubernetes.io/metadata.name and scrubConditionMessage scrubs underscore secrets", func(t *testing.T) {
		h := NewSensitiveDataHasher([]string{"kubernetes.io/*"}, salt)
		ns := &corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				Name: "team-alpha",
				Labels: map[string]string{
					"kubernetes.io/metadata.name": "team-alpha",
					"kubernetes.io/custom":        "custom-val",
				},
			},
		}
		sanNS := SanitizeNamespace(ns, h)
		nsLabels := sanNS["metadata"].(map[string]any)["labels"].(map[string]any)
		if nsLabels["kubernetes.io/metadata.name"] != "team-alpha" {
			t.Errorf("expected kubernetes.io/metadata.name plain without --full-anonymization, got %v", nsLabels["kubernetes.io/metadata.name"])
		}
		if nsLabels["kubernetes.io/custom"] != h.HashName("custom-val") {
			t.Errorf("expected kubernetes.io/custom hashed via --extra-hash-labels, got %v", nsLabels["kubernetes.io/custom"])
		}

		// Under --full-anonymization, non-system kubernetes.io/metadata.name is still hashed while system ns stays plain.
		hFull := NewSensitiveDataHasherWithOptions(HasherOptions{
			ExtraLabels:       []string{"kubernetes.io/*"},
			Salt:              salt,
			FullAnonymization: true,
		})
		sanNSFull := SanitizeNamespace(ns, hFull)
		if sanNSFull["metadata"].(map[string]any)["labels"].(map[string]any)["kubernetes.io/metadata.name"] != hFull.HashNameForKind("Namespace", "team-alpha") {
			t.Errorf("expected full-anon kubernetes.io/metadata.name hashed")
		}

		// scrubConditionMessage must scrub underscore-prefixed secrets (client_secret, access_key).
		scrubbed := scrubConditionMessage("auth failed client_secret=supersecret123 access_key=AKIAEXAMPLE999 ok", NoopHasher{})
		if strings.Contains(scrubbed, "supersecret123") || strings.Contains(scrubbed, "AKIAEXAMPLE999") {
			t.Errorf("underscore-prefixed secrets not scrubbed: %q", scrubbed)
		}
	})

	t.Run("Perf Node heartbeat fast-path works under full-anonymization and invalidates on new protected name", func(t *testing.T) {
		t0 := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)
		s := newTestScraper(t, Config{
			HashNames:         true,
			FullAnonymization: true,
			HashSalt:          salt,
		}, nil, nil, nil)

		n := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name:            "fa-node",
				ResourceVersion: "1",
				Labels:          map[string]string{"custom.io/dedicated": "late-namespace"},
			},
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

		// Unchanged heartbeat under --full-anonymization -> suppressed via fast-path.
		hb1 := n.DeepCopy()
		hb1.ResourceVersion = "2"
		hb1.Status.Conditions[0].LastHeartbeatTime = metav1.NewTime(t0.Add(5 * time.Second))
		s.handleNodeWatchEventAt(watch.Modified, hb1, t0.Add(5*time.Second))

		// Now register "late-namespace" in protectedValueSet (bumping generation).
		// Next heartbeat MUST NOT skip via fast-path so Node's custom.io/dedicated updates to hashed value!
		registerProtectedName(s.hasher, "Namespace", "late-namespace")
		hb2 := n.DeepCopy()
		hb2.ResourceVersion = "3"
		hb2.Status.Conditions[0].LastHeartbeatTime = metav1.NewTime(t0.Add(10 * time.Second))
		s.handleNodeWatchEventAt(watch.Modified, hb2, t0.Add(10*time.Second))

		evs := readJSONLines[map[string]any](t, mustReadFile(t, s.cfg.InfraFile))
		if len(evs) != 2 || evs[0]["eventType"] != string(EventNew) || evs[1]["eventType"] != string(EventUpdate) {
			t.Fatalf("expected [New, Update] after protectedValueSet bump, got %d: %+v", len(evs), evs)
		}
		initialLabels := evs[0]["payload"].(map[string]any)["metadata"].(map[string]any)["labels"].(map[string]any)
		if initialLabels["custom.io/dedicated"] != "late-namespace" {
			t.Errorf("expected initial Node label plain before protectedValueSet registration, got %v", initialLabels["custom.io/dedicated"])
		}
		updatedLabels := evs[1]["payload"].(map[string]any)["metadata"].(map[string]any)["labels"].(map[string]any)
		if updatedLabels["custom.io/dedicated"] != s.hasher.HashName("late-namespace") {
			t.Errorf("expected updated Node label hashed after protectedValueSet invalidation, got %v", updatedLabels["custom.io/dedicated"])
		}
	})
}

func TestSessionSubdirAndCollisionHandling(t *testing.T) {
	baseDir := t.TempDir()
	extExec := filepath.Join(t.TempDir(), "custom-exec.json")
	dictPath := filepath.Join(t.TempDir(), "dict.txt")
	var stderr bytes.Buffer

	cfg1, _, _, err := parseFlags("cluster-scraper", []string{
		"--output-dir", baseDir,
		"--session-subdir",
		"--execution-time-file", extExec,
		"--hash-names",
		"--dictionary-file", dictPath,
	}, &stderr)
	if err != nil {
		t.Fatalf("parseFlags failed: %v (stderr=%s)", err, stderr.String())
	}
	if !cfg1.SessionSubdir || cfg1.OutputDir != baseDir {
		t.Fatalf("expected SessionSubdir=true OutputDir=%q, got SessionSubdir=%v OutputDir=%q", baseDir, cfg1.SessionSubdir, cfg1.OutputDir)
	}

	ts := time.Date(2026, 12, 9, 15, 30, 0, 0, time.UTC)
	if err := applySessionSubdir(&cfg1, ts); err != nil {
		t.Fatalf("applySessionSubdir #1 failed: %v", err)
	}
	wantDir1 := filepath.Join(baseDir, "scrape-20261209T153000Z")
	if cfg1.OutputDir != wantDir1 {
		t.Fatalf("OutputDir = %q, want %q", cfg1.OutputDir, wantDir1)
	}
	if cfg1.InfraFile != filepath.Join(wantDir1, "infra.json") {
		t.Errorf("InfraFile = %q, want %q", cfg1.InfraFile, filepath.Join(wantDir1, "infra.json"))
	}
	if cfg1.WorkflowsFile != filepath.Join(wantDir1, "workflows.json") {
		t.Errorf("WorkflowsFile = %q, want %q", cfg1.WorkflowsFile, filepath.Join(wantDir1, "workflows.json"))
	}
	if cfg1.ExecutionTimeFile != extExec {
		t.Errorf("external ExecutionTimeFile should not be rebased: got %q, want %q", cfg1.ExecutionTimeFile, extExec)
	}

	// Second call at the exact same UTC second must allocate -1 instead of colliding.
	cfg2, _, _, err := parseFlags("cluster-scraper", []string{
		"--output-dir", baseDir,
		"--session-subdir",
	}, &stderr)
	if err != nil {
		t.Fatalf("parseFlags #2 failed: %v", err)
	}
	if err := applySessionSubdir(&cfg2, ts); err != nil {
		t.Fatalf("applySessionSubdir #2 failed: %v", err)
	}
	wantDir2 := filepath.Join(baseDir, "scrape-20261209T153000Z-1")
	if cfg2.OutputDir != wantDir2 {
		t.Fatalf("OutputDir #2 = %q, want %q", cfg2.OutputDir, wantDir2)
	}

	// Dictionary inside --output-dir must still be rejected with --session-subdir.
	stderr.Reset()
	if _, _, _, err := parseFlags("cluster-scraper", []string{
		"--output-dir", baseDir,
		"--session-subdir",
		"--hash-names",
		"--dictionary-file", filepath.Join(baseDir, "dict.txt"),
	}, &stderr); err == nil {
		t.Fatalf("expected parseFlags to reject --dictionary-file inside --output-dir")
	}
}

func TestCheckReadyMarkerFileCLI(t *testing.T) {
	tmp := t.TempDir()
	missing := filepath.Join(tmp, "missing.json")
	var outBuf, errBuf bytes.Buffer
	emptyEnv := func(string) string { return "" }
	if code := runMain([]string{"cluster-scraper", "--check-ready-file", missing}, &outBuf, &errBuf, emptyEnv); code != 1 {
		t.Fatalf("expected exit 1 for missing ready file, got %d", code)
	}

	notReady := filepath.Join(tmp, "not-ready.json")
	if err := os.WriteFile(notReady, []byte(`{"ready":false}`), 0o600); err != nil {
		t.Fatalf("write notReady: %v", err)
	}
	errBuf.Reset()
	if code := runMain([]string{"cluster-scraper", "--check-ready-file", notReady}, &outBuf, &errBuf, emptyEnv); code != 1 {
		t.Fatalf("expected exit 1 for ready=false, got %d", code)
	}

	badJSON := filepath.Join(tmp, "bad.json")
	if err := os.WriteFile(badJSON, []byte(`not-json`), 0o600); err != nil {
		t.Fatalf("write badJSON: %v", err)
	}
	errBuf.Reset()
	if code := runMain([]string{"cluster-scraper", "--check-ready-file", badJSON}, &outBuf, &errBuf, emptyEnv); code != 1 {
		t.Fatalf("expected exit 1 for malformed JSON, got %d", code)
	}

	readyPath := filepath.Join(tmp, "ready.json")
	if err := writeReadyMarkerFile(readyPath, time.Now().UTC(), "prod-a"); err != nil {
		t.Fatalf("writeReadyMarkerFile: %v", err)
	}
	errBuf.Reset()
	outBuf.Reset()
	if code := runMain([]string{"cluster-scraper", "--check-ready-file", readyPath}, &outBuf, &errBuf, emptyEnv); code != 0 {
		t.Fatalf("expected exit 0 for valid ready marker, got %d (stderr=%q)", code, errBuf.String())
	}
	if outBuf.Len() != 0 {
		t.Errorf("expected silent stdout on --check-ready-file success, got %q", outBuf.String())
	}

	// Symlink to ready marker must be rejected.
	linkPath := filepath.Join(tmp, "link.json")
	if err := os.Symlink(readyPath, linkPath); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	errBuf.Reset()
	if code := runMain([]string{"cluster-scraper", "--check-ready-file", linkPath}, &outBuf, &errBuf, emptyEnv); code != 1 {
		t.Fatalf("expected exit 1 for symlink ready marker, got %d", code)
	}
}

func TestScraperRunRemovesStaleReadyFileBeforeSync(t *testing.T) {
	tmpDir := t.TempDir()
	readyPath := filepath.Join(t.TempDir(), "ready.json")
	staleTime := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	if err := writeReadyMarkerFile(readyPath, staleTime, "stale"); err != nil {
		t.Fatalf("write stale ready marker: %v", err)
	}

	infraLog, err := NewJSONEventLog(filepath.Join(tmpDir, "infra.json"))
	if err != nil {
		t.Fatalf("NewJSONEventLog infra: %v", err)
	}
	defer func() { _ = infraLog.Close() }()
	wfLog, err := NewJSONEventLog(filepath.Join(tmpDir, "workflows.json"))
	if err != nil {
		t.Fatalf("NewJSONEventLog workflows: %v", err)
	}
	defer func() { _ = wfLog.Close() }()
	execLog, err := NewJSONEventLog(filepath.Join(tmpDir, "execution-time.json"))
	if err != nil {
		t.Fatalf("NewJSONEventLog exec: %v", err)
	}
	defer func() { _ = execLog.Close() }()

	s := NewScraper(Config{
		Interval:          5 * time.Second,
		ClusterName:       "fresh",
		ReadyFile:         readyPath,
		InfraFile:         filepath.Join(tmpDir, "infra.json"),
		WorkflowsFile:     filepath.Join(tmpDir, "workflows.json"),
		ExecutionTimeFile: filepath.Join(tmpDir, "execution-time.json"),
	}, kubefake.NewSimpleClientset(), kueuefake.NewSimpleClientset(), jobsetfake.NewSimpleClientset(), nil, infraLog, wfLog, execLog)

	// Pre-canceled context exits immediately without writing a new ready marker; the stale one must be gone.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := s.Run(ctx); err != nil {
		t.Fatalf("Scraper.Run: %v", err)
	}
	if _, err := os.Stat(readyPath); !os.IsNotExist(err) {
		t.Fatalf("expected stale ReadyFile to be removed before Phase A, stat err=%v", err)
	}
}

func TestSimpleWorkflowPreCheckRunsOnLockedBeforeParentCheck(t *testing.T) {
	t0 := time.Date(2026, 12, 11, 6, 0, 0, 0, time.UTC)

	t.Run("out-of-order RayCluster before RayJob links child Pods to RayJob and Workload", func(t *testing.T) {
		s := newTestScraper(t, Config{}, nil, nil, nil)
		rc := &rayv1.RayCluster{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "rj-parent-raycluster-abcde",
				Namespace:         "ai-lab",
				UID:               "rc-uid-1",
				CreationTimestamp: metav1.NewTime(t0),
				OwnerReferences:   []metav1.OwnerReference{{APIVersion: rayv1.GroupVersion.String(), Kind: "RayJob", Name: "rj-parent", Controller: ptr.To(true)}},
			},
			Spec: rayv1.RayClusterSpec{
				Suspend: ptr.To(false),
				HeadGroupSpec: rayv1.HeadGroupSpec{
					Template: corev1.PodTemplateSpec{
						Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "ray-head", Image: DefaultPauseImage}}},
					},
				},
			},
		}
		rj := &rayv1.RayJob{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "rj-parent",
				Namespace:         "ai-lab",
				UID:               "rj-uid-1",
				CreationTimestamp: metav1.NewTime(t0),
				Labels:            map[string]string{KueueQueueLabel: "lq-a"},
			},
			Spec: rayv1.RayJobSpec{Suspend: false},
		}
		wl := &kueuev1beta2.Workload{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "rayjob-rj-parent-11111",
				Namespace:         "ai-lab",
				UID:               "wl-uid-rj",
				CreationTimestamp: metav1.NewTime(t0),
				OwnerReferences:   []metav1.OwnerReference{{APIVersion: rayv1.GroupVersion.String(), Kind: "RayJob", Name: "rj-parent", Controller: ptr.To(true)}},
			},
			Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-a"},
			Status: kueuev1beta2.WorkloadStatus{
				Admission:  &kueuev1beta2.Admission{ClusterQueue: "cq-a"},
				Conditions: []metav1.Condition{{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0.Add(time.Second))}},
			},
		}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "rj-parent-raycluster-abcde-head-xyz",
				Namespace:         "ai-lab",
				UID:               "pod-uid-rj",
				CreationTimestamp: metav1.NewTime(t0.Add(2 * time.Second)),
				Labels:            map[string]string{"ray.io/cluster": rc.Name, "ray.io/node-type": "head"},
				OwnerReferences:   []metav1.OwnerReference{{APIVersion: rayv1.GroupVersion.String(), Kind: "RayCluster", Name: rc.Name, Controller: ptr.To(true)}},
			},
			Spec: corev1.PodSpec{
				NodeName:   "n1",
				Containers: []corev1.Container{{Name: "ray-head", Image: DefaultPauseImage}},
			},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}

		// Out-of-order watch arrival: child RayCluster arrives before parent RayJob.
		s.handleRayClusterWatchEventAt(watch.Added, rc, t0)
		s.handleRayJobWatchEventAt(watch.Added, rj, t0.Add(time.Second), false)
		s.handleWorkloadWatchEventAt(watch.Added, wl, t0.Add(2*time.Second))
		s.handlePodWatchEventAt(watch.Added, pod, t0.Add(3*time.Second), false)

		evs := readJSONLines[InfraEvent](t, mustReadFile(t, s.cfg.InfraFile))
		if len(evs) != 1 || evs[0].Payload == nil {
			t.Fatalf("expected 1 Pod InfraEvent, got %d: %+v", len(evs), evs)
		}
		plBytes, _ := json.Marshal(evs[0].Payload)
		var pl ScrapedPodPayload
		if err := json.Unmarshal(plBytes, &pl); err != nil {
			t.Fatalf("unmarshal Pod payload: %v", err)
		}
		if pl.OwnerKind != "RayJob" || pl.OwnerName != "rj-parent" || pl.WorkloadName != "rayjob-rj-parent-11111" {
			t.Fatalf("Pod linkage = (ownerKind=%q ownerName=%q workloadName=%q), want (RayJob, rj-parent, rayjob-rj-parent-11111)", pl.OwnerKind, pl.OwnerName, pl.WorkloadName)
		}
	})

	t.Run("out-of-order Job before JobSet links child Pods to JobSet and Workload", func(t *testing.T) {
		s := newTestScraper(t, Config{}, nil, nil, nil)
		job := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "js-parent-workers-0",
				Namespace:         "ai-lab",
				UID:               "job-uid-js",
				CreationTimestamp: metav1.NewTime(t0),
				OwnerReferences:   []metav1.OwnerReference{{APIVersion: jobsetv1alpha2.GroupVersion.String(), Kind: "JobSet", Name: "js-parent", Controller: ptr.To(true)}},
			},
			Spec: batchv1.JobSpec{
				Suspend:  ptr.To(false),
				Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: DefaultPauseImage}}}},
			},
		}
		js := &jobsetv1alpha2.JobSet{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "js-parent",
				Namespace:         "ai-lab",
				UID:               "js-uid-1",
				CreationTimestamp: metav1.NewTime(t0),
				Labels:            map[string]string{KueueQueueLabel: "lq-a"},
			},
			Spec: jobsetv1alpha2.JobSetSpec{
				Suspend: ptr.To(false),
				ReplicatedJobs: []jobsetv1alpha2.ReplicatedJob{{
					Name: "workers",
					Template: batchv1.JobTemplateSpec{
						Spec: batchv1.JobSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: DefaultPauseImage}}}}},
					},
				}},
			},
		}
		wl := &kueuev1beta2.Workload{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "jobset-js-parent-11111",
				Namespace:         "ai-lab",
				UID:               "wl-uid-js",
				CreationTimestamp: metav1.NewTime(t0),
				OwnerReferences:   []metav1.OwnerReference{{APIVersion: jobsetv1alpha2.GroupVersion.String(), Kind: "JobSet", Name: "js-parent", Controller: ptr.To(true)}},
			},
			Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-a"},
			Status: kueuev1beta2.WorkloadStatus{
				Admission:  &kueuev1beta2.Admission{ClusterQueue: "cq-a"},
				Conditions: []metav1.Condition{{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0.Add(time.Second))}},
			},
		}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "js-parent-workers-0-0-abc",
				Namespace:         "ai-lab",
				UID:               "pod-uid-js",
				CreationTimestamp: metav1.NewTime(t0.Add(2 * time.Second)),
				Labels:            map[string]string{"batch.kubernetes.io/job-name": job.Name},
				OwnerReferences:   []metav1.OwnerReference{{APIVersion: "batch/v1", Kind: "Job", Name: job.Name, Controller: ptr.To(true)}},
			},
			Spec: corev1.PodSpec{
				NodeName:   "n1",
				Containers: []corev1.Container{{Name: "c", Image: DefaultPauseImage}},
			},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}

		// Out-of-order watch arrival: child Job arrives before parent JobSet.
		s.handleJobWatchEventAt(watch.Added, job, t0, false)
		s.handleJobSetWatchEventAt(watch.Added, js, t0.Add(time.Second), false)
		s.handleWorkloadWatchEventAt(watch.Added, wl, t0.Add(2*time.Second))
		s.handlePodWatchEventAt(watch.Added, pod, t0.Add(3*time.Second), false)

		evs := readJSONLines[InfraEvent](t, mustReadFile(t, s.cfg.InfraFile))
		if len(evs) != 1 || evs[0].Payload == nil {
			t.Fatalf("expected 1 Pod InfraEvent, got %d: %+v", len(evs), evs)
		}
		plBytes, _ := json.Marshal(evs[0].Payload)
		var pl ScrapedPodPayload
		if err := json.Unmarshal(plBytes, &pl); err != nil {
			t.Fatalf("unmarshal Pod payload: %v", err)
		}
		if pl.OwnerKind != "JobSet" || pl.OwnerName != "js-parent" || pl.WorkloadName != "jobset-js-parent-11111" {
			t.Fatalf("Pod linkage = (ownerKind=%q ownerName=%q workloadName=%q), want (JobSet, js-parent, jobset-js-parent-11111)", pl.OwnerKind, pl.OwnerName, pl.WorkloadName)
		}
	})

	t.Run("Phase-A non-Kueue child Job and RayCluster watch.Deleted cleans map entries without leak", func(t *testing.T) {
		nonKueueJob := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Name:            "nk-js-job-0",
				Namespace:       "ai-lab",
				UID:             "nk-job-uid",
				OwnerReferences: []metav1.OwnerReference{{APIVersion: jobsetv1alpha2.GroupVersion.String(), Kind: "JobSet", Name: "nk-js", Controller: ptr.To(true)}},
			},
			Spec: batchv1.JobSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: DefaultPauseImage}}}}},
		}
		nonKueueRC := &rayv1.RayCluster{
			ObjectMeta: metav1.ObjectMeta{
				Name:            "nk-rj-rc",
				Namespace:       "ai-lab",
				UID:             "nk-rc-uid",
				OwnerReferences: []metav1.OwnerReference{{APIVersion: rayv1.GroupVersion.String(), Kind: "RayJob", Name: "nk-rj", Controller: ptr.To(true)}},
			},
			Spec: rayv1.RayClusterSpec{
				HeadGroupSpec: rayv1.HeadGroupSpec{
					Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "ray-head", Image: DefaultPauseImage}}}},
				},
			},
		}
		rcUnstructured, err := runtime.DefaultUnstructuredConverter.ToUnstructured(nonKueueRC)
		if err != nil {
			t.Fatalf("to unstructured: %v", err)
		}
		rcU := &unstructured.Unstructured{Object: rcUnstructured}
		rcU.SetGroupVersionKind(rayv1.GroupVersion.WithKind("RayCluster"))

		kubeClient := kubefake.NewSimpleClientset(
			&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ai-lab"}},
			nonKueueJob,
		)
		scheme := runtime.NewScheme()
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
			rayClusterGVR: "RayClusterList",
			rayJobGVR:     "RayJobList",
			lwsGVR:        "LeaderWorkerSetList",
		}, rcU)
		s := newTestScraper(t, Config{}, kubeClient, kueuefake.NewSimpleClientset(), dynClient)

		_ = s.collectInitialStartupPhaseA(context.Background())
		s.mu.Lock()
		gotJS := s.jobToJobSet["ai-lab/nk-js-job-0"]
		gotRJ := s.rayClusterToRayJob["ai-lab/nk-rj-rc"]
		s.mu.Unlock()
		if gotJS != "nk-js" || gotRJ != "nk-rj" {
			t.Fatalf("expected Phase A to index non-Kueue child links, got jobToJobSet=%q rayClusterToRayJob=%q", gotJS, gotRJ)
		}

		s.handleJobWatchEventAt(watch.Deleted, nonKueueJob, t0.Add(5*time.Second), false)
		s.handleRayClusterWatchEventAt(watch.Deleted, nonKueueRC, t0.Add(5*time.Second))

		s.mu.Lock()
		_, leakedJob := s.jobToJobSet["ai-lab/nk-js-job-0"]
		_, leakedRC := s.rayClusterToRayJob["ai-lab/nk-rj-rc"]
		s.mu.Unlock()
		if leakedJob || leakedRC {
			t.Fatalf("expected Phase-A non-Kueue child entries deleted on watch.Deleted, got leakedJob=%v leakedRC=%v", leakedJob, leakedRC)
		}
	})
}

func TestScrapePeriodicOnlyRescrapesNamespacesWhenScopeSelectorChanges(t *testing.T) {
	t0 := time.Date(2026, 12, 11, 6, 0, 0, 0, time.UTC)

	t.Run("broadening selector via ConfigMap update and reverting via deletion emits newly-in-scope Namespaces with active watch", func(t *testing.T) {
		cm := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: DefaultKueueConfigMapName, Namespace: DefaultKueueNamespace},
			Data: map[string]string{
				"controller_manager_config.yaml": "apiVersion: config.kueue.x-k8s.io/v1beta2\nkind: Configuration\nmanagedJobsNamespaceSelector:\n  matchLabels:\n    env: prod\n",
			},
		}
		kubeClient := kubefake.NewSimpleClientset(
			cm,
			&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-prod", ResourceVersion: "1", Labels: map[string]string{"env": "prod"}}},
			&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-staging", ResourceVersion: "2", Labels: map[string]string{"env": "staging"}}},
			&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-other", ResourceVersion: "3", Labels: map[string]string{"env": "other"}}},
		)
		s := newTestScraper(t, Config{
			KueueNamespace:     DefaultKueueNamespace,
			KueueConfigMapName: DefaultKueueConfigMapName,
		}, kubeClient, kueuefake.NewSimpleClientset(), nil)

		ctx := context.Background()
		s.scrapeOnceAt(ctx, t0, nil)
		s.setWatchActive("Namespace", true)

		seenNamespaces := func() map[string]bool {
			out := map[string]bool{}
			for _, ev := range readJSONLines[InfraEvent](t, mustReadFile(t, s.cfg.InfraFile)) {
				if ev.Payload == nil {
					continue
				}
				if m, ok := ev.Payload.(map[string]any); ok && m["kind"] == "Namespace" {
					meta, _ := m["metadata"].(map[string]any)
					if name, _ := meta["name"].(string); name != "" {
						out[name] = true
					}
				}
			}
			return out
		}
		initial := seenNamespaces()
		if !initial["ns-prod"] || initial["ns-staging"] || initial["ns-other"] {
			t.Fatalf("unexpected initial Namespaces: %v", initial)
		}

		// 1. Broaden managedJobsNamespaceSelector to include env in [prod, staging].
		cmUpdated := cm.DeepCopy()
		cmUpdated.Data["controller_manager_config.yaml"] = "apiVersion: config.kueue.x-k8s.io/v1beta2\nkind: Configuration\nmanagedJobsNamespaceSelector:\n  matchExpressions:\n    - key: env\n      operator: In\n      values: [prod, staging]\n"
		if _, err := kubeClient.CoreV1().ConfigMaps(DefaultKueueNamespace).Update(ctx, cmUpdated, metav1.UpdateOptions{}); err != nil {
			t.Fatalf("update ConfigMap: %v", err)
		}
		s.scrapePeriodicOnly(ctx, t0.Add(10*time.Second))

		afterBroaden := seenNamespaces()
		if !afterBroaden["ns-staging"] {
			t.Fatalf("expected newly-in-scope ns-staging emitted after selector broadened, got %v", afterBroaden)
		}
		if afterBroaden["ns-other"] {
			t.Fatalf("expected out-of-scope ns-other not emitted yet, got %v", afterBroaden)
		}

		// 2. Delete ConfigMap so scope reverts to Kueue default (including ns-other).
		if err := kubeClient.CoreV1().ConfigMaps(DefaultKueueNamespace).Delete(ctx, DefaultKueueConfigMapName, metav1.DeleteOptions{}); err != nil {
			t.Fatalf("delete ConfigMap: %v", err)
		}
		s.scrapePeriodicOnly(ctx, t0.Add(20*time.Second))

		afterDelete := seenNamespaces()
		if !afterDelete["ns-other"] {
			t.Fatalf("expected ns-other emitted after ConfigMap deletion reverted scope selector to default, got %v", afterDelete)
		}
	})

	t.Run("unchanged selector with active Namespace watch does not trigger extra Namespace list", func(t *testing.T) {
		cm := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: DefaultKueueConfigMapName, Namespace: DefaultKueueNamespace},
			Data: map[string]string{
				"controller_manager_config.yaml": "apiVersion: config.kueue.x-k8s.io/v1beta2\nkind: Configuration\nmanagedJobsNamespaceSelector:\n  matchLabels:\n    env: prod\n",
			},
		}
		kubeClient := kubefake.NewSimpleClientset(
			cm,
			&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-prod", ResourceVersion: "1", Labels: map[string]string{"env": "prod"}}},
		)
		s := newTestScraper(t, Config{
			KueueNamespace:     DefaultKueueNamespace,
			KueueConfigMapName: DefaultKueueConfigMapName,
		}, kubeClient, kueuefake.NewSimpleClientset(), nil)

		ctx := context.Background()
		s.scrapeOnceAt(ctx, t0, nil)
		s.setWatchActive("Namespace", true)

		var nsListCalls atomic.Int32
		kubeClient.PrependReactor("list", "namespaces", func(action k8stesting.Action) (bool, runtime.Object, error) {
			nsListCalls.Add(1)
			return false, nil, nil
		})

		s.scrapePeriodicOnly(ctx, t0.Add(10*time.Second))
		if got := nsListCalls.Load(); got != 0 {
			t.Fatalf("expected 0 Namespace list calls when selector is unchanged and watch is active, got %d", got)
		}
	})
}
