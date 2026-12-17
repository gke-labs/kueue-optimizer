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
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	nodev1 "k8s.io/api/node/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	kubefake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	kueuefake "sigs.k8s.io/kueue/client-go/clientset/versioned/fake"
)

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
