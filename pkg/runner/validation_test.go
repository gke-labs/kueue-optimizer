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

package runner

import (
	"encoding/json"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func TestValidateWorkflowEvents(t *testing.T) {
	valid := []schema.WorkflowEvent{
		{
			EventType:  "New",
			HasPayload: true,
			Payload: schema.WorkflowPayload{
				ObjectKind: "Job",
				Name:       "j1",
				Namespace:  "default",
				Object: &unstructured.Unstructured{Object: map[string]any{
					"apiVersion": "batch/v1",
					"kind":       "Job",
					"metadata":   map[string]any{"name": "j1", "namespace": "default"},
				}},
			},
		},
		{
			EventType:  "New",
			HasPayload: true,
			Payload: schema.WorkflowPayload{
				ObjectKind: "JobSet",
				Name:       "js1",
				Namespace:  "default",
				Object: &unstructured.Unstructured{Object: map[string]any{
					"apiVersion": "jobset.x-k8s.io/v1alpha2",
					"kind":       "JobSet",
					"metadata":   map[string]any{"name": "js1", "namespace": "default"},
				}},
			},
		},
	}
	if err := ValidateWorkflowEvents(valid, "workflows.json"); err != nil {
		t.Fatalf("expected valid events to pass, got %v", err)
	}

	invalid := []schema.WorkflowEvent{
		{
			EventType:  "New",
			HasPayload: true,
			Payload: schema.WorkflowPayload{
				ObjectKind: "SparkApplication",
				Name:       "bad",
				Namespace:  "default",
				Object: &unstructured.Unstructured{Object: map[string]any{
					"apiVersion": "custom.io/v1",
					"kind":       "SparkApplication",
					"metadata":   map[string]any{"name": "bad", "namespace": "default"},
				}},
			},
		},
	}
	if err := ValidateWorkflowEvents(invalid, "workflows.json"); err == nil {
		t.Fatalf("expected unsupported SparkApplication kind to be rejected")
	}
}

func TestPrepareNodeManifestExtraResourcesAndHugepages(t *testing.T) {
	longName := strings.Repeat("a", 70)
	rawNode := &corev1.Node{
		TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Node"},
		ObjectMeta: metav1.ObjectMeta{Name: longName},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:              resource.MustParse("64"),
				corev1.ResourceMemory:           resource.MustParse("256Gi"),
				corev1.ResourcePods:             resource.MustParse("110"),
				"hugepages-1Gi":                 resource.MustParse("16Gi"),
				"nvidia.com/gpu":                resource.MustParse("8"),
				"rdma/hca_shared":               resource.MustParse("4"),
				corev1.ResourceEphemeralStorage: resource.MustParse("500Gi"),
			},
		},
	}

	prepared := PrepareNodeManifest(rawNode, 3)

	if host := prepared.Labels["kubernetes.io/hostname"]; len(host) > 63 {
		t.Fatalf("hostname label exceeded 63 chars: %d (%q)", len(host), host)
	}
	if prepared.Annotations["kueue-optimizer.gke.io/node-accel-resource"] != "nvidia.com/gpu" {
		t.Fatalf("expected nvidia.com/gpu accelerator, got %q", prepared.Annotations["kueue-optimizer.gke.io/node-accel-resource"])
	}
	if prepared.Annotations["kueue-optimizer.gke.io/node-accel-count"] != "8" {
		t.Fatalf("expected accel count 8, got %q", prepared.Annotations["kueue-optimizer.gke.io/node-accel-count"])
	}
	extraRaw := prepared.Annotations["kueue-optimizer.gke.io/node-extra-resources"]
	if extraRaw == "" {
		t.Fatalf("expected node-extra-resources annotation to be populated")
	}
	var extra map[string]string
	if err := json.Unmarshal([]byte(extraRaw), &extra); err != nil {
		t.Fatalf("unmarshal node-extra-resources: %v", err)
	}
	if extra["rdma/hca_shared"] != "4" {
		t.Fatalf("expected rdma/hca_shared=4 in extra resources, got %v", extra)
	}
	if extra["hugepages-1Gi"] != "16Gi" {
		t.Fatalf("expected hugepages-1Gi=16Gi in extra resources, got %v", extra)
	}
	if prepared.Spec.PodCIDR == "" {
		t.Fatalf("expected podCIDR to be synthesized on prepared KWOK node")
	}
}

func TestFilterAndAttachCQAdmissionChecks(t *testing.T) {
	cq := &kueuev1beta2.ClusterQueue{
		TypeMeta:   metav1.TypeMeta{APIVersion: "kueue.x-k8s.io/v1beta2", Kind: "ClusterQueue"},
		ObjectMeta: metav1.ObjectMeta{Name: "cq-a"},
		Spec: kueuev1beta2.ClusterQueueSpec{
			ResourceGroups: []kueuev1beta2.ResourceGroup{
				{
					CoveredResources: []corev1.ResourceName{corev1.ResourceCPU},
					Flavors: []kueuev1beta2.FlavorQuotas{
						{Name: "f1"},
						{Name: "gpu-flv"},
					},
				},
			},
			AdmissionChecksStrategy: &kueuev1beta2.AdmissionChecksStrategy{
				AdmissionChecks: []kueuev1beta2.AdmissionCheckStrategyRule{
					{Name: "provisioning-ac"},
					{Name: "mk-ac", OnFlavors: []kueuev1beta2.ResourceFlavorReference{"f1"}},
				},
			},
		},
	}
	stripped := FilterCQAdmissionChecks(cq, map[string]bool{"mk-ac": true})
	if len(stripped) != 1 || stripped[0] != "provisioning-ac" {
		t.Fatalf("expected provisioning-ac stripped, got %v", stripped)
	}
	if cq.Spec.AdmissionChecksStrategy == nil || len(cq.Spec.AdmissionChecksStrategy.AdmissionChecks) != 1 || cq.Spec.AdmissionChecksStrategy.AdmissionChecks[0].Name != "mk-ac" {
		t.Fatalf("expected only mk-ac remaining, got %+v", cq.Spec.AdmissionChecksStrategy)
	}

	attached := AttachCQAdmissionChecks(cq, []chamber.AdmissionCheckAttachRule{
		{Name: "ext-ac", ClusterQueues: []string{"cq-a"}, OnFlavors: []string{"gpu-flv"}},
		{Name: "other-ac", ClusterQueues: []string{"cq-b"}},
	})
	if len(attached) != 1 || attached[0] != "ext-ac" {
		t.Fatalf("expected ext-ac attached to cq-a, got %v", attached)
	}
	if cq.Spec.AdmissionChecksStrategy == nil || len(cq.Spec.AdmissionChecksStrategy.AdmissionChecks) != 2 {
		t.Fatalf("expected 2 admissionChecks after attach, got %+v", cq.Spec.AdmissionChecksStrategy)
	}
}

func TestTranslateUnsupportedWorkflowToJobSet(t *testing.T) {
	lws := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "leaderworkerset.x-k8s.io/v1",
		"kind":       "LeaderWorkerSet",
		"metadata":   map[string]any{"name": "my-lws", "namespace": "ai"},
		"spec": map[string]any{
			"replicas": int64(2),
			"leaderWorkerTemplate": map[string]any{
				"size": int64(4),
				"leaderTemplate": map[string]any{
					"spec": map[string]any{"containers": []any{map[string]any{"name": "c"}}},
				},
				"workerTemplate": map[string]any{
					"spec": map[string]any{"containers": []any{map[string]any{"name": "c"}}},
				},
			},
		},
	}}
	js := TranslateUnsupportedWorkflowToJobSet(lws, "LeaderWorkerSet", "registry.k8s.io/pause:3.10", false, "lq-1", false)
	if js.GetKind() != "JobSet" {
		t.Fatalf("expected JobSet, got %q", js.GetKind())
	}
	rjs := schema.AsSlice(schema.AsMap(js.Object["spec"])["replicatedJobs"])
	if len(rjs) != 2 {
		t.Fatalf("expected 2 replicatedJobs (leader + worker), got %d", len(rjs))
	}
	workerSpec := schema.AsMap(schema.AsMap(schema.AsMap(rjs[1])["template"])["spec"])
	if p, _ := schema.AsIntExact(workerSpec["parallelism"]); p != 3 {
		t.Fatalf("expected worker parallelism 3 (size-1), got %d", p)
	}

	rayJob := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "ray.io/v1",
		"kind":       "RayJob",
		"metadata":   map[string]any{"name": "rj-1", "namespace": "ai"},
		"spec": map[string]any{
			"submitterPodTemplate": map[string]any{
				"spec": map[string]any{"containers": []any{map[string]any{"name": "sub"}}},
			},
			"rayClusterSpec": map[string]any{
				"headGroupSpec": map[string]any{
					"template": map[string]any{"spec": map[string]any{"containers": []any{map[string]any{"name": "head"}}}},
				},
				"workerGroupSpecs": []any{
					map[string]any{
						"groupName":  "head", // collides with head role -> must deduplicate
						"replicas":   int64(2),
						"numOfHosts": int64(3),
						"template":   map[string]any{"spec": map[string]any{"containers": []any{map[string]any{"name": "w"}}}},
					},
				},
			},
		},
	}}
	rjsOut := TranslateUnsupportedWorkflowToJobSet(rayJob, "RayJob", "registry.k8s.io/pause:3.10", false, "lq-1", false)
	rjList := schema.AsSlice(schema.AsMap(rjsOut.Object["spec"])["replicatedJobs"])
	if len(rjList) != 3 {
		t.Fatalf("expected 3 replicatedJobs (submitter + head + deduped worker), got %d", len(rjList))
	}
	names := make(map[string]bool)
	workerPar := 0
	for _, item := range rjList {
		m := schema.AsMap(item)
		n := schema.AsString(m["name"])
		if names[n] {
			t.Fatalf("duplicate replicatedJob name %q", n)
		}
		names[n] = true
		if n != "submitter" && n != "head" {
			workerPar, _ = schema.AsIntExact(schema.AsMap(schema.AsMap(m["template"])["spec"])["parallelism"])
		}
	}
	if workerPar != 6 {
		t.Fatalf("expected worker replicas*numOfHosts = 2*3 = 6, got %d", workerPar)
	}
}

func TestSanitizeWorkflowTTLDeadlineAndBestEffort(t *testing.T) {
	job := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "Job",
		"metadata":   map[string]any{"name": "be-job", "namespace": "default"},
		"spec": map[string]any{
			"ttlSecondsAfterFinished": int64(30),
			"activeDeadlineSeconds":   int64(100),
			"parallelism":             int64(2),
			"completions":             int64(4), // 2 waves
			"template": map[string]any{
				"spec": map[string]any{
					"containers": []any{
						map[string]any{"name": "main", "image": "busybox"}, // BestEffort: no resources
					},
				},
			},
		},
	}}
	sanitized, _ := InjectPodExecutionTimeAndSanitizeWorkflow(job, SanitizeWorkflowOptions{
		ExecStr:               "5",
		RawDurationSec:        120.0,
		CompressedDurationSec: 12.0,
		Speedup:               10.0,
		ScaleByWaves:          true,
		MinPodDurationSec:     0.1,
	})
	spec := schema.AsMap(sanitized.Object["spec"])
	if _, hasTTL := spec["ttlSecondsAfterFinished"]; hasTTL {
		t.Fatalf("expected ttlSecondsAfterFinished to be stripped")
	}
	// Anti-inversion: raw duration 120s > deadline 100s -> deadline must NOT exceed compressed duration (12s) -> 10s
	if dl, ok := schema.AsIntExact(spec["activeDeadlineSeconds"]); !ok || dl != 10 {
		t.Fatalf("expected scaled activeDeadlineSeconds=10, got %v", spec["activeDeadlineSeconds"])
	}
	tplSpec := schema.AsMap(schema.AsMap(spec["template"])["spec"])
	c0 := schema.AsMap(schema.AsSlice(tplSpec["containers"])[0])
	if _, hasRes := c0["resources"]; hasRes {
		if reqs := schema.AsMap(schema.AsMap(c0["resources"])["requests"]); len(reqs) > 0 {
			t.Fatalf("BestEffort pod must not receive fabricated requests, got %v", reqs)
		}
	}
	// 2 waves with compressed 12s -> per-pod exec = 6s
	tplAnns := schema.AsMap(schema.AsMap(schema.AsMap(spec["template"])["metadata"])["annotations"])
	if got := schema.AsString(tplAnns["kueue-optimizer.gke.io/pod-execution-time-seconds"]); got != "6" {
		t.Fatalf("expected wave-scaled pod-execution-time-seconds='6', got %q", got)
	}
}
