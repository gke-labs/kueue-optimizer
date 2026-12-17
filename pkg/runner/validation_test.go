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

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
)

func TestValidateWorkflowEvents(t *testing.T) {
	valid := []map[string]any{
		{
			"eventType": "New",
			"payload": map[string]any{
				"objectKind": "Job",
				"name":       "j1",
				"namespace":  "default",
				"object": map[string]any{
					"apiVersion": "batch/v1",
					"kind":       "Job",
					"metadata":   map[string]any{"name": "j1", "namespace": "default"},
				},
			},
		},
		{
			"eventType": "New",
			"payload": map[string]any{
				"objectKind": "JobSet",
				"name":       "js1",
				"namespace":  "default",
				"object": map[string]any{
					"apiVersion": "jobset.x-k8s.io/v1alpha2",
					"kind":       "JobSet",
					"metadata":   map[string]any{"name": "js1", "namespace": "default"},
				},
			},
		},
	}
	if err := ValidateWorkflowEvents(valid, "workflows.json"); err != nil {
		t.Fatalf("expected valid events to pass, got %v", err)
	}

	invalid := []map[string]any{
		{
			"eventType": "New",
			"payload": map[string]any{
				"objectKind": "SparkApplication",
				"name":       "bad",
				"namespace":  "default",
				"object": map[string]any{
					"apiVersion": "custom.io/v1",
					"kind":       "SparkApplication",
					"metadata":   map[string]any{"name": "bad", "namespace": "default"},
				},
			},
		},
	}
	if err := ValidateWorkflowEvents(invalid, "workflows.json"); err == nil {
		t.Fatalf("expected unsupported SparkApplication kind to be rejected")
	}
}

func TestPrepareNodeManifestExtraResourcesAndHugepages(t *testing.T) {
	longName := strings.Repeat("a", 70)
	rawNode := map[string]any{
		"apiVersion": "v1",
		"kind":       "Node",
		"metadata": map[string]any{
			"name": longName,
		},
		"status": map[string]any{
			"allocatable": map[string]any{
				"cpu":               "64",
				"memory":            "256Gi",
				"pods":              "110",
				"hugepages-1Gi":     "16Gi",
				"nvidia.com/gpu":    "8",
				"rdma/hca_shared":   "4",
				"ephemeral-storage": "500Gi",
			},
		},
	}

	prepared := PrepareNodeManifest(rawNode, 3)
	meta := asMap(prepared["metadata"])
	lbls := asMap(meta["labels"])
	anns := asMap(meta["annotations"])

	if host := asString(lbls["kubernetes.io/hostname"]); len(host) > 63 {
		t.Fatalf("hostname label exceeded 63 chars: %d (%q)", len(host), host)
	}
	if asString(anns["kueue-optimizer.gke.io/node-accel-resource"]) != "nvidia.com/gpu" {
		t.Fatalf("expected nvidia.com/gpu accelerator, got %q", asString(anns["kueue-optimizer.gke.io/node-accel-resource"]))
	}
	if asString(anns["kueue-optimizer.gke.io/node-accel-count"]) != "8" {
		t.Fatalf("expected accel count 8, got %q", asString(anns["kueue-optimizer.gke.io/node-accel-count"]))
	}
	extraRaw := asString(anns["kueue-optimizer.gke.io/node-extra-resources"])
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
	if asString(asMap(prepared["spec"])["podCIDR"]) == "" {
		t.Fatalf("expected podCIDR to be synthesized on prepared KWOK node")
	}
}

func TestFilterAndAttachCQAdmissionChecks(t *testing.T) {
	cq := map[string]any{
		"apiVersion": "kueue.x-k8s.io/v1beta2",
		"kind":       "ClusterQueue",
		"metadata":   map[string]any{"name": "cq-a"},
		"spec": map[string]any{
			"resourceGroups": []any{
				map[string]any{
					"coveredResources": []any{"cpu"},
					"flavors": []any{
						map[string]any{"name": "f1"},
						map[string]any{"name": "gpu-flv"},
					},
				},
			},
			"admissionChecksStrategy": map[string]any{
				"admissionChecks": []any{
					map[string]any{"name": "provisioning-ac"},
					map[string]any{"name": "mk-ac", "onFlavors": []any{"f1"}},
				},
			},
		},
	}
	stripped := FilterCQAdmissionChecks(cq, map[string]bool{"mk-ac": true})
	if len(stripped) != 1 || stripped[0] != "provisioning-ac" {
		t.Fatalf("expected provisioning-ac stripped, got %v", stripped)
	}
	acs := asSlice(asMap(asMap(cq["spec"])["admissionChecksStrategy"])["admissionChecks"])
	if len(acs) != 1 || asString(asMap(acs[0])["name"]) != "mk-ac" {
		t.Fatalf("expected only mk-ac remaining, got %v", acs)
	}

	attached := AttachCQAdmissionChecks(cq, []chamber.AdmissionCheckAttachRule{
		{Name: "ext-ac", ClusterQueues: []string{"cq-a"}, OnFlavors: []string{"gpu-flv"}},
		{Name: "other-ac", ClusterQueues: []string{"cq-b"}},
	})
	if len(attached) != 1 || attached[0] != "ext-ac" {
		t.Fatalf("expected ext-ac attached to cq-a, got %v", attached)
	}
	acs = asSlice(asMap(asMap(cq["spec"])["admissionChecksStrategy"])["admissionChecks"])
	if len(acs) != 2 {
		t.Fatalf("expected 2 admissionChecks after attach, got %v", acs)
	}
}

func TestTranslateUnsupportedWorkflowToJobSet(t *testing.T) {
	lws := map[string]any{
		"apiVersion": "leaderworkerset.x-k8s.io/v1",
		"kind":       "LeaderWorkerSet",
		"metadata":   map[string]any{"name": "my-lws", "namespace": "ai"},
		"spec": map[string]any{
			"replicas": 2,
			"leaderWorkerTemplate": map[string]any{
				"size": 4,
				"leaderTemplate": map[string]any{
					"spec": map[string]any{"containers": []any{map[string]any{"name": "c"}}},
				},
				"workerTemplate": map[string]any{
					"spec": map[string]any{"containers": []any{map[string]any{"name": "c"}}},
				},
			},
		},
	}
	js := TranslateUnsupportedWorkflowToJobSet(lws, "LeaderWorkerSet", "registry.k8s.io/pause:3.10", false, "lq-1", false)
	if asString(js["kind"]) != "JobSet" {
		t.Fatalf("expected JobSet, got %q", asString(js["kind"]))
	}
	rjs := asSlice(asMap(js["spec"])["replicatedJobs"])
	if len(rjs) != 2 {
		t.Fatalf("expected 2 replicatedJobs (leader + worker), got %d", len(rjs))
	}
	workerSpec := asMap(asMap(asMap(rjs[1])["template"])["spec"])
	if p, _ := asIntExact(workerSpec["parallelism"]); p != 3 {
		t.Fatalf("expected worker parallelism 3 (size-1), got %d", p)
	}

	rayJob := map[string]any{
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
						"replicas":   2,
						"numOfHosts": 3,
						"template":   map[string]any{"spec": map[string]any{"containers": []any{map[string]any{"name": "w"}}}},
					},
				},
			},
		},
	}
	rjsOut := TranslateUnsupportedWorkflowToJobSet(rayJob, "RayJob", "registry.k8s.io/pause:3.10", false, "lq-1", false)
	rjList := asSlice(asMap(rjsOut["spec"])["replicatedJobs"])
	if len(rjList) != 3 {
		t.Fatalf("expected 3 replicatedJobs (submitter + head + deduped worker), got %d", len(rjList))
	}
	names := make(map[string]bool)
	workerPar := 0
	for _, item := range rjList {
		m := asMap(item)
		n := asString(m["name"])
		if names[n] {
			t.Fatalf("duplicate replicatedJob name %q", n)
		}
		names[n] = true
		if n != "submitter" && n != "head" {
			workerPar, _ = asIntExact(asMap(asMap(m["template"])["spec"])["parallelism"])
		}
	}
	if workerPar != 6 {
		t.Fatalf("expected worker replicas*numOfHosts = 2*3 = 6, got %d", workerPar)
	}
}

func TestSanitizeWorkflowTTLDeadlineAndBestEffort(t *testing.T) {
	job := map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "Job",
		"metadata":   map[string]any{"name": "be-job", "namespace": "default"},
		"spec": map[string]any{
			"ttlSecondsAfterFinished": 30,
			"activeDeadlineSeconds":   100,
			"parallelism":             2,
			"completions":             4, // 2 waves
			"template": map[string]any{
				"spec": map[string]any{
					"containers": []any{
						map[string]any{"name": "main", "image": "busybox"}, // BestEffort: no resources
					},
				},
			},
		},
	}
	sanitized, _ := InjectPodExecutionTimeAndSanitizeWorkflow(job, SanitizeWorkflowOptions{
		ExecStr:               "5",
		RawDurationSec:        120.0,
		CompressedDurationSec: 12.0,
		Speedup:               10.0,
		ScaleByWaves:          true,
		MinPodDurationSec:     0.1,
	})
	spec := asMap(sanitized["spec"])
	if _, hasTTL := spec["ttlSecondsAfterFinished"]; hasTTL {
		t.Fatalf("expected ttlSecondsAfterFinished to be stripped")
	}
	// Anti-inversion: raw duration 120s > deadline 100s -> deadline must NOT exceed compressed duration (12s) -> 10s
	if dl, ok := asIntExact(spec["activeDeadlineSeconds"]); !ok || dl != 10 {
		t.Fatalf("expected scaled activeDeadlineSeconds=10, got %v", spec["activeDeadlineSeconds"])
	}
	tplSpec := asMap(asMap(spec["template"])["spec"])
	c0 := asMap(asSlice(tplSpec["containers"])[0])
	if _, hasRes := c0["resources"]; hasRes {
		if reqs := asMap(asMap(c0["resources"])["requests"]); len(reqs) > 0 {
			t.Fatalf("BestEffort pod must not receive fabricated requests, got %v", reqs)
		}
	}
	// 2 waves with compressed 12s -> per-pod exec = 6s
	tplAnns := asMap(asMap(asMap(spec["template"])["metadata"])["annotations"])
	if got := asString(tplAnns["kueue-optimizer.gke.io/pod-execution-time-seconds"]); got != "6" {
		t.Fatalf("expected wave-scaled pod-execution-time-seconds='6', got %q", got)
	}
}
