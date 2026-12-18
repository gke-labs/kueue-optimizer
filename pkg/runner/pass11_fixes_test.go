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
	"context"
	"encoding/json"
	"io"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/ptr"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func TestPass11NodeUpdatePreservesExplicitUnschedulableFalse(t *testing.T) {
	dir := t.TempDir()
	infraPath := filepath.Join(dir, "infra.json")
	wfPath := filepath.Join(dir, "workflows.json")

	makeNodePayload := func(name string, ready corev1.ConditionStatus, unsched *bool) map[string]any {
		spec := map[string]any{}
		if unsched != nil {
			spec["unschedulable"] = *unsched
		}
		return map[string]any{
			"apiVersion": "v1",
			"kind":       "Node",
			"metadata": map[string]any{
				"name":   name,
				"labels": map[string]any{"kubernetes.io/hostname": name},
			},
			"spec": spec,
			"status": map[string]any{
				"allocatable": map[string]any{"cpu": "4", "memory": "8Gi", "pods": "110"},
				"capacity":    map[string]any{"cpu": "4", "memory": "8Gi", "pods": "110"},
				"conditions": []any{
					map[string]any{"type": "Ready", "status": string(ready)},
				},
			},
		}
	}

	writeJSONLFile(t, infraPath, []any{
		map[string]any{
			"timestamp": "2026-01-01T00:00:00Z",
			"eventType": "New",
			"payload":   makeNodePayload("node-explicit-false", corev1.ConditionTrue, nil),
		},
		map[string]any{
			"timestamp": "2026-01-01T00:00:00Z",
			"eventType": "New",
			"payload":   makeNodePayload("node-omitted", corev1.ConditionTrue, nil),
		},
		map[string]any{
			"timestamp": "2026-01-01T00:00:30Z",
			"eventType": "Update",
			"payload":   makeNodePayload("node-explicit-false", corev1.ConditionFalse, ptr.To(false)),
		},
		map[string]any{
			"timestamp": "2026-01-01T00:00:35Z",
			"eventType": "Update",
			"payload":   makeNodePayload("node-omitted", corev1.ConditionFalse, nil),
		},
	})
	writeJSONLFile(t, wfPath, nil)

	initWin := 5.0
	bundle, err := LoadScenarioBundle(LoadScenarioOptions{
		ScenarioDir:      dir,
		Speedup:          1.0,
		InitialWindowSec: &initWin,
	})
	if err != nil {
		t.Fatalf("LoadScenarioBundle: %v", err)
	}
	if len(bundle.ScheduledInfraEvents) != 2 {
		t.Fatalf("ScheduledInfraEvents len = %d, want 2", len(bundle.ScheduledInfraEvents))
	}

	byName := make(map[string]ScheduledInfraEvent, len(bundle.ScheduledInfraEvents))
	for _, ie := range bundle.ScheduledInfraEvents {
		byName[ie.Name] = ie
	}

	evExplicit := byName["node-explicit-false"]
	if !evExplicit.IsNotReady {
		t.Fatalf("expected node-explicit-false IsNotReady=true")
	}
	if rawU, found, _ := unstructured.NestedBool(evExplicit.Manifest.Object, "spec", "unschedulable"); !found || rawU {
		t.Fatalf("loaded node-explicit-false spec.unschedulable = (%v, found=%v), want (false, found=true)", rawU, found)
	}
	evOmitted := byName["node-omitted"]
	if !evOmitted.IsNotReady {
		t.Fatalf("expected node-omitted IsNotReady=true")
	}
	if _, found, _ := unstructured.NestedBool(evOmitted.Manifest.Object, "spec", "unschedulable"); found {
		t.Fatalf("loaded node-omitted unexpectedly has spec.unschedulable stamped")
	}

	var mu sync.Mutex
	patchBodies := make(map[string]map[string]any)
	mgr := newTestChamberWithServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/api/v1/nodes/"):
			name := strings.TrimPrefix(r.URL.Path, "/api/v1/nodes/")
			_ = json.NewEncoder(w).Encode(&corev1.Node{
				TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Node"},
				ObjectMeta: metav1.ObjectMeta{Name: name},
			})
		case r.Method == http.MethodPatch && strings.HasPrefix(r.URL.Path, "/api/v1/nodes/") && !strings.HasSuffix(r.URL.Path, "/status"):
			name := strings.TrimPrefix(r.URL.Path, "/api/v1/nodes/")
			raw, _ := io.ReadAll(r.Body)
			var body map[string]any
			if err := json.Unmarshal(raw, &body); err != nil {
				t.Errorf("unmarshal node patch for %s: %v", name, err)
			}
			mu.Lock()
			patchBodies[name] = body
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(&corev1.Node{
				TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Node"},
				ObjectMeta: metav1.ObjectMeta{Name: name},
			})
		case r.Method == http.MethodPatch && strings.HasSuffix(r.URL.Path, "/status"):
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Node","metadata":{"name":"n"}}`))
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/pods":
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"PodList","items":[]}`))
		default:
			_, _ = w.Write([]byte(`{}`))
		}
	}))

	for _, ie := range []ScheduledInfraEvent{evExplicit, evOmitted} {
		if _, _, err := ExecuteScheduledInfraEvent(context.Background(), mgr.ChamberClient(), bundle, ie, 30.0, &InfraEventDeps{}); err != nil {
			t.Fatalf("ExecuteScheduledInfraEvent(%s): %v", ie.Name, err)
		}
	}

	mu.Lock()
	defer mu.Unlock()
	specExplicit := schema.AsMap(patchBodies["node-explicit-false"]["spec"])
	if got, ok := specExplicit["unschedulable"].(bool); !ok || got {
		t.Fatalf("node-explicit-false merge patch spec.unschedulable = %#v, want false", specExplicit["unschedulable"])
	}
	specOmitted := schema.AsMap(patchBodies["node-omitted"]["spec"])
	if got, ok := specOmitted["unschedulable"].(bool); !ok || !got {
		t.Fatalf("node-omitted merge patch spec.unschedulable = %#v, want true", specOmitted["unschedulable"])
	}
}

func TestPass11NodeSystemInfoMergePatchOmitsEmptyFields(t *testing.T) {
	var mu sync.Mutex
	var statusBodies []map[string]any
	mgr := newTestChamberWithServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/nodes/node-partial":
			_ = json.NewEncoder(w).Encode(&corev1.Node{
				TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Node"},
				ObjectMeta: metav1.ObjectMeta{Name: "node-partial"},
			})
		case r.Method == http.MethodPatch && r.URL.Path == "/api/v1/nodes/node-partial/status":
			raw, _ := io.ReadAll(r.Body)
			var body map[string]any
			if err := json.Unmarshal(raw, &body); err != nil {
				t.Errorf("unmarshal node status patch: %v", err)
			}
			mu.Lock()
			statusBodies = append(statusBodies, body)
			mu.Unlock()
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Node","metadata":{"name":"node-partial"}}`))
		default:
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Node","metadata":{"name":"node-partial"}}`))
		}
	}))

	// 1. Direct PatchNodeStatusResources with partial NodeSystemInfoPatch.
	partialNode := &corev1.Node{
		TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Node"},
		ObjectMeta: metav1.ObjectMeta{Name: "node-partial"},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("8")},
			Capacity:    corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("8")},
			NodeInfo: corev1.NodeSystemInfo{
				KubeletVersion: "v1.31.0",
			},
		},
	}
	extra := nodeStatusResourcePatchFromNode(partialNode)
	if extra == nil || extra.NodeInfo == nil {
		t.Fatalf("nodeStatusResourcePatchFromNode returned nil NodeInfo")
	}
	if _, err := PatchNodeStatusResources(context.Background(), mgr.ChamberClient(), "node-partial", extra, false); err != nil {
		t.Fatalf("PatchNodeStatusResources: %v", err)
	}

	// 2. Post-t0 Node Update event via ExecuteScheduledInfraEvent.
	uPartial, err := schema.ObjectToUnstructuredForSSA(partialNode, true)
	if err != nil {
		t.Fatalf("ObjectToUnstructuredForSSA: %v", err)
	}
	ie := ScheduledInfraEvent{
		EventType:           "Update",
		ObjectKind:          "Node",
		Name:                "node-partial",
		Manifest:            uPartial,
		HasExplicitCapacity: true,
	}
	if _, _, err := ExecuteScheduledInfraEvent(context.Background(), mgr.ChamberClient(), &ScenarioBundle{}, ie, 10.0, &InfraEventDeps{}); err != nil {
		t.Fatalf("ExecuteScheduledInfraEvent: %v", err)
	}

	// 3. All-empty NodeSystemInfo omits status.nodeInfo completely.
	emptyInfoNode := &corev1.Node{
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")},
		},
	}
	emptyExtra := nodeStatusResourcePatchFromNode(emptyInfoNode)
	if emptyExtra == nil || emptyExtra.NodeInfo != nil {
		t.Fatalf("nodeStatusResourcePatchFromNode(empty NodeInfo) = %+v, want nil NodeInfo", emptyExtra)
	}
	if _, err := PatchNodeStatusResources(context.Background(), mgr.ChamberClient(), "node-partial", emptyExtra, false); err != nil {
		t.Fatalf("PatchNodeStatusResources(emptyInfo): %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(statusBodies) != 3 {
		t.Fatalf("captured %d status patches, want 3", len(statusBodies))
	}
	for idx := 0; idx < 2; idx++ {
		st := schema.AsMap(statusBodies[idx]["status"])
		ni := schema.AsMap(st["nodeInfo"])
		if len(ni) != 1 || ni["kubeletVersion"] != "v1.31.0" {
			t.Fatalf("status patch #%d nodeInfo = %#v, want ONLY {kubeletVersion: v1.31.0}", idx, ni)
		}
		for _, emptyKey := range []string{"architecture", "osImage", "kernelVersion", "machineID", "systemUUID", "bootID", "containerRuntimeVersion", "kubeProxyVersion", "operatingSystem"} {
			if _, present := ni[emptyKey]; present {
				t.Errorf("status patch #%d unexpectedly emitted empty nodeInfo.%s", idx, emptyKey)
			}
		}
	}
	stEmpty := schema.AsMap(statusBodies[2]["status"])
	if _, present := stEmpty["nodeInfo"]; present {
		t.Fatalf("empty NodeInfo status patch unexpectedly serialized nodeInfo: %#v", stEmpty["nodeInfo"])
	}
}

func TestPass11MultiKueuePodFallbacksPreserveExistingFields(t *testing.T) {
	// 1. pinTemplateToHosts (1 host) with malformed sibling spec.priority preserves existing nodeSelector keys.
	tpl1 := &unstructured.Unstructured{
		Object: map[string]any{
			"spec": map[string]any{
				"priority":     "not-an-int",
				"nodeSelector": map[string]any{"pool": "gpu"},
			},
		},
	}
	pinTemplateToHosts(tpl1, []string{"host-1"})
	ns1 := schema.AsMap(schema.AsMap(tpl1.Object["spec"])["nodeSelector"])
	if ns1["pool"] != "gpu" || ns1[hostnameLabel] != "host-1" {
		t.Fatalf("pinTemplateToHosts(1 host) nodeSelector = %#v, want pool=gpu and %s=host-1", ns1, hostnameLabel)
	}
	// Already pinned hostname must not be overwritten.
	pinTemplateToHosts(tpl1, []string{"host-other"})
	if ns1[hostnameLabel] != "host-1" {
		t.Fatalf("pinTemplateToHosts overwrote existing hostname: got %v, want host-1", ns1[hostnameLabel])
	}

	// 2. pinTemplateToHosts (2 hosts) with malformed spec.priority preserves existing nodeSelectorTerms.
	tpl2 := &unstructured.Unstructured{
		Object: map[string]any{
			"spec": map[string]any{
				"priority": "not-an-int",
				"affinity": map[string]any{
					"nodeAffinity": map[string]any{
						"requiredDuringSchedulingIgnoredDuringExecution": map[string]any{
							"nodeSelectorTerms": []any{
								map[string]any{
									"matchExpressions": []any{
										map[string]any{
											"key":      "topology.kubernetes.io/zone",
											"operator": "In",
											"values":   []any{"us-central1-a"},
										},
									},
								},
							},
						},
					},
				},
			},
		},
	}
	pinTemplateToHosts(tpl2, []string{"host-1", "host-2"})
	req2 := schema.AsMap(schema.AsMap(schema.AsMap(schema.AsMap(tpl2.Object["spec"])["affinity"])["nodeAffinity"])["requiredDuringSchedulingIgnoredDuringExecution"])
	terms2 := schema.AsSlice(req2["nodeSelectorTerms"])
	if len(terms2) != 1 {
		t.Fatalf("pinTemplateToHosts(2 hosts) terms len = %d, want 1", len(terms2))
	}
	exprs2 := schema.AsSlice(schema.AsMap(terms2[0])["matchExpressions"])
	if len(exprs2) != 2 {
		t.Fatalf("pinTemplateToHosts(2 hosts) matchExpressions = %#v, want 2 (zone + hostname)", exprs2)
	}
	if schema.AsMap(exprs2[0])["key"] != "topology.kubernetes.io/zone" || schema.AsMap(exprs2[1])["key"] != hostnameLabel {
		t.Fatalf("pinTemplateToHosts(2 hosts) keys = [%v, %v], want [zone, %s]", schema.AsMap(exprs2[0])["key"], schema.AsMap(exprs2[1])["key"], hostnameLabel)
	}

	// 3. pinTemplateToHosts (2 hosts) when even NodeSelector decode fails still preserves existing terms at map level.
	tpl2BadReq := &unstructured.Unstructured{
		Object: map[string]any{
			"spec": map[string]any{
				"priority": "not-an-int",
				"affinity": map[string]any{
					"nodeAffinity": map[string]any{
						"requiredDuringSchedulingIgnoredDuringExecution": map[string]any{
							"nodeSelectorTerms": []any{
								map[string]any{
									"matchFields": "not-a-slice",
									"matchExpressions": []any{
										map[string]any{
											"key":      "zone",
											"operator": "In",
											"values":   []any{"us-a"},
										},
									},
								},
							},
						},
					},
				},
			},
		},
	}
	pinTemplateToHosts(tpl2BadReq, []string{"host-a", "host-b"})
	reqBad := schema.AsMap(schema.AsMap(schema.AsMap(schema.AsMap(tpl2BadReq.Object["spec"])["affinity"])["nodeAffinity"])["requiredDuringSchedulingIgnoredDuringExecution"])
	exprsBad := schema.AsSlice(schema.AsMap(schema.AsSlice(reqBad["nodeSelectorTerms"])[0])["matchExpressions"])
	if len(exprsBad) != 2 || schema.AsMap(exprsBad[0])["key"] != "zone" || schema.AsMap(exprsBad[1])["key"] != hostnameLabel {
		t.Fatalf("pinTemplateToHosts(malformed NodeSelector) matchExpressions = %#v, want [zone, %s]", exprsBad, hostnameLabel)
	}

	// 4. syncPodServiceAccountMounts with malformed spec.priority preserves non-SA volumes, mounts, and container fields.
	workerDoc := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "Pod",
			"metadata":   map[string]any{"name": "p1", "namespace": "default"},
			"spec": map[string]any{
				"priority": "not-an-int",
				"volumes": []any{
					map[string]any{"name": "data", "emptyDir": map[string]any{}},
					map[string]any{"name": "kube-api-access-old", "emptyDir": map[string]any{}},
				},
				"initContainers": []any{
					map[string]any{
						"name":  "init",
						"image": "busybox:init",
						"volumeMounts": []any{
							map[string]any{"name": "init-cfg", "mountPath": "/cfg"},
						},
					},
				},
				"containers": []any{
					map[string]any{
						"name":  "main",
						"image": "busybox:main",
						"volumeMounts": []any{
							map[string]any{"name": "data", "mountPath": "/data"},
							map[string]any{"name": "kube-api-access-old", "mountPath": "/var/run/secrets/old"},
						},
					},
				},
			},
		},
	}
	mgrPod := &corev1.Pod{
		Spec: corev1.PodSpec{
			ServiceAccountName:           "runner-sa",
			DeprecatedServiceAccount:     "runner-sa",
			AutomountServiceAccountToken: ptr.To(true),
			Volumes: []corev1.Volume{
				{Name: "kube-api-access-new", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
			},
			InitContainers: []corev1.Container{
				{
					Name: "init",
					VolumeMounts: []corev1.VolumeMount{
						{Name: "kube-api-access-new", MountPath: "/var/run/secrets/kubernetes.io/serviceaccount"},
					},
				},
			},
			Containers: []corev1.Container{
				{
					Name: "main",
					VolumeMounts: []corev1.VolumeMount{
						{Name: "kube-api-access-new", MountPath: "/var/run/secrets/kubernetes.io/serviceaccount"},
					},
				},
			},
		},
	}

	syncPodServiceAccountMounts(workerDoc, mgrPod)
	spec := schema.AsMap(workerDoc.Object["spec"])
	if spec["priority"] != "not-an-int" {
		t.Fatalf("syncPodServiceAccountMounts lost sibling field priority: %#v", spec["priority"])
	}
	if spec["serviceAccountName"] != "runner-sa" || spec["serviceAccount"] != "runner-sa" || spec["automountServiceAccountToken"] != true {
		t.Fatalf("SA scalar fields mismatch: sa=%v depSA=%v automount=%v", spec["serviceAccountName"], spec["serviceAccount"], spec["automountServiceAccountToken"])
	}
	namesOf := func(raw any) []string {
		var out []string
		for _, it := range schema.AsSlice(raw) {
			out = append(out, schema.FormatScalar(schema.AsMap(it)["name"]))
		}
		return out
	}
	volNames := namesOf(spec["volumes"])
	if !slices.Equal(volNames, []string{"data", "kube-api-access-new"}) {
		t.Fatalf("volumes = %v, want [data kube-api-access-new]", volNames)
	}
	mainC := schema.AsMap(schema.AsSlice(spec["containers"])[0])
	if mainC["image"] != "busybox:main" {
		t.Fatalf("main container image clobbered: %v", mainC["image"])
	}
	mainMounts := namesOf(mainC["volumeMounts"])
	if !slices.Equal(mainMounts, []string{"data", "kube-api-access-new"}) {
		t.Fatalf("main volumeMounts = %v, want [data kube-api-access-new]", mainMounts)
	}
	initC := schema.AsMap(schema.AsSlice(spec["initContainers"])[0])
	initMounts := namesOf(initC["volumeMounts"])
	if !slices.Equal(initMounts, []string{"init-cfg", "kube-api-access-new"}) {
		t.Fatalf("init volumeMounts = %v, want [init-cfg kube-api-access-new]", initMounts)
	}
}

func TestPass11PrepareKueueOrNSDocMalformedAdmissionCheck(t *testing.T) {
	cqRaw := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "kueue.x-k8s.io/v1beta2",
			"kind":       "ClusterQueue",
			"metadata":   map[string]any{"name": "cq-malformed-ac"},
			"spec": map[string]any{
				"admissionChecksStrategy": map[string]any{
					"admissionChecks": []any{
						map[string]any{
							"name":      "ac-keep",
							"onFlavors": []any{"flv-a"},
						},
						map[string]any{
							"name":      "ac-bad-sibling",
							"onFlavors": int64(123), // malformed sibling field
						},
					},
				},
			},
		},
	}

	// 1. allowedAdmissionChecks == nil && preserveMultiKueue == false strips all checks even with malformed sibling.
	strippedAll := prepareKueueOrNSDoc(cqRaw, "", "", false, false, nil)
	specAll := schema.AsMap(strippedAll.Object["spec"])
	if _, exists := specAll["admissionChecksStrategy"]; exists {
		t.Fatalf("expected admissionChecksStrategy deleted, got %#v", specAll["admissionChecksStrategy"])
	}
	annAll := strippedAll.GetAnnotations()["kueue-optimizer.gke.io/stripped-admission-checks"]
	if annAll != "ac-bad-sibling,ac-keep" {
		t.Fatalf("stripped annotation = %q, want %q", annAll, "ac-bad-sibling,ac-keep")
	}

	// 2. allowedAdmissionChecks != nil keeps allowed raw entry intact and strips malformed disallowed entry.
	filtered := prepareKueueOrNSDoc(cqRaw, "", "", false, false, map[string]bool{"ac-keep": true})
	specFilt := schema.AsMap(filtered.Object["spec"])
	acsFilt := schema.AsMap(specFilt["admissionChecksStrategy"])
	entries := schema.AsSlice(acsFilt["admissionChecks"])
	if len(entries) != 1 || schema.AsMap(entries[0])["name"] != "ac-keep" {
		t.Fatalf("filtered admissionChecks = %#v, want only ac-keep", entries)
	}
	annFilt := filtered.GetAnnotations()["kueue-optimizer.gke.io/stripped-admission-checks"]
	if annFilt != "ac-bad-sibling" {
		t.Fatalf("filtered stripped annotation = %q, want %q", annFilt, "ac-bad-sibling")
	}
}

func TestPass11QueueTopologyUnstructuredFallback(t *testing.T) {
	malformedCQ := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "kueue.x-k8s.io/v1beta2",
			"kind":       "ClusterQueue",
			"metadata":   map[string]any{"name": "cq-fallback"},
			"spec": map[string]any{
				"cohortName":  "coh-child",
				"fairSharing": map[string]any{"weight": map[string]any{"bad": true}}, // breaks typed decode
				"resourceGroups": []any{
					map[string]any{
						"flavors": []any{
							map[string]any{"name": "flv-gpu"},
							map[string]any{"name": "flv-cpu"},
						},
					},
				},
			},
		},
	}
	malformedCohort := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "kueue.x-k8s.io/v1beta2",
			"kind":       "Cohort",
			"metadata":   map[string]any{"name": "coh-child"},
			"spec": map[string]any{
				"parentName":  "coh-root",
				"fairSharing": map[string]any{"weight": map[string]any{"bad": true}}, // breaks typed decode
			},
		},
	}

	// 1. buildQueueTrackers fallback
	qt := buildQueueTrackers(&ScenarioBundle{
		PrereqAndQueueDocs: []runtime.Object{malformedCQ, malformedCohort},
	})
	if qt.CQToCohort["cq-fallback"] != "coh-child" {
		t.Fatalf("buildQueueTrackers CQToCohort = %q, want coh-child", qt.CQToCohort["cq-fallback"])
	}
	if !qt.CQToFlavors["cq-fallback"]["flv-gpu"] || !qt.CQToFlavors["cq-fallback"]["flv-cpu"] {
		t.Fatalf("buildQueueTrackers CQToFlavors = %#v, want flv-gpu and flv-cpu", qt.CQToFlavors["cq-fallback"])
	}
	if qt.CohortParent["coh-child"] != "coh-root" {
		t.Fatalf("buildQueueTrackers CohortParent = %q, want coh-root", qt.CohortParent["coh-child"])
	}

	// 2. ExecuteScheduledInfraEvent post-t0 fallback
	mgr := newTestChamberWithServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"apiVersion":"kueue.x-k8s.io/v1beta2","kind":"ClusterQueue","metadata":{"name":"cq-fallback"}}`))
	}))
	deps := &InfraEventDeps{
		CQToCohort:   map[string]string{},
		CQToFlavors:  map[string]map[string]bool{},
		CohortParent: map[string]string{},
	}
	if _, _, err := ExecuteScheduledInfraEvent(context.Background(), mgr.ChamberClient(), &ScenarioBundle{}, ScheduledInfraEvent{
		EventType:  "New",
		ObjectKind: "ClusterQueue",
		Name:       "cq-fallback",
		Manifest:   malformedCQ,
	}, 5.0, deps); err != nil {
		t.Fatalf("ExecuteScheduledInfraEvent(ClusterQueue): %v", err)
	}
	if _, _, err := ExecuteScheduledInfraEvent(context.Background(), mgr.ChamberClient(), &ScenarioBundle{}, ScheduledInfraEvent{
		EventType:  "New",
		ObjectKind: "Cohort",
		Name:       "coh-child",
		Manifest:   malformedCohort,
	}, 6.0, deps); err != nil {
		t.Fatalf("ExecuteScheduledInfraEvent(Cohort): %v", err)
	}
	if deps.CQToCohort["cq-fallback"] != "coh-child" || !deps.CQToFlavors["cq-fallback"]["flv-gpu"] || deps.CohortParent["coh-child"] != "coh-root" {
		t.Fatalf("post-t0 fallback deps mismatch: CQToCohort=%v CQToFlavors=%v CohortParent=%v", deps.CQToCohort, deps.CQToFlavors, deps.CohortParent)
	}
}

func TestPass11SSAOmitEmptyExplicitFields(t *testing.T) {
	// Part A: ssaApplyWorkloadStatus emits explicit "admissionChecks": [] and omits "spec".
	var wlMu sync.Mutex
	var wlStatusPatch map[string]any
	wlMgr := newTestChamberWithServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodPatch && strings.HasSuffix(r.URL.Path, "/workloads/wl-empty-ac/status") {
			raw, _ := io.ReadAll(r.Body)
			var body map[string]any
			if err := json.Unmarshal(raw, &body); err != nil {
				t.Errorf("unmarshal workload status SSA patch: %v", err)
			}
			wlMu.Lock()
			wlStatusPatch = body
			wlMu.Unlock()
		}
		_, _ = w.Write([]byte(`{"apiVersion":"kueue.x-k8s.io/v1beta2","kind":"Workload","metadata":{"name":"wl-empty-ac","namespace":"default"}}`))
	}))

	st := dispatchedStatus("worker-1", nil, "cq-a", nil, "2026-01-01T00:00:00Z")
	if err := ssaApplyWorkloadStatus(context.Background(), wlMgr.ChamberClient(), "default", "wl-empty-ac", st); err != nil {
		t.Fatalf("ssaApplyWorkloadStatus: %v", err)
	}
	wlMu.Lock()
	if _, hasSpec := wlStatusPatch["spec"]; hasSpec {
		t.Fatalf("ssaApplyWorkloadStatus unexpectedly emitted top-level spec: %#v", wlStatusPatch["spec"])
	}
	stMap := schema.AsMap(wlStatusPatch["status"])
	rawAC, hasAC := stMap["admissionChecks"]
	wlMu.Unlock()
	if !hasAC {
		t.Fatalf("ssaApplyWorkloadStatus omitted status.admissionChecks in SSA patch: %#v", stMap)
	}
	acSlice, ok := rawAC.([]any)
	if !ok || len(acSlice) != 0 {
		t.Fatalf("ssaApplyWorkloadStatus status.admissionChecks = %#v, want empty JSON array []", rawAC)
	}

	// Part B: BootstrapInitialDeployments emits explicit "paused": false when unpausing a paused t0 Deployment,
	// then restores "paused": true after replica readiness.
	var depMu sync.Mutex
	var depPatches []map[string]any
	depMgr := newTestChamberWithServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPatch && strings.HasSuffix(r.URL.Path, "/deployments/dep-paused"):
			raw, _ := io.ReadAll(r.Body)
			var body map[string]any
			if err := json.Unmarshal(raw, &body); err != nil {
				t.Errorf("unmarshal deployment SSA patch: %v", err)
			}
			depMu.Lock()
			depPatches = append(depPatches, body)
			depMu.Unlock()
			_, _ = w.Write([]byte(`{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":"dep-paused","namespace":"default"}}`))
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/replicasets"):
			_ = json.NewEncoder(w).Encode(&appsv1.ReplicaSetList{
				Items: []appsv1.ReplicaSet{{
					ObjectMeta: metav1.ObjectMeta{
						Name:            "dep-paused-rs",
						Namespace:       "default",
						OwnerReferences: []metav1.OwnerReference{{Kind: "Deployment", Name: "dep-paused"}},
					},
				}},
			})
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/pods"):
			_ = json.NewEncoder(w).Encode(&corev1.PodList{
				Items: []corev1.Pod{{
					ObjectMeta: metav1.ObjectMeta{
						Name:            "dep-paused-pod-0",
						Namespace:       "default",
						OwnerReferences: []metav1.OwnerReference{{Kind: "ReplicaSet", Name: "dep-paused-rs"}},
					},
					Spec: corev1.PodSpec{NodeName: "node-1"},
					Status: corev1.PodStatus{
						Phase: corev1.PodRunning,
						Conditions: []corev1.PodCondition{
							{Type: corev1.PodReady, Status: corev1.ConditionTrue},
						},
					},
				}},
			})
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/workloads"):
			_ = json.NewEncoder(w).Encode(&kueuev1beta2.WorkloadList{
				Items: []kueuev1beta2.Workload{{
					ObjectMeta: metav1.ObjectMeta{
						Name:            "pod-dep-paused-pod-0",
						Namespace:       "default",
						OwnerReferences: []metav1.OwnerReference{{Kind: "Pod", Name: "dep-paused-pod-0"}},
					},
					Spec: kueuev1beta2.WorkloadSpec{
						PodSets: []kueuev1beta2.PodSet{{Name: "main", Count: 1}},
					},
				}},
			})
		default:
			_, _ = w.Write([]byte(`{"apiVersion":"kueue.x-k8s.io/v1beta2","kind":"Workload","metadata":{"name":"pod-dep-paused-pod-0","namespace":"default"}}`))
		}
	}))

	pausedDep := &appsv1.Deployment{
		TypeMeta:   metav1.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"},
		ObjectMeta: metav1.ObjectMeta{Name: "dep-paused", Namespace: "default"},
		Spec: appsv1.DeploymentSpec{
			Replicas: ptr.To[int32](1),
			Paused:   true,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "dep-paused"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "dep-paused"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "pause", Image: schema.DefaultPauseImage}}},
			},
		},
	}
	err := BootstrapInitialDeployments(context.Background(), depMgr.ChamberClient(), []InitialDeploymentBootstrap{
		{
			Namespace:        "default",
			AppliedName:      "dep-paused",
			ClusterQueueName: "cq-main",
			LocalQueueName:   "lq-main",
			DesiredReplicas:  1,
			AdmittedReplicas: 1,
			Manifest:         pausedDep,
		},
	}, nil)
	if err != nil {
		t.Fatalf("BootstrapInitialDeployments: %v", err)
	}

	depMu.Lock()
	defer depMu.Unlock()
	if len(depPatches) != 2 {
		t.Fatalf("captured %d Deployment SSA patches, want 2 (unpause + restore)", len(depPatches))
	}
	firstSpec := schema.AsMap(depPatches[0]["spec"])
	if pausedVal, exists := firstSpec["paused"]; !exists || pausedVal != false {
		t.Fatalf("initial unpause Deployment SSA patch spec.paused = (%#v, exists=%v), want (false, exists=true)", pausedVal, exists)
	}
	secondSpec := schema.AsMap(depPatches[1]["spec"])
	if pausedVal, exists := secondSpec["paused"]; !exists || pausedVal != true {
		t.Fatalf("restore Deployment SSA patch spec.paused = (%#v, exists=%v), want (true, exists=true)", pausedVal, exists)
	}
}

func TestPass11NilClientGuards(t *testing.T) {
	ctx := context.Background()
	if err := waitForFederationActive(ctx, nil, map[string]bool{"w1": true}, nil, nil, nil, time.Second); err == nil {
		t.Errorf("waitForFederationActive(nil mgr) expected error")
	}
	if err := waitForFederationActive(ctx, &chamber.ChamberManager{ChamberNamespace: "m"}, map[string]bool{"w1": true}, nil, nil, nil, time.Second); err == nil {
		t.Errorf("waitForFederationActive(nil client) expected error")
	}
	if _, err := mkListWorkloadsInNS(ctx, nil, "default"); err == nil {
		t.Errorf("mkListWorkloadsInNS(nil) expected error")
	}
	if _, err := mkListPodsInNS(ctx, nil, "default"); err == nil {
		t.Errorf("mkListPodsInNS(nil) expected error")
	}
	dummyLink := &t0Link{
		Link: MultiKueueInitialLink{ManagerIWL: InitialWorkloadPodGroup{Namespace: "default"}},
		Kind: "Job",
		Name: "j1",
	}
	if err := waitForMgrWorkloads(ctx, nil, []*t0Link{dummyLink}, time.Second); err == nil {
		t.Errorf("waitForMgrWorkloads(nil) expected error")
	}
	if err := waitForMgrStandalonePods(ctx, nil, []*t0Link{dummyLink}, time.Second); err == nil {
		t.Errorf("waitForMgrStandalonePods(nil) expected error")
	}
	if _, err := waitForWorkerAdoption(ctx, nil, "w1", []*t0Link{dummyLink}, time.Second); err == nil {
		t.Errorf("waitForWorkerAdoption(nil) expected error")
	}
	if err := ssaApplyWorkloadStatus(ctx, nil, "default", "wl-1", kueuev1beta2.WorkloadStatus{}); err == nil {
		t.Errorf("ssaApplyWorkloadStatus(nil) expected error")
	}
	if _, err := ApplyScenarioQueuesAndWait(ctx, nil, nil, ApplyScenarioQueuesOptions{}); err == nil {
		t.Errorf("ApplyScenarioQueuesAndWait(nil) expected error")
	}
	if err := BootstrapInitialDeployments(ctx, nil, []InitialDeploymentBootstrap{{Namespace: "default", AppliedName: "d1"}}, nil); err == nil {
		t.Errorf("BootstrapInitialDeployments(nil) expected error")
	}
	// Verify empty/zero ChamberClient (non-nil pointer with nil inner clients) is also guarded.
	emptyClient := &k8sclient.ChamberClient{}
	if _, err := mkListWorkloadsInNS(ctx, emptyClient, "default"); err == nil {
		t.Errorf("mkListWorkloadsInNS(emptyClient) expected error")
	}
	if _, err := mkListPodsInNS(ctx, emptyClient, "default"); err == nil {
		t.Errorf("mkListPodsInNS(emptyClient) expected error")
	}
}
