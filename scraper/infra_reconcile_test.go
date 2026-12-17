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
	"maps"
	"strings"
	"testing"
	"time"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	nodev1 "k8s.io/api/node/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	kubefake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	kueuefake "sigs.k8s.io/kueue/client-go/clientset/versioned/fake"
)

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
