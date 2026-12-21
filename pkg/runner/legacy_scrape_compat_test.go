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
	"os"
	"path/filepath"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/utils/ptr"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/scenarioreadme"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// TestLegacyTwoWeekOldScrapeFormatSupported verifies end-to-end compatibility with scrapes produced
// ~2-3 weeks earlier (pre-namespace-scoping / no aggregatedPodCount, payload-level clusterName,
// pre-Dec 8 annotations like kueue.x-k8s.io/admission-gated-by and multikueue-origin-uid, K8s v1.37
// evictionResponders & DRA resourceClaims, Kueue v1beta1/v1alpha1 CRDs and topologyAssignment.domains,
// v1beta1 Configuration with deprecated feature gates, legacy Deployments without templateHash,
// omitted workloadState, omitted interruptionReason, and unstripped Node status fields).
func TestLegacyTwoWeekOldScrapeFormatSupported(t *testing.T) {
	dir := t.TempDir()

	infraLines := []string{
		// Legacy Node with unstripped status.nodeInfo / addresses / spec.providerID.
		`{"timestamp":"2026-12-04T08:00:00Z","eventType":"New","payload":{"apiVersion":"v1","kind":"Node","metadata":{"name":"gke-node-0","labels":{"kubernetes.io/hostname":"gke-node-0","topology.kubernetes.io/zone":"us-central1-a","cloud.google.com/gke-nodepool":"pool-a"}},"spec":{"providerID":"gce://proj/us-central1-a/gke-node-0","podCIDR":"10.0.0.0/24"},"status":{"capacity":{"cpu":"16","memory":"64Gi","pods":"110"},"allocatable":{"cpu":"16","memory":"64Gi","pods":"110"},"conditions":[{"type":"Ready","status":"True","reason":"KubeletReady"}],"addresses":[{"type":"InternalIP","address":"10.0.0.10"}],"nodeInfo":{"kubeletVersion":"v1.35.0"},"phase":"Running"}}}`,
		// Pre-Dec 8 unscoped scraper emitted kube-system & kueue-system Namespaces alongside tenant namespaces.
		`{"timestamp":"2026-12-04T08:00:00Z","eventType":"New","payload":{"apiVersion":"v1","kind":"Namespace","metadata":{"name":"kube-system"}}}`,
		`{"timestamp":"2026-12-04T08:00:00Z","eventType":"New","payload":{"apiVersion":"v1","kind":"Namespace","metadata":{"name":"kueue-system"}}}`,
		`{"timestamp":"2026-12-04T08:00:00Z","eventType":"New","payload":{"apiVersion":"v1","kind":"Namespace","metadata":{"name":"team-a"}}}`,
		// Legacy config.kueue.x-k8s.io/v1beta1 Configuration with enable:false & deprecated feature gate.
		`{"timestamp":"2026-12-04T08:00:00Z","eventType":"New","payload":{"apiVersion":"config.kueue.x-k8s.io/v1beta1","kind":"Configuration","fairSharing":{"enable":false},"waitForPodsReady":{"enable":false},"featureGates":{"TASReplaceNodeDueToNotReadyOverFixedTime":false}}}`,
		// Legacy kueue.x-k8s.io/v1alpha1 Topology & Cohort (with spec.parent).
		`{"timestamp":"2026-12-04T08:00:00Z","eventType":"New","payload":{"apiVersion":"kueue.x-k8s.io/v1alpha1","kind":"Topology","metadata":{"name":"default-topo"},"spec":{"levels":[{"nodeLabel":"topology.kubernetes.io/zone"},{"nodeLabel":"kubernetes.io/hostname"}]}}}`,
		`{"timestamp":"2026-12-04T08:00:00Z","eventType":"New","payload":{"apiVersion":"kueue.x-k8s.io/v1alpha1","kind":"Cohort","metadata":{"name":"child-cohort"},"spec":{"parent":"root-cohort"}}}`,
		// Legacy kueue.x-k8s.io/v1beta1 ResourceFlavor, WorkloadPriorityClass, ClusterQueue (spec.cohort + spec.admissionChecks), LocalQueue.
		`{"timestamp":"2026-12-04T08:00:00Z","eventType":"New","payload":{"apiVersion":"kueue.x-k8s.io/v1beta1","kind":"ResourceFlavor","metadata":{"name":"rf-a"},"spec":{"topologyName":"default-topo","nodeLabels":{"cloud.google.com/gke-nodepool":"pool-a"}}}}`,
		`{"timestamp":"2026-12-04T08:00:00Z","eventType":"New","payload":{"apiVersion":"kueue.x-k8s.io/v1beta1","kind":"WorkloadPriorityClass","metadata":{"name":"p-high"},"value":1000}}`,
		`{"timestamp":"2026-12-04T08:00:00Z","eventType":"New","payload":{"apiVersion":"kueue.x-k8s.io/v1beta1","kind":"ClusterQueue","metadata":{"name":"cq-a"},"spec":{"cohort":"child-cohort","admissionChecks":["external-provreq"],"flavorFungibility":{"whenCanBorrow":"Borrow","whenCanPreempt":"Preempt"},"namespaceSelector":{},"resourceGroups":[{"coveredResources":["cpu","memory"],"flavors":[{"name":"rf-a","resources":[{"name":"cpu","nominalQuota":"16"},{"name":"memory","nominalQuota":"64Gi"}]}]}]}}}`,
		`{"timestamp":"2026-12-04T08:00:00Z","eventType":"New","payload":{"apiVersion":"kueue.x-k8s.io/v1beta1","kind":"LocalQueue","metadata":{"name":"lq-a","namespace":"team-a"},"spec":{"clusterQueue":"cq-a"}}}`,
		// Pre-Dec 8 unscoped kube-system Pod (no aggregatedPodCount) with legacy payload-level clusterName.
		`{"timestamp":"2026-12-04T08:00:00Z","eventType":"New","payload":{"apiVersion":"v1","kind":"Pod","clusterName":"legacy-cluster-1","name":"coredns-abc","namespace":"kube-system","placement":"gke-node-0","resourceRequest":{"cpu":"100m","memory":"128Mi"},"schedulingTime":"2026-12-04T07:55:00Z","firstNoticeTime":"2026-12-04T08:00:00Z"}}`,
		// t0 running Kueue Pod linked to t0 Job.
		`{"timestamp":"2026-12-04T08:00:00Z","eventType":"New","payload":{"apiVersion":"v1","kind":"Pod","name":"job-t0-pod-0","namespace":"team-a","placement":"gke-node-0","resourceRequest":{"cpu":"2","memory":"4Gi"},"schedulingTime":"2026-12-04T07:59:50Z","firstNoticeTime":"2026-12-04T08:00:00Z","workloadName":"job-job-t0-11111","ownerKind":"Job","ownerName":"job-t0","podSetName":"main","isTAS":true}}`,
	}

	wfLines := []string{
		// t0 Admitted Job.
		`{"timestamp":"2026-12-04T08:00:00Z","eventType":"New","workloadState":"Admitted","payload":{"clusterName":"legacy-cluster-1","objectKind":"Job","name":"job-t0","namespace":"team-a","creationTime":"2026-12-04T07:59:45Z","localQueueName":"lq-a","object":{"apiVersion":"batch/v1","kind":"Job","metadata":{"name":"job-t0","namespace":"team-a","labels":{"kueue.x-k8s.io/queue-name":"lq-a"}},"spec":{"parallelism":1,"completions":1,"suspend":false,"template":{"spec":{"containers":[{"name":"c","image":"registry.k8s.io/pause:3.10","resources":{"requests":{"cpu":"2","memory":"4Gi"}}}]}}}}}}`,
		// Post-t0 Job carrying pre-Dec 8 admission-gated-by, multikueue-origin-uid, evictionResponders, and DRA resourceClaims, plus omitted workloadState (inferred from spec.suspend=true).
		`{"timestamp":"2026-12-04T08:00:10Z","eventType":"New","payload":{"clusterName":"legacy-cluster-1","objectKind":"Job","name":"job-legacy-gated","namespace":"team-a","creationTime":"2026-12-04T08:00:10Z","localQueueName":"lq-a","object":{"apiVersion":"batch/v1","kind":"Job","metadata":{"name":"job-legacy-gated","namespace":"team-a","labels":{"kueue.x-k8s.io/queue-name":"lq-a","kueue.x-k8s.io/priority-class":"p-high"},"annotations":{"kueue.x-k8s.io/admission-gated-by":"acme.io/approval","kueue.x-k8s.io/podset-topology-spreading":"true","kueue.x-k8s.io/multikueue-origin-uid":"raw-uid-123"}},"spec":{"parallelism":1,"completions":1,"suspend":true,"scheduling":{"resourceClaims":[{"name":"gpu-claim"}]},"template":{"metadata":{"annotations":{"kueue.x-k8s.io/admission-gated-by":"acme.io/approval"}},"spec":{"evictionResponders":[{"name":"custom"}],"resourceClaims":[{"name":"gpu-claim"}],"resources":{"claims":[{"name":"gpu-claim"}]},"containers":[{"name":"c","image":"registry.k8s.io/pause:3.10","resources":{"requests":{"cpu":"2","memory":"4Gi"},"claims":[{"name":"gpu-claim"}]}}]}}}}}}`,
		// Legacy Deployment without templateHash / readyReplicas / updateTypes.
		`{"timestamp":"2026-12-04T08:00:20Z","eventType":"New","workloadState":"NotAdmitted","payload":{"objectKind":"Deployment","name":"dep-legacy","namespace":"team-a","creationTime":"2026-12-04T08:00:20Z","localQueueName":"lq-a","object":{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":"dep-legacy","namespace":"team-a","labels":{"kueue.x-k8s.io/queue-name":"lq-a"}},"spec":{"replicas":2,"selector":{"matchLabels":{"app":"dep-legacy"}},"template":{"metadata":{"labels":{"app":"dep-legacy"}},"spec":{"containers":[{"name":"c","image":"registry.k8s.io/pause:3.10","resources":{"requests":{"cpu":"1","memory":"2Gi"}}}]}}}}}}`,
	}

	execLines := []string{
		// Legacy t0 Workload with payload-level clusterName and v1beta1 TopologyAssignment.domains.
		`{"timestamp":"2026-12-04T07:59:50Z","eventType":"Admitted","workloadState":"Admitted","payload":{"clusterName":"legacy-cluster-1","workloadName":"job-job-t0-11111","namespace":"team-a","ownerKind":"Job","ownerName":"job-t0","ownerAPIVersion":"batch/v1","localQueueName":"lq-a","clusterQueueName":"cq-a","creationTime":"2026-12-04T07:59:45Z","admittedTime":"2026-12-04T07:59:50Z","preempted":false,"podSetAssignments":[{"name":"main","flavors":{"cpu":"rf-a","memory":"rf-a"},"resourceUsage":{"cpu":"2","memory":"4Gi"},"count":1,"topologyAssignment":{"levels":["topology.kubernetes.io/zone","kubernetes.io/hostname"],"domains":[{"values":["us-central1-a","gke-node-0"],"count":1}]}}]}}`,
		`{"timestamp":"2026-12-04T08:00:30Z","eventType":"FullExecution","workloadState":"Admitted","payload":{"executionType":"Full","workloadName":"job-job-t0-11111","namespace":"team-a","ownerKind":"Job","ownerName":"job-t0","localQueueName":"lq-a","clusterQueueName":"cq-a","creationTime":"2026-12-04T07:59:45Z","admittedTime":"2026-12-04T07:59:50Z","endTime":"2026-12-04T08:00:30Z","executionDurationSeconds":40,"executionDuration":"40s","preempted":false}}`,
		// Legacy PartialExecution omitting interruptionReason (preempted:true -> inferred Preempted).
		`{"timestamp":"2026-12-04T08:00:25Z","eventType":"PartialExecution","workloadState":"NotAdmitted","payload":{"executionType":"Partial","workloadName":"job-job-legacy-gated-22222","namespace":"team-a","ownerKind":"Job","ownerName":"job-legacy-gated","localQueueName":"lq-a","clusterQueueName":"cq-a","creationTime":"2026-12-04T08:00:10Z","admittedTime":"2026-12-04T08:00:10Z","endTime":"2026-12-04T08:00:25Z","executionDurationSeconds":15,"executionDuration":"15s","preempted":true}}`,
	}

	writeLines := func(name string, lines []string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(strings.Join(lines, "\n")+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	infPath := writeLines("infra.json", infraLines)
	wfPath := writeLines("workflows.json", wfLines)
	execPath := writeLines("execution-time.json", execLines)

	// Verify legacy payload-level clusterName fallback in schema decoders.
	infraEvs, err := schema.LoadInfraEvents(infPath, false)
	if err != nil {
		t.Fatalf("LoadInfraEvents: %v", err)
	}
	foundLegacyPodCluster := false
	for _, ev := range infraEvs {
		if pod, ok := ev.ScrapedPod(); ok && pod.Name == "coredns-abc" && ev.ClusterName == "legacy-cluster-1" {
			foundLegacyPodCluster = true
		}
	}
	if !foundLegacyPodCluster {
		t.Errorf("expected payload.clusterName fallback on legacy infra Pod event")
	}

	wfEvs, err := schema.LoadWorkflowEvents(wfPath, false)
	if err != nil {
		t.Fatalf("LoadWorkflowEvents: %v", err)
	}
	if len(wfEvs) < 2 || wfEvs[0].ClusterName != "legacy-cluster-1" {
		t.Errorf("expected payload.clusterName fallback on legacy workflow event, got %+v", wfEvs)
	}

	// Verify legacy TopologyAssignment.domains upgraded to v1beta2 slices in ExecutionTimeIndex.
	execIdx, err := schema.IndexExecutionTimes(execPath, false, true)
	if err != nil {
		t.Fatalf("IndexExecutionTimes: %v", err)
	}
	t0Info := execIdx.Lookup("team-a", "Job", "job-t0", nil)
	if t0Info == nil || len(t0Info.PodSetAssignments) != 1 || t0Info.PodSetAssignments[0].TopologyAssignment == nil {
		t.Fatalf("expected t0 PodSetAssignments with TopologyAssignment, got %+v", t0Info)
	}
	ta := t0Info.PodSetAssignments[0].TopologyAssignment
	if len(ta.Slices) != 1 || ta.Slices[0].DomainCount != 1 {
		t.Fatalf("expected legacy TopologyAssignment.domains upgraded to 1 slice, got %+v", ta)
	}
	gatedInfo := execIdx.Lookup("team-a", "Job", "job-legacy-gated", nil)
	if gatedInfo == nil || len(gatedInfo.InterruptionReasons) != 1 || gatedInfo.InterruptionReasons[0] != "Preempted" {
		t.Fatalf("expected omitted interruptionReason with preempted=true to infer Preempted, got %+v", gatedInfo)
	}

	// Full LoadScenarioBundle validation + sanitization + t0 bootstrap.
	bundle, err := LoadScenarioBundle(LoadScenarioOptions{
		InfraPath:         infPath,
		WorkflowsPath:     wfPath,
		ExecutionTimePath: execPath,
		Speedup:           1.0,
		SkipInitialOffset: ptr.To(false),
	})
	if err != nil {
		t.Fatalf("LoadScenarioBundle failed on 2-week-old scrape format: %v", err)
	}

	// Legacy v1beta1/v1alpha1 objects must be upgraded to v1beta2 with cohort/parent migrated and external AC stripped.
	if len(bundle.Nodes) != 1 {
		t.Fatalf("expected 1 Node, got %d", len(bundle.Nodes))
	}
	var gotTopo *kueuev1beta2.Topology
	var gotCohort *kueuev1beta2.Cohort
	var gotCQ *kueuev1beta2.ClusterQueue
	for _, doc := range bundle.PrereqAndQueueDocs {
		switch typed := doc.(type) {
		case *kueuev1beta2.Topology:
			gotTopo = typed
		case *kueuev1beta2.Cohort:
			if typed.Name == "child-cohort" {
				gotCohort = typed
			}
		case *kueuev1beta2.ClusterQueue:
			gotCQ = typed
		}
	}
	if gotTopo == nil || gotTopo.APIVersion != kueuev1beta2.SchemeGroupVersion.String() {
		t.Fatalf("expected Topology upgraded to v1beta2, got %+v", gotTopo)
	}
	if gotCohort == nil || gotCohort.Spec.ParentName != "root-cohort" {
		t.Fatalf("expected Cohort ParentName=root-cohort, got %+v", gotCohort)
	}
	if gotCQ == nil ||
		gotCQ.APIVersion != kueuev1beta2.SchemeGroupVersion.String() ||
		gotCQ.Spec.CohortName != "child-cohort" ||
		gotCQ.Spec.AdmissionChecksStrategy != nil ||
		gotCQ.Spec.FlavorFungibility == nil ||
		gotCQ.Spec.FlavorFungibility.WhenCanBorrow != kueuev1beta2.MayStopSearch ||
		gotCQ.Spec.FlavorFungibility.WhenCanPreempt != kueuev1beta2.MayStopSearch {
		t.Fatalf("unexpected upgraded ClusterQueue: %+v", gotCQ)
	}
	if len(bundle.InitialPods) != 1 || bundle.InitialPods[0].Namespace != schema.DefaultInfraPodsNamespace {
		t.Fatalf("expected unscoped kube-system pod placed in infra-pods, got %+v", bundle.InitialPods)
	}
	if len(bundle.InitialWorkloads) != 1 {
		t.Fatalf("expected 1 t0 InitialWorkloadPodGroup, got %d", len(bundle.InitialWorkloads))
	}
	if len(bundle.ScheduledWorkflows) != 2 {
		t.Fatalf("expected 2 scheduled workflows (job-legacy-gated + dep-legacy), got %d", len(bundle.ScheduledWorkflows))
	}

	// Inspect sanitized job-legacy-gated manifest: admission-gated-by, multikueue-origin-uid, evictionResponders, DRA claims MUST be stripped.
	var gatedManifest *unstructured.Unstructured
	for _, sw := range bundle.ScheduledWorkflows {
		if sw.Name == "job-legacy-gated" {
			gatedManifest = sw.Manifest
		}
	}
	if gatedManifest == nil {
		t.Fatal("missing job-legacy-gated in ScheduledWorkflows")
	}
	topAnn := gatedManifest.GetAnnotations()
	for _, banned := range []string{"kueue.x-k8s.io/admission-gated-by", "kueue.x-k8s.io/podset-topology-spreading", "kueue.x-k8s.io/multikueue-origin-uid"} {
		if _, exists := topAnn[banned]; exists {
			t.Errorf("expected annotation %q stripped from legacy Job top-level metadata", banned)
		}
	}
	if _, found, _ := unstructured.NestedString(gatedManifest.Object, "spec", "template", "metadata", "annotations", "kueue.x-k8s.io/admission-gated-by"); found {
		t.Errorf("expected kueue.x-k8s.io/admission-gated-by stripped from PodTemplateSpec")
	}
	if _, found, _ := unstructured.NestedFieldNoCopy(gatedManifest.Object, "spec", "template", "spec", "evictionResponders"); found {
		t.Errorf("expected spec.evictionResponders stripped from PodSpec")
	}
	if _, found, _ := unstructured.NestedFieldNoCopy(gatedManifest.Object, "spec", "template", "spec", "resourceClaims"); found {
		t.Errorf("expected spec.resourceClaims stripped from PodSpec")
	}
	if _, found, _ := unstructured.NestedFieldNoCopy(gatedManifest.Object, "spec", "scheduling", "resourceClaims"); found {
		t.Errorf("expected spec.scheduling.resourceClaims stripped from JobSpec")
	}

	// Verify scenario-readme analyzer & renderer also succeeds on the 2-week-old scrape format.
	readme, err := scenarioreadme.GenerateReadmeForScenario(dir)
	if err != nil {
		t.Fatalf("scenarioreadme.GenerateReadmeForScenario failed on 2-week-old scrape: %v", err)
	}
	if !strings.Contains(readme, "cq-a") || !strings.Contains(readme, "gke-node-0") {
		t.Errorf("generated README missing expected legacy cluster/queue info:\n%s", readme)
	}
}

func TestChamberPodsSafeToEvictFalse(t *testing.T) {
	// 1. In-cluster testrunner Pod must carry cluster-autoscaler.kubernetes.io/safe-to-evict: "false"
	//    and pin kubernetes.io/arch to the staged binary architecture.
	pod := buildInClusterTestrunnerPod("test-chamber-ns", "kueue-optimizer-testrunner-1", "", "default", "amd64")
	if got := pod.Annotations["cluster-autoscaler.kubernetes.io/safe-to-evict"]; got != "false" {
		t.Errorf("in-cluster testrunner Pod missing cluster-autoscaler.kubernetes.io/safe-to-evict=false (got %q)", got)
	}
	if got := pod.Spec.NodeSelector["kubernetes.io/arch"]; got != "amd64" {
		t.Errorf("in-cluster testrunner Pod missing kubernetes.io/arch=amd64 nodeSelector (got %q)", got)
	}

	// 2. ChamberExtension host Deployments must inherit cluster-autoscaler.kubernetes.io/safe-to-evict: "false".
	ext := &chamber.ChamberExtension{
		Name: "mock-ext",
		HostDocs: []*unstructured.Unstructured{
			{Object: map[string]any{
				"apiVersion": "apps/v1",
				"kind":       "Deployment",
				"metadata":   map[string]any{"name": "mock-ctrl"},
				"spec": map[string]any{
					"selector": map[string]any{"matchLabels": map[string]any{"app": "mock"}},
					"template": map[string]any{
						"metadata": map[string]any{"labels": map[string]any{"app": "mock"}},
						"spec": map[string]any{
							"containers": []any{
								map[string]any{"name": "ctrl", "image": "registry.k8s.io/pause:3.10"},
							},
						},
					},
				},
			}},
		},
	}
	rendered, err := chamber.RenderExtensionHostManifests(ext, nil)
	if err != nil {
		t.Fatalf("RenderExtensionHostManifests: %v", err)
	}
	if len(rendered) != 1 {
		t.Fatalf("expected 1 rendered Deployment, got %d", len(rendered))
	}
	gotAnn, found, _ := unstructured.NestedString(rendered[0].Object, "spec", "template", "metadata", "annotations", "cluster-autoscaler.kubernetes.io/safe-to-evict")
	if !found || gotAnn != "false" {
		t.Errorf("extension Deployment missing cluster-autoscaler.kubernetes.io/safe-to-evict=false (found=%v got=%q)", found, gotAnn)
	}
}
