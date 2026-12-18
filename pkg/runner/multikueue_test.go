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
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
)

func TestEnsureMultiKueueClusterKubeconfig(t *testing.T) {
	doc := &kueuev1beta2.MultiKueueCluster{
		TypeMeta:   metav1.TypeMeta{APIVersion: "kueue.x-k8s.io/v1beta2", Kind: "MultiKueueCluster"},
		ObjectMeta: metav1.ObjectMeta{Name: "worker-1"},
		Spec: kueuev1beta2.MultiKueueClusterSpec{
			ClusterSource: kueuev1beta2.ClusterSource{
				ClusterProfileRef: &kueuev1beta2.ClusterProfileReference{Name: "cp-1"},
				KubeConfig:        &kueuev1beta2.KubeConfig{LocationType: kueuev1beta2.PathLocationType, Location: "/etc/secret"},
			},
		},
	}
	EnsureMultiKueueClusterKubeconfig(doc, "mk-worker-1-kc", true)
	if doc.Spec.ClusterSource.ClusterProfileRef != nil {
		t.Fatalf("expected clusterProfileRef to be stripped")
	}
	kc := doc.Spec.ClusterSource.KubeConfig
	if kc == nil || kc.LocationType != kueuev1beta2.SecretLocationType || kc.Location != "mk-worker-1-kc" {
		t.Fatalf("unexpected kubeConfig: %+v", kc)
	}
}

func TestLoadRealCommittedMultiKueueScenarioAndDryRun(t *testing.T) {
	mkDir := filepath.Join("..", "..", "testscenarios", "self-test-multikueue", "mk01-greenfield-2w-symmetric-baseline")
	if _, err := os.Stat(filepath.Join(mkDir, "management", "infra.json")); err != nil {
		t.Skipf("mk01 scenario not present: %v", err)
	}
	if !IsMultiKueueScenarioDir(mkDir) {
		t.Fatalf("expected IsMultiKueueScenarioDir(%s) = true", mkDir)
	}
	if IsMultiKueueScenarioDir(filepath.Join("..", "..", "testscenarios", "demo")) {
		t.Fatalf("expected single-cluster demo to NOT be detected as MultiKueue")
	}

	addrs, err := PlanMultiKueueChambers(mkDir, PlanMultiKueueChambersOptions{
		NamespacePrefix: "mk-unit",
		BasePort:        17443,
	})
	if err != nil {
		t.Fatalf("PlanMultiKueueChambers: %v", err)
	}
	if len(addrs) != 3 || addrs[0].ClusterKey != ManagementClusterKey {
		t.Fatalf("expected 1 manager + 2 workers, got %+v", addrs)
	}
	seenPorts := make(map[int]bool)
	for _, a := range addrs {
		for _, p := range []int{a.APIServerPort, a.PrometheusPort, a.RegistryPort} {
			if seenPorts[p] {
				t.Fatalf("duplicate allocated port %d across chambers: %+v", p, addrs)
			}
			seenPorts[p] = true
		}
	}

	bundle, err := LoadMultiKueueScenarioBundle(mkDir, LoadMultiKueueOptions{
		NamespacePrefix:   "mk-unit",
		BasePort:          17443,
		Speedup:           10.0,
		SkipInitialOffset: true,
	})
	if err != nil {
		t.Fatalf("LoadMultiKueueScenarioBundle: %v", err)
	}
	if len(bundle.WorkerOrder) != 2 {
		t.Fatalf("expected 2 workers, got %v", bundle.WorkerOrder)
	}

	rootDir, _ := filepath.Abs(filepath.Join("..", ".."))
	opts := DefaultTestrunnerOptions()
	opts.RootDir = rootDir
	opts.ScenarioDir = mkDir
	opts.DryRun = true
	opts.NamespacePrefix = "mk-unit"
	opts.Speedup = 10.0
	var stdout, stderr bytes.Buffer
	code := RunTestrunner(context.Background(), opts, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("MultiKueue dry-run exit code = %d, stderr=%s", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), "KUEUE-OPTIMIZER MULTIKUEUE TESTRUNNER — DRY RUN") {
		t.Fatalf("expected MultiKueue dry-run header, got:\n%s", stdout.String())
	}
}

func TestMultiKueueSyntheticAlignmentAndInitialLinks(t *testing.T) {
	root := t.TempDir()
	mgrDir := filepath.Join(root, "management")
	w1Dir := filepath.Join(root, "worker-1")
	w2Dir := filepath.Join(root, "worker-2")
	for _, d := range []string{mgrDir, w1Dir, w2Dir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", d, err)
		}
	}

	t0 := "2026-01-01T00:00:00Z"
	t60 := "2026-01-01T00:01:00Z"
	t90 := "2026-01-01T00:01:30Z"

	mkCQ := func(name string, withMK bool) map[string]any {
		spec := map[string]any{
			"resourceGroups": []any{map[string]any{
				"coveredResources": []any{"cpu", "memory"},
				"flavors":          []any{map[string]any{"name": "rf-1", "resources": []any{map[string]any{"name": "cpu", "nominalQuota": "32"}, map[string]any{"name": "memory", "nominalQuota": "64Gi"}}}},
			}},
		}
		if withMK {
			spec["admissionChecks"] = []any{"mk-ac"}
		}
		return map[string]any{
			"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "ClusterQueue",
			"metadata": map[string]any{"name": name}, "spec": spec,
		}
	}

	writeJSONL(t, filepath.Join(mgrDir, "infra.json"), []map[string]any{
		{"timestamp": t0, "eventType": "New", "payload": map[string]any{"apiVersion": "v1", "kind": "Namespace", "metadata": map[string]any{"name": "work"}}},
		{"timestamp": t0, "eventType": "New", "payload": map[string]any{"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "ResourceFlavor", "metadata": map[string]any{"name": "rf-1"}}},
		{"timestamp": t0, "eventType": "New", "payload": map[string]any{"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "MultiKueueCluster", "metadata": map[string]any{"name": "worker-1"}}},
		{"timestamp": t0, "eventType": "New", "payload": map[string]any{"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "MultiKueueCluster", "metadata": map[string]any{"name": "worker-2"}}},
		{"timestamp": t0, "eventType": "New", "payload": map[string]any{"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "MultiKueueConfig", "metadata": map[string]any{"name": "mk-cfg"}, "spec": map[string]any{"clusters": []any{"worker-1", "worker-2"}}}},
		{"timestamp": t0, "eventType": "New", "payload": map[string]any{"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "AdmissionCheck", "metadata": map[string]any{"name": "mk-ac"}, "spec": map[string]any{"controllerName": MultiKueueControllerName, "parameters": map[string]any{"apiGroup": "kueue.x-k8s.io", "kind": "MultiKueueConfig", "name": "mk-cfg"}}}},
		{"timestamp": t0, "eventType": "New", "payload": mkCQ("cq-mk", true)},
		{"timestamp": t0, "eventType": "New", "payload": mkCQ("cq-local", false)},
		{"timestamp": t0, "eventType": "New", "payload": map[string]any{"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "LocalQueue", "metadata": map[string]any{"name": "lq-mk", "namespace": "work"}, "spec": map[string]any{"clusterQueue": "cq-mk"}}},
		{"timestamp": t0, "eventType": "New", "payload": map[string]any{"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "LocalQueue", "metadata": map[string]any{"name": "lq-local", "namespace": "work"}, "spec": map[string]any{"clusterQueue": "cq-local"}}},
	})
	writeJSONL(t, filepath.Join(mgrDir, "workflows.json"), []map[string]any{
		// Paired t0 MultiKueue job assigned via assignedClusterHistory[0] to worker-2
		makeWorkflowEvent(t0, "New", "Admitted", "Job", "work", "paired-job", "lq-mk", makeJobObj("work", "paired-job", "lq-mk", "2", "4Gi", 1), map[string]any{
			"assignedClusterHistory": []any{"worker-2", "worker-1"},
		}),
		// Management-local t0 job (non-MK CQ) -> must NOT steal same-named worker-local job
		makeWorkflowEvent(t0, "New", "Admitted", "Job", "work", "local-job", "lq-local", makeJobObj("work", "local-job", "lq-local", "2", "4Gi", 1), nil),
		// Post-t0 management arrival at t90
		makeWorkflowEvent(t90, "New", "NotAdmitted", "Job", "work", "mgr-post", "lq-mk", makeJobObj("work", "mgr-post", "lq-mk", "2", "4Gi", 1), nil),
	})
	writeJSONL(t, filepath.Join(mgrDir, "execution-time.json"), []map[string]any{
		{
			"timestamp": t0, "eventType": "Admitted", "workloadState": "Admitted",
			"payload": map[string]any{
				"ownerKind": "Job", "ownerName": "paired-job", "namespace": "work",
				"assignedClusterName": "worker-2",
			},
		},
		{
			"timestamp": t60, "eventType": "Admitted", "workloadState": "Admitted",
			"payload": map[string]any{
				"ownerKind": "Job", "ownerName": "paired-job", "namespace": "work",
				"assignedClusterName": "worker-1",
			},
		},
		makeExecEvent("2026-01-01T00:05:00Z", "FullExecution", "Job", "work", "paired-job", 300.0, "Succeeded"),
		makeExecEvent("2026-01-01T00:05:00Z", "FullExecution", "Job", "work", "local-job", 300.0, "Succeeded"),
		makeExecEvent("2026-01-01T00:03:00Z", "FullExecution", "Job", "work", "mgr-post", 60.0, "Succeeded"),
	})

	for idx, wDir := range []string{w1Dir, w2Dir} {
		nodeName := "w1-node"
		if idx == 1 {
			nodeName = "w2-node"
		}
		writeJSONL(t, filepath.Join(wDir, "infra.json"), []map[string]any{
			{"timestamp": t0, "eventType": "New", "payload": map[string]any{"apiVersion": "v1", "kind": "Namespace", "metadata": map[string]any{"name": "work"}}},
			{"timestamp": t0, "eventType": "New", "payload": map[string]any{"apiVersion": "v1", "kind": "Node", "metadata": map[string]any{"name": nodeName}, "status": map[string]any{"allocatable": map[string]any{"cpu": "16", "memory": "32Gi", "pods": "110"}}}},
			{"timestamp": t0, "eventType": "New", "payload": map[string]any{"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "ResourceFlavor", "metadata": map[string]any{"name": "rf-1"}}},
			{"timestamp": t0, "eventType": "New", "payload": mkCQ("cq-mk", false)},
			{"timestamp": t0, "eventType": "New", "payload": map[string]any{"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "LocalQueue", "metadata": map[string]any{"name": "lq-mk", "namespace": "work"}, "spec": map[string]any{"clusterQueue": "cq-mk"}}},
		})
		if idx == 0 {
			// Worker-1 has an EARLIER post-t0 arrival at t60 -> global effective_start_epoch must align ALL chambers to t60!
			writeJSONL(t, filepath.Join(wDir, "workflows.json"), []map[string]any{
				makeWorkflowEvent(t0, "New", "Admitted", "Job", "work", "local-job", "lq-mk", makeJobObj("work", "local-job", "lq-mk", "1", "1Gi", 1), nil),
				makeWorkflowEvent(t60, "New", "NotAdmitted", "Job", "work", "w1-post", "lq-mk", makeJobObj("work", "w1-post", "lq-mk", "1", "1Gi", 1), nil),
			})
			writeJSONL(t, filepath.Join(wDir, "execution-time.json"), []map[string]any{
				makeExecEvent("2026-01-01T00:05:00Z", "FullExecution", "Job", "work", "local-job", 300.0, "Succeeded"),
				makeExecEvent("2026-01-01T00:02:00Z", "FullExecution", "Job", "work", "w1-post", 60.0, "Succeeded"),
			})
		} else {
			writeJSONL(t, filepath.Join(wDir, "workflows.json"), []map[string]any{})
			writeJSONL(t, filepath.Join(wDir, "execution-time.json"), []map[string]any{})
		}
	}

	mkBundle, err := LoadMultiKueueScenarioBundle(root, LoadMultiKueueOptions{
		NamespacePrefix:   "mk-syn",
		BasePort:          18443,
		Speedup:           10.0,
		SkipInitialOffset: true,
	})
	if err != nil {
		t.Fatalf("LoadMultiKueueScenarioBundle: %v", err)
	}

	// 3-pass alignment: global effective start must jump 60s (worker-1's t60), so mgr-post at t90 sits at +30s raw (3.0s wall).
	if mkBundle.Management.InitialJumpRawSec != 60.0 {
		t.Fatalf("expected global jump to 60s, got %v", mkBundle.Management.InitialJumpRawSec)
	}
	if len(mkBundle.Management.ScheduledWorkflows) != 1 || mkBundle.Management.ScheduledWorkflows[0].RawOffsetSec != 30.0 {
		t.Fatalf("expected mgr-post at RawOffsetSec=30.0 after 60s global jump, got %+v", mkBundle.Management.ScheduledWorkflows)
	}

	// Initial links: only paired-job linked to worker-2; local-job stays management-local and worker-1's local-job stays worker-local!
	if len(mkBundle.InitialLinks) != 1 || mkBundle.InitialLinks[0].WorkerClusterName != "worker-2" {
		t.Fatalf("expected 1 paired link to worker-2, got %+v", mkBundle.InitialLinks)
	}
	if len(mkBundle.ManagementLocalInitialWorkloads) != 1 || mkBundle.ManagementLocalInitialWorkloads[0].OwnerName != "local-job" {
		t.Fatalf("expected 1 management-local t0 workload 'local-job', got %+v", mkBundle.ManagementLocalInitialWorkloads)
	}
	if len(mkBundle.Workers["worker-1"].LocalInitialWorkloads) != 1 || mkBundle.Workers["worker-1"].LocalInitialWorkloads[0].OwnerName != "local-job" {
		t.Fatalf("worker-1 local-job must remain worker-local and NOT be stolen by management-local workload")
	}
}

func TestScraperHashSaltAndDictionaryPathHelpers(t *testing.T) {
	if _, err := ValidateHashSaltEnv(map[string]string{HashSaltEnv: "short"}); err == nil {
		t.Fatalf("expected error for <16 char salt")
	}
	salt, err := ValidateHashSaltEnv(map[string]string{HashSaltEnv: "  0123456789abcdef  "})
	if err != nil || salt != "0123456789abcdef" {
		t.Fatalf("expected trimmed valid salt, got (%q, %v)", salt, err)
	}

	env, err := SharedHashSaltEnv(map[string]string{HashSaltEnv: "   "}, true)
	if err != nil || len(env[HashSaltEnv]) < 32 {
		t.Fatalf("expected fresh random salt when blank, got (%q, %v)", env[HashSaltEnv], err)
	}

	outDir := t.TempDir()
	if _, err := ResolveAndValidateDictionaryPath(filepath.Join(outDir, "dict.json"), outDir); err == nil {
		t.Fatalf("dictionary inside output dir must be rejected")
	}
	derived, err := MultiKueueClusterDictionaryPath(filepath.Join(t.TempDir(), "dict.json"), "worker-1")
	if err != nil || !strings.HasSuffix(derived, "dict.worker-1.json") {
		t.Fatalf("unexpected derived dictionary path: (%q, %v)", derived, err)
	}
}

func TestClusterProgressVanishGraceAndReappearance(t *testing.T) {
	wk := [2]string{"work", "t0-wl"}
	prog := newClusterProgress([]string{"work"}, map[[2]string]bool{wk: true})
	t0 := time.Now()

	// Absent for 5s (< 10s grace) -> not done.
	prog.Observe(map[[2]string]bool{}, map[[3]string]string{}, map[[2]string]bool{}, t0)
	prog.Observe(map[[2]string]bool{}, map[[3]string]string{}, map[[2]string]bool{}, t0.Add(5*time.Second))
	if prog.AllDone() {
		t.Fatalf("should NOT be done before VanishedWorkloadGraceSec (10s)")
	}
	// Absent >= 10s -> assumed finished.
	prog.Observe(map[[2]string]bool{}, map[[3]string]string{}, map[[2]string]bool{}, t0.Add(11*time.Second))
	if !prog.AllDone() || !prog.VanishedAssumedFinished[wk] {
		t.Fatalf("expected done via vanish grace after 11s")
	}
	// Reappears unfinished -> active again.
	prog.Observe(map[[2]string]bool{}, map[[3]string]string{}, map[[2]string]bool{wk: true}, t0.Add(12*time.Second))
	if prog.AllDone() || prog.VanishedAssumedFinished[wk] {
		t.Fatalf("reappeared unfinished workload should reset AllDone() to false")
	}
}
