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
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	nodev1 "k8s.io/api/node/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	kubefake "k8s.io/client-go/kubernetes/fake"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	kueuefake "sigs.k8s.io/kueue/client-go/clientset/versioned/fake"
)

func TestParseFlagsStrictAnonymization(t *testing.T) {
	var errBuf bytes.Buffer
	cfg, _, _, err := parseFlags("cluster-scraper", []string{
		"--strict-anonymization",
		"--leak-report-file", "/tmp/my-leak-report.txt",
	}, &errBuf)
	if err != nil {
		t.Fatalf("parseFlags(--strict-anonymization) unexpected error: %v", err)
	}
	if !cfg.StrictAnonymization || !cfg.FullAnonymization || !cfg.HashNames || !cfg.HashAllLabels {
		t.Fatalf("expected strict-anonymization to enable FullAnonymization, HashNames, and HashAllLabels; got %+v", cfg)
	}
	if cfg.LeakReportFile != "/tmp/my-leak-report.txt" {
		t.Fatalf("expected LeakReportFile=/tmp/my-leak-report.txt, got %q", cfg.LeakReportFile)
	}

	// Incompatible with --extra-hash-labels.
	errBuf.Reset()
	if _, _, _, err := parseFlags("cluster-scraper", []string{
		"--strict-anonymization",
		"--extra-hash-labels", "corp.io/team",
	}, &errBuf); err == nil {
		t.Fatal("expected error combining --strict-anonymization with --extra-hash-labels")
	}

	// KUEUE_OPTIMIZER_HASH_SALT must be accepted with --strict-anonymization alone.
	if err := applyEnvConfig(&cfg, func(k string) string {
		if k == EnvHashSalt {
			return "strict-shared-salt-0123456789abcdef"
		}
		return ""
	}, &errBuf); err != nil {
		t.Fatalf("applyEnvConfig failed: %v", err)
	}
	if !cfg.UsingSharedHashSalt {
		t.Fatal("expected UsingSharedHashSalt=true")
	}

	var banner bytes.Buffer
	PrintStartupBanner(&banner, cfg)
	out := banner.String()
	for _, want := range []string{
		"Strict Anonymization               : true",
		"custom keys outside kubernetes.io/ and kueue.x-k8s.io/",
		"WorkloadPriorityClasses, non-system PriorityClasses, and RuntimeClasses",
		"cloud.google.com/gke-np-default-subnet",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("strict startup banner missing %q:\n%s", want, out)
		}
	}
}

func TestStrictAnonymizationHasherPolicy(t *testing.T) {
	salt := []byte("strict-policy-unit-test-salt-001")
	h := NewSensitiveDataHasherWithOptions(HasherOptions{
		StrictAnonymization: true,
		Salt:                salt,
		RecordDictionary:    true,
	})
	lkh, ok := h.(LabelKeyHasher)
	if !ok {
		t.Fatalf("expected LabelKeyHasher")
	}

	// Custom keys outside kubernetes.io/ and kueue.x-k8s.io/ must have BOTH keys and values hashed.
	customKeys := []string{
		"cloud.google.com/gke-np-default-subnet",
		"cloud.google.com/gke-nodepool",
		"corp.example.com/gpu-tier",
		"custom-pool",
	}
	for _, k := range customKeys {
		if !lkh.ShouldHashLabelKey(k) {
			t.Errorf("expected ShouldHashLabelKey(%q)=true under --strict-anonymization", k)
		}
		if !h.ShouldHashLabel(k) {
			t.Errorf("expected ShouldHashLabel(%q)=true under --strict-anonymization", k)
		}
		hk := lkh.HashLabelKey(k)
		if !strings.HasPrefix(hk, "k-") || hk == k {
			t.Errorf("expected k-<hex> hashed key for %q, got %q", k, hk)
		}
	}

	// Standard kubernetes.io/ and kueue.x-k8s.io/ keys stay readable, while non-allowlisted values are hashed.
	standardKeys := []string{
		"topology.kubernetes.io/zone",
		"node.kubernetes.io/instance-type",
		"kubernetes.io/hostname",
		"kueue.x-k8s.io/queue-name",
		"kueue.x-k8s.io/priority-class",
	}
	for _, k := range standardKeys {
		if lkh.ShouldHashLabelKey(k) {
			t.Errorf("expected standard key %q to keep readable key under --strict-anonymization", k)
		}
	}
	if !h.ShouldHashLabel("topology.kubernetes.io/zone") {
		t.Error("expected topology.kubernetes.io/zone value to be hashed in default-deny mode")
	}
	if !h.ShouldHashLabel("kubernetes.io/hostname") {
		t.Error("expected kubernetes.io/hostname value to be hashed under --strict-anonymization")
	}

	// Full anonymization (without strict) must ALSO hash cloud.google.com/gke-np-default-subnet value.
	hFull := NewSensitiveDataHasherWithOptions(HasherOptions{
		FullAnonymization: true,
		Salt:              salt,
	})
	if !hFull.ShouldHashLabel("cloud.google.com/gke-np-default-subnet") {
		t.Error("expected cloud.google.com/gke-np-default-subnet to be hashed under --full-anonymization")
	}

	// WorkloadPriorityClass, non-system PriorityClass, RuntimeClass, and Cohort must be hashed.
	if got := h.HashNameForKind("Cohort", "secret-cohort"); !strings.HasPrefix(got, "h-") {
		t.Errorf("expected Cohort hashed, got %q", got)
	}
	if got := h.HashNameForKind("WorkloadPriorityClass", "acme-high-priority"); !strings.HasPrefix(got, "h-") {
		t.Errorf("expected WorkloadPriorityClass hashed, got %q", got)
	}
	if got := h.HashNameForKind("PriorityClass", "acme-pod-priority"); !strings.HasPrefix(got, "h-") {
		t.Errorf("expected custom PriorityClass hashed, got %q", got)
	}
	if got := h.HashNameForKind("PriorityClass", "system-cluster-critical"); got != "system-cluster-critical" {
		t.Errorf("expected built-in system-cluster-critical preserved, got %q", got)
	}
	if got := h.HashNameForKind("RuntimeClass", "acme-gvisor"); !strings.HasPrefix(got, "h-") {
		t.Errorf("expected RuntimeClass hashed, got %q", got)
	}
}

func TestStrictAnonymizationEndToEndAndLeakReport(t *testing.T) {
	dir := t.TempDir()
	infraPath := filepath.Join(dir, "infra.json")
	wfPath := filepath.Join(dir, "workflows.json")
	execPath := filepath.Join(dir, "execution-time.json")
	dictDir := t.TempDir()
	dictPath := filepath.Join(dictDir, "dict.txt")

	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "secret-tenant-ns",
			Labels: map[string]string{"kubernetes.io/metadata.name": "secret-tenant-ns", "corp.io/org": "secret-org"},
		},
	}
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "gke-prod-node-001",
			Labels: map[string]string{
				"kubernetes.io/hostname":                 "gke-prod-node-001",
				"topology.kubernetes.io/zone":            "us-central1-a",
				"cloud.google.com/gke-nodepool":          "secret-gpu-pool",
				"cloud.google.com/gke-np-default-subnet": "secret-subnet-vpc-1",
				"corp.io/rack-id":                        "rack-secret-42",
			},
		},
		Spec: corev1.NodeSpec{
			Taints: []corev1.Taint{
				{Key: "corp.io/dedicated-team", Value: "secret-alpha-team", Effect: corev1.TaintEffectNoSchedule},
				{Key: "node.kubernetes.io/unschedulable", Effect: corev1.TaintEffectNoSchedule},
			},
		},
		Status: corev1.NodeStatus{
			Capacity: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("16"),
				corev1.ResourceMemory: resource.MustParse("64Gi"),
			},
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("16"),
				corev1.ResourceMemory: resource.MustParse("64Gi"),
			},
			Conditions: []corev1.NodeCondition{
				{Type: corev1.NodeReady, Status: corev1.ConditionTrue, Reason: "KubeletReady", Message: "kubelet is posting ready status on secret-host"},
			},
			Phase: corev1.NodeRunning,
		},
	}
	rc := &nodev1.RuntimeClass{
		ObjectMeta: metav1.ObjectMeta{Name: "secret-runtime-gvisor"},
		Handler:    "secret-runsc-handler",
		Scheduling: &nodev1.Scheduling{
			NodeSelector: map[string]string{"corp.io/rack-id": "rack-secret-42"},
		},
	}
	pc := &schedulingv1.PriorityClass{
		ObjectMeta:  metav1.ObjectMeta{Name: "secret-pod-prio"},
		Value:       1000,
		Description: "confidential internal description",
	}
	wpc := &kueuev1beta2.WorkloadPriorityClass{
		ObjectMeta:  metav1.ObjectMeta{Name: "secret-wl-prio"},
		Value:       2000,
		Description: "confidential workload priority description",
	}
	topo := &kueuev1beta2.Topology{
		ObjectMeta: metav1.ObjectMeta{Name: "secret-topo"},
		Spec: kueuev1beta2.TopologySpec{
			Levels: []kueuev1beta2.TopologyLevel{
				{NodeLabel: "topology.kubernetes.io/zone"},
				{NodeLabel: "corp.io/rack-id"},
				{NodeLabel: "kubernetes.io/hostname"},
			},
		},
	}
	topoRef := kueuev1beta2.TopologyReference("secret-topo")
	rf := &kueuev1beta2.ResourceFlavor{
		ObjectMeta: metav1.ObjectMeta{Name: "secret-flavor"},
		Spec: kueuev1beta2.ResourceFlavorSpec{
			TopologyName: &topoRef,
			NodeLabels: map[string]string{
				"cloud.google.com/gke-np-default-subnet": "secret-subnet-vpc-1",
				"corp.io/rack-id":                        "rack-secret-42",
			},
			NodeTaints: []corev1.Taint{
				{Key: "corp.io/dedicated-team", Value: "secret-alpha-team", Effect: corev1.TaintEffectNoSchedule},
			},
		},
	}
	cohort := &kueuev1beta2.Cohort{
		ObjectMeta: metav1.ObjectMeta{Name: "secret-cohort-root"},
	}
	cq := &kueuev1beta2.ClusterQueue{
		ObjectMeta: metav1.ObjectMeta{Name: "secret-cq"},
		Spec: kueuev1beta2.ClusterQueueSpec{
			CohortName: "secret-cohort-root",
			ResourceGroups: []kueuev1beta2.ResourceGroup{
				{
					CoveredResources: []corev1.ResourceName{corev1.ResourceCPU},
					Flavors: []kueuev1beta2.FlavorQuotas{
						{
							Name: "secret-flavor",
							Resources: []kueuev1beta2.ResourceQuota{
								{Name: corev1.ResourceCPU, NominalQuota: resource.MustParse("16")},
							},
						},
					},
				},
			},
		},
	}
	lq := &kueuev1beta2.LocalQueue{
		ObjectMeta: metav1.ObjectMeta{Name: "secret-lq", Namespace: "secret-tenant-ns"},
		Spec:       kueuev1beta2.LocalQueueSpec{ClusterQueue: "secret-cq"},
	}
	rcName := "secret-runtime-gvisor"
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "secret-training-job",
			Namespace: "secret-tenant-ns",
			UID:       "uid-secret-job-1",
			Labels: map[string]string{
				KueueQueueLabel:         "secret-lq",
				KueuePriorityClassLabel: "secret-wl-prio",
				"corp.io/project":       "secret-llm-v9",
			},
			CreationTimestamp: metav1.NewTime(time.Now().UTC().Add(-time.Minute)),
		},
		Spec: batchv1.JobSpec{
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Annotations: map[string]string{
						KueuePodSetRequiredTopologyAnnot: "corp.io/rack-id",
					},
				},
				Spec: corev1.PodSpec{
					PriorityClassName: "secret-pod-prio",
					RuntimeClassName:  &rcName,
					NodeSelector: map[string]string{
						"cloud.google.com/gke-np-default-subnet": "secret-subnet-vpc-1",
					},
					Tolerations: []corev1.Toleration{
						{Key: "corp.io/dedicated-team", Operator: corev1.TolerationOpEqual, Value: "secret-alpha-team", Effect: corev1.TaintEffectNoSchedule},
					},
					Containers: []corev1.Container{
						{Name: "secret-trainer", Image: "gcr.io/secret-proj/trainer:v1"},
					},
				},
			},
		},
	}
	prio := int32(2000)
	wl := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "job-secret-training-job-12345",
			Namespace:         "secret-tenant-ns",
			UID:               "uid-secret-wl-1",
			CreationTimestamp: metav1.NewTime(time.Now().UTC().Add(-time.Minute)),
			OwnerReferences: []metav1.OwnerReference{
				{APIVersion: "batch/v1", Kind: "Job", Name: "secret-training-job", UID: "uid-secret-job-1"},
			},
		},
		Spec: kueuev1beta2.WorkloadSpec{
			QueueName:        "secret-lq",
			PriorityClassRef: kueuev1beta2.NewWorkloadPriorityClassRef("secret-wl-prio"),
			Priority:         &prio,
		},
		Status: kueuev1beta2.WorkloadStatus{
			Admission: &kueuev1beta2.Admission{
				ClusterQueue: "secret-cq",
				PodSetAssignments: []kueuev1beta2.PodSetAssignment{
					{
						Name:    "main",
						Flavors: map[corev1.ResourceName]kueuev1beta2.ResourceFlavorReference{corev1.ResourceCPU: "secret-flavor"},
					},
				},
			},
			Conditions: []metav1.Condition{
				{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, LastTransitionTime: metav1.NewTime(time.Now().UTC().Add(-30 * time.Second)), Reason: "Admitted"},
				{Type: kueuev1beta2.WorkloadFinished, Status: metav1.ConditionTrue, LastTransitionTime: metav1.NewTime(time.Now().UTC().Add(-5 * time.Second)), Reason: "Succeeded"},
			},
		},
	}

	kubeClient := kubefake.NewSimpleClientset(ns, node, rc, pc, job)
	kueueClient := kueuefake.NewSimpleClientset(wpc, topo, rf, cohort, cq, lq, wl)

	infraLog, err := NewJSONEventLog(infraPath)
	if err != nil {
		t.Fatal(err)
	}
	wfLog, err := NewJSONEventLog(wfPath)
	if err != nil {
		t.Fatal(err)
	}
	execLog, err := NewJSONEventLog(execPath)
	if err != nil {
		t.Fatal(err)
	}

	cfg := Config{
		Interval:            time.Hour,
		HashNames:           true,
		FullAnonymization:   true,
		StrictAnonymization: true,
		HashAllLabels:       true,
		DictionaryFile:      dictPath,
		PauseImage:          DefaultPauseImage,
		InfraFile:           infraPath,
		WorkflowsFile:       wfPath,
		ExecutionTimeFile:   execPath,
		DisableKueueConfig:  true,
	}
	s := NewScraper(cfg, kubeClient, kueueClient, nil, nil, infraLog, wfLog, execLog)
	// Run Phase A + Phase B via a short-lived Run context.
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	if err := s.Run(ctx); err != nil {
		t.Fatalf("scraper.Run failed: %v", err)
	}
	// Also test live workload transition (non-pre-finished) for execution-time.json coverage.
	wlLive := wl.DeepCopy()
	wlLive.Name = "job-secret-live-wl"
	wlLive.UID = "uid-secret-wl-live"
	wlLive.Status.Conditions = []metav1.Condition{
		{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, LastTransitionTime: metav1.NewTime(time.Now().UTC().Add(-10 * time.Second)), Reason: "Admitted"},
	}
	s.handleWorkloadWatchEventAt(watch.Added, wlLive, time.Now().UTC())
	if err := infraLog.Close(); err != nil {
		t.Fatal(err)
	}
	if err := wfLog.Close(); err != nil {
		t.Fatal(err)
	}
	if err := execLog.Close(); err != nil {
		t.Fatal(err)
	}

	// Verify ZERO plaintext secret tokens leaked into any scraped JSON file.
	forbidden := []string{
		"secret-tenant-ns",
		"secret-org",
		"gke-prod-node-001",
		"us-central1-a",
		"secret-gpu-pool",
		"secret-subnet-vpc-1",
		"cloud.google.com/gke-np-default-subnet",
		"cloud.google.com/gke-nodepool",
		"corp.io/rack-id",
		"rack-secret-42",
		"corp.io/dedicated-team",
		"secret-alpha-team",
		"secret-runtime-gvisor",
		"secret-runsc-handler",
		"secret-pod-prio",
		"secret-wl-prio",
		"secret-topo",
		"secret-flavor",
		"secret-cohort-root",
		"secret-cq",
		"secret-lq",
		"secret-training-job",
		"secret-llm-v9",
		"secret-trainer",
		"confidential",
	}
	for _, p := range []string{infraPath, wfPath, execPath} {
		raw, err := os.ReadFile(p)
		if err != nil {
			t.Fatalf("read %s: %v", p, err)
		}
		text := string(raw)
		for _, tok := range forbidden {
			if strings.Contains(text, tok) {
				t.Errorf("strict anonymization leaked %q in %s:\n%s", tok, filepath.Base(p), text)
			}
		}
	}

	// Verify post-scrape leak report reports CLEAN (0 unhashed non-standard strings).
	rep, err := GenerateLeakReport([]string{infraPath, wfPath, execPath}, DefaultPauseImage)
	if err != nil {
		t.Fatalf("GenerateLeakReport failed: %v", err)
	}
	if rep.EventsScanned == 0 {
		t.Fatalf("expected events scanned > 0")
	}
	if len(rep.Findings) != 0 {
		t.Fatalf("expected 0 leak findings under clean strict scrape, got %d:\n%s", len(rep.Findings), FormatLeakReport(rep))
	}
	formatted := FormatLeakReport(rep)
	if !strings.Contains(formatted, "Status         : CLEAN") {
		t.Errorf("expected CLEAN status in formatted report:\n%s", formatted)
	}
}

func TestGenerateLeakReportDetectsUnhashedStrings(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "infra.json")
	sample := `{"timestamp":"2026-01-01T00:00:00Z","eventType":"Added","payload":{"apiVersion":"v1","kind":"Node","metadata":{"name":"prod-node-1","labels":{"topology.kubernetes.io/zone":"us-east1-b","cloud.google.com/gke-np-default-subnet":"my-vpc-subnet","corp.io/team":"payments"}},"spec":{"taints":[{"key":"corp.io/pool","value":"gpu-team","effect":"NoSchedule"}]},"status":{"capacity":{"cpu":"8","nvidia.com/gpu":"4"}}}}` + "\n"
	if err := os.WriteFile(p, []byte(sample), 0o600); err != nil {
		t.Fatal(err)
	}

	rep, err := GenerateLeakReport([]string{p}, DefaultPauseImage)
	if err != nil {
		t.Fatalf("GenerateLeakReport error: %v", err)
	}
	foundVals := make(map[string]string)
	for _, f := range rep.Findings {
		foundVals[f.Value] = f.Category
	}
	wantDetected := map[string]string{
		"prod-node-1":                            "string-value",
		"us-east1-b":                             "label-value",
		"cloud.google.com/gke-np-default-subnet": "label-key",
		"my-vpc-subnet":                          "label-value",
		"corp.io/team":                           "label-key",
		"payments":                               "label-value",
		"corp.io/pool":                           "label-key",
		"gpu-team":                               "string-value",
		"nvidia.com/gpu":                         "resource-name",
	}
	for val, wantCat := range wantDetected {
		gotCat, ok := foundVals[val]
		if !ok {
			t.Errorf("expected leak report to detect %q (%s); findings:\n%s", val, wantCat, FormatLeakReport(rep))
			continue
		}
		if gotCat != wantCat {
			t.Errorf("for %q expected category %q, got %q", val, wantCat, gotCat)
		}
	}
	// Standard keys/values must NOT be flagged.
	for _, safe := range []string{"topology.kubernetes.io/zone", "NoSchedule", "cpu", "Node", "v1", "Added"} {
		if _, leaked := foundVals[safe]; leaked {
			t.Errorf("did not expect standard token %q in leak report", safe)
		}
	}
}

func TestGenerateLeakReportIgnoresBuiltInKueueJobSetKwokConstants(t *testing.T) {
	dir := t.TempDir()
	infraPath := filepath.Join(dir, "infra.json")
	wfPath := filepath.Join(dir, "workflows.json")

	infraSample := strings.Join([]string{
		`{"timestamp":"2026-01-01T00:00:00Z","eventType":"New","payload":{"apiVersion":"config.kueue.x-k8s.io/v1beta2","kind":"Configuration","managedJobsNamespaceSelector":{"matchExpressions":[{"key":"kubernetes.io/metadata.name","operator":"NotIn","values":["kube-system","kueue-system"]}]}}}`,
		`{"timestamp":"2026-01-01T00:00:00Z","eventType":"New","payload":{"apiVersion":"v1","kind":"Node","metadata":{"name":"h-0123456789abcdef0123456789abcdef","labels":{"kwok.x-k8s.io/node":"fake","kueue-optimizer.gke.io/node-role":"worker"}}}}`,
		`{"timestamp":"2026-01-01T00:00:00Z","eventType":"New","payload":{"apiVersion":"kueue.x-k8s.io/v1beta2","kind":"ClusterQueue","metadata":{"name":"h-abcdef0123456789abcdef0123456789"},"spec":{"stopPolicy":"None","preemption":{"borrowWithinCohort":{"policy":"Never"}}}}}`,
	}, "\n") + "\n"
	wfSample := `{"timestamp":"2026-01-01T00:00:01Z","eventType":"New","payload":{"objectKind":"JobSet","object":{"apiVersion":"jobset.x-k8s.io/v1alpha2","kind":"JobSet","metadata":{"name":"h-11223344556677889900aabbccddeeff","namespace":"h-aabbccddeeff00112233445566778899","labels":{"jobset.sigs.k8s.io/group-name":"default"}},"spec":{"successPolicy":{"operator":"All"}}}}}
`
	if err := os.WriteFile(infraPath, []byte(infraSample), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(wfPath, []byte(wfSample), 0o600); err != nil {
		t.Fatal(err)
	}

	rep, err := GenerateLeakReport([]string{infraPath, wfPath}, DefaultPauseImage)
	if err != nil {
		t.Fatalf("GenerateLeakReport error: %v", err)
	}
	if len(rep.Findings) != 0 {
		t.Fatalf("expected 0 false-positive findings for built-in constants, got %d:\n%s", len(rep.Findings), FormatLeakReport(rep))
	}
}
