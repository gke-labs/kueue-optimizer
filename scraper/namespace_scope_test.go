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
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	kubefake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"
	jobsetfake "sigs.k8s.io/jobset/client-go/clientset/versioned/fake"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	kueuefake "sigs.k8s.io/kueue/client-go/clientset/versioned/fake"
)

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
