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
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	kubefake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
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
			testNS("lazy-in", map[string]string{"kubernetes.io/metadata.name": "lazy-in"}),
			testNS("lazy-out", map[string]string{"kubernetes.io/metadata.name": "lazy-out", "kueue.x-k8s.io/exclude": "true"}),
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
		kubeClient := kubefake.NewSimpleClientset(testNS("default"))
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
		kubeClient := kubefake.NewSimpleClientset(testNS("concurrent-ns", map[string]string{"kubernetes.io/metadata.name": "concurrent-ns"}))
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
	t0 := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)

	kueueCM := testKueueConfigMap(`apiVersion: config.kueue.x-k8s.io/v1beta2
kind: Configuration
managedJobsNamespaceSelector:
  matchExpressions:
    - key: kubernetes.io/metadata.name
      operator: NotIn
      values: ["kube-system", "kueue-system"]
    - key: kueue.x-k8s.io/exclude
      operator: NotIn
      values: ["true"]
`)

	kubeClient := kubefake.NewSimpleClientset(
		kueueCM,
		testNS("team-a"),
		testNS("excluded-ns", map[string]string{"kueue.x-k8s.io/exclude": "true"}),
		testNS("kube-system"),
		testNS("kueue-system"),
		testNS("infra-pods"),
		testNode("node-a", withNodeResources("cpu", "8", "memory", "16Gi")),
		testNode("node-b", withNodeResources("cpu", "8", "memory", "16Gi")),
		testJob("team-a", "inscope-job", "team-lq", withJobUID("uid-team-job"), withJobCreated(t0)),
		testPod("team-a", "inscope-pod", withPodUID("uid-team-pod"), withPodCreated(t0), withPodRunning("node-a"), withPodReqs("cpu", "500m")),
		testJob("excluded-ns", "excluded-job", "excluded-lq", withJobUID("uid-excl-job"), withJobCreated(t0)),
		testPod("excluded-ns", "excluded-pod-a", withPodUID("uid-excl-pod-a"), withPodCreated(t0), withPodRunning("node-a"), withPodReqs("cpu", "200m", "memory", "256Mi")),
		testPod("kube-system", "kube-sys-pod-a", withPodUID("uid-ks-pod-a"), withPodCreated(t0), withPodRunning("node-a"), withPodReqs("cpu", "300m", "memory", "128Mi")),
		testPod("excluded-ns", "excluded-pod-b", withPodUID("uid-excl-pod-b"), withPodCreated(t0), withPodRunning("node-b"), withPodReqs("cpu", "1", "memory", "1Gi")),
	)
	kueueClient := kueuefake.NewSimpleClientset(
		testLQ("team-a", "team-lq", "cq-main"),
		testLQ("excluded-ns", "excluded-lq", "cq-main"),
		testWorkload("team-a", "inscope-wl", withWlUID("uid-team-wl"), withWlCreated(t0), withWlOwner("batch/v1", "Job", "inscope-job", true), withWlQueue("team-lq"), withWlAdmitted("cq-main", t0)),
		testWorkload("excluded-ns", "excluded-wl", withWlUID("uid-excl-wl"), withWlCreated(t0), withWlOwner("batch/v1", "Job", "excluded-job", true), withWlQueue("excluded-lq"), withWlAdmitted("cq-main", t0)),
	)

	s := newTestScraper(t, Config{Interval: 5 * time.Second}, kubeClient, kueueClient, nil)
	runScraperUntilReadyAndStop(t, s)

	rawInfra := string(mustReadFile(t, s.cfg.InfraFile))
	rawWf := string(mustReadFile(t, s.cfg.WorkflowsFile))
	rawExec := string(mustReadFile(t, s.cfg.ExecutionTimeFile))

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
		return testPod("kube-system", name, withPodUID(uid), withPodRV("1"), withPodRunning(node), withPodReqs("cpu", cpu, "memory", mem))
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

	evs := readInfraMaps(t, s)
	if len(evs) != 4 {
		t.Fatalf("expected 4 lifecycle events (New, Update, Update, Deleted), got %d:\n%s", len(evs), dumpEvents(t, evs))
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
	pod := testPod("team-enter", "p1", withPodUID("uid-p1"), withPodRV("1"), withPodCreated(t0), withPodRunning("n1"), withPodReqs("cpu", "250m"))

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

	evs := readInfraMaps(t, s)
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
		t.Fatalf("expected aggregate New(1), Deleted(1), and per-pod p1 New(1); got aggNew=%d aggDel=%d podNew=%d\n%s", aggNew, aggDel, podNew, dumpEvents(t, evs))
	}
}
