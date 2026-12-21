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
	"crypto/sha256"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	kubefake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	kueuefake "sigs.k8s.io/kueue/client-go/clientset/versioned/fake"
)

func TestUnmanagedNodeAggregateFullAnonymization(t *testing.T) {
	t0 := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	node := testNode("secret-node-name", withNodeResources("cpu", "4"))
	sysPod := testPod("kube-system", "sys-daemon", withPodUID("uid-sys"), withPodCreated(t0), withPodRunning("secret-node-name"), withPodReqs("cpu", "200m"))

	kubeClient := kubefake.NewSimpleClientset(testNS("infra-pods"), testNS("kube-system"), node, sysPod)
	saltSum := sha256.Sum256([]byte("test-salt-unmanaged-agg"))
	s := newTestScraper(t, Config{
		Interval:          5 * time.Second,
		HashNames:         true,
		FullAnonymization: true,
		HashSalt:          saltSum[:],
	}, kubeClient, nil, nil)
	runScraperUntilReadyAndStop(t, s)

	rawInfra := string(mustReadFile(t, s.cfg.InfraFile))
	if strings.Contains(rawInfra, "secret-node-name") {
		t.Fatalf("raw node name leaked in infra.json:\n%s", rawInfra)
	}

	infraEvents := readJSONLines[map[string]any](t, []byte(rawInfra))
	var anonNodeName string
	var aggPod map[string]any
	for _, ev := range infraEvents {
		pl := ev["payload"].(map[string]any)
		switch pl["kind"] {
		case "Node":
			anonNodeName = (pl["metadata"].(map[string]any))["name"].(string)
		case "Pod":
			aggPod = pl
		}
	}
	if anonNodeName == "" || anonNodeName == "secret-node-name" {
		t.Fatalf("expected anonymized Node name, got %q", anonNodeName)
	}
	if aggPod == nil {
		t.Fatalf("missing aggregate pod record in infra.json")
	}
	if aggPod["placement"] != anonNodeName || aggPod["name"] != "unmanaged-pods-"+anonNodeName || aggPod["namespace"] != "infra-pods" {
		t.Errorf("unexpected anonymized aggregate pod record (want node %q): %+v", anonNodeName, aggPod)
	}
}

func TestRunShutdownFlushesPendingUnmanagedNodeAggregate(t *testing.T) {
	t0 := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	p1 := testPod("kube-system", "sys-1", withPodUID("uid-1"), withPodRV("1"), withPodCreated(t0), withPodRunning("n1"), withPodReqs("cpu", "100m"))
	p2 := testPod("kube-system", "sys-2", withPodUID("uid-2"), withPodRV("2"), withPodCreated(t0), withPodRunning("n1"), withPodReqs("cpu", "200m"))

	kubeClient := kubefake.NewSimpleClientset(testNS("kube-system"), testNode("n1"), p1)
	podWatcher := watch.NewFake()
	kubeClient.PrependWatchReactor("pods", k8stesting.DefaultWatchReactor(podWatcher, nil))

	s := newTestScraper(t, Config{Interval: time.Hour}, kubeClient, nil, nil)
	stop := startScraperAndWaitReady(t, s)

	podWatcher.Add(p2)
	waitFor(t, 5*time.Second, "2 unmanaged pods tracked", func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return len(s.unmanagedPods) == 2
	})
	if err := stop(); err != nil {
		t.Fatalf("Scraper.Run returned error: %v", err)
	}

	evs := readInfraMaps(t, s)
	var aggEvents []map[string]any
	for _, ev := range evs {
		pl := ev["payload"].(map[string]any)
		if pl["kind"] == "Pod" && pl["name"] == "unmanaged-pods-n1" {
			aggEvents = append(aggEvents, ev)
		}
	}
	if len(aggEvents) != 2 {
		t.Fatalf("expected 2 aggregate events (t0 New + shutdown Update), got %d:\n%s", len(aggEvents), dumpEvents(t, aggEvents))
	}
	if aggEvents[0]["eventType"] != string(EventNew) || aggEvents[0]["payload"].(map[string]any)["aggregatedPodCount"] != float64(1) {
		t.Errorf("unexpected t0 event:\n%s", dumpEvents(t, aggEvents[0]))
	}
	if aggEvents[1]["eventType"] != string(EventUpdate) || aggEvents[1]["payload"].(map[string]any)["aggregatedPodCount"] != float64(2) {
		t.Errorf("unexpected shutdown flush event:\n%s", dumpEvents(t, aggEvents[1]))
	}
}

func TestInitialInfraScrapeAppliesKueueConfigBeforeNamespaceScope(t *testing.T) {
	kueueCM := testKueueConfigMap(`apiVersion: config.kueue.x-k8s.io/v1beta2
kind: Configuration
managedJobsNamespaceSelector:
  matchExpressions:
    - key: kueue.x-k8s.io/exclude
      operator: NotIn
      values: ["true"]
`)
	kubeClient := kubefake.NewSimpleClientset(
		kueueCM,
		testNS("team-a"),
		testNS("excluded-ns", map[string]string{"kueue.x-k8s.io/exclude": "true"}),
	)
	s := newTestScraper(t, Config{}, kubeClient, kueuefake.NewSimpleClientset(), nil)
	scrapeOnceForTest(context.Background(), s)

	rawInfra := string(mustReadFile(t, s.cfg.InfraFile))
	if strings.Contains(rawInfra, "excluded-ns") {
		t.Fatalf("initial infra scrape leaked excluded-ns before reading Kueue Config:\n%s", rawInfra)
	}
	if !strings.Contains(rawInfra, `"name":"team-a"`) {
		t.Fatalf("expected team-a Namespace in infra.json, got:\n%s", rawInfra)
	}
	s.mu.Lock()
	latchedExcluded := s.inScopeNamespaces["excluded-ns"]
	s.mu.Unlock()
	if latchedExcluded {
		t.Fatalf("excluded-ns was erroneously latched into inScopeNamespaces during initial infra scrape")
	}
}

func TestFullAnonymizationProtectsOutOfScopeNamespaceAndLocalQueueNames(t *testing.T) {
	t0 := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	kueueCM := testKueueConfigMap(`apiVersion: config.kueue.x-k8s.io/v1beta2
kind: Configuration
managedJobsNamespaceSelector:
  matchExpressions:
    - key: kueue.x-k8s.io/exclude
      operator: NotIn
      values: ["true"]
`)
	node := testNode("n1", withNodeLabels(map[string]string{"upstream-ns": "acme-payments", "upstream-lq": "payments-lq"}))
	nsTeam := testNS("team-a")
	nsExcluded := testNS("acme-payments", map[string]string{"kueue.x-k8s.io/exclude": "true"})
	nsUnusedExcluded := testNS("unused-excluded", map[string]string{"kueue.x-k8s.io/exclude": "true"})
	lqTeam := testLQ("team-a", "team-lq", "cq-main", func(l *kueuev1beta2.LocalQueue) { l.CreationTimestamp = metav1.NewTime(t0) })
	lqExcluded := testLQ("acme-payments", "payments-lq", "cq-main", func(l *kueuev1beta2.LocalQueue) { l.CreationTimestamp = metav1.NewTime(t0) })
	jobTeam := testJob("team-a", "job-1", "team-lq", withJobCreated(t0), withJobLabels(map[string]string{
		"upstream-ns": "acme-payments",
		"upstream-lq": "payments-lq",
	}))

	kubeClient := kubefake.NewSimpleClientset(kueueCM, node, nsTeam, nsExcluded, nsUnusedExcluded, jobTeam)
	kueueClient := kueuefake.NewSimpleClientset(lqTeam, lqExcluded)

	dictDir := t.TempDir()
	dictPath := filepath.Join(dictDir, "dict.txt")
	saltSum := sha256.Sum256([]byte("test-salt-followup-protected"))
	s := newTestScraper(t, Config{
		Interval:          5 * time.Second,
		HashNames:         true,
		FullAnonymization: true,
		DictionaryFile:    dictPath,
		ReadyFile:         filepath.Join(dictDir, "ready.json"),
		HashSalt:          saltSum[:],
	}, kubeClient, kueueClient, nil)
	runScraperUntilReadyAndStop(t, s)

	dictStr := string(mustReadFile(t, dictPath))
	origToAnon := make(map[string]string)
	for _, line := range strings.Split(strings.TrimSuffix(dictStr, "\n"), "\n") {
		if line == "" {
			continue
		}
		parts := strings.SplitN(line, " ", 2)
		if len(parts) == 2 {
			origToAnon[parts[1]] = parts[0]
		}
	}

	anonAcme := origToAnon["acme-payments"]
	anonPaymentsLQ := origToAnon["payments-lq"]
	if anonAcme == "" || anonPaymentsLQ == "" {
		t.Fatalf("expected referenced excluded names in dictionary, got dict:\n%s", dictStr)
	}
	if _, exists := origToAnon["unused-excluded"]; exists {
		t.Errorf("unreferenced excluded namespace should not appear in dictionary:\n%s", dictStr)
	}

	rawInfra := string(mustReadFile(t, s.cfg.InfraFile))
	rawWf := string(mustReadFile(t, s.cfg.WorkflowsFile))
	for _, secret := range []string{"acme-payments", "payments-lq", "unused-excluded"} {
		if strings.Contains(rawInfra, secret) || strings.Contains(rawWf, secret) {
			t.Errorf("excluded token %q leaked in plaintext (infra=%s wf=%s)", secret, rawInfra, rawWf)
		}
	}
	for fname, blob := range map[string]string{"infra.json": rawInfra, "workflows.json": rawWf} {
		if !strings.Contains(blob, `"upstream-ns":"`+anonAcme+`"`) {
			t.Errorf("%s expected upstream-ns hashed to %q, got:\n%s", fname, anonAcme, blob)
		}
		if !strings.Contains(blob, `"upstream-lq":"`+anonPaymentsLQ+`"`) {
			t.Errorf("%s expected upstream-lq hashed to %q, got:\n%s", fname, anonPaymentsLQ, blob)
		}
	}
}

func TestLocalQueueWatchOutOfScopeDeleteDoesNotBlockInfraWriterOrPolluteTombstones(t *testing.T) {
	nsGetEntered := make(chan struct{})
	nsGetRelease := make(chan struct{})
	kubeClient := kubefake.NewSimpleClientset()
	kubeClient.PrependReactor("get", "namespaces", func(action k8stesting.Action) (bool, runtime.Object, error) {
		close(nsGetEntered)
		<-nsGetRelease
		return true, testNS("excluded-ns", map[string]string{"kueue.x-k8s.io/exclude": "true"}), nil
	})
	lqWatcher := watch.NewFake()
	kueueClient := kueuefake.NewSimpleClientset()
	kueueClient.PrependWatchReactor("localqueues", k8stesting.DefaultWatchReactor(lqWatcher, nil))

	s := newTestScraper(t, Config{}, kubeClient, kueueClient, nil)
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

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ready := make(chan struct{})
	var lqBinding kueueInfraBinding
	for _, b := range s.kueueInfraBindings() {
		if b.kind == "LocalQueue" {
			lqBinding = b
			break
		}
	}
	watchDone := make(chan struct{})
	go func() {
		defer close(watchDone)
		lqBinding.watch(ctx, "1", func() { close(ready) })
	}()
	<-ready

	// Send watch.Deleted for an out-of-scope LocalQueue whose lazy Namespace Get is stalled.
	lqWatcher.Delete(testLQ("excluded-ns", "excluded-lq", "cq-main", func(l *kueuev1beta2.LocalQueue) { l.ResourceVersion = "10" }))
	select {
	case <-nsGetEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("expected lazy Namespaces().Get to start for uncached excluded-ns")
	}

	// While Namespaces().Get is stalled, another infra write (Node) MUST NOT be head-of-line blocked.
	nodeDone := make(chan struct{})
	go func() {
		defer close(nodeDone)
		s.handleNodeWatchEventAt(watch.Added, testNode("n1", withNodeRV("2")), time.Now().UTC())
	}()
	select {
	case <-nodeDone:
	case <-time.After(1 * time.Second):
		close(nsGetRelease)
		t.Fatal("Node infra write was head-of-line blocked by out-of-scope LocalQueue delete")
	}
	close(nsGetRelease)
	cancel()
	<-watchDone

	s.mu.Lock()
	_, polluted := s.deletedInfra["LocalQueue"]["excluded-ns/excluded-lq"]
	s.mu.Unlock()
	if polluted {
		t.Errorf("out-of-scope LocalQueue delete polluted deletedInfra tombstones")
	}
	rawInfra := string(mustReadFile(t, s.cfg.InfraFile))
	if strings.Contains(rawInfra, "excluded-lq") {
		t.Errorf("out-of-scope LocalQueue leaked into infra.json: %s", rawInfra)
	}
}

func TestNamespaceWatchMidRunCreateRelabelDeleteAndUnlatch(t *testing.T) {
	t0 := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	sel, err := metav1.LabelSelectorAsSelector(&metav1.LabelSelector{MatchLabels: map[string]string{"kueue": "enabled"}})
	if err != nil {
		t.Fatalf("selector: %v", err)
	}
	salt := bytes.Repeat([]byte{0x55}, 32)
	s := newTestScraper(t, Config{HashNames: true, FullAnonymization: true, HashSalt: salt}, nil, nil, nil)
	s.mu.Lock()
	s.managedJobsNamespaceSelector = sel
	s.mu.Unlock()

	// 1. Mid-run out-of-scope Namespace is created -> not emitted, but protected name registered.
	ns1 := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "tenant-dyn", ResourceVersion: "1", Labels: map[string]string{"kueue": "disabled"}}}
	s.handleNamespaceWatchEventAt(watch.Added, ns1, t0)
	if !isProtectedValue(s.hasher, "tenant-dyn") {
		t.Fatalf("expected out-of-scope watched Namespace registered in protectedValueSet")
	}
	if s.namespaceInScope("tenant-dyn") {
		t.Fatalf("expected tenant-dyn out of scope before relabel")
	}

	// 2. Relabeled into scope -> immediately emitted to infra.json and latched in scope.
	ns1In := ns1.DeepCopy()
	ns1In.ResourceVersion = "2"
	ns1In.Labels["kueue"] = "enabled"
	s.handleNamespaceWatchEventAt(watch.Modified, ns1In, t0.Add(5*time.Second))
	if !s.namespaceInScope("tenant-dyn") {
		t.Fatalf("expected tenant-dyn in scope immediately after watch Modified")
	}

	// 3. Deleted with no tracked workloads/pods -> emits Deleted and unlatches inScopeNamespaces.
	ns1Del := ns1In.DeepCopy()
	ns1Del.ResourceVersion = "3"
	s.handleNamespaceWatchEventAt(watch.Deleted, ns1Del, t0.Add(10*time.Second))
	s.mu.Lock()
	stillLatched := s.inScopeNamespaces["tenant-dyn"]
	s.mu.Unlock()
	if stillLatched {
		t.Fatalf("expected deleted Namespace with no tracked objects to be unlatched from inScopeNamespaces")
	}

	// 4. Recreated without matching label -> MUST remain out of scope (no stale latch).
	ns1Recreated := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "tenant-dyn", ResourceVersion: "4", Labels: map[string]string{"kueue": "disabled"}}}
	s.handleNamespaceWatchEventAt(watch.Added, ns1Recreated, t0.Add(15*time.Second))
	if s.namespaceInScope("tenant-dyn") {
		t.Fatalf("expected recreated Namespace without matching labels to remain out of scope")
	}

	evs := readInfraMaps(t, s)
	if len(evs) != 2 || evs[0]["eventType"] != string(EventNew) || evs[1]["eventType"] != string(EventDeleted) {
		t.Fatalf("expected exactly [New, Deleted] for tenant-dyn lifecycle, got %d:\n%s", len(evs), dumpEvents(t, evs))
	}
}

func TestNamespacePromotionFlushesUnmanagedAggregateImmediatelyAndSkipsPhantomDelete(t *testing.T) {
	t0 := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	t1 := t0.Add(10 * time.Second)
	sel, err := metav1.LabelSelectorAsSelector(&metav1.LabelSelector{MatchLabels: map[string]string{"env": "prod"}})
	if err != nil {
		t.Fatalf("selector: %v", err)
	}

	mkPod := func(name, uid string) *corev1.Pod {
		return testPod("team-enter", name, withPodUID(uid), withPodRV("1"), withPodCreated(t0), withPodRunning("n1"), withPodReqs("cpu", "4"))
	}

	// Subtest 1: Modified after namespace enters scope immediately flushes aggregate BEFORE Pod New (no flushUnmanagedNodeUsage call).
	s := newTestScraper(t, Config{}, nil, nil, nil)
	s.mu.Lock()
	s.managedJobsNamespaceSelector = sel
	s.namespaceLabels["team-enter"] = map[string]string{"kubernetes.io/metadata.name": "team-enter", "env": "staging"}
	s.mu.Unlock()

	p1 := mkPod("p1", "uid-p1")
	s.scrapeScheduledAndRunningPodsWithSnapshot(context.Background(), t0, t0, 1, []corev1.Pod{*p1})

	s.mu.Lock()
	s.namespaceLabels["team-enter"] = map[string]string{"kubernetes.io/metadata.name": "team-enter", "env": "prod"}
	s.mu.Unlock()
	p1Mod := p1.DeepCopy()
	p1Mod.ResourceVersion = "2"
	s.handlePodWatchEventAt(watch.Modified, p1Mod, t1, false)

	evs := readInfraMaps(t, s)
	if len(evs) != 3 {
		t.Fatalf("expected 3 events [agg New, agg Deleted, p1 New] without manual flush, got %d:\n%s", len(evs), dumpEvents(t, evs))
	}
	if evs[1]["eventType"] != string(EventDeleted) || evs[1]["payload"].(map[string]any)["name"] != "unmanaged-pods-n1" {
		t.Fatalf("expected aggregate Deleted immediately before promoted Pod New, got evs[1]:\n%s", dumpEvents(t, evs[1]))
	}
	if evs[2]["eventType"] != string(EventNew) || evs[2]["payload"].(map[string]any)["name"] != "p1" {
		t.Fatalf("expected promoted Pod New after aggregate Deleted, got evs[2]:\n%s", dumpEvents(t, evs[2]))
	}

	// Subtest 2: Force-deleting a previously-unmanaged Pod right after namespace enters scope emits ONLY aggregate Deleted, no phantom p2 New/Deleted.
	s2 := newTestScraper(t, Config{}, nil, nil, nil)
	s2.mu.Lock()
	s2.managedJobsNamespaceSelector = sel
	s2.namespaceLabels["team-enter"] = map[string]string{"kubernetes.io/metadata.name": "team-enter", "env": "staging"}
	s2.mu.Unlock()

	p2 := mkPod("p2", "uid-p2")
	s2.scrapeScheduledAndRunningPodsWithSnapshot(context.Background(), t0, t0, 1, []corev1.Pod{*p2})
	s2.mu.Lock()
	s2.namespaceLabels["team-enter"] = map[string]string{"kubernetes.io/metadata.name": "team-enter", "env": "prod"}
	s2.mu.Unlock()
	s2.handlePodWatchEventAt(watch.Deleted, p2, t1, false)

	evs2 := readInfraMaps(t, s2)
	if len(evs2) != 2 {
		t.Fatalf("expected 2 events [agg New, agg Deleted] with zero phantom p2 New/Deleted, got %d:\n%s", len(evs2), dumpEvents(t, evs2))
	}
	if evs2[1]["eventType"] != string(EventDeleted) || evs2[1]["payload"].(map[string]any)["name"] != "unmanaged-pods-n1" {
		t.Fatalf("expected aggregate Deleted, got:\n%s", dumpEvents(t, evs2[1]))
	}
}

func TestScrapePeriodicOnlyRescrapesNamespacesWhenScopeSelectorChanges(t *testing.T) {
	t0 := time.Date(2026, 12, 11, 6, 0, 0, 0, time.UTC)

	t.Run("broadening selector via ConfigMap update and reverting via deletion emits newly-in-scope Namespaces with active watch", func(t *testing.T) {
		cm := testKueueConfigMap("apiVersion: config.kueue.x-k8s.io/v1beta2\nkind: Configuration\nmanagedJobsNamespaceSelector:\n  matchLabels:\n    env: prod\n")
		kubeClient := kubefake.NewSimpleClientset(
			cm,
			&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-prod", ResourceVersion: "1", Labels: map[string]string{"env": "prod"}}},
			&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-staging", ResourceVersion: "2", Labels: map[string]string{"env": "staging"}}},
			&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-other", ResourceVersion: "3", Labels: map[string]string{"env": "other"}}},
		)
		s := newTestScraper(t, Config{
			KueueNamespace:     DefaultKueueNamespace,
			KueueConfigMapName: DefaultKueueConfigMapName,
		}, kubeClient, kueuefake.NewSimpleClientset(), nil)

		ctx := context.Background()
		scrapeOnceAtForTest(ctx, s, t0)
		s.setWatchActive("Namespace", true)

		seenNamespaces := func() map[string]bool {
			out := map[string]bool{}
			for _, ev := range readInfraEvents(t, s) {
				if ev.Payload == nil {
					continue
				}
				if m, ok := ev.Payload.(map[string]any); ok && m["kind"] == "Namespace" {
					meta, _ := m["metadata"].(map[string]any)
					if name, _ := meta["name"].(string); name != "" {
						out[name] = true
					}
				}
			}
			return out
		}
		initial := seenNamespaces()
		if !initial["ns-prod"] || initial["ns-staging"] || initial["ns-other"] {
			t.Fatalf("unexpected initial Namespaces: %v", initial)
		}

		// 1. Broaden managedJobsNamespaceSelector to include env in [prod, staging].
		cmUpdated := cm.DeepCopy()
		cmUpdated.Data["controller_manager_config.yaml"] = "apiVersion: config.kueue.x-k8s.io/v1beta2\nkind: Configuration\nmanagedJobsNamespaceSelector:\n  matchExpressions:\n    - key: env\n      operator: In\n      values: [prod, staging]\n"
		if _, err := kubeClient.CoreV1().ConfigMaps(DefaultKueueNamespace).Update(ctx, cmUpdated, metav1.UpdateOptions{}); err != nil {
			t.Fatalf("update ConfigMap: %v", err)
		}
		s.scrapePeriodicOnly(ctx, t0.Add(10*time.Second))

		afterBroaden := seenNamespaces()
		if !afterBroaden["ns-staging"] {
			t.Fatalf("expected newly-in-scope ns-staging emitted after selector broadened, got %v", afterBroaden)
		}
		if afterBroaden["ns-other"] {
			t.Fatalf("expected out-of-scope ns-other not emitted yet, got %v", afterBroaden)
		}

		// 2. Delete ConfigMap so scope reverts to Kueue default (including ns-other).
		if err := kubeClient.CoreV1().ConfigMaps(DefaultKueueNamespace).Delete(ctx, DefaultKueueConfigMapName, metav1.DeleteOptions{}); err != nil {
			t.Fatalf("delete ConfigMap: %v", err)
		}
		s.scrapePeriodicOnly(ctx, t0.Add(20*time.Second))

		afterDelete := seenNamespaces()
		if !afterDelete["ns-other"] {
			t.Fatalf("expected ns-other emitted after ConfigMap deletion reverted scope selector to default, got %v", afterDelete)
		}
	})

	t.Run("unchanged selector with active Namespace watch does not trigger extra Namespace list", func(t *testing.T) {
		cm := testKueueConfigMap("apiVersion: config.kueue.x-k8s.io/v1beta2\nkind: Configuration\nmanagedJobsNamespaceSelector:\n  matchLabels:\n    env: prod\n")
		kubeClient := kubefake.NewSimpleClientset(
			cm,
			&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-prod", ResourceVersion: "1", Labels: map[string]string{"env": "prod"}}},
		)
		s := newTestScraper(t, Config{
			KueueNamespace:     DefaultKueueNamespace,
			KueueConfigMapName: DefaultKueueConfigMapName,
		}, kubeClient, kueuefake.NewSimpleClientset(), nil)

		ctx := context.Background()
		scrapeOnceAtForTest(ctx, s, t0)
		s.setWatchActive("Namespace", true)

		var nsListCalls atomic.Int32
		kubeClient.PrependReactor("list", "namespaces", func(action k8stesting.Action) (bool, runtime.Object, error) {
			nsListCalls.Add(1)
			return false, nil, nil
		})

		s.scrapePeriodicOnly(ctx, t0.Add(10*time.Second))
		if got := nsListCalls.Load(); got != 0 {
			t.Fatalf("expected 0 Namespace list calls when selector is unchanged and watch is active, got %d", got)
		}
	})
}
