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

package k8sclient

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	k8sschema "k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"
)

func TestClusterWatchCacheInformersReceiveLiveEvents(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	cs := fake.NewSimpleClientset(
		&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "kwok-node-0"}},
		&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "pod-0", Namespace: "workloads"}, Status: corev1.PodStatus{Phase: corev1.PodRunning}},
	)
	scheme := runtime.NewScheme()
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[k8sschema.GroupVersionResource]string{
		WorkloadV1Beta2GVR:     "WorkloadList",
		ClusterQueueV1Beta2GVR: "ClusterQueueList",
		JobSetV1Alpha2GVR:      "JobSetList",
	},
		&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "ClusterQueue",
			"metadata": map[string]any{"name": "cq-main"},
		}},
		&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "Workload",
			"metadata": map[string]any{"name": "wl-1", "namespace": "workloads"},
		}},
	)

	wc := NewClusterWatchCacheFromClients(cs, dyn, true)
	if err := wc.Start(ctx, 5*time.Second); err != nil {
		t.Fatalf("ClusterWatchCache.Start: %v", err)
	}
	defer wc.Stop()

	if !wc.HasSynced() || !wc.IsHealthy() || !wc.WatchesJobSets() {
		t.Fatalf("expected HasSynced() && IsHealthy() && WatchesJobSets() == true")
	}
	if pods, err := wc.ListPods("workloads"); err != nil || len(pods) != 1 || pods[0].Name != "pod-0" {
		t.Fatalf("ListPods = (%+v, %v)", pods, err)
	}
	cqs, err := wc.ListClusterQueues()
	if err != nil || len(cqs) != 1 {
		t.Fatalf("ListClusterQueues = (%+v, %v)", cqs, err)
	}
	// Verify DeepCopy isolation: mutating returned map must not corrupt informer store.
	cqs[0]["mutated"] = "bad"
	cqs2, err := wc.ListClusterQueues()
	if err != nil || len(cqs2) != 1 {
		t.Fatalf("second ListClusterQueues = (%+v, %v)", cqs2, err)
	}
	if _, leaked := cqs2[0]["mutated"]; leaked {
		t.Fatalf("informer store corrupted by caller mutation")
	}
	if wls, err := wc.ListWorkloads("workloads"); err != nil || len(wls) != 1 {
		t.Fatalf("ListWorkloads = (%+v, %v)", wls, err)
	}

	// Mutate live state via client-go and confirm informer receives events without extra LIST calls.
	_, err = cs.CoreV1().Pods("workloads").Create(ctx, &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "pod-1", Namespace: "workloads"},
		Status:     corev1.PodStatus{Phase: corev1.PodSucceeded},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("create pod-1: %v", err)
	}
	_, err = dyn.Resource(WorkloadV1Beta2GVR).Namespace("workloads").Create(ctx, &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "Workload",
		"metadata": map[string]any{"name": "wl-2", "namespace": "workloads"},
	}}, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("create wl-2: %v", err)
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		pods, _ := wc.ListPods("workloads")
		wls, _ := wc.ListWorkloads("workloads")
		if len(pods) == 2 && len(wls) == 2 && wc.IsHealthy() {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	pods, err := wc.ListPods("workloads")
	wls, err2 := wc.ListWorkloads("workloads")
	if err != nil || err2 != nil || len(pods) != 2 || len(wls) != 2 {
		t.Fatalf("informer cache did not observe created pod/workload: pods=%d (%v) wls=%d (%v)", len(pods), err, len(wls), err2)
	}

	// Verify MarkUnhealthy closes active watches, blocks List* while watches cannot re-open,
	// and recovers automatically once watches can re-open (never stalling until 5-10m timeout).
	var blockPodWatch atomic.Bool
	blockPodWatch.Store(true)
	cs.PrependWatchReactor("pods", func(_ k8stesting.Action) (bool, watch.Interface, error) {
		if blockPodWatch.Load() {
			return true, nil, errors.New("simulated watch reconnect outage")
		}
		return false, nil, nil
	})
	wc.MarkUnhealthy()
	if wc.IsHealthy() {
		t.Fatalf("expected IsHealthy() == false after MarkUnhealthy()")
	}
	if _, err := wc.ListPods("workloads"); err == nil {
		t.Fatalf("expected ListPods to fail when watch cache is unhealthy")
	}
	if _, err := wc.ListWorkloads("workloads"); err == nil {
		t.Fatalf("expected ListWorkloads to fail when watch cache is unhealthy")
	}
	blockPodWatch.Store(false)
	recDeadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(recDeadline) {
		if wc.IsHealthy() {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !wc.IsHealthy() {
		t.Fatalf("expected MarkUnhealthy() to force watch reopen and recover IsHealthy() == true")
	}

	// Double Start() must return an error instead of launching duplicate informer goroutines.
	if err := wc.Start(ctx, time.Second); err == nil {
		t.Fatalf("expected second Start() call to return an error")
	}
}

func TestClusterWatchCacheSplitBrainAndQuietRecovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// 1. Split-brain isolation: if Workloads watch fails, Pod events must NOT clear IsHealthy().
	cs := fake.NewSimpleClientset()
	scheme := runtime.NewScheme()
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[k8sschema.GroupVersionResource]string{
		WorkloadV1Beta2GVR:     "WorkloadList",
		ClusterQueueV1Beta2GVR: "ClusterQueueList",
	})
	var failWLWatch atomic.Bool
	failWLWatch.Store(true)
	dyn.PrependWatchReactor("workloads", func(_ k8stesting.Action) (bool, watch.Interface, error) {
		if failWLWatch.Load() {
			return true, nil, errors.New("simulated workload watch outage")
		}
		return false, nil, nil
	})

	wc := NewClusterWatchCacheFromClients(cs, dyn, false)
	if err := wc.Start(ctx, 5*time.Second); err != nil {
		t.Fatalf("ClusterWatchCache.Start: %v", err)
	}
	defer wc.Stop()

	if wc.IsHealthy() {
		t.Fatalf("expected IsHealthy() == false when workloads watch failed on startup")
	}
	if wc.WatchesJobSets() {
		t.Fatalf("expected WatchesJobSets() == false when watchJobSets=false")
	}

	// Create an unrelated Pod event — must NOT flip IsHealthy() to true while workloads watch is broken.
	if _, err := cs.CoreV1().Pods("default").Create(ctx, &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "unrelated-pod", Namespace: "default"},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(150 * time.Millisecond)
	if wc.IsHealthy() {
		t.Fatalf("split-brain bug: unrelated Pod event marked unhealthy workloads watch cache healthy")
	}

	// 2. Quiet/empty cluster recovery: once workloads watch succeeds with 0 workloads in cluster,
	// Reflector relist+watch restores IsHealthy() == true without any object mutations.
	failWLWatch.Store(false)
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if wc.IsHealthy() {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("expected quiet/empty cluster workloads watch to recover IsHealthy() == true after Reflector reconnect")
}

type fakeIdleClosingTransport struct {
	closed atomic.Int32
}

func (f *fakeIdleClosingTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, errors.New("simulated dial error")
}

func (f *fakeIdleClosingTransport) CloseIdleConnections() {
	f.closed.Add(1)
}

type fakeRoundTripperWrapper struct {
	rt http.RoundTripper
}

func (w *fakeRoundTripperWrapper) RoundTrip(req *http.Request) (*http.Response, error) {
	return w.rt.RoundTrip(req)
}

func (w *fakeRoundTripperWrapper) WrappedRoundTripper() http.RoundTripper {
	return w.rt
}

func TestChamberClientCloseIdleConnectionsUnwrapsWrappersAndStopsAPIRequestReconnect(t *testing.T) {
	baseRaw := &fakeIdleClosingTransport{}
	baseWrapped := &fakeIdleClosingTransport{}
	var reconnectCalls atomic.Int32

	cc, err := NewChamberClientFromConfig(&rest.Config{
		Host: "https://127.0.0.1:16499",
		WrapTransport: func(_ http.RoundTripper) http.RoundTripper {
			// Mimic client-go v0.37 trackedTransport + userAgentRoundTripper wrappers that
			// implement utilnet.RoundTripperWrapper without exposing CloseIdleConnections().
			return &fakeRoundTripperWrapper{rt: &fakeRoundTripperWrapper{rt: baseWrapped}}
		},
	}, func(context.Context) error {
		reconnectCalls.Add(1)
		return nil
	})
	if err != nil {
		t.Fatalf("NewChamberClientFromConfig: %v", err)
	}
	cc.httpClient.Transport = &fakeRoundTripperWrapper{rt: &fakeRoundTripperWrapper{rt: baseRaw}}
	cc.retryBaseDelay = time.Millisecond
	cc.reconnectBackoffDelay = time.Millisecond

	cc.CloseIdleConnections()
	if got := baseRaw.closed.Load(); got == 0 {
		t.Errorf("CloseIdleConnections did not unwrap raw httpClient RoundTripperWrapper (calls=%d)", got)
	}
	if got := baseWrapped.closed.Load(); got == 0 {
		t.Errorf("CloseIdleConnections did not unwrap client-go wrapped RoundTripperWrapper (calls=%d)", got)
	}

	// After Close(), APIRequest must NOT invoke reconnectFn even when AllowReconnect=true.
	cc.Close()
	if !cc.IsClosed() {
		t.Fatalf("expected IsClosed() == true after Close()")
	}
	_, _, _ = cc.APIRequest(context.Background(), http.MethodGet, "/readyz", nil, "", RequestOptions{
		MaxAttempts:    2,
		Timeout:        50 * time.Millisecond,
		AllowReconnect: true,
	})
	if got := reconnectCalls.Load(); got != 0 {
		t.Errorf("APIRequest invoked reconnectFn %d time(s) after Close(), want 0", got)
	}
}

func TestHealthTrackingWatchWatchListBookmarkAndCleanEOF(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// 1. WatchList mode (SendInitialEvents=true): stays unhealthy until k8s.io/initial-events-end=true
	// bookmark arrives, and drops back to unhealthy immediately on clean EOF (PF drop).
	ti := &trackedInformer{name: "pods", watchAttemptedCh: make(chan struct{})}
	stopped := atomic.Bool{}
	markHealthy := func(target *trackedInformer, gen uint64) {
		if !stopped.Load() && target.watchGen.Load() == gen {
			target.healthy.Store(true)
		}
	}

	// Attempt 1: WatchList opens, sends ADDED, then closes with clean EOF BEFORE bookmark.
	fake1 := watch.NewFake()
	gen1 := ti.watchGen.Add(1)
	hw1 := newHealthTrackingWatch(fake1, ti, gen1, true, markHealthy)
	if ti.healthy.Load() {
		t.Fatalf("WatchList mode must NOT mark healthy before initial-events-end bookmark")
	}
	fake1.Add(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p1"}})
	select {
	case ev := <-hw1.ResultChan():
		if ev.Type != watch.Added {
			t.Fatalf("expected Added event, got %v", ev.Type)
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for Added event")
	}
	if ti.healthy.Load() {
		t.Fatalf("WatchList mode must remain unhealthy after ADDED before bookmark")
	}
	fake1.Stop() // clean EOF before bookmark
	select {
	case _, ok := <-hw1.ResultChan():
		if ok {
			t.Fatalf("expected closed ResultChan on clean EOF")
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for clean EOF close")
	}
	if ti.healthy.Load() {
		t.Fatalf("WatchList mode must stay unhealthy after pre-bookmark EOF")
	}

	// Attempt 2: WatchList receives initial-events-end bookmark -> stays unhealthy until
	// handleWatch calls ResultChan() post-store.Replace -> healthy=true -> clean EOF -> healthy=false!
	fake2 := watch.NewFake()
	gen2 := ti.watchGen.Add(1)
	hw2 := newHealthTrackingWatch(fake2, ti, gen2, true, markHealthy)
	fake2.Action(watch.Bookmark, &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			ResourceVersion: "42",
			Annotations:     map[string]string{metav1.InitialEventsAnnotationKey: "true"},
		},
	})
	select {
	case ev := <-hw2.ResultChan():
		if ev.Type != watch.Bookmark {
			t.Fatalf("expected Bookmark event, got %v", ev.Type)
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for Bookmark event")
	}
	if ti.healthy.Load() {
		t.Fatalf("WatchList mode must NOT mark healthy before Reflector.handleWatch resumes ResultChan() after store.Replace")
	}
	// Simulate Reflector.handleWatch calling ResultChan() after store.Replace completes.
	_ = hw2.ResultChan()
	deadlineHealthy := time.Now().Add(time.Second)
	for !ti.healthy.Load() && time.Now().Before(deadlineHealthy) {
		time.Sleep(5 * time.Millisecond)
	}
	if !ti.healthy.Load() {
		t.Fatalf("expected healthy=true once handleWatch called ResultChan() post-bookmark")
	}
	// Simulate clean port-forward drop (channel closes without watch.Error / WatchErrorHandler).
	fake2.Stop()
	select {
	case _, ok := <-hw2.ResultChan():
		if ok {
			t.Fatalf("expected closed ResultChan after port-forward EOF")
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for ResultChan close on EOF")
	}
	if ti.healthy.Load() {
		t.Fatalf("expected healthy=false immediately upon clean EOF / port-forward drop")
	}

	// Attempt 3: WatchList receives watch.Error -> healthy=false immediately.
	fake3 := watch.NewFake()
	gen3 := ti.watchGen.Add(1)
	hw3 := newHealthTrackingWatch(fake3, ti, gen3, false, markHealthy)
	markHealthy(ti, gen3)
	if !ti.healthy.Load() {
		t.Fatalf("expected healthy=true in classic watch mode")
	}
	fake3.Error(&metav1.Status{Status: "Failure", Message: "expired"})
	select {
	case ev := <-hw3.ResultChan():
		if ev.Type != watch.Error {
			t.Fatalf("expected Error event, got %v", ev.Type)
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for Error event")
	}
	if ti.healthy.Load() {
		t.Fatalf("expected healthy=false immediately upon watch.Error event")
	}
	hw3.Stop()

	// 2. Concurrent Stop() during Start() never leaves HasSynced()==true or IsHealthy()==true.
	cs := fake.NewSimpleClientset()
	scheme := runtime.NewScheme()
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[k8sschema.GroupVersionResource]string{
		WorkloadV1Beta2GVR:     "WorkloadList",
		ClusterQueueV1Beta2GVR: "ClusterQueueList",
	})
	wc := NewClusterWatchCacheFromClients(cs, dyn, false)
	wc.Stop()
	if err := wc.Start(ctx, time.Second); err == nil {
		t.Fatalf("expected Start after Stop to fail")
	}
	if wc.HasSynced() || wc.IsHealthy() {
		t.Fatalf("stopped ClusterWatchCache must never report HasSynced=%v or IsHealthy=%v", wc.HasSynced(), wc.IsHealthy())
	}
}

func TestChamberClientTriggerReconnectRespectsCloseWhileWaitingOnLock(t *testing.T) {
	inReconnect := make(chan struct{})
	releaseFirst := make(chan struct{})
	var calls atomic.Int32

	cc, err := NewChamberClientFromConfig(&rest.Config{
		Host: "https://127.0.0.1:16498",
	}, func(context.Context) error {
		n := calls.Add(1)
		if n == 1 {
			close(inReconnect)
			<-releaseFirst
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	done1 := make(chan error, 1)
	go func() {
		done1 <- cc.triggerReconnect(context.Background())
	}()
	<-inReconnect

	// Second goroutine passes the fast-path !c.closed.Load() check and blocks on reconnectMu.
	done2 := make(chan error, 1)
	go func() {
		done2 <- cc.triggerReconnect(context.Background())
	}()
	time.Sleep(30 * time.Millisecond)

	// Close while goroutine 2 is waiting on reconnectMu, then release goroutine 1.
	cc.Close()
	close(releaseFirst)

	<-done1
	<-done2
	if got := calls.Load(); got != 1 {
		t.Fatalf("triggerReconnect invoked reconnectFn %d times after Close() while waiting on lock, want 1", got)
	}

	// Singleflight dedup: 4 concurrent callers on an open client run reconnectFn exactly once.
	inSF := make(chan struct{})
	releaseSF := make(chan struct{})
	var sfCalls atomic.Int32
	cc2, err := NewChamberClientFromConfig(&rest.Config{
		Host: "https://127.0.0.1:16497",
	}, func(context.Context) error {
		if sfCalls.Add(1) == 1 {
			close(inSF)
			<-releaseSF
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer cc2.Close()

	sfDone := make(chan error, 4)
	go func() { sfDone <- cc2.triggerReconnect(context.Background()) }()
	<-inSF
	for range 3 {
		go func() { sfDone <- cc2.triggerReconnect(context.Background()) }()
	}
	time.Sleep(30 * time.Millisecond)
	close(releaseSF)
	for range 4 {
		if err := <-sfDone; err != nil {
			t.Fatalf("unexpected singleflight error: %v", err)
		}
	}
	if got := sfCalls.Load(); got != 1 {
		t.Fatalf("singleflight triggerReconnect invoked reconnectFn %d times for 4 concurrent callers, want 1", got)
	}
}
