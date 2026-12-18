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
	"sync"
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
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	kueuefake "sigs.k8s.io/kueue/client-go/clientset/versioned/fake"
)

func TestClusterWatchCacheInformersReceiveLiveEvents(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	cs := fake.NewSimpleClientset(
		&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "kwok-node-0"}},
		&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "pod-0", Namespace: "workloads"}, Status: corev1.PodStatus{Phase: corev1.PodRunning}},
	)
	kueueCS := kueuefake.NewSimpleClientset(
		&kueuev1beta2.ClusterQueue{ObjectMeta: metav1.ObjectMeta{Name: "cq-main", Labels: map[string]string{"keep": "yes"}}},
		&kueuev1beta2.Workload{ObjectMeta: metav1.ObjectMeta{Name: "wl-1", Namespace: "workloads", Labels: map[string]string{"keep": "yes"}}},
	)
	scheme := runtime.NewScheme()
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[k8sschema.GroupVersionResource]string{
		JobSetV1Alpha2GVR: "JobSetList",
	},
		&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "jobset.x-k8s.io/v1alpha2", "kind": "JobSet",
			"metadata": map[string]any{"name": "js-1", "namespace": "workloads"},
		}},
	)

	if _, err := NewClusterWatchCache(&ChamberClient{clientset: cs, dynamic: dyn}, false); err == nil {
		t.Fatal("expected NewClusterWatchCache error when Kueue() is nil")
	}

	wc := NewClusterWatchCacheFromClients(cs, kueueCS, dyn, true)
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
	if err != nil || len(cqs) != 1 || cqs[0].Name != "cq-main" {
		t.Fatalf("ListClusterQueues = (%+v, %v)", cqs, err)
	}
	// Verify DeepCopy isolation: mutating returned objects must not corrupt informer stores.
	cqs[0].Labels["mutated"] = "bad"
	cqs2, err := wc.ListClusterQueues()
	if err != nil || len(cqs2) != 1 {
		t.Fatalf("second ListClusterQueues = (%+v, %v)", cqs2, err)
	}
	if _, leaked := cqs2[0].Labels["mutated"]; leaked {
		t.Fatalf("ClusterQueue informer store corrupted by caller mutation")
	}
	wls, err := wc.ListWorkloads("workloads")
	if err != nil || len(wls) != 1 || wls[0].Name != "wl-1" {
		t.Fatalf("ListWorkloads = (%+v, %v)", wls, err)
	}
	wls[0].Labels["mutated"] = "bad"
	wls2, err := wc.ListWorkloads("workloads")
	if err != nil || len(wls2) != 1 {
		t.Fatalf("second ListWorkloads = (%+v, %v)", wls2, err)
	}
	if _, leaked := wls2[0].Labels["mutated"]; leaked {
		t.Fatalf("Workload informer store corrupted by caller mutation")
	}
	jss, err := wc.ListJobSets("workloads")
	if err != nil || len(jss) != 1 || jss[0].GetName() != "js-1" {
		t.Fatalf("ListJobSets = (%+v, %v)", jss, err)
	}
	jss[0].Object["mutated"] = "bad"
	jss2, err := wc.ListJobSets("workloads")
	if err != nil || len(jss2) != 1 {
		t.Fatalf("second ListJobSets = (%+v, %v)", jss2, err)
	}
	if _, leaked := jss2[0].Object["mutated"]; leaked {
		t.Fatalf("JobSet informer store corrupted by caller mutation")
	}

	// Mutate live state via client-go and confirm informer receives events without extra LIST calls.
	_, err = cs.CoreV1().Pods("workloads").Create(ctx, &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "pod-1", Namespace: "workloads"},
		Status:     corev1.PodStatus{Phase: corev1.PodSucceeded},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("create pod-1: %v", err)
	}
	_, err = kueueCS.KueueV1beta2().Workloads("workloads").Create(ctx, &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{Name: "wl-2", Namespace: "workloads"},
	}, metav1.CreateOptions{})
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
	kueueCS := kueuefake.NewSimpleClientset()
	dyn := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme())
	var failWLWatch atomic.Bool
	failWLWatch.Store(true)
	kueueCS.PrependWatchReactor("workloads", func(_ k8stesting.Action) (bool, watch.Interface, error) {
		if failWLWatch.Load() {
			return true, nil, errors.New("simulated workload watch outage")
		}
		return false, nil, nil
	})

	wc := NewClusterWatchCacheFromClients(cs, kueueCS, dyn, false)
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

func TestChamberClientCloseIdleConnectionsUnwrapsWrappersAndStopsReconnect(t *testing.T) {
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
	cc.retryBaseDelay = time.Millisecond
	cc.reconnectBackoffDelay = time.Millisecond

	cc.CloseIdleConnections()
	if got := baseWrapped.closed.Load(); got == 0 {
		t.Errorf("CloseIdleConnections did not unwrap client-go wrapped RoundTripperWrapper (calls=%d)", got)
	}

	// After Close(), client-go requests must NOT invoke reconnectFn.
	cc.Close()
	if !cc.IsClosed() {
		t.Fatalf("expected IsClosed() == true after Close()")
	}
	reqCtx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, _ = cc.Clientset().CoreV1().Nodes().List(reqCtx, metav1.ListOptions{})
	if got := reconnectCalls.Load(); got != 0 {
		t.Errorf("client-go request invoked reconnectFn %d time(s) after Close(), want 0", got)
	}
}

func TestHealthTrackingWatchCleanEOFErrorAndRaceImmunity(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// 1. classicListWatch opts out of WatchList streaming so Reflector always finishes
	// List -> store.Replace() before opening Watch (preventing SendInitialEvents=true races).
	lw := &classicListWatch{}
	if !lw.IsWatchListSemanticsUnSupported() {
		t.Fatalf("expected classicListWatch.IsWatchListSemanticsUnSupported() == true")
	}

	// 2. Clean EOF (port-forward drop) and watch.Error clear healthy immediately.
	ti := &trackedInformer{name: "pods", watchAttemptedCh: make(chan struct{})}
	onTerminated := func(target *trackedInformer, hw *healthTrackingWatch, gen uint64) {
		if target.watchGen.Load() == gen && target.activeWatch == hw {
			target.healthy.Store(false)
			target.activeWatch = nil
		}
	}

	fake1 := watch.NewFake()
	gen1 := ti.watchGen.Add(1)
	hw1 := newHealthTrackingWatch(fake1, ti, gen1, onTerminated)
	ti.activeWatch = hw1
	ti.healthy.Store(true)
	hw1.start()

	fake1.Add(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p1"}})
	select {
	case ev := <-hw1.ResultChan():
		if ev.Type != watch.Added {
			t.Fatalf("expected Added event, got %v", ev.Type)
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for Added event")
	}
	if !ti.healthy.Load() {
		t.Fatalf("expected healthy=true while classic watch stream is active")
	}
	// Simulate clean port-forward EOF (channel closes without watch.Error / WatchErrorHandler).
	fake1.Stop()
	select {
	case _, ok := <-hw1.ResultChan():
		if ok {
			t.Fatalf("expected closed ResultChan on clean EOF")
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for clean EOF close")
	}
	if ti.healthy.Load() {
		t.Fatalf("expected healthy=false immediately upon clean EOF / port-forward drop")
	}

	// 3. Pre-closed watch (immediate EOF before ResultChan is ever read) never stays healthy=true.
	fakeClosed := watch.NewFake()
	fakeClosed.Stop()
	gen2 := ti.watchGen.Add(1)
	hw2 := newHealthTrackingWatch(fakeClosed, ti, gen2, onTerminated)
	ti.activeWatch = hw2
	ti.healthy.Store(true)
	hw2.start()
	select {
	case _, ok := <-hw2.ResultChan():
		if ok {
			t.Fatalf("expected closed ResultChan on immediate EOF")
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for immediate EOF close")
	}
	if ti.healthy.Load() {
		t.Fatalf("expected healthy=false after immediate EOF (must never be clobbered back to true)")
	}

	// 4. watch.Error immediately clears healthy=false.
	fake3 := watch.NewFake()
	gen3 := ti.watchGen.Add(1)
	hw3 := newHealthTrackingWatch(fake3, ti, gen3, onTerminated)
	ti.activeWatch = hw3
	ti.healthy.Store(true)
	hw3.start()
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

	// 5. MarkUnhealthy() racing with an in-flight Watch() open bumps watchGen so the stale
	// Watch() cannot overwrite healthy back to true when it returns!
	csRace := fake.NewSimpleClientset(
		&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p-race", Namespace: "default"}},
	)
	kueueRace := kueuefake.NewSimpleClientset()
	dynRace := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme())
	inWatch := make(chan struct{})
	releaseWatch := make(chan struct{})
	var watchCalls atomic.Int32
	csRace.PrependWatchReactor("pods", func(_ k8stesting.Action) (bool, watch.Interface, error) {
		n := watchCalls.Add(1)
		if n == 1 {
			close(inWatch)
			<-releaseWatch
			return true, watch.NewFake(), nil
		}
		return true, nil, errors.New("block subsequent pod watch so stale gen cannot recover")
	})
	wcRace := NewClusterWatchCacheFromClients(csRace, kueueRace, dynRace, false)
	startDone := make(chan error, 1)
	go func() {
		startDone <- wcRace.Start(ctx, 5*time.Second)
	}()
	<-inWatch
	// Call MarkUnhealthy() BEFORE the first Watch() returns.
	wcRace.MarkUnhealthy()
	close(releaseWatch)
	if err := <-startDone; err != nil {
		t.Fatalf("wcRace.Start: %v", err)
	}
	defer wcRace.Stop()
	if wcRace.podInf.healthy.Load() || wcRace.IsHealthy() {
		t.Fatalf("stale Watch() returning after concurrent MarkUnhealthy() wrongly set healthy=true")
	}

	// 6. Concurrent Stop() during Start() never leaves HasSynced()==true or IsHealthy()==true.
	cs := fake.NewSimpleClientset()
	kueueStop := kueuefake.NewSimpleClientset()
	dyn := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme())
	wc := NewClusterWatchCacheFromClients(cs, kueueStop, dyn, false)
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

	// Canceled caller must NOT poison a healthy waiter on reconnectMu.
	inPoison := make(chan struct{})
	var poisonCalls atomic.Int32
	cc3, err := NewChamberClientFromConfig(&rest.Config{
		Host: "https://127.0.0.1:16496",
	}, func(rctx context.Context) error {
		n := poisonCalls.Add(1)
		if n == 1 {
			close(inPoison)
			<-rctx.Done()
			return rctx.Err()
		}
		return rctx.Err()
	})
	if err != nil {
		t.Fatal(err)
	}
	defer cc3.Close()

	// Pre-canceled ctx fast-fails without invoking reconnectFn.
	preCanceled, cancelPre := context.WithCancel(context.Background())
	cancelPre()
	if err := cc3.triggerReconnect(preCanceled); !errors.Is(err, context.Canceled) {
		t.Fatalf("pre-canceled triggerReconnect err = %v, want context.Canceled", err)
	}
	if got := poisonCalls.Load(); got != 0 {
		t.Fatalf("pre-canceled triggerReconnect invoked reconnectFn %d times, want 0", got)
	}

	ctxShort, cancelShort := context.WithCancel(context.Background())
	errShortCh := make(chan error, 1)
	go func() { errShortCh <- cc3.triggerReconnect(ctxShort) }()
	<-inPoison

	errHealthyCh := make(chan error, 1)
	go func() { errHealthyCh <- cc3.triggerReconnect(context.Background()) }()
	time.Sleep(30 * time.Millisecond)
	cancelShort()

	if err := <-errShortCh; !errors.Is(err, context.Canceled) {
		t.Fatalf("short caller err = %v, want context.Canceled", err)
	}
	if err := <-errHealthyCh; err != nil {
		t.Fatalf("healthy waiter was poisoned by canceled caller's error: %v", err)
	}
	if got := poisonCalls.Load(); got != 2 {
		t.Fatalf("expected healthy waiter to retry reconnect after canceled leader (calls=%d, want 2)", got)
	}
}

func TestPass7WatchCacheMarkUnhealthyForcesRelistAndStopCancelsStart(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// 1. After a watch receives >= 1 event, Reflector.handleWatch treats stream close as clean
	// EOF (err == nil) and would normally loop on WatchWithContext without re-listing.
	// MarkUnhealthy() must force a full List (with ResourceVersion=="") -> store.Replace().
	cs := fake.NewSimpleClientset()
	kueueCS := kueuefake.NewSimpleClientset()
	dyn := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme())

	var listCalls atomic.Int32
	cs.PrependReactor("list", "pods", func(_ k8stesting.Action) (bool, runtime.Object, error) {
		if listCalls.Add(1) == 1 {
			return true, &corev1.PodList{
				ListMeta: metav1.ListMeta{ResourceVersion: "10"},
				Items: []corev1.Pod{
					{ObjectMeta: metav1.ObjectMeta{Name: "pod-old", Namespace: "default", ResourceVersion: "10"}},
				},
			}, nil
		}
		// Simulate post-restart state with no watch event delivered for pod-relisted or pod-old removal.
		return true, &corev1.PodList{
			ListMeta: metav1.ListMeta{ResourceVersion: "20"},
			Items: []corev1.Pod{
				{ObjectMeta: metav1.ObjectMeta{Name: "pod-relisted", Namespace: "default", ResourceVersion: "20"}},
			},
		}, nil
	})
	firstPodWatch := watch.NewFake()
	var watchCalls atomic.Int32
	cs.PrependWatchReactor("pods", func(_ k8stesting.Action) (bool, watch.Interface, error) {
		if watchCalls.Add(1) == 1 {
			return true, firstPodWatch, nil
		}
		return true, watch.NewFake(), nil
	})

	wc := NewClusterWatchCacheFromClients(cs, kueueCS, dyn, false)
	if err := wc.Start(ctx, 5*time.Second); err != nil {
		t.Fatalf("ClusterWatchCache.Start: %v", err)
	}
	defer wc.Stop()

	// Deliver 1 event so Reflector.handleWatch treats the subsequent close as clean EOF.
	firstPodWatch.Add(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "pod-live", Namespace: "default", ResourceVersion: "11"}})
	waitDeadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(waitDeadline) {
		if pods, err := wc.ListPods("default"); err == nil && len(pods) == 2 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if pods, err := wc.ListPods("default"); err != nil || len(pods) != 2 {
		t.Fatalf("expected 2 pods before MarkUnhealthy, got (%d, %v)", len(pods), err)
	}

	wc.MarkUnhealthy()
	if wc.IsHealthy() {
		t.Fatalf("expected IsHealthy() == false immediately after MarkUnhealthy()")
	}
	recDeadline := time.Now().Add(6 * time.Second)
	for time.Now().Before(recDeadline) {
		if wc.IsHealthy() && listCalls.Load() >= 2 {
			if pods, err := wc.ListPods("default"); err == nil && len(pods) == 1 && pods[0].Name == "pod-relisted" {
				break
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	if listCalls.Load() < 2 {
		t.Fatalf("MarkUnhealthy() did not force a pod relist after clean EOF (listCalls=%d)", listCalls.Load())
	}
	pods, err := wc.ListPods("default")
	if err != nil || len(pods) != 1 || pods[0].Name != "pod-relisted" {
		t.Fatalf("expected relisted store [pod-relisted], got (%+v, %v)", pods, err)
	}

	// Verify listWithCtx clears ResourceVersion to "" when relistEpoch advances.
	var gotRV atomic.Value
	ti := newTrackedInformer(
		"pods",
		&corev1.Pod{},
		nil, nil, nil,
		func(_ context.Context, opts metav1.ListOptions) (runtime.Object, error) {
			gotRV.Store(opts.ResourceVersion)
			return &corev1.PodList{ListMeta: metav1.ListMeta{ResourceVersion: "1"}}, nil
		},
		func(_ context.Context, _ metav1.ListOptions) (watch.Interface, error) {
			return watch.NewFake(), nil
		},
	)
	ti.relistEpoch.Add(1)
	stopCh := make(chan struct{})
	go ti.informer.Run(stopCh)
	rvDeadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(rvDeadline) {
		if gotRV.Load() != nil {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	close(stopCh)
	if v, ok := gotRV.Load().(string); !ok || v != "" {
		t.Fatalf("expected forced relist ResourceVersion == \"\", got %#v", gotRV.Load())
	}

	// 2. Stop() during WaitForCacheSync immediately unblocks Start() instead of waiting syncTimeout.
	csHang := fake.NewSimpleClientset()
	kueueHang := kueuefake.NewSimpleClientset()
	dynHang := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme())
	inList := make(chan struct{})
	releaseList := make(chan struct{})
	var listOnce atomic.Bool
	csHang.PrependReactor("list", "pods", func(_ k8stesting.Action) (bool, runtime.Object, error) {
		if listOnce.CompareAndSwap(false, true) {
			close(inList)
		}
		<-releaseList
		return true, &corev1.PodList{}, nil
	})
	wcHang := NewClusterWatchCacheFromClients(csHang, kueueHang, dynHang, false)
	startErrCh := make(chan error, 1)
	startAt := time.Now()
	go func() {
		startErrCh <- wcHang.Start(context.Background(), 10*time.Second)
	}()
	<-inList
	wcHang.Stop()
	select {
	case sErr := <-startErrCh:
		if sErr == nil {
			t.Fatalf("expected Start() error when Stop() is called during WaitForCacheSync")
		}
		if elapsed := time.Since(startAt); elapsed > 2*time.Second {
			t.Fatalf("Start() blocked for %v after Stop(), want immediate return", elapsed)
		}
	case <-time.After(2 * time.Second):
		close(releaseList)
		t.Fatal("Start() stalled in WaitForCacheSync after Stop()")
	}
	close(releaseList)
}

func TestPass7TriggerReconnectWaiterCancelCloseAndRetryAfterOverflow(t *testing.T) {
	inLeader := make(chan struct{})
	releaseLeader := make(chan struct{})
	var calls atomic.Int32
	// Zero-value ChamberClient exercises lazy closedCh initialization too.
	cc := &ChamberClient{
		reconnectFn: func(context.Context) error {
			if calls.Add(1) == 1 {
				close(inLeader)
				<-releaseLeader
			}
			return nil
		},
	}

	leaderDone := make(chan error, 1)
	go func() { leaderDone <- cc.triggerReconnect(context.Background()) }()
	<-inLeader

	// Short-deadline waiter aborts promptly on ctx.Done() while leader is still blocked.
	shortCtx, cancelShort := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancelShort()
	waitStart := time.Now()
	if err := cc.triggerReconnect(shortCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("short-deadline waiter err = %v, want context.DeadlineExceeded", err)
	}
	if elapsed := time.Since(waitStart); elapsed > time.Second {
		t.Fatalf("short-deadline waiter blocked for %v behind leader", elapsed)
	}

	// Second waiter wakes immediately with nil when Close() fires while leader is still blocked.
	closeWaiterDone := make(chan error, 1)
	go func() { closeWaiterDone <- cc.triggerReconnect(context.Background()) }()
	time.Sleep(30 * time.Millisecond)
	cc.Close()
	select {
	case err := <-closeWaiterDone:
		if err != nil {
			t.Fatalf("waiter after Close() err = %v, want nil", err)
		}
	case <-time.After(time.Second):
		close(releaseLeader)
		t.Fatal("waiter did not wake promptly on Close() while leader remained blocked")
	}
	close(releaseLeader)
	<-leaderDone
	if got := calls.Load(); got != 1 {
		t.Fatalf("reconnectFn calls = %d, want 1", got)
	}

	// Retry-After overflow capping and nil ChamberClient delay guards.
	for _, hdr := range []string{"1e18", "9223372037", "1e308"} {
		if d := computeRetryAfterDelay(hdr, 0, time.Second); d != maxRetryAfterDelay {
			t.Errorf("computeRetryAfterDelay(%q) = %v, want %v", hdr, d, maxRetryAfterDelay)
		}
	}
	var nilCC *ChamberClient
	if got := nilCC.baseRetryDelay(); got != defaultChamberRetryBaseDelay {
		t.Errorf("nil baseRetryDelay() = %v, want %v", got, defaultChamberRetryBaseDelay)
	}
	if got := nilCC.baseReconnectDelay(); got != defaultChamberReconnectDelay {
		t.Errorf("nil baseReconnectDelay() = %v, want %v", got, defaultChamberReconnectDelay)
	}
}

func TestPass8WatchCachePaginationAndAdvanceListedEpoch(t *testing.T) {
	// 1. Continuation page (opts.Continue != "") must not advance listedEpoch past page 1's snapshot
	// when relistEpoch is bumped between page 1 and page 2.
	var (
		listCall     atomic.Int32
		staleWatched atomic.Bool
		freshWatchRV atomic.Value
		freshListRV  atomic.Value
		freshListRVM atomic.Value
		ti           *trackedInformer
	)
	ti = newTrackedInformer(
		"pods",
		&corev1.Pod{},
		nil, nil, nil,
		func(_ context.Context, opts metav1.ListOptions) (runtime.Object, error) {
			n := listCall.Add(1)
			switch n {
			case 1:
				if opts.Continue != "" {
					t.Errorf("list call 1 unexpected Continue=%q", opts.Continue)
				}
				// Simulate MarkUnhealthy() firing after page 1 started (before page 2).
				ti.relistEpoch.Add(1)
				return &corev1.PodList{
					ListMeta: metav1.ListMeta{ResourceVersion: "10", Continue: "tok-1"},
					Items:    []corev1.Pod{{ObjectMeta: metav1.ObjectMeta{Name: "stale-1", Namespace: "default", ResourceVersion: "10"}}},
				}, nil
			case 2:
				if opts.Continue != "tok-1" {
					t.Errorf("list call 2 unexpected Continue=%q, want tok-1", opts.Continue)
				}
				return &corev1.PodList{
					ListMeta: metav1.ListMeta{ResourceVersion: "10"},
					Items:    []corev1.Pod{{ObjectMeta: metav1.ObjectMeta{Name: "stale-2", Namespace: "default", ResourceVersion: "10"}}},
				}, nil
			default:
				if n == 3 {
					freshListRV.Store(opts.ResourceVersion)
					freshListRVM.Store(string(opts.ResourceVersionMatch))
				}
				return &corev1.PodList{
					ListMeta: metav1.ListMeta{ResourceVersion: "20"},
					Items:    []corev1.Pod{{ObjectMeta: metav1.ObjectMeta{Name: "fresh", Namespace: "default", ResourceVersion: "20"}}},
				}, nil
			}
		},
		func(_ context.Context, opts metav1.ListOptions) (watch.Interface, error) {
			if opts.ResourceVersion == "10" {
				staleWatched.Store(true)
			}
			freshWatchRV.Store(opts.ResourceVersion)
			return watch.NewFake(), nil
		},
	)
	stopCh := make(chan struct{})
	go ti.informer.Run(stopCh)
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if ti.healthy.Load() && ti.listedEpoch.Load() >= 1 && listCall.Load() >= 3 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	close(stopCh)
	if staleWatched.Load() {
		t.Fatal("watchFn was invoked with stale paginated snapshot RV 10 after mid-pagination relistEpoch bump")
	}
	if listCall.Load() < 3 || ti.listedEpoch.Load() != 1 || !ti.healthy.Load() {
		t.Fatalf("expected fresh relist after mid-pagination bump (calls=%d listedEpoch=%d healthy=%v)", listCall.Load(), ti.listedEpoch.Load(), ti.healthy.Load())
	}
	if rv, _ := freshListRV.Load().(string); rv != "" {
		t.Errorf("forced relist ResourceVersion = %q, want empty", rv)
	}
	if rvm, _ := freshListRVM.Load().(string); rvm != "" {
		t.Errorf("forced relist ResourceVersionMatch = %q, want empty", rvm)
	}
	if wrv, _ := freshWatchRV.Load().(string); wrv != "20" {
		t.Errorf("watch ResourceVersion = %q, want 20", wrv)
	}

	// 2. If page 1 succeeds and page 2 fails, listedEpoch stays behind relistEpoch so the retry
	// still clears ResourceVersion; when all pages of the retry succeed, listedEpoch advances.
	var (
		call2        atomic.Int32
		retryRV      atomic.Value
		retryEpochOK atomic.Bool
		ti2          *trackedInformer
	)
	ti2 = newTrackedInformer(
		"pods",
		&corev1.Pod{},
		nil, nil, nil,
		func(_ context.Context, opts metav1.ListOptions) (runtime.Object, error) {
			switch call2.Add(1) {
			case 1:
				return &corev1.PodList{
					ListMeta: metav1.ListMeta{ResourceVersion: "15", Continue: "p2-fail"},
					Items:    []corev1.Pod{{ObjectMeta: metav1.ObjectMeta{Name: "a", Namespace: "default", ResourceVersion: "15"}}},
				}, nil
			case 2:
				return nil, errors.New("transient page 2 failure")
			case 3:
				retryRV.Store(opts.ResourceVersion)
				retryEpochOK.Store(ti2.listedEpoch.Load() == 0)
				return &corev1.PodList{
					ListMeta: metav1.ListMeta{ResourceVersion: "25", Continue: "p2-ok"},
					Items:    []corev1.Pod{{ObjectMeta: metav1.ObjectMeta{Name: "b1", Namespace: "default", ResourceVersion: "25"}}},
				}, nil
			default:
				return &corev1.PodList{
					ListMeta: metav1.ListMeta{ResourceVersion: "25"},
					Items:    []corev1.Pod{{ObjectMeta: metav1.ObjectMeta{Name: "b2", Namespace: "default", ResourceVersion: "25"}}},
				}, nil
			}
		},
		func(_ context.Context, _ metav1.ListOptions) (watch.Interface, error) {
			return watch.NewFake(), nil
		},
	)
	ti2.relistEpoch.Add(1)
	stopCh2 := make(chan struct{})
	go ti2.informer.Run(stopCh2)
	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if ti2.healthy.Load() && ti2.listedEpoch.Load() == 1 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	close(stopCh2)
	if !retryEpochOK.Load() {
		t.Fatal("listedEpoch advanced after page 1 even though page 2 failed")
	}
	if rv, _ := retryRV.Load().(string); rv != "" {
		t.Errorf("retry after failed page 2 passed ResourceVersion=%q, want empty", rv)
	}
	if !ti2.healthy.Load() || ti2.listedEpoch.Load() != 1 {
		t.Fatalf("paginated retry did not settle cleanly (calls=%d listedEpoch=%d healthy=%v)", call2.Load(), ti2.listedEpoch.Load(), ti2.healthy.Load())
	}

	// 3. advanceListedEpoch reloads cur on CAS contention and converges to the maximum epoch.
	var tiCAS trackedInformer
	var wg sync.WaitGroup
	for g := range 16 {
		wg.Add(1)
		go func(base uint64) {
			defer wg.Done()
			for step := uint64(1); step <= 64; step++ {
				tiCAS.advanceListedEpoch(base + step)
			}
		}(uint64(g))
	}
	wg.Wait()
	if got := tiCAS.listedEpoch.Load(); got != 79 {
		t.Fatalf("advanceListedEpoch max = %d, want 79", got)
	}
}
