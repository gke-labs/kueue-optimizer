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
	"errors"
	"fmt"
	"log"
	"slices"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	kubefake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
)

func TestRunWatchLoopHandles410BookmarksAndClosedChannels(t *testing.T) {
	tests := []struct {
		name      string
		initialRV string
		scenario  func(t *testing.T, cancel context.CancelFunc) (relist func(context.Context) (string, error), watchFn func(context.Context, metav1.ListOptions) (watch.Interface, error), wantRelists int, wantWatchRVs []string, wantEvents int)
	}{
		{
			name:      "410 Gone returned as watch error triggers relist and resumes from new RV",
			initialRV: "10",
			scenario: func(t *testing.T, cancel context.CancelFunc) (func(context.Context) (string, error), func(context.Context, metav1.ListOptions) (watch.Interface, error), int, []string, int) {
				var relistCalls int
				var watchCalls int
				relist := func(ctx context.Context) (string, error) {
					relistCalls++
					return "20", nil
				}
				watchFn := func(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error) {
					watchCalls++
					if watchCalls == 1 {
						return nil, apierrors.NewGone("too old resource version: 10 (20)")
					}
					fw := watch.NewFake()
					go func() {
						fw.Add(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p1", ResourceVersion: "21"}})
						cancel()
					}()
					return fw, nil
				}
				return relist, watchFn, 1, []string{"10", "20"}, 1
			},
		},
		{
			name:      "410 Gone delivered as watch.Error status event triggers relist",
			initialRV: "10",
			scenario: func(t *testing.T, cancel context.CancelFunc) (func(context.Context) (string, error), func(context.Context, metav1.ListOptions) (watch.Interface, error), int, []string, int) {
				var watchCalls int
				relist := func(ctx context.Context) (string, error) {
					return "30", nil
				}
				watchFn := func(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error) {
					watchCalls++
					fw := watch.NewFake()
					if watchCalls == 1 {
						go func() {
							status := apierrors.NewResourceExpired("too old resource version").Status()
							fw.Error(&status)
						}()
						return fw, nil
					}
					go func() {
						fw.Add(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p2", ResourceVersion: "31"}})
						cancel()
					}()
					return fw, nil
				}
				return relist, watchFn, 1, []string{"10", "30"}, 1
			},
		},
		{
			name:      "bookmark advances RV and closed channel reconnects without relist",
			initialRV: "10",
			scenario: func(t *testing.T, cancel context.CancelFunc) (func(context.Context) (string, error), func(context.Context, metav1.ListOptions) (watch.Interface, error), int, []string, int) {
				var watchCalls int
				relist := func(ctx context.Context) (string, error) {
					t.Errorf("unexpected relist on bookmark + clean channel close")
					return "99", nil
				}
				watchFn := func(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error) {
					watchCalls++
					fw := watch.NewFake()
					if watchCalls == 1 {
						go func() {
							fw.Action(watch.Bookmark, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{ResourceVersion: "15"}})
							fw.Stop() // closes ResultChan cleanly
						}()
						return fw, nil
					}
					go func() {
						fw.Add(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p3", ResourceVersion: "16"}})
						cancel()
					}()
					return fw, nil
				}
				return relist, watchFn, 0, []string{"10", "15"}, 1
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			baseRelist, baseWatch, wantRelists, wantWatchRVs, wantEvents := tc.scenario(t, cancel)
			var gotRelists int
			var gotWatchRVs []string
			var gotEvents int

			runWatchLoop(ctx, watchLoopConfig{
				name:         "TestPods",
				initialRV:    tc.initialRV,
				retryBackoff: time.Millisecond,
				sleep:        func(context.Context, time.Duration) {},
				relist: func(ctx context.Context) (string, error) {
					gotRelists++
					return baseRelist(ctx)
				},
				watch: func(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error) {
					gotWatchRVs = append(gotWatchRVs, opts.ResourceVersion)
					return baseWatch(ctx, opts)
				},
				handleEvent: func(ev watch.Event) {
					gotEvents++
				},
			})

			if gotRelists != wantRelists {
				t.Errorf("relist count = %d, want %d", gotRelists, wantRelists)
			}
			if !slices.Equal(gotWatchRVs, wantWatchRVs) {
				t.Errorf("watch RVs = %v, want %v", gotWatchRVs, wantWatchRVs)
			}
			if gotEvents != wantEvents {
				t.Errorf("handled events = %d, want %d", gotEvents, wantEvents)
			}
		})
	}
}

func TestPR28WatchReliabilityRelistAndNegativeRSCache(t *testing.T) {
	t0 := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)

	// 1. reconcileInfraKindAt RV & listStartedAt freshness guards.
	s := newTestScraper(t, Config{}, nil, nil, nil)
	s.handleNodeWatchEventAt(watch.Added, &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-0", ResourceVersion: "100"},
		Spec:       corev1.NodeSpec{Unschedulable: false},
	}, t0.Add(10*time.Second))
	// Stale periodic list started at t0+5s with RV=90 and Unschedulable=true must NOT overwrite RV=100!
	// And a node added by watch at t0+10s must NOT be spuriously deleted by a list started at t0+5s!
	s.reconcileInfraKindAt("Node", t0.Add(11*time.Second), t0.Add(5*time.Second), 0, map[string]cachedObject{})
	s.mu.Lock()
	if _, stillPresent := s.infraCache["Node"]["node-0"]; !stillPresent {
		t.Errorf("stale periodic list (listStartedAt < observedAt) spuriously deleted watch-added node-0")
	}
	s.mu.Unlock()

	staleNode := SanitizeNode(&corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-0", ResourceVersion: "90"},
		Spec:       corev1.NodeSpec{Unschedulable: true},
	}, s.hasher)
	s.reconcileInfraKindAt("Node", t0.Add(12*time.Second), t0.Add(12*time.Second), 90, map[string]cachedObject{
		"node-0": {name: "node-0", digest: canonicalDigest(staleNode), resourceVersion: "90", payload: staleNode},
	})
	s.mu.Lock()
	if gotRV := s.infraCache["Node"]["node-0"].resourceVersion; gotRV != "100" {
		t.Errorf("stale RV=90 overwrote newer RV=100: got %q", gotRV)
	}
	s.mu.Unlock()

	// 2. extractWatchRVAndExpired distinguishes 410 Gone from non-410 watch.Error.
	if _, expired, err := extractWatchRVAndExpired(watch.Event{
		Type:   watch.Error,
		Object: &metav1.Status{Code: 410, Reason: metav1.StatusReasonExpired, Message: "too old"},
	}); !expired || err == nil {
		t.Errorf("expected 410 Gone -> expired=true, err!=nil; got expired=%v err=%v", expired, err)
	}
	if _, expired, err := extractWatchRVAndExpired(watch.Event{
		Type:   watch.Error,
		Object: &metav1.Status{Code: 403, Reason: metav1.StatusReasonForbidden, Message: "forbidden"},
	}); expired || err == nil {
		t.Errorf("expected 403 Forbidden -> expired=false, err!=nil; got expired=%v err=%v", expired, err)
	}

	// 3. Negative RS cache prevents N+1 ReplicaSets.Get storms on standalone RS, while retrying transient 500 errors.
	rsGets := 0
	kubeClient := kubefake.NewSimpleClientset(
		&appsv1.ReplicaSet{
			ObjectMeta: metav1.ObjectMeta{Name: "standalone-rs", Namespace: "ai-lab"},
		},
	)
	kubeClient.PrependReactor("get", "replicasets", func(action k8stesting.Action) (bool, runtime.Object, error) {
		rsGets++
		getAct := action.(k8stesting.GetAction)
		if getAct.GetName() == "transient-rs" && rsGets <= 2 {
			return true, nil, apierrors.NewInternalError(errors.New("apiserver overloaded"))
		}
		return false, nil, nil
	})
	sRS := newTestScraper(t, Config{}, kubeClient, nil, nil)
	for i := 0; i < 3; i++ {
		sRS.ensurePodDeploymentOwnership(context.Background(), &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:            fmt.Sprintf("standalone-rs-pod-%d", i),
				Namespace:       "ai-lab",
				OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "standalone-rs", Controller: ptr.To(true)}},
			},
		})
	}
	if rsGets != 1 {
		t.Errorf("expected negative RS cache to limit ReplicaSets.Get on standalone-rs to 1 call across 3 pods, got %d", rsGets)
	}
	// Transient 500 error must NOT be negatively cached.
	sRS.ensurePodDeploymentOwnership(context.Background(), &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "transient-rs-pod-0",
			Namespace:       "ai-lab",
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "transient-rs", Controller: ptr.To(true)}},
		},
	})
	sRS.mu.Lock()
	negCached := sRS.nonDeploymentReplicaSets["ai-lab/transient-rs"]
	sRS.mu.Unlock()
	if negCached {
		t.Errorf("transient 500 error must not be negatively cached in nonDeploymentReplicaSets")
	}

	// 4. scrapeKueueConfiguration resets manageJobsWithoutQueueName & selector on NotFound.
	cfgClient := kubefake.NewSimpleClientset(
		&corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: DefaultKueueConfigMapName, Namespace: DefaultKueueNamespace},
			Data: map[string]string{
				"controller_manager_config.yaml": "apiVersion: config.kueue.x-k8s.io/v1beta2\nkind: Configuration\nmanageJobsWithoutQueueName: true\nmanagedJobsNamespaceSelector:\n  matchLabels:\n    env: prod\n",
			},
		},
	)
	sCfg := newTestScraper(t, Config{}, cfgClient, nil, nil)
	sCfg.scrapeKueueConfiguration(context.Background(), t0)
	sCfg.mu.Lock()
	if !sCfg.manageJobsWithoutQueueName || sCfg.managedJobsNamespaceSelector == nil {
		t.Fatalf("expected ConfigMap scrape to set manageJobsWithoutQueueName=true and selector")
	}
	sCfg.mu.Unlock()
	_ = cfgClient.CoreV1().ConfigMaps(DefaultKueueNamespace).Delete(context.Background(), DefaultKueueConfigMapName, metav1.DeleteOptions{})
	sCfg.scrapeKueueConfiguration(context.Background(), t0.Add(time.Minute))
	sCfg.mu.Lock()
	if sCfg.manageJobsWithoutQueueName || sCfg.managedJobsNamespaceSelector != nil {
		t.Errorf("expected NotFound ConfigMap to reset manageJobsWithoutQueueName=false and selector=nil")
	}
	sCfg.mu.Unlock()

	// 5. Recreated same-name Pod with a new UID is NOT permanently silenced if watch.Deleted was missed.
	sPod := newTestScraper(t, Config{}, nil, nil, nil)
	podV1 := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "recreated-pod", Namespace: "ai-lab", UID: "pod-uid-v1", CreationTimestamp: metav1.NewTime(t0)},
		Spec:       corev1.PodSpec{NodeName: "node-0", Containers: []corev1.Container{{Name: "c", Image: "img:1"}}},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning},
	}
	sPod.handlePodWatchEventAt(watch.Added, podV1, t0, false)
	podV1Done := podV1.DeepCopy()
	podV1Done.Status.Phase = corev1.PodSucceeded
	sPod.handlePodWatchEventAt(watch.Modified, podV1Done, t0.Add(5*time.Second), false)
	// Simulate watch.Deleted missed; same-name pod recreated with new UID!
	podV2 := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "recreated-pod", Namespace: "ai-lab", UID: "pod-uid-v2", CreationTimestamp: metav1.NewTime(t0.Add(10 * time.Second))},
		Spec:       corev1.PodSpec{NodeName: "node-1", Containers: []corev1.Container{{Name: "c", Image: "img:1"}}},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning},
	}
	sPod.handlePodWatchEventAt(watch.Added, podV2, t0.Add(10*time.Second), false)
	sPod.syncLogs()
	podEvs := readJSONLines[InfraEvent](t, mustReadFile(t, sPod.cfg.InfraFile))
	newCount := 0
	for _, ev := range podEvs {
		if ev.EventType == EventNew {
			newCount++
		}
	}
	if newCount != 2 {
		t.Errorf("expected 2 Pod New events across v1 -> Succeeded -> recreated v2 with new UID, got %d (%+v)", newCount, podEvs)
	}
}

func TestRunWatchLoopBackoffAndNon410WatchError(t *testing.T) {
	t.Run("non-410 watch.Error logs WARN unless silentWatchErr and backs off before reconnect", func(t *testing.T) {
		for _, silent := range []bool{false, true} {
			t.Run(fmt.Sprintf("silentWatchErr=%v", silent), func(t *testing.T) {
				var logBuf bytes.Buffer
				origOut := log.Writer()
				log.SetOutput(&logBuf)
				defer log.SetOutput(origOut)

				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()

				var watchCalls int
				var sleeps []time.Duration
				runWatchLoop(ctx, watchLoopConfig{
					name:           "TestNodes",
					initialRV:      "10",
					retryBackoff:   10 * time.Millisecond,
					silentWatchErr: silent,
					sleep: func(_ context.Context, d time.Duration) {
						sleeps = append(sleeps, d)
					},
					relist: func(context.Context) (string, error) {
						t.Errorf("unexpected relist on non-410 watch.Error")
						return "99", nil
					},
					watch: func(_ context.Context, opts metav1.ListOptions) (watch.Interface, error) {
						watchCalls++
						fw := watch.NewFake()
						if watchCalls == 1 {
							go func() {
								st := apierrors.NewInternalError(errors.New("apiserver temporary failure")).Status()
								fw.Error(&st)
							}()
							return fw, nil
						}
						go func() {
							fw.Add(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "ok", ResourceVersion: "11"}})
							cancel()
						}()
						return fw, nil
					},
					handleEvent: func(watch.Event) {},
				})

				if len(sleeps) != 1 || sleeps[0] <= 0 {
					t.Fatalf("expected 1 positive backoff sleep after non-410 watch.Error, got %v", sleeps)
				}
				logged := logBuf.String()
				if silent && strings.Contains(logged, "WARN watch TestNodes received error") {
					t.Errorf("expected WARN log suppressed when silentWatchErr=true, got:\n%s", logged)
				}
				if !silent && !strings.Contains(logged, "WARN watch TestNodes received error") {
					t.Errorf("expected WARN log on non-410 watch.Error when silentWatchErr=false, got:\n%s", logged)
				}
			})
		}
	})

	t.Run("immediate empty channel close backs off before reconnecting", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		var watchCalls int
		var sleeps []time.Duration
		runWatchLoop(ctx, watchLoopConfig{
			name:         "EmptyClose",
			initialRV:    "10",
			retryBackoff: 10 * time.Millisecond,
			sleep: func(_ context.Context, d time.Duration) {
				sleeps = append(sleeps, d)
			},
			relist: func(context.Context) (string, error) {
				t.Errorf("unexpected relist on clean channel close")
				return "99", nil
			},
			watch: func(_ context.Context, _ metav1.ListOptions) (watch.Interface, error) {
				watchCalls++
				fw := watch.NewFake()
				if watchCalls <= 2 {
					fw.Stop() // closes ResultChan immediately with 0 events
					return fw, nil
				}
				go func() {
					fw.Add(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "ok", ResourceVersion: "11"}})
					cancel()
				}()
				return fw, nil
			},
			handleEvent: func(watch.Event) {},
		})

		if len(sleeps) != 2 || sleeps[0] <= 0 || sleeps[1] <= 0 {
			t.Fatalf("expected 2 backoff sleeps for 2 immediate empty closes, got %v", sleeps)
		}
	})

	t.Run("consecutive immediate 410 relists back off starting on second immediate 410", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		var watchCalls, relistCalls int
		var sleeps []time.Duration
		runWatchLoop(ctx, watchLoopConfig{
			name:         "Fast410s",
			initialRV:    "10",
			retryBackoff: 10 * time.Millisecond,
			sleep: func(_ context.Context, d time.Duration) {
				sleeps = append(sleeps, d)
			},
			relist: func(context.Context) (string, error) {
				relistCalls++
				return fmt.Sprintf("%d", 20+relistCalls), nil
			},
			watch: func(_ context.Context, _ metav1.ListOptions) (watch.Interface, error) {
				watchCalls++
				fw := watch.NewFake()
				if watchCalls <= 3 {
					go func() {
						st := apierrors.NewResourceExpired("too old RV").Status()
						fw.Error(&st)
					}()
					return fw, nil
				}
				go func() {
					fw.Add(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "ok", ResourceVersion: "30"}})
					cancel()
				}()
				return fw, nil
			},
			handleEvent: func(watch.Event) {},
		})

		if relistCalls != 3 {
			t.Errorf("relistCalls = %d, want 3", relistCalls)
		}
		// 1st immediate 410 relists immediately; 2nd and 3rd consecutive immediate 410s must sleep.
		if len(sleeps) != 2 || sleeps[0] <= 0 || sleeps[1] <= 0 {
			t.Fatalf("expected 2 backoff sleeps on 2nd and 3rd consecutive immediate 410s, got %v", sleeps)
		}
	})
}

func TestPR32NominationWithdrawalAndPeriodicScrapeBackoff(t *testing.T) {
	t0 := time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)

	t.Run("mergeWorkflowLinkMeta keeps withdrawn nominations cleared", func(t *testing.T) {
		prevMeta := workflowLinkMeta{assignedClusterCleared: true, nominatedClusterNames: []string{"worker-02"}}
		// Explicit "cluster cleared" update without nominations: Kueue withdrew them.
		if got := mergeWorkflowLinkMeta(workflowLinkMeta{assignedClusterCleared: true}, prevMeta); len(got.nominatedClusterNames) != 0 {
			t.Errorf("expected withdrawn nominations to stay cleared, got %v", got.nominatedClusterNames)
		}
		// An unrelated update with empty linkage still inherits prev nominations and the cleared flag.
		got := mergeWorkflowLinkMeta(workflowLinkMeta{}, prevMeta)
		if !slices.Equal(got.nominatedClusterNames, []string{"worker-02"}) || !got.assignedClusterCleared {
			t.Errorf("expected empty update to inherit prev nominations and cleared flag, got %+v", got)
		}
	})

	t.Run("withdrawn nominations of a never-assigned Workload are dropped", func(t *testing.T) {
		s := newTestScraper(t, Config{}, nil, nil, nil)
		mgrPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "mk-nom",
				Namespace:         "ai-lab",
				UID:               "mk-nom-uid-1",
				CreationTimestamp: metav1.NewTime(t0),
				Labels:            map[string]string{KueueQueueLabel: "lq-a"},
			},
			Spec: corev1.PodSpec{
				SchedulingGates: []corev1.PodSchedulingGate{{Name: KueueAdmissionGateName}},
				Containers:      []corev1.Container{{Name: "c", Image: "img"}},
			},
		}
		s.handlePodWatchEventAt(watch.Added, mgrPod, t0, false)

		wl := &kueuev1beta2.Workload{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "pod-mk-nom-12345",
				Namespace:         "ai-lab",
				UID:               "wl-mk-nom-uid-1",
				CreationTimestamp: metav1.NewTime(t0),
				OwnerReferences:   []metav1.OwnerReference{{APIVersion: "v1", Kind: "Pod", Name: "mk-nom", UID: "mk-nom-uid-1", Controller: ptr.To(true)}},
			},
			Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-a"},
			Status: kueuev1beta2.WorkloadStatus{
				NominatedClusterNames: []string{"worker-01", "worker-02"},
				Conditions: []metav1.Condition{
					{Type: kueuev1beta2.WorkloadQuotaReserved, Status: metav1.ConditionFalse, Reason: "Pending", LastTransitionTime: metav1.NewTime(t0.Add(time.Second))},
				},
			},
		}
		nominatedOf := func() ([]string, []string) {
			s.mu.Lock()
			defer s.mu.Unlock()
			var wlNominated []string
			if st := s.workloadStates["ai-lab/pod-mk-nom-12345"]; st != nil {
				wlNominated = slices.Clone(st.nominatedClusterNames)
			}
			return wlNominated, slices.Clone(s.ownerMultiKueue["Pod/ai-lab/mk-nom"].nominatedClusterNames)
		}

		s.handleWorkloadWatchEventAt(watch.Added, wl, t0.Add(time.Second))
		wlNom, ownerNom := nominatedOf()
		want := []string{"worker-01", "worker-02"}
		if !slices.Equal(wlNom, want) || !slices.Equal(ownerNom, want) {
			t.Fatalf("setup: expected nominations to be recorded, got workload=%v owner=%v", wlNom, ownerNom)
		}

		// Kueue withdraws NominatedClusterNames while the Workload is still pending and unassigned.
		wlWithdrawn := wl.DeepCopy()
		wlWithdrawn.Status.NominatedClusterNames = nil
		s.handleWorkloadWatchEventAt(watch.Modified, wlWithdrawn, t0.Add(2*time.Second))

		wlNom, ownerNom = nominatedOf()
		if len(wlNom) != 0 || len(ownerNom) != 0 {
			t.Errorf("expected withdrawn nominations to be cleared, got workload=%v owner=%v", wlNom, ownerNom)
		}
		wfEvs := readJSONLines[WorkflowEvent](t, mustReadFile(t, s.cfg.WorkflowsFile))
		lastWf := wfEvs[len(wfEvs)-1]
		if lastWf.EventType != EventUpdate || len(lastWf.Payload.NominatedClusterNames) != 0 {
			t.Errorf("expected synthetic Update without nominations after withdrawal, got %+v", lastWf)
		}

		// A later Pod event must not copy stale nominations back from the Workload state.
		podTouched := mgrPod.DeepCopy()
		podTouched.Annotations = map[string]string{"k8s.io/touch": "1"}
		s.handlePodWatchEventAt(watch.Modified, podTouched, t0.Add(3*time.Second), false)
		wfEvs = readJSONLines[WorkflowEvent](t, mustReadFile(t, s.cfg.WorkflowsFile))
		lastWf = wfEvs[len(wfEvs)-1]
		if len(lastWf.Payload.NominatedClusterNames) != 0 {
			t.Errorf("expected Pod update after withdrawal to carry no nominations, got %+v", lastWf.Payload)
		}
	})

	t.Run("periodic Namespace and Configuration scrapes back off on 403 and clear on recovery", func(t *testing.T) {
		kubeClient := kubefake.NewSimpleClientset(&corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: DefaultKueueConfigMapName, Namespace: DefaultKueueNamespace},
			Data:       map[string]string{"controller_manager_config.yaml": "apiVersion: config.kueue.x-k8s.io/v1beta2\nkind: Configuration\n"},
		})
		forbidden := true
		var nsLists, cmGets int
		kubeClient.PrependReactor("list", "namespaces", func(action k8stesting.Action) (bool, runtime.Object, error) {
			nsLists++
			if forbidden {
				return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "namespaces"}, "", errors.New("rbac denied"))
			}
			return false, nil, nil
		})
		kubeClient.PrependReactor("get", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
			cmGets++
			if forbidden {
				return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "configmaps"}, DefaultKueueConfigMapName, errors.New("rbac denied"))
			}
			return false, nil, nil
		})
		s := newTestScraper(t, Config{}, kubeClient, nil, nil)
		nsLists, cmGets = 0, 0

		s.scrapePeriodicOnly(context.Background(), t0)
		s.scrapePeriodicOnly(context.Background(), t0.Add(time.Second))
		if nsLists != 1 || cmGets != 1 {
			t.Errorf("expected one forbidden Namespace list and one ConfigMap get before backoff, got nsLists=%d cmGets=%d", nsLists, cmGets)
		}
		if s.shouldPeriodicScrapeKind("Namespace") || s.shouldPeriodicScrapeKind("Configuration") {
			t.Errorf("expected Namespace and Configuration periodic scrapes to be backed off after 403")
		}

		// Recovery: once the backoff deadline has passed and the calls succeed, the unavailable state is cleared.
		forbidden = false
		s.mu.Lock()
		s.unavailableUntil["Namespace"] = time.Now().UTC().Add(-time.Second)
		s.unavailableUntil["Configuration"] = time.Now().UTC().Add(-time.Second)
		s.mu.Unlock()
		s.scrapePeriodicOnly(context.Background(), t0.Add(2*time.Second))
		s.mu.Lock()
		_, nsBackoff := s.unavailableUntil["Namespace"]
		_, cfgBackoff := s.unavailableUntil["Configuration"]
		nsLogged, cfgLogged := s.loggedUnavailable["Namespace"], s.loggedUnavailable["Configuration"]
		s.mu.Unlock()
		if nsBackoff || cfgBackoff || nsLogged || cfgLogged {
			t.Errorf("expected recovery to clear unavailable state, got nsBackoff=%v cfgBackoff=%v nsLogged=%v cfgLogged=%v", nsBackoff, cfgBackoff, nsLogged, cfgLogged)
		}
		if nsLists != 2 || cmGets != 2 {
			t.Errorf("expected exactly one more Namespace list and ConfigMap get after recovery, got nsLists=%d cmGets=%d", nsLists, cmGets)
		}
	})
}
