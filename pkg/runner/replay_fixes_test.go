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
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
)

func newTestChamberWithServer(t *testing.T, handler http.Handler) *chamber.ChamberManager {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)

	cc, err := k8sclient.NewChamberClientFromConfig(&rest.Config{
		Host:          srv.URL,
		ContentConfig: rest.ContentConfig{ContentType: "application/json"},
	}, nil)
	if err != nil {
		t.Fatalf("NewChamberClientFromConfig: %v", err)
	}
	cc.SetWorkloadNamespace("default")
	deployDir, rootDir := chamber.ResolveDeployDir()
	mgr, err := chamber.NewChamberManager(chamber.ChamberOptions{
		ChamberNamespace: "test-chamber-replay",
		DeployDir:        deployDir,
		RootDir:          rootDir,
	})
	if err != nil {
		t.Fatalf("NewChamberManager: %v", err)
	}
	mgr.SetChamberClient(cc)
	return mgr
}

// Regression test for runner_replay F1 & F8: cancelling ctx while an API apply call
// is blocked must exit RunScenarioReplay gracefully with StopReasonInterrupted,
// SignalNum == 0 (not fake SIGINT), and err == nil.
func TestRunScenarioReplayGracefulInterruptOnCtxCancel(t *testing.T) {
	applyStarted := make(chan struct{})
	releaseSrv := make(chan struct{})
	defer close(releaseSrv)
	var once sync.Once
	mgr := newTestChamberWithServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPatch || r.Method == http.MethodPost {
			once.Do(func() { close(applyStarted) })
			select {
			case <-r.Context().Done():
			case <-releaseSrv:
			}
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"items":[]}`))
	}))

	bundle := &ScenarioBundle{
		WorkloadNamespaces:       []string{"default"},
		PrimaryWorkloadNamespace: "default",
		ScheduledWorkflows: []ScheduledWorkflow{
			{
				TargetWallOffsetSec: 0,
				Seq:                 1,
				Namespace:           "default",
				ObjectKind:          "Job",
				Name:                "job-blocked",
				PodCount:            1,
				Manifest: &unstructured.Unstructured{Object: map[string]any{
					"apiVersion": "batch/v1",
					"kind":       "Job",
					"metadata":   map[string]any{"name": "job-blocked", "namespace": "default"},
					"spec":       map[string]any{},
				}},
			},
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		select {
		case <-applyStarted:
			cancel()
		case <-time.After(5 * time.Second):
			cancel()
		}
	}()

	var out bytes.Buffer
	res, err := RunScenarioReplay(ctx, mgr, bundle, ReplayOptions{
		Speedup:                 1.0,
		StatusIntervalSec:       1.0,
		WaitForCompletion:       true,
		CheckControlPlaneHealth: false,
		Out:                     &out,
	})
	if err != nil {
		t.Fatalf("expected nil error on graceful ctx cancellation, got %v", err)
	}
	if res.StopReason != StopReasonInterrupted {
		t.Fatalf("StopReason = %q, want %q", res.StopReason, StopReasonInterrupted)
	}
	if res.SignalNum != 0 {
		t.Fatalf("SignalNum = %d, want 0 for non-signal ctx cancel (must not invent SIGINT)", res.SignalNum)
	}
}

// Regression test for runner_replay F2: transient management Workload LIST failures
// are retried with a single warning, and sustained failures return an error.
func TestMultiKueueManagerPollTransientFailureRecovery(t *testing.T) {
	var shouldFail atomic.Bool
	shouldFail.Store(true)

	mgr := newTestChamberWithServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.Contains(r.URL.Path, "/workloads") && shouldFail.Load() {
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"Forbidden","code":403,"message":"transient apiserver error"}`))
			return
		}
		_, _ = w.Write([]byte(`{"items":[]}`))
	}))

	var errBuf bytes.Buffer
	s := &multiKueueReplaySession{
		t0Start:                time.Now(),
		pollIntervalSec:        0.5,
		errOut:                 &errBuf,
		health:                 newWorkerHealth(),
		chambers:               map[string]*chamber.ChamberManager{ManagementClusterKey: mgr},
		progress:               map[string]*clusterProgress{ManagementClusterKey: newClusterProgress([]string{"default"}, nil)},
		localResubmitWLByKey:   map[string]map[[2]string]InitialWorkloadPodGroup{},
		deferredOfflineDeletes: map[string][]ScheduledWorkflowDeletion{},
		t0HeldTemplateWorkers:  map[string]bool{},
		submittedNonCancelled:  map[string]map[[2]string][3]string{ManagementClusterKey: {}},
	}

	// First 2 failures should be tolerated and only warn once.
	if err := s.observeProgress(context.Background()); err != nil {
		t.Fatalf("poll #1 should tolerate transient failure, got %v", err)
	}
	if err := s.observeProgress(context.Background()); err != nil {
		t.Fatalf("poll #2 should tolerate transient failure, got %v", err)
	}
	if s.mgrPollFailures != 2 {
		t.Fatalf("mgrPollFailures = %d, want 2", s.mgrPollFailures)
	}
	if cnt := strings.Count(errBuf.String(), "WARNING: management Workload poll error"); cnt != 1 {
		t.Fatalf("expected warn-once (1 warning), got %d in %q", cnt, errBuf.String())
	}

	// Poll #3 succeeds and resets consecutive failure counter.
	shouldFail.Store(false)
	if err := s.observeProgress(context.Background()); err != nil {
		t.Fatalf("poll #3 should succeed, got %v", err)
	}
	if s.mgrPollFailures != 0 {
		t.Fatalf("mgrPollFailures = %d after recovery, want 0", s.mgrPollFailures)
	}

	// Sustained failures beyond maxConsecutiveMgrPollFailures must fail loudly.
	shouldFail.Store(true)
	var finalErr error
	for i := 0; i < maxConsecutiveMgrPollFailures; i++ {
		finalErr = s.observeProgress(context.Background())
	}
	if finalErr == nil || !strings.Contains(finalErr.Error(), "consecutive times") {
		t.Fatalf("expected sustained failure error after %d consecutive failures, got %v", maxConsecutiveMgrPollFailures, finalErr)
	}
}

// Regression test for runner_replay F4 & F5: workerHealth concurrency safety and immutable Report().
func TestWorkerHealthConcurrentAndImmutableReport(t *testing.T) {
	h := newWorkerHealth()
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			w := "worker-01"
			if id%2 == 1 {
				w = "worker-02"
			}
			for j := 0; j < 25; j++ {
				h.MarkPendingDown(w)
				wasOff, prev, hadPrev := h.BeginOutage(w, float64(j))
				h.SetSnapshot(w, &k8sclient.ClusterSnapshot{CapturedAtEpoch: float64(j)})
				_ = h.OfflineSnapshot()
				_ = h.DownSnapshot()
				if j%3 == 0 {
					h.AbortOutage(w, float64(j), wasOff, true, hadPrev, prev)
				} else {
					h.MarkRecovered(w, float64(j)+0.5)
				}
				h.MarkUnreachable(w)
				h.ClearUnreachable(w)
				h.DonePendingDown(w)
				rep := h.Report()
				rep.OfflineWorkers["mutated"] = true
			}
		}(i)
	}
	wg.Wait()

	finalRep := h.Report()
	if finalRep.OfflineWorkers["mutated"] {
		t.Fatalf("mutating prior Report() leaked into workerHealth internal state")
	}
}

// Regression test for runner_replay F6: tiny status interval must advance arithmetically without spinning.
func TestAdvanceScheduleDeadlineTinyStep(t *testing.T) {
	start := time.Now().Add(-10 * time.Second)
	now := time.Now()
	t0 := time.Now()
	next := advanceScheduleDeadline(start, now, 0)
	if time.Since(t0) > 100*time.Millisecond {
		t.Fatalf("advanceScheduleDeadline took too long: %s", time.Since(t0))
	}
	if !next.After(now) {
		t.Fatalf("expected next (%v) > now (%v)", next, now)
	}
}

// Regression test for runner_replay F7: StopClusterScrapers records -SIGKILL (-9) on escalation
// and short-circuits settle wait on ctx cancellation.
func TestStopClusterScrapersSignalCodeAndCtxCancel(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX signal test skipped on Windows")
	}
	tmpDir := t.TempDir()
	scriptPath := filepath.Join(tmpDir, "stub-scraper.sh")
	script := "#!/bin/sh\ntrap '' TERM\nsleep 30\n"
	if err := os.WriteFile(scriptPath, []byte(script), 0o755); err != nil {
		t.Fatalf("write stub scraper: %v", err)
	}
	outDir := filepath.Join(tmpDir, "out")
	handle, err := StartClusterScraper(StartScraperOptions{
		ScraperBin:     scriptPath,
		KubeconfigPath: filepath.Join(tmpDir, "kc"),
		OutputDir:      outDir,
	})
	if err != nil {
		t.Fatalf("StartClusterScraper: %v", err)
	}

	// Wait briefly for trap to install, then cancel ctx during a long 10s settle to prove immediate short-circuit.
	time.Sleep(100 * time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(50 * time.Millisecond)
		cancel()
	}()
	stopStart := time.Now()
	StopClusterScrapers(ctx, []*ScraperProcessHandle{handle}, 10*time.Second, 200*time.Millisecond)
	if elapsed := time.Since(stopStart); elapsed > 2*time.Second {
		t.Fatalf("StopClusterScrapers did not honor ctx cancel during settle/grace: took %s", elapsed)
	}
	exited, code := handle.Exited()
	if !exited {
		t.Fatalf("expected scraper process to have exited")
	}
	if code != -9 {
		t.Fatalf("signal-killed scraper exit code = %d, want -9 (SIGKILL)", code)
	}
	if err := CheckScraperExitCodes([]*ScraperProcessHandle{handle}); err == nil || !strings.Contains(err.Error(), "code -9") {
		t.Fatalf("expected CheckScraperExitCodes to report code -9, got %v", err)
	}
}

// Regression test for runner_replay F9: ApplyScenarioQueuesAndWait returns ctx.Err() immediately
// on cancellation rather than falling through to a misleading timeout error.
func TestApplyScenarioQueuesAndWaitCtxCancel(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodGet {
			_, _ = w.Write([]byte(`{"items":[]}`))
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "ClusterQueue"})
	}))
	defer srv.Close()

	cc, err := k8sclient.NewChamberClientFromConfig(&rest.Config{
		Host:          srv.URL,
		ContentConfig: rest.ContentConfig{ContentType: "application/json"},
	}, nil)
	if err != nil {
		t.Fatalf("NewChamberClientFromConfig: %v", err)
	}
	cc.SetWorkloadNamespace("default")
	docs := []k8sruntime.Object{
		&kueuev1beta2.ClusterQueue{
			TypeMeta:   metav1.TypeMeta{APIVersion: "kueue.x-k8s.io/v1beta2", Kind: "ClusterQueue"},
			ObjectMeta: metav1.ObjectMeta{Name: "cq-wait"},
		},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()

	_, err = ApplyScenarioQueuesAndWait(ctx, cc, docs, ApplyScenarioQueuesOptions{Timeout: 30 * time.Second})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded on cancelled wait, got %v", err)
	}
}

// Regression test for mk29: MultiKueue Management Workloads deactivated via RequeuingLimitExceeded
// can retain Admitted=True alongside spec.active=false, Evicted=True (Deactivated*), empty
// clusterName, and Pending admissionChecks. pollWorkloadsDetailed must treat them as terminal so
// MultiKueue replay does not hang waiting for completion.
func TestPollWorkloadsDetailedMultiKueueDeactivatedLatchedAdmitted(t *testing.T) {
	mgr := newTestChamberWithServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"apiVersion": "kueue.x-k8s.io/v1beta2",
			"kind":       "WorkloadList",
			"items": []any{
				map[string]any{
					"metadata": map[string]any{
						"namespace": "mk-workloads",
						"name":      "jobset-js-stuck-never-ready-b2b6e",
						"ownerReferences": []any{
							map[string]any{"kind": "JobSet", "name": "js-stuck-never-ready"},
						},
					},
					"spec": map[string]any{"active": false},
					"status": map[string]any{
						"admissionChecks": []any{
							map[string]any{"name": "multikueue-ac", "state": "Pending"},
						},
						"conditions": []any{
							map[string]any{"type": "Admitted", "status": "True", "reason": "Admitted"},
							map[string]any{"type": "Evicted", "status": "True", "reason": "DeactivatedDueToRequeuingLimitExceeded"},
						},
					},
				},
			},
		})
	}))
	obs, err := pollWorkloadsDetailed(context.Background(), mgr, []string{"mk-workloads"}, false, 5*time.Second)
	if err != nil {
		t.Fatalf("pollWorkloadsDetailed: %v", err)
	}
	wk := [2]string{"mk-workloads", "jobset-js-stuck-never-ready-b2b6e"}
	if !obs.Finished[wk] {
		t.Fatalf("expected deactivated MultiKueue workload %v to be marked finished", wk)
	}

	prog := newClusterProgress([]string{"mk-workloads"}, nil)
	owner := OwnerKey{Namespace: "mk-workloads", Kind: "JobSet", Name: "js-stuck-never-ready"}
	prog.Submitted = append(prog.Submitted, owner)
	prog.Observe(obs.Finished, obs.WorkloadByOwner, obs.Present, time.Now())
	if !prog.AllDone() {
		t.Fatalf("expected clusterProgress.AllDone() == true after terminal MultiKueue deactivation")
	}
}
