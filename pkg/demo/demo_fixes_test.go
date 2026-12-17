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

package demo

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"k8s.io/utils/ptr"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/metrics"
)

func TestInvalidIntegerEnvVarsFailLoudly(t *testing.T) {
	t.Run("single_demo_rejects_bad_int_envs", func(t *testing.T) {
		cases := []struct {
			envKey string
			envVal string
		}{
			{"NODE_COUNT", "1O"},
			{"NODE_CPU", "four"},
			{"NODE_MEMORY_GB", "16Gi"},
			{"NODE_PODS", "abc"},
			{"JOBSET_COUNT", "20.5"},
			{"MIN_PODS", "x"},
			{"MAX_PODS", "y"},
			{"MIN_CPU", "z"},
			{"MAX_CPU", "bad"},
			{"MIN_MEM_GB", "bad"},
			{"MAX_MEM_GB", "bad"},
			{"LOCAL_APISERVER_PORT", "1645l"},
		}
		for _, tc := range cases {
			t.Run(tc.envKey, func(t *testing.T) {
				scrubDemoEnv(t)
				t.Setenv(tc.envKey, tc.envVal)
				opts := DefaultSingleDemoOptions()
				var out, errBuf bytes.Buffer
				rc := RunSingleDemo(context.Background(), opts, &out, &errBuf)
				if rc != 2 {
					t.Fatalf("RunSingleDemo(%s=%q) rc=%d, want 2 (stderr=%q)", tc.envKey, tc.envVal, rc, errBuf.String())
				}
				if !strings.Contains(errBuf.String(), tc.envKey) || !strings.Contains(errBuf.String(), "invalid integer") {
					t.Fatalf("stderr = %q, want invalid integer mentioning %s", errBuf.String(), tc.envKey)
				}
			})
		}
	})

	t.Run("single_demo_cleanup_rejects_bad_port_but_ignores_bad_geometry", func(t *testing.T) {
		scrubDemoEnv(t)
		t.Setenv("LOCAL_APISERVER_PORT", "1645l")
		opts := DefaultSingleDemoOptions()
		opts.Cleanup = true
		if _, err := ValidateSingleDemoOptions(opts); err == nil || !strings.Contains(err.Error(), "LOCAL_APISERVER_PORT") {
			t.Fatalf("expected LOCAL_APISERVER_PORT error in cleanup mode, got %v", err)
		}

		scrubDemoEnv(t)
		t.Setenv("NODE_COUNT", "not-a-number")
		optsGeom := DefaultSingleDemoOptions()
		optsGeom.Cleanup = true
		if _, err := ValidateSingleDemoOptions(optsGeom); err != nil {
			t.Fatalf("cleanup mode should not be blocked by bad NODE_COUNT, got %v", err)
		}
	})

	t.Run("multikueue_demo_rejects_bad_int_envs", func(t *testing.T) {
		for _, tc := range []struct {
			envKey string
			envVal string
		}{
			{"LOCAL_APISERVER_PORT", "1645l"},
			{"WORKER_COUNT", "three"},
			{"NODE_COUNT", "8x"},
			{"JOBSET_COUNT", "abc"},
		} {
			t.Run(tc.envKey, func(t *testing.T) {
				scrubDemoEnv(t)
				t.Setenv(tc.envKey, tc.envVal)
				opts := DefaultMultiKueueDemoOptions()
				var out, errBuf bytes.Buffer
				rc := RunMultiKueueDemo(context.Background(), opts, &out, &errBuf)
				if rc != 2 {
					t.Fatalf("RunMultiKueueDemo(%s=%q) rc=%d, want 2 (stderr=%q)", tc.envKey, tc.envVal, rc, errBuf.String())
				}
				if !strings.Contains(errBuf.String(), tc.envKey) || !strings.Contains(errBuf.String(), "invalid integer") {
					t.Fatalf("stderr = %q, want invalid integer mentioning %s", errBuf.String(), tc.envKey)
				}
			})
		}
	})

	t.Run("multikueue_cleanup_rejects_bad_port_and_worker_count_ignores_bad_geometry", func(t *testing.T) {
		for _, key := range []string{"LOCAL_APISERVER_PORT", "WORKER_COUNT"} {
			scrubDemoEnv(t)
			t.Setenv(key, "bad")
			opts := DefaultMultiKueueDemoOptions()
			opts.Cleanup = true
			if _, err := ValidateMultiKueueDemoOptions(opts); err == nil || !strings.Contains(err.Error(), key) {
				t.Fatalf("expected %s error in multikueue cleanup mode, got %v", key, err)
			}
		}

		scrubDemoEnv(t)
		t.Setenv("NODE_COUNT", "bad")
		opts := DefaultMultiKueueDemoOptions()
		opts.Cleanup = true
		opts.Workers = ptr.To(2)
		if _, err := ValidateMultiKueueDemoOptions(opts); err != nil {
			t.Fatalf("multikueue cleanup should not be blocked by bad NODE_COUNT, got %v", err)
		}
	})
}

func TestCleanupTimeoutScalingAndWithoutCancel(t *testing.T) {
	type ctxKey struct{}

	t.Run("multikueue_scaled_timeout_formula", func(t *testing.T) {
		if got := multiKueueCleanupTimeout(0); got != 60*time.Second {
			t.Fatalf("multiKueueCleanupTimeout(0) = %v, want 60s", got)
		}
		if got := multiKueueCleanupTimeout(3); got != 150*time.Second {
			t.Fatalf("multiKueueCleanupTimeout(3) = %v, want 150s", got)
		}
		if got := multiKueueCleanupTimeout(8); got != 300*time.Second {
			t.Fatalf("multiKueueCleanupTimeout(8) = %v, want 300s", got)
		}
	})

	t.Run("multikueue_cleanup_uses_without_cancel_and_scaled_deadline_on_ctrl_c", func(t *testing.T) {
		scrubDemoEnv(t)
		parentCtx, cancel := context.WithCancel(context.WithValue(context.Background(), ctxKey{}, "trace-123"))

		var (
			cleanupCtxErr     error
			cleanupCtxVal     any
			cleanupRemaining  time.Duration
			cleanupCalled     bool
			capturedOutWriter bool
		)

		opts := DefaultMultiKueueDemoOptions()
		opts.Workers = ptr.To(4)
		opts.JobSets = 1
		opts.Watch = true
		opts.hooks = &multiKueueRuntimeHooks{
			createFederation: func(topo *chamber.MultiKueueTopology, fOpts chamber.CreateMultiKueueFederationOptions) (*chamber.MultiKueueFederation, error) {
				if fOpts.ManagerOverrides != nil && len(fOpts.WorkerOverrides) == 4 {
					var probe chamber.ChamberOptions
					fOpts.ManagerOverrides(&probe)
					capturedOutWriter = probe.Out != nil && probe.ErrOut != nil
				}
				return chamber.CreateMultiKueueFederation(topo, fOpts)
			},
			deployFederation: func(context.Context, *chamber.MultiKueueFederation, chamber.DeployFederationOptions) (*chamber.FederationDeployResult, error) {
				return &chamber.FederationDeployResult{}, nil
			},
			configureFederation: func(context.Context, *chamber.MultiKueueFederation, chamber.ConfigureMultiKueueFederationOptions) (*chamber.MultiKueueConnectivityReport, error) {
				// Simulate Ctrl-C arriving mid-run.
				cancel()
				return nil, context.Canceled
			},
			cleanupChambers: func(cleanCtx context.Context, _ *chamber.MultiKueueFederation, onlyCreated bool) []string {
				cleanupCalled = true
				cleanupCtxErr = cleanCtx.Err()
				cleanupCtxVal = cleanCtx.Value(ctxKey{})
				if dl, ok := cleanCtx.Deadline(); ok {
					cleanupRemaining = time.Until(dl)
				}
				if !onlyCreated {
					t.Errorf("expected onlyCreated=true on interrupted run")
				}
				return nil
			},
		}

		var out, errBuf bytes.Buffer
		rc := RunMultiKueueDemo(parentCtx, opts, &out, &errBuf)
		if rc != 1 {
			t.Fatalf("expected rc=1 on cancelled run, got %d (stderr=%q)", rc, errBuf.String())
		}
		if !capturedOutWriter {
			t.Fatalf("expected federation creation to forward Out/ErrOut via overrides")
		}
		if !cleanupCalled {
			t.Fatalf("expected cleanupChambers to run after cancellation")
		}
		if cleanupCtxErr != nil {
			t.Fatalf("cleanupCtx must not be cancelled via parent cancel, got %v", cleanupCtxErr)
		}
		if cleanupCtxVal != "trace-123" {
			t.Fatalf("cleanupCtx lost parent context value: got %v, want trace-123", cleanupCtxVal)
		}
		// 4 workers => 60s + 4*30s = 180s.
		if cleanupRemaining < 170*time.Second || cleanupRemaining > 185*time.Second {
			t.Fatalf("cleanup deadline remaining = %v, want ~180s for 4 workers", cleanupRemaining)
		}
	})

	t.Run("single_demo_cleanup_uses_without_cancel_and_custom_timeout", func(t *testing.T) {
		scrubDemoEnv(t)
		parentCtx, cancel := context.WithCancel(context.WithValue(context.Background(), ctxKey{}, "single-456"))
		defer cancel()

		var (
			cleanErr error
			cleanVal any
			cleanRem time.Duration
			cleanRan bool
		)
		opts := DefaultSingleDemoOptions()
		opts.Nodes = 2
		opts.JobSets = 1
		opts.MinPods = 2
		opts.MaxPods = 2
		opts.CleanupTimeout = 123 * time.Second
		opts.hooks = &singleRuntimeHooks{
			commonDemoHooks: commonDemoHooks{
				waitForPromScrape: func(context.Context, *chamber.ChamberManager, float64) (int64, error) { return 200, nil },
				sleep:             func(context.Context, time.Duration) error { return nil },
				nowEpoch:          func() float64 { return 100.0 },
			},
			deployChamber:        func(context.Context, *chamber.ChamberManager, []map[string]any) error { return nil },
			ensureKWOKConnection: func(context.Context, *chamber.ChamberManager) (*k8sclient.ChamberClient, error) { return nil, nil },
			waitForCRDs:          func(context.Context, *k8sclient.ChamberClient) error { return nil },
			applyKWOKStages:      func(context.Context, *chamber.ChamberManager) error { return nil },
			clearWorkloadNS:      func(context.Context, *k8sclient.ChamberClient, string) error { return nil },
			syncKWOKNodes:        func(context.Context, *k8sclient.ChamberClient, []map[string]any) error { return nil },
			applyAndWaitQueues:   func(context.Context, *k8sclient.ChamberClient, []map[string]any) error { return nil },
			applyJobSets:         func(context.Context, *k8sclient.ChamberClient, []map[string]any) error { return nil },
			queryStatus: func(context.Context, *chamber.ChamberManager) chamber.ClusterStatusSnapshot {
				return chamber.ClusterStatusSnapshot{JobSetsComplete: 1, PodsSucceeded: 2, Reachable: true}
			},
			captureSnapshot: func(context.Context, *k8sclient.ChamberClient, float64) map[string]any { return nil },
			runSingleReport: func(_ context.Context, _ metrics.SingleChamberReportOptions, _ io.Writer) error {
				// Cancel parent right before deferred cleanup runs on successful path.
				cancel()
				return nil
			},
			cleanupChamber: func(cleanCtx context.Context, _ *chamber.ChamberManager) error {
				cleanRan = true
				cleanErr = cleanCtx.Err()
				cleanVal = cleanCtx.Value(ctxKey{})
				if dl, ok := cleanCtx.Deadline(); ok {
					cleanRem = time.Until(dl)
				}
				return nil
			},
		}

		var out, errBuf bytes.Buffer
		rc := RunSingleDemo(parentCtx, opts, &out, &errBuf)
		if rc != 0 {
			t.Fatalf("expected rc=0, got %d (stderr=%q)", rc, errBuf.String())
		}
		if !cleanRan || cleanErr != nil || cleanVal != "single-456" {
			t.Fatalf("cleanup state unexpected: ran=%v err=%v val=%v", cleanRan, cleanErr, cleanVal)
		}
		if cleanRem < 115*time.Second || cleanRem > 125*time.Second {
			t.Fatalf("cleanup remaining = %v, want ~123s", cleanRem)
		}
	})
}

func TestMultiKueueManagerUnreachablePreReconnectWatchTimeout(t *testing.T) {
	scrubDemoEnv(t)
	curTime := time.Unix(1000, 0)
	reconnected := false

	opts := DefaultMultiKueueDemoOptions()
	opts.Workers = ptr.To(1)
	opts.JobSets = 1
	opts.Watch = true
	opts.WatchTimeout = "30s"
	opts.hooks = &multiKueueRuntimeHooks{
		deployFederation: func(context.Context, *chamber.MultiKueueFederation, chamber.DeployFederationOptions) (*chamber.FederationDeployResult, error) {
			return &chamber.FederationDeployResult{}, nil
		},
		cleanupChambers: func(context.Context, *chamber.MultiKueueFederation, bool) []string { return nil },
		configureFederation: func(context.Context, *chamber.MultiKueueFederation, chamber.ConfigureMultiKueueFederationOptions) (*chamber.MultiKueueConnectivityReport, error) {
			return &chamber.MultiKueueConnectivityReport{AllReady: true}, nil
		},
		applyJobSets: func(context.Context, *chamber.ChamberManager, []map[string]any) error { return nil },
		queryStatus: func(context.Context, *chamber.MultiKueueFederation, chamber.QueryMultiKueueStatusOptions) chamber.MultiKueueStatus {
			curTime = curTime.Add(35 * time.Second)
			return chamber.MultiKueueStatus{ManagerStatus: chamber.ClusterStatusSnapshot{Reachable: false}}
		},
		reconnectChamber: func(context.Context, *chamber.ChamberManager) error {
			reconnected = true
			return errors.New("should not reconnect after watchTimeout")
		},
		now: func() time.Time { return curTime },
	}

	var out, errBuf bytes.Buffer
	rc := RunMultiKueueDemo(context.Background(), opts, &out, &errBuf)
	if rc != 1 {
		t.Fatalf("expected rc=1 on watch timeout, got %d", rc)
	}
	if reconnected {
		t.Fatalf("expected watchTimeout to abort before attempting reconnect")
	}
	if !strings.Contains(errBuf.String(), "timed out after 30s") || !strings.Contains(errBuf.String(), "unreachable") {
		t.Fatalf("unexpected stderr: %q", errBuf.String())
	}
}
