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
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"k8s.io/client-go/rest"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
)

// Regression test for cli_build_docs F1: invoking chamber render from a CWD outside
// the repository succeeds with KUEUE_OPTIMIZER_ROOT and via executable-path discovery,
// and fails loudly (naming KUEUE_OPTIMIZER_ROOT) when unresolvable.
func TestChamberRenderOutsideRepoCWD(t *testing.T) {
	root := repoRootForTest(t)
	tmpCWD := t.TempDir()

	// 1. Subprocess binary inside <repo>/bin works from /tmp without KUEUE_OPTIMIZER_ROOT.
	binPath := filepath.Join(root, "bin", "kueue-optimizer-cwd-test")
	if runtime.GOOS == "windows" {
		binPath += ".exe"
	}
	t.Cleanup(func() { _ = os.Remove(binPath) })
	buildCmd := exec.Command("go", "build", "-o", binPath, ".")
	buildCmd.Dir = filepath.Join(root, "cmd", "kueue-optimizer")
	if out, err := buildCmd.CombinedOutput(); err != nil {
		t.Fatalf("build test binary: %v\n%s", err, out)
	}

	cmd := exec.Command(binPath, "chamber", "render", "--adhoc-only", "--namespace", "cwd-smoke")
	cmd.Dir = tmpCWD
	cmd.Env = append(os.Environ(), "KUEUE_OPTIMIZER_ROOT=", "KUBECONFIG=/dev/null")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("chamber render from outside repo CWD failed: %v\n%s", err, out)
	}
	if !strings.Contains(string(out), "kind: Deployment") {
		t.Fatalf("expected rendered YAML Deployments, got %d bytes", len(out))
	}

	// 2. Binary copied to an unrelated temp dir without KUEUE_OPTIMIZER_ROOT fails loudly.
	copiedBin := filepath.Join(tmpCWD, filepath.Base(binPath))
	rawBin, err := os.ReadFile(binPath)
	if err != nil {
		t.Fatalf("read built binary: %v", err)
	}
	if err := os.WriteFile(copiedBin, rawBin, 0o755); err != nil {
		t.Fatalf("write copied binary: %v", err)
	}
	failCmd := exec.Command(copiedBin, "chamber", "render", "--adhoc-only")
	failCmd.Dir = tmpCWD
	failCmd.Env = append(os.Environ(), "KUEUE_OPTIMIZER_ROOT=", "KUBECONFIG=/dev/null")
	failOut, failErr := failCmd.CombinedOutput()
	if failErr == nil {
		t.Fatalf("expected error when deploy/ cannot be resolved outside repo")
	}
	if !strings.Contains(string(failOut), "KUEUE_OPTIMIZER_ROOT") {
		t.Fatalf("expected actionable KUEUE_OPTIMIZER_ROOT hint in error, got: %s", failOut)
	}

	// 3. Same copied binary succeeds when KUEUE_OPTIMIZER_ROOT points to repo root.
	envCmd := exec.Command(copiedBin, "chamber", "render", "--adhoc-only")
	envCmd.Dir = tmpCWD
	envCmd.Env = append(os.Environ(), "KUEUE_OPTIMIZER_ROOT="+root, "KUBECONFIG=/dev/null")
	if envOut, envErr := envCmd.CombinedOutput(); envErr != nil {
		t.Fatalf("expected KUEUE_OPTIMIZER_ROOT to resolve deploy/: %v\n%s", envErr, envOut)
	}
}

// Regression test for demo_scenariogen P1-1: explicit --flag=false must NOT trigger
// ExplicitNoCleanup or ExplicitDryRun.
func TestBooleanNegationFlags(t *testing.T) {
	t.Run("demo_keep_false_with_cleanup_after", func(t *testing.T) {
		t.Setenv("NO_CLEANUP", "true")
		code, _, errOut := runCLI(t, "demo", "--keep=false", "--cleanup-after", "--dry-run")
		if code != 0 {
			t.Fatalf("expected exit 0 for --keep=false --cleanup-after --dry-run, got %d: %s", code, errOut)
		}
	})

	t.Run("demo_no_cleanup_false_with_cleanup_after", func(t *testing.T) {
		t.Setenv("NO_CLEANUP", "true")
		code, _, errOut := runCLI(t, "demo", "--no-cleanup=false", "--cleanup-after", "--dry-run")
		if code != 0 {
			t.Fatalf("expected exit 0 for --no-cleanup=false --cleanup-after --dry-run, got %d: %s", code, errOut)
		}
	})

	t.Run("testrunner_keep_false_overrides_no_cleanup_explicit", func(t *testing.T) {
		t.Setenv("NO_CLEANUP", "true")
		opts, _, _, err := parseTestrunnerArgs([]string{"--keep=false", "--cleanup-after"})
		if err != nil {
			t.Fatalf("parseTestrunnerArgs: %v", err)
		}
		if opts.NoCleanup || opts.NoCleanupExplicit {
			t.Fatalf("expected NoCleanup=false, Explicit=false for --keep=false, got (%v, %v)", opts.NoCleanup, opts.NoCleanupExplicit)
		}
	})

	t.Run("multikueue_demo_dry_run_false_overrides_env", func(t *testing.T) {
		t.Setenv("DRY_RUN", "true")
		// Pass invalid workers=0 so we hit validation (exit 2) instead of contacting a cluster,
		// AND separately check dry-run=true returns 0 with YAML preview.
		codeDry, outDry, errDry := runCLI(t, "multikueue-demo", "--dry-run=true")
		if codeDry != 0 || !strings.Contains(outDry, "MultiKueue") {
			t.Fatalf("expected --dry-run=true exit 0, got %d stderr=%s", codeDry, errDry)
		}
		// With --cleanup --dry-run=false and DRY_RUN=true, it must NOT print "[dry-run] Would tear down".
		codeNoDry, outNoDry, _ := runCLI(t, "multikueue-demo", "--cleanup", "--dry-run=false", "--workers", "0")
		if codeNoDry != 2 || strings.Contains(outNoDry, "[dry-run]") {
			t.Fatalf("expected validation error without dry-run preview, got code=%d out=%q", codeNoDry, outNoDry)
		}
	})
}

// Regression test for cli_build_docs F4: 1st interrupt cancels ctx gracefully; 2nd interrupt force-exits.
func TestInstallSignalHandlerTwoStage(t *testing.T) {
	sigCh := make(chan os.Signal, 2)
	var stderr bytes.Buffer
	var resetCalled atomic.Bool
	forceCodeCh := make(chan int, 1)

	ctx, _, firstSigCode, cleanup := installSignalHandler(
		context.Background(),
		sigCh,
		&stderr,
		func() {},
		func() { resetCalled.Store(true) },
		func(code int) { forceCodeCh <- code },
	)
	defer cleanup()

	sigCh <- syscall.SIGINT
	select {
	case <-ctx.Done():
	case <-time.After(time.Second):
		t.Fatalf("1st SIGINT did not cancel ctx")
	}
	if got := firstSigCode(); got != signalExitCode(syscall.SIGINT) {
		t.Fatalf("firstSigCode = %d, want %d", got, signalExitCode(syscall.SIGINT))
	}
	if !strings.Contains(stderr.String(), "press Ctrl-C again to force exit") {
		t.Fatalf("expected graceful stop hint on stderr, got %q", stderr.String())
	}
	if resetCalled.Load() {
		t.Fatalf("resetSignals should not run on 1st signal")
	}

	sigCh <- syscall.SIGTERM
	select {
	case fc := <-forceCodeCh:
		if fc != signalExitCode(syscall.SIGTERM) {
			t.Fatalf("2nd signal force-exit code = %d, want %d", fc, signalExitCode(syscall.SIGTERM))
		}
	case <-time.After(time.Second):
		t.Fatalf("2nd signal did not trigger force-exit callback")
	}
	if !resetCalled.Load() {
		t.Fatalf("expected resetSignals to be called on 2nd signal")
	}
}

type brokenPipeWriter struct{}

func (brokenPipeWriter) Write(_ []byte) (int, error) {
	return 0, syscall.EPIPE
}

// Regression test for cli_build_docs F5: broken stdout pipe returns exit 0 cleanly.
func TestBrokenStdoutPipeExitsZero(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("EPIPE test is Unix-specific")
	}
	var stderr bytes.Buffer
	code := run(context.Background(), []string{"--help"}, brokenPipeWriter{}, &stderr)
	if code != 0 {
		t.Fatalf("expected exit 0 on broken stdout pipe, got %d (stderr=%q)", code, stderr.String())
	}
}

// Regression test for cli_build_docs F8: apply-option streams >128KiB JSONL lines
// and writes atomically when --output == --base-infra.
func TestApplyOptionStreamingLongLineAndAtomicOverwrite(t *testing.T) {
	tmp := t.TempDir()
	basePath := filepath.Join(tmp, "infra.json")
	optDir := filepath.Join(tmp, "opt")
	if err := os.MkdirAll(optDir, 0o755); err != nil {
		t.Fatal(err)
	}

	bigPad := strings.Repeat("x", 150*1024)
	ev := map[string]any{
		"timestamp": "2026-01-01T00:00:00Z",
		"eventType": "New",
		"payload": map[string]any{
			"apiVersion": "kueue.x-k8s.io/v1beta2",
			"kind":       "ClusterQueue",
			"metadata":   map[string]any{"name": "cq-main", "uid": "uid-123", "annotations": map[string]any{"pad": bigPad}},
			"spec":       map[string]any{"queueingStrategy": "StrictFIFO"},
		},
	}
	rawEv, err := json.Marshal(ev)
	if err != nil {
		t.Fatal(err)
	}
	origContent := append(rawEv, '\n')
	if err := os.WriteFile(basePath, origContent, 0o644); err != nil {
		t.Fatal(err)
	}

	// First test an unmatched override with --output == --base-infra: original file must stay untouched!
	mustWriteFile(t, filepath.Join(optDir, "cq.yaml"), `apiVersion: kueue.x-k8s.io/v1beta2
kind: ClusterQueue
metadata:
  name: cq-nonexistent
spec:
  queueingStrategy: BestEffortFIFO
`, 0o644)
	code, _, errOut := runCLI(t, "apply-option", "--base-infra", basePath, "--option-dir", optDir, "--output", basePath)
	if code == 0 {
		t.Fatalf("expected unmatched override to fail")
	}
	afterFail, _ := os.ReadFile(basePath)
	if !bytes.Equal(afterFail, origContent) {
		t.Fatalf("atomic overwrite failed: baseline file was corrupted on error (stderr=%s)", errOut)
	}

	// Now write matching override and overwrite --base-infra in place.
	mustWriteFile(t, filepath.Join(optDir, "cq.yaml"), `apiVersion: kueue.x-k8s.io/v1beta2
kind: ClusterQueue
metadata:
  name: cq-main
spec:
  queueingStrategy: BestEffortFIFO
`, 0o644)
	code, out, errOut := runCLI(t, "apply-option", "--base-infra", basePath, "--option-dir", optDir, "--output", basePath)
	if code != 0 {
		t.Fatalf("apply-option failed (code=%d): %s", code, errOut)
	}
	if !strings.Contains(out, "(1 events)") {
		t.Fatalf("unexpected stdout: %s", out)
	}
	updated, err := os.ReadFile(basePath)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(updated), "BestEffortFIFO") || !strings.Contains(string(updated), "uid-123") {
		t.Fatalf("expected updated strategy and preserved uid in %s", string(updated))
	}
}

// Regression test for demo_scenariogen P3-12: verify gen-scenarios self-tests-multikueue usage typo is fixed.
func TestGenScenariosMultiKueueUsageTypoFixed(t *testing.T) {
	code, out, _ := runCLI(t, "gen-scenarios", "self-tests-multikueue", "--help")
	if code != 0 {
		t.Fatalf("expected exit 0, got %d", code)
	}
	if !strings.Contains(out, "gen-scenarios self-tests-multikueue [") {
		t.Fatalf("expected corrected usage line in help output, got:\n%s", out)
	}
}

func TestPass5CLIFixes(t *testing.T) {
	// 1. (Item 12a) Contradictory cleanup/watch flags must fail loudly in BOTH demo and multikueue-demo.
	conflictCases := []struct {
		name    string
		args    []string
		wantSub string
	}{
		{"demo_no_watch_cleanup_after", []string{"demo", "--no-watch", "--cleanup-after", "--dry-run"}, "--no-watch"},
		{"demo_watch_false_cleanup_after", []string{"demo", "--watch=false", "--cleanup-after", "--dry-run"}, "--no-watch"},
		{"mk_no_cleanup_cleanup_after", []string{"multikueue-demo", "--no-cleanup", "--cleanup-after", "--dry-run"}, "--no-cleanup"},
		{"mk_keep_cleanup_after", []string{"multikueue-demo", "--keep", "--cleanup-after", "--dry-run"}, "--no-cleanup"},
		{"mk_no_watch_cleanup_after", []string{"multikueue-demo", "--no-watch", "--cleanup-after", "--dry-run"}, "--no-watch"},
	}
	for _, tc := range conflictCases {
		t.Run(tc.name, func(t *testing.T) {
			code, _, errOut := runCLI(t, tc.args...)
			if code == 0 || !strings.Contains(errOut, tc.wantSub) {
				t.Errorf("%v: got code=%d stderr=%q, want non-zero containing %q", tc.args, code, errOut, tc.wantSub)
			}
		})
	}

	// 2. (Item 12b) registry status distinguishes 404 vs host API 403/500 and surfaces image-list errors.
	t.Run("registry_status_404_vs_403_vs_list_error", func(t *testing.T) {
		var mode atomic.Int32 // 0=404, 1=403, 2=Ready deployment (but registry HTTP catalog unreachable)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch mode.Load() {
			case 0:
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(`{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"NotFound","code":404,"message":"deployments.apps \"kwok-registry\" not found"}`))
			case 1:
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(`{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"Forbidden","code":403,"message":"forbidden"}`))
			case 2:
				if strings.HasSuffix(r.URL.Path, "/deployments/kwok-registry") {
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write([]byte(`{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":"kwok-registry","namespace":"ch-reg"},"status":{"readyReplicas":1}}`))
					return
				}
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write([]byte(`{"kind":"Status","apiVersion":"v1","status":"Failure","code":500,"message":"internal error"}`))
			}
		}))
		defer srv.Close()

		host, err := k8sclient.NewHostClientFromConfig(&rest.Config{Host: srv.URL})
		if err != nil {
			t.Fatal(err)
		}
		mgr, err := chamber.NewChamberManager(chamber.ChamberOptions{
			ChamberNamespace: "ch-reg",
			HostClient:       host,
			Out:              &bytes.Buffer{},
			ErrOut:           &bytes.Buffer{},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer mgr.Close()

		// 404 -> friendly "No per-chamber registry found" message + exit 1.
		mode.Store(0)
		var out0, err0 bytes.Buffer
		if code := runRegistryStatusWithManager(context.Background(), mgr, false, &out0, &err0); code != 1 || !strings.Contains(out0.String(), "No per-chamber registry found") {
			t.Errorf("404: code=%d stdout=%q stderr=%q", code, out0.String(), err0.String())
		}

		// 403 -> real error, NOT "No per-chamber registry found"!
		mode.Store(1)
		var out1, err1 bytes.Buffer
		if code := runRegistryStatusWithManager(context.Background(), mgr, false, &out1, &err1); code != 1 || strings.Contains(out1.String(), "No per-chamber registry found") || !strings.Contains(err1.String(), "forbidden") {
			t.Errorf("403: code=%d stdout=%q stderr=%q", code, out1.String(), err1.String())
		}

		// Ready deployment + broken catalog/port-forward -> non-zero exit + NOT "(empty)"!
		mode.Store(2)
		var out2, err2 bytes.Buffer
		ctxShort, cancelShort := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancelShort()
		if code := runRegistryStatusWithManager(ctxShort, mgr, false, &out2, &err2); code != 1 || strings.Contains(out2.String(), "(empty)") || !strings.Contains(err2.String(), "failed to list chamber registry images") {
			t.Errorf("list error: code=%d stdout=%q stderr=%q", code, out2.String(), err2.String())
		}
	})
}
