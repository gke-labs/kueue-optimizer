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
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"k8s.io/client-go/rest"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/runner"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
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

// Regression test: explicit --flag=false must NOT trigger NoCleanupExplicit.
func TestBooleanNegationFlags(t *testing.T) {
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

func TestRegistryStatusErrorClassification(t *testing.T) {
	// 1. (Item 12b) registry status distinguishes 404 vs host API 403/500 and surfaces image-list errors.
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

func TestRegistryStatusJSONAndTestrunnerCleanupFlags(t *testing.T) {
	// 1. (Item #18) registry status --json:
	//   (a) Never calls ListAllServices or prints plain-text WARN before JSON.
	//   (b) With readyReplicas == 0, skips pod-exec memory check and adopts chamber svc NodePort.
	t.Run("registry_status_json_no_cluster_list_and_unready_skips_exec", func(t *testing.T) {
		var listAllSvcCalls atomic.Int32
		var podExecOrListCalls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch {
			case r.URL.Path == "/api/v1/services":
				listAllSvcCalls.Add(1)
				w.WriteHeader(http.StatusForbidden)
			case r.URL.Path == "/apis/apps/v1/namespaces/ch-reg6/deployments/kwok-registry":
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":"kwok-registry","namespace":"ch-reg6"},"status":{"readyReplicas":0}}`))
			case r.URL.Path == "/api/v1/namespaces/ch-reg6/services/kwok-registry":
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Service","metadata":{"name":"kwok-registry","namespace":"ch-reg6"},"spec":{"ports":[{"port":5000,"nodePort":30555}]}}`))
			case strings.Contains(r.URL.Path, "/pods"):
				podExecOrListCalls.Add(1)
				w.WriteHeader(http.StatusInternalServerError)
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer srv.Close()

		host, err := k8sclient.NewHostClientFromConfig(&rest.Config{Host: srv.URL})
		if err != nil {
			t.Fatal(err)
		}
		mgr, err := chamber.NewChamberManager(chamber.ChamberOptions{
			ChamberNamespace: "ch-reg6",
			HostClient:       host,
			Out:              &bytes.Buffer{},
			ErrOut:           &bytes.Buffer{},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer mgr.Close()

		var outBuf, errBuf bytes.Buffer
		code := runRegistryStatusWithManager(context.Background(), mgr, true, &outBuf, &errBuf)
		if code != 0 {
			t.Fatalf("expected exit 0 for NotReady registry deployment, got %d (stdout=%q stderr=%q)", code, outBuf.String(), errBuf.String())
		}
		if errBuf.Len() != 0 {
			t.Errorf("expected empty stderr on JSON status, got %q", errBuf.String())
		}
		if listAllSvcCalls.Load() != 0 {
			t.Errorf("registry status called cluster-wide ListAllServices %d time(s), want 0", listAllSvcCalls.Load())
		}
		if podExecOrListCalls.Load() != 0 {
			t.Errorf("registry status queried/exec'd pods when readyReplicas==0 (%d call(s))", podExecOrListCalls.Load())
		}
		var parsed map[string]any
		if err := json.Unmarshal(outBuf.Bytes(), &parsed); err != nil {
			t.Fatalf("invalid JSON output: %v\nraw: %s", err, outBuf.String())
		}
		if parsed["running"] != false || parsed["node_port"] != float64(30555) {
			t.Errorf("unexpected JSON payload: %+v", parsed)
		}
	})

	// 2. (Item #18b) registry status --json with missing/bad KUBECONFIG emits valid JSON (no plain-text WARN/ERROR).
	t.Run("registry_status_json_invalid_kubeconfig", func(t *testing.T) {
		t.Setenv("KUBECONFIG", filepath.Join(t.TempDir(), "nonexistent.kubeconfig"))
		code, stdout, stderr := runCLI(t, "registry", "status", "--namespace", "ch-bad-kc", "--json")
		if code != 1 {
			t.Fatalf("expected exit 1, got %d (stdout=%q stderr=%q)", code, stdout, stderr)
		}
		var parsed map[string]any
		if err := json.Unmarshal([]byte(stdout), &parsed); err != nil {
			t.Fatalf("expected valid JSON on stdout when host client init fails, got err=%v stdout=%q stderr=%q", err, stdout, stderr)
		}
		if parsed["running"] != false || parsed["error"] == "" {
			t.Errorf("unexpected JSON error payload: %+v", parsed)
		}
	})

	// 3. (Items #17 & #19) testrunner CLI validation:
	//   - --duration 0 -> exit 2
	//   - --cleanup-after + --no-wait-for-completion / --no-watch -> exit 2
	//   - --no-cleanup --no-cleanup=false --cleanup-after -> accepted
	t.Run("testrunner_duration_and_cleanup_wait_flags", func(t *testing.T) {
		demoDir := filepath.Join(repoRootForTest(t), "testscenarios", "demo")
		for _, args := range [][]string{
			{"testrunner", demoDir, "--duration", "0", "--dry-run"},
			{"testrunner", demoDir, "--duration", "0s", "--dry-run"},
			{"testrunner", demoDir, "--run-duration", "0", "--dry-run"},
		} {
			code, _, stderr := runCLI(t, args...)
			if code != 2 || !strings.Contains(stderr, "--duration") {
				t.Errorf("args %v: expected exit 2 with --duration error, got code=%d stderr=%q", args, code, stderr)
			}
		}

		for _, args := range [][]string{
			{"testrunner", "--cleanup-after", "--no-wait-for-completion", "--dry-run"},
			{"testrunner", "--cleanup-after", "--no-watch", "--dry-run"},
			{"testrunner", "--cleanup-after", "--wait-for-completion=false", "--dry-run"},
		} {
			code, _, stderr := runCLI(t, args...)
			if code != 2 || !strings.Contains(stderr, "--cleanup-after") {
				t.Errorf("args %v: expected exit 2 with --cleanup-after conflict, got code=%d stderr=%q", args, code, stderr)
			}
		}

		opts, _, _, err := parseTestrunnerArgs([]string{"--no-cleanup", "--no-cleanup=false", "--cleanup-after"})
		if err != nil {
			t.Fatalf("parseTestrunnerArgs: %v", err)
		}
		if err := runner.ValidateTestrunnerFlags(opts, false); err != nil {
			t.Errorf("--no-cleanup --no-cleanup=false --cleanup-after wrongly rejected: %v", err)
		}
	})
}

func writeTestKubeconfig(t *testing.T, serverURL string) string {
	t.Helper()
	kcPath := filepath.Join(t.TempDir(), "kubeconfig")
	kc := "apiVersion: v1\nkind: Config\nclusters:\n- name: test\n  cluster:\n    server: " + serverURL + "\ncontexts:\n- name: test\n  context:\n    cluster: test\n    user: test\ncurrent-context: test\nusers:\n- name: test\n  user: {}\n"
	mustWriteFile(t, kcPath, kc, 0o600)
	return kcPath
}

func TestRegistryStatusJSONAndCLIEnvValidation(t *testing.T) {
	// 1. (#19) registry status refreshes EffectiveRegistryPort after ListChamberRegistryImages
	//    and keeps JSON stdout clean when constructed via runRegistryStatus.
	t.Run("registry_status_refreshes_port_after_listing", func(t *testing.T) {
		var svcNodePort atomic.Int32
		svcNodePort.Store(30511)
		var bumped atomic.Bool
		var mgrRef atomic.Pointer[chamber.ChamberManager]

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch {
			case r.URL.Path == "/apis/apps/v1/namespaces/ch-reg7/deployments/kwok-registry":
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":"kwok-registry","namespace":"ch-reg7"},"spec":{"selector":{"matchLabels":{"app":"kwok-registry"}}},"status":{"readyReplicas":1}}`))
			case r.URL.Path == "/api/v1/namespaces/ch-reg7/services/kwok-registry":
				w.WriteHeader(http.StatusOK)
				payload, _ := json.Marshal(map[string]any{
					"apiVersion": "v1",
					"kind":       "Service",
					"metadata":   map[string]any{"name": "kwok-registry", "namespace": "ch-reg7"},
					"spec": map[string]any{
						"selector": map[string]string{"app": "kwok-registry"},
						"ports":    []any{map[string]any{"port": 5000, "nodePort": svcNodePort.Load()}},
					},
				})
				_, _ = w.Write(payload)
			case strings.Contains(r.URL.Path, "/pods"):
				if bumped.CompareAndSwap(false, true) {
					svcNodePort.Store(30622)
					if m := mgrRef.Load(); m != nil {
						m.AdoptExistingRegistryNodePort(r.Context())
					}
				}
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write([]byte(`{"kind":"Status","apiVersion":"v1","status":"Failure","code":500,"message":"boom"}`))
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer srv.Close()

		host, err := k8sclient.NewHostClientFromConfig(&rest.Config{Host: srv.URL})
		if err != nil {
			t.Fatal(err)
		}
		mgr, err := chamber.NewChamberManager(chamber.ChamberOptions{
			ChamberNamespace: "ch-reg7",
			HostClient:       host,
			Out:              &bytes.Buffer{},
			ErrOut:           &bytes.Buffer{},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer mgr.Close()
		mgrRef.Store(mgr)

		ctxShort, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		var outBuf, errBuf bytes.Buffer
		_ = runRegistryStatusWithManager(ctxShort, mgr, true, &outBuf, &errBuf)
		var parsed map[string]any
		if err := json.Unmarshal(outBuf.Bytes(), &parsed); err != nil {
			t.Fatalf("invalid JSON output: %v\nraw: %s", err, outBuf.String())
		}
		if !bumped.Load() {
			t.Fatalf("expected mock /pods handler to trigger mid-flight NodePort update")
		}
		if parsed["node_port"] != float64(30622) || parsed["endpoint"] != "localhost:30622" {
			t.Errorf("expected refreshed port 30622 / localhost:30622, got %+v", parsed)
		}
	})

	t.Run("registry_status_json_stdout_clean_via_cli", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch r.URL.Path {
			case "/apis/apps/v1/namespaces/ch-reg7-cli/deployments/kwok-registry":
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":"kwok-registry","namespace":"ch-reg7-cli"},"status":{"readyReplicas":0}}`))
			case "/api/v1/namespaces/ch-reg7-cli/services/kwok-registry":
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Service","metadata":{"name":"kwok-registry","namespace":"ch-reg7-cli"},"spec":{"ports":[{"port":5000,"nodePort":30633}]}}`))
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer srv.Close()
		t.Setenv("KUBECONFIG", writeTestKubeconfig(t, srv.URL))

		code, stdout, stderr := runCLI(t, "registry", "status", "--namespace", "ch-reg7-cli", "--json")
		if code != 0 {
			t.Fatalf("expected exit 0, got %d (stdout=%q stderr=%q)", code, stdout, stderr)
		}
		var parsed map[string]any
		if err := json.Unmarshal([]byte(stdout), &parsed); err != nil {
			t.Fatalf("invalid JSON stdout: %v\nstdout=%q stderr=%q", err, stdout, stderr)
		}
		if parsed["node_port"] != float64(30633) || parsed["endpoint"] != "localhost:30633" {
			t.Errorf("unexpected payload: %+v", parsed)
		}
	})

	// 2. (#20) registry status --json emits structured JSON to stdout on early bind/parse/validation/init errors.
	t.Run("registry_status_json_early_errors", func(t *testing.T) {
		assertJSONErr := func(t *testing.T, wantCode int, wantNS string, args ...string) {
			t.Helper()
			code, stdout, stderr := runCLI(t, args...)
			if code != wantCode {
				t.Fatalf("args %v: got exit %d, want %d (stdout=%q stderr=%q)", args, code, wantCode, stdout, stderr)
			}
			if stderr != "" {
				t.Errorf("args %v: expected empty stderr in --json mode, got %q", args, stderr)
			}
			var parsed map[string]any
			if err := json.Unmarshal([]byte(stdout), &parsed); err != nil {
				t.Fatalf("args %v: invalid JSON stdout: %v (stdout=%q)", args, err, stdout)
			}
			if parsed["running"] != false {
				t.Errorf("args %v: expected running=false, got %+v", args, parsed)
			}
			if errStr, _ := parsed["error"].(string); errStr == "" {
				t.Errorf("args %v: expected non-empty error field, got %+v", args, parsed)
			}
			if wantNS != "" && parsed["namespace"] != wantNS {
				t.Errorf("args %v: namespace=%q, want %q", args, parsed["namespace"], wantNS)
			}
		}

		assertJSONErr(t, 2, "INVALID", "registry", "status", "--json", "--namespace", "INVALID")
		assertJSONErr(t, 2, "", "registry", "status", "--json=true", "--registry-port", "99")
		assertJSONErr(t, 2, "", "registry", "status", "--json", "--resource-profile", "bogus")
		assertJSONErr(t, 2, "hint-ns", "registry", "status", "--unknown-flag", "-n", "hint-ns", "--json")
		assertJSONErr(t, 2, "", "registry", "status", "unexpected-pos", "--json")

		t.Run("invalid_env_port", func(t *testing.T) {
			t.Setenv("LOCAL_APISERVER_PORT", "abc")
			assertJSONErr(t, 2, "env-err-ns", "registry", "status", "-nenv-err-ns", "--json")

			code, stdout, stderr := runCLI(t, "registry", "status", "--json=false")
			if code != 2 || stdout != "" || !strings.Contains(stderr, "ERROR:") {
				t.Errorf("--json=false: expected exit 2 plain stderr, got code=%d stdout=%q stderr=%q", code, stdout, stderr)
			}
		})

		t.Run("namespace_value_named_json_is_not_json_mode", func(t *testing.T) {
			code, stdout, stderr := runCLI(t, "registry", "status", "--namespace", "--json")
			if code != 2 || stdout != "" || !strings.Contains(stderr, "ERROR:") {
				t.Errorf("expected plain stderr for --namespace --json, got code=%d stdout=%q stderr=%q", code, stdout, stderr)
			}
		})

		t.Run("missing_repo_root", func(t *testing.T) {
			t.Chdir(t.TempDir())
			t.Setenv("KUEUE_OPTIMIZER_ROOT", "")
			assertJSONErr(t, 1, "ch-noroot", "registry", "status", "--namespace", "ch-noroot", "--json")
		})
	})

	// 3. registry port-forward uses AdoptExistingRegistryNodePort and never calls cluster-wide ListAllServices.
	t.Run("registry_port_forward_no_cluster_list", func(t *testing.T) {
		var listAllSvcCalls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch r.URL.Path {
			case "/api/v1/services":
				listAllSvcCalls.Add(1)
				w.WriteHeader(http.StatusForbidden)
			case "/api/v1/namespaces/ch-pf7/services/kwok-registry":
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Service","metadata":{"name":"kwok-registry","namespace":"ch-pf7"},"spec":{"ports":[{"port":5000,"nodePort":30644}]}}`))
			default:
				w.WriteHeader(http.StatusInternalServerError)
			}
		}))
		defer srv.Close()
		t.Setenv("KUBECONFIG", writeTestKubeconfig(t, srv.URL))

		ctxShort, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		defer cancel()
		var outBuf, errBuf bytes.Buffer
		_ = run(ctxShort, []string{"registry", "port-forward", "--namespace", "ch-pf7"}, &outBuf, &errBuf)
		if listAllSvcCalls.Load() != 0 {
			t.Errorf("registry port-forward called ListAllServices %d time(s), want 0", listAllSvcCalls.Load())
		}
		if !strings.Contains(outBuf.String(), "localhost:30644") {
			t.Errorf("expected adopted port localhost:30644 in stdout, got %q (stderr=%q)", outBuf.String(), errBuf.String())
		}
	})

	// 4. testrunner arity safety: --cleanup-after --metrics-json-out --no-watch treats --no-watch as a path value.
	t.Run("testrunner_arity_safe_metrics_json_out", func(t *testing.T) {
		args := []string{"--cleanup-after", "--metrics-json-out", "--no-watch"}
		opts, _, _, err := parseTestrunnerArgs(args)
		if err != nil {
			t.Fatalf("parseTestrunnerArgs: %v", err)
		}
		if !opts.RawArgvParsedByCLI || opts.MetricsJSONOut != "--no-watch" || !opts.WaitForCompletion || opts.WaitForCompletionExplicitFalse {
			t.Fatalf("unexpected parsed opts: parsed=%v metricsOut=%q wait=%v waitExplicitFalse=%v",
				opts.RawArgvParsedByCLI, opts.MetricsJSONOut, opts.WaitForCompletion, opts.WaitForCompletionExplicitFalse)
		}
		if err := validateTestrunnerCLIArgs(args); err != nil {
			t.Errorf("validateTestrunnerCLIArgs falsely rejected %v: %v", args, err)
		}
		demoDir := filepath.Join(repoRootForTest(t), "testscenarios", "demo")
		code, _, stderr := runCLI(t, "testrunner", demoDir, "--cleanup-after", "--metrics-json-out", "--no-watch", "--dry-run")
		if code != 0 {
			t.Errorf("expected exit 0 for --cleanup-after --metrics-json-out --no-watch --dry-run, got %d (stderr=%q)", code, stderr)
		}

		for _, bad := range [][]string{
			{"--speedup", "0"},
			{"--duration", "0"},
			{"--duration", "0s"},
			{"--cleanup-after", "--no-watch"},
			{"--extension", "ext.yaml"},
		} {
			if err := validateTestrunnerCLIArgs(bad); err == nil {
				t.Errorf("validateTestrunnerCLIArgs(%v) = nil, want error", bad)
			}
		}
	})

	// 5. metrics / multikueue-metrics flag validation returns exit 2 and supports --metrics-json-out alias.
	t.Run("metrics_exit_2_and_alias", func(t *testing.T) {
		code, _, stderr := runCLI(t, "metrics", "--namespace", "ch", "--start-epoch", "1", "--end-epoch", "2", "--jobset-count", "1", "--total-pods", "1", "--step", "0")
		if code != 2 || !strings.Contains(stderr, "step") {
			t.Errorf("metrics --step 0: got code=%d stderr=%q, want exit 2", code, stderr)
		}
		code, _, stderr = runCLI(t, "multikueue-metrics", "--start-epoch", "1", "--end-epoch", "2", "--step", "0", "--metrics-json-out", "/tmp/mk-out.json")
		if code != 2 || !strings.Contains(stderr, "step") {
			t.Errorf("multikueue-metrics --metrics-json-out --step 0: got code=%d stderr=%q, want exit 2", code, stderr)
		}
		code, _, stderr = runCLI(t, "multikueue-metrics", "--start-epoch", "1", "--end-epoch", "2", "--worker-namespaces", "")
		if code != 2 || !strings.Contains(stderr, "--worker-namespaces") {
			t.Errorf("multikueue-metrics --worker-namespaces '': got code=%d stderr=%q, want exit 2", code, stderr)
		}
	})
}

func TestMetricsCLIValidationAndNormalizedPorts(t *testing.T) {
	// 1. (#12) metrics and multikueue-metrics reject invalid epochs/query-end-epoch/step with exit 2
	//    while preserving valid query-end-epoch defaults, equality, greater-than, and contract clamping.
	t.Run("metrics_and_multikueue_metrics_exit_2_validation", func(t *testing.T) {
		type badCase struct {
			name    string
			args    []string
			wantSub string
		}
		baseMetrics := []string{"metrics", "--namespace", "ch", "--jobset-count", "1", "--total-pods", "1"}
		withMetrics := func(extra ...string) []string {
			return append(append([]string(nil), baseMetrics...), extra...)
		}
		withMK := func(extra ...string) []string {
			return append([]string{"multikueue-metrics"}, extra...)
		}

		badCases := []badCase{
			{"metrics_end_lt_start", withMetrics("--start-epoch", "20", "--end-epoch", "10"), "end_epoch"},
			{"metrics_start_nan", withMetrics("--start-epoch", "NaN", "--end-epoch", "10"), "start_epoch"},
			{"metrics_start_pos_inf", withMetrics("--start-epoch", "+Inf", "--end-epoch", "10"), "start_epoch"},
			{"metrics_start_neg_inf", withMetrics("--start-epoch=-Inf", "--end-epoch", "10"), "start_epoch"},
			{"metrics_end_nan", withMetrics("--start-epoch", "10", "--end-epoch", "NaN"), "end_epoch"},
			{"metrics_end_pos_inf", withMetrics("--start-epoch", "10", "--end-epoch", "+Inf"), "end_epoch"},
			{"metrics_end_neg_inf", withMetrics("--start-epoch", "10", "--end-epoch=-Inf"), "end_epoch"},
			{"metrics_query_end_nan", withMetrics("--start-epoch", "10", "--end-epoch", "20", "--query-end-epoch", "NaN"), "query_end_epoch"},
			{"metrics_query_end_pos_inf", withMetrics("--start-epoch", "10", "--end-epoch", "20", "--query-end-epoch", "+Inf"), "query_end_epoch"},
			{"metrics_query_end_neg_inf", withMetrics("--start-epoch", "10", "--end-epoch", "20", "--query-end-epoch=-Inf"), "query_end_epoch"},
			{"metrics_query_end_neg", withMetrics("--start-epoch", "10", "--end-epoch", "20", "--query-end-epoch=-1"), "query_end_epoch"},
			{"metrics_step_zero", withMetrics("--start-epoch", "10", "--end-epoch", "20", "--step", "0"), "step"},
			{"metrics_step_neg", withMetrics("--start-epoch", "10", "--end-epoch", "20", "--step=-1"), "step"},
			{"metrics_step_nan", withMetrics("--start-epoch", "10", "--end-epoch", "20", "--step", "NaN"), "step"},
			{"metrics_step_pos_inf", withMetrics("--start-epoch", "10", "--end-epoch", "20", "--step", "+Inf"), "step"},
			{"metrics_step_neg_inf", withMetrics("--start-epoch", "10", "--end-epoch", "20", "--step=-Inf"), "step"},

			{"mk_end_lt_start", withMK("--start-epoch", "20", "--end-epoch", "10"), "end_epoch"},
			{"mk_start_nan", withMK("--start-epoch", "NaN", "--end-epoch", "10"), "start_epoch"},
			{"mk_start_pos_inf", withMK("--start-epoch", "+Inf", "--end-epoch", "10"), "start_epoch"},
			{"mk_start_neg_inf", withMK("--start-epoch=-Inf", "--end-epoch", "10"), "start_epoch"},
			{"mk_end_nan", withMK("--start-epoch", "10", "--end-epoch", "NaN"), "end_epoch"},
			{"mk_end_pos_inf", withMK("--start-epoch", "10", "--end-epoch", "+Inf"), "end_epoch"},
			{"mk_end_neg_inf", withMK("--start-epoch", "10", "--end-epoch=-Inf"), "end_epoch"},
			{"mk_query_end_nan", withMK("--start-epoch", "10", "--end-epoch", "20", "--query-end-epoch", "NaN"), "query_end_epoch"},
			{"mk_query_end_pos_inf", withMK("--start-epoch", "10", "--end-epoch", "20", "--query-end-epoch", "+Inf"), "query_end_epoch"},
			{"mk_query_end_neg_inf", withMK("--start-epoch", "10", "--end-epoch", "20", "--query-end-epoch=-Inf"), "query_end_epoch"},
			{"mk_query_end_lt_end_int", withMK("--start-epoch", "10", "--end-epoch", "20", "--query-end-epoch", "19"), "query_end_epoch"},
			{"mk_query_end_lt_end_frac", withMK("--start-epoch", "10", "--end-epoch", "20", "--query-end-epoch", "19.5"), "query_end_epoch"},
			{"mk_query_end_lt_end_zero", withMK("--start-epoch", "10", "--end-epoch", "20", "--query-end-epoch", "0"), "query_end_epoch"},
			{"mk_query_end_lt_end_neg", withMK("--start-epoch", "10", "--end-epoch", "20", "--query-end-epoch=-1"), "query_end_epoch"},
			{"mk_step_zero", withMK("--start-epoch", "10", "--end-epoch", "20", "--step", "0"), "step"},
			{"mk_step_neg", withMK("--start-epoch", "10", "--end-epoch", "20", "--step=-1"), "step"},
			{"mk_step_nan", withMK("--start-epoch", "10", "--end-epoch", "20", "--step", "NaN"), "step"},
			{"mk_step_pos_inf", withMK("--start-epoch", "10", "--end-epoch", "20", "--step", "+Inf"), "step"},
			{"mk_step_neg_inf", withMK("--start-epoch", "10", "--end-epoch", "20", "--step=-Inf"), "step"},
		}
		for _, tc := range badCases {
			t.Run(tc.name, func(t *testing.T) {
				code, stdout, stderr := runCLI(t, tc.args...)
				if code != 2 || !strings.Contains(stderr, tc.wantSub) {
					t.Errorf("args %v: got code=%d stdout=%q stderr=%q, want exit 2 containing %q",
						tc.args, code, stdout, stderr, tc.wantSub)
				}
			})
		}

		// Valid cases run against an empty mock Prometheus server + snapshot JSON so exit 0
		// proves none are falsely rejected.
		promSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			if strings.HasSuffix(r.URL.Path, "/query_range") {
				_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[]}}`))
				return
			}
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[]}}`))
		}))
		defer promSrv.Close()
		snapPath := filepath.Join(t.TempDir(), "snap.json")
		mustWriteFile(t, snapPath, `{"nodes":[],"workloads":[]}`, 0o600)

		validCases := []struct {
			name string
			args []string
		}{
			{"metrics_omitted_query_end", withMetrics("--prometheus-url", promSrv.URL, "--cluster-snapshot-json", snapPath, "--start-epoch", "10", "--end-epoch", "20")},
			{"metrics_zero_query_end", withMetrics("--prometheus-url", promSrv.URL, "--cluster-snapshot-json", snapPath, "--start-epoch", "10", "--end-epoch", "20", "--query-end-epoch", "0")},
			{"metrics_equal_query_end", withMetrics("--prometheus-url", promSrv.URL, "--cluster-snapshot-json", snapPath, "--start-epoch", "10", "--end-epoch", "20", "--query-end-epoch", "20")},
			{"metrics_greater_query_end", withMetrics("--prometheus-url", promSrv.URL, "--cluster-snapshot-json", snapPath, "--start-epoch", "10", "--end-epoch", "20", "--query-end-epoch", "25")},
			{"metrics_clamped_query_end", withMetrics("--prometheus-url", promSrv.URL, "--cluster-snapshot-json", snapPath, "--start-epoch", "10", "--end-epoch", "20", "--query-end-epoch", "15")},
			{"metrics_equal_start_end", withMetrics("--prometheus-url", promSrv.URL, "--cluster-snapshot-json", snapPath, "--start-epoch", "20", "--end-epoch", "20")},
			{"mk_omitted_query_end", withMK("--manager-namespace", "", "--worker-namespaces", "w1", "--worker-prometheus-urls", promSrv.URL, "--worker-snapshot-jsons", snapPath, "--start-epoch", "10", "--end-epoch", "20")},
			{"mk_equal_query_end", withMK("--manager-namespace", "", "--worker-namespaces", "w1", "--worker-prometheus-urls", promSrv.URL, "--worker-snapshot-jsons", snapPath, "--start-epoch", "10", "--end-epoch", "20", "--query-end-epoch", "20")},
			{"mk_equal_frac_query_end", withMK("--manager-namespace", "", "--worker-namespaces", "w1", "--worker-prometheus-urls", promSrv.URL, "--worker-snapshot-jsons", snapPath, "--start-epoch", "10", "--end-epoch", "20.5", "--query-end-epoch", "20.5")},
			{"mk_greater_query_end", withMK("--manager-namespace", "", "--worker-namespaces", "w1", "--worker-prometheus-urls", promSrv.URL, "--worker-snapshot-jsons", snapPath, "--start-epoch", "10", "--end-epoch", "20", "--query-end-epoch", "25")},
			{"mk_zero_all_epochs", withMK("--manager-namespace", "", "--worker-namespaces", "w1", "--worker-prometheus-urls", promSrv.URL, "--worker-snapshot-jsons", snapPath, "--start-epoch", "0", "--end-epoch", "0", "--query-end-epoch", "0")},
			{"mk_equal_start_end", withMK("--manager-namespace", "", "--worker-namespaces", "w1", "--worker-prometheus-urls", promSrv.URL, "--worker-snapshot-jsons", snapPath, "--start-epoch", "20", "--end-epoch", "20")},
		}
		for _, tc := range validCases {
			t.Run(tc.name, func(t *testing.T) {
				code, _, stderr := runCLI(t, tc.args...)
				if code != 0 {
					t.Errorf("args %v: got code=%d stderr=%q, want exit 0", tc.args, code, stderr)
				}
			})
		}
	})

	// 2. (#13) validateTestrunnerCLIArgs ignores all ambient environment variables without mutating os env.
	t.Run("validate_testrunner_cli_args_ignores_ambient_env", func(t *testing.T) {
		tmp := t.TempDir()
		scrapeDir := filepath.Join(tmp, "scrape-out")
		outsideDict := filepath.Join(tmp, "dict.txt")
		insideDict := filepath.Join(scrapeDir, "dict.txt")

		poisonEnv := map[string]string{
			runner.HashSaltEnv:         "short",
			runner.ScrapeIntervalEnv:   "15s",
			"CLUSTER_SCRAPER_INTERVAL": "0",
			"CLEANUP":                  "true",
			"CLEANUP_WORKLOADS":        "true",
			"NO_CLEANUP":               "true",
			"DRY_RUN":                  "true",
			"LOCAL_APISERVER_PORT":     "not-an-int",
			"CHAMBER_RESOURCE_PROFILE": "bogus-profile",
			"SCRAPE_OUTPUT_DIR":        filepath.Join(tmp, "ambient-scrape"),
			"SCENARIO_DIR":             filepath.Join(tmp, "ambient-scenario"),
			"NAMESPACE":                "INVALID_NS",
			"WORKLOAD_NAMESPACE":       "INVALID_WL",
			"QUEUEING_MODE":            "BogusMode",
			"QUEUEING_STRATEGY":        "BogusStrategy",
			"FAIR_SHARING_STRATEGIES":  "BogusFS",
			"AFS_USAGE_HALF_LIFE":      "bogus",
			"AFS_SAMPLING_INTERVAL":    "bogus",
			"AFS_RESOURCE_WEIGHTS":     "bogus",
			"PAUSE_IMAGE":              "example.invalid/pause:ambient",
			"REGISTRY_MEMORY_LIMIT":    "not-a-qty",
			"KUEUE_IMAGE":              "example.invalid/kueue:ambient",
			"KUEUE_BUILD_DIR":          filepath.Join(tmp, "ambient-kueue"),
			"KUEUE_FEATURE_GATES":      "Bad=maybe",
			"INFRA_PODS_NAMESPACE":     "INVALID_INFRA",
			"CLUSTER_SCRAPER_BIN":      filepath.Join(tmp, "ambient-scraper"),
			"KUEUE_OPTIMIZER_ROOT":     filepath.Join(tmp, "missing-root"),
		}

		// Verify runner.DefaultTestrunnerOptionsWithEnv(nil) matches clean
		// runner.DefaultTestrunnerOptions (modulo root-derived paths when skipped)
		// when every testrunner env var is cleared.
		t.Run("matches_clean_runner_defaults", func(t *testing.T) {
			for k := range poisonEnv {
				t.Setenv(k, "")
			}
			want := runner.DefaultTestrunnerOptions()
			got := runner.DefaultTestrunnerOptionsWithEnv(nil)
			if got.RootDir == "" {
				want.ScenarioDir = filepath.Join("testscenarios", "demo")
				want.ScraperBin = "cluster-scraper"
				want.RootDir = ""
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("runner.DefaultTestrunnerOptionsWithEnv(nil) drifted from runner.DefaultTestrunnerOptions:\ngot:  %+v\nwant: %+v", got, want)
			}
		})

		for k, v := range poisonEnv {
			t.Setenv(k, v)
		}

		opts, _, helpShown, err := parseTestrunnerArgsWithEnv(nil, false)
		if err != nil || helpShown {
			t.Fatalf("parseTestrunnerArgsWithEnv(nil, false): help=%v err=%v", helpShown, err)
		}
		if opts.ScrapeIntervalExplicit || opts.Port != schema.DefaultAPIServerPort || opts.Cleanup ||
			opts.CleanupWorkloads || opts.NoCleanup || opts.ScrapeIntervalSec != "30s" ||
			opts.ResourceProfile != schema.DefaultResourceProfile || opts.ScrapeOutputDir != "" {
			t.Fatalf("ambient env leaked into isolated parsed opts: %+v", opts)
		}

		validArgs := [][]string{
			{},
			{"--speedup", "2", "--no-skip-initial-offset", "--scrape-output-dir", scrapeDir, "--scrape-hash-names"},
			{"--scrape-output-dir", scrapeDir, "--scrape-full-anonymization", "--scrape-hash-all-labels", "--scrape-allow-plain-labels", "app", "--scrape-hash-label-keys", "--scrape-dictionary-file", outsideDict},
			{"--cleanup-workloads"},
			{"--cleanup-after"},
		}
		for _, args := range validArgs {
			if err := validateTestrunnerCLIArgs(args); err != nil {
				t.Errorf("validateTestrunnerCLIArgs(%v) rejected valid args under poisoned env: %v", args, err)
			}
		}

		invalidArgs := []struct {
			args    []string
			wantSub string
		}{
			{[]string{"--speedup", "-1"}, "--speedup"},
			{[]string{"--speedup", "0"}, "--speedup"},
			{[]string{"--scrape-interval-sec", "0"}, "--scrape-interval-sec"},
			{[]string{"--scrape-interval-sec", "-5s"}, "--scrape-interval-sec"},
			{[]string{"--scrape-dictionary-file", outsideDict}, "requires --scrape-output-dir"},
			{[]string{"--scrape-output-dir", scrapeDir, "--scrape-hash-all-labels"}, "require --scrape-hash-names"},
			{[]string{"--scrape-output-dir", scrapeDir, "--scrape-hash-names", "--scrape-dictionary-file", insideDict}, "must not reside inside --scrape-output-dir"},
			{[]string{"--scrape-output-dir", scrapeDir, "--scrape-hash-names", "--extension", "ext.yaml"}, "--extension"},
			{[]string{"--cleanup-after", "--no-watch"}, "--cleanup-after"},
			{[]string{"unexpected-scenario-dir"}, "unexpected positional arguments"},
		}
		for _, tc := range invalidArgs {
			err := validateTestrunnerCLIArgs(tc.args)
			if err == nil || !strings.Contains(err.Error(), tc.wantSub) {
				t.Errorf("validateTestrunnerCLIArgs(%v) = %v under poisoned env, want error containing %q", tc.args, err, tc.wantSub)
			}
		}

		// Confirm process environment was not mutated.
		if got := os.Getenv(runner.HashSaltEnv); got != "short" {
			t.Errorf("%s was mutated to %q, want %q", runner.HashSaltEnv, got, "short")
		}
	})

	// 3. (#14) chamber local-kubeconfig prints the normalized API server port (16443) when port is 0.
	t.Run("chamber_local_kubeconfig_prints_normalized_port", func(t *testing.T) {
		pkiData := make(map[string][]byte, len(schema.PKIRequiredKeys))
		for _, k := range schema.PKIRequiredKeys {
			pkiData[k] = []byte("dummy-" + k)
		}
		pkiData["kubeconfig"] = []byte("apiVersion: v1\nkind: Config\nclusters:\n- name: kwok\n  cluster:\n    server: https://kwok-kube-apiserver:6443\n")
		secretJSON, err := json.Marshal(map[string]any{
			"apiVersion": "v1",
			"kind":       "Secret",
			"metadata":   map[string]any{"name": schema.PKISecretName, "namespace": "ch-kc8"},
			"data":       pkiData,
		})
		if err != nil {
			t.Fatal(err)
		}

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			if r.URL.Path == "/api/v1/namespaces/ch-kc8/secrets/"+schema.PKISecretName {
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(secretJSON)
				return
			}
			w.WriteHeader(http.StatusNotFound)
		}))
		defer srv.Close()

		t.Setenv("KUBECONFIG", writeTestKubeconfig(t, srv.URL))
		t.Setenv("LOCAL_PROMETHEUS_PORT", "")
		t.Setenv("LOCAL_REGISTRY_PORT", "")
		t.Setenv("LOCAL_APISERVER_PORT", "")

		checkCase := func(t *testing.T, wantServer string, args ...string) {
			t.Helper()
			outPath := filepath.Join(t.TempDir(), "kwok.kubeconfig")
			fullArgs := append([]string{"chamber", "local-kubeconfig", "--namespace", "ch-kc8", "--out", outPath}, args...)
			code, stdout, stderr := runCLI(t, fullArgs...)
			if code != 0 {
				t.Fatalf("args %v: got code=%d stdout=%q stderr=%q, want exit 0", fullArgs, code, stdout, stderr)
			}
			if !strings.Contains(stdout, wantServer) || strings.Contains(stdout, ":0") {
				t.Errorf("stdout = %q, want %q and no ':0'", stdout, wantServer)
			}
			raw, err := os.ReadFile(outPath)
			if err != nil {
				t.Fatalf("read %s: %v", outPath, err)
			}
			if !strings.Contains(string(raw), wantServer) || strings.Contains(string(raw), ":0") {
				t.Errorf("kubeconfig = %q, want %q and no ':0'", string(raw), wantServer)
			}
		}

		t.Run("flag_port_zero", func(t *testing.T) {
			checkCase(t, "https://127.0.0.1:16443", "--port", "0")
		})
		t.Run("env_port_zero", func(t *testing.T) {
			t.Setenv("LOCAL_APISERVER_PORT", "0")
			checkCase(t, "https://127.0.0.1:16443")
		})
		t.Run("explicit_nonzero_port", func(t *testing.T) {
			checkCase(t, "https://127.0.0.1:16455", "--port", "16455")
		})
	})
}

func TestCLITCPPortValidationAndLiveRegistryNodePortAdoption(t *testing.T) {
	// 1. (#14) chamber local-kubeconfig, chamber render, and registry subcommands reject
	//    out-of-range TCP ports (and invalid LOCAL_PROMETHEUS_PORT) upfront with exit 2.
	t.Run("invalid_tcp_ports_exit_2", func(t *testing.T) {
		t.Setenv("KUBECONFIG", "/dev/null")
		t.Setenv("LOCAL_APISERVER_PORT", "")
		t.Setenv("LOCAL_PROMETHEUS_PORT", "")
		t.Setenv("LOCAL_REGISTRY_PORT", "")

		for _, tc := range []struct {
			name    string
			args    []string
			wantSub string
		}{
			{"local_kubeconfig_neg", []string{"chamber", "local-kubeconfig", "--port", "-1"}, "1..65535"},
			{"local_kubeconfig_high", []string{"chamber", "local-kubeconfig", "--port", "70000"}, "1..65535"},
			{"chamber_render_neg", []string{"chamber", "render", "--adhoc-only", "--port", "-1"}, "1..65535"},
			{"chamber_render_high", []string{"chamber", "render", "--adhoc-only", "--port", "70000"}, "1..65535"},
			{"registry_status_neg", []string{"registry", "status", "--port", "-1"}, "1..65535"},
			{"registry_status_high", []string{"registry", "status", "--port", "70000"}, "1..65535"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				code, stdout, stderr := runCLI(t, tc.args...)
				if code != 2 || !strings.Contains(stderr, tc.wantSub) {
					t.Errorf("args %v: got code=%d stdout=%q stderr=%q, want exit 2 containing %q", tc.args, code, stdout, stderr, tc.wantSub)
				}
			})
		}

		t.Run("registry_status_json_invalid_port", func(t *testing.T) {
			code, stdout, stderr := runCLI(t, "registry", "status", "--json", "--port", "70000")
			if code != 2 || stderr != "" {
				t.Fatalf("got code=%d stdout=%q stderr=%q, want exit 2 with empty stderr", code, stdout, stderr)
			}
			var parsed map[string]any
			if err := json.Unmarshal([]byte(stdout), &parsed); err != nil {
				t.Fatalf("invalid JSON stdout: %v (%q)", err, stdout)
			}
			if errMsg, _ := parsed["error"].(string); !strings.Contains(errMsg, "1..65535") {
				t.Errorf("expected TCP range error in JSON payload, got %+v", parsed)
			}
		})

		t.Run("invalid_local_prometheus_port_env", func(t *testing.T) {
			t.Setenv("LOCAL_PROMETHEUS_PORT", "70000")
			for _, args := range [][]string{
				{"chamber", "local-kubeconfig"},
				{"chamber", "render", "--adhoc-only"},
			} {
				code, _, stderr := runCLI(t, args...)
				if code != 2 || !strings.Contains(stderr, "1..65535") {
					t.Errorf("args %v: got code=%d stderr=%q, want exit 2 containing 1..65535", args, code, stderr)
				}
			}
		})
	})

	// 2. (#15) registry status, port-forward, delete, push, and build-kueue adopt a live
	//    svc/kwok-registry NodePort (30777) over --registry-port 30888 without calling
	//    cluster-wide ListAllServices (which returns 403).
	t.Run("registry_adopts_live_nodeport_over_flag_and_403_list", func(t *testing.T) {
		var listAllSvcCalls atomic.Int32
		var getSvcCalls atomic.Int32
		var readyReplicas atomic.Int32

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch r.URL.Path {
			case "/api/v1/services":
				listAllSvcCalls.Add(1)
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(`{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"Forbidden","code":403,"message":"forbidden"}`))
			case "/apis/apps/v1/namespaces/ch-reg9/deployments/kwok-registry":
				w.WriteHeader(http.StatusOK)
				payload, _ := json.Marshal(map[string]any{
					"apiVersion": "apps/v1",
					"kind":       "Deployment",
					"metadata":   map[string]any{"name": "kwok-registry", "namespace": "ch-reg9"},
					"status":     map[string]any{"readyReplicas": readyReplicas.Load()},
				})
				_, _ = w.Write(payload)
			case "/api/v1/namespaces/ch-reg9/services/kwok-registry":
				getSvcCalls.Add(1)
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Service","metadata":{"name":"kwok-registry","namespace":"ch-reg9"},"spec":{"selector":{"app":"kwok-registry"},"ports":[{"port":5000,"nodePort":30777}]}}`))
			default:
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write([]byte(`{"kind":"Status","apiVersion":"v1","status":"Failure","code":500,"message":"boom"}`))
			}
		}))
		defer srv.Close()
		t.Setenv("KUBECONFIG", writeTestKubeconfig(t, srv.URL))
		t.Setenv("LOCAL_APISERVER_PORT", "")
		t.Setenv("LOCAL_PROMETHEUS_PORT", "")
		t.Setenv("LOCAL_REGISTRY_PORT", "")

		t.Run("status", func(t *testing.T) {
			listAllSvcCalls.Store(0)
			getSvcCalls.Store(0)
			readyReplicas.Store(0)
			code, stdout, stderr := runCLI(t, "registry", "status", "--namespace", "ch-reg9", "--registry-port", "30888", "--json")
			if code != 0 {
				t.Fatalf("expected exit 0, got %d (stdout=%q stderr=%q)", code, stdout, stderr)
			}
			if listAllSvcCalls.Load() != 0 || getSvcCalls.Load() == 0 {
				t.Errorf("listAllSvcCalls=%d getSvcCalls=%d, want 0 and >=1", listAllSvcCalls.Load(), getSvcCalls.Load())
			}
			var parsed map[string]any
			if err := json.Unmarshal([]byte(stdout), &parsed); err != nil {
				t.Fatalf("invalid JSON stdout: %v (stdout=%q)", err, stdout)
			}
			if parsed["node_port"] != float64(30777) || parsed["endpoint"] != "localhost:30777" {
				t.Errorf("expected adopted port 30777, got %+v", parsed)
			}
		})

		t.Run("port_forward", func(t *testing.T) {
			listAllSvcCalls.Store(0)
			getSvcCalls.Store(0)
			ctxShort, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			defer cancel()
			var outBuf, errBuf bytes.Buffer
			_ = run(ctxShort, []string{"registry", "port-forward", "--namespace", "ch-reg9", "--registry-port", "30888"}, &outBuf, &errBuf)
			if listAllSvcCalls.Load() != 0 || getSvcCalls.Load() == 0 {
				t.Errorf("listAllSvcCalls=%d getSvcCalls=%d, want 0 and >=1", listAllSvcCalls.Load(), getSvcCalls.Load())
			}
			if !strings.Contains(outBuf.String(), "localhost:30777") || strings.Contains(outBuf.String(), "30888") {
				t.Errorf("expected adopted port localhost:30777 (not 30888), got stdout=%q stderr=%q", outBuf.String(), errBuf.String())
			}
		})

		// Occupy 127.0.0.1:30777 so EnsureRegistryConnection fails deterministically on
		// WaitLocalhostPortFree with an error naming the exact adopted port.
		if ln, err := net.Listen("tcp", "127.0.0.1:30777"); err == nil {
			defer ln.Close()
		}
		readyReplicas.Store(1)

		assertAdopts30777 := func(t *testing.T, args ...string) {
			t.Helper()
			listAllSvcCalls.Store(0)
			getSvcCalls.Store(0)
			ctxShort, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			var outBuf, errBuf bytes.Buffer
			code := run(ctxShort, args, &outBuf, &errBuf)
			if code != 1 {
				t.Fatalf("args %v: expected exit 1, got %d (stdout=%q stderr=%q)", args, code, outBuf.String(), errBuf.String())
			}
			if listAllSvcCalls.Load() != 0 || getSvcCalls.Load() == 0 {
				t.Errorf("args %v: listAllSvcCalls=%d getSvcCalls=%d, want 0 and >=1", args, listAllSvcCalls.Load(), getSvcCalls.Load())
			}
			if !strings.Contains(errBuf.String(), "127.0.0.1:30777") || strings.Contains(errBuf.String(), "30888") {
				t.Errorf("args %v: expected stderr naming adopted 127.0.0.1:30777 (not 30888), got %q", args, errBuf.String())
			}
		}

		t.Run("delete", func(t *testing.T) {
			assertAdopts30777(t, "registry", "delete", "kueue:v1", "--namespace", "ch-reg9", "--registry-port", "30888", "--no-gc")
		})

		if runtime.GOOS != "windows" {
			binDir := t.TempDir()
			mustWriteFile(t, filepath.Join(binDir, "docker"), "#!/bin/sh\nexit 0\n", 0o755)
			t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))
			t.Run("push", func(t *testing.T) {
				assertAdopts30777(t, "registry", "push", "local/kueue:dev", "--namespace", "ch-reg9", "--registry-port", "30888")
			})
			t.Run("build_kueue", func(t *testing.T) {
				assertAdopts30777(t, "registry", "build-kueue", t.TempDir(), "--namespace", "ch-reg9", "--registry-port", "30888")
			})
		}
	})
}
