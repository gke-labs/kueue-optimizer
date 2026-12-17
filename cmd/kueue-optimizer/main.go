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

// Command kueue-optimizer provides the unified Go CLI for chamber lifecycle,
// scenario replay, metrics reporting, synthetic demos, README generation,
// manifest transforms, scenario suite generation, and offline verification.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
)

const rootUsage = `kueue-optimizer — Unified CLI for isolated Kueue evaluation chambers

Usage:
  kueue-optimizer <subcommand> [flags] [args]

Subcommands:
  testrunner          Replay single-cluster or MultiKueue scraped scenarios in chambers
  chamber             Manage chamber manifests and lifecycle (render, apply, delete, cleanup, local-kubeconfig)
  registry            Manage per-chamber in-memory OCI image registry (status, stage, push, build-kueue, delete, gc, port-forward)
  metrics             Print single-chamber Kueue Prometheus catalog & saturation report
  multikueue-metrics  Aggregate Kueue Prometheus & saturation statistics across MultiKueue chambers
  demo                Run the synthetic single-chamber Kueue demo
  multikueue-demo     Run the synthetic 1-manager + N-worker MultiKueue federation demo
  scenario-readme     Generate or drift-check auto-generated scenario README.md summaries
  upstream-manifests  Transform upstream KWOK/Kueue/JobSet manifests and patch Kustomize namespaces
  gen-scenarios       Generate or drift-check deterministic scenario suites (sample-scrape, self-tests, self-tests-multikueue)
  apply-option        Merge staged option YAML overrides onto a baseline infra.json trace
  verify              Run offline manifest and E2E verification checks (kustomize, scraper-manifests, e2e-*)

Environment:
  KUEUE_OPTIMIZER_ROOT  Path to the kueue-optimizer repository root when invoking the binary outside the repo

Run 'kueue-optimizer <subcommand> --help' for subcommand-specific flags and usage.`

var rootSubcommands = map[string]subcommandHandler{
	"testrunner":         runTestrunnerCmd,
	"chamber":            runChamberCmd,
	"registry":           runRegistryCmd,
	"metrics":            runMetricsCmd,
	"multikueue-metrics": runMultiKueueMetricsCmd,
	"demo":               runDemoCmd,
	"multikueue-demo":    runMultiKueueDemoCmd,
	"scenario-readme":    runScenarioReadmeCmd,
	"upstream-manifests": runUpstreamManifestsCmd,
	"gen-scenarios":      runGenScenariosCmd,
	"apply-option":       runApplyOptionCmd,
	"verify":             runVerifyCmd,
}

var errBrokenStdoutPipe = errors.New("stdout pipe closed")

type pipeTrackingWriter struct {
	w      io.Writer
	broken atomic.Bool
	onPipe func()
	once   sync.Once
}

func newPipeTrackingWriter(w io.Writer, onPipe func()) *pipeTrackingWriter {
	return &pipeTrackingWriter{w: w, onPipe: onPipe}
}

func (p *pipeTrackingWriter) Write(b []byte) (int, error) {
	if p.broken.Load() {
		return 0, errBrokenStdoutPipe
	}
	n, err := p.w.Write(b)
	if err != nil && isBrokenPipeErr(err) {
		p.broken.Store(true)
		if p.onPipe != nil {
			p.once.Do(p.onPipe)
		}
		return n, err
	}
	return n, err
}

func (p *pipeTrackingWriter) BrokenPipe() bool {
	return p.broken.Load()
}

// installSignalHandler translates the 1st interrupt signal into graceful ctx
// cancellation and the 2nd interrupt signal into an immediate force-exit so a
// slow or stuck teardown never swallows a second Ctrl-C. Callers must invoke
// cleanup before exiting to stop signal delivery and release the watcher goroutine.
func installSignalHandler(
	parent context.Context,
	sigCh <-chan os.Signal,
	stderr io.Writer,
	stopNotify func(),
	resetSignals func(),
	onForceExit func(code int),
) (ctx context.Context, cancel context.CancelFunc, firstSigCode func() int, cleanup func()) {
	ctx, cancel = context.WithCancel(parent)
	done := make(chan struct{})
	var gotSigCode atomic.Int32

	go func() {
		select {
		case <-done:
			return
		case sig, ok := <-sigCh:
			if !ok {
				return
			}
			gotSigCode.Store(int32(signalExitCode(sig)))
			if stderr != nil {
				_, _ = fmt.Fprintln(stderr, "==> Stopping gracefully; press Ctrl-C again to force exit")
			}
			cancel()
		}

		// A second interrupt signal forces immediate termination while graceful teardown runs.
		select {
		case <-done:
			return
		case sig, ok := <-sigCh:
			if !ok {
				return
			}
			if resetSignals != nil {
				resetSignals()
			}
			if onForceExit != nil {
				onForceExit(signalExitCode(sig))
			}
		}
	}()

	var stopOnce sync.Once
	cleanup = func() {
		stopOnce.Do(func() {
			if stopNotify != nil {
				stopNotify()
			}
			close(done)
			cancel()
		})
	}
	firstSigCode = func() int {
		return int(gotSigCode.Load())
	}
	return ctx, cancel, firstSigCode, cleanup
}

func main() {
	ignoreSIGPIPE()

	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, interruptSignals...)
	ctx, _, firstSigCode, stopSignals := installSignalHandler(
		context.Background(),
		sigCh,
		os.Stderr,
		func() { signal.Stop(sigCh) },
		func() { signal.Reset(interruptSignals...) },
		os.Exit,
	)

	code := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stopSignals()
	if sigCode := firstSigCode(); sigCode >= 128 && code < 128 {
		code = sigCode
	}
	os.Exit(code)
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if stdout == nil {
		stdout = io.Discard
	}
	if stderr == nil {
		stderr = io.Discard
	}
	if ctx == nil {
		ctx = context.Background()
	}

	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()

	pw := newPipeTrackingWriter(stdout, cancelRun)
	code := dispatchSubcommand(runCtx, "subcommand", rootUsage, args, pw, stderr, rootSubcommands)
	if pw.BrokenPipe() && ctx.Err() == nil && code != 2 {
		return 0
	}
	return code
}
