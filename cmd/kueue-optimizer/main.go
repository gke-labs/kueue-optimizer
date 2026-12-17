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
	"fmt"
	"io"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
)

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP)
	defer signal.Stop(sigCh)

	var gotSig atomic.Int32
	go func() {
		sig, ok := <-sigCh
		if !ok {
			return
		}
		if s, ok := sig.(syscall.Signal); ok {
			gotSig.Store(int32(s))
		} else {
			gotSig.Store(int32(syscall.SIGINT))
		}
		cancel()
	}()

	code := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	if sigNum := int(gotSig.Load()); sigNum > 0 && code < 128 {
		code = 128 + sigNum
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

	if len(args) == 0 {
		printRootUsage(stderr)
		return 2
	}

	sub := args[0]
	rest := args[1:]

	switch sub {
	case "-h", "--help":
		printRootUsage(stdout)
		return 0
	case "help":
		if len(rest) > 0 {
			return run(ctx, append([]string{rest[0], "--help"}, rest[1:]...), stdout, stderr)
		}
		printRootUsage(stdout)
		return 0
	case "testrunner":
		return runTestrunnerCmd(ctx, rest, stdout, stderr)
	case "chamber":
		return runChamberCmd(ctx, rest, stdout, stderr)
	case "registry":
		return runRegistryCmd(ctx, rest, stdout, stderr)
	case "metrics":
		return runMetricsCmd(ctx, rest, stdout, stderr)
	case "multikueue-metrics":
		return runMultiKueueMetricsCmd(ctx, rest, stdout, stderr)
	case "demo":
		return runDemoCmd(ctx, rest, stdout, stderr)
	case "multikueue-demo":
		return runMultiKueueDemoCmd(ctx, rest, stdout, stderr)
	case "scenario-readme":
		return runScenarioReadmeCmd(ctx, rest, stdout, stderr)
	case "upstream-manifests":
		return runUpstreamManifestsCmd(ctx, rest, stdout, stderr)
	case "gen-scenarios":
		return runGenScenariosCmd(ctx, rest, stdout, stderr)
	case "apply-option":
		return runApplyOptionCmd(ctx, rest, stdout, stderr)
	case "verify":
		return runVerifyCmd(ctx, rest, stdout, stderr)
	default:
		fmt.Fprintf(stderr, "ERROR: unknown subcommand %q\n\n", sub)
		printRootUsage(stderr)
		return 2
	}
}

func printRootUsage(w io.Writer) {
	fmt.Fprint(w, `kueue-optimizer — Unified CLI for isolated Kueue evaluation chambers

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

Run 'kueue-optimizer <subcommand> --help' for subcommand-specific flags and usage.
`)
}
