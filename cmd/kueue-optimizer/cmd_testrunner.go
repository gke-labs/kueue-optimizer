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
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"strings"

	"github.com/spf13/pflag"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/runner"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

const testrunnerUsageHeader = `kueue-optimizer testrunner — Replay a single-cluster or MultiKueue scraped scenario in chamber(s)

Usage:
  kueue-optimizer testrunner [scenario-dir] [flags]`

func buildTestrunnerFlagSet(opts *runner.TestrunnerOptions, useEnv bool) (*cliFlagSet, error) {
	if useEnv {
		*opts = runner.DefaultTestrunnerOptions()
		port, err := schema.EnvInt("LOCAL_APISERVER_PORT", schema.DefaultAPIServerPort)
		if err != nil {
			return nil, err
		}
		opts.Port = port
	} else {
		*opts = runner.DefaultTestrunnerOptionsWithEnv(nil)
	}

	fs := newFlagSet("testrunner")

	// Scenario inputs.
	fs.StringVarP(&opts.ScenarioDir, "scenario-dir", "d", opts.ScenarioDir,
		"Path to scraped test scenario directory (default: SCENARIO_DIR env or testscenarios/demo; alias: --test-dir)")
	fs.addAlias("test-dir", "scenario-dir")
	fs.StringVar(&opts.InfraFile, "infra-file", "",
		"Explicit path to infra.json (defaults to <scenario-dir>/infra.json)")
	fs.StringVar(&opts.WorkflowsFile, "workflows-file", "",
		"Explicit path to workflows.json (defaults to <scenario-dir>/workflows.json)")
	fs.StringVar(&opts.ExecutionTimeFile, "execution-time-file", "",
		"Explicit path to execution-time.json (defaults to <scenario-dir>/execution-time.json)")

	// Shared chamber & controller flags.
	bindSingleChamberCommonFlags(fs, singleChamberCommonTarget{
		namespace:         &opts.Namespace,
		workloadNamespace: &opts.WorkloadNamespace,
		qfs: queueingFairSharingTarget{
			queueingMode:          &opts.QueueingMode,
			fairSharing:           &opts.FairSharing,
			fairSharingStrategies: &opts.FairSharingStrategies,
			admissionFairSharing:  &opts.AdmissionFairSharing,
			afsUsageHalfLife:      &opts.AFSUsageHalfLife,
			afsSamplingInterval:   &opts.AFSSamplingInterval,
			afsResourceWeights:    &opts.AFSResourceWeights,
		},
		pauseImage:               &opts.PauseImage,
		scrapeInterval:           &opts.ScrapeInterval,
		scrapeIntervalUsage:      "Prometheus scrape interval (auto-selects 2s for replays <= 120s unless explicitly set)",
		port:                     &opts.Port,
		prometheusPort:           &opts.PrometheusPort,
		registryPort:             &opts.RegistryPort,
		registryMemoryLimit:      &opts.RegistryMemoryLimit,
		resourceProfile:          &opts.ResourceProfile,
		apiServerResourceProfile: &opts.APIServerResourceProfile,
		etcdResourceProfile:      &opts.EtcdResourceProfile,
		kueueResourceProfile:     &opts.KueueResourceProfile,
		kueueImage:               &opts.KueueImage,
		kueueBuildDir:            &opts.KueueBuildDir,
		kueueFeatureGates:        &opts.KueueFeatureGates,
		strictFeatureGates:       &opts.StrictFeatureGates,
		singlePod:                &opts.SinglePod,
		skipChamberDeploy:        &opts.SkipChamberDeploy,
		cleanup:                  &opts.Cleanup,
		cleanupWorkloads:         &opts.CleanupWorkloads,
		dryRun:                   &opts.DryRun,
	})

	// Replay, timing, duration, WFPR & queue rewrite flags.
	fs.Float64VarP(&opts.Speedup, "speedup", "s", opts.Speedup,
		"Time compression factor N (> 0): divides timestamp offsets and pod execution times by N (alias: --time-compression)")
	fs.addAlias("time-compression", "speedup")
	fs.StringVar(&opts.Duration, "duration", "",
		"Maximum wall-clock duration to run the test (e.g. '60s', '5m'; default: until completion; aliases: --run-duration, --max-run-seconds)")
	fs.addAlias("run-duration", "duration")
	fs.addAlias("max-run-seconds", "duration")
	fs.StringVar(&opts.StatusInterval, "status-interval", opts.StatusInterval,
		"Interval for printing periodic cluster & workflow status updates")
	fs.StringVar(&opts.DefaultExecSeconds, "default-exec-seconds", opts.DefaultExecSeconds,
		"Fallback pod execution time in seconds for workloads absent from execution-time.json")
	fs.StringVar(&opts.MissingDurationPolicy, "missing-duration-policy", opts.MissingDurationPolicy,
		"Policy for workflows missing from execution-time.json: impute, fallback, or error")
	addOptFloat64Flag(fs, &opts.InterruptedDurationMultiplier, "interrupted-duration-multiplier",
		"Multiplier (> 1.0) applied to PartialExecution duration for interrupted workloads (alias: --partial-duration-multiplier)")
	fs.addAlias("partial-duration-multiplier", "interrupted-duration-multiplier")
	fs.StringVar(&opts.InterruptedDurationOverride, "interrupted-duration-override", "",
		"Explicit uninterrupted execution duration for PartialExecution-only workloads ('45s', 'k=v,...', '@file.json'; alias: --true-duration-override)")
	fs.addAlias("true-duration-override", "interrupted-duration-override")

	addBoolOptFlag(fs, &opts.WaitForPodsReady, "wait-for-pods-ready",
		"Enable or disable Kueue waitForPodsReady (--no-wait-for-pods-ready sets DisableWaitForPodsReady=true)")
	fs.StringVar(&opts.WaitForPodsReadyTimeout, "wait-for-pods-ready-timeout", "",
		"Raw trace waitForPodsReady.timeout (scaled by 1/--speedup and clamped to --duration)")
	fs.StringVar(&opts.WaitForPodsReadyRecoveryTimeout, "wait-for-pods-ready-recovery-timeout", "",
		"Raw trace waitForPodsReady.recoveryTimeout after pod/node failure ('0s' disables)")
	fs.StringVar(&opts.WaitForPodsReadyUnscheduledTimeout, "wait-for-pods-ready-unscheduled-timeout", "",
		"Raw trace waitForPodsReady.unscheduledTimeout (enables WaitForPodsReadyUnscheduledTimeout=true)")
	addBoolOptFlag(fs, &opts.WaitForPodsReadyBlockAdmission, "wait-for-pods-ready-block-admission",
		"Configure waitForPodsReady.blockAdmission in Kueue controller config")
	fs.StringVar(&opts.WaitForPodsReadyRequeueTimestamp, "wait-for-pods-ready-requeue-timestamp", "",
		"Configure waitForPodsReady.requeuingStrategy.timestamp ('Eviction' or 'Creation')")
	addOptIntFlag(fs, &opts.WaitForPodsReadyBackoffLimit, "wait-for-pods-ready-backoff-limit", "",
		"Configure waitForPodsReady.requeuingStrategy.backoffLimitCount before deactivation")
	fs.StringVar(&opts.WaitForPodsReadyBackoffBase, "wait-for-pods-ready-backoff-base", "",
		"Raw trace waitForPodsReady.requeuingStrategy.backoffBaseSeconds (scaled by 1/--speedup)")
	fs.StringVar(&opts.WaitForPodsReadyBackoffMax, "wait-for-pods-ready-backoff-max", "",
		"Raw trace waitForPodsReady.requeuingStrategy.backoffMaxSeconds (scaled by 1/--speedup)")
	fs.StringVar(&opts.WaitForPodsReadyMinTimeout, "wait-for-pods-ready-min-timeout", opts.WaitForPodsReadyMinTimeout,
		fmt.Sprintf("Minimum wall-clock waitForPodsReady timeout floor after --speedup scaling (default: %gs)", chamber.DefaultWaitForPodsReadyMinWallSec))
	addBoolOptFlag(fs, &opts.WaitForPodsReadyCapToDuration, "wait-for-pods-ready-cap-to-duration",
		"Clamp scaled waitForPodsReady timeout to <= 50% of --duration when --duration is set (default: true)")

	fs.StringVar(&opts.InfinitePodDuration, "infinite-pod-duration", opts.InfinitePodDuration,
		"Execution duration for initial running pods at t0 without deletionTime")
	fs.StringVar(&opts.MinPodDuration, "min-pod-duration", opts.MinPodDuration,
		"Minimum KWOK pod execution duration after time compression")
	fs.StringVar(&opts.InitialWindow, "initial-window", opts.InitialWindow,
		"Window after t0 within which infra.json Pod 'New' events are treated as initial pods")
	addBoolPairFlag(fs, &opts.SkipInitialOffset, "skip-initial-offset", true,
		"Immediately jump timeline to the first post-t0 arrival/event (default: true; alias: --zero-first-offset)")
	fs.addBoolPairAlias("zero-first-offset", "skip-initial-offset")
	addBoolPairFlag(fs, &opts.WaitForCompletion, "wait-for-completion", true,
		"Wait for all submitted workflows to complete before finishing (default: true; alias: --watch)")
	fs.addBoolPairAlias("watch", "wait-for-completion")
	addBoolPairFlag(fs, &opts.MetricsReport, "metrics-report", true,
		"Run the Prometheus Kueue metrics report at the end of the scenario run (default: true)")
	bindCleanupTailFlags(fs, &opts.NoCleanup, &opts.CleanupAfter)
	fs.StringVar(&opts.InfraPodsNamespace, "infra-pods-namespace", opts.InfraPodsNamespace,
		"Dedicated Kueue-excluded namespace for Class 2 initial/unmanaged Pods")
	fs.BoolVar(&opts.CQFairSharingPreemption, "cq-fair-sharing-preemption", false,
		"Override scraped infra.json ClusterQueues to enable Preemption-Based Fair Sharing (alias: --override-cq-fair-sharing-preemption)")
	fs.addAlias("override-cq-fair-sharing-preemption", "cq-fair-sharing-preemption")
	fs.IntVar(&opts.DryRunLimit, "dry-run-limit", opts.DryRunLimit,
		"Number of sample Nodes, Initial Pods, and Workflows to print in --dry-run mode (0 = all)")

	// Live cluster-scraper flags.
	fs.StringVar(&opts.ScrapeOutputDir, "scrape-output-dir", opts.ScrapeOutputDir,
		"Directory where live cluster-scraper captures traces from chamber t0 to replay end")
	fs.StringVar(&opts.ScrapeIntervalSec, "scrape-interval-sec", opts.ScrapeIntervalSec,
		"Periodic reconciliation interval passed to cluster-scraper --interval")
	fs.BoolVar(&opts.ScrapeHashNames, "scrape-hash-names", false,
		"Pass --hash-names to cluster-scraper when --scrape-output-dir is set")
	fs.BoolVar(&opts.ScrapeFullAnonymization, "scrape-full-anonymization", false,
		"Pass --full-anonymization to cluster-scraper when --scrape-output-dir is set")
	fs.BoolVar(&opts.ScrapeStrictAnonymization, "scrape-strict-anonymization", false,
		"Pass --strict-anonymization (default-deny + class hashing + leak report) to cluster-scraper when --scrape-output-dir is set")
	fs.BoolVar(&opts.ScrapeHashAllLabels, "scrape-hash-all-labels", false,
		"Pass --hash-all-labels to cluster-scraper when --scrape-output-dir is set")
	fs.StringArrayVar(&opts.ScrapeAllowPlainLabels, "scrape-allow-plain-labels", nil,
		"Pass --allow-plain-labels to cluster-scraper (may be repeated)")
	fs.BoolVar(&opts.ScrapeHashLabelKeys, "scrape-hash-label-keys", false,
		"Pass --hash-label-keys to cluster-scraper when --scrape-output-dir is set")
	fs.StringVar(&opts.ScrapeDictionaryFile, "scrape-dictionary-file", "",
		"Path passed to cluster-scraper --dictionary-file (must lie outside --scrape-output-dir)")
	fs.StringVar(&opts.ScrapeLeakReportFile, "scrape-leak-report-file", "",
		"Optional path passed to cluster-scraper --leak-report-file when --scrape-output-dir is set")
	fs.StringVar(&opts.ScraperBin, "scraper-bin", opts.ScraperBin,
		"Path to compiled cluster-scraper binary used when --scrape-output-dir is set")

	// Per-arm Kueue pprof capture flags.
	fs.StringVar(&opts.PprofDir, "pprof-dir", opts.PprofDir,
		"Optional directory to collect steady-state Kueue pprof profiles (cpu, heap, allocs, goroutine) per arm")
	fs.StringVar(&opts.PprofDuration, "pprof-duration", opts.PprofDuration,
		"CPU pprof sampling duration during steady-state replay (default: 60s, clamped to replay duration)")
	fs.StringVar(&opts.PprofDelay, "pprof-delay", opts.PprofDelay,
		"Delay after replay t0 before starting steady-state pprof capture (default: auto up to 15s)")

	// MultiKueue-only flags.
	fs.StringVar(&opts.NamespacePrefix, "namespace-prefix", "",
		"Chamber namespace prefix when running a multi-cluster MultiKueue scenario directory")
	addOptIntFlag(fs, &opts.BasePort, "base-port", "",
		"Base localhost API-server port when running a MultiKueue scenario directory")
	addOptIntFlag(fs, &opts.BasePrometheusPort, "base-prometheus-port", "",
		"Base localhost Prometheus port for MultiKueue scenario (alias for --prometheus-port)")
	addOptIntFlag(fs, &opts.BaseRegistryPort, "base-registry-port", "",
		"Base localhost in-memory registry port for MultiKueue scenario (alias for --registry-port)")
	fs.StringVar(&opts.WorkerLostTimeout, "worker-lost-timeout", "",
		"Override Configuration.multiKueue.workerLostTimeout on MultiKueue manager (scaled by 1/--speedup)")
	fs.StringVar(&opts.MultiKueueGCInterval, "multikueue-gc-interval", "",
		"Override Configuration.multiKueue.gcInterval on MultiKueue manager (scaled by 1/--speedup)")
	fs.StringVar(&opts.MetricsJSONOut, "metrics-json-out", "",
		"Optional output path to save structured JSON metrics report (single-cluster and MultiKueue)")

	// Single-cluster extension flags.
	fs.StringArrayVar(&opts.Extensions, "extension", nil,
		"Repeatable path to a ChamberExtension YAML file (or dir containing extension.yaml)")
	fs.StringArrayVar(&opts.ExtensionImages, "extension-image", nil,
		"Repeatable [EXTENSION:]DEPLOYMENT[/CONTAINER]=IMAGE override for extension container images")

	// Execution mode flags (in-cluster chamber Pod by default; --local opts out to workstation execution).
	fs.StringVar(&opts.ExecutionMode, "execution-mode", opts.ExecutionMode,
		"Where to run the testrunner replay loop: 'in-cluster' (default, inside a chamber Pod with ephemeral emptyDir storage) or 'local'")
	fs.Bool("local", false, "Shorthand for --execution-mode=local (run replay locally over port-forwards)")
	fs.StringVar(&opts.RunnerImage, "runner-image", opts.RunnerImage,
		"Container image used for the in-cluster testrunner Pod (must include /bin/sh and tar)")
	fs.BoolVar(&opts.InClusterWorker, "in-cluster-worker", false, "Internal: execute replay inside the chamber testrunner Pod")
	fs.StringVar(&opts.InClusterConfigPath, "in-cluster-config", "", "Internal: path to staged worker-config.json inside /workspace")
	_ = fs.MarkHidden("in-cluster-worker")
	_ = fs.MarkHidden("in-cluster-config")

	return fs, nil
}

func parseTestrunnerArgs(args []string) (runner.TestrunnerOptions, *cliFlagSet, bool, error) {
	return parseTestrunnerArgsWithEnv(args, true)
}

func parseTestrunnerArgsWithEnv(args []string, useEnv bool) (runner.TestrunnerOptions, *cliFlagSet, bool, error) {
	var opts runner.TestrunnerOptions
	fs, err := buildTestrunnerFlagSet(&opts, useEnv)
	if err != nil {
		return opts, fs, false, err
	}
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return opts, fs, true, nil
		}
		return opts, fs, false, err
	}

	pos := fs.Args()
	if len(pos) > 1 {
		return opts, fs, false, fmt.Errorf("expected at most 1 positional scenario directory, got %d (%v)", len(pos), pos)
	}
	if len(pos) == 1 {
		opts.ScenarioDir = pos[0]
	}

	normProfile, err := validateChoice("--resource-profile", opts.ResourceProfile, schema.ValidResourceProfiles, true)
	if err != nil {
		return opts, fs, false, err
	}
	opts.ResourceProfile = normProfile

	if opts.APIServerResourceProfile, err = schema.NormalizeComponentResourceProfile(opts.APIServerResourceProfile, "--apiserver-resource-profile"); err != nil {
		return opts, fs, false, err
	}
	if opts.EtcdResourceProfile, err = schema.NormalizeComponentResourceProfile(opts.EtcdResourceProfile, "--etcd-resource-profile"); err != nil {
		return opts, fs, false, err
	}
	if opts.KueueResourceProfile, err = schema.NormalizeComponentResourceProfile(opts.KueueResourceProfile, "--kueue-resource-profile"); err != nil {
		return opts, fs, false, err
	}

	if localFlag, lErr := fs.GetBool("local"); lErr == nil && localFlag {
		if fs.Changed("execution-mode") && !strings.EqualFold(strings.TrimSpace(opts.ExecutionMode), runner.ExecutionModeLocal) {
			return opts, fs, false, fmt.Errorf("--local cannot be combined with --execution-mode=%s", opts.ExecutionMode)
		}
		opts.ExecutionMode = runner.ExecutionModeLocal
	}
	normExecMode, err := validateChoice("--execution-mode", opts.ExecutionMode, []string{runner.ExecutionModeInCluster, runner.ExecutionModeLocal}, true)
	if err != nil {
		return opts, fs, false, err
	}
	opts.ExecutionMode = normExecMode

	normPolicy, err := validateChoice("--missing-duration-policy", opts.MissingDurationPolicy, []string{"impute", "fallback", "error"}, false)
	if err != nil {
		return opts, fs, false, err
	}
	opts.MissingDurationPolicy = normPolicy

	if strings.TrimSpace(opts.WaitForPodsReadyRequeueTimestamp) != "" {
		normTS, err := validateChoice("--wait-for-pods-ready-requeue-timestamp", opts.WaitForPodsReadyRequeueTimestamp, []string{"Eviction", "Creation"}, false)
		if err != nil {
			return opts, fs, false, err
		}
		opts.WaitForPodsReadyRequeueTimestamp = normTS
	}

	opts.RawArgv = append([]string(nil), args...)
	opts.RawArgvParsedByCLI = true
	explicitNoCleanup := fs.Changed("no-cleanup") && opts.NoCleanup
	opts.NoCleanupExplicit = explicitNoCleanup
	waitChanged := fs.Changed("wait-for-completion") || fs.Changed("no-wait-for-completion")
	opts.WaitForCompletionExplicitFalse = waitChanged && !opts.WaitForCompletion
	if opts.CleanupAfter && !explicitNoCleanup {
		// Allow --cleanup-after to override NO_CLEANUP=true from the environment,
		// while still rejecting explicit CLI --cleanup-after + --no-cleanup/--keep.
		opts.NoCleanup = false
	}
	opts.ScrapeIntervalExplicit = fs.Changed("scrape-interval")
	if useEnv {
		opts.ScrapeIntervalExplicit = opts.ScrapeIntervalExplicit || strings.TrimSpace(os.Getenv(runner.ScrapeIntervalEnv)) != ""
	}
	return opts, fs, false, nil
}

// validateTestrunnerCLIArgs validates raw CLI flag tokens against the real testrunner flag parser
// without reading ambient environment variables.
// Used by `gen-scenarios self-tests-multikueue` to validate every scenario's spec.CmdFlags.
func validateTestrunnerCLIArgs(args []string) error {
	opts, fs, helpShown, err := parseTestrunnerArgsWithEnv(args, false)
	if err != nil {
		return err
	}
	if helpShown {
		return errors.New("help flag is not allowed in scenario cmd_flags")
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected positional arguments in scenario cmd_flags: %v", fs.Args())
	}
	if err := runner.ValidateTestrunnerFlagsWithOptions(opts, true, runner.ValidateTestrunnerFlagsOptions{
		SkipHashSaltEnvCheck: true,
	}); err != nil {
		return err
	}
	if strings.TrimSpace(opts.Duration) != "" {
		d, ok, dErr := schema.ParseDurationSeconds(opts.Duration)
		if dErr != nil {
			return fmt.Errorf("--duration: %w", dErr)
		}
		if ok && (math.IsNaN(d) || math.IsInf(d, 0) || d <= 0) {
			return fmt.Errorf("--duration must be finite and > 0 (got %q)", opts.Duration)
		}
	}
	return nil
}

func runTestrunnerCmd(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	opts, fs, helpShown, err := parseTestrunnerArgs(args)
	if helpShown {
		printFlagUsage(stdout, testrunnerUsageHeader, fs.FlagSet)
		return 0
	}
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 2
	}
	return runner.RunTestrunner(ctx, opts, stdout, stderr)
}
