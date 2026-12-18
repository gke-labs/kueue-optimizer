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
	"context"
	"fmt"
	"io"
	"maps"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// shorthandPositionalFlags maps the 11 bare positional shorthand tokens accepted
// by the single-chamber demo CLI to their canonical flag forms.
var shorthandPositionalFlags = map[string]string{
	"strict-fifo":       "--strict-fifo",
	"best-effort":       "--best-effort",
	"best-effort-fifo":  "--best-effort-fifo",
	"no-watch":          "--no-watch",
	"no-cleanup":        "--no-cleanup",
	"keep":              "--keep",
	"cleanup-after":     "--cleanup-after",
	"cleanup":           "--cleanup",
	"clean":             "--clean",
	"cleanup-workloads": "--cleanup-workloads",
	"clean-workloads":   "--clean-workloads",
}

var defaultSingleDemoOptionArity = func() map[string]int {
	valueFlags := []string{
		"-n", "--namespace", "--workload-namespace",
		"--queueing-mode", "--queueing-strategy", "--mode", "--strategy",
		"--fair-sharing-strategies", "--afs-usage-half-life", "--afs-sampling-interval", "--afs-resource-weights",
		"--pause-image", "--scrape-interval", "--port", "--prometheus-port", "--registry-port",
		"--registry-memory-limit", "--resource-profile", "--kueue-image", "--kueue-build-dir", "--kueue-feature-gates",
		"--nodes", "--node-cpu", "--node-memory-gb", "--node-pods",
		"--resource-flavor", "--cluster-queue", "--local-queue",
		"--jobsets", "--min-pods", "--max-pods", "--min-cpu", "--max-cpu", "--min-mem-gb", "--max-mem-gb",
		"--exec-seconds", "--watch-timeout",
	}
	m := make(map[string]int, len(valueFlags))
	for _, f := range valueFlags {
		m[f] = 1
	}
	return m
}()

// NormalizeDemoShorthandArgs rewrites bare positional shorthand tokens (e.g.
// "strict-fifo", "keep", "cleanup") to their `--flag` equivalents while
// preserving option values and all tokens after `--`.
func NormalizeDemoShorthandArgs(rawArgs []string) []string {
	return NormalizeDemoShorthandArgsWithArity(rawArgs, defaultSingleDemoOptionArity)
}

// NormalizeDemoShorthandArgsWithArity rewrites bare positional shorthand tokens
// using caller-supplied option arities while preserving option values and tokens after `--`.
func NormalizeDemoShorthandArgsWithArity(rawArgs []string, optArity map[string]int) []string {
	normalized := make([]string, 0, len(rawArgs))
	n := len(rawArgs)
	for i := 0; i < n; {
		tok := rawArgs[i]
		if tok == "--" {
			normalized = append(normalized, rawArgs[i:]...)
			break
		}
		if strings.HasPrefix(tok, "-") {
			normalized = append(normalized, tok)
			i++
			if !strings.ContainsRune(tok, '=') {
				if arity := optArity[tok]; arity > 0 {
					take := min(arity, n-i)
					normalized = append(normalized, rawArgs[i:i+take]...)
					i += take
				}
			}
			continue
		}
		if mapped, ok := shorthandPositionalFlags[tok]; ok {
			normalized = append(normalized, mapped)
		} else {
			normalized = append(normalized, tok)
		}
		i++
	}
	return normalized
}

// SingleDemoOptions configures RunSingleDemo.
type SingleDemoOptions struct {
	CommonDemoOptions

	Namespace            string
	AdmissionFairSharing *bool
	AFSUsageHalfLife     string
	AFSSamplingInterval  string
	AFSResourceWeights   string
	Port                 int
	PrometheusPort       *int
	RegistryPort         *int
	WatchTimeout         string
	ExplicitNoCleanup    bool

	HostClient    *k8sclient.HostClient
	ChamberClient *k8sclient.ChamberClient

	hooks *singleRuntimeHooks
}

// ValidatedSingleDemo holds normalized, validated parameters for RunSingleDemo.
type ValidatedSingleDemo struct {
	Options               SingleDemoOptions
	QueueingStrategy      string
	ExecSeconds           float64
	TotalCPU              int
	TotalMemoryGB         int
	TotalPods             int
	EnableFairSharing     bool
	FairSharingStrategies []string
	AdmissionFairSharing  *chamber.AdmissionFairSharingConfig
	KueueFeatureGates     map[string]bool
	ScrapeInterval        string
	ResourceProfile       string
	WatchTimeout          *time.Duration
	Watch                 bool
	NoCleanup             bool
}

// ChamberOptions constructs chamber.ChamberOptions from validated single-demo settings.
func (v *ValidatedSingleDemo) ChamberOptions() chamber.ChamberOptions {
	o := v.Options
	enableFS := v.EnableFairSharing
	return chamber.ChamberOptions{
		ChamberNamespace:      o.Namespace,
		WorkloadNamespace:     o.WorkloadNamespace,
		APIServerPort:         o.Port,
		PrometheusPort:        o.PrometheusPort,
		ScrapeInterval:        v.ScrapeInterval,
		RegistryPort:          o.RegistryPort,
		RegistryMemoryLimit:   o.RegistryMemoryLimit,
		ResourceProfile:       v.ResourceProfile,
		KueueImage:            o.KueueImage,
		KueueBuildDir:         o.KueueBuildDir,
		EnableFairSharing:     &enableFS,
		FairSharingStrategies: slices.Clone(v.FairSharingStrategies),
		AdmissionFairSharing:  v.AdmissionFairSharing,
		KueueFeatureGates:     maps.Clone(v.KueueFeatureGates),
		DeployDir:             o.DeployDir,
		RootDir:               o.RootDir,
		HostKubeconfigPath:    o.HostKubeconfigPath,
		HostClient:            o.HostClient,
		ChamberClient:         o.ChamberClient,
	}
}

// DefaultSingleDemoOptions returns SingleDemoOptions initialized with CLI and environment defaults.
func DefaultSingleDemoOptions() SingleDemoOptions {
	common := defaultCommonDemoOptions(10, 20)
	port := common.readEnvInt("LOCAL_APISERVER_PORT", schema.DefaultAPIServerPort, true)
	return SingleDemoOptions{
		CommonDemoOptions:   common,
		Namespace:           schema.EnvStr("NAMESPACE", schema.DefaultChamberNamespace),
		AFSUsageHalfLife:    strings.TrimSpace(os.Getenv("AFS_USAGE_HALF_LIFE")),
		AFSSamplingInterval: strings.TrimSpace(os.Getenv("AFS_SAMPLING_INTERVAL")),
		AFSResourceWeights:  strings.TrimSpace(os.Getenv("AFS_RESOURCE_WEIGHTS")),
		Port:                port,
	}
}

// ValidateSingleDemoOptions normalizes and validates SingleDemoOptions, including flag
// conflicts, controller-config overrides under --skip-chamber-deploy, and cluster capacity bounds.
func ValidateSingleDemoOptions(opts SingleDemoOptions) (*ValidatedSingleDemo, error) {
	opts.trimCommonStrings()
	opts.AFSUsageHalfLife = strings.TrimSpace(opts.AFSUsageHalfLife)
	opts.AFSSamplingInterval = strings.TrimSpace(opts.AFSSamplingInterval)
	opts.AFSResourceWeights = strings.TrimSpace(opts.AFSResourceWeights)

	if err := opts.checkEnvErrors(opts.Cleanup); err != nil {
		return nil, err
	}

	if opts.ExplicitNoCleanup {
		opts.NoCleanup = true
	}
	if opts.Cleanup && opts.CleanupWorkloads {
		return nil, fmt.Errorf("cannot combine --cleanup and --cleanup-workloads; pick one cleanup mode")
	}
	if opts.CleanupAfter && opts.ExplicitNoCleanup {
		return nil, fmt.Errorf("--cleanup-after and --no-cleanup / --keep cannot be combined")
	}

	if opts.Port == 0 {
		opts.Port = schema.DefaultAPIServerPort
	}
	if _, err := schema.ValidateTCPPort(opts.Port, "apiserver"); err != nil {
		return nil, err
	}
	if promPort, err := schema.ComputePrometheusPort(opts.Port, opts.PrometheusPort); err != nil {
		return nil, err
	} else if _, err := schema.ValidateTCPPort(promPort, "Prometheus"); err != nil {
		return nil, err
	}
	if _, err := schema.ComputeRegistryPort(opts.Port, opts.RegistryPort); err != nil {
		return nil, err
	}
	if _, err := schema.ValidateDNSLabel(opts.Namespace, "chamber namespace"); err != nil {
		return nil, err
	}
	profile, scrapeInterval, err := normalizeProfileAndScrape(opts.CommonDemoOptions)
	if err != nil {
		return nil, err
	}
	opts.ResourceProfile = profile
	opts.ScrapeInterval = scrapeInterval

	if opts.Cleanup {
		return &ValidatedSingleDemo{Options: opts, ScrapeInterval: scrapeInterval, ResourceProfile: profile}, nil
	}
	if _, err := schema.ValidateDNSLabel(opts.WorkloadNamespace, "workload namespace"); err != nil {
		return nil, err
	}

	ctrlCfg, err := resolveCommonControllerConfig(opts.CommonDemoOptions, opts.SkipChamberDeploy && !opts.CleanupWorkloads, true)
	if err != nil {
		return nil, err
	}

	watch, noCleanup := resolveWatchAndNoCleanup(opts.CommonDemoOptions, false)

	queueingStrategy, err := schema.NormalizeQueueingStrategy(opts.QueueingMode)
	if err != nil {
		return nil, err
	}
	execSec, err := parsePositiveDurationSeconds(opts.ExecSeconds, "--exec-seconds", "must be finite and > 0")
	if err != nil {
		return nil, err
	}
	var watchTimeout *time.Duration
	if strings.TrimSpace(opts.WatchTimeout) != "" {
		wtSec, wtErr := parsePositiveDurationSeconds(opts.WatchTimeout, "--watch-timeout", "must be > 0")
		if wtErr != nil {
			return nil, wtErr
		}
		d := time.Duration(wtSec * float64(time.Second))
		watchTimeout = &d
	}

	totalCPU, totalMemGB, totalPods, err := validateSingleCapacity(opts)
	if err != nil {
		return nil, err
	}
	for _, item := range [][2]string{
		{opts.ResourceFlavor, "resourceFlavorName"},
		{opts.ClusterQueue, "clusterQueueName"},
		{opts.LocalQueue, "localQueueName"},
	} {
		if _, err := schema.ValidateDNSLabel(item[0], item[1]); err != nil {
			return nil, err
		}
	}

	afsCfg, err := chamber.ResolveAdmissionFairSharingConfig(chamber.ResolveAdmissionFairSharingOptions{
		Enabled:                  opts.AdmissionFairSharing,
		RawUsageHalfLife:         optStringAny(opts.AFSUsageHalfLife),
		RawUsageSamplingInterval: optStringAny(opts.AFSSamplingInterval),
		ResourceWeights:          optStringAny(opts.AFSResourceWeights),
	})
	if err != nil {
		return nil, err
	}

	hasControllerOverride := opts.FairSharingStrategies != "" ||
		opts.AdmissionFairSharing != nil ||
		opts.AFSUsageHalfLife != "" ||
		opts.AFSSamplingInterval != "" ||
		opts.AFSResourceWeights != "" ||
		opts.KueueFeatureGates != ""
	if opts.SkipChamberDeploy && !opts.CleanupWorkloads && hasControllerOverride {
		return nil, fmt.Errorf(
			"controller config CLI flags (--fair-sharing-strategies, --admission-fair-sharing*, " +
				"--kueue-feature-gates) cannot be combined with --skip-chamber-deploy because Kueue's " +
				"controller configuration is only applied when deploying a chamber",
		)
	}

	opts.Watch = watch
	opts.NoCleanup = noCleanup
	return &ValidatedSingleDemo{
		Options:               opts,
		QueueingStrategy:      queueingStrategy,
		ExecSeconds:           execSec,
		TotalCPU:              totalCPU,
		TotalMemoryGB:         totalMemGB,
		TotalPods:             totalPods,
		EnableFairSharing:     ctrlCfg.enableFairSharing,
		FairSharingStrategies: ctrlCfg.fairSharingStrategies,
		AdmissionFairSharing:  afsCfg,
		KueueFeatureGates:     ctrlCfg.kueueFeatureGates,
		ScrapeInterval:        scrapeInterval,
		ResourceProfile:       profile,
		WatchTimeout:          watchTimeout,
		Watch:                 watch,
		NoCleanup:             noCleanup,
	}, nil
}

func validateSingleCapacity(opts SingleDemoOptions) (int, int, int, error) {
	for _, c := range []struct {
		flag string
		val  int
	}{
		{"--nodes", opts.Nodes},
		{"--node-cpu", opts.NodeCPU},
		{"--node-memory-gb", opts.NodeMemoryGB},
		{"--node-pods", opts.NodePods},
	} {
		if c.val <= 0 {
			return 0, 0, 0, fmt.Errorf("%s must be > 0, got %d", c.flag, c.val)
		}
	}
	if err := validateDemoJobSetDims(opts.CommonDemoOptions, false); err != nil {
		return 0, 0, 0, err
	}

	totalCPU := opts.Nodes * opts.NodeCPU
	totalMemGB := opts.Nodes * opts.NodeMemoryGB
	totalPods := opts.Nodes * opts.NodePods
	if opts.JobSets > 0 && !opts.CleanupWorkloads {
		switch {
		case opts.MinPods > totalPods:
			return 0, 0, 0, fmt.Errorf("--min-pods (%d) exceeds total cluster pod capacity (%d)", opts.MinPods, totalPods)
		case opts.MinPods*opts.MinCPU > totalCPU:
			return 0, 0, 0, fmt.Errorf("minimum JobSet CPU (--min-pods=%d * --min-cpu=%d) exceeds total cluster CPU (%d)", opts.MinPods, opts.MinCPU, totalCPU)
		case opts.MinPods*opts.MinMemGB > totalMemGB:
			return 0, 0, 0, fmt.Errorf("minimum JobSet memory (--min-pods=%d * --min-mem-gb=%dGi) exceeds total cluster memory (%dGi)", opts.MinPods, opts.MinMemGB, totalMemGB)
		case opts.MaxPods > totalPods:
			return 0, 0, 0, fmt.Errorf("--max-pods (%d) exceeds total cluster pod capacity (%d)", opts.MaxPods, totalPods)
		case opts.MaxPods*opts.MinCPU > totalCPU:
			return 0, 0, 0, fmt.Errorf("maximum JobSet CPU at min per-pod CPU (--max-pods=%d * --min-cpu=%d) exceeds total cluster CPU (%d)", opts.MaxPods, opts.MinCPU, totalCPU)
		case opts.MaxPods*opts.MinMemGB > totalMemGB:
			return 0, 0, 0, fmt.Errorf("maximum JobSet memory at min per-pod memory (--max-pods=%d * --min-mem-gb=%dGi) exceeds total cluster memory (%dGi)", opts.MaxPods, opts.MinMemGB, totalMemGB)
		case opts.MaxCPU > opts.NodeCPU:
			return 0, 0, 0, fmt.Errorf("--max-cpu (%d) exceeds per-node CPU capacity (--node-cpu=%d)", opts.MaxCPU, opts.NodeCPU)
		case opts.MaxMemGB > opts.NodeMemoryGB:
			return 0, 0, 0, fmt.Errorf("--max-mem-gb (%dGi) exceeds per-node memory capacity (--node-memory-gb=%dGi)", opts.MaxMemGB, opts.NodeMemoryGB)
		}
	}
	return totalCPU, totalMemGB, totalPods, nil
}

// BuildDemoJobSets builds deterministic pseudo-random JobSets clamped to per-node capacity
// and total ClusterQueue quota, returning (manifests, totalPods).
func BuildDemoJobSets(opts SingleDemoOptions) ([]map[string]any, int, error) {
	execSec, err := parsePositiveDurationSeconds(opts.ExecSeconds, "--exec-seconds", "must be finite and > 0")
	if err != nil {
		return nil, 0, err
	}
	if opts.JobSets <= 0 {
		return []map[string]any{}, 0, nil
	}

	totalCPU := opts.Nodes * opts.NodeCPU
	totalMemGB := opts.Nodes * opts.NodeMemoryGB
	totalPodsCap := opts.Nodes * opts.NodePods
	docs, totalPods := buildDemoJobSetList(
		opts.CommonDemoOptions, opts.WorkloadNamespace, opts.LocalQueue,
		opts.MinCPU, opts.MaxCPU, opts.MinMemGB, opts.MaxMemGB, execSec,
		func(pods, cpu, memGB int) (int, int, int) {
			if opts.NodeCPU > 0 && cpu > opts.NodeCPU {
				cpu = max(opts.MinCPU, opts.NodeCPU)
			}
			if opts.NodeMemoryGB > 0 && memGB > opts.NodeMemoryGB {
				memGB = max(opts.MinMemGB, opts.NodeMemoryGB)
			}
			if totalPodsCap > 0 && pods > totalPodsCap {
				pods = max(opts.MinPods, totalPodsCap)
			}
			for pods*cpu > totalCPU && cpu > opts.MinCPU {
				cpu--
			}
			for pods*memGB > totalMemGB && memGB > opts.MinMemGB {
				memGB--
			}
			for pods*cpu > totalCPU && pods > opts.MinPods {
				pods--
			}
			for pods*memGB > totalMemGB && pods > opts.MinPods {
				pods--
			}
			return pods, cpu, memGB
		},
	)
	return docs, totalPods, nil
}

// RunSingleDemo executes the single-chamber synthetic Kueue demo workflow in-process
// and returns a CLI exit code (0 on success, 2 on option validation error, 1 on runtime/JobSet failure).
func RunSingleDemo(ctx context.Context, opts SingleDemoOptions, stdout, stderr io.Writer) int {
	ctx, stdout, stderr = normalizeDemoIO(ctx, stdout, stderr)

	v, err := ValidateSingleDemoOptions(opts)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 2
	}
	h := resolveSingleHooks(v.Options.hooks)

	chamberOpts := v.ChamberOptions()
	chamberOpts.Out = stdout
	chamberOpts.ErrOut = stderr

	if v.Options.Cleanup {
		if v.Options.DryRun {
			_, _ = fmt.Fprintf(stdout, "[dry-run] Would tear down chamber in host namespace '%s'.\n", v.Options.Namespace)
			return 0
		}
		mgr, mgrErr := chamber.NewChamberManager(chamberOpts)
		if mgrErr != nil {
			_, _ = fmt.Fprintf(stderr, "ERROR: %v\n", mgrErr)
			return 2
		}
		defer mgr.Close()
		if err := h.cleanupChamber(ctx, mgr); err != nil {
			_, _ = fmt.Fprintf(stderr, "ERROR: %v\n", err)
			return 1
		}
		return 0
	}

	mgr, err := chamber.NewChamberManager(chamberOpts)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 2
	}

	if v.Options.CleanupWorkloads {
		defer mgr.Close()
		if v.Options.DryRun {
			_, _ = fmt.Fprintf(stdout, "[dry-run] Would delete demo workloads and queues in chamber '%s'.\n", v.Options.Namespace)
			return 0
		}
		_, _ = fmt.Fprintf(stdout, "==> Cleaning up demo workloads and queues in KWOK cluster (chamber: '%s', namespace: '%s')...\n", mgr.ChamberNamespace, mgr.WorkloadNamespace)
		if err := h.cleanupWorkloads(ctx, mgr, v.Options.ResourceFlavor, v.Options.ClusterQueue, v.Options.LocalQueue); err != nil {
			_, _ = fmt.Fprintf(stderr, "ERROR: %v\n", err)
			return 1
		}
		_, _ = fmt.Fprintf(stdout, "==> Workload cleanup in '%s' complete.\n", mgr.WorkloadNamespace)
		return 0
	}

	effectiveCQFS := v.EnableFairSharing
	if v.Options.SkipChamberDeploy && !v.Options.DryRun {
		if liveFS, liveErr := h.readLiveFairSharing(ctx, mgr); liveErr == nil && liveFS != nil {
			effectiveCQFS = *liveFS
		}
	}

	nodeDocs := BuildDemoNodes(v.Options.Nodes, v.Options.NodeCPU, v.Options.NodeMemoryGB, v.Options.NodePods)
	queueDocs, err := BuildDemoQueues(
		v.Options.WorkloadNamespace, v.Options.ResourceFlavor, v.Options.ClusterQueue, v.Options.LocalQueue,
		v.QueueingStrategy, v.TotalCPU, v.TotalMemoryGB, v.TotalPods, effectiveCQFS,
	)
	if err != nil {
		mgr.Close()
		_, _ = fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}
	jobsetDocs, totalWorkloadPods, err := BuildDemoJobSets(v.Options)
	if err != nil {
		mgr.Close()
		_, _ = fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}

	if v.Options.DryRun {
		mgr.Close()
		renderSingleDryRun(stdout, v, nodeDocs, queueDocs, jobsetDocs)
		return 0
	}

	shouldCleanup := !v.NoCleanup
	failedJobSets, runErr := executeSingleLiveDemo(ctx, mgr, v, h, nodeDocs, queueDocs, jobsetDocs, totalWorkloadPods, shouldCleanup, stdout, stderr)
	if runErr != nil {
		_, _ = fmt.Fprintf(stderr, "ERROR: %v\n", runErr)
		return 1
	}
	exitCode := 0
	if failedJobSets > 0 {
		exitCode = 1
	}
	if !shouldCleanup {
		printSingleKeepInstructions(stdout, mgr, v.Options)
	}
	return exitCode
}
