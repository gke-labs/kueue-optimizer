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

// Package demo implements single-chamber and MultiKueue synthetic demos
// directly in-process over pkg/chamber, pkg/k8sclient, and pkg/metrics.
package demo

import (
	"context"
	"fmt"
	"io"
	"maps"
	"math"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/metrics"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// Default demo queue and namespace names.
const (
	DefaultDemoWorkloadNamespace = "ai-lab"
	DefaultDemoClusterQueue      = "ai-lab-cq"
	DefaultDemoLocalQueue        = "ai-lab-lq"

	defaultDemoPollInterval = 3 * time.Second
)

// ShorthandPositionalFlags maps the 11 bare positional shorthand tokens accepted
// by the single-chamber demo CLI to their canonical flag forms.
var ShorthandPositionalFlags = map[string]string{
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
		"--exec-seconds", "--kubeconfig", "--host-kubeconfig",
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
		if mapped, ok := ShorthandPositionalFlags[tok]; ok {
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
	Namespace             string
	WorkloadNamespace     string
	QueueingMode          string
	FairSharing           *bool
	FairSharingStrategies string
	AdmissionFairSharing  *bool
	AFSUsageHalfLife      string
	AFSSamplingInterval   string
	AFSResourceWeights    string
	PauseImage            string
	ScrapeInterval        string
	Port                  int
	PrometheusPort        *int
	RegistryPort          *int
	RegistryMemoryLimit   string
	ResourceProfile       string
	KueueImage            string
	KueueBuildDir         string
	KueueFeatureGates     string
	SkipChamberDeploy     bool
	Cleanup               bool
	CleanupWorkloads      bool
	DryRun                bool

	Nodes             int
	NodeCPU           int
	NodeMemoryGB      int
	NodePods          int
	ResourceFlavor    string
	ClusterQueue      string
	LocalQueue        string
	JobSets           int
	MinPods           int
	MaxPods           int
	MinCPU            int
	MaxCPU            int
	MinMemGB          int
	MaxMemGB          int
	ExecSeconds       string
	Watch             bool
	NoCleanup         bool
	ExplicitNoCleanup bool
	CleanupAfter      bool

	DeployDir          string
	RootDir            string
	HostKubeconfigPath string
	HostClient         *k8sclient.HostClient
	ChamberClient      *k8sclient.ChamberClient
	PromClientFactory  func(ctx context.Context, opts metrics.PrometheusClientOptions) metrics.PromQuerier
	PollInterval       time.Duration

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
	return SingleDemoOptions{
		Namespace:             schema.EnvStr("NAMESPACE", schema.DefaultChamberNamespace),
		WorkloadNamespace:     schema.EnvStr("WORKLOAD_NAMESPACE", DefaultDemoWorkloadNamespace),
		QueueingMode:          envQueueingMode("StrictFIFO"),
		FairSharingStrategies: strings.TrimSpace(os.Getenv("FAIR_SHARING_STRATEGIES")),
		AFSUsageHalfLife:      strings.TrimSpace(os.Getenv("AFS_USAGE_HALF_LIFE")),
		AFSSamplingInterval:   strings.TrimSpace(os.Getenv("AFS_SAMPLING_INTERVAL")),
		AFSResourceWeights:    strings.TrimSpace(os.Getenv("AFS_RESOURCE_WEIGHTS")),
		PauseImage:            schema.EnvStr("PAUSE_IMAGE", schema.DefaultPauseImage),
		ScrapeInterval:        schema.EnvStr("PROMETHEUS_SCRAPE_INTERVAL", schema.DefaultScrapeInterval),
		Port:                  envIntOrDefault("LOCAL_APISERVER_PORT", schema.DefaultAPIServerPort),
		RegistryMemoryLimit:   schema.EnvStr("REGISTRY_MEMORY_LIMIT", schema.DefaultRegistryMemoryLimit),
		ResourceProfile:       strings.ToLower(schema.EnvStr("CHAMBER_RESOURCE_PROFILE", schema.DefaultResourceProfile)),
		KueueImage:            strings.TrimSpace(os.Getenv("KUEUE_IMAGE")),
		KueueBuildDir:         strings.TrimSpace(os.Getenv("KUEUE_BUILD_DIR")),
		KueueFeatureGates:     strings.TrimSpace(os.Getenv("KUEUE_FEATURE_GATES")),
		Cleanup:               schema.EnvBool("CLEANUP", false),
		CleanupWorkloads:      schema.EnvBool("CLEANUP_WORKLOADS", false),
		DryRun:                schema.EnvBool("DRY_RUN", false),
		Nodes:                 envIntOrDefault("NODE_COUNT", 10),
		NodeCPU:               envIntOrDefault("NODE_CPU", 4),
		NodeMemoryGB:          envIntOrDefault("NODE_MEMORY_GB", 16),
		NodePods:              envIntOrDefault("NODE_PODS", 110),
		ResourceFlavor:        schema.EnvStr("RESOURCE_FLAVOR_NAME", schema.DefaultFlavorName),
		ClusterQueue:          schema.EnvStr("CLUSTER_QUEUE_NAME", DefaultDemoClusterQueue),
		LocalQueue:            schema.EnvStr("LOCAL_QUEUE_NAME", DefaultDemoLocalQueue),
		JobSets:               envIntOrDefault("JOBSET_COUNT", 20),
		MinPods:               envIntOrDefault("MIN_PODS", 5),
		MaxPods:               envIntOrDefault("MAX_PODS", 10),
		MinCPU:                envIntOrDefault("MIN_CPU", 1),
		MaxCPU:                envIntOrDefault("MAX_CPU", 4),
		MinMemGB:              envIntOrDefault("MIN_MEM_GB", 4),
		MaxMemGB:              envIntOrDefault("MAX_MEM_GB", 12),
		ExecSeconds:           schema.EnvStr("POD_EXECUTION_SECONDS", "10"),
		Watch:                 schema.EnvBool("WATCH", true),
		NoCleanup:             schema.EnvBool("NO_CLEANUP", false),
		PollInterval:          defaultDemoPollInterval,
	}
}

// ValidateSingleDemoOptions normalizes and validates SingleDemoOptions, including flag
// conflicts, controller-config overrides under --skip-chamber-deploy, and cluster capacity bounds.
func ValidateSingleDemoOptions(opts SingleDemoOptions) (*ValidatedSingleDemo, error) {
	opts.FairSharingStrategies = strings.TrimSpace(opts.FairSharingStrategies)
	opts.AFSUsageHalfLife = strings.TrimSpace(opts.AFSUsageHalfLife)
	opts.AFSSamplingInterval = strings.TrimSpace(opts.AFSSamplingInterval)
	opts.AFSResourceWeights = strings.TrimSpace(opts.AFSResourceWeights)
	opts.KueueFeatureGates = strings.TrimSpace(opts.KueueFeatureGates)
	opts.KueueImage = strings.TrimSpace(opts.KueueImage)
	opts.KueueBuildDir = strings.TrimSpace(opts.KueueBuildDir)

	if opts.ExplicitNoCleanup {
		opts.NoCleanup = true
	}
	if opts.Cleanup && opts.CleanupWorkloads {
		return nil, fmt.Errorf("Cannot combine --cleanup and --cleanup-workloads; pick one cleanup mode.")
	}
	if opts.CleanupAfter && opts.ExplicitNoCleanup {
		return nil, fmt.Errorf("--cleanup-after and --no-cleanup / --keep cannot be combined.")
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
	profile, err := schema.NormalizeResourceProfile(opts.ResourceProfile)
	if err != nil {
		return nil, err
	}
	scrapeInterval := schema.NormalizeScrapeInterval(opts.ScrapeInterval)
	opts.ResourceProfile = profile
	opts.ScrapeInterval = scrapeInterval

	if opts.Cleanup {
		return &ValidatedSingleDemo{Options: opts, ScrapeInterval: scrapeInterval, ResourceProfile: profile}, nil
	}
	if _, err := schema.ValidateDNSLabel(opts.WorkloadNamespace, "workload namespace"); err != nil {
		return nil, err
	}

	enableFS, err := schema.ResolveFairSharingSetting(opts.FairSharing, opts.SkipChamberDeploy && !opts.CleanupWorkloads, nil)
	if err != nil {
		return nil, err
	}

	watch, noCleanup := opts.Watch, opts.NoCleanup
	if opts.CleanupAfter {
		noCleanup, watch = false, true
	} else if opts.SkipChamberDeploy || !watch {
		noCleanup = true
	}

	queueingStrategy, err := schema.NormalizeQueueingStrategy(opts.QueueingMode)
	if err != nil {
		return nil, err
	}
	execSec, ok, err := schema.ParseDurationSeconds(opts.ExecSeconds)
	if err != nil {
		return nil, fmt.Errorf("--exec-seconds: %w", err)
	}
	if !ok || math.IsNaN(execSec) || math.IsInf(execSec, 0) || execSec <= 0.0 {
		return nil, fmt.Errorf("--exec-seconds must be finite and > 0, got %q", opts.ExecSeconds)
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

	fsStrats, err := parseFairSharingStrategiesCSV(opts.FairSharingStrategies)
	if err != nil {
		return nil, err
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
	kueueFGs, err := chamber.ParseFeatureGatesArg(opts.KueueFeatureGates)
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
			"Controller config CLI flags (--fair-sharing-strategies, --admission-fair-sharing*, " +
				"--kueue-feature-gates) cannot be combined with --skip-chamber-deploy because Kueue's " +
				"controller configuration is only applied when deploying a chamber.",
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
		EnableFairSharing:     enableFS,
		FairSharingStrategies: fsStrats,
		AdmissionFairSharing:  afsCfg,
		KueueFeatureGates:     kueueFGs,
		ScrapeInterval:        scrapeInterval,
		ResourceProfile:       profile,
		Watch:                 watch,
		NoCleanup:             noCleanup,
	}, nil
}

func validateSingleCapacity(opts SingleDemoOptions) (int, int, int, error) {
	posChecks := []struct {
		flag string
		val  int
	}{
		{"--nodes", opts.Nodes},
		{"--node-cpu", opts.NodeCPU},
		{"--node-memory-gb", opts.NodeMemoryGB},
		{"--node-pods", opts.NodePods},
		{"--min-pods", opts.MinPods},
		{"--min-cpu", opts.MinCPU},
		{"--min-mem-gb", opts.MinMemGB},
	}
	for _, c := range posChecks {
		if c.val <= 0 {
			return 0, 0, 0, fmt.Errorf("%s must be > 0, got %d", c.flag, c.val)
		}
	}
	if opts.JobSets < 0 {
		return 0, 0, 0, fmt.Errorf("--jobsets must be >= 0, got %d", opts.JobSets)
	}
	if opts.MinPods > opts.MaxPods {
		return 0, 0, 0, fmt.Errorf("--min-pods (%d) must be <= --max-pods (%d)", opts.MinPods, opts.MaxPods)
	}
	if opts.MinCPU > opts.MaxCPU {
		return 0, 0, 0, fmt.Errorf("--min-cpu (%d) must be <= --max-cpu (%d)", opts.MinCPU, opts.MaxCPU)
	}
	if opts.MinMemGB > opts.MaxMemGB {
		return 0, 0, 0, fmt.Errorf("--min-mem-gb (%d) must be <= --max-mem-gb (%d)", opts.MinMemGB, opts.MaxMemGB)
	}

	totalCPU := opts.Nodes * opts.NodeCPU
	totalMemGB := opts.Nodes * opts.NodeMemoryGB
	totalPods := opts.Nodes * opts.NodePods
	if opts.JobSets > 0 && !opts.CleanupWorkloads {
		switch {
		case opts.MinPods > totalPods:
			return 0, 0, 0, fmt.Errorf("--min-pods (%d) exceeds total cluster pod capacity (%d)", opts.MinPods, totalPods)
		case opts.MinPods*opts.MinCPU > totalCPU:
			return 0, 0, 0, fmt.Errorf("Minimum JobSet CPU (--min-pods=%d * --min-cpu=%d) exceeds total cluster CPU (%d)", opts.MinPods, opts.MinCPU, totalCPU)
		case opts.MinPods*opts.MinMemGB > totalMemGB:
			return 0, 0, 0, fmt.Errorf("Minimum JobSet memory (--min-pods=%d * --min-mem-gb=%dGi) exceeds total cluster memory (%dGi)", opts.MinPods, opts.MinMemGB, totalMemGB)
		case opts.MaxPods > totalPods:
			return 0, 0, 0, fmt.Errorf("--max-pods (%d) exceeds total cluster pod capacity (%d)", opts.MaxPods, totalPods)
		case opts.MaxPods*opts.MinCPU > totalCPU:
			return 0, 0, 0, fmt.Errorf("Maximum JobSet CPU at min per-pod CPU (--max-pods=%d * --min-cpu=%d) exceeds total cluster CPU (%d)", opts.MaxPods, opts.MinCPU, totalCPU)
		case opts.MaxPods*opts.MinMemGB > totalMemGB:
			return 0, 0, 0, fmt.Errorf("Maximum JobSet memory at min per-pod memory (--max-pods=%d * --min-mem-gb=%dGi) exceeds total cluster memory (%dGi)", opts.MaxPods, opts.MinMemGB, totalMemGB)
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
	execSec, ok, err := schema.ParseDurationSeconds(opts.ExecSeconds)
	if err != nil {
		return nil, 0, fmt.Errorf("--exec-seconds: %w", err)
	}
	if !ok || math.IsNaN(execSec) || math.IsInf(execSec, 0) || execSec <= 0.0 {
		return nil, 0, fmt.Errorf("--exec-seconds must be finite and > 0, got %q", opts.ExecSeconds)
	}
	if opts.JobSets <= 0 {
		return []map[string]any{}, 0, nil
	}

	totalCPU := opts.Nodes * opts.NodeCPU
	totalMemGB := opts.Nodes * opts.NodeMemoryGB
	totalPodsCap := opts.Nodes * opts.NodePods
	podsSpan := max(1, opts.MaxPods-opts.MinPods+1)
	cpuSpan := max(1, opts.MaxCPU-opts.MinCPU+1)
	memSpan := max(1, opts.MaxMemGB-opts.MinMemGB+1)
	pauseImg := opts.PauseImage
	if strings.TrimSpace(pauseImg) == "" {
		pauseImg = schema.DefaultPauseImage
	}

	docs := make([]map[string]any, 0, opts.JobSets)
	totalPods := 0
	for idx := 1; idx <= opts.JobSets; idx++ {
		name := fmt.Sprintf("jobset-%02d", idx)
		pods := opts.MinPods + ((idx*7 + 3) % podsSpan)
		cpu := opts.MinCPU + ((idx*3 + 1) % cpuSpan)
		memGB := opts.MinMemGB + ((idx*5 + 2) % memSpan)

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

		totalPods += pods
		docs = append(docs, chamber.BuildJobSetManifest(chamber.JobSetOptions{
			Name:                name,
			Namespace:           opts.WorkloadNamespace,
			LocalQueueName:      opts.LocalQueue,
			Pods:                pods,
			CPU:                 cpu,
			MemGi:               memGB,
			PodExecutionSeconds: execSec,
			PauseImage:          pauseImg,
		}))
	}
	return docs, totalPods, nil
}

// RunSingleDemo executes the single-chamber synthetic Kueue demo workflow in-process
// and returns a CLI exit code (0 on success, 2 on option validation error, 1 on runtime/JobSet failure).
func RunSingleDemo(ctx context.Context, opts SingleDemoOptions, stdout, stderr io.Writer) int {
	if ctx == nil {
		ctx = context.Background()
	}
	if stdout == nil {
		stdout = os.Stdout
	}
	if stderr == nil {
		stderr = os.Stderr
	}

	v, err := ValidateSingleDemoOptions(opts)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 2
	}
	h := resolveSingleHooks(v.Options.hooks)

	if v.Options.Cleanup {
		if v.Options.DryRun {
			_, _ = fmt.Fprintf(stdout, "[dry-run] Would tear down chamber in host namespace '%s'.\n", v.Options.Namespace)
			return 0
		}
		mgr, mgrErr := chamber.NewChamberManager(v.ChamberOptions())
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

	mgr, err := chamber.NewChamberManager(v.ChamberOptions())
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
