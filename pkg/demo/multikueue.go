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
	"math"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/metrics"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// MultiKueueDemoOptions configures RunMultiKueueDemo.
type MultiKueueDemoOptions struct {
	Workers            *int
	NamespacePrefix    string
	ManagerNamespace   string
	WorkerNamespaces   []string
	WorkerClusterNames []string
	WorkloadNamespace  string

	Nodes        int
	NodeCPU      int
	NodeMemoryGB int
	NodePods     int

	ResourceFlavor        string
	ClusterQueue          string
	LocalQueue            string
	AdmissionCheck        string
	MultiKueueConfig      string
	QueueingMode          string
	FairSharing           *bool
	FairSharingStrategies string

	JobSets      int
	MinPods      int
	MaxPods      int
	MinCPU       int
	MaxCPU       int
	MinMemGB     int
	MaxMemGB     int
	ExecSeconds  string
	WatchTimeout string
	PauseImage   string

	BasePort            int
	BasePrometheusPort  *int
	BaseRegistryPort    *int
	RegistryMemoryLimit string
	ResourceProfile     string
	ScrapeInterval      string

	KueueImage        string
	ManagerKueueImage string
	WorkerKueueImage  string
	KueueBuildDir     string
	KueueFeatureGates string

	SetupOnly         bool
	SkipChamberDeploy bool
	Watch             bool
	NoCleanup         bool
	CleanupAfter      bool
	Cleanup           bool
	CleanupWorkloads  bool
	DryRun            bool
	ExplicitDryRun    bool
	MetricsJSONOut    string

	DeployDir          string
	RootDir            string
	HostKubeconfigPath string
	PromClientFactory  func(ctx context.Context, opts metrics.PrometheusClientOptions) metrics.PromQuerier
	PollInterval       time.Duration

	hooks *multiKueueRuntimeHooks
}

// ValidatedMultiKueueDemo holds normalized, validated MultiKueue demo state and topology.
type ValidatedMultiKueueDemo struct {
	Options               MultiKueueDemoOptions
	Topology              *chamber.MultiKueueTopology
	WorkerCount           int
	IsCleanupMode         bool
	EnableFairSharing     bool
	FairSharingStrategies []string
	KueueFeatureGates     map[string]bool
	ExecSeconds           float64
	WatchTimeout          *time.Duration
	ScrapeInterval        string
	ResourceProfile       string
	Watch                 bool
	NoCleanup             bool
}

// DefaultMultiKueueDemoOptions returns MultiKueueDemoOptions initialized with CLI and env defaults.
func DefaultMultiKueueDemoOptions() MultiKueueDemoOptions {
	return MultiKueueDemoOptions{
		NamespacePrefix:       schema.EnvStr("MULTIKUEUE_NAMESPACE_PREFIX", schema.DefaultMultiKueueNamespacePrefix),
		ManagerNamespace:      strings.TrimSpace(os.Getenv("MANAGER_NAMESPACE")),
		WorkerNamespaces:      schema.SplitCSVArg(os.Getenv("WORKER_NAMESPACES")),
		WorkerClusterNames:    schema.SplitCSVArg(os.Getenv("WORKER_CLUSTER_NAMES")),
		WorkloadNamespace:     schema.EnvStr("WORKLOAD_NAMESPACE", DefaultDemoWorkloadNamespace),
		Nodes:                 envIntOrDefault("NODE_COUNT", 8),
		NodeCPU:               envIntOrDefault("NODE_CPU", 4),
		NodeMemoryGB:          envIntOrDefault("NODE_MEMORY_GB", 16),
		NodePods:              envIntOrDefault("NODE_PODS", 110),
		ResourceFlavor:        schema.EnvStr("RESOURCE_FLAVOR_NAME", schema.DefaultFlavorName),
		ClusterQueue:          schema.EnvStr("CLUSTER_QUEUE_NAME", DefaultDemoClusterQueue),
		LocalQueue:            schema.EnvStr("LOCAL_QUEUE_NAME", DefaultDemoLocalQueue),
		AdmissionCheck:        schema.EnvStr("ADMISSION_CHECK_NAME", schema.DefaultMultiKueueAdmissionCheckName),
		MultiKueueConfig:      schema.EnvStr("MULTIKUEUE_CONFIG_NAME", schema.DefaultMultiKueueConfigName),
		QueueingMode:          envQueueingMode("StrictFIFO"),
		FairSharingStrategies: strings.TrimSpace(os.Getenv("FAIR_SHARING_STRATEGIES")),
		JobSets:               envIntOrDefault("JOBSET_COUNT", 60),
		MinPods:               envIntOrDefault("MIN_PODS", 5),
		MaxPods:               envIntOrDefault("MAX_PODS", 10),
		MinCPU:                envIntOrDefault("MIN_CPU", 1),
		MaxCPU:                envIntOrDefault("MAX_CPU", 4),
		MinMemGB:              envIntOrDefault("MIN_MEM_GB", 4),
		MaxMemGB:              envIntOrDefault("MAX_MEM_GB", 12),
		ExecSeconds:           schema.EnvStr("POD_EXECUTION_SECONDS", "10"),
		WatchTimeout:          strings.TrimSpace(os.Getenv("WATCH_TIMEOUT")),
		PauseImage:            schema.EnvStr("PAUSE_IMAGE", schema.DefaultPauseImage),
		BasePort:              envIntOrDefault("LOCAL_APISERVER_PORT", schema.DefaultAPIServerPort),
		RegistryMemoryLimit:   schema.EnvStr("REGISTRY_MEMORY_LIMIT", schema.DefaultRegistryMemoryLimit),
		ResourceProfile:       strings.ToLower(schema.EnvStr("CHAMBER_RESOURCE_PROFILE", schema.DefaultResourceProfile)),
		ScrapeInterval:        schema.EnvStr("PROMETHEUS_SCRAPE_INTERVAL", schema.DefaultScrapeInterval),
		KueueImage:            strings.TrimSpace(os.Getenv("KUEUE_IMAGE")),
		ManagerKueueImage:     strings.TrimSpace(os.Getenv("MANAGER_KUEUE_IMAGE")),
		WorkerKueueImage:      strings.TrimSpace(os.Getenv("WORKER_KUEUE_IMAGE")),
		KueueBuildDir:         strings.TrimSpace(os.Getenv("KUEUE_BUILD_DIR")),
		KueueFeatureGates:     strings.TrimSpace(os.Getenv("KUEUE_FEATURE_GATES")),
		Watch:                 schema.EnvBool("WATCH", true),
		NoCleanup:             schema.EnvBool("NO_CLEANUP", false),
		Cleanup:               schema.EnvBool("CLEANUP", false),
		CleanupWorkloads:      schema.EnvBool("CLEANUP_WORKLOADS", false),
		DryRun:                schema.EnvBool("DRY_RUN", false),
		PollInterval:          defaultDemoPollInterval,
	}
}

func resolveMultiKueueWorkerCount(opts MultiKueueDemoOptions) int {
	if opts.Workers != nil {
		return *opts.Workers
	}
	if len(opts.WorkerNamespaces) > 0 {
		return len(opts.WorkerNamespaces)
	}
	if len(opts.WorkerClusterNames) > 0 {
		return len(opts.WorkerClusterNames)
	}
	return envIntOrDefault("WORKER_COUNT", 3)
}

func validateMultiKueueJobSetArgs(opts MultiKueueDemoOptions) (float64, error) {
	if opts.JobSets < 0 {
		return 0, fmt.Errorf("--jobsets must be >= 0, got %d", opts.JobSets)
	}
	for _, c := range []struct {
		flag string
		val  int
	}{
		{"--min-pods", opts.MinPods},
		{"--max-pods", opts.MaxPods},
		{"--min-cpu", opts.MinCPU},
		{"--max-cpu", opts.MaxCPU},
		{"--min-mem-gb", opts.MinMemGB},
		{"--max-mem-gb", opts.MaxMemGB},
	} {
		if c.val < 1 {
			return 0, fmt.Errorf("%s must be >= 1, got %d", c.flag, c.val)
		}
	}
	if opts.MinPods > opts.MaxPods {
		return 0, fmt.Errorf("--min-pods (%d) must be <= --max-pods (%d)", opts.MinPods, opts.MaxPods)
	}
	if opts.MinCPU > opts.MaxCPU {
		return 0, fmt.Errorf("--min-cpu (%d) must be <= --max-cpu (%d)", opts.MinCPU, opts.MaxCPU)
	}
	if opts.MinMemGB > opts.MaxMemGB {
		return 0, fmt.Errorf("--min-mem-gb (%d) must be <= --max-mem-gb (%d)", opts.MinMemGB, opts.MaxMemGB)
	}
	execSec, ok, err := schema.ParseDurationSeconds(opts.ExecSeconds)
	if err != nil {
		return 0, err
	}
	if !ok || math.IsNaN(execSec) || math.IsInf(execSec, 0) || execSec <= 0.0 {
		return 0, fmt.Errorf("--exec-seconds must be > 0, got %q", opts.ExecSeconds)
	}
	return execSec, nil
}

// ValidateMultiKueueDemoOptions validates MultiKueueDemoOptions and constructs the topology.
// Cleanup modes (--cleanup / --cleanup-workloads) take precedence over DRY_RUN=true env var,
// deploy-only controller checks, and JobSet validation, using dummy 1-node geometry so invalid
// NODE_COUNT / POD_EXECUTION_SECONDS env vars never block cleanup.
func ValidateMultiKueueDemoOptions(opts MultiKueueDemoOptions) (*ValidatedMultiKueueDemo, error) {
	opts.FairSharingStrategies = strings.TrimSpace(opts.FairSharingStrategies)
	opts.KueueFeatureGates = strings.TrimSpace(opts.KueueFeatureGates)
	opts.KueueImage = strings.TrimSpace(opts.KueueImage)
	opts.ManagerKueueImage = strings.TrimSpace(opts.ManagerKueueImage)
	opts.WorkerKueueImage = strings.TrimSpace(opts.WorkerKueueImage)
	opts.KueueBuildDir = strings.TrimSpace(opts.KueueBuildDir)
	opts.WatchTimeout = strings.TrimSpace(opts.WatchTimeout)
	opts.MetricsJSONOut = strings.TrimSpace(opts.MetricsJSONOut)

	workerCount := resolveMultiKueueWorkerCount(opts)
	isCleanupMode := opts.Cleanup || opts.CleanupWorkloads

	nodesPerWorker, nodeCPU, nodeMemGB, nodePods := opts.Nodes, opts.NodeCPU, opts.NodeMemoryGB, opts.NodePods
	queueingStrategy := "StrictFIFO"
	if isCleanupMode {
		nodesPerWorker, nodeCPU, nodeMemGB, nodePods = 1, 1, 1, 1
	} else {
		if nodesPerWorker < 1 || nodeCPU < 1 || nodeMemGB < 1 || nodePods < 1 {
			return nil, fmt.Errorf("worker node geometry must have positive --nodes (%d), --node-cpu (%d), --node-memory-gb (%d), and --node-pods (%d)", nodesPerWorker, nodeCPU, nodeMemGB, nodePods)
		}
		var err error
		queueingStrategy, err = schema.NormalizeQueueingStrategy(opts.QueueingMode)
		if err != nil {
			return nil, err
		}
	}

	topo, err := chamber.BuildMultiKueueTopology(chamber.MultiKueueTopologyOptions{
		WorkerCount:          workerCount,
		NamespacePrefix:      opts.NamespacePrefix,
		ManagerNamespace:     opts.ManagerNamespace,
		WorkerNamespaces:     opts.WorkerNamespaces,
		WorkerClusterNames:   opts.WorkerClusterNames,
		BasePort:             opts.BasePort,
		BasePrometheusPort:   opts.BasePrometheusPort,
		BaseRegistryPort:     opts.BaseRegistryPort,
		NodesPerWorker:       nodesPerWorker,
		NodeCPU:              nodeCPU,
		NodeMemoryGB:         nodeMemGB,
		NodePods:             nodePods,
		WorkloadNamespace:    opts.WorkloadNamespace,
		ResourceFlavorName:   opts.ResourceFlavor,
		ClusterQueueName:     opts.ClusterQueue,
		LocalQueueName:       opts.LocalQueue,
		AdmissionCheckName:   opts.AdmissionCheck,
		MultiKueueConfigName: opts.MultiKueueConfig,
		QueueingStrategy:     queueingStrategy,
	})
	if err != nil {
		return nil, err
	}

	if isCleanupMode {
		return &ValidatedMultiKueueDemo{
			Options:       opts,
			Topology:      topo,
			WorkerCount:   workerCount,
			IsCleanupMode: true,
		}, nil
	}

	if opts.SetupOnly && opts.CleanupAfter {
		return nil, fmt.Errorf("--setup-only leaves the federation running and cannot be combined with --cleanup-after.")
	}

	if opts.SkipChamberDeploy {
		var deployOnly []string
		if opts.FairSharing != nil {
			deployOnly = append(deployOnly, "--fair-sharing / --no-fair-sharing")
		}
		if opts.FairSharingStrategies != "" {
			deployOnly = append(deployOnly, "--fair-sharing-strategies")
		}
		if opts.KueueFeatureGates != "" {
			deployOnly = append(deployOnly, "--kueue-feature-gates")
		}
		if opts.KueueImage != "" {
			deployOnly = append(deployOnly, "--kueue-image")
		}
		if opts.ManagerKueueImage != "" {
			deployOnly = append(deployOnly, "--manager-kueue-image")
		}
		if opts.WorkerKueueImage != "" {
			deployOnly = append(deployOnly, "--worker-kueue-image")
		}
		if opts.KueueBuildDir != "" {
			deployOnly = append(deployOnly, "--kueue-build-dir")
		}
		if len(deployOnly) > 0 {
			return nil, fmt.Errorf(
				"%s cannot be combined with --skip-chamber-deploy because Kueue controller images and configuration are only applied when deploying chambers.",
				strings.Join(deployOnly, ", "),
			)
		}
	}

	enableFS, err := schema.ResolveFairSharingSetting(opts.FairSharing, opts.SkipChamberDeploy, nil)
	if err != nil {
		return nil, err
	}
	profile, err := schema.NormalizeResourceProfile(opts.ResourceProfile)
	if err != nil {
		return nil, err
	}
	scrapeInterval := schema.NormalizeScrapeInterval(opts.ScrapeInterval)

	var fsStrats []string
	if opts.FairSharingStrategies != "" {
		fsStrats, err = parseFairSharingStrategiesCSV(opts.FairSharingStrategies)
		if err != nil {
			return nil, err
		}
	}
	kueueFGs, err := chamber.ParseFeatureGatesArg(opts.KueueFeatureGates)
	if err != nil {
		return nil, err
	}

	watch, noCleanup := opts.Watch, opts.NoCleanup
	if opts.CleanupAfter {
		noCleanup, watch = false, true
	} else if opts.SetupOnly || opts.SkipChamberDeploy || !watch {
		noCleanup = true
	}

	var watchTimeout *time.Duration
	if opts.WatchTimeout != "" {
		wtSec, ok, wtErr := schema.ParseDurationSeconds(opts.WatchTimeout)
		if wtErr != nil {
			return nil, wtErr
		}
		if !ok || math.IsNaN(wtSec) || math.IsInf(wtSec, 0) || wtSec <= 0.0 {
			return nil, fmt.Errorf("--watch-timeout must be > 0, got %q", opts.WatchTimeout)
		}
		d := time.Duration(wtSec * float64(time.Second))
		watchTimeout = &d
	}

	var execSec float64
	if !opts.SetupOnly {
		execSec, err = validateMultiKueueJobSetArgs(opts)
		if err != nil {
			return nil, err
		}
	}

	opts.ResourceProfile = profile
	opts.ScrapeInterval = scrapeInterval
	opts.Watch = watch
	opts.NoCleanup = noCleanup
	return &ValidatedMultiKueueDemo{
		Options:               opts,
		Topology:              topo,
		WorkerCount:           workerCount,
		IsCleanupMode:         false,
		EnableFairSharing:     enableFS,
		FairSharingStrategies: fsStrats,
		KueueFeatureGates:     kueueFGs,
		ExecSeconds:           execSec,
		WatchTimeout:          watchTimeout,
		ScrapeInterval:        scrapeInterval,
		ResourceProfile:       profile,
		Watch:                 watch,
		NoCleanup:             noCleanup,
	}, nil
}

// MaxConcurrentPodsAcrossWorkers returns the maximum number of identical (cpu, memGB) pods
// that fit concurrently in a single wave on every worker cluster in topology.
func MaxConcurrentPodsAcrossWorkers(topology *chamber.MultiKueueTopology, cpu, memGB int) int {
	if topology == nil || len(topology.Workers) == 0 || cpu <= 0 || memGB <= 0 {
		return 0
	}
	best := -1
	for _, w := range topology.Workers {
		perNode := min(w.NodeCPU/cpu, w.NodeMemoryGB/memGB, w.NodePods)
		capPods := w.NodeCount * perNode
		if best < 0 || capPods < best {
			best = capPods
		}
	}
	if best < 0 {
		return 0
	}
	return best
}

func minWorkerSlots(topology *chamber.MultiKueueTopology, cpu, memGB int) (int, int) {
	minCPU := topology.Workers[0].NodeCPU / cpu
	minMem := topology.Workers[0].NodeMemoryGB / memGB
	for _, w := range topology.Workers[1:] {
		if c := w.NodeCPU / cpu; c < minCPU {
			minCPU = c
		}
		if m := w.NodeMemoryGB / memGB; m < minMem {
			minMem = m
		}
	}
	return minCPU, minMem
}

// BuildDemoJobSetsForTopology generates deterministic JobSets jointly clamped to fit
// every worker's quota AND discrete per-node bin-packing in a single wave.
func BuildDemoJobSetsForTopology(topology *chamber.MultiKueueTopology, opts MultiKueueDemoOptions) ([]map[string]any, int, error) {
	execSec, err := validateMultiKueueJobSetArgs(opts)
	if err != nil {
		return nil, 0, err
	}
	if opts.JobSets == 0 {
		return []map[string]any{}, 0, nil
	}
	if topology == nil || len(topology.Workers) == 0 {
		return nil, 0, fmt.Errorf("topology must define at least one worker")
	}

	minNodeCPU := topology.Workers[0].NodeCPU
	minNodeMem := topology.Workers[0].NodeMemoryGB
	for _, w := range topology.Workers {
		if w.NodeCount < 1 || w.NodeCPU < 1 || w.NodeMemoryGB < 1 || w.NodePods < 1 {
			return nil, 0, fmt.Errorf("worker %q has invalid node geometry", w.ClusterName)
		}
		if w.NodeCPU < minNodeCPU {
			minNodeCPU = w.NodeCPU
		}
		if w.NodeMemoryGB < minNodeMem {
			minNodeMem = w.NodeMemoryGB
		}
	}

	effMinCPU := min(opts.MinCPU, minNodeCPU)
	effMaxCPU := min(max(effMinCPU, opts.MaxCPU), minNodeCPU)
	effMinMem := min(opts.MinMemGB, minNodeMem)
	effMaxMem := min(max(effMinMem, opts.MaxMemGB), minNodeMem)

	podsSpan := max(1, opts.MaxPods-opts.MinPods+1)
	cpuSpan := max(1, effMaxCPU-effMinCPU+1)
	memSpan := max(1, effMaxMem-effMinMem+1)
	pauseImg := opts.PauseImage
	if strings.TrimSpace(pauseImg) == "" {
		pauseImg = schema.DefaultPauseImage
	}

	minWorkerPods := topology.MinWorkerPods()
	minWorkerCPU := topology.MinWorkerCPU()
	minWorkerMem := topology.MinWorkerMemoryGB()

	docs := make([]map[string]any, 0, opts.JobSets)
	totalPods := 0
	for idx := 1; idx <= opts.JobSets; idx++ {
		name := fmt.Sprintf("jobset-%02d", idx)
		pods := opts.MinPods + ((idx*7 + 3) % podsSpan)
		cpu := effMinCPU + ((idx*3 + 1) % cpuSpan)
		memGB := effMinMem + ((idx*5 + 2) % memSpan)

		maxPack := MaxConcurrentPodsAcrossWorkers(topology, cpu, memGB)
		for pods > maxPack {
			cpuSlots, memSlots := minWorkerSlots(topology, cpu, memGB)
			if cpuSlots <= memSlots && cpu > effMinCPU {
				cpu--
			} else if memGB > effMinMem {
				memGB--
			} else if cpu > effMinCPU {
				cpu--
			} else {
				pods = max(1, maxPack)
				break
			}
			maxPack = MaxConcurrentPodsAcrossWorkers(topology, cpu, memGB)
		}

		pods = max(1, min(pods, maxPack, minWorkerPods, minWorkerCPU/cpu, minWorkerMem/memGB))
		totalPods += pods
		docs = append(docs, chamber.BuildJobSetManifest(chamber.JobSetOptions{
			Name:                name,
			Namespace:           topology.WorkloadNamespace,
			LocalQueueName:      topology.LocalQueueName,
			Pods:                pods,
			CPU:                 cpu,
			MemGi:               memGB,
			PodExecutionSeconds: execSec,
			PauseImage:          pauseImg,
		}))
	}
	return docs, totalPods, nil
}

// RunMultiKueueDemo executes the MultiKueue 1-manager + N-worker synthetic demo workflow
// directly in-process and returns a CLI exit code (0 on success, 2 on option error, 1 on runtime/JobSet failure).
func RunMultiKueueDemo(ctx context.Context, opts MultiKueueDemoOptions, stdout, stderr io.Writer) int {
	if ctx == nil {
		ctx = context.Background()
	}
	if stdout == nil {
		stdout = os.Stdout
	}
	if stderr == nil {
		stderr = os.Stderr
	}

	v, err := ValidateMultiKueueDemoOptions(opts)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 2
	}
	h := resolveMultiKueueHooks(v.Options.hooks)
	topo := v.Topology

	if v.Options.Cleanup {
		if v.Options.ExplicitDryRun {
			nsList := federationNamespaceList(topo)
			_, _ = fmt.Fprintf(stdout, "[dry-run] Would tear down MultiKueue chambers: %s\n", strings.Join(nsList, ", "))
			return 0
		}
		fed, fErr := h.createFederation(topo, chamber.CreateMultiKueueFederationOptions{
			DeployDir:          v.Options.DeployDir,
			RootDir:            v.Options.RootDir,
			HostKubeconfigPath: v.Options.HostKubeconfigPath,
		})
		if fErr != nil {
			_, _ = fmt.Fprintf(stderr, "ERROR: %v\n", fErr)
			return 1
		}
		defer fed.Close()
		if errs := h.cleanupChambers(ctx, fed, false); len(errs) > 0 {
			_, _ = fmt.Fprintf(stderr, "ERROR: MultiKueue chamber cleanup failed:\n  - %s\n", strings.Join(errs, "\n  - "))
			return 1
		}
		return 0
	}

	if v.Options.CleanupWorkloads {
		if v.Options.ExplicitDryRun {
			nsList := federationNamespaceList(topo)
			_, _ = fmt.Fprintf(
				stdout,
				"[dry-run] Would delete workloads and MultiKueue objects across %d chamber(s) (workload namespace '%s'): %s\n",
				len(nsList), topo.WorkloadNamespace, strings.Join(nsList, ", "),
			)
			return 0
		}
		fed, fErr := h.createFederation(topo, chamber.CreateMultiKueueFederationOptions{
			DeployDir:          v.Options.DeployDir,
			RootDir:            v.Options.RootDir,
			HostKubeconfigPath: v.Options.HostKubeconfigPath,
		})
		if fErr != nil {
			_, _ = fmt.Fprintf(stderr, "ERROR: %v\n", fErr)
			return 1
		}
		defer fed.Close()
		if errs := h.cleanupWorkloads(ctx, fed); len(errs) > 0 {
			_, _ = fmt.Fprintf(stderr, "ERROR: MultiKueue workload cleanup failed:\n  - %s\n", strings.Join(errs, "\n  - "))
			return 1
		}
		_, _ = fmt.Fprintf(stdout, "==> Cleaned up workloads and MultiKueue objects across %d chamber(s).\n", 1+topo.WorkerCount())
		return 0
	}

	if v.Options.DryRun || v.Options.ExplicitDryRun {
		if err := renderMultiKueueDryRun(stdout, v); err != nil {
			_, _ = fmt.Fprintf(stderr, "ERROR: %v\n", err)
			return 1
		}
		return 0
	}

	enableFS := v.EnableFairSharing
	fed, err := h.createFederation(topo, chamber.CreateMultiKueueFederationOptions{
		ScrapeInterval:        v.ScrapeInterval,
		RegistryMemoryLimit:   v.Options.RegistryMemoryLimit,
		ResourceProfile:       v.ResourceProfile,
		KueueImage:            v.Options.KueueImage,
		KueueBuildDir:         v.Options.KueueBuildDir,
		ManagerKueueImage:     v.Options.ManagerKueueImage,
		WorkerKueueImage:      v.Options.WorkerKueueImage,
		EnableFairSharing:     &enableFS,
		FairSharingStrategies: slices.Clone(v.FairSharingStrategies),
		KueueFeatureGates:     maps.Clone(v.KueueFeatureGates),
		DeployDir:             v.Options.DeployDir,
		RootDir:               v.Options.RootDir,
		HostKubeconfigPath:    v.Options.HostKubeconfigPath,
	})
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}

	shouldCleanup := !v.NoCleanup
	failedJobSets, runErr := executeMultiKueueLiveDemo(ctx, fed, v, h, shouldCleanup, stdout, stderr)
	if runErr != nil {
		_, _ = fmt.Fprintf(stderr, "ERROR: %v\n", runErr)
		return 1
	}
	if failedJobSets > 0 {
		_, _ = fmt.Fprintf(stderr, "ERROR: %d JobSet(s) failed during MultiKueue run.\n", failedJobSets)
	}
	if !shouldCleanup {
		printMultiKueueKeepInstructions(stdout, fed)
	}
	if failedJobSets > 0 {
		return 1
	}
	return 0
}
