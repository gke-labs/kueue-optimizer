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
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// MultiKueueDemoOptions configures RunMultiKueueDemo.
type MultiKueueDemoOptions struct {
	CommonDemoOptions

	Workers            *int
	NamespacePrefix    string
	ManagerNamespace   string
	WorkerNamespaces   []string
	WorkerClusterNames []string
	AdmissionCheck     string
	MultiKueueConfig   string
	WatchTimeout       string

	BasePort           int
	BasePrometheusPort *int
	BaseRegistryPort   *int
	ManagerKueueImage  string
	WorkerKueueImage   string
	SetupOnly          bool
	ExplicitDryRun     bool
	MetricsJSONOut     string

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
	common := defaultCommonDemoOptions(8, 60)
	basePort := common.readEnvInt("LOCAL_APISERVER_PORT", schema.DefaultAPIServerPort, true)
	return MultiKueueDemoOptions{
		CommonDemoOptions:  common,
		NamespacePrefix:    schema.EnvStr("MULTIKUEUE_NAMESPACE_PREFIX", schema.DefaultMultiKueueNamespacePrefix),
		ManagerNamespace:   strings.TrimSpace(os.Getenv("MANAGER_NAMESPACE")),
		WorkerNamespaces:   schema.SplitCSVArg(os.Getenv("WORKER_NAMESPACES")),
		WorkerClusterNames: schema.SplitCSVArg(os.Getenv("WORKER_CLUSTER_NAMES")),
		AdmissionCheck:     schema.EnvStr("ADMISSION_CHECK_NAME", schema.DefaultMultiKueueAdmissionCheckName),
		MultiKueueConfig:   schema.EnvStr("MULTIKUEUE_CONFIG_NAME", schema.DefaultMultiKueueConfigName),
		WatchTimeout:       strings.TrimSpace(os.Getenv("WATCH_TIMEOUT")),
		BasePort:           basePort,
		ManagerKueueImage:  strings.TrimSpace(os.Getenv("MANAGER_KUEUE_IMAGE")),
		WorkerKueueImage:   strings.TrimSpace(os.Getenv("WORKER_KUEUE_IMAGE")),
	}
}

func resolveMultiKueueWorkerCount(opts MultiKueueDemoOptions) (int, error) {
	if opts.Workers != nil {
		return *opts.Workers, nil
	}
	if len(opts.WorkerNamespaces) > 0 {
		return len(opts.WorkerNamespaces), nil
	}
	if len(opts.WorkerClusterNames) > 0 {
		return len(opts.WorkerClusterNames), nil
	}
	return schema.EnvInt("WORKER_COUNT", 3)
}

func validateMultiKueueJobSetArgs(opts MultiKueueDemoOptions) (float64, error) {
	if err := validateDemoJobSetDims(opts.CommonDemoOptions, true); err != nil {
		return 0, err
	}
	return parsePositiveDurationSeconds(opts.ExecSeconds, "--exec-seconds", "must be > 0")
}

// ValidateMultiKueueDemoOptions validates MultiKueueDemoOptions and constructs the topology.
// Cleanup modes (--cleanup / --cleanup-workloads) take precedence over DRY_RUN=true env var,
// deploy-only controller checks, and JobSet validation, using dummy 1-node geometry so invalid
// NODE_COUNT / POD_EXECUTION_SECONDS env vars never block cleanup.
func ValidateMultiKueueDemoOptions(opts MultiKueueDemoOptions) (*ValidatedMultiKueueDemo, error) {
	opts.trimCommonStrings()
	opts.ManagerKueueImage = strings.TrimSpace(opts.ManagerKueueImage)
	opts.WorkerKueueImage = strings.TrimSpace(opts.WorkerKueueImage)
	opts.WatchTimeout = strings.TrimSpace(opts.WatchTimeout)
	opts.MetricsJSONOut = strings.TrimSpace(opts.MetricsJSONOut)

	isCleanupMode := opts.Cleanup || opts.CleanupWorkloads
	if err := opts.checkEnvErrors(isCleanupMode); err != nil {
		return nil, err
	}
	workerCount, err := resolveMultiKueueWorkerCount(opts)
	if err != nil {
		return nil, err
	}
	if opts.ExplicitDryRun {
		opts.DryRun = true
	}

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

	if opts.ExplicitNoCleanup {
		opts.NoCleanup = true
	}
	if opts.SetupOnly && opts.CleanupAfter {
		return nil, fmt.Errorf("--setup-only leaves the federation running and cannot be combined with --cleanup-after")
	}
	if err := validateDemoCleanupFlags(opts.CommonDemoOptions); err != nil {
		return nil, err
	}

	if opts.SkipChamberDeploy {
		var deployOnly []string
		for _, chk := range []struct {
			set  bool
			flag string
		}{
			{opts.FairSharing != nil, "--fair-sharing / --no-fair-sharing"},
			{opts.FairSharingStrategies != "", "--fair-sharing-strategies"},
			{opts.KueueFeatureGates != "", "--kueue-feature-gates"},
			{opts.KueueImage != "", "--kueue-image"},
			{opts.ManagerKueueImage != "", "--manager-kueue-image"},
			{opts.WorkerKueueImage != "", "--worker-kueue-image"},
			{opts.KueueBuildDir != "", "--kueue-build-dir"},
		} {
			if chk.set {
				deployOnly = append(deployOnly, chk.flag)
			}
		}
		if len(deployOnly) > 0 {
			return nil, fmt.Errorf(
				"%s cannot be combined with --skip-chamber-deploy because Kueue controller images and configuration are only applied when deploying chambers",
				strings.Join(deployOnly, ", "),
			)
		}
	}

	ctrlCfg, err := resolveCommonControllerConfig(opts.CommonDemoOptions, opts.SkipChamberDeploy, false)
	if err != nil {
		return nil, err
	}
	profile, scrapeInterval, err := normalizeProfileAndScrape(opts.CommonDemoOptions)
	if err != nil {
		return nil, err
	}
	watch, noCleanup := resolveWatchAndNoCleanup(opts.CommonDemoOptions, opts.SetupOnly)

	var watchTimeout *time.Duration
	if opts.WatchTimeout != "" {
		wtSec, wtErr := parsePositiveDurationSeconds(opts.WatchTimeout, "--watch-timeout", "must be > 0")
		if wtErr != nil {
			return nil, wtErr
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
		EnableFairSharing:     ctrlCfg.enableFairSharing,
		FairSharingStrategies: ctrlCfg.fairSharingStrategies,
		KueueFeatureGates:     ctrlCfg.kueueFeatureGates,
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
	return max(0, best)
}

func minWorkerSlots(topology *chamber.MultiKueueTopology, cpu, memGB int) (int, int) {
	minCPU := topology.Workers[0].NodeCPU / cpu
	minMem := topology.Workers[0].NodeMemoryGB / memGB
	for _, w := range topology.Workers[1:] {
		minCPU = min(minCPU, w.NodeCPU/cpu)
		minMem = min(minMem, w.NodeMemoryGB/memGB)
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
		minNodeCPU = min(minNodeCPU, w.NodeCPU)
		minNodeMem = min(minNodeMem, w.NodeMemoryGB)
	}

	effMinCPU := min(opts.MinCPU, minNodeCPU)
	effMaxCPU := min(max(effMinCPU, opts.MaxCPU), minNodeCPU)
	effMinMem := min(opts.MinMemGB, minNodeMem)
	effMaxMem := min(max(effMinMem, opts.MaxMemGB), minNodeMem)
	minWorkerPods := topology.MinWorkerPods()
	minWorkerCPU := topology.MinWorkerCPU()
	minWorkerMem := topology.MinWorkerMemoryGB()

	docs, totalPods := buildDemoJobSetList(
		opts.CommonDemoOptions, topology.WorkloadNamespace, topology.LocalQueueName,
		effMinCPU, effMaxCPU, effMinMem, effMaxMem, execSec,
		func(pods, cpu, memGB int) (int, int, int) {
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
			return pods, cpu, memGB
		},
	)
	return docs, totalPods, nil
}

func federationIOOverrides(topo *chamber.MultiKueueTopology, stdout, stderr io.Writer) (func(*chamber.ChamberOptions), map[string]func(*chamber.ChamberOptions)) {
	applyIO := func(co *chamber.ChamberOptions) {
		co.Out = stdout
		co.ErrOut = stderr
	}
	workerOverrides := make(map[string]func(*chamber.ChamberOptions), len(topo.Workers))
	for _, w := range topo.Workers {
		workerOverrides[w.ClusterName] = applyIO
	}
	return applyIO, workerOverrides
}

func runMultiKueueCleanupAction(
	ctx context.Context,
	topo *chamber.MultiKueueTopology,
	opts MultiKueueDemoOptions,
	h multiKueueRuntimeHooks,
	dryRunMsg, errLabel, successMsg string,
	action func(context.Context, *chamber.MultiKueueFederation) []string,
	stdout, stderr io.Writer,
) int {
	if opts.ExplicitDryRun {
		_, _ = fmt.Fprintln(stdout, dryRunMsg)
		return 0
	}
	mgrOvr, wrkOvr := federationIOOverrides(topo, stdout, stderr)
	fed, fErr := h.createFederation(topo, chamber.CreateMultiKueueFederationOptions{
		DeployDir:          opts.DeployDir,
		RootDir:            opts.RootDir,
		HostKubeconfigPath: opts.HostKubeconfigPath,
		ManagerOverrides:   mgrOvr,
		WorkerOverrides:    wrkOvr,
	})
	if fErr != nil {
		_, _ = fmt.Fprintf(stderr, "ERROR: %v\n", fErr)
		return 1
	}
	defer fed.Close()
	if errs := action(ctx, fed); len(errs) > 0 {
		_, _ = fmt.Fprintf(stderr, "ERROR: %s:\n  - %s\n", errLabel, strings.Join(errs, "\n  - "))
		return 1
	}
	if successMsg != "" {
		_, _ = fmt.Fprintln(stdout, successMsg)
	}
	return 0
}

// RunMultiKueueDemo executes the MultiKueue 1-manager + N-worker synthetic demo workflow
// directly in-process and returns a CLI exit code (0 on success, 2 on option error, 1 on runtime/JobSet failure).
func RunMultiKueueDemo(ctx context.Context, opts MultiKueueDemoOptions, stdout, stderr io.Writer) int {
	ctx, stdout, stderr = normalizeDemoIO(ctx, stdout, stderr)

	v, err := ValidateMultiKueueDemoOptions(opts)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 2
	}
	h := resolveMultiKueueHooks(v.Options.hooks)
	topo := v.Topology

	if v.Options.Cleanup {
		nsList := federationNamespaceList(topo)
		return runMultiKueueCleanupAction(
			ctx, topo, v.Options, h,
			fmt.Sprintf("[dry-run] Would tear down MultiKueue chambers: %s", strings.Join(nsList, ", ")),
			"MultiKueue chamber cleanup failed",
			"",
			func(runCtx context.Context, fed *chamber.MultiKueueFederation) []string {
				return h.cleanupChambers(runCtx, fed, false)
			},
			stdout, stderr,
		)
	}

	if v.Options.CleanupWorkloads {
		nsList := federationNamespaceList(topo)
		return runMultiKueueCleanupAction(
			ctx, topo, v.Options, h,
			fmt.Sprintf("[dry-run] Would delete workloads and MultiKueue objects across %d chamber(s) (workload namespace '%s'): %s",
				len(nsList), topo.WorkloadNamespace, strings.Join(nsList, ", ")),
			"MultiKueue workload cleanup failed",
			fmt.Sprintf("==> Cleaned up workloads and MultiKueue objects across %d chamber(s).", 1+topo.WorkerCount()),
			h.cleanupWorkloads,
			stdout, stderr,
		)
	}

	if v.Options.DryRun {
		if err := renderMultiKueueDryRun(stdout, v); err != nil {
			_, _ = fmt.Fprintf(stderr, "ERROR: %v\n", err)
			return 1
		}
		return 0
	}

	enableFS := v.EnableFairSharing
	mgrOvr, wrkOvr := federationIOOverrides(topo, stdout, stderr)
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
		ManagerOverrides:      mgrOvr,
		WorkerOverrides:       wrkOvr,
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
