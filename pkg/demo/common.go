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
	"math"
	"os"
	"strings"
	"time"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/metrics"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// Default demo queue and namespace names.
const (
	DefaultDemoWorkloadNamespace = "ai-lab"
	DefaultDemoClusterQueue      = "ai-lab-cq"
	DefaultDemoLocalQueue        = "ai-lab-lq"

	defaultDemoPollInterval     = 3 * time.Second
	defaultSingleCleanupTimeout = 60 * time.Second
)

type envParseError struct {
	envVar   string
	critical bool
	err      error
}

// CommonDemoOptions holds options shared between SingleDemoOptions and MultiKueueDemoOptions.
type CommonDemoOptions struct {
	WorkloadNamespace     string
	QueueingMode          string
	FairSharing           *bool
	FairSharingStrategies string
	PauseImage            string
	ScrapeInterval        string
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
	CleanupAfter      bool
	ExplicitNoCleanup bool
	ExplicitNoWatch   bool

	DeployDir          string
	RootDir            string
	HostKubeconfigPath string
	PromClientFactory  func(ctx context.Context, opts metrics.PrometheusClientOptions) metrics.PromQuerier
	PollInterval       time.Duration
	CleanupTimeout     time.Duration

	envErrors []envParseError
}

func defaultCommonDemoOptions(defaultNodes, defaultJobSets int) CommonDemoOptions {
	c := CommonDemoOptions{
		WorkloadNamespace:     schema.EnvStr("WORKLOAD_NAMESPACE", DefaultDemoWorkloadNamespace),
		QueueingMode:          envQueueingMode("StrictFIFO"),
		FairSharingStrategies: strings.TrimSpace(os.Getenv("FAIR_SHARING_STRATEGIES")),
		PauseImage:            schema.EnvStr("PAUSE_IMAGE", schema.DefaultPauseImage),
		ScrapeInterval:        schema.EnvStr("PROMETHEUS_SCRAPE_INTERVAL", schema.DefaultScrapeInterval),
		RegistryMemoryLimit:   schema.EnvStr("REGISTRY_MEMORY_LIMIT", schema.DefaultRegistryMemoryLimit),
		ResourceProfile:       strings.ToLower(schema.EnvStr("CHAMBER_RESOURCE_PROFILE", schema.DefaultResourceProfile)),
		KueueImage:            strings.TrimSpace(os.Getenv("KUEUE_IMAGE")),
		KueueBuildDir:         strings.TrimSpace(os.Getenv("KUEUE_BUILD_DIR")),
		KueueFeatureGates:     strings.TrimSpace(os.Getenv("KUEUE_FEATURE_GATES")),
		Cleanup:               schema.EnvBool("CLEANUP", false),
		CleanupWorkloads:      schema.EnvBool("CLEANUP_WORKLOADS", false),
		DryRun:                schema.EnvBool("DRY_RUN", false),
		ResourceFlavor:        schema.EnvStr("RESOURCE_FLAVOR_NAME", schema.DefaultFlavorName),
		ClusterQueue:          schema.EnvStr("CLUSTER_QUEUE_NAME", DefaultDemoClusterQueue),
		LocalQueue:            schema.EnvStr("LOCAL_QUEUE_NAME", DefaultDemoLocalQueue),
		ExecSeconds:           schema.EnvStr("POD_EXECUTION_SECONDS", "10"),
		Watch:                 schema.EnvBool("WATCH", true),
		NoCleanup:             schema.EnvBool("NO_CLEANUP", false),
		PollInterval:          defaultDemoPollInterval,
	}
	c.Nodes = c.readEnvInt("NODE_COUNT", defaultNodes, false)
	c.NodeCPU = c.readEnvInt("NODE_CPU", 4, false)
	c.NodeMemoryGB = c.readEnvInt("NODE_MEMORY_GB", 16, false)
	c.NodePods = c.readEnvInt("NODE_PODS", 110, false)
	c.JobSets = c.readEnvInt("JOBSET_COUNT", defaultJobSets, false)
	c.MinPods = c.readEnvInt("MIN_PODS", 5, false)
	c.MaxPods = c.readEnvInt("MAX_PODS", 10, false)
	c.MinCPU = c.readEnvInt("MIN_CPU", 1, false)
	c.MaxCPU = c.readEnvInt("MAX_CPU", 4, false)
	c.MinMemGB = c.readEnvInt("MIN_MEM_GB", 4, false)
	c.MaxMemGB = c.readEnvInt("MAX_MEM_GB", 12, false)
	return c
}

func (c *CommonDemoOptions) readEnvInt(name string, def int, critical bool) int {
	val, err := schema.EnvInt(name, def)
	if err != nil {
		c.envErrors = append(c.envErrors, envParseError{
			envVar:   name,
			critical: critical,
			err:      err,
		})
		return def
	}
	return val
}

func (c CommonDemoOptions) checkEnvErrors(cleanupMode bool) error {
	for _, e := range c.envErrors {
		if !cleanupMode || e.critical {
			return e.err
		}
	}
	return nil
}

func multiKueueCleanupTimeout(numWorkers int) time.Duration {
	return 60*time.Second + 30*time.Second*time.Duration(max(0, numWorkers))
}

func (c *CommonDemoOptions) trimCommonStrings() {
	c.FairSharingStrategies = strings.TrimSpace(c.FairSharingStrategies)
	c.KueueFeatureGates = strings.TrimSpace(c.KueueFeatureGates)
	c.KueueImage = strings.TrimSpace(c.KueueImage)
	c.KueueBuildDir = strings.TrimSpace(c.KueueBuildDir)
}

func (c CommonDemoOptions) effectivePollInterval() time.Duration {
	if c.PollInterval > 0 {
		return c.PollInterval
	}
	return defaultDemoPollInterval
}

func envQueueingMode(def string) string {
	if v := schema.EnvStr("QUEUEING_MODE", ""); v != "" {
		return v
	}
	return schema.EnvStr("QUEUEING_STRATEGY", def)
}

func normalizeDemoIO(ctx context.Context, stdout, stderr io.Writer) (context.Context, io.Writer, io.Writer) {
	if ctx == nil {
		ctx = context.Background()
	}
	if stdout == nil {
		stdout = os.Stdout
	}
	if stderr == nil {
		stderr = os.Stderr
	}
	return ctx, stdout, stderr
}

func parsePositiveDurationSeconds(raw, flagName, nonPosDesc string) (float64, error) {
	sec, ok, err := schema.ParseDurationSeconds(raw)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", flagName, err)
	}
	if !ok || math.IsNaN(sec) || math.IsInf(sec, 0) || sec <= 0.0 {
		if nonPosDesc == "" {
			nonPosDesc = "must be finite and > 0"
		}
		return 0, fmt.Errorf("%s %s, got %q", flagName, nonPosDesc, raw)
	}
	return sec, nil
}

func validateDemoJobSetDims(c CommonDemoOptions, checkMaxPositive bool) error {
	if c.JobSets < 0 {
		return fmt.Errorf("--jobsets must be >= 0, got %d", c.JobSets)
	}
	bounds := []struct {
		minFlag, maxFlag string
		minVal, maxVal   int
	}{
		{"--min-pods", "--max-pods", c.MinPods, c.MaxPods},
		{"--min-cpu", "--max-cpu", c.MinCPU, c.MaxCPU},
		{"--min-mem-gb", "--max-mem-gb", c.MinMemGB, c.MaxMemGB},
	}
	for _, b := range bounds {
		if b.minVal <= 0 {
			if checkMaxPositive {
				return fmt.Errorf("%s must be >= 1, got %d", b.minFlag, b.minVal)
			}
			return fmt.Errorf("%s must be > 0, got %d", b.minFlag, b.minVal)
		}
		if checkMaxPositive && b.maxVal <= 0 {
			return fmt.Errorf("%s must be >= 1, got %d", b.maxFlag, b.maxVal)
		}
	}
	for _, b := range bounds {
		if b.minVal > b.maxVal {
			return fmt.Errorf("%s (%d) must be <= %s (%d)", b.minFlag, b.minVal, b.maxFlag, b.maxVal)
		}
	}
	return nil
}

func validateDemoCleanupFlags(c CommonDemoOptions) error {
	if c.CleanupAfter && c.ExplicitNoCleanup {
		return fmt.Errorf("--cleanup-after and --no-cleanup / --keep cannot be combined")
	}
	if c.CleanupAfter && c.ExplicitNoWatch {
		return fmt.Errorf("--cleanup-after requires watching until completion and cannot be combined with --no-watch")
	}
	return nil
}

func resolveWatchAndNoCleanup(c CommonDemoOptions, forceNoCleanup bool) (watch, noCleanup bool) {
	watch, noCleanup = c.Watch, c.NoCleanup
	if c.CleanupAfter {
		return true, false
	}
	if forceNoCleanup || c.SkipChamberDeploy || !watch {
		noCleanup = true
	}
	return watch, noCleanup
}

func normalizeProfileAndScrape(c CommonDemoOptions) (profile, scrapeInterval string, err error) {
	profile, err = schema.NormalizeResourceProfile(c.ResourceProfile)
	if err != nil {
		return "", "", err
	}
	return profile, schema.NormalizeScrapeInterval(c.ScrapeInterval), nil
}

type commonControllerConfig struct {
	enableFairSharing     bool
	fairSharingStrategies []string
	kueueFeatureGates     map[string]bool
}

func resolveCommonControllerConfig(c CommonDemoOptions, rejectFSOverride, parseDefaultFSStrategies bool) (commonControllerConfig, error) {
	enableFS, err := schema.ResolveFairSharingSetting(c.FairSharing, rejectFSOverride, nil)
	if err != nil {
		return commonControllerConfig{}, err
	}
	var fsStrats []string
	if parseDefaultFSStrategies || c.FairSharingStrategies != "" {
		fsStrats, err = chamber.ParseFairSharingStrategiesArg(c.FairSharingStrategies, "--fair-sharing-strategies")
		if err != nil {
			return commonControllerConfig{}, err
		}
	}
	kueueFGs, err := chamber.ParseFeatureGatesArg(c.KueueFeatureGates)
	if err != nil {
		return commonControllerConfig{}, err
	}
	return commonControllerConfig{
		enableFairSharing:     enableFS,
		fairSharingStrategies: fsStrats,
		kueueFeatureGates:     kueueFGs,
	}, nil
}

func buildDemoJobSetList(
	c CommonDemoOptions,
	namespace, localQueue string,
	minCPU, maxCPU, minMemGB, maxMemGB int,
	execSeconds float64,
	clamp func(pods, cpu, memGB int) (int, int, int),
) ([]map[string]any, int) {
	if c.JobSets <= 0 {
		return []map[string]any{}, 0
	}
	podsSpan := max(1, c.MaxPods-c.MinPods+1)
	cpuSpan := max(1, maxCPU-minCPU+1)
	memSpan := max(1, maxMemGB-minMemGB+1)
	pauseImg := c.PauseImage
	if strings.TrimSpace(pauseImg) == "" {
		pauseImg = schema.DefaultPauseImage
	}

	docs := make([]map[string]any, 0, c.JobSets)
	totalPods := 0
	for idx := 1; idx <= c.JobSets; idx++ {
		pods := c.MinPods + ((idx*7 + 3) % podsSpan)
		cpu := minCPU + ((idx*3 + 1) % cpuSpan)
		memGB := minMemGB + ((idx*5 + 2) % memSpan)
		if clamp != nil {
			pods, cpu, memGB = clamp(pods, cpu, memGB)
		}
		totalPods += pods
		docs = append(docs, chamber.BuildJobSetManifest(chamber.JobSetOptions{
			Name:                fmt.Sprintf("jobset-%02d", idx),
			Namespace:           namespace,
			LocalQueueName:      localQueue,
			Pods:                pods,
			CPU:                 cpu,
			MemGi:               memGB,
			PodExecutionSeconds: execSeconds,
			PauseImage:          pauseImg,
		}))
	}
	return docs, totalPods
}

type commonDemoHooks struct {
	readLiveFairSharing func(ctx context.Context, mgr *chamber.ChamberManager) (*bool, error)
	waitForPromScrape   func(ctx context.Context, mgr *chamber.ChamberManager, targetEpoch float64) (int64, error)
	sleep               func(ctx context.Context, d time.Duration) error
	nowEpoch            func() float64
}

func (h *commonDemoHooks) fillDefaults() {
	if h.readLiveFairSharing == nil {
		h.readLiveFairSharing = func(ctx context.Context, mgr *chamber.ChamberManager) (*bool, error) {
			return mgr.ReadLiveKueueFairSharing(ctx)
		}
	}
	if h.waitForPromScrape == nil {
		h.waitForPromScrape = func(ctx context.Context, mgr *chamber.ChamberManager, targetEpoch float64) (int64, error) {
			return mgr.WaitForPrometheusScrape(ctx, targetEpoch)
		}
	}
	if h.sleep == nil {
		h.sleep = schema.SleepContext
	}
	if h.nowEpoch == nil {
		h.nowEpoch = func() float64 { return float64(time.Now().UnixNano()) / 1e9 }
	}
}

func clusterQueueWorkloadCounts(snap chamber.ClusterStatusSnapshot, clusterQueue string) (admitted, pending int) {
	admitted, pending = snap.WorkloadsAdmitted, snap.WorkloadsPending
	if val, ok := snap.CQAdmittedByName[clusterQueue]; ok {
		admitted = val
	}
	if val, ok := snap.CQPendingByName[clusterQueue]; ok {
		pending = val
	}
	return admitted, pending
}

func writeDryRunManifestSection(out io.Writer, first bool, header string, docs []map[string]any) {
	if !first {
		_, _ = fmt.Fprintln(out, "---")
	}
	_, _ = fmt.Fprintf(out, "# === %s ===\n", header)
	_, _ = io.WriteString(out, schema.DocsToPrettyYAML(docs))
}

func portForwardCmd(namespace string, port int) string {
	return fmt.Sprintf("make port-forward NAMESPACE=%s LOCAL_APISERVER_PORT=%d", namespace, port)
}

func writeKeepSection(out io.Writer, heading string, indentedLines ...string) {
	_, _ = fmt.Fprintf(out, "\n%s\n", heading)
	for _, line := range indentedLines {
		_, _ = fmt.Fprintf(out, "  %s\n", line)
	}
}
