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

package runner

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/metrics"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

type multiKueueRunPlan struct {
	MKBundle             *MultiKueueScenarioBundle
	MaxRunSeconds        *float64
	StatusIntervalSec    float64
	ControllerConfigs    map[string]*ResolvedChamberControllerConfig
	AutoScrapePlannedSec *float64
	ScrapeInterval       string
}

func namespaceExplicitlySet(rawArgv []string, env map[string]string) bool {
	if env == nil {
		if strings.TrimSpace(os.Getenv("NAMESPACE")) != "" {
			return true
		}
	} else if strings.TrimSpace(env["NAMESPACE"]) != "" {
		return true
	}
	for _, tok := range rawArgv {
		if tok == "--" {
			break
		}
		if tok == "--namespace" || tok == "-n" || strings.HasPrefix(tok, "--namespace=") {
			return true
		}
	}
	return false
}

func resolveMultiKueueChamberAddressOpts(opts TestrunnerOptions) (PlanMultiKueueChambersOptions, error) {
	prefix := strings.TrimSpace(opts.NamespacePrefix)
	if prefix == "" {
		if namespaceExplicitlySet(opts.RawArgv, nil) || (opts.Namespace != "" && opts.Namespace != schema.DefaultChamberNamespace) {
			prefix = opts.Namespace
		} else {
			prefix = schema.DefaultMultiKueueNamespacePrefix
		}
	}
	validPrefix, err := schema.ValidateDNSLabel(prefix, "namespace prefix")
	if err != nil {
		return PlanMultiKueueChambersOptions{}, err
	}

	rawBasePort := opts.Port
	if opts.BasePort != nil {
		rawBasePort = *opts.BasePort
	}
	if rawBasePort == 0 {
		rawBasePort = schema.DefaultAPIServerPort
	}
	basePort, err := schema.ValidateTCPPort(rawBasePort, "--base-port / --port")
	if err != nil {
		return PlanMultiKueueChambersOptions{}, err
	}

	if opts.BasePrometheusPort != nil && opts.PrometheusPort != nil && *opts.BasePrometheusPort != *opts.PrometheusPort {
		return PlanMultiKueueChambersOptions{}, fmt.Errorf("conflicting --base-prometheus-port (%d) and --prometheus-port (%d)", *opts.BasePrometheusPort, *opts.PrometheusPort)
	}
	effProm := opts.PrometheusPort
	if opts.BasePrometheusPort != nil {
		effProm = opts.BasePrometheusPort
	}
	if effProm != nil {
		v, err := schema.ValidateTCPPort(*effProm, "--base-prometheus-port / --prometheus-port")
		if err != nil {
			return PlanMultiKueueChambersOptions{}, err
		}
		effProm = &v
	}

	if opts.BaseRegistryPort != nil && opts.RegistryPort != nil && *opts.BaseRegistryPort != *opts.RegistryPort {
		return PlanMultiKueueChambersOptions{}, fmt.Errorf("conflicting --base-registry-port (%d) and --registry-port (%d)", *opts.BaseRegistryPort, *opts.RegistryPort)
	}
	effReg := opts.RegistryPort
	if opts.BaseRegistryPort != nil {
		effReg = opts.BaseRegistryPort
	}
	if effReg != nil {
		v, err := schema.ValidateTCPPort(*effReg, "--base-registry-port / --registry-port")
		if err != nil {
			return PlanMultiKueueChambersOptions{}, err
		}
		effReg = &v
	}

	return PlanMultiKueueChambersOptions{
		NamespacePrefix:    validPrefix,
		BasePort:           basePort,
		BasePrometheusPort: effProm,
		BaseRegistryPort:   effReg,
	}, nil
}

func parseDurationFlag(raw, flagName string, defaultVal float64, allowZero bool) (float64, error) {
	if strings.TrimSpace(raw) == "" {
		return defaultVal, nil
	}
	parsed, ok, err := schema.ParseDurationSeconds(raw)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", flagName, err)
	}
	if !ok {
		return defaultVal, nil
	}
	if parsed < 0 || (!allowZero && parsed <= 0) {
		op := "> 0"
		if allowZero {
			op = ">= 0"
		}
		return 0, fmt.Errorf("%s must be %s (got %q)", flagName, op, raw)
	}
	return parsed, nil
}

func planMultiKueueRun(opts TestrunnerOptions, errOut io.Writer) (*multiKueueRunPlan, error) {
	var maxRunSeconds *float64
	if strings.TrimSpace(opts.Duration) != "" {
		d, ok, err := schema.ParseDurationSeconds(opts.Duration)
		if err != nil {
			return nil, fmt.Errorf("--duration: %w", err)
		}
		if ok {
			maxRunSeconds = &d
		}
	}
	statusIntervalSec, err := parseDurationFlag(opts.StatusInterval, "--status-interval", 3.0, false)
	if err != nil {
		return nil, err
	}
	minPodDur, err := parseDurationFlag(opts.MinPodDuration, "--min-pod-duration", 0.1, false)
	if err != nil {
		return nil, err
	}
	infPodDur, err := parseDurationFlag(opts.InfinitePodDuration, "--infinite-pod-duration", DefaultInfinitePodDurationSec, false)
	if err != nil {
		return nil, err
	}
	defExecSec, err := parseDurationFlag(opts.DefaultExecSeconds, "--default-exec-seconds", schema.DefaultFallbackExecSec, false)
	if err != nil {
		return nil, err
	}
	initWin, err := parseDurationFlag(opts.InitialWindow, "--initial-window", 1.0, true)
	if err != nil {
		return nil, err
	}
	addrOpts, err := resolveMultiKueueChamberAddressOpts(opts)
	if err != nil {
		return nil, err
	}

	var normQS string
	if strings.TrimSpace(opts.QueueingMode) != "" {
		normQS, err = schema.NormalizeQueueingStrategy(opts.QueueingMode)
		if err != nil {
			return nil, err
		}
	}
	var intrOverride *schema.InterruptedDurationOverride
	if strings.TrimSpace(opts.InterruptedDurationOverride) != "" {
		intrOverride, err = schema.ParseInterruptedDurationOverride(opts.InterruptedDurationOverride)
		if err != nil {
			return nil, err
		}
	}
	infraNS := strings.TrimSpace(opts.InfraPodsNamespace)
	if infraNS == "" {
		infraNS = schema.DefaultInfraPodsNamespace
	}

	mkBundle, err := LoadMultiKueueScenarioBundle(opts.ScenarioDir, LoadMultiKueueOptions{
		NamespacePrefix:                 addrOpts.NamespacePrefix,
		BasePort:                        addrOpts.BasePort,
		BasePrometheusPort:              addrOpts.BasePrometheusPort,
		BaseRegistryPort:                addrOpts.BaseRegistryPort,
		Speedup:                         opts.Speedup,
		MinPodDurationSec:               minPodDur,
		InfinitePodDurationSec:          infPodDur,
		DefaultExecSec:                  defExecSec,
		InitialWindowSec:                &initWin,
		SkipInitialOffset:               opts.SkipInitialOffset,
		PauseImageOverride:              opts.PauseImage,
		OverrideWorkloadNamespace:       strings.TrimSpace(opts.WorkloadNamespace),
		OverrideQueueingStrategy:        normQS,
		OverrideCQFairSharingPreemption: opts.CQFairSharingPreemption,
		InfraPodsNamespace:              infraNS,
		InterruptedDurationMultiplier:   opts.InterruptedDurationMultiplier,
		InterruptedDurationOverride:     intrOverride,
		MissingDurationPolicy:           opts.MissingDurationPolicy,
		ErrOut:                          errOut,
	})
	if err != nil {
		return nil, err
	}

	anyScenarioKueueCfg := false
	for _, nb := range mkBundle.ClusterBundles() {
		if nb.Bundle.KueueConfiguration != nil {
			anyScenarioKueueCfg = true
			break
		}
	}
	if opts.SkipChamberDeploy && (HasCLIControllerOverride(opts, true) || anyScenarioKueueCfg) {
		return nil, errors.New(
			"Scenario Kueue Configuration statements and controller config CLI flags (--fair-sharing-strategies, " +
				"--admission-fair-sharing*, --wait-for-pods-ready*, --kueue-feature-gates, --worker-lost-timeout, " +
				"--multikueue-gc-interval) cannot be combined with --skip-chamber-deploy because Kueue's controller " +
				"configuration is only applied when deploying a chamber.",
		)
	}

	scrapeInterval := schema.NormalizeScrapeInterval(opts.ScrapeInterval)
	var autoScrapePlanned *float64
	if !opts.SkipChamberDeploy && !ScrapeIntervalExplicitlySet(opts.RawArgv, nil) {
		var allBundles []*ScenarioBundle
		for _, nb := range mkBundle.ClusterBundles() {
			allBundles = append(allBundles, nb.Bundle)
		}
		plannedSec := PlannedMultiKueueReplaySeconds(allBundles, opts.Speedup, maxRunSeconds)
		chosen := DefaultScrapeInterval(plannedSec, scrapeInterval)
		if chosen != scrapeInterval {
			scrapeInterval = chosen
			autoScrapePlanned = &plannedSec
		}
	}

	ctrlConfigs := make(map[string]*ResolvedChamberControllerConfig, 1+len(mkBundle.WorkerOrder))
	for _, nb := range mkBundle.ClusterBundles() {
		cfg, err := ResolveChamberControllerConfig(opts, nb.Bundle.KueueConfiguration, maxRunSeconds, nb.ClusterKey == ManagementClusterKey)
		if err != nil {
			return nil, err
		}
		ctrlConfigs[nb.ClusterKey] = cfg
	}

	return &multiKueueRunPlan{
		MKBundle:             mkBundle,
		MaxRunSeconds:        maxRunSeconds,
		StatusIntervalSec:    statusIntervalSec,
		ControllerConfigs:    ctrlConfigs,
		AutoScrapePlannedSec: autoScrapePlanned,
		ScrapeInterval:       scrapeInterval,
	}, nil
}

// RunMultiKueueTestrunner executes the full MultiKueue runner lifecycle (cleanup, dry-run, or live run).
// Returns (exitCode, usageError, runtimeError).
func RunMultiKueueTestrunner(ctx context.Context, opts TestrunnerOptions, out, errOut io.Writer) (int, error, error) {
	if opts.CleanupWorkloads {
		return 2, errors.New("--cleanup-workloads is not supported for MultiKueue scenario directories; use --cleanup to tear down the management and worker chambers"), nil
	}
	if opts.Cleanup {
		if err := CleanupMultiKueueChambers(ctx, opts, out); err != nil {
			return 1, nil, err
		}
		return 0, nil, nil
	}
	plan, err := planMultiKueueRun(opts, errOut)
	if err != nil {
		return 2, err, nil
	}
	if skippedUpds := plan.MKBundle.TotalScheduledWorkflowUpdates(); skippedUpds > 0 && errOut != nil {
		fmt.Fprintf(errOut, "WARNING: %d scheduled workflow Update event(s) (Deployment scale, upgrade, pause) are not replayed in MultiKueue mode.\n", skippedUpds)
	}
	if opts.DryRun {
		PrintMultiKueueDryRun(plan.MKBundle, opts, plan, out)
		return 0, nil, nil
	}

	if strings.TrimSpace(opts.ScrapeOutputDir) != "" {
		if _, err := ResolveScraperBinary(opts.ScraperBin); err != nil {
			return 1, nil, err
		}
	}
	if plan.AutoScrapePlannedSec != nil && out != nil {
		fmt.Fprintf(
			out,
			"==> Prometheus scrape interval: %s (auto-selected: the MultiKueue replay is planned to last %.0fs, which is at most %.0fs; pass --scrape-interval to override)\n",
			plan.ScrapeInterval, *plan.AutoScrapePlannedSec, ShortRunMaxPlannedSec,
		)
	}

	mkBundle := plan.MKBundle
	workerOverrides := make(map[string]func(*chamber.ChamberOptions), len(mkBundle.WorkerOrder))
	for _, w := range mkBundle.WorkerOrder {
		wCfg := plan.ControllerConfigs[w]
		workerOverrides[w] = func(co *chamber.ChamberOptions) {
			wCfg.ApplyToChamberOptions(co)
		}
	}
	mgrCfg := plan.ControllerConfigs[ManagementClusterKey]
	federation, err := chamber.CreateMultiKueueFederation(mkBundle.Topology, chamber.CreateMultiKueueFederationOptions{
		ScrapeInterval:      plan.ScrapeInterval,
		RegistryMemoryLimit: opts.RegistryMemoryLimit,
		ResourceProfile:     opts.ResourceProfile,
		KueueImage:          opts.KueueImage,
		KueueBuildDir:       opts.KueueBuildDir,
		RootDir:             opts.RootDir,
		ManagerOverrides: func(co *chamber.ChamberOptions) {
			mgrCfg.ApplyToChamberOptions(co)
		},
		WorkerOverrides: workerOverrides,
	})
	if err != nil {
		return 1, nil, err
	}
	defer federation.Close()

	shouldCleanup := !opts.NoCleanup
	if !opts.SkipChamberDeploy {
		workerInitNodes := make(map[string][]map[string]any, len(mkBundle.WorkerOrder))
		for _, w := range mkBundle.WorkerOrder {
			workerInitNodes[w] = mkBundle.Workers[w].Bundle.Nodes
		}
		if errs, depErr := chamber.DeployMultiKueueFederation(ctx, federation, chamber.DeployFederationOptions{
			WorkerInitialNodes: workerInitNodes,
		}); depErr != nil || len(errs) > 0 {
			if shouldCleanup {
				_ = federation.CleanupChambers(context.Background(), true, 0)
			}
			if len(errs) > 0 {
				return 1, nil, fmt.Errorf("failed deploying MultiKueue federation:\n  - %s", strings.Join(errs, "\n  - "))
			}
			return 1, nil, fmt.Errorf("failed deploying MultiKueue federation: %w", depErr)
		}
	}
	defer func() {
		if shouldCleanup {
			_ = federation.CleanupChambers(context.Background(), false, 0)
		}
	}()

	cachedSnapshots := make(map[string]map[string]any)
	offlineWorkers := make(map[string]bool)
	unreachableWorkers := make(map[string]bool)
	workerOutageEpochs := make(map[string]float64)
	workerOutageIntervals := make(map[string][]metrics.OutageInterval)

	defer func() {
		if opts.NoCleanup && len(offlineWorkers) > 0 {
			restoreSimulatedOutageWorkers(context.Background(), federation, offlineWorkers, out, errOut)
		}
	}()

	if opts.SkipChamberDeploy && (strings.TrimSpace(opts.KueueBuildDir) != "" || strings.TrimSpace(opts.KueueImage) != "") {
		if err := hotSwapReusedChambersKueueImage(ctx, opts, federation, out); err != nil {
			return 1, nil, err
		}
	}

	var t0State *FederationT0State
	var scrapers []*ScraperProcessHandle
	replayStarted := false
	var replayResult ReplayResult
	var nodeTimelines map[string][]map[string]any
	var endSnapshots map[string]map[string]any

	runErr := func() error {
		defer func() {
			if t0State != nil {
				if rErr := RestorePodCompleteStages(context.Background(), federation, t0State); rErr != nil && errOut != nil {
					fmt.Fprintf(errOut, "WARNING: could not release t0 holds / restore stages: %v\n", rErr)
				}
			}
			if len(scrapers) > 0 {
				settle := time.Duration(0)
				if replayStarted {
					settle = 1500 * time.Millisecond
				}
				StopClusterScrapers(scrapers, settle, 15*time.Second)
				if out != nil {
					fmt.Fprintf(out, "==> Stopped and flushed %d cluster-scraper instance(s).\n", len(scrapers))
				}
			}
		}()

		var err error
		t0State, err = SetupAndActivateFederation(ctx, federation, mkBundle, 90*time.Second, opts.SkipChamberDeploy, out, errOut)
		if err != nil {
			return err
		}
		scrapers, err = startMultiKueueScrapers(ctx, opts, federation, mkBundle, out)
		if err != nil {
			return err
		}
		if err := ReleaseT0PodCompletionHold(ctx, federation, t0State); err != nil {
			return err
		}
		replayStarted = true
		replayResult, nodeTimelines, err = RunMultiKueueScenarioReplay(ctx, federation, mkBundle, MultiKueueReplayOptions{
			MaxRunSeconds:             plan.MaxRunSeconds,
			StatusIntervalSec:         plan.StatusIntervalSec,
			WaitForCompletion:         opts.WaitForCompletion,
			FiniteInitialWorkloadKeys: t0State.FiniteWorkloadKeys,
			CachedSnapshots:           cachedSnapshots,
			OfflineWorkers:            offlineWorkers,
			T0State:                   t0State,
			WorkerOutageEpochs:        workerOutageEpochs,
			WorkerOutageIntervals:     workerOutageIntervals,
			UnreachableWorkers:        unreachableWorkers,
			Speedup:                   opts.Speedup,
			Out:                       out,
			ErrOut:                    errOut,
		})
		if err != nil {
			return err
		}
		if opts.MetricsReport && !replayResult.Interrupted() {
			endSnapshots = chamber.CaptureFederationEndSnapshots(
				ctx, federation, replayResult.EndEpoch,
				sortedMapKeys(offlineWorkers), sortedMapKeys(unreachableWorkers),
				15*time.Second,
			)
			for key, snap := range endSnapshots {
				if snap != nil && len(nodeTimelines[key]) > 0 {
					snap["nodeCapacityTimeline"] = nodeTimelines[key]
				}
			}
		}
		return nil
	}()
	if runErr != nil {
		return 1, nil, runErr
	}

	if len(scrapers) > 0 && !replayResult.Interrupted() {
		if err := CheckScraperExitCodes(scrapers); err != nil {
			return 1, nil, err
		}
	}

	if opts.MetricsReport && !replayResult.Interrupted() {
		t0WLs, _ := countT0WorkloadsAndPods(mkBundle, t0State)
		if err := reportMultiKueueMetrics(ctx, opts, federation, mkBundle, replayResult, cachedSnapshots, endSnapshots, offlineWorkers, unreachableWorkers, workerOutageEpochs, workerOutageIntervals, t0WLs, out, errOut); err != nil {
			return 1, nil, err
		}
	}

	if opts.NoCleanup && out != nil {
		addrOpts, _ := resolveMultiKueueChamberAddressOpts(opts)
		topo := federation.Topology
		nsList := []string{topo.ManagerNamespace}
		for _, w := range topo.Workers {
			nsList = append(nsList, w.ChamberNamespace)
		}
		fmt.Fprintf(out, "\nMultiKueue chambers left running (--no-cleanup): %s\n", strings.Join(nsList, ", "))
		fmt.Fprintln(out, "  Note: background port-forwards stopped on exit; restart port-forwarding before running kubectl.")
		fmt.Fprintf(out, "  export KUBECONFIG=%s  # management cluster\n", federation.Manager.KubeconfigPath)
		fmt.Fprintf(out, "  make port-forward NAMESPACE=%s LOCAL_APISERVER_PORT=%d\n", topo.ManagerNamespace, topo.ManagerAPIServerPort)
		fmt.Fprintf(out, "  make port-forward-prometheus NAMESPACE=%s LOCAL_PROMETHEUS_PORT=%d\n", topo.ManagerNamespace, topo.ManagerPrometheusPort)
		for _, ow := range federation.OrderedWorkers() {
			ws := ow.Spec
			fmt.Fprintf(
				out,
				"  Worker '%s': KUBECONFIG=%s | make port-forward NAMESPACE=%s LOCAL_APISERVER_PORT=%d | make port-forward-prometheus NAMESPACE=%s LOCAL_PROMETHEUS_PORT=%d\n",
				ws.ClusterName, ow.Manager.KubeconfigPath, ws.ChamberNamespace, ws.APIServerPort, ws.ChamberNamespace, ws.PrometheusPort,
			)
		}
		fmt.Fprintf(
			out,
			"To tear down every chamber    : kueue-optimizer testrunner --cleanup %s --namespace-prefix %s --base-port %d\n",
			opts.ScenarioDir, addrOpts.NamespacePrefix, addrOpts.BasePort,
		)
	}
	return replayResult.ExitCode(), nil, nil
}
