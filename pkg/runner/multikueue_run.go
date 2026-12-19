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
	"path/filepath"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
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

func planMultiKueueRun(opts TestrunnerOptions, errOut io.Writer) (*multiKueueRunPlan, error) {
	common, err := parseCommonRunFlags(opts)
	if err != nil {
		return nil, err
	}
	addrOpts, err := resolveMultiKueueChamberAddressOpts(opts)
	if err != nil {
		return nil, err
	}

	mkBundle, err := LoadMultiKueueScenarioBundle(opts.ScenarioDir, LoadMultiKueueOptions{
		NamespacePrefix:                 addrOpts.NamespacePrefix,
		BasePort:                        addrOpts.BasePort,
		BasePrometheusPort:              addrOpts.BasePrometheusPort,
		BaseRegistryPort:                addrOpts.BaseRegistryPort,
		Speedup:                         opts.Speedup,
		MinPodDurationSec:               common.MinPodDurationSec,
		InfinitePodDurationSec:          common.InfinitePodDurationSec,
		DefaultExecSec:                  common.DefaultExecSec,
		InitialWindowSec:                &common.InitialWindowSec,
		SkipInitialOffset:               opts.SkipInitialOffset,
		PauseImageOverride:              opts.PauseImage,
		OverrideWorkloadNamespace:       strings.TrimSpace(opts.WorkloadNamespace),
		OverrideQueueingStrategy:        common.OverrideQueueingStrategy,
		OverrideCQFairSharingPreemption: opts.CQFairSharingPreemption,
		InfraPodsNamespace:              common.InfraPodsNamespace,
		InterruptedDurationMultiplier:   opts.InterruptedDurationMultiplier,
		InterruptedDurationOverride:     common.InterruptedDurationOverride,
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

	scrapeInterval, autoScrapePlanned := resolveAutoScrapeInterval(opts, func() float64 {
		var allBundles []*ScenarioBundle
		for _, nb := range mkBundle.ClusterBundles() {
			allBundles = append(allBundles, nb.Bundle)
		}
		return PlannedMultiKueueReplaySeconds(allBundles, opts.Speedup, common.MaxRunSeconds)
	})

	ctrlConfigs := make(map[string]*ResolvedChamberControllerConfig, 1+len(mkBundle.WorkerOrder))
	for _, nb := range mkBundle.ClusterBundles() {
		cfg, err := ResolveChamberControllerConfig(opts, nb.Bundle.KueueConfiguration, common.MaxRunSeconds, nb.ClusterKey == ManagementClusterKey)
		if err != nil {
			return nil, err
		}
		ctrlConfigs[nb.ClusterKey] = cfg
	}

	return &multiKueueRunPlan{
		MKBundle:             mkBundle,
		MaxRunSeconds:        common.MaxRunSeconds,
		StatusIntervalSec:    common.StatusIntervalSec,
		ControllerConfigs:    ctrlConfigs,
		AutoScrapePlannedSec: autoScrapePlanned,
		ScrapeInterval:       scrapeInterval,
	}, nil
}

func attachNodeTimelinesToEndSnapshots(endSnapshots map[string]*k8sclient.ClusterSnapshot, nodeTimelines map[string][]k8sclient.NodeCapacityPoint) {
	for key, snap := range endSnapshots {
		tlKey := key
		if key == schema.ManagerSnapshotKey {
			tlKey = ManagementClusterKey
		}
		if snap != nil && len(nodeTimelines[tlKey]) > 0 {
			snap.NodeCapacityTimeline = nodeTimelines[tlKey]
		}
	}
}

// RunMultiKueueTestrunner executes the full MultiKueue runner lifecycle (cleanup, dry-run, or live run).
// Returns (exitCode, usageError, runtimeError).
func RunMultiKueueTestrunner(ctx context.Context, opts TestrunnerOptions, out, errOut io.Writer) (int, error, error) {
	return executeMultiKueueRun(ctx, opts, nil, out, errOut)
}

func executeMultiKueueRun(ctx context.Context, opts TestrunnerOptions, workerCfg *InClusterWorkerConfig, out, errOut io.Writer) (int, error, error) {
	out, errOut = schema.NewSyncWriterPair(out, errOut)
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
	if workerCfg != nil {
		if strings.TrimSpace(workerCfg.ResolvedScrapeInterval) != "" {
			plan.ScrapeInterval = workerCfg.ResolvedScrapeInterval
		}
		plan.AutoScrapePlannedSec = workerCfg.AutoScrapePlannedSec
		if strings.TrimSpace(opts.DisplayScenarioDir) != "" {
			plan.MKBundle.ScenarioDir = strings.TrimSpace(opts.DisplayScenarioDir)
		}
	}

	delegateInCluster := workerCfg == nil && opts.effectiveExecutionMode() == ExecutionModeInCluster

	if !delegateInCluster {
		if skippedUpds := plan.MKBundle.TotalScheduledWorkflowUpdates(); skippedUpds > 0 && errOut != nil {
			fmt.Fprintf(errOut, "WARNING: %d scheduled workflow Update event(s) (Deployment scale, upgrade, pause) are not replayed in MultiKueue mode.\n", skippedUpds)
		}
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
	if !delegateInCluster && out != nil {
		announceAutoScrape(out, plan.ScrapeInterval, plan.AutoScrapePlannedSec, true)
	}

	mkBundle := plan.MKBundle
	workerOverrides := make(map[string]func(*chamber.ChamberOptions), len(mkBundle.WorkerOrder))
	for _, w := range mkBundle.WorkerOrder {
		wName := w
		wCfg := plan.ControllerConfigs[wName]
		workerOverrides[wName] = func(co *chamber.ChamberOptions) {
			wCfg.ApplyToChamberOptions(co)
			if workerCfg != nil {
				co.InCluster = true
				co.InClusterPKIDir = workerCfg.WorkerPKIDirs[wName]
				co.KubeconfigOut = workerCfg.WorkerExternalKubeconfig[wName]
			}
		}
	}
	mgrCfg := plan.ControllerConfigs[ManagementClusterKey]
	federation, err := chamber.CreateMultiKueueFederation(mkBundle.Topology, chamber.CreateMultiKueueFederationOptions{
		ScrapeInterval:           plan.ScrapeInterval,
		RegistryMemoryLimit:      opts.RegistryMemoryLimit,
		ResourceProfile:          opts.ResourceProfile,
		APIServerResourceProfile: opts.APIServerResourceProfile,
		EtcdResourceProfile:      opts.EtcdResourceProfile,
		KueueResourceProfile:     opts.KueueResourceProfile,
		StrictFeatureGates:       opts.StrictFeatureGates,
		EnablePprof:              strings.TrimSpace(opts.PprofDir) != "",
		KueueImage:               opts.KueueImage,
		KueueBuildDir:            opts.KueueBuildDir,
		DeployDir:                opts.DeployDir,
		RootDir:                  opts.RootDir,
		HostKubeconfigPath:       opts.HostKubeconfigPath,
		ManagerOverrides: func(co *chamber.ChamberOptions) {
			mgrCfg.ApplyToChamberOptions(co)
			if workerCfg != nil {
				co.InCluster = true
				co.InClusterPKIDir = "/etc/kubernetes/pki"
				co.KubeconfigOut = chamber.ChamberKubeconfigPath
			}
		},
		WorkerOverrides: workerOverrides,
	})
	if err != nil {
		return 1, nil, err
	}
	defer federation.Close()

	shouldCleanup := workerCfg == nil && !opts.NoCleanup
	cleanupTimeout := 2*time.Minute + 30*time.Second*time.Duration(len(mkBundle.WorkerOrder))
	cleanupFederationBounded := func(onlyCreated bool, reason string) {
		cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
		defer cancel()
		if cleanErrs := federation.CleanupChambers(cleanCtx, onlyCreated, 0); len(cleanErrs) > 0 && errOut != nil {
			fmt.Fprintf(errOut, "WARNING: MultiKueue chamber cleanup failed (%s):\n  - %s\n", reason, strings.Join(cleanErrs, "\n  - "))
		}
	}
	if workerCfg == nil && !opts.SkipChamberDeploy {
		workerInitNodes := make(map[string][]*corev1.Node, len(mkBundle.WorkerOrder))
		for _, w := range mkBundle.WorkerOrder {
			workerInitNodes[w] = mkBundle.Workers[w].Bundle.Nodes
		}
		deployRes, depErr := chamber.DeployMultiKueueFederation(ctx, federation, chamber.DeployFederationOptions{
			WorkerInitialNodes: workerInitNodes,
		})
		defer deployRes.Cleanup()
		if depErr != nil {
			if shouldCleanup {
				cleanupFederationBounded(true, "after deploy failure")
			}
			return 1, nil, fmt.Errorf("failed deploying MultiKueue federation: %w", depErr)
		}
	}
	defer func() {
		if shouldCleanup {
			cleanupFederationBounded(false, "at exit")
		}
	}()

	var outageReport *MultiKueueOutageReport

	defer func() {
		if opts.NoCleanup && outageReport != nil && len(outageReport.OfflineWorkers) > 0 {
			restCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 60*time.Second)
			defer cancel()
			restoreSimulatedOutageWorkers(restCtx, federation, outageReport.OfflineWorkers, out, errOut)
		}
	}()

	if workerCfg == nil && opts.SkipChamberDeploy && (strings.TrimSpace(opts.KueueBuildDir) != "" || strings.TrimSpace(opts.KueueImage) != "") {
		if err := hotSwapReusedChambersKueueImage(ctx, opts, federation, out); err != nil {
			return 1, nil, err
		}
	}

	placementWarnings := append([]string(nil), opts.PlacementWarnings...)
	strippedGates := append([]string(nil), opts.StrippedFeatureGates...)
	if workerCfg == nil {
		for _, m := range federation.AllManagers() {
			if sg := m.StrippedFeatureGates(); len(sg) > 0 {
				prefixed := fmt.Sprintf("%s: %s", m.ChamberNamespace, strings.Join(sg, ", "))
				strippedGates = append(strippedGates, prefixed)
				fmt.Fprintf(errOut, "WARNING: Chamber '%s' stripped Kueue feature gate(s): %s\n", m.ChamberNamespace, strings.Join(sg, "; "))
			}
			if pRep, pErr := m.CheckPodPlacement(ctx); pErr == nil && pRep != nil && len(pRep.Warnings) > 0 {
				placementWarnings = append(placementWarnings, pRep.Warnings...)
				for _, w := range pRep.Warnings {
					fmt.Fprintf(errOut, "WARNING: %s\n", w)
				}
			}
		}
	}

	if delegateInCluster {
		hostOpts := opts
		hostOpts.PlacementWarnings = placementWarnings
		hostOpts.StrippedFeatureGates = strippedGates
		exitCode, runErr := runMultiKueueInClusterHost(ctx, hostOpts, plan, federation, out, errOut)
		if runErr != nil {
			return 1, nil, runErr
		}
		if opts.NoCleanup {
			kcCtx, kcCancel := context.WithTimeout(context.WithoutCancel(ctx), 20*time.Second)
			for _, m := range federation.AllManagers() {
				_, _ = m.WriteLocalKubeconfig(kcCtx, true, false)
			}
			kcCancel()
			printMultiKueueNoCleanupNote(out, opts, federation)
		}
		return exitCode, nil, nil
	}

	var t0State *FederationT0State
	var scrapers []*ScraperProcessHandle
	var pprofHandle *PprofCaptureHandle
	replayCompletedCleanly := false
	var replayResult ReplayResult
	var nodeTimelines map[string][]k8sclient.NodeCapacityPoint
	var endSnapshots map[string]*k8sclient.ClusterSnapshot

	runErr := func() error {
		defer func() {
			if pprofHandle != nil {
				pprofHandle.Finish(5 * time.Second)
			}
			if t0State != nil {
				relCtx, relCancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
				rErr := ReleaseT0PodCompletionHold(relCtx, federation, t0State)
				relCancel()
				if rErr != nil && errOut != nil {
					fmt.Fprintf(errOut, "WARNING: could not release t0 holds / restore stages: %v\n", rErr)
				}
			}
			if len(scrapers) > 0 {
				settle := time.Duration(0)
				if replayCompletedCleanly {
					settle = 1500 * time.Millisecond
				}
				stopCtx, stopCancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
				StopClusterScrapers(stopCtx, scrapers, settle, 15*time.Second)
				stopCancel()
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
		if pprofRootRaw := strings.TrimSpace(opts.PprofDir); pprofRootRaw != "" {
			pprofRoot, absErr := filepath.Abs(pprofRootRaw)
			if absErr != nil {
				return absErr
			}
			var allBundles []*ScenarioBundle
			for _, nb := range mkBundle.ClusterBundles() {
				allBundles = append(allBundles, nb.Bundle)
			}
			plannedWall := PlannedMultiKueueReplaySeconds(allBundles, opts.Speedup, plan.MaxRunSeconds)
			delay, cpuDur, pErr := ResolvePprofTiming(opts.PprofDuration, opts.PprofDelay, plannedWall, plan.MaxRunSeconds)
			if pErr != nil {
				return pErr
			}
			var targets []PprofCaptureTarget
			targets = append(targets, PprofCaptureTarget{
				ClusterName: ManagementClusterKey,
				Manager:     federation.Manager,
				OutDir:      filepath.Join(pprofRoot, ManagementClusterKey),
			})
			for _, ow := range federation.OrderedWorkers() {
				targets = append(targets, PprofCaptureTarget{
					ClusterName: ow.Spec.ClusterName,
					Manager:     ow.Manager,
					OutDir:      filepath.Join(pprofRoot, ow.Spec.ClusterName),
				})
			}
			pprofHandle = StartPprofCapture(ctx, targets, delay, cpuDur, out, errOut)
		}
		replayResult, nodeTimelines, err = RunMultiKueueScenarioReplay(ctx, federation, mkBundle, MultiKueueReplayOptions{
			MaxRunSeconds:             plan.MaxRunSeconds,
			StatusIntervalSec:         plan.StatusIntervalSec,
			WaitForCompletion:         opts.WaitForCompletion,
			FiniteInitialWorkloadKeys: t0State.FiniteWorkloadKeys,
			T0State:                   t0State,
			Speedup:                   opts.Speedup,
			EnableWatchCache:          true,
			Out:                       out,
			ErrOut:                    errOut,
		})
		// Record partial OutageReport even on replay error so --no-cleanup still restores offline workers.
		if replayResult.OutageReport != nil {
			outageReport = replayResult.OutageReport
		} else if outageReport == nil {
			outageReport = &MultiKueueOutageReport{}
		}
		if err != nil {
			return err
		}
		replayCompletedCleanly = !replayResult.Interrupted()
		if opts.MetricsReport && !replayResult.Interrupted() {
			endSnapshots = chamber.CaptureFederationEndSnapshots(
				ctx, federation, replayResult.EndEpoch,
				schema.SortedKeys(outageReport.OfflineWorkers), schema.SortedKeys(outageReport.UnreachableWorkers),
				15*time.Second,
			)
			attachNodeTimelinesToEndSnapshots(endSnapshots, nodeTimelines)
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
		if err := reportMultiKueueMetrics(
			ctx, opts, federation, mkBundle, replayResult,
			outageReport.CachedSnapshots, endSnapshots,
			outageReport.OfflineWorkers, outageReport.UnreachableWorkers,
			outageReport.WorkerOutageEpochs, outageReport.WorkerOutageIntervals,
			t0WLs, placementWarnings, strippedGates, out, errOut,
		); err != nil {
			return 1, nil, err
		}
	}

	if workerCfg == nil && opts.NoCleanup && out != nil {
		printMultiKueueNoCleanupNote(out, opts, federation)
	}
	return replayResult.ExitCode(), nil, nil
}

func printMultiKueueNoCleanupNote(out io.Writer, opts TestrunnerOptions, federation *chamber.MultiKueueFederation) {
	if out == nil {
		return
	}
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
