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
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/metrics"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// PrintMultiKueueDryRun prints the MultiKueue federation plan without touching the host cluster.
func PrintMultiKueueDryRun(mkBundle *MultiKueueScenarioBundle, opts TestrunnerOptions, plan *multiKueueRunPlan, out io.Writer) {
	topo := mkBundle.Topology
	mgrB := mkBundle.Management
	rule := strings.Repeat("=", 80)
	durLabel := "until complete"
	if plan.MaxRunSeconds != nil {
		durLabel = fmt.Sprintf("%gs", *plan.MaxRunSeconds)
	}
	scrapeNote := ""
	if plan.AutoScrapePlannedSec != nil {
		scrapeNote = fmt.Sprintf(" (auto-selected: planned %.0fs <= %.0fs)", *plan.AutoScrapePlannedSec, ShortRunMaxPlannedSec)
	}
	totalDels, totalInfra := 0, 0
	for _, nb := range mkBundle.ClusterBundles() {
		totalDels += len(nb.Bundle.ScheduledWorkflowDeletions)
		totalInfra += len(nb.Bundle.ScheduledInfraEvents)
	}
	fmt.Fprintln(out, rule)
	fmt.Fprintln(out, "  KUEUE-OPTIMIZER MULTIKUEUE TESTRUNNER — DRY RUN")
	fmt.Fprintln(out, rule)
	fmt.Fprintf(out, "  Scenario Directory      : %s\n", mkBundle.ScenarioDir)
	fmt.Fprintf(out, "  Manager Chamber         : %s (port %d)\n", topo.ManagerNamespace, topo.ManagerAPIServerPort)
	fmt.Fprintf(out, "  Worker Chambers (%d)   :\n", topo.WorkerCount())
	for _, ws := range topo.Workers {
		wb := mkBundle.Workers[ws.ClusterName]
		fmt.Fprintf(
			out,
			"    - %s (%s, port %d, nodes=%d, local_t0=%d, sched=%d, del=%d, infra_events=%d)\n",
			ws.ClusterName, ws.ChamberNamespace, ws.APIServerPort,
			len(wb.Bundle.Nodes), len(wb.LocalInitialWorkloads),
			len(wb.Bundle.ScheduledWorkflows), len(wb.Bundle.ScheduledWorkflowDeletions), len(wb.Bundle.ScheduledInfraEvents),
		)
	}
	fmt.Fprintf(out, "  Queueing Strategy       : %s\n", topo.QueueingStrategy)
	fmt.Fprintf(out, "  Speedup / Duration      : %gx / %s\n", opts.Speedup, durLabel)
	fmt.Fprintf(out, "  Prometheus Scrape       : %s%s\n", plan.ScrapeInterval, scrapeNote)
	fmt.Fprintf(out, "  t0 MultiKueue Links     : %d (worker-local t0: %d)\n", len(mkBundle.InitialLinks), mkBundle.TotalInitialWorkerLocalWorkloads())
	fmt.Fprintf(out, "  Scheduled Events        : workflows=%d (mgr=%d), deletions=%d, infra_events=%d\n", mkBundle.TotalScheduledWorkflows(), len(mgrB.ScheduledWorkflows), totalDels, totalInfra)
	if updCnt := mkBundle.TotalScheduledWorkflowUpdates(); updCnt > 0 {
		fmt.Fprintf(out, "  Warnings                : %d scheduled workflow Update event(s) are not replayed in MultiKueue mode\n", updCnt)
	}
	if mkCfg := plan.ControllerConfigs[ManagementClusterKey].MultiKueueConfig; mkCfg != nil {
		fmt.Fprintf(out, "  Manager MultiKueue Cfg  : %s\n", mkCfg.SummaryString())
	}
	fmt.Fprintln(out, rule)

	limit := opts.DryRunLimit
	dumpRuntimeObjectsYAML := func(docs []runtime.Object) (int, string, error) {
		sample := docs
		if limit > 0 && len(sample) > limit {
			sample = sample[:limit]
		}
		uDocs := make([]*unstructured.Unstructured, 0, len(sample))
		for _, d := range sample {
			if schema.IsNilRuntimeObject(d) {
				continue
			}
			if u, err := schema.ObjectToUnstructuredForSSA(d, false); err == nil && u != nil {
				uDocs = append(uDocs, u)
			}
		}
		yamlStr, err := chamber.DumpYAMLDocs(uDocs)
		return len(sample), yamlStr, err
	}
	sampleMgrCnt, mgrYAML, mgrYAMLErr := dumpRuntimeObjectsYAML(mgrB.PrereqAndQueueDocs)
	fmt.Fprintf(out, "# === Management prerequisite & queue objects (showing %d of %d) ===\n", sampleMgrCnt, len(mgrB.PrereqAndQueueDocs))
	if mgrYAMLErr == nil {
		fmt.Fprint(out, mgrYAML)
	}
	if len(mgrB.ScheduledWorkflows) > 0 {
		n := len(mgrB.ScheduledWorkflows)
		if limit > 0 && n > limit {
			n = limit
		}
		wfDocs := make([]*unstructured.Unstructured, n)
		for i := 0; i < n; i++ {
			wfDocs[i] = mgrB.ScheduledWorkflows[i].Manifest
		}
		fmt.Fprintf(out, "---\n# === Management scheduled workflows (showing %d of %d) ===\n", n, len(mgrB.ScheduledWorkflows))
		if yamlStr, err := chamber.DumpYAMLDocs(wfDocs); err == nil {
			fmt.Fprint(out, yamlStr)
		}
	}
	for _, ws := range topo.Workers {
		wb := mkBundle.Workers[ws.ClusterName]
		sampleWCnt, wYAML, wYAMLErr := dumpRuntimeObjectsYAML(wb.Bundle.PrereqAndQueueDocs)
		fmt.Fprintf(out, "---\n# === Worker '%s' prerequisite & queue objects (showing %d of %d; %d KWOK Node(s)) ===\n", ws.ClusterName, sampleWCnt, len(wb.Bundle.PrereqAndQueueDocs), len(wb.Bundle.Nodes))
		if wYAMLErr == nil {
			fmt.Fprint(out, wYAML)
		}
	}
}

// CleanupMultiKueueChambers tears down the management chamber and all worker chambers for a MultiKueue scenario.
func CleanupMultiKueueChambers(ctx context.Context, opts TestrunnerOptions, out io.Writer) error {
	out = schema.NewSyncWriter(out)
	addrOpts, err := resolveMultiKueueChamberAddressOpts(opts)
	if err != nil {
		return err
	}
	addresses, err := PlanMultiKueueChambers(opts.ScenarioDir, addrOpts)
	if err != nil {
		return err
	}
	namespaces := make([]string, len(addresses))
	for i, a := range addresses {
		namespaces[i] = a.ChamberNamespace
	}
	if opts.DryRun {
		if out != nil {
			fmt.Fprintf(out, "[dry-run] Would tear down MultiKueue chambers prefixed '%s-*': %s.\n", addrOpts.NamespacePrefix, strings.Join(namespaces, ", "))
		}
		return nil
	}
	managers := make([]*chamber.ChamberManager, 0, len(addresses))
	for _, a := range addresses {
		promP := a.PrometheusPort
		regP := a.RegistryPort
		m, err := chamber.NewChamberManager(chamber.ChamberOptions{
			ChamberNamespace:   a.ChamberNamespace,
			APIServerPort:      a.APIServerPort,
			PrometheusPort:     &promP,
			RegistryPort:       &regP,
			DeployDir:          opts.DeployDir,
			RootDir:            opts.RootDir,
			HostKubeconfigPath: opts.HostKubeconfigPath,
		})
		if err != nil {
			for _, prev := range managers {
				prev.Close()
			}
			return err
		}
		managers = append(managers, m)
	}
	defer func() {
		for _, m := range managers {
			m.Close()
		}
	}()
	if errs := chamber.CleanupChamberTargets(ctx, managers, 0); len(errs) > 0 {
		return fmt.Errorf("failed cleaning up MultiKueue chambers:\n  - %s", strings.Join(errs, "\n  - "))
	}
	return nil
}

func startMultiKueueScrapers(ctx context.Context, opts TestrunnerOptions, federation *chamber.MultiKueueFederation, mkBundle *MultiKueueScenarioBundle, out io.Writer) ([]*ScraperProcessHandle, error) {
	scrapeRootRaw := strings.TrimSpace(opts.ScrapeOutputDir)
	if scrapeRootRaw == "" {
		return nil, nil
	}
	scrapeRoot, err := filepath.Abs(scrapeRootRaw)
	if err != nil {
		return nil, err
	}
	scraperBin, err := ResolveScraperBinary(opts.ScraperBin)
	if err != nil {
		return nil, err
	}
	var env map[string]string
	if opts.ScrapeHashNames || opts.ScrapeFullAnonymization || opts.ScrapeStrictAnonymization {
		env, err = SharedHashSaltEnv(nil, false)
		if err != nil {
			return nil, err
		}
	}

	clusterItems := mkBundle.ClusterBundles()
	var scrapers []*ScraperProcessHandle
	cleanupOnErr := func() {
		stopCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		StopClusterScrapers(stopCtx, scrapers, 0, 15*time.Second)
	}
	for _, nb := range clusterItems {
		cMgr := federation.Workers[nb.ClusterKey]
		if nb.ClusterKey == ManagementClusterKey {
			cMgr = federation.Manager
		}
		dictForCluster := ""
		if strings.TrimSpace(opts.ScrapeDictionaryFile) != "" {
			derived, dErr := MultiKueueClusterDictionaryPath(opts.ScrapeDictionaryFile, nb.ClusterKey)
			if dErr != nil {
				cleanupOnErr()
				return nil, dErr
			}
			dictForCluster, dErr = ResolveAndValidateDictionaryPath(derived, scrapeRoot)
			if dErr != nil {
				cleanupOnErr()
				return nil, dErr
			}
		}
		leakForCluster := ""
		if strings.TrimSpace(opts.ScrapeLeakReportFile) != "" {
			derivedLeak, lErr := MultiKueueClusterLeakReportPath(opts.ScrapeLeakReportFile, nb.ClusterKey)
			if lErr != nil {
				cleanupOnErr()
				return nil, lErr
			}
			leakForCluster = derivedLeak
		}
		startOpts := buildStartScraperOptions(opts, scraperBin, cMgr.KubeconfigPath, filepath.Join(scrapeRoot, nb.ClusterKey), dictForCluster, nb.ClusterKey, env)
		startOpts.LeakReportFile = leakForCluster
		handle, sErr := StartClusterScraper(startOpts)
		if sErr != nil {
			cleanupOnErr()
			return nil, sErr
		}
		scrapers = append(scrapers, handle)
	}

	type scraperWaitItem struct {
		handle *ScraperProcessHandle
		bundle *ScenarioBundle
	}
	waitItems := make([]scraperWaitItem, len(scrapers))
	for i := range scrapers {
		waitItems[i] = scraperWaitItem{handle: scrapers[i], bundle: clusterItems[i].Bundle}
	}
	if err := schema.RunBounded(ctx, waitItems, len(waitItems), func(c context.Context, it scraperWaitItem) error {
		return WaitForScraperT0Barrier(c, it.handle, len(it.bundle.Nodes), countClusterQueueDocs(it.bundle), len(it.bundle.MultiKueueClusters), 45*time.Second)
	}); err != nil {
		cleanupOnErr()
		return nil, err
	}
	if out != nil {
		fmt.Fprintf(out, "==> Started %d cluster-scraper instance(s) under %s at t0.\n", len(scrapers), scrapeRoot)
	}
	return scrapers, nil
}

func hotSwapReusedChambersKueueImage(ctx context.Context, opts TestrunnerOptions, federation *chamber.MultiKueueFederation, out io.Writer) error {
	managers := federation.AllManagers()
	buildDir := strings.TrimSpace(opts.KueueBuildDir)
	kueueImg := strings.TrimSpace(opts.KueueImage)
	if buildDir == "" && kueueImg == "" {
		return nil
	}
	var builtTags []string
	imageToPush := kueueImg
	targetTag := ""
	if buildDir != "" {
		localTag := fmt.Sprintf("kueue-optimizer-multikueue-local:%s", federation.Topology.ManagerNamespace)
		if _, err := chamber.BuildSharedKueueLocalImage(ctx, buildDir, localTag, fmt.Sprintf("for %d reused chamber(s)", len(managers))); err != nil {
			return err
		}
		imageToPush = localTag
		targetTag = "adhoc"
		builtTags = append(builtTags, localTag)
	}
	defer func() {
		if len(builtTags) == 0 {
			return
		}
		rmCtx, rmCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer rmCancel()
		chamber.RemoveLocalDockerTags(rmCtx, builtTags)
	}()

	// Restore any worker apiserver scaled to 0 by a prior --no-cleanup run before Kueue rollout.
	workerMgrs := federation.OrderedWorkers()
	if err := schema.RunBounded(ctx, workerMgrs, len(workerMgrs), func(c context.Context, w chamber.OrderedWorkerHandle) error {
		return EnsureWorkerAPIServerRunningIfScaledDown(c, w.Manager, out)
	}); err != nil {
		return err
	}

	return schema.RunBounded(ctx, managers, max(1, len(managers)), func(c context.Context, m *chamber.ChamberManager) error {
		_, err := m.UpdateKueueImage(c, imageToPush, targetTag, 180*time.Second, true)
		return err
	})
}

func lookupManagerSnapshot(preCollected map[string]*k8sclient.ClusterSnapshot) *k8sclient.ClusterSnapshot {
	if snap := preCollected[schema.ManagerSnapshotKey]; snap != nil {
		return snap
	}
	return preCollected[ManagementClusterKey]
}

func reportMultiKueueMetrics(
	ctx context.Context,
	opts TestrunnerOptions,
	federation *chamber.MultiKueueFederation,
	mkBundle *MultiKueueScenarioBundle,
	replayResult ReplayResult,
	cachedSnapshots, endSnapshots map[string]*k8sclient.ClusterSnapshot,
	offlineWorkers, unreachableWorkers map[string]bool,
	workerOutageEpochs map[string]float64,
	workerOutageIntervals map[string][]metrics.OutageInterval,
	t0WorkloadCount int,
	placementWarnings []string,
	strippedGates []string,
	out, errOut io.Writer,
) error {
	out, errOut = schema.NewSyncWriterPair(out, errOut)
	allOffline := make(map[string]bool)
	for w := range offlineWorkers {
		allOffline[w] = true
	}
	for w := range unreachableWorkers {
		allOffline[w] = true
	}
	preCollected := make(map[string]*k8sclient.ClusterSnapshot)
	for k, v := range cachedSnapshots {
		if v != nil {
			preCollected[k] = v
		}
	}
	for k, v := range endSnapshots {
		if v != nil {
			preCollected[k] = v
		}
	}

	// Wait concurrently for final Prometheus scrapes on reachable chambers.
	allMgrs := federation.AllManagers()
	var scrapeEndMu sync.Mutex
	queryEnd := replayResult.EndEpoch
	if err := runParallel(ctx, len(allMgrs), len(allMgrs), func(c context.Context, i int) {
		m := allMgrs[i]
		if _, err := m.EnsurePrometheusConnection(c, 30*time.Second); err == nil {
			if ts, err := m.WaitForPrometheusScrape(c, replayResult.EndEpoch); err == nil && float64(ts) > 0 {
				scrapeEndMu.Lock()
				if float64(ts) > queryEnd {
					queryEnd = float64(ts)
				}
				scrapeEndMu.Unlock()
			}
		}
	}); err != nil {
		return err
	}

	workerTargets := make([]metrics.WorkerTarget, 0, len(mkBundle.WorkerOrder))
	for _, ow := range federation.OrderedWorkers() {
		wName := ow.Spec.ClusterName
		wt := metrics.WorkerTarget{
			ClusterName:      wName,
			ChamberNamespace: ow.Spec.ChamberNamespace,
			KubeconfigPath:   ow.Manager.KubeconfigPath,
			PrometheusURL:    ow.Manager.EffectivePrometheusURL(),
			Snapshot:         preCollected[wName],
		}
		workerTargets = append(workerTargets, wt)
	}
	mgrTarget := &metrics.WorkerTarget{
		ClusterName:      ManagementClusterKey,
		ChamberNamespace: federation.Manager.ChamberNamespace,
		KubeconfigPath:   federation.Manager.KubeconfigPath,
		PrometheusURL:    federation.Manager.EffectivePrometheusURL(),
		Snapshot:         lookupManagerSnapshot(preCollected),
	}

	hostClient, _ := federation.Manager.EnsureHostClient()
	reportOpts := metrics.DefaultMultiKueueReportOptions()
	reportOpts.ManagerNamespace = federation.Manager.ChamberNamespace
	reportOpts.WorkloadNamespace = mkBundle.Management.PrimaryWorkloadNamespace
	reportOpts.QueueingStrategy = mkBundle.Topology.QueueingStrategy
	reportOpts.JobSetCount = replayResult.SubmittedCount + t0WorkloadCount
	reportOpts.TotalPods = replayResult.TotalPods
	reportOpts.JSONOutPath = strings.TrimSpace(opts.MetricsJSONOut)
	reportOpts.PlacementWarnings = placementWarnings
	reportOpts.StrippedFeatureGates = strippedGates

	_, err := metrics.RunMultiKueueReport(ctx, metrics.MultiKueueCollectOptions{
		WorkerTargets:         workerTargets,
		ManagerTarget:         mgrTarget,
		StartEpoch:            replayResult.StartEpoch,
		EndEpoch:              replayResult.EndEpoch,
		QueryEndEpoch:         &queryEnd,
		Step:                  1.0,
		PreCollectedSnapshots: preCollected,
		OfflineWorkers:        allOffline,
		WorkerOutageEpochs:    workerOutageEpochs,
		WorkerOutageIntervals: workerOutageIntervals,
		RootDir:               opts.RootDir,
		HostClient:            hostClient,
		LogOut:                out,
		ErrOut:                errOut,
	}, reportOpts, out)
	return err
}
