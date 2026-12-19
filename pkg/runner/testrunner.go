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
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/metrics"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// RunTestrunner is the single top-level Go entrypoint for single-cluster and MultiKueue testrunner runs.
// Returns process exit code: 0 on success, 1 on runtime/unhealthy error, 2 on flag/validation error, 128+sig on signal.
func RunTestrunner(ctx context.Context, opts TestrunnerOptions, stdout, stderr io.Writer) int {
	if stdout == nil {
		stdout = io.Discard
	}
	if stderr == nil {
		stderr = io.Discard
	}
	if ctx == nil {
		ctx = context.Background()
	}

	if opts.InClusterWorker {
		return runInClusterWorker(ctx, opts, stdout, stderr)
	}

	explicitTraceFiles := strings.TrimSpace(opts.InfraFile) != "" ||
		strings.TrimSpace(opts.WorkflowsFile) != "" ||
		strings.TrimSpace(opts.ExecutionTimeFile) != ""
	isMultiKueue := !explicitTraceFiles && IsMultiKueueScenarioDir(opts.ScenarioDir)

	if err := ValidateTestrunnerFlags(opts, isMultiKueue); err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 2
	}

	if opts.CleanupAfter {
		opts.NoCleanup = false
	} else if opts.SkipChamberDeploy {
		opts.NoCleanup = true
	} else if !opts.WaitForCompletion {
		opts.NoCleanup = true
	}

	if isMultiKueue {
		code, usageErr, runErr := RunMultiKueueTestrunner(ctx, opts, stdout, stderr)
		if usageErr != nil {
			fmt.Fprintf(stderr, "ERROR: %v\n", usageErr)
			return 2
		}
		if runErr != nil {
			fmt.Fprintf(stderr, "ERROR: %v\n", runErr)
			return 1
		}
		return code
	}

	if opts.Cleanup {
		if opts.DryRun {
			chamberNS := strings.TrimSpace(opts.Namespace)
			if chamberNS == "" {
				chamberNS = schema.DefaultChamberNamespace
			}
			fmt.Fprintf(stdout, "[dry-run] Would tear down chamber in host namespace '%s'.\n", chamberNS)
			return 0
		}
		wlNS := strings.TrimSpace(opts.WorkloadNamespace)
		if wlNS == "" {
			wlNS = "default"
		}
		mgr, err := chamber.NewChamberManager(chamber.ChamberOptions{
			ChamberNamespace:    opts.Namespace,
			WorkloadNamespace:   wlNS,
			APIServerPort:       opts.Port,
			PrometheusPort:      opts.PrometheusPort,
			RegistryPort:        opts.RegistryPort,
			RegistryMemoryLimit: opts.RegistryMemoryLimit,
			KueueImage:          opts.KueueImage,
			KueueBuildDir:       opts.KueueBuildDir,
			DeployDir:           opts.DeployDir,
			RootDir:             opts.RootDir,
			HostKubeconfigPath:  opts.HostKubeconfigPath,
		})
		if err != nil {
			fmt.Fprintf(stderr, "ERROR: %v\n", err)
			return 2
		}
		defer mgr.Close()
		if err := mgr.CleanupChamber(ctx); err != nil {
			fmt.Fprintf(stderr, "ERROR: %v\n", err)
			return 1
		}
		return 0
	}

	plan, err := planSingleChamberRun(opts)
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 2
	}

	if opts.CleanupWorkloads {
		if opts.DryRun {
			plan.Mgr.Close()
			fmt.Fprintf(
				stdout,
				"[dry-run] Would delete workloads and queues in chamber '%s' (namespaces: %s).\n",
				plan.Mgr.ChamberNamespace, strings.Join(plan.Bundle.WorkloadNamespaces, ", "),
			)
			return 0
		}
		defer plan.Mgr.Close()
		if err := CleanupScenarioWorkloads(ctx, plan.Mgr, plan.Bundle, stdout); err != nil {
			fmt.Fprintf(stderr, "ERROR: %v\n", err)
			return 1
		}
		return 0
	}

	if opts.DryRun {
		printSingleChamberDryRun(opts, plan, stdout)
		return 0
	}

	code, runErr := executeSingleChamberRun(ctx, opts, plan, nil, stdout, stderr)
	if runErr != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", runErr)
		return 1
	}
	return code
}

func resolveEffectiveKueueImage(ctx context.Context, mgr *chamber.ChamberManager, updatedImage string) string {
	if strings.TrimSpace(updatedImage) != "" {
		return updatedImage
	}
	if strings.TrimSpace(mgr.KueueBuildDir) != "" {
		if host, err := mgr.EnsureHostClient(); err == nil {
			for _, depName := range []string{"kueue-controller-manager", schema.SinglePodChamberDeploymentName} {
				if dep, err := host.GetDeployment(ctx, mgr.ChamberNamespace, depName); err == nil && dep != nil {
					for _, c := range dep.Spec.Template.Spec.Containers {
						if c.Name == "manager" && c.Image != "" {
							return c.Image
						}
					}
				}
			}
		}
	}
	return mgr.KueueImage
}

func executeSingleChamberRun(ctx context.Context, opts TestrunnerOptions, plan *singleChamberPlan, workerCfg *InClusterWorkerConfig, out, errOut io.Writer) (int, error) {
	bundle := plan.Bundle
	ctrlCfg := plan.ControllerCfg
	mgr := plan.Mgr
	defer mgr.Close()

	delegateInCluster := workerCfg == nil && opts.effectiveExecutionMode() == ExecutionModeInCluster

	var scraperBin string
	scrapeOutRaw := strings.TrimSpace(opts.ScrapeOutputDir)
	if scrapeOutRaw != "" {
		var err error
		scraperBin, err = ResolveScraperBinary(opts.ScraperBin)
		if err != nil {
			return 1, err
		}
	}

	if !delegateInCluster {
		fsVal := ctrlCfg.EnableFairSharing
		bannerFS := &fsVal
		if opts.SkipChamberDeploy {
			if liveFS, err := mgr.ReadLiveKueueFairSharing(ctx); err == nil {
				bannerFS = liveFS
			} else {
				bannerFS = nil
			}
		}
		PrintScenarioOutline(out, bundle, ScenarioOutlineOptions{
			Speedup:               opts.Speedup,
			EnableFairSharing:     bannerFS,
			ReusedChamber:         opts.SkipChamberDeploy,
			WaitForPodsReady:      ctrlCfg.WaitForPodsReady,
			FairSharingStrategies: ctrlCfg.FairSharingStrategies,
			AdmissionFairSharing:  ctrlCfg.AdmissionFairSharing,
			ConfigFromScenario:    bundle.KueueConfiguration != nil,
			Extensions:            mgr.Extensions,
		})
		announceAutoScrape(out, plan.ScrapeInterval, plan.AutoScrapePlannedSec, false)
	}

	hasDynamicNodeAdd := false
	for _, ie := range bundle.ScheduledInfraEvents {
		if ie.ObjectKind == "Node" && ie.EventType == "New" {
			hasDynamicNodeAdd = true
			break
		}
	}
	hasWorkloads := len(bundle.ScheduledWorkflows) > 0 || len(bundle.InitialWorkloads) > 0 ||
		len(bundle.InitialDeployments) > 0 || len(bundle.InitialPods) > 0
	useDefaultNodesFallback := len(bundle.Nodes) == 0 && !hasDynamicNodeAdd && hasWorkloads
	if useDefaultNodesFallback && !delegateInCluster {
		fmt.Fprintln(errOut, "WARNING: infra.json defines 0 KWOK Nodes and no post-t0 Node creation events; keeping default chamber KWOK Nodes so local workloads can schedule.")
	}

	shouldCleanupChamber := workerCfg == nil && !opts.NoCleanup
	cleanupChamberBounded := func(reason string) {
		cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Minute)
		defer cancel()
		if cErr := mgr.CleanupChamber(cleanCtx); cErr != nil && errOut != nil {
			fmt.Fprintf(errOut, "WARNING: chamber '%s' cleanup failed (%s): %v\n", mgr.ChamberNamespace, reason, cErr)
		}
	}
	if workerCfg == nil && !opts.SkipChamberDeploy {
		setInitialNodes := !useDefaultNodesFallback
		if err := mgr.DeployChamber(ctx, bundle.Nodes, setInitialNodes); err != nil {
			if shouldCleanupChamber && mgr.CreatedNamespaceInThisRun() {
				cleanupChamberBounded("after deploy failure")
			}
			return 1, err
		}
	}
	defer func() {
		if shouldCleanupChamber {
			cleanupChamberBounded("at exit")
		}
	}()

	if workerCfg == nil && opts.SkipChamberDeploy && !mgr.SinglePod {
		if host, hErr := mgr.EnsureHostClient(); hErr == nil {
			detectCtx, detectCancel := context.WithTimeout(ctx, 10*time.Second)
			if dep, gErr := host.GetDeployment(detectCtx, mgr.ChamberNamespace, schema.SinglePodChamberDeploymentName); gErr == nil && dep != nil {
				mgr.SinglePod = true
				opts.SinglePod = true
			}
			detectCancel()
		}
	}

	// Collect host-node placement warnings and stripped feature gates on the host (which has
	// cluster-wide pod visibility) and forward them into in-cluster workers & report headers.
	placementWarnings := append([]string(nil), opts.PlacementWarnings...)
	strippedGates := append([]string(nil), opts.StrippedFeatureGates...)
	if workerCfg == nil {
		if sg := mgr.StrippedFeatureGates(); len(sg) > 0 {
			strippedGates = append(strippedGates, sg...)
			fmt.Fprintf(errOut, "WARNING: Chamber '%s' stripped Kueue feature gate(s): %s\n", mgr.ChamberNamespace, strings.Join(sg, "; "))
		}
		if pRep, pErr := mgr.CheckPodPlacement(ctx); pErr == nil && pRep != nil && len(pRep.Warnings) > 0 {
			placementWarnings = append(placementWarnings, pRep.Warnings...)
			for _, w := range pRep.Warnings {
				fmt.Fprintf(errOut, "WARNING: %s\n", w)
			}
		}
	}

	updatedKueueImage := opts.EffectiveKueueImage
	if workerCfg == nil && opts.SkipChamberDeploy && (strings.TrimSpace(opts.KueueBuildDir) != "" || strings.TrimSpace(opts.KueueImage) != "") {
		if strings.TrimSpace(opts.KueueBuildDir) != "" {
			builtRef, builtDig, err := mgr.BuildAndPushKueueImage(ctx, opts.KueueBuildDir, "adhoc", "", nil, true)
			if err != nil {
				return 1, err
			}
			targetRef := builtRef
			if builtDig != "" {
				targetRef = builtRef + "@" + builtDig
			}
			img, err := mgr.UpdateKueueImage(ctx, targetRef, "", 180*time.Second, false)
			if err != nil {
				return 1, err
			}
			updatedKueueImage = img
		} else if strings.TrimSpace(opts.KueueImage) != "" {
			img, err := mgr.UpdateKueueImage(ctx, opts.KueueImage, "", 180*time.Second, true)
			if err != nil {
				return 1, err
			}
			updatedKueueImage = img
		}
	}

	if delegateInCluster {
		imgCtx, imgCancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		effImg := resolveEffectiveKueueImage(imgCtx, mgr, updatedKueueImage)
		imgCancel()
		hostOpts := opts
		hostOpts.PlacementWarnings = placementWarnings
		hostOpts.StrippedFeatureGates = strippedGates
		exitCode, runErr := runSingleChamberInClusterHost(ctx, hostOpts, plan, effImg, out, errOut)
		if runErr != nil {
			return 1, runErr
		}
		if !shouldCleanupChamber {
			kcCtx, kcCancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
			_, _ = mgr.WriteLocalKubeconfig(kcCtx, true, false)
			kcCancel()
			printSingleChamberNoCleanupNote(out, mgr, bundle)
		}
		return exitCode, nil
	}

	if mgr.InCluster {
		fmt.Fprintf(out, "==> Connecting to chamber KWOK kube-apiserver in '%s' via in-cluster service...\n", mgr.ChamberNamespace)
	} else {
		fmt.Fprintf(out, "==> Connecting to chamber KWOK kube-apiserver in '%s' on localhost:%d...\n", mgr.ChamberNamespace, mgr.APIServerPort)
	}
	client, err := mgr.EnsureKWOKConnection(ctx, false)
	if err != nil {
		return 1, err
	}
	if err := client.WaitForCRDs(ctx, schema.RequiredKWOKCRDs, 60*time.Second); err != nil {
		return 1, err
	}
	if err := mgr.ApplyKWOKStages(ctx); err != nil {
		return 1, err
	}
	if err := client.EnsureKueueWebhookNamespaceExclusions(ctx, []string{bundle.InfraPodsNamespace}); err != nil {
		return 1, err
	}
	if err := mgr.SyncKueueConfigurationToKWOKAPIServer(ctx); err != nil {
		return 1, err
	}
	if len(mgr.Extensions) > 0 {
		if opts.SkipChamberDeploy {
			if err := mgr.VerifyExtensionDeploymentsPresent(ctx); err != nil {
				return 1, err
			}
		}
		if err := mgr.ApplyExtensionVirtualResources(ctx, 60*time.Second); err != nil {
			return 1, err
		}
	}

	for idx, ns := range bundle.WorkloadNamespaces {
		mgr.WorkloadNamespace = ns
		client.SetWorkloadNamespace(ns)
		if err := client.ClearWorkloadNamespace(ctx, ns, idx == 0); err != nil {
			return 1, err
		}
	}
	if opts.SkipChamberDeploy {
		ResetReusedChamberWorkloads(ctx, mgr, bundle.WorkloadNamespaces, bundle.InfraPodsNamespace, 60*time.Second, errOut)
	}
	mgr.WorkloadNamespace = bundle.PrimaryWorkloadNamespace
	client.SetWorkloadNamespace(bundle.PrimaryWorkloadNamespace)

	if len(bundle.Nodes) > 0 {
		fmt.Fprintf(out, "==> Syncing %d KWOK Node(s) from infra.json...\n", len(bundle.Nodes))
		if err := client.SyncKWOKNodes(ctx, bundle.Nodes, true, 60*time.Second); err != nil {
			return 1, err
		}
	} else if !useDefaultNodesFallback && opts.SkipChamberDeploy {
		fmt.Fprintln(out, "==> Clearing stale KWOK Node(s) for 0-node scenario...")
		if err := client.SyncKWOKNodes(ctx, nil, true, 60*time.Second); err != nil {
			return 1, err
		}
	} else if useDefaultNodesFallback {
		var liveNodes []*corev1.Node
		if client != nil && client.Clientset() != nil {
			nodeList, listErr := client.Clientset().CoreV1().Nodes().List(ensureContext(ctx), metav1.ListOptions{})
			if listErr != nil {
				fmt.Fprintf(errOut, "WARNING: failed listing live KWOK nodes before default fallback: %v\n", listErr)
			} else if nodeList != nil {
				liveNodes = make([]*corev1.Node, len(nodeList.Items))
				for i := range nodeList.Items {
					liveNodes[i] = &nodeList.Items[i]
				}
			}
		}
		if len(liveNodes) == 0 {
			defaultNodes := loadDefaultChamberKWOKNodes(opts.RootDir)
			if len(defaultNodes) > 0 {
				fmt.Fprintf(out, "==> Restoring %d default chamber KWOK Node(s) on 0-node reused chamber...\n", len(defaultNodes))
				if err := client.SyncKWOKNodes(ctx, defaultNodes, false, 60*time.Second); err != nil {
					return 1, err
				}
				liveNodes = defaultNodes
			}
		}
		if len(liveNodes) > 0 {
			bundleCopy := *bundle
			bundleCopy.Nodes = liveNodes
			bundle = &bundleCopy
		}
	}

	fmt.Fprintf(out, "==> Applying Namespaces, ResourceFlavors, initial t0 state, ClusterQueues (%s), and LocalQueues from infra.json...\n", strings.Join(bundle.ClusterQueueNames, ", "))

	holdState := &T0HoldState{}
	var scrapers []*ScraperProcessHandle
	var pprofHandle *PprofCaptureHandle
	replayStarted := false
	replayCompletedCleanly := false
	var replayResult ReplayResult

	runErr := func() error {
		defer func() {
			if pprofHandle != nil {
				pprofHandle.Finish(5 * time.Second)
			}
			holdState.mu.Lock()
			hasHolds := len(holdState.HeldPods) > 0 || holdState.HoldPodCompletionHeld
			holdState.mu.Unlock()
			if !replayStarted || hasHolds {
				relCtx, relCancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
				_, rErr := ReleaseT0CompletionHold(relCtx, client, holdState)
				relCancel()
				if rErr != nil {
					fmt.Fprintf(errOut, "WARNING: could not release t0 completion holds after pre-replay failure: %v\n", rErr)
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
				fmt.Fprintf(out, "==> Flushed and stopped cluster-scraper (%s).\n", scrapers[0].OutputDir)
			}
		}()

		t0PodsStarted, err := ApplyScenarioQueuesAndWait(ctx, client, bundle.PrereqAndQueueDocs, ApplyScenarioQueuesOptions{
			Timeout:            60 * time.Second,
			InitialWorkloads:   bundle.InitialWorkloads,
			InitialDeployments: bundle.InitialDeployments,
			InitialPods:        bundle.InitialPods,
			HoldFiniteT0Pods:   true,
			HoldState:          holdState,
			Out:                out,
		})
		if err != nil {
			return err
		}

		if scrapeOutRaw != "" && scraperBin != "" {
			scrapeOutDir, err := filepath.Abs(scrapeOutRaw)
			if err != nil {
				return err
			}
			resolvedDict := ""
			if strings.TrimSpace(opts.ScrapeDictionaryFile) != "" {
				resolvedDict, err = ResolveAndValidateDictionaryPath(opts.ScrapeDictionaryFile, scrapeOutDir)
				if err != nil {
					return err
				}
			}
			fmt.Fprintf(
				out,
				"==> Starting cluster-scraper at exact chamber t0 -> %s (hash_names=%v, full_anonymization=%v, hash_all_labels=%v, hash_label_keys=%v, interval=%s)...\n",
				scrapeOutDir, opts.ScrapeHashNames, opts.ScrapeFullAnonymization, opts.ScrapeHashAllLabels, opts.ScrapeHashLabelKeys, opts.ScrapeIntervalSec,
			)
			handle, err := StartClusterScraper(buildStartScraperOptions(opts, scraperBin, mgr.KubeconfigPath, scrapeOutDir, resolvedDict, "", nil))
			if err != nil {
				return err
			}
			scrapers = append(scrapers, handle)
			if err := WaitForScraperT0Barrier(ctx, handle, len(bundle.Nodes), countClusterQueueDocs(bundle), 0, 45*time.Second); err != nil {
				return err
			}
		}

		if pprofOutRaw := strings.TrimSpace(opts.PprofDir); pprofOutRaw != "" {
			pprofOutDir, absErr := filepath.Abs(pprofOutRaw)
			if absErr != nil {
				return absErr
			}
			plannedWall := PlannedReplaySeconds(bundle, opts.Speedup, plan.MaxRunSeconds)
			delay, cpuDur, pErr := ResolvePprofTiming(opts.PprofDuration, opts.PprofDelay, plannedWall, plan.MaxRunSeconds)
			if pErr != nil {
				return pErr
			}
			pprofHandle = StartPprofCapture(ctx, []PprofCaptureTarget{
				{
					Manager: mgr,
					OutDir:  pprofOutDir,
				},
			}, delay, cpuDur, out, errOut)
		}

		replayStarted = true
		replayResult, err = RunScenarioReplay(ctx, mgr, bundle, ReplayOptions{
			Speedup:                 opts.Speedup,
			MaxRunSeconds:           plan.MaxRunSeconds,
			StatusIntervalSec:       plan.StatusIntervalSec,
			WaitForCompletion:       opts.WaitForCompletion,
			T0PodsStartedAt:         t0PodsStarted,
			HoldFiniteT0Pods:        true,
			HoldState:               holdState,
			CheckControlPlaneHealth: true,
			HealthCheckIntervalSec:  15.0,
			EnableWatchCache:        true,
			Out:                     out,
		})
		if err != nil {
			return err
		}
		replayCompletedCleanly = !replayResult.Interrupted()
		return nil
	}()
	if runErr != nil {
		return 1, runErr
	}

	if len(scrapers) > 0 && !replayResult.Interrupted() {
		if err := CheckScraperExitCodes(scrapers); err != nil {
			return 1, err
		}
	}

	totalPods := replayResult.TotalPods
	var finalSnap chamber.ClusterStatusSnapshot
	if !replayResult.Interrupted() && !replayResult.ControlPlaneUnhealthy() {
		finalSnap = chamber.QueryClusterStatus(ctx, mgr, chamber.QueryClusterStatusOptions{
			WorkloadNamespaces:    bundle.WorkloadNamespaces,
			IncludeKueueWorkloads: true,
		})
		observedPods := finalSnap.PodsRunning + finalSnap.PodsPending + finalSnap.PodsSucceeded + finalSnap.PodsFailed
		if observedPods > totalPods {
			totalPods = observedPods
		}
	}

	imgCtx, imgCancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	effectiveKueueImg := resolveEffectiveKueueImage(imgCtx, mgr, updatedKueueImage)
	imgCancel()
	printSingleChamberExecutionSummary(out, mgr, bundle, replayResult, finalSnap, totalPods, effectiveKueueImg, placementWarnings, strippedGates)

	if opts.MetricsReport && !replayResult.Interrupted() && !replayResult.ControlPlaneUnhealthy() {
		if err := runSingleChamberMetricsReport(ctx, opts, mgr, bundle, replayResult, totalPods, placementWarnings, strippedGates, out, errOut); err != nil {
			return 1, err
		}
	}

	exitCode := replayResult.ExitCode()
	if shouldCleanupChamber || workerCfg != nil {
		return exitCode, nil
	}

	printSingleChamberNoCleanupNote(out, mgr, bundle)
	return exitCode, nil
}

func printSingleChamberNoCleanupNote(out io.Writer, mgr *chamber.ChamberManager, bundle *ScenarioBundle) {
	fmt.Fprintf(out, "\nChamber '%s' left running (--no-cleanup).\n", mgr.ChamberNamespace)
	fmt.Fprintln(out, "  Note: background port-forwards stopped on exit; restart port-forwarding before running kubectl.")
	fmt.Fprintf(out, "  make port-forward NAMESPACE=%s LOCAL_APISERVER_PORT=%d\n", mgr.ChamberNamespace, mgr.APIServerPort)
	fmt.Fprintf(out, "  make port-forward-prometheus NAMESPACE=%s LOCAL_PROMETHEUS_PORT=%d\n", mgr.ChamberNamespace, mgr.EffectivePrometheusPort())
	fmt.Fprintf(out, "  export KUBECONFIG=%s\n", mgr.KubeconfigPath)
	fmt.Fprintf(out, "  kubectl -n %s get clusterqueues,localqueues,jobsets,workloads,pods\n", bundle.PrimaryWorkloadNamespace)
	fmt.Fprintf(out, "To clean up workloads only: kueue-optimizer testrunner --cleanup-workloads --namespace %s\n", mgr.ChamberNamespace)
	fmt.Fprintf(out, "To tear down the chamber  : kueue-optimizer testrunner --cleanup --namespace %s\n", mgr.ChamberNamespace)
}

func printSingleChamberExecutionSummary(
	out io.Writer,
	mgr *chamber.ChamberManager,
	bundle *ScenarioBundle,
	replayResult ReplayResult,
	finalSnap chamber.ClusterStatusSnapshot,
	totalPods int,
	effectiveKueueImg string,
	placementWarnings []string,
	strippedGates []string,
) {
	dur := replayResult.EndEpoch - replayResult.StartEpoch
	fmt.Fprintln(out, "")
	fmt.Fprintln(out, "================================================================================")
	fmt.Fprintln(out, "  KUEUE-OPTIMIZER TESTRUNNER — EXECUTION SUMMARY")
	fmt.Fprintln(out, "================================================================================")
	fmt.Fprintf(out, "  Scenario Directory      : %s\n", bundle.ScenarioDir)
	if mgr.SinglePod {
		fmt.Fprintln(out, "  Chamber Topology        : single-pod (Deployment/kwok-chamber, loopback 127.0.0.1)")
	}
	fmt.Fprintf(out, "  Chamber Registry        : localhost:%d (in-memory tmpfs %s)\n", mgr.RegistryPort, mgr.RegistryMemoryLimit)
	if effectiveKueueImg != "" {
		fmt.Fprintf(out, "  Kueue Image             : %s\n", effectiveKueueImg)
	}
	if len(mgr.Extensions) > 0 {
		extNames := make([]string, len(mgr.Extensions))
		for i, ext := range mgr.Extensions {
			extNames[i] = ext.Name
		}
		fmt.Fprintf(out, "  Chamber Extensions      : %s\n", strings.Join(extNames, ", "))
	}
	fmt.Fprintf(out, "  Wall-Clock Duration     : %.1fs (%s)\n", dur, schema.FormatDurationHMS(dur))
	if len(bundle.InitialDeployments) > 0 {
		admPods, desPods := 0, 0
		for _, d := range bundle.InitialDeployments {
			admPods += d.AdmittedReplicas
			desPods += d.DesiredReplicas
		}
		fmt.Fprintf(out, "  Initial Deployments     : %d Deployment(s) (%d/%d replica(s) ready at t0)\n", len(bundle.InitialDeployments), admPods, desPods)
	}
	if len(bundle.InitialWorkloads) > 0 {
		pgPods := 0
		for _, w := range bundle.InitialWorkloads {
			pgPods += len(w.Pods)
		}
		fmt.Fprintf(out, "  Initial Kueue Workloads : %d PodGroup(s) (%d pod(s))\n", len(bundle.InitialWorkloads), pgPods)
	}
	fmt.Fprintf(out, "  Initial Infra Pods      : %d\n", len(bundle.InitialPods))
	plannedDenom := max(len(bundle.ScheduledWorkflows), replayResult.SubmittedCount)
	resubExtra := max(0, replayResult.SubmittedCount-len(bundle.ScheduledWorkflows))
	resubNote := ""
	if resubExtra > 0 {
		resubNote = fmt.Sprintf(" [+%d preempted-t0 resubmit]", resubExtra)
	}
	fmt.Fprintf(out, "  Workflows Submitted     : %d/%d%s (%d total pods)\n", replayResult.SubmittedCount, plannedDenom, resubNote, totalPods)
	if replayResult.ControlPlaneUnhealthy() {
		fmt.Fprintln(out, "  Workloads Status        : (skipped: control plane unhealthy)")
		fmt.Fprintln(out, "  KWOK Pods Status        : (skipped: control plane unhealthy)")
		fmt.Fprintln(out, "  ClusterQueues Status    : (skipped: control plane unhealthy)")
	} else if !replayResult.Interrupted() {
		fmt.Fprintf(out, "  Workloads Status        : admitted=%d, pending=%d, finished=%d\n", finalSnap.WorkloadsAdmitted, finalSnap.WorkloadsPending, finalSnap.WorkloadsFinished)
		fmt.Fprintf(out, "  KWOK Pods Status        : running=%d, pending=%d, succeeded=%d, failed=%d\n", finalSnap.PodsRunning, finalSnap.PodsPending, finalSnap.PodsSucceeded, finalSnap.PodsFailed)
		fmt.Fprintf(out, "  ClusterQueues Status    : %s\n", strings.Join(finalSnap.CQSummary, " "))
	}
	if replayResult.BootstrapLagSec >= 0.05 {
		compNote := ""
		if replayResult.CompensatedT0Pods > 0 {
			compNote = fmt.Sprintf(" (compensated on %d finite t0 pod(s))", replayResult.CompensatedT0Pods)
		}
		fmt.Fprintf(out, "  Bootstrap Setup Lag     : %.2fs%s\n", replayResult.BootstrapLagSec, compNote)
	}
	if replayResult.StopReason != StopReasonCompleted {
		sigNote := ""
		if replayResult.SignalNum > 0 {
			sigNote = fmt.Sprintf(" (signal %d)", replayResult.SignalNum)
		}
		fmt.Fprintf(out, "  Stop Reason             : %s%s\n", replayResult.StopReason, sigNote)
	}
	if len(replayResult.HealthIssues) > 0 {
		fmt.Fprintf(out, "  Control Plane Health    : %s\n", strings.Join(replayResult.HealthIssues, "; "))
	}
	if len(strippedGates) > 0 {
		fmt.Fprintf(out, "  WARNING Stripped Gates  : %s\n", strings.Join(strippedGates, "; "))
	}
	for _, w := range placementWarnings {
		fmt.Fprintf(out, "  WARNING Placement       : %s\n", w)
	}
	fmt.Fprintln(out, "================================================================================")
}

func runSingleChamberMetricsReport(
	ctx context.Context,
	opts TestrunnerOptions,
	mgr *chamber.ChamberManager,
	bundle *ScenarioBundle,
	replayResult ReplayResult,
	totalPods int,
	placementWarnings []string,
	strippedGates []string,
	out io.Writer,
	errOut io.Writer,
) error {
	var snap *k8sclient.ClusterSnapshot
	if client := mgr.ChamberClient(); client != nil {
		var snapErr error
		snap, snapErr = client.CaptureClusterSaturationSnapshotWithError(
			ctx, replayResult.EndEpoch, false, 15*time.Second,
			replayResult.RetiredServingWorkloads, replayResult.NodeCapacityTimeline,
		)
		if snapErr != nil && errOut != nil {
			fmt.Fprintf(errOut, "WARNING: failed to capture chamber saturation snapshot: %v\n", snapErr)
		}
	}
	promURL := ""
	queryEnd := replayResult.EndEpoch
	if _, err := mgr.EnsurePrometheusConnection(ctx, 30*time.Second); err == nil {
		promURL = mgr.EffectivePrometheusURL()
		if ts, err := mgr.WaitForPrometheusScrape(ctx, replayResult.EndEpoch); err == nil && float64(ts) > queryEnd {
			queryEnd = float64(ts)
		}
	}
	hostClient, _ := mgr.EnsureHostClient()
	repOpts := metrics.DefaultSingleChamberReportOptions()
	repOpts.Namespace = mgr.ChamberNamespace
	repOpts.WorkloadNamespace = bundle.PrimaryWorkloadNamespace
	repOpts.QueueingStrategy = bundle.QueueingStrategy
	repOpts.PrometheusURL = promURL
	repOpts.StartEpoch = replayResult.StartEpoch
	repOpts.EndEpoch = replayResult.EndEpoch
	repOpts.QueryEndEpoch = queryEnd
	repOpts.JobSetCount = replayResult.SubmittedCount
	repOpts.TotalPods = totalPods
	repOpts.Speedup = opts.Speedup
	repOpts.ScrapedAdmissions = len(bundle.ScheduledWorkflows)
	if bundle.TEndEpoch > bundle.EffectiveStartEpoch {
		repOpts.ScrapedSpanSec = bundle.TEndEpoch - bundle.EffectiveStartEpoch
	}
	repOpts.PlacementWarnings = placementWarnings
	repOpts.StrippedFeatureGates = strippedGates
	repOpts.Kubeconfig = mgr.KubeconfigPath
	repOpts.RootDir = opts.RootDir
	repOpts.HostClient = hostClient
	repOpts.Snapshot = snap
	repOpts.JSONOut = opts.MetricsJSONOut
	return metrics.RunSingleChamberReport(ctx, repOpts, out)
}
