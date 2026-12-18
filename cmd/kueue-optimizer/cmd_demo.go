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
	"io"

	"github.com/gke-labs/kueue-optimizer/pkg/demo"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

const demoUsageHeader = `kueue-optimizer demo — Run the synthetic single-chamber Kueue demo

Usage:
  kueue-optimizer demo [flags] [shorthand...]

Shorthand positional tokens:
  strict-fifo, best-effort, best-effort-fifo, no-watch, no-cleanup, keep,
  cleanup-after, cleanup, clean, cleanup-workloads, clean-workloads`

func runDemoCmd(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	opts := demo.DefaultSingleDemoOptions()

	fs := newFlagSet("demo")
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
		pauseImage:          &opts.PauseImage,
		scrapeInterval:      &opts.ScrapeInterval,
		port:                &opts.Port,
		prometheusPort:      &opts.PrometheusPort,
		registryPort:        &opts.RegistryPort,
		registryMemoryLimit: &opts.RegistryMemoryLimit,
		resourceProfile:     &opts.ResourceProfile,
		kueueImage:          &opts.KueueImage,
		kueueBuildDir:       &opts.KueueBuildDir,
		kueueFeatureGates:   &opts.KueueFeatureGates,
		skipChamberDeploy:   &opts.SkipChamberDeploy,
		cleanup:             &opts.Cleanup,
		cleanupWorkloads:    &opts.CleanupWorkloads,
		dryRun:              &opts.DryRun,
	})
	bindCommonDemoNodeQueueFlags(fs, commonDemoNodeQueueTarget{
		nodes:          &opts.Nodes,
		nodeCPU:        &opts.NodeCPU,
		nodeMemoryGB:   &opts.NodeMemoryGB,
		nodePods:       &opts.NodePods,
		resourceFlavor: &opts.ResourceFlavor,
		clusterQueue:   &opts.ClusterQueue,
		localQueue:     &opts.LocalQueue,
	}, false)
	bindCommonDemoJobSetFlags(fs, commonDemoJobSetTarget{
		jobSets:     &opts.JobSets,
		minPods:     &opts.MinPods,
		maxPods:     &opts.MaxPods,
		minCPU:      &opts.MinCPU,
		maxCPU:      &opts.MaxCPU,
		minMemGB:    &opts.MinMemGB,
		maxMemGB:    &opts.MaxMemGB,
		execSeconds: &opts.ExecSeconds,
	})
	addBoolPairFlag(fs, &opts.Watch, "watch", opts.Watch, "Watch JobSets until all complete (default: true)")
	fs.StringVar(&opts.WatchTimeout, "watch-timeout", opts.WatchTimeout,
		"Maximum wall-clock duration to watch JobSets before failing (e.g. '10m'; optional)")
	bindCleanupTailFlags(fs, &opts.NoCleanup, &opts.CleanupAfter)

	normalized := demo.NormalizeDemoShorthandArgsWithArity(args, fs.optionArity())
	if done, code := parseFlagsStrict(fs, normalized, stdout, stderr, demoUsageHeader, 0); done {
		return code
	}
	opts.ExplicitNoCleanup = fs.Changed("no-cleanup") && opts.NoCleanup
	opts.ExplicitNoWatch = (fs.Changed("no-watch") || fs.Changed("watch")) && !opts.Watch
	return demo.RunSingleDemo(ctx, opts, stdout, stderr)
}

const multiKueueDemoUsageHeader = `kueue-optimizer multikueue-demo — Deploy 1 management + N worker chambers and run MultiKueue demo

Usage:
  kueue-optimizer multikueue-demo [flags]`

func runMultiKueueDemoCmd(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	opts := demo.DefaultMultiKueueDemoOptions()
	workerNSRaw := ""
	workerClusterNamesRaw := ""

	fs := newFlagSet("multikueue-demo")
	addOptIntFlag(fs, &opts.Workers, "workers", "w",
		"Number of MultiKueue worker chambers (default: inferred from --worker-namespaces / --worker-cluster-names, else 3)")
	fs.StringVar(&opts.NamespacePrefix, "namespace-prefix", opts.NamespacePrefix,
		"Host namespace prefix for manager & worker chambers")
	fs.StringVar(&opts.ManagerNamespace, "manager-namespace", opts.ManagerNamespace,
		"Optional explicit host namespace for the management chamber (default: <prefix>-mgr)")
	fs.StringVar(&workerNSRaw, "worker-namespaces", "",
		"Optional comma-separated explicit host namespaces for worker chambers")
	fs.StringVar(&workerClusterNamesRaw, "worker-cluster-names", "",
		"Optional comma-separated MultiKueueCluster names (default: worker-01..NN)")
	fs.StringVar(&opts.WorkloadNamespace, "workload-namespace", opts.WorkloadNamespace,
		"Mirrored workload namespace across manager and worker clusters")

	bindCommonDemoNodeQueueFlags(fs, commonDemoNodeQueueTarget{
		nodes:          &opts.Nodes,
		nodeCPU:        &opts.NodeCPU,
		nodeMemoryGB:   &opts.NodeMemoryGB,
		nodePods:       &opts.NodePods,
		resourceFlavor: &opts.ResourceFlavor,
		clusterQueue:   &opts.ClusterQueue,
		localQueue:     &opts.LocalQueue,
	}, true)
	fs.StringVar(&opts.AdmissionCheck, "admission-check", opts.AdmissionCheck,
		"MultiKueue AdmissionCheck name on management cluster")
	fs.StringVar(&opts.MultiKueueConfig, "multikueue-config", opts.MultiKueueConfig,
		"MultiKueueConfig name on management cluster")
	addQueueingAndFairSharingFlags(fs, queueingFairSharingTarget{
		queueingMode:          &opts.QueueingMode,
		fairSharing:           &opts.FairSharing,
		fairSharingStrategies: &opts.FairSharingStrategies,
	}, false)

	bindCommonDemoJobSetFlags(fs, commonDemoJobSetTarget{
		jobSets:     &opts.JobSets,
		minPods:     &opts.MinPods,
		maxPods:     &opts.MaxPods,
		minCPU:      &opts.MinCPU,
		maxCPU:      &opts.MaxCPU,
		minMemGB:    &opts.MinMemGB,
		maxMemGB:    &opts.MaxMemGB,
		execSeconds: &opts.ExecSeconds,
	})
	fs.StringVar(&opts.WatchTimeout, "watch-timeout", opts.WatchTimeout,
		"Optional maximum wall-clock duration to wait for JobSets to complete (e.g. '10m', '300s')")
	fs.StringVar(&opts.PauseImage, "pause-image", opts.PauseImage, "Container image for simulated KWOK pods")

	fs.IntVar(&opts.BasePort, "base-port", opts.BasePort,
		"Base localhost port for management apiserver; worker i uses base-port+i")
	addOptIntFlag(fs, &opts.BasePrometheusPort, "base-prometheus-port", "",
		"Optional base Prometheus port for manager; worker i uses +i")
	addOptIntFlag(fs, &opts.BaseRegistryPort, "base-registry-port", "",
		"Optional base NodePort for manager kwok-registry; worker i uses +i")
	fs.StringVar(&opts.RegistryMemoryLimit, "registry-memory-limit", opts.RegistryMemoryLimit,
		"RAM limit for each chamber's kwok-registry")
	addResourceProfileFlag(fs, &opts.ResourceProfile, "")
	fs.StringVar(&opts.ScrapeInterval, "scrape-interval", opts.ScrapeInterval,
		"Prometheus scrape interval across all chambers")

	fs.StringVar(&opts.KueueImage, "kueue-image", opts.KueueImage,
		"Optional custom Kueue image applied to both manager and worker chambers")
	fs.StringVar(&opts.ManagerKueueImage, "manager-kueue-image", opts.ManagerKueueImage,
		"Optional custom Kueue image applied only to the management chamber")
	fs.StringVar(&opts.WorkerKueueImage, "worker-kueue-image", opts.WorkerKueueImage,
		"Optional custom Kueue image applied only to worker chambers")
	fs.StringVar(&opts.KueueBuildDir, "kueue-build-dir", opts.KueueBuildDir,
		"Optional local Kueue source checkout to docker-build and push into chamber registries")
	fs.StringVar(&opts.KueueFeatureGates, "kueue-feature-gates", opts.KueueFeatureGates,
		"Optional comma-separated Kueue featureGates applied to all chambers")

	fs.BoolVar(&opts.SetupOnly, "setup-only", false,
		"Deploy and wire 1 manager + N worker chambers without submitting demo JobSets")
	fs.BoolVar(&opts.SkipChamberDeploy, "skip-chamber-deploy", false,
		"Reuse already-running manager and worker chambers instead of deploying (alias: --reuse-chambers)")
	fs.addAlias("reuse-chambers", "skip-chamber-deploy")
	addBoolPairFlag(fs, &opts.Watch, "watch", opts.Watch, "Watch JobSets until all complete (default: true)")
	bindCleanupTailFlags(fs, &opts.NoCleanup, &opts.CleanupAfter)
	bindCleanupActionFlags(fs, &opts.Cleanup, &opts.CleanupWorkloads, &opts.DryRun)
	fs.StringVar(&opts.MetricsJSONOut, "metrics-json-out", "",
		"Optional path to save the aggregated MultiKueue worker statistics JSON report")

	if done, code := parseFlagsStrict(fs, args, stdout, stderr, multiKueueDemoUsageHeader, 0); done {
		return code
	}
	if fs.Changed("worker-namespaces") {
		opts.WorkerNamespaces = schema.SplitCSVArg(workerNSRaw)
	}
	if fs.Changed("worker-cluster-names") {
		opts.WorkerClusterNames = schema.SplitCSVArg(workerClusterNamesRaw)
	}
	opts.ExplicitNoCleanup = fs.Changed("no-cleanup") && opts.NoCleanup
	opts.ExplicitNoWatch = (fs.Changed("no-watch") || fs.Changed("watch")) && !opts.Watch
	opts.ExplicitDryRun = fs.Changed("dry-run") && opts.DryRun
	return demo.RunMultiKueueDemo(ctx, opts, stdout, stderr)
}
