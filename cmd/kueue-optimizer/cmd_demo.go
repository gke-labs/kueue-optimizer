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
	"fmt"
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
	normalized := demo.NormalizeDemoShorthandArgs(args)
	opts := demo.DefaultSingleDemoOptions()

	fs := newFlagSet("demo", io.Discard)
	fs.StringVarP(&opts.Namespace, "namespace", "n", opts.Namespace,
		"Host cluster namespace for the kueue-optimizer chamber")
	fs.StringVar(&opts.WorkloadNamespace, "workload-namespace", opts.WorkloadNamespace,
		"Namespace inside the KWOK cluster for queues and workloads")
	addQueueingAndFairSharingFlags(fs, queueingFairSharingTarget{
		queueingMode:          &opts.QueueingMode,
		fairSharing:           &opts.FairSharing,
		fairSharingStrategies: &opts.FairSharingStrategies,
		admissionFairSharing:  &opts.AdmissionFairSharing,
		afsUsageHalfLife:      &opts.AFSUsageHalfLife,
		afsSamplingInterval:   &opts.AFSSamplingInterval,
		afsResourceWeights:    &opts.AFSResourceWeights,
	}, true)
	fs.StringVar(&opts.PauseImage, "pause-image", opts.PauseImage, "Container image for simulated KWOK pods")
	fs.StringVar(&opts.ScrapeInterval, "scrape-interval", opts.ScrapeInterval, "Prometheus scrape interval for Kueue metrics")
	fs.IntVar(&opts.Port, "port", opts.Port, "Local port for port-forwarding the KWOK kube-apiserver")
	addOptIntFlag(fs, &opts.PrometheusPort, "prometheus-port", "",
		"Local port for port-forwarding chamber Prometheus (default: 19090 + port - 16443)")
	addOptIntFlag(fs, &opts.RegistryPort, "registry-port", "",
		"Kubernetes NodePort (30000..32767) & local port-forward port for per-chamber registry")
	fs.StringVar(&opts.RegistryMemoryLimit, "registry-memory-limit", opts.RegistryMemoryLimit,
		"RAM limit (tmpfs sizeLimit & container memory limit) for per-chamber registry")
	addResourceProfileFlag(fs, &opts.ResourceProfile, "")
	fs.StringVar(&opts.KueueImage, "kueue-image", opts.KueueImage,
		"Override image for kueue-controller-manager (local Docker tag or remote ref)")
	fs.StringVar(&opts.KueueBuildDir, "kueue-build-dir", opts.KueueBuildDir,
		"Local Kueue source checkout to docker-build and push into per-chamber registry")
	fs.StringVar(&opts.KueueFeatureGates, "kueue-feature-gates", opts.KueueFeatureGates,
		"Comma-separated Kueue feature gate overrides rendered into controller_manager_config.yaml")
	fs.BoolVar(&opts.SkipChamberDeploy, "skip-chamber-deploy", false,
		"Reuse an already-running chamber in --namespace instead of deploying")
	addBoolAlias(fs, &opts.SkipChamberDeploy, "reuse-chamber", "skip-chamber-deploy")
	fs.BoolVar(&opts.Cleanup, "cleanup", opts.Cleanup, "Tear down existing chamber in --namespace and exit")
	addBoolAlias(fs, &opts.Cleanup, "clean", "cleanup")
	fs.BoolVar(&opts.CleanupWorkloads, "cleanup-workloads", opts.CleanupWorkloads,
		"Delete demo workloads and queues in the KWOK cluster and exit")
	addBoolAlias(fs, &opts.CleanupWorkloads, "clean-workloads", "cleanup-workloads")
	fs.BoolVar(&opts.DryRun, "dry-run", opts.DryRun, "Print generated manifests and exit without cluster access")

	fs.IntVar(&opts.Nodes, "nodes", opts.Nodes, "Number of simulated KWOK nodes")
	fs.IntVar(&opts.NodeCPU, "node-cpu", opts.NodeCPU, "CPUs per simulated KWOK node")
	fs.IntVar(&opts.NodeMemoryGB, "node-memory-gb", opts.NodeMemoryGB, "Memory (GiB) per simulated KWOK node")
	fs.IntVar(&opts.NodePods, "node-pods", opts.NodePods, "Max pods per simulated KWOK node")
	fs.StringVar(&opts.ResourceFlavor, "resource-flavor", opts.ResourceFlavor, "ResourceFlavor name")
	fs.StringVar(&opts.ClusterQueue, "cluster-queue", opts.ClusterQueue, "ClusterQueue name")
	fs.StringVar(&opts.LocalQueue, "local-queue", opts.LocalQueue, "LocalQueue name")
	fs.IntVar(&opts.JobSets, "jobsets", opts.JobSets, "Number of JobSets to create")
	fs.IntVar(&opts.MinPods, "min-pods", opts.MinPods, "Minimum pods per JobSet")
	fs.IntVar(&opts.MaxPods, "max-pods", opts.MaxPods, "Maximum pods per JobSet")
	fs.IntVar(&opts.MinCPU, "min-cpu", opts.MinCPU, "Minimum CPU request per pod")
	fs.IntVar(&opts.MaxCPU, "max-cpu", opts.MaxCPU, "Maximum CPU request per pod")
	fs.IntVar(&opts.MinMemGB, "min-mem-gb", opts.MinMemGB, "Minimum memory request (GiB) per pod")
	fs.IntVar(&opts.MaxMemGB, "max-mem-gb", opts.MaxMemGB, "Maximum memory request (GiB) per pod")
	fs.StringVar(&opts.ExecSeconds, "exec-seconds", opts.ExecSeconds, "Pod execution duration in seconds")
	addBoolPairFlag(fs, &opts.Watch, "watch", opts.Watch, "Watch JobSets until all complete (default: true)")
	fs.BoolVar(&opts.NoCleanup, "no-cleanup", opts.NoCleanup, "Keep the chamber running after the demo")
	addBoolAlias(fs, &opts.NoCleanup, "keep", "no-cleanup")
	fs.BoolVar(&opts.CleanupAfter, "cleanup-after", false, "Tear down the chamber after watching JobSets complete")

	if done, code := parseFlags(fs, normalized, stdout, stderr, demoUsageHeader); done {
		return code
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "ERROR: unexpected positional arguments: %v\n", fs.Args())
		return 2
	}
	opts.ExplicitNoCleanup = fs.Changed("no-cleanup") || fs.Changed("keep")
	return demo.RunSingleDemo(ctx, opts, stdout, stderr)
}

const multiKueueDemoUsageHeader = `kueue-optimizer multikueue-demo — Deploy 1 management + N worker chambers and run MultiKueue demo

Usage:
  kueue-optimizer multikueue-demo [flags]`

func runMultiKueueDemoCmd(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	opts := demo.DefaultMultiKueueDemoOptions()
	workerNSRaw := ""
	workerClusterNamesRaw := ""

	fs := newFlagSet("multikueue-demo", io.Discard)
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

	fs.IntVar(&opts.Nodes, "nodes", opts.Nodes, "Simulated KWOK nodes per worker chamber")
	addIntAlias(fs, &opts.Nodes, "nodes-per-worker", "nodes")
	fs.IntVar(&opts.NodeCPU, "node-cpu", opts.NodeCPU, "CPUs per simulated KWOK worker node")
	fs.IntVar(&opts.NodeMemoryGB, "node-memory-gb", opts.NodeMemoryGB, "Memory (GiB) per simulated KWOK worker node")
	fs.IntVar(&opts.NodePods, "node-pods", opts.NodePods, "Max pods per simulated KWOK worker node")

	fs.StringVar(&opts.ResourceFlavor, "resource-flavor", opts.ResourceFlavor, "ResourceFlavor name")
	fs.StringVar(&opts.ClusterQueue, "cluster-queue", opts.ClusterQueue, "ClusterQueue name")
	fs.StringVar(&opts.LocalQueue, "local-queue", opts.LocalQueue, "Mirrored LocalQueue name across manager and workers")
	fs.StringVar(&opts.AdmissionCheck, "admission-check", opts.AdmissionCheck,
		"MultiKueue AdmissionCheck name on management cluster")
	fs.StringVar(&opts.MultiKueueConfig, "multikueue-config", opts.MultiKueueConfig,
		"MultiKueueConfig name on management cluster")
	addQueueingAndFairSharingFlags(fs, queueingFairSharingTarget{
		queueingMode:          &opts.QueueingMode,
		fairSharing:           &opts.FairSharing,
		fairSharingStrategies: &opts.FairSharingStrategies,
	}, false)

	fs.IntVar(&opts.JobSets, "jobsets", opts.JobSets, "Number of JobSets to submit to management cluster")
	fs.IntVar(&opts.MinPods, "min-pods", opts.MinPods, "Minimum pods per JobSet")
	fs.IntVar(&opts.MaxPods, "max-pods", opts.MaxPods, "Maximum pods per JobSet")
	fs.IntVar(&opts.MinCPU, "min-cpu", opts.MinCPU, "Minimum CPU request per pod")
	fs.IntVar(&opts.MaxCPU, "max-cpu", opts.MaxCPU, "Maximum CPU request per pod")
	fs.IntVar(&opts.MinMemGB, "min-mem-gb", opts.MinMemGB, "Minimum memory request (GiB) per pod")
	fs.IntVar(&opts.MaxMemGB, "max-mem-gb", opts.MaxMemGB, "Maximum memory request (GiB) per pod")
	fs.StringVar(&opts.ExecSeconds, "exec-seconds", opts.ExecSeconds, "Pod execution duration in seconds")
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
		"Reuse already-running manager and worker chambers instead of deploying")
	addBoolAlias(fs, &opts.SkipChamberDeploy, "reuse-chambers", "skip-chamber-deploy")
	addBoolPairFlag(fs, &opts.Watch, "watch", opts.Watch, "Watch JobSets until all complete (default: true)")
	fs.BoolVar(&opts.NoCleanup, "no-cleanup", opts.NoCleanup, "Keep all 1+N chambers running after completion")
	addBoolAlias(fs, &opts.NoCleanup, "keep", "no-cleanup")
	fs.BoolVar(&opts.CleanupAfter, "cleanup-after", false, "Tear down all 1+N chambers after watching JobSets complete")
	fs.BoolVar(&opts.Cleanup, "cleanup", opts.Cleanup,
		"Tear down existing manager + N worker chambers matching topology flags and exit")
	addBoolAlias(fs, &opts.Cleanup, "clean", "cleanup")
	fs.BoolVar(&opts.CleanupWorkloads, "cleanup-workloads", opts.CleanupWorkloads,
		"Delete workloads and queues inside all 1+N chambers without deleting namespaces")
	addBoolAlias(fs, &opts.CleanupWorkloads, "clean-workloads", "cleanup-workloads")
	fs.BoolVar(&opts.DryRun, "dry-run", opts.DryRun,
		"Print generated topology, worker/manager manifests, and JobSets without cluster access")
	fs.StringVar(&opts.MetricsJSONOut, "metrics-json-out", "",
		"Optional path to save the aggregated MultiKueue worker statistics JSON report")

	if done, code := parseFlags(fs, args, stdout, stderr, multiKueueDemoUsageHeader); done {
		return code
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "ERROR: unexpected positional arguments: %v\n", fs.Args())
		return 2
	}
	if fs.Changed("worker-namespaces") {
		opts.WorkerNamespaces = schema.SplitCSVArg(workerNSRaw)
	}
	if fs.Changed("worker-cluster-names") {
		opts.WorkerClusterNames = schema.SplitCSVArg(workerClusterNamesRaw)
	}
	opts.ExplicitDryRun = fs.Changed("dry-run")
	return demo.RunMultiKueueDemo(ctx, opts, stdout, stderr)
}
