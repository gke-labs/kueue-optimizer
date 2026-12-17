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
	"math"
	"strings"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/metrics"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

const metricsUsageHeader = `kueue-optimizer metrics — Print single-chamber Kueue Prometheus catalog & saturation report

Usage:
  kueue-optimizer metrics --namespace <ns> --start-epoch <f> --end-epoch <f> --jobset-count <n> --total-pods <n> [flags]`

func runMetricsCmd(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	opts := metrics.DefaultSingleChamberReportOptions()
	_, rootDir := chamber.ResolveDeployDir()
	opts.RootDir = rootDir

	fs := newFlagSet("metrics", io.Discard)
	fs.StringVar(&opts.Namespace, "namespace", "", "Host cluster namespace for the chamber (required)")
	fs.StringVar(&opts.WorkloadNamespace, "workload-namespace", opts.WorkloadNamespace, "Workload namespace in KWOK cluster")
	fs.StringVar(&opts.QueueingStrategy, "queueing-strategy", opts.QueueingStrategy, "ClusterQueue queueingStrategy (StrictFIFO or BestEffortFIFO)")
	fs.StringVar(&opts.PrometheusURL, "prometheus-url", "", "Optional local Prometheus HTTP URL (e.g. http://127.0.0.1:19090)")
	fs.Float64Var(&opts.StartEpoch, "start-epoch", 0, "Evaluation window start Unix epoch seconds (required)")
	fs.Float64Var(&opts.EndEpoch, "end-epoch", 0, "Evaluation window end Unix epoch seconds (required)")
	fs.Float64Var(&opts.QueryEndEpoch, "query-end-epoch", 0, "Optional final Prometheus query epoch (after final scrape)")
	fs.IntVar(&opts.JobSetCount, "jobset-count", 0, "Total number of JobSets / Kueue Workloads (required)")
	fs.IntVar(&opts.TotalPods, "total-pods", 0, "Total number of Pods across all JobSets (required)")
	fs.Float64Var(&opts.Step, "step", opts.Step, "Query range resolution step in seconds (default: 1.0)")
	fs.StringVar(&opts.ClusterSnapshotJSON, "cluster-snapshot-json", "", "Optional JSON snapshot path for Section 5.4 saturation")
	fs.StringVar(&opts.Kubeconfig, "kubeconfig", "", "Optional chamber kubeconfig path for live cluster snapshot fallback")

	if done, code := parseFlags(fs, args, stdout, stderr, metricsUsageHeader); done {
		return code
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "ERROR: unexpected positional arguments: %v\n", fs.Args())
		return 2
	}
	var missing []string
	for _, req := range []string{"namespace", "start-epoch", "end-epoch", "jobset-count", "total-pods"} {
		if !fs.Changed(req) {
			missing = append(missing, "--"+req)
		}
	}
	if len(missing) > 0 {
		fmt.Fprintf(stderr, "ERROR: missing required flag(s): %s\n", strings.Join(missing, ", "))
		return 2
	}

	if err := metrics.RunSingleChamberReport(ctx, opts, stdout); err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}
	return 0
}

const multiKueueMetricsUsageHeader = `kueue-optimizer multikueue-metrics — Aggregate Kueue Prometheus & physical saturation across MultiKueue chambers

Usage:
  kueue-optimizer multikueue-metrics --start-epoch <f> --end-epoch <f> [flags]`

func runMultiKueueMetricsCmd(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	_, rootDir := chamber.ResolveDeployDir()

	nsPrefix := schema.DefaultMultiKueueNamespacePrefix
	workers := 3
	mgrNSRaw := ""
	workerNSRaw := ""
	workerClusterNamesRaw := ""
	mgrPromURL := ""
	workerPromURLsRaw := ""
	mgrSnapJSON := ""
	workerSnapJSONsRaw := ""
	mgrKubeconfig := ""
	workerKubeconfigsRaw := ""
	workloadNS := "ai-lab"
	queueingStrategy := ""
	startEpoch := 0.0
	endEpoch := 0.0
	var queryEndEpoch *float64
	step := 1.0
	jobSetCount := 0
	totalPods := 0
	jsonOut := ""

	fs := newFlagSet("multikueue-metrics", io.Discard)
	fs.StringVar(&nsPrefix, "namespace-prefix", nsPrefix,
		"Chamber namespace prefix used when --worker-namespaces / --manager-namespace are omitted")
	fs.IntVar(&workers, "workers", workers, "Number of default worker chambers when --worker-namespaces is omitted")
	fs.StringVar(&mgrNSRaw, "manager-namespace", "",
		`Host namespace of the MultiKueue management chamber (default: <namespace-prefix>-mgr; pass "" to omit)`)
	fs.StringVar(&workerNSRaw, "worker-namespaces", "",
		"Comma-separated worker chamber host namespaces (default: <prefix>-worker-01..NN)")
	fs.StringVar(&workerClusterNamesRaw, "worker-cluster-names", "",
		"Comma-separated MultiKueueCluster names matching --worker-namespaces")
	fs.StringVar(&mgrPromURL, "manager-prometheus-url", "", "Optional Prometheus URL for management chamber")
	fs.StringVar(&workerPromURLsRaw, "worker-prometheus-urls", "",
		"Optional comma-separated Prometheus URLs matching --worker-namespaces")
	fs.StringVar(&mgrSnapJSON, "manager-snapshot-json", "", "Optional test-end cluster snapshot JSON for management chamber")
	fs.StringVar(&workerSnapJSONsRaw, "worker-snapshot-jsons", "",
		"Optional comma-separated test-end cluster snapshot JSON paths for worker chambers")
	fs.StringVar(&mgrKubeconfig, "manager-kubeconfig", "", "Optional kubeconfig path for management KWOK apiserver")
	fs.StringVar(&workerKubeconfigsRaw, "worker-kubeconfigs", "",
		"Optional comma-separated kubeconfig paths for worker KWOK apiservers")
	fs.StringVar(&workloadNS, "workload-namespace", workloadNS, "Workload namespace inside the MultiKueue chambers")
	fs.StringVar(&queueingStrategy, "queueing-strategy", "", "ClusterQueue queueingStrategy label for display")
	fs.Float64Var(&startEpoch, "start-epoch", 0, "Evaluation window start Unix epoch seconds (required)")
	fs.Float64Var(&endEpoch, "end-epoch", 0, "Evaluation window end Unix epoch seconds (required)")
	addOptFloat64Flag(fs, &queryEndEpoch, "query-end-epoch",
		"Optional Prometheus query upper bound (after final scrape)")
	fs.Float64Var(&step, "step", step, "Prometheus range query step in seconds (default: 1.0)")
	fs.IntVar(&jobSetCount, "jobset-count", 0, "Total JobSets submitted to the management cluster (display metadata)")
	fs.IntVar(&totalPods, "total-pods", 0, "Total workload pods across submitted JobSets (display metadata)")
	fs.StringVar(&jsonOut, "json-out", "", "Optional output path to write full structured MultiKueue report JSON")

	if done, code := parseFlags(fs, args, stdout, stderr, multiKueueMetricsUsageHeader); done {
		return code
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "ERROR: unexpected positional arguments: %v\n", fs.Args())
		return 2
	}
	var missing []string
	for _, req := range []string{"start-epoch", "end-epoch"} {
		if !fs.Changed(req) {
			missing = append(missing, "--"+req)
		}
	}
	if len(missing) > 0 {
		fmt.Fprintf(stderr, "ERROR: missing required flag(s): %s\n", strings.Join(missing, ", "))
		return 2
	}

	if fs.Changed("worker-namespaces") && strings.TrimSpace(workerNSRaw) == "" {
		fmt.Fprintln(stderr, "ERROR: --worker-namespaces cannot be empty; omit the flag to use default worker namespaces.")
		return 1
	}

	explicitWorkerNS := splitCSVPreserveEmpty(workerNSRaw)
	explicitClusterNames := splitCSVPreserveEmpty(workerClusterNamesRaw)
	explicitPromURLs := splitCSVPreserveEmpty(workerPromURLsRaw)
	explicitSnapJSONs := splitCSVPreserveEmpty(workerSnapJSONsRaw)
	explicitKubeconfigs := splitCSVPreserveEmpty(workerKubeconfigsRaw)

	mgrFlagChanged := fs.Changed("manager-namespace")
	omitManager := mgrFlagChanged && strings.TrimSpace(mgrNSRaw) == ""

	var mgrNS string
	var workerTargets []metrics.WorkerTarget
	var err error

	if explicitWorkerNS != nil {
		workerTargets, err = metrics.BuildWorkerTargetsFromArgs(
			explicitWorkerNS, explicitClusterNames, explicitPromURLs, explicitSnapJSONs, explicitKubeconfigs, nil,
		)
		if err != nil {
			fmt.Fprintf(stderr, "ERROR: %v\n", err)
			return 1
		}
		switch {
		case omitManager:
			mgrNS = ""
		case mgrFlagChanged:
			mgrNS, err = schema.ValidateDNSLabel(mgrNSRaw, "manager namespace")
			if err != nil {
				fmt.Fprintf(stderr, "ERROR: %v\n", err)
				return 1
			}
		default:
			cleanPrefix, pErr := schema.ValidateDNSLabel(nsPrefix, "namespace prefix")
			if pErr != nil {
				fmt.Fprintf(stderr, "ERROR: %v\n", pErr)
				return 1
			}
			mgrNS, err = chamber.ManagerChamberNamespace(cleanPrefix)
			if err != nil {
				fmt.Fprintf(stderr, "ERROR: %v\n", err)
				return 1
			}
		}
		if mgrNS != "" {
			for _, wt := range workerTargets {
				if wt.ChamberNamespace == mgrNS {
					fmt.Fprintf(stderr, "ERROR: Manager namespace '%s' collides with one of --worker-namespaces.\n", mgrNS)
					return 1
				}
			}
		}
	} else {
		topoMgrNS := ""
		if !omitManager && mgrFlagChanged {
			topoMgrNS = mgrNSRaw
		}
		topo, tErr := chamber.BuildMultiKueueTopology(chamber.MultiKueueTopologyOptions{
			WorkerCount:        workers,
			NamespacePrefix:    nsPrefix,
			ManagerNamespace:   topoMgrNS,
			WorkerClusterNames: explicitClusterNames,
			WorkloadNamespace:  workloadNS,
		})
		if tErr != nil {
			fmt.Fprintf(stderr, "ERROR: %v\n", tErr)
			return 1
		}
		if !omitManager {
			mgrNS = topo.ManagerNamespace
		}
		wNS := make([]string, len(topo.Workers))
		wNames := make([]string, len(topo.Workers))
		for i, w := range topo.Workers {
			wNS[i] = w.ChamberNamespace
			wNames[i] = w.ClusterName
		}
		workerTargets, err = metrics.BuildWorkerTargetsFromArgs(
			wNS, wNames, explicitPromURLs, explicitSnapJSONs, explicitKubeconfigs, nil,
		)
		if err != nil {
			fmt.Fprintf(stderr, "ERROR: %v\n", err)
			return 1
		}
	}

	var mgrTarget *metrics.WorkerTarget
	if mgrNS != "" {
		mgrTarget = &metrics.WorkerTarget{
			ClusterName:      "manager",
			ChamberNamespace: mgrNS,
			PrometheusURL:    mgrPromURL,
			SnapshotJSONPath: mgrSnapJSON,
			KubeconfigPath:   mgrKubeconfig,
		}
	}

	if math.IsNaN(startEpoch) || math.IsInf(startEpoch, 0) || math.IsNaN(endEpoch) || math.IsInf(endEpoch, 0) {
		fmt.Fprintf(stderr, "ERROR: start_epoch (%v) and end_epoch (%v) must be finite.\n", startEpoch, endEpoch)
		return 1
	}
	if math.IsNaN(step) || math.IsInf(step, 0) || step <= 0 {
		fmt.Fprintf(stderr, "ERROR: step (%v) must be > 0.\n", step)
		return 1
	}
	qEnd, err := metrics.ResolveMultiKueueQueryEndEpoch(endEpoch, queryEndEpoch)
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}

	collectOpts := metrics.MultiKueueCollectOptions{
		WorkerTargets: workerTargets,
		ManagerTarget: mgrTarget,
		StartEpoch:    startEpoch,
		EndEpoch:      endEpoch,
		QueryEndEpoch: &qEnd,
		Step:          step,
		RootDir:       rootDir,
		LogOut:        stdout,
		ErrOut:        stderr,
	}
	reportOpts := metrics.MultiKueueReportOptions{
		ManagerNamespace:  mgrNS,
		WorkloadNamespace: workloadNS,
		QueueingStrategy:  queueingStrategy,
		JobSetCount:       jobSetCount,
		TotalPods:         totalPods,
		JSONOutPath:       jsonOut,
	}
	if _, err := metrics.RunMultiKueueReport(ctx, collectOpts, reportOpts, stdout); err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}
	return 0
}
