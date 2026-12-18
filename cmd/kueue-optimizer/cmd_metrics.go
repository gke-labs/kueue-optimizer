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

func validateMetricsEpochAndStep(startEpoch, endEpoch, step float64) error {
	if math.IsNaN(startEpoch) || math.IsInf(startEpoch, 0) || math.IsNaN(endEpoch) || math.IsInf(endEpoch, 0) {
		return fmt.Errorf("start_epoch (%v) and end_epoch (%v) must be finite", startEpoch, endEpoch)
	}
	if endEpoch < startEpoch {
		return fmt.Errorf("end_epoch (%v) must be >= start_epoch (%v)", endEpoch, startEpoch)
	}
	if math.IsNaN(step) || math.IsInf(step, 0) || step <= 0 {
		return fmt.Errorf("step (%v) must be finite and > 0", step)
	}
	return nil
}

func runMetricsCmd(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	opts := metrics.DefaultSingleChamberReportOptions()
	_, opts.RootDir = chamber.ResolveDeployDir()

	fs := newFlagSet("metrics")
	fs.StringVar(&opts.Namespace, "namespace", "", "Host cluster namespace for the chamber (required)")
	fs.StringVar(&opts.PrometheusURL, "prometheus-url", "", "Optional local Prometheus HTTP URL (e.g. http://127.0.0.1:19090)")
	bindCommonMetricsEpochFlags(fs, commonMetricsEpochTarget{
		workloadNamespace: &opts.WorkloadNamespace,
		queueingStrategy:  &opts.QueueingStrategy,
		startEpoch:        &opts.StartEpoch,
		endEpoch:          &opts.EndEpoch,
		queryEndEpoch:     &opts.QueryEndEpoch,
		step:              &opts.Step,
		jobSetCount:       &opts.JobSetCount,
		totalPods:         &opts.TotalPods,
		countsRequired:    true,
	})
	fs.StringVar(&opts.ClusterSnapshotJSON, "cluster-snapshot-json", "", "Optional JSON snapshot path for Section 5.4 saturation")
	fs.StringVar(&opts.Kubeconfig, "kubeconfig", "", "Optional chamber kubeconfig path for live cluster snapshot fallback")
	fs.StringVar(&opts.JSONOut, "json-out", "", "Optional path to write structured single-chamber JSON metrics report (alias: --metrics-json-out)")
	fs.addAlias("metrics-json-out", "json-out")

	if done, code := parseFlagsStrict(fs, args, stdout, stderr, metricsUsageHeader, 0,
		"namespace", "start-epoch", "end-epoch", "jobset-count", "total-pods"); done {
		return code
	}
	if err := validateMetricsEpochAndStep(opts.StartEpoch, opts.EndEpoch, opts.Step); err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 2
	}
	if _, err := metrics.ResolveQueryEndEpoch(opts.EndEpoch, opts.QueryEndEpoch); err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 2
	}
	if fs.Changed("query-end-epoch") && opts.QueryEndEpoch < 0 {
		fmt.Fprintf(stderr, "ERROR: query_end_epoch (%v) must be >= 0\n", opts.QueryEndEpoch)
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

type mkTargetInputs struct {
	nsPrefix       string
	workers        int
	workloadNS     string
	mgrFlagChanged bool
	mgrNSRaw       string
	workerNSRaw    string
	clusterNames   string
	promURLs       string
	snapJSONs      string
	kubeconfigs    string
}

func resolveMultiKueueTargets(in mkTargetInputs) (string, []metrics.WorkerTarget, error) {
	explicitWorkerNS := splitCSVPreserveEmpty(in.workerNSRaw)
	explicitClusterNames := splitCSVPreserveEmpty(in.clusterNames)
	omitManager := in.mgrFlagChanged && strings.TrimSpace(in.mgrNSRaw) == ""

	var (
		mgrNS       string
		wNS, wNames []string
		err         error
	)
	if explicitWorkerNS != nil {
		wNS, wNames = explicitWorkerNS, explicitClusterNames
		switch {
		case omitManager:
		case in.mgrFlagChanged:
			if mgrNS, err = schema.ValidateDNSLabel(in.mgrNSRaw, "manager namespace"); err != nil {
				return "", nil, err
			}
		default:
			cleanPrefix, pErr := schema.ValidateDNSLabel(in.nsPrefix, "namespace prefix")
			if pErr != nil {
				return "", nil, pErr
			}
			if mgrNS, err = chamber.ManagerChamberNamespace(cleanPrefix); err != nil {
				return "", nil, err
			}
		}
	} else {
		topoMgrNS := ""
		if !omitManager && in.mgrFlagChanged {
			topoMgrNS = in.mgrNSRaw
		}
		topo, tErr := chamber.BuildMultiKueueTopology(chamber.MultiKueueTopologyOptions{
			WorkerCount:        in.workers,
			NamespacePrefix:    in.nsPrefix,
			ManagerNamespace:   topoMgrNS,
			WorkerClusterNames: explicitClusterNames,
			WorkloadNamespace:  in.workloadNS,
		})
		if tErr != nil {
			return "", nil, tErr
		}
		if !omitManager {
			mgrNS = topo.ManagerNamespace
		}
		wNS = make([]string, len(topo.Workers))
		wNames = make([]string, len(topo.Workers))
		for i, w := range topo.Workers {
			wNS[i] = w.ChamberNamespace
			wNames[i] = w.ClusterName
		}
	}

	workerTargets, err := metrics.BuildWorkerTargetsFromArgs(
		wNS, wNames,
		splitCSVPreserveEmpty(in.promURLs),
		splitCSVPreserveEmpty(in.snapJSONs),
		splitCSVPreserveEmpty(in.kubeconfigs),
		nil,
	)
	if err != nil {
		return "", nil, err
	}
	if explicitWorkerNS != nil && mgrNS != "" {
		for _, wt := range workerTargets {
			if wt.ChamberNamespace == mgrNS {
				return "", nil, fmt.Errorf("manager namespace '%s' collides with one of --worker-namespaces", mgrNS)
			}
		}
	}
	return mgrNS, workerTargets, nil
}

func runMultiKueueMetricsCmd(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	_, rootDir := chamber.ResolveDeployDir()
	in := mkTargetInputs{
		nsPrefix: schema.DefaultMultiKueueNamespacePrefix,
		workers:  3,
	}
	collectOpts := metrics.MultiKueueCollectOptions{
		Step:    1.0,
		RootDir: rootDir,
		LogOut:  stdout,
		ErrOut:  stderr,
	}
	reportOpts := metrics.MultiKueueReportOptions{WorkloadNamespace: "ai-lab"}
	mgrPromURL, mgrSnapJSON, mgrKubeconfig := "", "", ""
	var queryEndEpoch *float64

	fs := newFlagSet("multikueue-metrics")
	fs.StringVar(&in.nsPrefix, "namespace-prefix", in.nsPrefix,
		"Chamber namespace prefix used when --worker-namespaces / --manager-namespace are omitted")
	fs.IntVar(&in.workers, "workers", in.workers, "Number of default worker chambers when --worker-namespaces is omitted")
	fs.StringVar(&in.mgrNSRaw, "manager-namespace", "",
		`Host namespace of the MultiKueue management chamber (default: <namespace-prefix>-mgr; pass "" to omit)`)
	fs.StringVar(&in.workerNSRaw, "worker-namespaces", "",
		"Comma-separated worker chamber host namespaces (default: <prefix>-worker-01..NN)")
	fs.StringVar(&in.clusterNames, "worker-cluster-names", "",
		"Comma-separated MultiKueueCluster names matching --worker-namespaces")
	fs.StringVar(&mgrPromURL, "manager-prometheus-url", "", "Optional Prometheus URL for management chamber")
	fs.StringVar(&in.promURLs, "worker-prometheus-urls", "",
		"Optional comma-separated Prometheus URLs matching --worker-namespaces")
	fs.StringVar(&mgrSnapJSON, "manager-snapshot-json", "", "Optional test-end cluster snapshot JSON for management chamber")
	fs.StringVar(&in.snapJSONs, "worker-snapshot-jsons", "",
		"Optional comma-separated test-end cluster snapshot JSON paths for worker chambers")
	fs.StringVar(&mgrKubeconfig, "manager-kubeconfig", "", "Optional kubeconfig path for management KWOK apiserver")
	fs.StringVar(&in.kubeconfigs, "worker-kubeconfigs", "",
		"Optional comma-separated kubeconfig paths for worker KWOK apiservers")
	bindCommonMetricsEpochFlags(fs, commonMetricsEpochTarget{
		workloadNamespace: &reportOpts.WorkloadNamespace,
		queueingStrategy:  &reportOpts.QueueingStrategy,
		startEpoch:        &collectOpts.StartEpoch,
		endEpoch:          &collectOpts.EndEpoch,
		queryEndEpochOpt:  &queryEndEpoch,
		step:              &collectOpts.Step,
		jobSetCount:       &reportOpts.JobSetCount,
		totalPods:         &reportOpts.TotalPods,
	})
	fs.StringVar(&reportOpts.JSONOutPath, "json-out", "", "Optional output path to write full structured MultiKueue report JSON (alias: --metrics-json-out)")
	fs.addAlias("metrics-json-out", "json-out")

	if done, code := parseFlagsStrict(fs, args, stdout, stderr, multiKueueMetricsUsageHeader, 0,
		"start-epoch", "end-epoch"); done {
		return code
	}
	if fs.Changed("worker-namespaces") && strings.TrimSpace(in.workerNSRaw) == "" {
		fmt.Fprintln(stderr, "ERROR: --worker-namespaces cannot be empty; omit the flag to use default worker namespaces.")
		return 2
	}

	in.workloadNS = reportOpts.WorkloadNamespace
	in.mgrFlagChanged = fs.Changed("manager-namespace")
	mgrNS, workerTargets, err := resolveMultiKueueTargets(in)
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 2
	}

	if err := validateMetricsEpochAndStep(collectOpts.StartEpoch, collectOpts.EndEpoch, collectOpts.Step); err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 2
	}
	qEnd, err := metrics.ResolveMultiKueueQueryEndEpoch(collectOpts.EndEpoch, queryEndEpoch)
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 2
	}
	if qEnd < collectOpts.EndEpoch {
		fmt.Fprintf(stderr, "ERROR: query_end_epoch (%v) must be >= end_epoch (%v)\n", qEnd, collectOpts.EndEpoch)
		return 2
	}

	collectOpts.WorkerTargets = workerTargets
	collectOpts.QueryEndEpoch = &qEnd
	reportOpts.ManagerNamespace = mgrNS
	if mgrNS != "" {
		collectOpts.ManagerTarget = &metrics.WorkerTarget{
			ClusterName:      "manager",
			ChamberNamespace: mgrNS,
			PrometheusURL:    mgrPromURL,
			SnapshotJSONPath: mgrSnapJSON,
			KubeconfigPath:   mgrKubeconfig,
		}
	}
	if _, err := metrics.RunMultiKueueReport(ctx, collectOpts, reportOpts, stdout); err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}
	return 0
}
