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

package metrics

import (
	"context"
	"fmt"
	"io"
	"math"
	"strings"
	"time"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
)

// SingleChamberReportOptions configures RunSingleChamberReport (matching kueue_metrics_report.py CLI).
type SingleChamberReportOptions struct {
	Namespace           string
	WorkloadNamespace   string
	QueueingStrategy    string
	PrometheusURL       string
	StartEpoch          float64
	EndEpoch            float64
	QueryEndEpoch       float64
	JobSetCount         int
	TotalPods           int
	Step                float64
	ClusterSnapshotJSON string
	Kubeconfig          string
	RootDir             string

	// Optional programmatic dependencies (used by runners and unit tests).
	HostClient        *k8sclient.HostClient
	HostKubeconfig    string
	PromClientFactory func(ctx context.Context, opts PrometheusClientOptions) PromQuerier
	Snapshot          map[string]any
}

// DefaultSingleChamberReportOptions returns options initialized with CLI defaults.
func DefaultSingleChamberReportOptions() SingleChamberReportOptions {
	return SingleChamberReportOptions{
		WorkloadNamespace: "ai-lab",
		QueueingStrategy:  "StrictFIFO",
		Step:              1.0,
	}
}

func formatUTCSecondISO(epoch float64) string {
	return time.Unix(int64(math.Floor(epoch)), 0).UTC().Format("2006-01-02T15:04:05Z")
}

// RunSingleChamberReport fetches Kueue Prometheus catalog metrics (in exactly 3 queries) plus
// the Section 5.4 cluster snapshot, and writes the complete single-chamber metrics report to out.
func RunSingleChamberReport(ctx context.Context, opts SingleChamberReportOptions, out io.Writer) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if out == nil {
		out = io.Discard
	}

	if math.IsNaN(opts.StartEpoch) || math.IsInf(opts.StartEpoch, 0) ||
		math.IsNaN(opts.EndEpoch) || math.IsInf(opts.EndEpoch, 0) {
		return fmt.Errorf("start_epoch (%v) and end_epoch (%v) must be finite.", opts.StartEpoch, opts.EndEpoch)
	}
	if opts.EndEpoch < opts.StartEpoch {
		return fmt.Errorf("end_epoch (%v) must be >= start_epoch (%v).", opts.EndEpoch, opts.StartEpoch)
	}
	if math.IsNaN(opts.Step) || math.IsInf(opts.Step, 0) || opts.Step <= 0.0 {
		return fmt.Errorf("step (%v) must be > 0.", opts.Step)
	}

	queryEnd, err := ResolveQueryEndEpoch(opts.EndEpoch, opts.QueryEndEpoch)
	if err != nil {
		return err
	}

	workloadNS := opts.WorkloadNamespace
	if workloadNS == "" {
		workloadNS = "ai-lab"
	}
	queueingStrategy := opts.QueueingStrategy
	if queueingStrategy == "" {
		queueingStrategy = "StrictFIFO"
	}

	durationSec := math.Max(0.0, opts.EndEpoch-opts.StartEpoch)
	totalSec := int64(math.RoundToEven(durationSec))
	mins := totalSec / 60
	secs := totalSec % 60

	_, _ = fmt.Fprintln(out, "")
	_, _ = fmt.Fprintln(out, "================================================================================")
	_, _ = fmt.Fprintln(out, "                        KUEUE-OPTIMIZER CHAMBER SUMMARY                         ")
	_, _ = fmt.Fprintln(out, "================================================================================")
	_, _ = fmt.Fprintf(out, "  Chamber Namespace       : %s\n", opts.Namespace)
	_, _ = fmt.Fprintf(out, "  Workload Namespace      : %s\n", workloadNS)
	_, _ = fmt.Fprintf(out, "  Queueing Strategy       : %s\n", queueingStrategy)
	_, _ = fmt.Fprintf(out, "  Start Time (JobSets)    : %s (epoch: %d)\n", formatUTCSecondISO(opts.StartEpoch), int64(opts.StartEpoch))
	_, _ = fmt.Fprintf(out, "  End Time (Completed)    : %s (epoch: %d)\n", formatUTCSecondISO(opts.EndEpoch), int64(opts.EndEpoch))
	_, _ = fmt.Fprintf(out, "  Total Duration          : %.1fs (%dm %02ds)\n", durationSec, mins, secs)
	_, _ = fmt.Fprintf(out, "  Total Workloads/JobSets : %d\n", opts.JobSetCount)
	_, _ = fmt.Fprintf(out, "  Total Pods Executed     : %d\n", opts.TotalPods)
	_, _ = fmt.Fprintln(out, "================================================================================")

	_, _ = fmt.Fprintf(out, "  [1/4] Connecting to Prometheus in namespace '%s'...\n", opts.Namespace)
	probeDefaults := strings.TrimSpace(opts.Namespace) == ""
	clientOpts := PrometheusClientOptions{
		PrometheusURL:     opts.PrometheusURL,
		Namespace:         opts.Namespace,
		ProbeDefaultPorts: &probeDefaults,
		HostClient:        opts.HostClient,
		HostKubeconfig:    opts.HostKubeconfig,
	}
	var client PromQuerier
	if opts.PromClientFactory != nil {
		client = opts.PromClientFactory(ctx, clientOpts)
	} else {
		client = NewPrometheusClient(ctx, clientOpts)
	}
	defer client.Close()

	// Batch-fetch all Kueue & MultiKueue Gauge/Counter range series and Histogram
	// instant series in exactly 3 Prometheus API requests.
	const windowSec = 30.0
	rangeStart := math.Max(0.0, opts.StartEpoch-windowSec)
	baselineTime := math.Max(0.0, opts.StartEpoch-1.0)
	effectiveStep := ComputeEffectiveStep(rangeStart, queryEnd, opts.Step, DefaultMaxQueryRangePoints)
	counterWindowSec := math.Max(windowSec, effectiveStep)
	if counterWindowSec > windowSec {
		rangeStart = math.Max(0.0, opts.StartEpoch-counterWindowSec)
		effectiveStep = ComputeEffectiveStep(rangeStart, queryEnd, opts.Step, DefaultMaxQueryRangePoints)
		counterWindowSec = math.Max(windowSec, effectiveStep)
	}
	if effectiveStep > opts.Step {
		_, _ = fmt.Fprintf(
			out,
			"  Note: Auto-scaled query step from %gs to %gs for %.0fs window (Prometheus 11,000-point limit).\n",
			opts.Step, effectiveStep, queryEnd-rangeStart,
		)
	}

	rangeExpr, endInstantExpr, startHistExpr := BuildCatalogPromQLSelectors(KueueMetricsCatalog)
	_, _ = fmt.Fprintln(out, "  [2/4] Fetching Gauge & Counter time-series from Prometheus...")
	allRangeSeries, err := client.QueryRange(ctx, rangeExpr, rangeStart, queryEnd, effectiveStep)
	if err != nil {
		return err
	}
	rangeByName := IndexSeriesByName(allRangeSeries)

	_, _ = fmt.Fprintln(out, "  [3/4] Fetching Histogram buckets & counts from Prometheus...")
	endInstantSeries, err := client.QueryInstant(ctx, endInstantExpr, queryEnd)
	if err != nil {
		return err
	}
	var endHistSeries []Series
	var endCounterSeries []Series
	for _, s := range endInstantSeries {
		mname := s.Metric["__name__"]
		if strings.HasSuffix(mname, "_bucket") || strings.HasSuffix(mname, "_sum") || strings.HasSuffix(mname, "_count") {
			endHistSeries = append(endHistSeries, s)
		} else if strings.HasSuffix(mname, "_total") {
			endCounterSeries = append(endCounterSeries, s)
		}
	}
	endHistByName := IndexSeriesByName(endHistSeries)
	MergeInstantCounterSamples(rangeByName, endCounterSeries)

	startHistSeries, err := client.QueryInstant(ctx, startHistExpr, baselineTime)
	if err != nil {
		return err
	}
	startHistByName := IndexSeriesByName(startHistSeries)

	_, _ = fmt.Fprintf(
		out,
		"  [4/4] Computing P50 / P90 / P99 / AVG / MAX across %d catalog metrics...\n",
		len(KueueMetricsCatalog),
	)

	endEpochPtr := opts.EndEpoch
	observedGaugeTS := ExtractObservedGaugeTimestamps(rangeByName, opts.StartEpoch, &endEpochPtr)
	var gaugeRows [][]string
	var counterRows [][]string
	var histogramRows [][]string
	var histogramResetWarnings []string
	var unrecordedMetrics [][]string

	for _, spec := range KueueMetricsCatalog {
		switch spec.MetricType {
		case MetricTypeGauge:
			res := ReportGauge(rangeByName[spec.Name], opts.StartEpoch, &endEpochPtr, effectiveStep, spec.Name, observedGaugeTS)
			if len(res) == 0 {
				unrecordedMetrics = append(unrecordedMetrics, []string{spec.Section, spec.Name, string(spec.MetricType)})
			}
			for _, r := range res {
				gaugeRows = append(gaugeRows, []string{spec.Section, spec.Name, r.Labels, r.P50, r.P90, r.P99, r.Avg})
			}

		case MetricTypeCounter:
			res := ReportCounter(rangeByName[spec.Name], opts.StartEpoch, queryEnd, effectiveStep, counterWindowSec)
			if len(res) == 0 {
				unrecordedMetrics = append(unrecordedMetrics, []string{spec.Section, spec.Name, string(spec.MetricType)})
			}
			for _, r := range res {
				counterRows = append(counterRows, []string{spec.Section, spec.Name, r.Labels, r.P50, r.P90, r.P99, r.Avg, r.TotalInc})
			}

		case MetricTypeHistogram:
			res := ReportHistogram(endHistByName, startHistByName, spec, &histogramResetWarnings)
			if len(res) == 0 {
				unrecordedMetrics = append(unrecordedMetrics, []string{spec.Section, spec.Name, string(spec.MetricType)})
			}
			for _, r := range res {
				histogramRows = append(histogramRows, []string{
					spec.Section, spec.Name, r.Labels, r.P50, r.P90, r.Max, r.Avg, r.Count, r.PopulatedBuckets,
				})
			}
		}
	}

	_, _ = fmt.Fprintln(out, "")
	_, _ = fmt.Fprintln(out, "=== 1. Kueue Gauge Metrics (P50, P90, P99, AVG over demo run) ===")
	_, _ = fmt.Fprintln(out, "    Ref: https://kueue.sigs.k8s.io/docs/reference/metrics/")
	_, _ = fmt.Fprintln(out, "")
	if len(gaugeRows) > 0 {
		PrintTable(out, []string{"SECTION", "METRIC (GAUGE)", "LABELS", "P50", "P90", "P99", "AVG"}, gaugeRows, MaxTerminalWidth)
	} else {
		_, _ = fmt.Fprintln(out, "  (No gauge samples recorded)")
	}

	counterWinLbl := fmt.Sprintf("%gs", counterWindowSec)
	_, _ = fmt.Fprintln(out, "")
	_, _ = fmt.Fprintf(out, "=== 2. Kueue Counter Metrics (P50, P90, P99, AVG of %s-window increase) ===\n", counterWinLbl)
	_, _ = fmt.Fprintln(out, "    Ref: https://kueue.sigs.k8s.io/docs/reference/metrics/")
	_, _ = fmt.Fprintln(out, "")
	if len(counterRows) > 0 {
		PrintTable(
			out,
			[]string{
				"SECTION",
				"METRIC (COUNTER)",
				"LABELS",
				fmt.Sprintf("P50(%s)", counterWinLbl),
				fmt.Sprintf("P90(%s)", counterWinLbl),
				fmt.Sprintf("P99(%s)", counterWinLbl),
				fmt.Sprintf("AVG(%s)", counterWinLbl),
				"TOTAL_INC",
			},
			counterRows,
			MaxTerminalWidth,
		)
	} else {
		_, _ = fmt.Fprintln(out, "  (No counter samples recorded)")
	}

	_, _ = fmt.Fprintln(out, "")
	_, _ = fmt.Fprintln(out, "=== 3. Kueue Histogram Metrics (P50, P90, MAX, AVG, COUNT, Bucket Distribution) ===")
	_, _ = fmt.Fprintln(out, "    Ref: https://kueue.sigs.k8s.io/docs/reference/metrics/")
	if len(histogramResetWarnings) > 0 {
		_, _ = fmt.Fprintln(out, FormatHistogramResetWarning(histogramResetWarnings, "histogram series"))
	}
	_, _ = fmt.Fprintln(out, "")
	if len(histogramRows) > 0 {
		PrintTable(
			out,
			[]string{"SECTION", "METRIC (HISTOGRAM)", "LABELS", "P50", "P90", "MAX", "AVG", "COUNT", "POPULATED_BUCKETS"},
			histogramRows,
			MaxTerminalWidth,
		)
	} else {
		_, _ = fmt.Fprintln(out, "  (No histogram observations recorded)")
	}

	if len(unrecordedMetrics) > 0 {
		_, _ = fmt.Fprintln(out, "")
		_, _ = fmt.Fprintln(out, "=== 4. Catalog Metrics Not Emitted in This Run (Inactive Features / Zero Events) ===")
		PrintTable(out, []string{"SECTION", "METRIC", "TYPE"}, unrecordedMetrics, MaxTerminalWidth)
	}

	quotaUtilRows := ReportAggregatedQuotaUtilization(rangeByName, opts.StartEpoch, &endEpochPtr)
	var waitTimeResetWarnings []string
	waitTimePrioRows := ReportAggregatedWaitTimeByPriority(
		endHistByName,
		startHistByName,
		"kueue_admission_wait_time_seconds",
		&waitTimeResetWarnings,
	)
	evictSummaryRows, evictBreakdownRows := ReportAggregatedEvictionsAndReclaims(rangeByName, opts.StartEpoch)

	clusterSnapshot := opts.Snapshot
	if clusterSnapshot == nil {
		clusterSnapshot = LoadOrFetchClusterSnapshot(
			ctx,
			opts.ClusterSnapshotJSON,
			opts.Namespace,
			opts.Kubeconfig,
			opts.RootDir,
		)
	}
	effSatRows, effSatSubtitle := ComputeEffectiveClusterSaturation(clusterSnapshot, opts.StartEpoch, opts.EndEpoch)

	_, _ = fmt.Fprintln(out, "")
	_, _ = fmt.Fprintln(out, "================================================================================")
	_, _ = fmt.Fprintln(out, "                        AGGREGATED KUEUE METRICS SUMMARY                        ")
	_, _ = fmt.Fprintln(out, "================================================================================")

	_, _ = fmt.Fprintln(out, "")
	_, _ = fmt.Fprintln(out, "=== 5.1 ClusterQueue & Cohort Quota Utilization per Resource Type (P50, P90, P99, AVG) ===")
	_, _ = fmt.Fprintln(out, "")
	if len(quotaUtilRows) > 0 {
		PrintTable(
			out,
			[]string{"QUOTA SCOPE", "RESOURCE", "P50", "P90", "P99", "AVG", "AVG USED / QUOTA"},
			quotaUtilRows,
			MaxTerminalWidth,
		)
	} else {
		_, _ = fmt.Fprintln(out, "  (No ClusterQueue or Cohort quota series recorded)")
	}

	_, _ = fmt.Fprintln(out, "")
	_, _ = fmt.Fprintln(out, "=== 5.2 Wait Time Across All ClusterQueues per Workload Priority (P50, P90, P99, AVG) ===")
	_, _ = fmt.Fprintln(out, "    Note: ADMISSIONS counts every admission observation (including re-admissions after preemption/eviction), not unique workloads.")
	if len(waitTimeResetWarnings) > 0 {
		_, _ = fmt.Fprintln(out, FormatHistogramResetWarning(waitTimeResetWarnings, "priority series"))
	}
	_, _ = fmt.Fprintln(out, "")
	if len(waitTimePrioRows) > 0 {
		PrintTable(out, []string{"PRIORITY CLASS", "P50", "P90", "P99", "AVG", "ADMISSIONS"}, waitTimePrioRows, MaxTerminalWidth)
	} else {
		_, _ = fmt.Fprintln(out, "  (No admission wait time observations recorded)")
	}

	_, _ = fmt.Fprintln(out, "")
	_, _ = fmt.Fprintln(out, "=== 5.3 Total Evictions and Reclaims ===")
	_, _ = fmt.Fprintln(out, "")
	PrintTable(out, []string{"CATEGORY", "METRIC", "TOTAL", "DETAILS"}, evictSummaryRows, MaxTerminalWidth)
	if len(evictBreakdownRows) > 0 {
		_, _ = fmt.Fprintln(out, "")
		PrintTable(out, []string{"BREAKDOWN TYPE", "LABELS", "COUNT"}, evictBreakdownRows, MaxTerminalWidth)
	}

	_, _ = fmt.Fprintln(out, "")
	_, _ = fmt.Fprintln(out, "=== 5.4 Effective Uninterrupted Cluster Saturation ===")
	if effSatSubtitle != "" {
		_, _ = fmt.Fprintln(out, effSatSubtitle)
	}
	_, _ = fmt.Fprintln(out, "")
	if len(effSatRows) > 0 {
		PrintTable(out, SaturationTableHeaders, effSatRows, MaxTerminalWidth)
	} else {
		_, _ = fmt.Fprintln(out, "  (No live cluster Node/Workload snapshot available to compute effective saturation)")
	}

	_, _ = fmt.Fprintln(out, "================================================================================")
	return nil
}
