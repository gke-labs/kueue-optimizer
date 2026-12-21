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
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
)

// SingleChamberReportOptions configures RunSingleChamberReport for single-chamber metrics reporting.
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
	JSONOut             string

	// Optional control-plane fidelity & header diagnostic context supplied by testrunner.
	Speedup              float64
	ScrapedAdmissions    int
	ScrapedSpanSec       float64
	PlacementWarnings    []string
	StrippedFeatureGates []string

	// Optional programmatic dependencies (used by runners and unit tests).
	HostClient        *k8sclient.HostClient
	HostKubeconfig    string
	PromClientFactory func(ctx context.Context, opts PrometheusClientOptions) PromQuerier
	Snapshot          *k8sclient.ClusterSnapshot
}

// SingleChamberReportMetadata holds top-level run metadata in single-chamber JSON reports.
type SingleChamberReportMetadata struct {
	ChamberNamespace     string   `json:"chamberNamespace"`
	WorkloadNamespace    string   `json:"workloadNamespace"`
	QueueingStrategy     string   `json:"queueingStrategy"`
	StartEpoch           float64  `json:"startEpoch"`
	EndEpoch             float64  `json:"endEpoch"`
	QueryEndEpoch        float64  `json:"queryEndEpoch"`
	DurationSec          float64  `json:"durationSec"`
	StepSec              float64  `json:"stepSec"`
	JobSetCount          int      `json:"jobsetCount"`
	TotalPods            int      `json:"totalPods"`
	PlacementWarnings    []string `json:"placementWarnings,omitempty"`
	StrippedFeatureGates []string `json:"strippedFeatureGates,omitempty"`
}

// SingleChamberReport holds the structured single-chamber metrics report written when JSONOut is set.
type SingleChamberReport struct {
	Metadata           SingleChamberReportMetadata `json:"metadata"`
	Diagnostics        *ControlPlaneDiagnostics    `json:"diagnostics,omitempty"`
	GaugeRows          [][]string                  `json:"gaugeRows"`
	CounterRows        [][]string                  `json:"counterRows"`
	HistogramRows      [][]string                  `json:"histogramRows"`
	UnrecordedMetrics  [][]string                  `json:"unrecordedMetrics"`
	QuotaRows          [][]string                  `json:"quotaRows"`
	Fairness           FairnessSummary             `json:"fairness"`
	WaitTimeByPriority [][]string                  `json:"waitTimeByPriority"`
	ExactWaitTimes     *ExactWorkloadWaitSummary   `json:"exactWaitTimes,omitempty"`
	Starvation         *StarvationSummary          `json:"starvation,omitempty"`
	EvictionsSummary   [][]string                  `json:"evictionsSummary"`
	EvictionsBreakdown [][]string                  `json:"evictionsBreakdown"`
	SaturationRows     [][]string                  `json:"saturationRows"`
	SaturationSubtitle string                      `json:"saturationSubtitle"`
	Warnings           []string                    `json:"warnings"`
}

// DefaultSingleChamberReportOptions returns options initialized with CLI defaults.
func DefaultSingleChamberReportOptions() SingleChamberReportOptions {
	return SingleChamberReportOptions{
		WorkloadNamespace: "ai-lab",
		QueueingStrategy:  "StrictFIFO",
		Step:              1.0,
	}
}

// WriteSingleChamberReportJSON writes report as pretty-printed JSON (2-space indent) to path,
// creating parent directories as needed.
func WriteSingleChamberReportJSON(path string, report *SingleChamberReport) error {
	if strings.TrimSpace(path) == "" {
		return fmt.Errorf("JSON output path must be non-empty")
	}
	if dir := filepath.Dir(path); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return fmt.Errorf("create output directory %q: %w", dir, err)
		}
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(report); err != nil {
		return fmt.Errorf("marshal single-chamber report JSON: %w", err)
	}
	if err := os.WriteFile(path, buf.Bytes(), 0o644); err != nil {
		return fmt.Errorf("write single-chamber report JSON %q: %w", path, err)
	}
	return nil
}

// RunSingleChamberReport fetches Kueue Prometheus catalog metrics (in exactly 3 queries) plus
// the Section 5.4 cluster snapshot, writes the complete single-chamber metrics report to out,
// and optionally writes a structured JSON report when opts.JSONOut is non-empty.
func RunSingleChamberReport(ctx context.Context, opts SingleChamberReportOptions, out io.Writer) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if out == nil {
		out = io.Discard
	}

	if err := validateEpochAndStep(opts.StartEpoch, opts.EndEpoch, opts.Step); err != nil {
		return err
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
	if len(opts.StrippedFeatureGates) > 0 {
		_, _ = fmt.Fprintf(out, "  WARNING Stripped Gates  : %s\n", strings.Join(opts.StrippedFeatureGates, "; "))
	}
	for _, w := range opts.PlacementWarnings {
		_, _ = fmt.Fprintf(out, "  WARNING Placement       : %s\n", w)
	}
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
	client := openPromClient(ctx, opts.PromClientFactory, clientOpts)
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
			"  Note: Auto-scaled query step from %.6gs to %.6gs for %.0fs window (Prometheus 11,000-point limit).\n",
			opts.Step, effectiveStep, queryEnd-rangeStart,
		)
	}

	rangeExpr, endInstantExpr, startHistExpr := BuildCatalogPromQLSelectors(KueueMetricsCatalog)
	_, _ = fmt.Fprintln(out, "  [2/4] Fetching Gauge & Counter time-series from Prometheus...")
	allRangeSeries, actualStep, promRangeNotes, err := QueryCatalogRangeWithFallback(
		ctx, client, KueueMetricsCatalog, rangeExpr, rangeStart, queryEnd, effectiveStep, out,
	)
	if err != nil {
		return err
	}
	if actualStep > effectiveStep {
		effectiveStep = actualStep
		counterWindowSec = math.Max(windowSec, effectiveStep)
	}
	rangeByName := IndexSeriesByName(allRangeSeries)

	_, _ = fmt.Fprintln(out, "  [3/4] Fetching Histogram buckets & counts from Prometheus...")
	endInstantSeries, err := client.QueryInstant(ctx, augmentInstantSelectorWithControlPlaneDiagnostics(endInstantExpr), queryEnd)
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

	startHistSeries, err := client.QueryInstant(ctx, augmentInstantSelectorWithControlPlaneDiagnostics(startHistExpr), baselineTime)
	if err != nil {
		return err
	}
	startHistByName := IndexSeriesByName(startHistSeries)

	cpDiag := ComputeControlPlaneDiagnostics(
		startHistByName,
		endHistByName,
		durationSec,
		opts.ScrapedAdmissions,
		opts.ScrapedSpanSec,
		opts.Speedup,
	)
	if cpDiag.HasData() || len(cpDiag.Warnings) > 0 {
		for _, ln := range FormatControlPlaneDiagnosticsLines(cpDiag) {
			_, _ = fmt.Fprintln(out, ln)
		}
		for _, w := range cpDiag.Warnings {
			_, _ = fmt.Fprintf(out, "  WARNING Control Plane   : %s\n", w)
		}
	}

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
			res := ReportCounterWithQueryEnd(rangeByName[spec.Name], opts.StartEpoch, opts.EndEpoch, queryEnd, effectiveStep, counterWindowSec)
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
	_, _ = fmt.Fprintln(out, "=== 1. Kueue Gauge Metrics (P50, P90, P99, AVG over eval window) ===")
	_, _ = fmt.Fprintln(out, "    Ref: https://kueue.sigs.k8s.io/docs/reference/metrics/")
	_, _ = fmt.Fprintln(out, "")
	if len(gaugeRows) > 0 {
		PrintTable(out, []string{"SECTION", "METRIC (GAUGE)", "LABELS", "P50", "P90", "P99", "AVG"}, gaugeRows, MaxTerminalWidth)
	} else {
		_, _ = fmt.Fprintln(out, "  (No gauge samples recorded)")
	}

	counterWinLbl := fmt.Sprintf("%.6gs", counterWindowSec)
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
	_, _ = fmt.Fprintln(out, "=== 3. Kueue Histogram Metrics (P50, P90, MAX_BOUND, AVG, COUNT, Bucket Distribution) ===")
	_, _ = fmt.Fprintln(out, "    Ref: https://kueue.sigs.k8s.io/docs/reference/metrics/")
	_, _ = fmt.Fprintln(out, "    Note: MAX_BOUND is the upper populated Prometheus histogram bucket bound (<=Xs or >max_le), not an exact sample maximum.")
	if len(histogramResetWarnings) > 0 {
		_, _ = fmt.Fprintln(out, FormatHistogramResetWarning(histogramResetWarnings, "histogram series"))
	}
	_, _ = fmt.Fprintln(out, "")
	if len(histogramRows) > 0 {
		PrintTable(
			out,
			[]string{"SECTION", "METRIC (HISTOGRAM)", "LABELS", "P50", "P90", "MAX_BOUND", "AVG", "COUNT", "POPULATED_BUCKETS"},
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

	clusterSnapshot := opts.Snapshot
	var snapshotErr error
	if clusterSnapshot == nil {
		clusterSnapshot, snapshotErr = loadOrFetchClusterSnapshotWithError(
			ctx,
			opts.ClusterSnapshotJSON,
			opts.Namespace,
			opts.Kubeconfig,
			opts.RootDir,
		)
	}
	priorityValues := ExtractPriorityClassValues(clusterSnapshot)

	quotaUtilRows, fairness := ReportAggregatedQuotaUtilizationWithFairness(rangeByName, opts.StartEpoch, &endEpochPtr)
	var waitTimeResetWarnings []string
	waitTimePrioRows := ReportAggregatedWaitTimeByPriorityWithValues(
		endHistByName,
		startHistByName,
		"kueue_admission_wait_time_seconds",
		priorityValues,
		&waitTimeResetWarnings,
	)
	exactWait := ComputeExactWorkloadWaitTimes(clusterSnapshot, opts.StartEpoch, opts.EndEpoch)
	exactWaitRows := FormatExactWaitTimeRows(exactWait)

	evictSummaryRows, evictBreakdownRows := ReportAggregatedEvictionsAndReclaimsInWindow(rangeByName, opts.StartEpoch, queryEnd)

	var effSatRows [][]string
	var effSatSubtitle string
	if evalDur, ok := validEvalWindow(opts.StartEpoch, opts.EndEpoch); ok {
		if comp := ComputeSaturationComponents(clusterSnapshot, opts.StartEpoch, opts.EndEpoch); comp != nil {
			effSatRows, effSatSubtitle = FormatSaturationReport(comp.CapResSec, comp.AvgCap, comp.Acc, evalDur)
		}
	}
	starvation := ComputeStarvationSummary(clusterSnapshot, opts.StartEpoch, opts.EndEpoch)

	_, _ = fmt.Fprintln(out, "")
	_, _ = fmt.Fprintln(out, "================================================================================")
	_, _ = fmt.Fprintln(out, "                        AGGREGATED KUEUE METRICS SUMMARY                        ")
	_, _ = fmt.Fprintln(out, "================================================================================")

	_, _ = fmt.Fprintln(out, "")
	_, _ = fmt.Fprintln(out, "=== 5.1 ClusterQueue & Cohort Quota Utilization per Resource Type (P50, P90, P99, AVG, MAX) ===")
	_, _ = fmt.Fprintln(out, "    Note: ClusterQueue rows measure admitted usage (kueue_cluster_queue_resource_usage, falling back to reservation if absent); Cohort rows measure subtree reservations (kueue_cohort_subtree_resource_reservations / kueue_cluster_queue_resource_reservation).")
	_, _ = fmt.Fprintln(out, "")
	if len(quotaUtilRows) > 0 {
		PrintTable(out, quotaTableHeaders, quotaUtilRows, MaxTerminalWidth)
		if len(fairness.ByResource) > 0 {
			parts := make([]string, len(fairness.ByResource))
			for i, rf := range fairness.ByResource {
				parts[i] = fmt.Sprintf("%s=%.4f (n=%d)", rf.Resource, rf.JainFairnessIndex, rf.ActiveCQCount)
			}
			_, _ = fmt.Fprintf(out, "    Jain's Fairness Index (equal-weight utilization ratio across nominal-quota CQs with demand): %s\n", strings.Join(parts, ", "))
		}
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
		PrintTable(out, waitTimePriorityHeaders, waitTimePrioRows, MaxTerminalWidth)
	} else {
		_, _ = fmt.Fprintln(out, "  (No admission wait time observations recorded)")
	}
	if len(exactWaitRows) > 0 || (exactWait != nil && (exactWait.ExcludedPreemptedCount > 0 || exactWait.ExcludedNotAdmittedCount > 0)) {
		_, _ = fmt.Fprintln(out, "")
		_, _ = fmt.Fprintln(out, "  -- 5.2b. First-Admission Wait Time from ClusterSnapshot Workloads (CreationTimestamp -> Admitted, 1s granularity) --")
		if exactWait != nil && (exactWait.ExcludedPreemptedCount > 0 || exactWait.ExcludedNotAdmittedCount > 0) {
			_, _ = fmt.Fprintf(
				out,
				"    Note: Unpreempted first-admission workloads only (excluded: %d preempted/re-admitted whose Admitted timestamp was overwritten, %d not currently admitted).\n",
				exactWait.ExcludedPreemptedCount,
				exactWait.ExcludedNotAdmittedCount,
			)
		} else {
			_, _ = fmt.Fprintln(out, "    Note: Unpreempted first-admission workloads only (1s RFC3339 timestamp granularity).")
		}
		if len(exactWaitRows) > 0 {
			PrintTable(out, exactWaitTimeHeaders, exactWaitRows, MaxTerminalWidth)
		} else {
			_, _ = fmt.Fprintln(out, "  (No unpreempted first-admission workloads in window)")
		}
	}

	_, _ = fmt.Fprintln(out, "")
	_, _ = fmt.Fprintln(out, "=== 5.3 Total Evictions and Reclaims ===")
	_, _ = fmt.Fprintln(out, "")
	PrintTable(out, evictionsSummaryHeaders, evictSummaryRows, MaxTerminalWidth)
	if len(evictBreakdownRows) > 0 {
		_, _ = fmt.Fprintln(out, "")
		PrintTable(out, evictionsBreakdownHeaders, evictBreakdownRows, MaxTerminalWidth)
	}

	_, _ = fmt.Fprintln(out, "")
	_, _ = fmt.Fprintln(out, "=== 5.4 Effective Uninterrupted Cluster Saturation ===")
	if snapshotErr != nil {
		_, _ = fmt.Fprintf(out, "    WARNING: Failed to capture live cluster snapshot: %s\n", sanitizeErrorSummary(snapshotErr.Error(), 180))
	}
	if effSatSubtitle != "" {
		_, _ = fmt.Fprintln(out, effSatSubtitle)
	}
	if starvation != nil {
		_, _ = fmt.Fprintf(
			out,
			"    Starvation: UnadmittedCount=%d, MaxUnadmittedWaitSec=%.1fs\n",
			starvation.UnadmittedCount,
			starvation.MaxUnadmittedWaitSec,
		)
	}
	_, _ = fmt.Fprintln(out, "")
	if len(effSatRows) > 0 {
		PrintTable(out, SaturationTableHeaders, effSatRows, MaxTerminalWidth)
	} else {
		_, _ = fmt.Fprintln(out, "  (No live cluster Node/Workload snapshot available to compute effective saturation)")
	}

	_, _ = fmt.Fprintln(out, "================================================================================")

	if strings.TrimSpace(opts.JSONOut) != "" {
		// Keep report.Warnings scoped to metrics-collection, snapshot, reset, and
		// feature-gate integrity issues. Advisory host-environment notices
		// (PlacementWarnings and cpDiag.Warnings) are printed in the header and
		// preserved in metadata.placementWarnings / diagnostics.warnings so
		// single-node or CI clusters (e.g. kind) do not falsely fail functional
		// verification on unavoidable host co-location or runner CPU noise.
		warnings := make([]string, 0, len(promRangeNotes)+len(opts.StrippedFeatureGates)+len(histogramResetWarnings)+len(waitTimeResetWarnings)+1)
		warnings = append(warnings, promRangeNotes...)
		if len(opts.StrippedFeatureGates) > 0 {
			warnings = append(warnings, "Stripped feature gates: "+strings.Join(opts.StrippedFeatureGates, "; "))
		}
		if snapshotErr != nil {
			warnings = append(warnings, fmt.Sprintf("Failed to capture live cluster snapshot: %s", sanitizeErrorSummary(snapshotErr.Error(), 180)))
		}
		if len(histogramResetWarnings) > 0 {
			warnings = append(warnings, strings.TrimSpace(FormatHistogramResetWarning(histogramResetWarnings, "histogram series")))
		}
		if len(waitTimeResetWarnings) > 0 {
			warnings = append(warnings, strings.TrimSpace(FormatHistogramResetWarning(waitTimeResetWarnings, "priority series")))
		}
		fairnessByRes := fairness.ByResource
		if fairnessByRes == nil {
			fairnessByRes = []ResourceFairness{}
		}
		var diagOut *ControlPlaneDiagnostics
		if cpDiag.HasData() || len(cpDiag.Warnings) > 0 {
			diagOut = cpDiag
		}
		report := &SingleChamberReport{
			Metadata: SingleChamberReportMetadata{
				ChamberNamespace:     opts.Namespace,
				WorkloadNamespace:    workloadNS,
				QueueingStrategy:     queueingStrategy,
				StartEpoch:           opts.StartEpoch,
				EndEpoch:             opts.EndEpoch,
				QueryEndEpoch:        queryEnd,
				DurationSec:          durationSec,
				StepSec:              effectiveStep,
				JobSetCount:          opts.JobSetCount,
				TotalPods:            opts.TotalPods,
				PlacementWarnings:    opts.PlacementWarnings,
				StrippedFeatureGates: opts.StrippedFeatureGates,
			},
			Diagnostics:        diagOut,
			GaugeRows:          nonNilRows(gaugeRows),
			CounterRows:        nonNilRows(counterRows),
			HistogramRows:      nonNilRows(histogramRows),
			UnrecordedMetrics:  nonNilRows(unrecordedMetrics),
			QuotaRows:          nonNilRows(quotaUtilRows),
			Fairness:           FairnessSummary{ByResource: fairnessByRes},
			WaitTimeByPriority: nonNilRows(waitTimePrioRows),
			ExactWaitTimes:     exactWait,
			Starvation:         starvation,
			EvictionsSummary:   nonNilRows(evictSummaryRows),
			EvictionsBreakdown: nonNilRows(evictBreakdownRows),
			SaturationRows:     nonNilRows(effSatRows),
			SaturationSubtitle: effSatSubtitle,
			Warnings:           warnings,
		}
		if err := WriteSingleChamberReportJSON(opts.JSONOut, report); err != nil {
			return err
		}
		_, _ = fmt.Fprintf(out, "Wrote single-chamber metrics JSON to %s\n", opts.JSONOut)
	}

	return nil
}
