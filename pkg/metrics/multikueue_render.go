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

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// MultiKueueReportMetadata holds top-level metadata in the MultiKueue JSON report schema.
type MultiKueueReportMetadata struct {
	ManagerNamespace     string            `json:"managerNamespace"`
	WorkerNamespaces     map[string]string `json:"workerNamespaces"`
	WorkloadNamespace    string            `json:"workloadNamespace"`
	QueueingStrategy     string            `json:"queueingStrategy"`
	WorkerCount          int               `json:"workerCount"`
	JobSetCount          int               `json:"jobsetCount"`
	TotalPods            int               `json:"totalPods"`
	StartEpoch           float64           `json:"startEpoch"`
	EndEpoch             float64           `json:"endEpoch"`
	QueryEndEpoch        float64           `json:"queryEndEpoch"`
	DurationSec          float64           `json:"durationSec"`
	StepSec              float64           `json:"stepSec"`
	PlacementWarnings    []string          `json:"placementWarnings,omitempty"`
	StrippedFeatureGates []string          `json:"strippedFeatureGates,omitempty"`
	CollectionWarnings   []string          `json:"collectionWarnings"`
}

// MultiKueueReport holds the structured JSON output schema for MultiKueue metrics reports (`--json-out`).
type MultiKueueReport struct {
	Metadata                  MultiKueueReportMetadata `json:"metadata"`
	DispatchRows              [][]string               `json:"dispatchRows"`
	DispatchSummary           DispatchSummary          `json:"dispatchSummary"`
	QuotaRows                 [][]string               `json:"quotaRows"`
	ManagerQuotaRows          [][]string               `json:"managerQuotaRows"`
	Latencies                 MultiKueueLatencies      `json:"latencies"`
	EvictionsSummary          [][]string               `json:"evictionsSummary"`
	EvictionsBreakdown        [][]string               `json:"evictionsBreakdown"`
	PerWorkerEvictions        [][]string               `json:"perWorkerEvictions"`
	ManagerEvictionsSummary   [][]string               `json:"managerEvictionsSummary"`
	ManagerEvictionsBreakdown [][]string               `json:"managerEvictionsBreakdown"`
	Saturation                FleetSaturationReport    `json:"saturation"`
}

// MultiKueueReportOptions configures ComputeMultiKueueReport and RunMultiKueueReport.
type MultiKueueReportOptions struct {
	ManagerNamespace     string
	WorkloadNamespace    string
	QueueingStrategy     string
	JobSetCount          int
	TotalPods            int
	JSONOutPath          string
	PlacementWarnings    []string
	StrippedFeatureGates []string
}

// DefaultMultiKueueReportOptions returns options initialized with CLI defaults.
func DefaultMultiKueueReportOptions() MultiKueueReportOptions {
	return MultiKueueReportOptions{
		WorkloadNamespace: "ai-lab",
	}
}

func nonNilRows(rows [][]string) [][]string {
	if rows == nil {
		return [][]string{}
	}
	return rows
}

// ComputeMultiKueueReport computes all MultiKueue fleet & per-worker statistics into a MultiKueueReport.
func ComputeMultiKueueReport(bundle *MultiKueueMetricsBundle, opts MultiKueueReportOptions) *MultiKueueReport {
	dispatchRows, dispatchSummary := AggregateMultiKueueDispatchAndLoadBalance(bundle)
	quotaRows := AggregateWorkerQuotaUtilization(bundle)
	latencies := AggregateWorkerAndManagerLatencies(bundle)
	evictSummary, evictBreakdown, perWorkerEvict := AggregateWorkerEvictionsAndReclaims(bundle)
	mgrQuotaRows, mgrEvictSummary, mgrEvictBreakdown := AggregateManagerQuotaAndEvictions(bundle)
	saturation := AggregateFleetSaturation(bundle)

	collectionWarnings := make([]string, 0)
	if bundle.Manager != nil && bundle.Manager.PrometheusError != "" {
		collectionWarnings = append(collectionWarnings, fmt.Sprintf(
			"Prometheus data for '%s' (%s) is missing or partial: %s",
			bundle.Manager.Name, bundle.Manager.Namespace, sanitizeErrorSummary(bundle.Manager.PrometheusError, 180),
		))
	}
	for _, wName := range schema.SortedKeys(bundle.Workers) {
		p := bundle.Workers[wName]
		if p != nil && p.PrometheusError != "" {
			collectionWarnings = append(collectionWarnings, fmt.Sprintf(
				"Prometheus data for '%s' (%s) is missing or partial: %s",
				p.Name, p.Namespace, sanitizeErrorSummary(p.PrometheusError, 180),
			))
		}
	}
	collectionWarnings = append(collectionWarnings, saturation.Warnings...)
	if len(opts.StrippedFeatureGates) > 0 {
		collectionWarnings = append(collectionWarnings, "Stripped feature gates: "+strings.Join(opts.StrippedFeatureGates, "; "))
	}

	mgrNS := opts.ManagerNamespace
	if mgrNS == "" && bundle.Manager != nil {
		mgrNS = bundle.Manager.Namespace
	}
	workerNSMap := make(map[string]string, len(bundle.Workers))
	for _, wName := range schema.SortedKeys(bundle.Workers) {
		workerNSMap[wName] = bundle.Workers[wName].Namespace
	}

	evalDur, _ := validEvalWindow(bundle.StartEpoch, bundle.EndEpoch)
	return &MultiKueueReport{
		Metadata: MultiKueueReportMetadata{
			ManagerNamespace:     mgrNS,
			WorkerNamespaces:     workerNSMap,
			WorkloadNamespace:    opts.WorkloadNamespace,
			QueueingStrategy:     opts.QueueingStrategy,
			WorkerCount:          len(bundle.Workers),
			JobSetCount:          opts.JobSetCount,
			TotalPods:            opts.TotalPods,
			StartEpoch:           bundle.StartEpoch,
			EndEpoch:             bundle.EndEpoch,
			QueryEndEpoch:        bundle.QueryEndEpoch,
			DurationSec:          evalDur,
			StepSec:              bundle.Step,
			PlacementWarnings:    opts.PlacementWarnings,
			StrippedFeatureGates: opts.StrippedFeatureGates,
			CollectionWarnings:   collectionWarnings,
		},
		DispatchRows:              nonNilRows(dispatchRows),
		DispatchSummary:           dispatchSummary,
		QuotaRows:                 nonNilRows(quotaRows),
		ManagerQuotaRows:          nonNilRows(mgrQuotaRows),
		Latencies:                 latencies,
		EvictionsSummary:          nonNilRows(evictSummary),
		EvictionsBreakdown:        nonNilRows(evictBreakdown),
		PerWorkerEvictions:        nonNilRows(perWorkerEvict),
		ManagerEvictionsSummary:   nonNilRows(mgrEvictSummary),
		ManagerEvictionsBreakdown: nonNilRows(mgrEvictBreakdown),
		Saturation:                saturation,
	}
}

// PrintMultiKueueReport writes the formatted MultiKueue fleet & worker statistics report to out.
func PrintMultiKueueReport(out io.Writer, report *MultiKueueReport) {
	if out == nil || report == nil {
		return
	}
	meta := report.Metadata
	dispatchSummary := report.DispatchSummary
	latencies := report.Latencies
	sat := report.Saturation

	startISO := formatUTCSecondISO(meta.StartEpoch)
	endISO := formatUTCSecondISO(meta.EndEpoch)
	qEndISO := formatUTCSecondISO(meta.QueryEndEpoch)

	wKeys := schema.SortedKeys(meta.WorkerNamespaces)
	workerDescParts := make([]string, len(wKeys))
	for i, k := range wKeys {
		workerDescParts[i] = fmt.Sprintf("%s=%s", k, meta.WorkerNamespaces[k])
	}
	workerDesc := strings.Join(workerDescParts, ", ")
	mgrNSDisplay := meta.ManagerNamespace
	if mgrNSDisplay == "" {
		mgrNSDisplay = "N/A"
	}

	_, _ = fmt.Fprintln(out, "")
	_, _ = fmt.Fprintln(out, "================================================================================")
	_, _ = fmt.Fprintln(out, "                MULTIKUEUE FLEET & WORKER STATISTICS REPORT                     ")
	_, _ = fmt.Fprintln(out, "================================================================================")
	_, _ = fmt.Fprintf(out, "Manager Chamber:      %s\n", mgrNSDisplay)
	_, _ = fmt.Fprintf(out, "Worker Chambers (%d):  %s\n", meta.WorkerCount, workerDesc)
	if meta.WorkloadNamespace != "" {
		_, _ = fmt.Fprintf(out, "Workload Namespace:   %s\n", meta.WorkloadNamespace)
	}
	if meta.QueueingStrategy != "" {
		_, _ = fmt.Fprintf(out, "Queueing Strategy:    %s\n", meta.QueueingStrategy)
	}
	if meta.JobSetCount != 0 || meta.TotalPods != 0 {
		_, _ = fmt.Fprintf(out, "Workloads Submitted:  %d JobSets (%d total pods)\n", meta.JobSetCount, meta.TotalPods)
	}
	_, _ = fmt.Fprintf(out, "Eval Window:          %s -> %s (%.1fs)\n", startISO, endISO, meta.DurationSec)
	_, _ = fmt.Fprintf(out, "Prometheus Query End: %s (step=%.6gs)\n", qEndISO, meta.StepSec)
	for _, warning := range meta.PlacementWarnings {
		_, _ = fmt.Fprintf(out, "WARNING Placement:    %s\n", warning)
	}
	for _, warning := range meta.CollectionWarnings {
		_, _ = fmt.Fprintf(out, "WARNING: %s\n", warning)
	}
	_, _ = fmt.Fprintln(out, "================================================================================")

	basisLabel := "Admissions per worker"
	switch dispatchSummary.ShareBasis {
	case "mgrAdmitted", "":
		basisLabel = "Manager-confirmed admissions per worker"
	case "workerFinished":
		basisLabel = "Worker finished workloads per worker"
	case "workerAdmitted":
		basisLabel = "Worker admissions per worker"
	}
	_, _ = fmt.Fprintln(out, "")
	_, _ = fmt.Fprintln(out, "=== 1. MultiKueue Dispatch & Per-Worker Load Balance ===")
	if dispatchSummary.ImbalanceRatio > 0 {
		_, _ = fmt.Fprintf(
			out,
			"    %s: min=%d, avg=%s, max=%d, imbalance=%.2fx\n",
			basisLabel,
			dispatchSummary.MinWorkerShareCount,
			schema.FormatNum(dispatchSummary.AvgWorkerShareCount, "", false),
			dispatchSummary.MaxWorkerShareCount,
			dispatchSummary.ImbalanceRatio,
		)
	} else {
		_, _ = fmt.Fprintf(
			out,
			"    %s: min=%d, avg=%s, max=%d\n",
			basisLabel,
			dispatchSummary.MinWorkerShareCount,
			schema.FormatNum(dispatchSummary.AvgWorkerShareCount, "", false),
			dispatchSummary.MaxWorkerShareCount,
		)
	}
	_, _ = fmt.Fprintln(
		out,
		"    Note: WRK ADMITTED includes speculative AllAtOnce worker admissions later deleted by MultiKueue; SHARE uses MGR ADM when available.",
	)
	_, _ = fmt.Fprintln(out, "")
	PrintTable(
		out,
		[]string{
			"WORKER CLUSTER",
			"CHAMBER NS",
			"NODES",
			"MGR DISP / ADM",
			"WRK ADMITTED",
			"WRK FINISHED",
			"EVICTED",
			"SHARE",
		},
		report.DispatchRows,
		MaxTerminalWidth,
	)

	_, _ = fmt.Fprintln(out, "")
	_, _ = fmt.Fprintln(out, "=== 2. Aggregated Worker ClusterQueue & Cohort Quota Utilization ===")
	_, _ = fmt.Fprintln(out, "    Note: ClusterQueue rows measure admitted usage (kueue_cluster_queue_resource_usage); Cohort rows measure subtree reservations (kueue_cohort_subtree_resource_reservations / kueue_cluster_queue_resource_reservation).")
	_, _ = fmt.Fprintln(out, "")
	if len(report.QuotaRows) > 0 {
		PrintTable(out, quotaTableHeaders, report.QuotaRows, MaxTerminalWidth)
	} else {
		_, _ = fmt.Fprintln(out, "  (No worker ClusterQueue or Cohort quota series recorded)")
	}
	if len(report.ManagerQuotaRows) > 0 {
		_, _ = fmt.Fprintln(out, "")
		_, _ = fmt.Fprintln(out, "  -- 2b. Management Cluster ClusterQueue & Cohort Quota Utilization --")
		PrintTable(out, quotaTableHeaders, report.ManagerQuotaRows, MaxTerminalWidth)
	}

	_, _ = fmt.Fprintln(out, "")
	_, _ = fmt.Fprintln(out, "=== 3. Aggregated Wait & Execution Latency Across Workers & Manager ===")
	if len(latencies.ResetWarnings) > 0 {
		_, _ = fmt.Fprintln(out, FormatHistogramResetWarning(latencies.ResetWarnings, "priority series"))
	}
	_, _ = fmt.Fprintln(out, "")
	if len(latencies.WorkerAdmissionWait) > 0 {
		_, _ = fmt.Fprintln(out, "  -- 3a. Worker Cluster Admission Wait Time (kueue_admission_wait_time_seconds across all workers) --")
		PrintTable(out, waitTimePriorityHeaders, latencies.WorkerAdmissionWait, MaxTerminalWidth)
	} else {
		_, _ = fmt.Fprintln(out, "  (No worker admission wait time observations recorded)")
	}

	if len(latencies.WorkerExecutionTime) > 0 {
		_, _ = fmt.Fprintln(out, "")
		_, _ = fmt.Fprintln(out, "  -- 3b. Worker Execution Time (kueue_execution_time_seconds across all workers) --")
		PrintTable(out, []string{"PRIORITY CLASS", "P50", "P90", "P99", "AVG", "OBSERVATIONS"}, latencies.WorkerExecutionTime, MaxTerminalWidth)
	}

	if len(latencies.PerWorkerAdmissionWait) > 0 {
		_, _ = fmt.Fprintln(out, "")
		_, _ = fmt.Fprintln(out, "  -- 3c. Per-Worker Admission Wait Time --")
		PrintTable(out, []string{"WORKER CLUSTER", "PRIORITY CLASS", "P50", "P90", "P99", "AVG", "ADMISSIONS"}, latencies.PerWorkerAdmissionWait, MaxTerminalWidth)
	}

	if len(latencies.ManagerAdmissionCheckWait) > 0 || len(latencies.ManagerAdmissionWait) > 0 {
		_, _ = fmt.Fprintln(out, "")
		_, _ = fmt.Fprintln(out, "  -- 3d. Management Cluster MultiKueue Dispatch & End-to-End Wait --")
		if len(latencies.ManagerAdmissionCheckWait) > 0 {
			_, _ = fmt.Fprintln(out, "  (Manager MultiKueue AdmissionCheck wait: kueue_admission_checks_wait_time_seconds)")
			PrintTable(out, waitTimePriorityHeaders, latencies.ManagerAdmissionCheckWait, MaxTerminalWidth)
		}
		if len(latencies.ManagerAdmissionWait) > 0 {
			_, _ = fmt.Fprintln(out, "  (Manager total admission wait: kueue_admission_wait_time_seconds)")
			PrintTable(out, waitTimePriorityHeaders, latencies.ManagerAdmissionWait, MaxTerminalWidth)
		}
	}

	_, _ = fmt.Fprintln(out, "")
	_, _ = fmt.Fprintln(out, "=== 4. Aggregated Worker Evictions, Reclaims & Preemptions ===")
	_, _ = fmt.Fprintln(out, "")
	PrintTable(out, evictionsSummaryHeaders, report.EvictionsSummary, MaxTerminalWidth)
	if len(report.PerWorkerEvictions) > 0 {
		_, _ = fmt.Fprintln(out, "")
		PrintTable(out, []string{"WORKER CLUSTER", "CHAMBER NS", "EVICTIONS", "UNIQUE EVICTED", "RECLAIMS", "PREEMPTIONS"}, report.PerWorkerEvictions, MaxTerminalWidth)
	}
	if len(report.EvictionsBreakdown) > 0 {
		_, _ = fmt.Fprintln(out, "")
		PrintTable(out, evictionsBreakdownHeaders, report.EvictionsBreakdown, MaxTerminalWidth)
	}
	if len(report.ManagerEvictionsSummary) > 0 {
		_, _ = fmt.Fprintln(out, "")
		_, _ = fmt.Fprintln(out, "  -- 4b. Management Cluster Evictions, Reclaims & Preemptions --")
		PrintTable(out, evictionsSummaryHeaders, report.ManagerEvictionsSummary, MaxTerminalWidth)
		if len(report.ManagerEvictionsBreakdown) > 0 {
			_, _ = fmt.Fprintln(out, "")
			PrintTable(out, evictionsBreakdownHeaders, report.ManagerEvictionsBreakdown, MaxTerminalWidth)
		}
	}

	_, _ = fmt.Fprintln(out, "")
	_, _ = fmt.Fprintln(out, "=== 5. Fleet & Per-Worker Effective Uninterrupted Physical Saturation ===")
	if sat.FleetSubtitle != "" {
		_, _ = fmt.Fprintln(out, sat.FleetSubtitle)
	}
	_, _ = fmt.Fprintln(out, "")
	if len(sat.FleetRows) > 0 {
		_, _ = fmt.Fprintln(out, "  -- 5a. Worker Fleet Total Saturation --")
		PrintTable(out, SaturationTableHeaders, sat.FleetRows, MaxTerminalWidth)
	} else {
		_, _ = fmt.Fprintln(out, "  (No worker Node/Workload snapshots available to compute fleet saturation)")
	}

	for _, wName := range schema.SortedKeys(sat.PerWorker) {
		wSat := sat.PerWorker[wName]
		provNote := fmt.Sprintf(
			"live_wl=%d, mgr_gc_recovered=%d",
			wSat.Provenance.LiveWorkerWorkloads,
			wSat.Provenance.ManagerRecoveredAfterGC,
		)
		_, _ = fmt.Fprintln(out, "")
		_, _ = fmt.Fprintf(out, "  -- 5b. Worker Cluster '%s' Saturation (%s) --\n", wName, provNote)
		if wSat.Subtitle != "" {
			_, _ = fmt.Fprintln(out, wSat.Subtitle)
		}
		if len(wSat.Rows) > 0 {
			PrintTable(out, SaturationTableHeaders, wSat.Rows, MaxTerminalWidth)
		} else {
			_, _ = fmt.Fprintln(out, emptyWorkerSatPlaceholder)
		}
	}
	_, _ = fmt.Fprintln(out, "================================================================================")
}

// WriteReportJSON writes report as pretty-printed JSON (2-space indent) to path, creating parent directories.
func WriteReportJSON(path string, report *MultiKueueReport) error {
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
		return fmt.Errorf("marshal MultiKueue report JSON: %w", err)
	}
	if err := os.WriteFile(path, buf.Bytes(), 0o644); err != nil {
		return fmt.Errorf("write MultiKueue report JSON %q: %w", path, err)
	}
	return nil
}

// ResolveMultiKueueQueryEndEpoch resolves the MultiKueue Prometheus query upper bound:
// when queryEndEpoch is nil -> endEpoch + 1.0; else finite check + integer +1.0 padding if >= endEpoch.
func ResolveMultiKueueQueryEndEpoch(endEpoch float64, queryEndEpoch *float64) (float64, error) {
	if queryEndEpoch == nil {
		return endEpoch + 1.0, nil
	}
	qEnd := *queryEndEpoch
	if math.IsNaN(qEnd) || math.IsInf(qEnd, 0) {
		return 0, fmt.Errorf("query_end_epoch (%v) must be finite", qEnd)
	}
	if qEnd >= endEpoch && qEnd == math.Trunc(qEnd) {
		qEnd += 1.0
	}
	return qEnd, nil
}

// RunMultiKueueReport collects metrics, computes the MultiKueueReport, prints it to out,
// and optionally writes the JSON output file when reportOpts.JSONOutPath is non-empty.
func RunMultiKueueReport(
	ctx context.Context,
	collectOpts MultiKueueCollectOptions,
	reportOpts MultiKueueReportOptions,
	out io.Writer,
) (*MultiKueueReport, error) {
	if out == nil {
		out = io.Discard
	}
	if collectOpts.LogOut == nil {
		collectOpts.LogOut = out
	}
	mgrNS := reportOpts.ManagerNamespace
	if mgrNS == "" && collectOpts.ManagerTarget != nil {
		mgrNS = collectOpts.ManagerTarget.ChamberNamespace
	}
	if mgrNS != "" {
		_, _ = fmt.Fprintf(
			out,
			"==> Collecting MultiKueue Prometheus & cluster snapshot data from manager '%s' and %d worker chamber(s)...\n",
			mgrNS, len(collectOpts.WorkerTargets),
		)
	} else {
		_, _ = fmt.Fprintf(
			out,
			"==> Collecting MultiKueue Prometheus & cluster snapshot data from %d worker chamber(s) (manager omitted)...\n",
			len(collectOpts.WorkerTargets),
		)
	}
	bundle, err := CollectMultiKueueMetrics(ctx, collectOpts)
	if err != nil {
		return nil, err
	}
	report := ComputeMultiKueueReport(bundle, reportOpts)
	PrintMultiKueueReport(out, report)
	if strings.TrimSpace(reportOpts.JSONOutPath) != "" {
		if err := WriteReportJSON(reportOpts.JSONOutPath, report); err != nil {
			return nil, err
		}
		_, _ = fmt.Fprintf(out, "Wrote MultiKueue aggregation report JSON to %s\n", reportOpts.JSONOutPath)
	}
	return report, nil
}
