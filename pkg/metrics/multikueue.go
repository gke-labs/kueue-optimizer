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
	"os"
	"regexp"
	"sort"
	"strings"
	"sync"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

var (
	mkQuotaStaticMetrics = map[string]bool{
		"kueue_cluster_queue_nominal_quota": true,
		"kueue_cohort_subtree_quota":        true,
	}
	mkQuotaUsageMetrics = map[string]bool{
		"kueue_cluster_queue_resource_usage":         true,
		"kueue_cluster_queue_resource_reservation":   true,
		"kueue_cohort_subtree_resource_reservations": true,
	}
	mkQuotaAllMetrics = []string{
		"kueue_cluster_queue_nominal_quota",
		"kueue_cohort_subtree_quota",
		"kueue_cluster_queue_resource_usage",
		"kueue_cluster_queue_resource_reservation",
		"kueue_cohort_subtree_resource_reservations",
		"kueue_cohort_info",
	}
	mkRangeMetrics = []string{
		"up",
		"multikueue_cluster_status",
		"multikueue_workloads_dispatched_total",
		"multikueue_workloads_admitted_total",
		"multikueue_workloads_evicted_total",
		"kueue_admitted_workloads_total",
		"kueue_finished_workloads_total",
		"kueue_evicted_workloads_total",
		"kueue_evicted_workloads_once_total",
		"kueue_preempted_workloads_total",
		"kueue_cluster_queue_nominal_quota",
		"kueue_cluster_queue_resource_usage",
		"kueue_cluster_queue_resource_reservation",
		"kueue_cohort_subtree_quota",
		"kueue_cohort_subtree_resource_reservations",
		"kueue_cohort_info",
	}
	mkCounterMetrics = []string{
		"multikueue_workloads_dispatched_total",
		"multikueue_workloads_admitted_total",
		"multikueue_workloads_evicted_total",
		"kueue_admitted_workloads_total",
		"kueue_finished_workloads_total",
		"kueue_evicted_workloads_total",
		"kueue_evicted_workloads_once_total",
		"kueue_preempted_workloads_total",
	}
	mkHistMetrics = []string{
		"kueue_admission_wait_time_seconds",
		"kueue_quota_reserved_wait_time_seconds",
		"kueue_execution_time_seconds",
		"kueue_admission_checks_wait_time_seconds",
	}
	mkHistSeriesNames = func() map[string]bool {
		m := make(map[string]bool, len(mkHistMetrics)*3)
		for _, base := range mkHistMetrics {
			for _, suf := range []string{"bucket", "sum", "count"} {
				m[base+"_"+suf] = true
			}
		}
		return m
	}()

	// PromRangeExpr selects the 16 MultiKueue range metrics.
	PromRangeExpr = `{__name__=~"` + strings.Join(mkRangeMetrics, "|") + `"}`
	// PromHistExpr selects the 4 MultiKueue latency histograms.
	PromHistExpr = `{__name__=~"(` + strings.Join(mkHistMetrics, "|") + `)_(bucket|sum|count)"}`
	// PromCounterInstantExpr selects the 8 MultiKueue cumulative counters for end-boundary merge.
	PromCounterInstantExpr = `{__name__=~"` + strings.Join(mkCounterMetrics, "|") + `"}`

	reservedWorkerNames = map[string]bool{
		"management":  true,
		"manager":     true,
		"__manager__": true,
	}
	proxyPathRe = regexp.MustCompile(`/api/v1/[^\s\)"']+`)
)

const (
	maxCollectionWorkers      = 16
	emptyWorkerSatPlaceholder = "  (No Node/Workload snapshot available for this worker)"
)

// OutageInterval represents an outage period [DownAt, UpAt) where UpAt == nil means open-ended.
type OutageInterval struct {
	DownAt float64
	UpAt   *float64
}

// WorkerTarget describes Prometheus and snapshot coordinates for one worker (or manager) chamber.
type WorkerTarget struct {
	ClusterName      string
	ChamberNamespace string
	PrometheusURL    string
	SnapshotJSONPath string
	KubeconfigPath   string
	Snapshot         map[string]any
	PrometheusError  string
}

// ChamberMetricsPayload stores raw Prometheus series and Kubernetes snapshot for one chamber.
type ChamberMetricsPayload struct {
	Name            string
	Namespace       string
	RangeByName     map[string][]Series
	EndHistByName   map[string][]Series
	StartHistByName map[string][]Series
	Snapshot        map[string]any
	PrometheusError string
	SnapshotIsStale bool
}

// MultiKueueMetricsBundle holds collected Prometheus and snapshot payloads across 1 optional manager and N workers.
type MultiKueueMetricsBundle struct {
	Workers               map[string]*ChamberMetricsPayload
	Manager               *ChamberMetricsPayload
	StartEpoch            float64
	EndEpoch              float64
	QueryEndEpoch         float64
	Step                  float64
	OfflineWorkers        map[string]bool
	WorkerOutageEpochs    map[string]float64
	WorkerOutageIntervals map[string][]OutageInterval
}

// MultiKueueCollectOptions configures CollectMultiKueueMetrics.
type MultiKueueCollectOptions struct {
	WorkerTargets         []WorkerTarget
	ManagerTarget         *WorkerTarget
	StartEpoch            float64
	EndEpoch              float64
	QueryEndEpoch         *float64
	Step                  float64
	PreCollectedSnapshots map[string]map[string]any
	OfflineWorkers        map[string]bool
	WorkerOutageEpochs    map[string]float64
	WorkerOutageIntervals map[string][]OutageInterval
	RootDir               string
	HostClient            *k8sclient.HostClient
	HostKubeconfig        string
	PromClientFactory     func(ctx context.Context, opts PrometheusClientOptions) PromQuerier
	LogOut                io.Writer
	ErrOut                io.Writer
}

func sanitizeErrorSummary(errStr string, maxLen int) string {
	if maxLen <= 0 {
		maxLen = 180
	}
	text := strings.Join(strings.Fields(errStr), " ")
	if text == "" {
		return ""
	}
	text = proxyPathRe.ReplaceAllString(text, "<k8s-proxy-path>")
	if len(text) > maxLen {
		text = strings.TrimRight(text[:maxLen-3], " ") + "..."
	}
	return text
}

func collectWorkerOutageIntervals(bundle *MultiKueueMetricsBundle) map[string][]OutageInterval {
	intervals := make(map[string][]OutageInterval)
	for wName, ep := range bundle.WorkerOutageEpochs {
		if !math.IsNaN(ep) && !math.IsInf(ep, 0) {
			intervals[wName] = append(intervals[wName], OutageInterval{DownAt: ep})
		}
	}
	for wName, ivs := range bundle.WorkerOutageIntervals {
		for _, iv := range ivs {
			if !math.IsNaN(iv.DownAt) && !math.IsInf(iv.DownAt, 0) {
				intervals[wName] = append(intervals[wName], iv)
			}
		}
	}
	return intervals
}

func fetchSingleChamberPayload(
	ctx context.Context,
	target WorkerTarget,
	baselineTime, queryEnd, step float64,
	isOffline bool,
	histQueryEnd float64,
	opts MultiKueueCollectOptions,
) *ChamberMetricsPayload {
	rangeByName := make(map[string][]Series)
	endHistByName := make(map[string][]Series)
	startHistByName := make(map[string][]Series)
	promErr := ""
	effHistEnd := histQueryEnd

	if isOffline && strings.TrimSpace(target.PrometheusURL) == "" {
		promErr = "worker chamber offline"
	} else if strings.TrimSpace(target.PrometheusError) != "" {
		// Honor pre-set PrometheusError without constructing PrometheusClient.
		promErr = target.PrometheusError
	} else if strings.TrimSpace(target.PrometheusURL) != "" || strings.TrimSpace(target.ChamberNamespace) != "" {
		promNS := target.ChamberNamespace
		if isOffline {
			promNS = ""
		}
		probeDefaults := false
		clientOpts := PrometheusClientOptions{
			PrometheusURL:     target.PrometheusURL,
			Namespace:         promNS,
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
		func() {
			defer client.Close()
			rawRange, err := client.QueryRange(ctx, PromRangeExpr, baselineTime, queryEnd, step)
			if err != nil {
				promErr = err.Error()
				return
			}
			fetchedRange := IndexSeriesByName(rawRange)

			rawCounterInstant, err := client.QueryInstant(ctx, PromCounterInstantExpr, effHistEnd)
			if err != nil {
				promErr = err.Error()
				return
			}
			MergeInstantCounterSamples(fetchedRange, rawCounterInstant)

			rawEndHist, err := client.QueryInstant(ctx, PromHistExpr, effHistEnd)
			if err != nil {
				promErr = err.Error()
				return
			}
			if isOffline && len(rawEndHist) == 0 && queryEnd > baselineTime {
				// Offline workers past Prometheus's 5m lookback-delta fall back to query_range
				// (preserving __name__, never using last_over_time which triggers HTTP 422 collisions).
				rangeHist, err := client.QueryRange(ctx, PromHistExpr, baselineTime, queryEnd, step)
				if err != nil {
					promErr = err.Error()
					return
				}
				recovered := make([]Series, 0, len(rangeHist))
				for _, s := range rangeHist {
					if len(s.Values) > 0 && len(s.Metric) > 0 {
						last := s.Values[len(s.Values)-1]
						pairCopy := last
						recovered = append(recovered, Series{
							Metric: s.Metric,
							Value:  &pairCopy,
						})
					}
				}
				rawEndHist = recovered
			}
			fetchedEndHist := IndexSeriesByName(rawEndHist)

			rawStartHist, err := client.QueryInstant(ctx, PromHistExpr, baselineTime)
			if err != nil {
				promErr = err.Error()
				return
			}
			fetchedStartHist := IndexSeriesByName(rawStartHist)

			// Atomic assignment: partial failures never leak partial range series.
			rangeByName = fetchedRange
			endHistByName = fetchedEndHist
			startHistByName = fetchedStartHist
		}()

		if promErr != "" {
			errOut := opts.ErrOut
			if errOut == nil {
				errOut = os.Stderr
			}
			_, _ = fmt.Fprintf(
				errOut,
				"WARNING: Prometheus metrics unavailable or partial for chamber '%s' (%s): %s\n",
				target.ChamberNamespace, target.ClusterName, sanitizeErrorSummary(promErr, 180),
			)
		}
	}

	var snapshot map[string]any
	if target.Snapshot != nil {
		snapshot = target.Snapshot
	} else if !isOffline || strings.TrimSpace(target.SnapshotJSONPath) != "" {
		ns := target.ChamberNamespace
		kc := target.KubeconfigPath
		if isOffline {
			ns = ""
			kc = ""
		}
		snapshot = LoadOrFetchClusterSnapshot(ctx, target.SnapshotJSONPath, ns, kc, opts.RootDir)
	}

	return &ChamberMetricsPayload{
		Name:            target.ClusterName,
		Namespace:       target.ChamberNamespace,
		RangeByName:     rangeByName,
		EndHistByName:   endHistByName,
		StartHistByName: startHistByName,
		Snapshot:        snapshot,
		PrometheusError: promErr,
	}
}

// CollectMultiKueueMetrics concurrently queries Prometheus and snapshots across all worker chambers
// and an optional management chamber (up to 16 concurrent goroutines).
func CollectMultiKueueMetrics(ctx context.Context, opts MultiKueueCollectOptions) (*MultiKueueMetricsBundle, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if math.IsNaN(opts.StartEpoch) || math.IsInf(opts.StartEpoch, 0) ||
		math.IsNaN(opts.EndEpoch) || math.IsInf(opts.EndEpoch, 0) {
		return nil, fmt.Errorf("start_epoch (%v) and end_epoch (%v) must be finite.", opts.StartEpoch, opts.EndEpoch)
	}
	if opts.EndEpoch < opts.StartEpoch {
		return nil, fmt.Errorf("end_epoch (%v) must be >= start_epoch (%v).", opts.EndEpoch, opts.StartEpoch)
	}
	effQueryEnd := opts.EndEpoch
	if opts.QueryEndEpoch != nil {
		effQueryEnd = *opts.QueryEndEpoch
	}
	if math.IsNaN(effQueryEnd) || math.IsInf(effQueryEnd, 0) {
		return nil, fmt.Errorf("query_end_epoch (%v) must be finite.", effQueryEnd)
	}
	if effQueryEnd < opts.EndEpoch {
		return nil, fmt.Errorf("query_end_epoch (%v) must be >= end_epoch (%v).", effQueryEnd, opts.EndEpoch)
	}
	if math.IsNaN(opts.Step) || math.IsInf(opts.Step, 0) || opts.Step <= 0.0 {
		return nil, fmt.Errorf("step (%v) must be finite and > 0.", opts.Step)
	}

	seenWorkers := make(map[string]bool, len(opts.WorkerTargets))
	for _, wt := range opts.WorkerTargets {
		if reservedWorkerNames[strings.ToLower(strings.TrimSpace(wt.ClusterName))] {
			return nil, fmt.Errorf("Worker cluster name '%s' is reserved (reserved: __manager__, management, manager).", wt.ClusterName)
		}
		if seenWorkers[wt.ClusterName] {
			return nil, fmt.Errorf("Duplicate worker cluster name '%s'.", wt.ClusterName)
		}
		seenWorkers[wt.ClusterName] = true
	}

	offlineSet := make(map[string]bool, len(opts.OfflineWorkers))
	for w, v := range opts.OfflineWorkers {
		if v {
			offlineSet[w] = true
		}
	}
	outageEpochs := make(map[string]float64, len(opts.WorkerOutageEpochs))
	for k, v := range opts.WorkerOutageEpochs {
		if !math.IsNaN(v) && !math.IsInf(v, 0) {
			outageEpochs[k] = v
		}
	}
	outageIntervals := make(map[string][]OutageInterval, len(opts.WorkerOutageIntervals))
	for k, v := range opts.WorkerOutageIntervals {
		if len(v) > 0 {
			cp := make([]OutageInterval, len(v))
			copy(cp, v)
			outageIntervals[k] = cp
		}
	}

	baselineTime := math.Max(0.0, opts.StartEpoch-1.0)
	effectiveStep := ComputeEffectiveStep(baselineTime, effQueryEnd, opts.Step, DefaultMaxQueryRangePoints)
	if effectiveStep > opts.Step && opts.LogOut != nil {
		_, _ = fmt.Fprintf(
			opts.LogOut,
			"  Note: Auto-scaled MultiKueue query step from %gs to %gs for %.0fs window (Prometheus point limit).\n",
			opts.Step, effectiveStep, effQueryEnd-baselineTime,
		)
	}

	offlineHistEnd := func(wName string) float64 {
		var ivs []OutageInterval
		if ep, ok := outageEpochs[wName]; ok {
			ivs = append(ivs, OutageInterval{DownAt: ep})
		}
		ivs = append(ivs, outageIntervals[wName]...)
		var openDowns []float64
		var allDowns []float64
		for _, iv := range ivs {
			if math.IsNaN(iv.DownAt) || math.IsInf(iv.DownAt, 0) {
				continue
			}
			allDowns = append(allDowns, iv.DownAt)
			if iv.UpAt == nil {
				openDowns = append(openDowns, iv.DownAt)
			}
		}
		if len(openDowns) > 0 {
			return math.Max(baselineTime, math.Min(effQueryEnd, maxFloatSlice(openDowns)))
		}
		if len(allDowns) > 0 {
			return math.Max(baselineTime, math.Min(effQueryEnd, maxFloatSlice(allDowns)))
		}
		return effQueryEnd
	}

	type jobSpec struct {
		key       string
		target    WorkerTarget
		isOffline bool
		histEnd   float64
	}
	jobs := make([]jobSpec, 0, len(opts.WorkerTargets)+1)
	if opts.ManagerTarget != nil {
		jobs = append(jobs, jobSpec{key: "__manager__", target: *opts.ManagerTarget, isOffline: false, histEnd: effQueryEnd})
	}
	for _, wt := range opts.WorkerTargets {
		isOff := offlineSet[wt.ClusterName]
		hEnd := effQueryEnd
		if isOff {
			hEnd = offlineHistEnd(wt.ClusterName)
		}
		jobs = append(jobs, jobSpec{key: wt.ClusterName, target: wt, isOffline: isOff, histEnd: hEnd})
	}

	results := make(map[string]*ChamberMetricsPayload, len(jobs))
	var resMu sync.Mutex
	var wg sync.WaitGroup
	sem := make(chan struct{}, maxCollectionWorkers)

	for _, j := range jobs {
		wg.Add(1)
		sem <- struct{}{}
		go func(js jobSpec) {
			defer wg.Done()
			defer func() { <-sem }()
			payload := fetchSingleChamberPayload(ctx, js.target, baselineTime, effQueryEnd, effectiveStep, js.isOffline, js.histEnd, opts)
			resMu.Lock()
			results[js.key] = payload
			resMu.Unlock()
		}(j)
	}
	wg.Wait()

	mgrPayload := results["__manager__"]
	if mgrPayload != nil && mgrPayload.Snapshot == nil && opts.PreCollectedSnapshots["__manager__"] != nil {
		mgrPayload.Snapshot = opts.PreCollectedSnapshots["__manager__"]
		mgrPayload.SnapshotIsStale = true
	}

	workersMap := make(map[string]*ChamberMetricsPayload, len(opts.WorkerTargets))
	for _, wt := range opts.WorkerTargets {
		payload := results[wt.ClusterName]
		if preSnap := opts.PreCollectedSnapshots[wt.ClusterName]; preSnap != nil && payload.Snapshot == nil {
			payload.Snapshot = preSnap
			payload.SnapshotIsStale = true
		}
		workersMap[wt.ClusterName] = payload
	}

	return &MultiKueueMetricsBundle{
		Workers:               workersMap,
		Manager:               mgrPayload,
		StartEpoch:            opts.StartEpoch,
		EndEpoch:              opts.EndEpoch,
		QueryEndEpoch:         effQueryEnd,
		Step:                  effectiveStep,
		OfflineWorkers:        offlineSet,
		WorkerOutageEpochs:    outageEpochs,
		WorkerOutageIntervals: outageIntervals,
	}, nil
}

// BuildWorkerTargetsFromArgs constructs validated WorkerTarget structs from CLI arguments.
func BuildWorkerTargetsFromArgs(
	workerNamespaces []string,
	workerClusterNames []string,
	workerPrometheusURLs []string,
	workerSnapshotJSONs []string,
	workerKubeconfigs []string,
	baseWorkerPrometheusPort *int,
) ([]WorkerTarget, error) {
	if len(workerNamespaces) == 0 {
		return nil, fmt.Errorf("At least one worker chamber namespace is required.")
	}
	n := len(workerNamespaces)
	if workerClusterNames != nil && len(workerClusterNames) != n {
		return nil, fmt.Errorf("--worker-cluster-names count (%d) must match --worker-namespaces count (%d).", len(workerClusterNames), n)
	}
	if workerPrometheusURLs != nil && len(workerPrometheusURLs) != n {
		return nil, fmt.Errorf("--worker-prometheus-urls count (%d) must match --worker-namespaces count (%d).", len(workerPrometheusURLs), n)
	}
	if workerSnapshotJSONs != nil && len(workerSnapshotJSONs) != n {
		return nil, fmt.Errorf("--worker-snapshot-jsons count (%d) must match --worker-namespaces count (%d).", len(workerSnapshotJSONs), n)
	}
	if workerKubeconfigs != nil && len(workerKubeconfigs) != n {
		return nil, fmt.Errorf("--worker-kubeconfigs count (%d) must match --worker-namespaces count (%d).", len(workerKubeconfigs), n)
	}

	cleanNS := make([]string, n)
	seenNS := make(map[string]bool, n)
	for i, rawNS := range workerNamespaces {
		valid, err := schema.ValidateDNSLabel(rawNS, "worker namespace")
		if err != nil {
			return nil, err
		}
		cleanNS[i] = valid
		seenNS[valid] = true
	}
	if len(seenNS) != n {
		return nil, fmt.Errorf("--worker-namespaces must be unique, got %v.", cleanNS)
	}

	padWidth := 2
	if n >= 100 {
		padWidth = 3
	}
	cleanNames := make([]string, n)
	seenNames := make(map[string]bool, n)
	for idx := 0; idx < n; idx++ {
		rawName := fmt.Sprintf("worker-%0*d", padWidth, idx+1)
		if workerClusterNames != nil {
			rawName = workerClusterNames[idx]
		}
		stripped := strings.TrimSpace(rawName)
		if reservedWorkerNames[strings.ToLower(stripped)] {
			return nil, fmt.Errorf("Worker cluster name '%s' is reserved (reserved: __manager__, management, manager).", rawName)
		}
		valid, err := schema.ValidateDNSSubdomain(stripped, "worker cluster name")
		if err != nil {
			return nil, err
		}
		cleanNames[idx] = valid
		seenNames[valid] = true
	}
	if len(seenNames) != n {
		return nil, fmt.Errorf("--worker-cluster-names must be unique, got %v.", cleanNames)
	}

	targets := make([]WorkerTarget, n)
	for idx, wNS := range cleanNS {
		pURL := ""
		if workerPrometheusURLs != nil {
			pURL = strings.TrimSpace(workerPrometheusURLs[idx])
		}
		if pURL == "" && baseWorkerPrometheusPort != nil {
			pURL = fmt.Sprintf("http://127.0.0.1:%d", *baseWorkerPrometheusPort+idx)
		}
		snapJSON := ""
		if workerSnapshotJSONs != nil {
			snapJSON = strings.TrimSpace(workerSnapshotJSONs[idx])
		}
		kcPath := ""
		if workerKubeconfigs != nil {
			kcPath = strings.TrimSpace(workerKubeconfigs[idx])
		}
		targets[idx] = WorkerTarget{
			ClusterName:      cleanNames[idx],
			ChamberNamespace: wNS,
			PrometheusURL:    pURL,
			SnapshotJSONPath: snapJSON,
			KubeconfigPath:   kcPath,
		}
	}
	return targets, nil
}

func sortedWorkerKeys(m map[string]*ChamberMetricsPayload) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func sortedFloatSet(m map[float64]struct{}) []float64 {
	out := make([]float64, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Float64s(out)
	return out
}

func sortedFloatMapKeys(m map[float64]string) []float64 {
	out := make([]float64, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Float64s(out)
	return out
}

func bisectRightFloat(sorted []float64, x float64) int {
	return sort.Search(len(sorted), func(i int) bool {
		return sorted[i] > x
	})
}
