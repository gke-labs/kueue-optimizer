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
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func isFiniteFloat(v float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0)
}

func validEvalWindow(startEpoch, endEpoch float64) (float64, bool) {
	if !(endEpoch > startEpoch) || !isFiniteFloat(startEpoch) || !isFiniteFloat(endEpoch) {
		return 0.0, false
	}
	return endEpoch - startEpoch, true
}

func timeToEpoch(t time.Time) (float64, bool) {
	if t.IsZero() {
		return 0, false
	}
	return float64(t.Unix()) + float64(t.Nanosecond())/1e9, true
}

func isTrueStr(s string) bool {
	return strings.EqualFold(strings.TrimSpace(s), "true")
}

func parsePositiveDurationAnnotationStr(anns map[string]string, key string) (float64, bool) {
	if anns == nil {
		return 0, false
	}
	raw, ok := anns[key]
	if !ok || raw == "" {
		return 0, false
	}
	val, ok, err := schema.ParseDurationSeconds(raw)
	if err != nil || !ok || !isFiniteFloat(val) || val <= 0.0 {
		return 0, false
	}
	return val, true
}

func getTypedCondition(conds []metav1.Condition, condType string) *metav1.Condition {
	var match *metav1.Condition
	for i := range conds {
		if conds[i].Type == condType {
			match = &conds[i]
		}
	}
	return match
}

func hasTypedConditionTrue(conds []metav1.Condition, condType string) bool {
	c := getTypedCondition(conds, condType)
	return c != nil && c.Status == metav1.ConditionTrue
}

func parseTypedResourceList(rl corev1.ResourceList) map[string]float64 {
	out := make(map[string]float64, len(rl))
	for rName, qty := range rl {
		rk := string(rName)
		if rk == string(corev1.ResourceEphemeralStorage) {
			continue
		}
		val := schema.QuantityToStandardFloat(qty, rk)
		if isFiniteFloat(val) && val > 0.0 {
			out[rk] = val
		}
	}
	return out
}

func decodeTypedObject[T any](m map[string]any) *T {
	if len(m) == 0 {
		return nil
	}
	var obj T
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(m, &obj); err == nil {
		return &obj
	}
	if b, err := json.Marshal(m); err == nil {
		if json.Unmarshal(b, &obj) == nil {
			return &obj
		}
	}
	return nil
}

func decodeTypedWorkload(m map[string]any) *kueuev1beta2.Workload {
	return decodeTypedObject[kueuev1beta2.Workload](m)
}

func decodeTypedPod(m map[string]any) *corev1.Pod {
	return decodeTypedObject[corev1.Pod](m)
}

func decodeTypedPodSlice(rawPods []map[string]any) []*corev1.Pod {
	if len(rawPods) == 0 {
		return nil
	}
	cache := make(map[uintptr]*corev1.Pod, len(rawPods))
	out := make([]*corev1.Pod, 0, len(rawPods))
	for _, m := range rawPods {
		if m == nil {
			continue
		}
		ptr := reflect.ValueOf(m).Pointer()
		if cached, ok := cache[ptr]; ok {
			out = append(out, cached)
			continue
		}
		if p := decodeTypedPod(m); p != nil {
			cache[ptr] = p
			out = append(out, p)
		}
	}
	return out
}

func decodeTypedNode(m map[string]any) *corev1.Node {
	return decodeTypedObject[corev1.Node](m)
}

// SaturationTableHeaders defines the exact column headers for Section 5.4 / MultiKueue Section 5 tables.
var SaturationTableHeaders = []string{
	"RESOURCE",
	"CLUSTER CAP",
	"EFFECTIVE SAT",
	"COMPLETED ONLY",
	"ACTIVE AT END",
	"FULL-DUR SAT",
	"EFFECTIVE / EVAL CAP",
}

const (
	// AnnPodExecTime is the configured execution duration annotation on workloads/pod templates/pods.
	AnnPodExecTime = "kueue-optimizer.gke.io/pod-execution-time-seconds"
	// AnnInfiniteDuration marks workloads/pods with unbounded execution duration.
	AnnInfiniteDuration = "kueue-optimizer.gke.io/infinite-duration"
	// AnnPreemptedT0Resubmit marks t0 workloads resubmitted after preemption.
	AnnPreemptedT0Resubmit = "kueue-optimizer.gke.io/preempted-t0-resubmit"
	// LabelJobCompletionIndex identifies Indexed Job pod completion indices.
	LabelJobCompletionIndex = "batch.kubernetes.io/job-completion-index"
	// LabelPodGroupPodIndex identifies Kueue PodGroup member indices.
	LabelPodGroupPodIndex = "kueue.x-k8s.io/pod-group-pod-index"
)

var podOwnerRefKinds = map[string]bool{
	"Job":             true,
	"JobSet":          true,
	"StatefulSet":     true,
	"RayCluster":      true,
	"RayJob":          true,
	"LeaderWorkerSet": true,
}

// NamespacedKey identifies a Kubernetes object by (Namespace, Name).
type NamespacedKey struct {
	Namespace string
	Name      string
}

// PodSetSlice holds the resource footprint and optional configured duration for one PodSet of a Workload.
type PodSetSlice struct {
	Name              string
	PodCount          int
	Resources         map[string]float64
	CfgDurSec         *float64
	IsInfinite        bool
	RequestedPodCount *int
}

// WorkloadSaturationClassification holds Section 5.4 classification and resource-second contributions for one Workload.
type WorkloadSaturationClassification struct {
	Outcome    string // "out_of_window" | "completed" | "active_at_end" | "excluded_interrupted" | "admitted_pending_pods" | "pending"
	PodCount   int
	EffResSec  map[string]float64
	FullResSec map[string]float64
}

// SaturationAccumulator accumulates single-cluster or merged-fleet saturation totals and counts.
type SaturationAccumulator struct {
	EffResSecCompleted      map[string]float64
	EffResSecActive         map[string]float64
	FullDurResSecQual       map[string]float64
	CntCompleted            int
	CntActiveEnd            int
	CntExcludedInterrupted  int
	CntAdmittedPendingPods  int
	CntPending              int
	PodsCompleted           int
	PodsActiveEnd           int
	PodsExcludedInterrupted int
	PodsAdmittedPendingPods int
	PodsPending             int
	CntInfraCompleted       int
	CntInfraActive          int
}

// NewSaturationAccumulator allocates an initialized SaturationAccumulator.
func NewSaturationAccumulator() *SaturationAccumulator {
	return &SaturationAccumulator{
		EffResSecCompleted: make(map[string]float64),
		EffResSecActive:    make(map[string]float64),
		FullDurResSecQual:  make(map[string]float64),
	}
}

// SaturationComponents holds raw integrated capacity and accumulated workload/infra-pod work.
type SaturationComponents struct {
	CapResSec map[string]float64
	AvgCap    map[string]float64
	Acc       *SaturationAccumulator
}

// LoadOrFetchClusterSnapshot loads a pre-captured test-end snapshot JSON file, or falls back to
// querying the live chamber apiserver via k8sclient.ChamberClient using explicit kubeconfigPath or
// `<rootDir>/kwok-<chamberNamespace>.kubeconfig`. Never reads ambient KUBECONFIG env or /tmp paths.
func LoadOrFetchClusterSnapshot(
	ctx context.Context,
	snapshotJSONPath string,
	chamberNamespace string,
	kubeconfigPath string,
	rootDir string,
) map[string]any {
	snap, _ := loadOrFetchClusterSnapshotWithError(ctx, snapshotJSONPath, chamberNamespace, kubeconfigPath, rootDir)
	return snap
}

func loadOrFetchClusterSnapshotWithError(
	ctx context.Context,
	snapshotJSONPath string,
	chamberNamespace string,
	kubeconfigPath string,
	rootDir string,
) (map[string]any, error) {
	if strings.TrimSpace(snapshotJSONPath) != "" {
		if raw, err := os.ReadFile(snapshotJSONPath); err == nil {
			var data map[string]any
			if err := json.Unmarshal(raw, &data); err == nil && data != nil {
				_, hasNodes := data["nodes"]
				_, hasWorkloads := data["workloads"]
				if hasNodes || hasWorkloads {
					return data, nil
				}
			}
		}
	}

	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}

	kcPath := ""
	if strings.TrimSpace(kubeconfigPath) != "" {
		if info, err := os.Stat(kubeconfigPath); err == nil && !info.IsDir() {
			kcPath = kubeconfigPath
		}
	} else if chamberNamespace != "" &&
		!strings.ContainsAny(chamberNamespace, `/\`) &&
		!strings.Contains(chamberNamespace, "..") {
		baseDir := strings.TrimSpace(rootDir)
		if baseDir == "" {
			baseDir = "."
		}
		defaultKC := filepath.Join(baseDir, fmt.Sprintf("kwok-%s.kubeconfig", chamberNamespace))
		if info, err := os.Stat(defaultKC); err == nil && !info.IsDir() {
			kcPath = defaultKC
		}
	}

	if kcPath == "" {
		return nil, nil
	}

	client, err := k8sclient.NewChamberClientFromKubeconfig(kcPath, nil)
	if err != nil {
		return nil, fmt.Errorf("open chamber client from %q: %w", kcPath, err)
	}
	defer client.Close()
	return FetchClusterSnapshotFromClientWithError(ctx, client)
}

// FetchClusterSnapshotFromClientWithError fetches nodes, Kueue workloads (falling back
// v1beta2 -> v1beta1 only on HTTP 404), and pods from an existing *k8sclient.ChamberClient.
// Any context cancellation or non-404 API error is returned rather than producing a partial snapshot.
func FetchClusterSnapshotFromClientWithError(ctx context.Context, client *k8sclient.ChamberClient) (map[string]any, error) {
	if client == nil {
		return nil, errors.New("chamber client must not be nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return client.CaptureClusterSaturationSnapshotWithError(ctx, 0, true, 15*time.Second, nil, nil)
}

// FetchClusterSnapshotFromClient fetches nodes (fail-fast), Kueue workloads (v1beta2 -> v1beta1
// on 404 only), and pods from an existing *k8sclient.ChamberClient. Returns nil on ctx cancellation
// or any list failure so callers never record a bogus 0.00% saturation from a partial snapshot.
func FetchClusterSnapshotFromClient(ctx context.Context, client *k8sclient.ChamberClient) map[string]any {
	snap, err := FetchClusterSnapshotFromClientWithError(ctx, client)
	if err != nil {
		return nil
	}
	return snap
}

func parseCapacityMapping(rawCap map[string]any) map[string]float64 {
	out := make(map[string]float64)
	for rk, rv := range rawCap {
		if rk == "ephemeral-storage" || rv == nil {
			continue
		}
		var val float64
		if num, ok := schema.AsFloat64(rv); ok {
			val = num
		} else {
			val = schema.ParseK8sQuantity(rv, rk)
		}
		if isFiniteFloat(val) && val > 0.0 {
			out[rk] = val
		}
	}
	return out
}

func integrateTypedClusterCapacity(
	nodes []corev1.Node,
	startEpoch, endEpoch float64,
	nodeTimeline []map[string]any,
) (map[string]float64, map[string]float64) {
	evalDuration, ok := validEvalWindow(startEpoch, endEpoch)
	if !ok {
		return map[string]float64{}, map[string]float64{}
	}

	type timelinePoint struct {
		epoch float64
		cap   map[string]float64
	}
	var parsedTimeline []timelinePoint
	for _, entry := range nodeTimeline {
		if entry == nil {
			continue
		}
		ep, ok := parseFloatAny(entry["epoch"])
		if !ok {
			continue
		}
		rawCapVal := entry["capacity"]
		if rawCapVal == nil {
			rawCapVal = entry["allocatable"]
		}
		rawCap := schema.AsMap(rawCapVal)
		parsedTimeline = append(parsedTimeline, timelinePoint{
			epoch: ep,
			cap:   parseCapacityMapping(rawCap),
		})
	}

	capResSec := make(map[string]float64)
	if len(parsedTimeline) > 0 {
		slices.SortStableFunc(parsedTimeline, func(a, b timelinePoint) int {
			return cmp.Compare(a.epoch, b.epoch)
		})
		curCap := map[string]float64{}
		idx := 0
		for idx < len(parsedTimeline) && parsedTimeline[idx].epoch <= startEpoch {
			curCap = parsedTimeline[idx].cap
			idx++
		}
		if idx == 0 && parsedTimeline[0].epoch <= startEpoch+1e-3 {
			// Compensate for 3-decimal --start-epoch CLI formatting rounding down by up to 0.5ms.
			curCap = parsedTimeline[0].cap
			idx = 1
		}
		prevT := startEpoch
		for idx < len(parsedTimeline) && parsedTimeline[idx].epoch < endEpoch {
			nextT := parsedTimeline[idx].epoch
			nextCap := parsedTimeline[idx].cap
			if dt := math.Max(0.0, nextT-prevT); dt > 0.0 {
				for rk, rv := range curCap {
					capResSec[rk] += rv * dt
				}
			}
			curCap = nextCap
			prevT = nextT
			idx++
		}
		if tailDT := math.Max(0.0, endEpoch-prevT); tailDT > 0.0 {
			for rk, rv := range curCap {
				capResSec[rk] += rv * tailDT
			}
		}
	} else {
		for i := range nodes {
			node := &nodes[i]
			tCreated, hasCreated := timeToEpoch(node.CreationTimestamp.Time)
			var tDeleted float64
			hasDeleted := false
			if node.DeletionTimestamp != nil {
				tDeleted, hasDeleted = timeToEpoch(node.DeletionTimestamp.Time)
			}
			nStart := startEpoch
			if hasCreated && tCreated > nStart {
				nStart = tCreated
			}
			nEnd := endEpoch
			if hasDeleted && tDeleted < nEnd {
				nEnd = tDeleted
			}
			nDur := math.Max(0.0, nEnd-nStart)
			if nDur <= 0.0 {
				continue
			}
			alloc := node.Status.Allocatable
			if len(alloc) == 0 {
				alloc = node.Status.Capacity
			}
			for rk, rv := range parseTypedResourceList(alloc) {
				capResSec[rk] += rv * nDur
			}
		}
	}

	avgCap := make(map[string]float64, len(capResSec))
	for rk, val := range capResSec {
		if val > 0.0 {
			avgCap[rk] = val / evalDuration
		}
	}
	return capResSec, avgCap
}

// IntegrateClusterCapacity integrates physical cluster capacity (resource-seconds) over [startEpoch, endEpoch],
// returning (capResSec, avgCap). Uses piecewise-constant nodeTimeline when provided; otherwise integrates
// surviving nodes clipped to [creationTimestamp, deletionTimestamp].
func IntegrateClusterCapacity(
	nodes []map[string]any,
	startEpoch, endEpoch float64,
	nodeTimeline []map[string]any,
) (map[string]float64, map[string]float64) {
	typedNodes := make([]corev1.Node, 0, len(nodes))
	for _, m := range nodes {
		if n := decodeTypedNode(m); n != nil {
			typedNodes = append(typedNodes, *n)
		}
	}
	return integrateTypedClusterCapacity(typedNodes, startEpoch, endEpoch, nodeTimeline)
}

// CompletedEffectiveDuration returns (dEff, dFull) for a completed workload/pod within [startEpoch, endEpoch].
func CompletedEffectiveDuration(tStart, tFinish, startEpoch, endEpoch float64, cfgDur *float64) (float64, float64) {
	evalDuration, ok := validEvalWindow(startEpoch, endEpoch)
	if !ok || !isFiniteFloat(tStart) || !isFiniteFloat(tFinish) {
		return 0.0, 0.0
	}
	hasCfg := cfgDur != nil && isFiniteFloat(*cfgDur) && *cfgDur > 0.0

	if tStart >= endEpoch || tFinish <= startEpoch {
		if hasCfg {
			return 0.0, *cfgDur
		}
		return 0.0, 0.0
	}

	inWindowWall := math.Max(0.0, math.Min(tFinish, endEpoch)-math.Max(tStart, startEpoch))
	if !hasCfg {
		return inWindowWall, inWindowWall
	}

	dFull := *cfgDur
	maxPossible := math.Min(dFull, evalDuration)
	var dEff float64
	if inWindowWall <= 0.0 {
		if tFinish >= tStart {
			dEff = math.Min(maxPossible, 1.0)
		} else {
			dEff = 0.0
		}
	} else if tStart >= startEpoch && tFinish <= endEpoch && math.Abs(inWindowWall-maxPossible) <= 1.5 {
		dEff = maxPossible
	} else {
		dEff = math.Min(maxPossible, inWindowWall)
	}
	return dEff, dFull
}

// RunningEffectiveDuration returns (dEff, dFull) for an active pod/workload running uninterrupted at endEpoch.
func RunningEffectiveDuration(tStart, startEpoch, endEpoch float64, cfgDur *float64) (float64, float64) {
	if _, ok := validEvalWindow(startEpoch, endEpoch); !ok || !isFiniteFloat(tStart) {
		return 0.0, 0.0
	}
	effectiveStart := math.Max(startEpoch, math.Min(tStart, endEpoch))
	elapsed := math.Max(0.0, endEpoch-effectiveStart)
	if cfgDur != nil && isFiniteFloat(*cfgDur) && *cfgDur > 0.0 {
		dFull := *cfgDur
		return math.Min(dFull, elapsed), dFull
	}
	return elapsed, elapsed
}

// MergeSaturationAccumulators sums multiple per-cluster saturation accumulators into one fleet accumulator.
func MergeSaturationAccumulators(accumulators []*SaturationAccumulator) *SaturationAccumulator {
	merged := NewSaturationAccumulator()
	for _, a := range accumulators {
		if a == nil {
			continue
		}
		for rk, val := range a.EffResSecCompleted {
			merged.EffResSecCompleted[rk] += val
		}
		for rk, val := range a.EffResSecActive {
			merged.EffResSecActive[rk] += val
		}
		for rk, val := range a.FullDurResSecQual {
			merged.FullDurResSecQual[rk] += val
		}
		merged.CntCompleted += a.CntCompleted
		merged.CntActiveEnd += a.CntActiveEnd
		merged.CntExcludedInterrupted += a.CntExcludedInterrupted
		merged.CntAdmittedPendingPods += a.CntAdmittedPendingPods
		merged.CntPending += a.CntPending
		merged.PodsCompleted += a.PodsCompleted
		merged.PodsActiveEnd += a.PodsActiveEnd
		merged.PodsExcludedInterrupted += a.PodsExcludedInterrupted
		merged.PodsAdmittedPendingPods += a.PodsAdmittedPendingPods
		merged.PodsPending += a.PodsPending
		merged.CntInfraCompleted += a.CntInfraCompleted
		merged.CntInfraActive += a.CntInfraActive
	}
	return merged
}

func formatCompactSISafe(val float64) string {
	absV := math.Abs(val)
	switch {
	case absV >= 1e12:
		return fmt.Sprintf("%.2fT", val/1e12)
	case absV >= 1e9:
		return fmt.Sprintf("%.2fG", val/1e9)
	case absV >= 1e6:
		return fmt.Sprintf("%.2fM", val/1e6)
	case absV >= 1e4:
		return fmt.Sprintf("%.2fk", val/1e3)
	default:
		return fmt.Sprintf("%.1f", val)
	}
}

func formatMemorySecondsPair(usedGiBSec, capGiBSec float64) string {
	maxV := math.Max(math.Abs(usedGiBSec), math.Abs(capGiBSec))
	const (
		tibInGiB = 1024.0
		pibInGiB = 1024.0 * 1024.0
		eibInGiB = 1024.0 * 1024.0 * 1024.0
	)
	switch {
	case maxV >= eibInGiB:
		return fmt.Sprintf("%.2f / %.2f EiB-s", usedGiBSec/eibInGiB, capGiBSec/eibInGiB)
	case maxV >= pibInGiB:
		return fmt.Sprintf("%.2f / %.2f PiB-s", usedGiBSec/pibInGiB, capGiBSec/pibInGiB)
	case maxV >= tibInGiB:
		return fmt.Sprintf("%.2f / %.2f TiB-s", usedGiBSec/tibInGiB, capGiBSec/tibInGiB)
	default:
		return fmt.Sprintf("%.1f / %.1f GiB-s", usedGiBSec, capGiBSec)
	}
}

func formatResourceSecondsPair(used, cap float64, rk string) string {
	if rk == "memory" || rk == "ephemeral-storage" {
		return formatMemorySecondsPair(used, cap)
	}
	unitLbl := ""
	switch rk {
	case "cpu":
		unitLbl = "core-s"
	default:
		parts := strings.Split(rk, "/")
		unitLbl = parts[len(parts)-1] + "-s"
	}
	return fmt.Sprintf("%s / %s %s", formatCompactSISafe(used), formatCompactSISafe(cap), unitLbl)
}

// FormatSaturationReport formats integrated capacity and accumulated workload work into Section 5.4 rows & subtitle.
func FormatSaturationReport(
	capResSec map[string]float64,
	avgCap map[string]float64,
	acc *SaturationAccumulator,
	evalDuration float64,
) ([][]string, string) {
	if acc == nil {
		acc = NewSaturationAccumulator()
	}
	if !isFiniteFloat(evalDuration) || evalDuration < 0.0 {
		evalDuration = 0.0
	}
	var accelKeys []string
	for rk, v := range capResSec {
		if rk != "cpu" && rk != "memory" && rk != "pods" && v > 0.0 {
			accelKeys = append(accelKeys, rk)
		}
	}
	slices.Sort(accelKeys)

	orderedRes := make([]string, 0, len(accelKeys)+3)
	orderedRes = append(orderedRes, accelKeys...)
	for _, rk := range []string{"cpu", "memory", "pods"} {
		if capResSec[rk] > 0.0 {
			orderedRes = append(orderedRes, rk)
		}
	}

	rows := make([][]string, 0, len(orderedRes))
	for _, rk := range orderedRes {
		denom := capResSec[rk]
		if denom <= 0.0 {
			continue
		}
		cVal := avgCap[rk]
		compS := acc.EffResSecCompleted[rk]
		actS := acc.EffResSecActive[rk]
		totEffS := compS + actS
		fullS := acc.FullDurResSecQual[rk]

		effPct := (totEffS / denom) * 100.0
		compPct := (compS / denom) * 100.0
		actPct := (actS / denom) * 100.0
		fullPct := (fullS / denom) * 100.0

		rows = append(rows, []string{
			rk,
			schema.FormatResourceQuantity(cVal, rk, false),
			fmt.Sprintf("%.2f%%", effPct),
			fmt.Sprintf("%.2f%%", compPct),
			fmt.Sprintf("%.2f%%", actPct),
			fmt.Sprintf("%.2f%%", fullPct),
			formatResourceSecondsPair(totEffS, denom, rk),
		})
	}

	infraPart := ""
	if acc.CntInfraCompleted+acc.CntInfraActive > 0 {
		infraPart = fmt.Sprintf(
			" | Initial Infra Pods: %d (completed=%d, active_at_end=%d)",
			acc.CntInfraCompleted+acc.CntInfraActive,
			acc.CntInfraCompleted,
			acc.CntInfraActive,
		)
	}
	admittedPendingPart := ""
	if acc.CntAdmittedPendingPods > 0 {
		admittedPendingPart = fmt.Sprintf(
			" | Admitted (pending pods): %d [%d pods]",
			acc.CntAdmittedPendingPods,
			acc.PodsAdmittedPendingPods,
		)
	}
	unadmittedStr := strconv.Itoa(acc.CntPending)
	if acc.CntPending > 0 && acc.PodsPending > 0 {
		unadmittedStr = fmt.Sprintf("%d [%d pods]", acc.CntPending, acc.PodsPending)
	}

	subtitle := fmt.Sprintf(
		"    Eval Window: %.1fs | Qualifying Workloads: %d (completed=%d [%d pods], active_at_end=%d [%d pods])%s | Excluded (preempted/reclaimed/failed): %d [%d pods]%s | Unadmitted: %s\n"+
			"    Note: CLUSTER CAP reflects physical installed capacity (including unhealthy/tainted nodes).",
		evalDuration,
		acc.CntCompleted+acc.CntActiveEnd,
		acc.CntCompleted, acc.PodsCompleted,
		acc.CntActiveEnd, acc.PodsActiveEnd,
		infraPart,
		acc.CntExcludedInterrupted, acc.PodsExcludedInterrupted,
		admittedPendingPart,
		unadmittedStr,
	)
	return rows, subtitle
}

func computeTypedSaturationComponents(
	typedSnap *k8sclient.TypedClusterSnapshot,
	startEpoch, endEpoch float64,
) *SaturationComponents {
	if typedSnap == nil {
		return nil
	}
	if _, ok := validEvalWindow(startEpoch, endEpoch); !ok {
		return nil
	}
	if len(typedSnap.Nodes) == 0 && len(typedSnap.NodeCapacityTimeline) == 0 {
		return nil
	}
	capResSec, avgCap := integrateTypedClusterCapacity(typedSnap.Nodes, startEpoch, endEpoch, typedSnap.NodeCapacityTimeline)
	if len(capResSec) == 0 {
		return nil
	}
	podsByWLKey, podsByPodName, infraPods := partitionAndIndexTypedPods(typedSnap.Pods)
	acc := NewSaturationAccumulator()
	accumulateTypedKueueWorkloads(acc, typedSnap.Workloads, podsByWLKey, podsByPodName, startEpoch, endEpoch)
	accumulateTypedInfraPods(acc, infraPods, startEpoch, endEpoch)
	return &SaturationComponents{
		CapResSec: capResSec,
		AvgCap:    avgCap,
		Acc:       acc,
	}
}

// ComputeSaturationComponents computes raw (CapResSec, AvgCap, Acc) for a single cluster snapshot.
func ComputeSaturationComponents(snapshot map[string]any, startEpoch, endEpoch float64) *SaturationComponents {
	if snapshot == nil {
		return nil
	}
	typedSnap := k8sclient.DecodeTypedClusterSnapshot(snapshot)
	return computeTypedSaturationComponents(typedSnap, startEpoch, endEpoch)
}

// ComputeEffectiveClusterSaturation computes Section 5.4 effective uninterrupted cluster saturation
// rows and subtitle across all cluster resources.
func ComputeEffectiveClusterSaturation(snapshot map[string]any, startEpoch, endEpoch float64) ([][]string, string) {
	evalDuration, ok := validEvalWindow(startEpoch, endEpoch)
	if !ok {
		return [][]string{}, ""
	}
	comp := ComputeSaturationComponents(snapshot, startEpoch, endEpoch)
	if comp == nil {
		return [][]string{}, ""
	}
	return FormatSaturationReport(comp.CapResSec, comp.AvgCap, comp.Acc, evalDuration)
}
