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
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// WorkerSaturationProvenance records snapshot source counts for one MultiKueue worker.
type WorkerSaturationProvenance struct {
	Nodes                   int `json:"nodes"`
	LiveWorkerWorkloads     int `json:"liveWorkerWorkloads"`
	ManagerRecoveredAfterGC int `json:"managerRecoveredAfterGc"`
	LiveWorkerPods          int `json:"liveWorkerPods"`
}

// WorkerSaturationReport holds per-worker Section 5b saturation table rows, subtitle, and provenance.
type WorkerSaturationReport struct {
	Rows       [][]string                 `json:"rows"`
	Subtitle   string                     `json:"subtitle"`
	Provenance WorkerSaturationProvenance `json:"provenance"`
}

// FleetSaturationReport holds Section 5 fleet and per-worker saturation results.
type FleetSaturationReport struct {
	FleetRows     [][]string                            `json:"fleetRows"`
	FleetSubtitle string                                `json:"fleetSubtitle"`
	PerWorker     map[string]WorkerSaturationReport     `json:"perWorker"`
	Provenance    map[string]WorkerSaturationProvenance `json:"provenance"`
	Warnings      []string                              `json:"warnings"`
}

func typedWorkloadClusterTarget(wl *kueuev1beta2.Workload) string {
	if wl == nil || wl.Status.ClusterName == nil {
		return ""
	}
	return strings.TrimSpace(*wl.Status.ClusterName)
}

func markTypedWorkloadStaleInterrupted(wl *kueuev1beta2.Workload) kueuev1beta2.Workload {
	if wl == nil {
		return kueuev1beta2.Workload{}
	}
	cp := wl.DeepCopy()
	updated := make([]metav1.Condition, 0, len(cp.Status.Conditions)+2)
	for _, c := range cp.Status.Conditions {
		if c.Type != "Admitted" && c.Type != "Evicted" {
			updated = append(updated, c)
		}
	}
	updated = append(updated,
		metav1.Condition{Type: "Admitted", Status: metav1.ConditionFalse, Reason: "WorkerOfflineStaleSnapshot"},
		metav1.Condition{Type: "Evicted", Status: metav1.ConditionTrue, Reason: "WorkerOfflineStaleSnapshot"},
	)
	cp.Status.Conditions = updated
	return *cp
}

func reconcileTypedWorkerWorkloadWithManager(wWL, mWL *kueuev1beta2.Workload, isWorkerStale bool) kueuev1beta2.Workload {
	mgrTerminal := schema.HasMetaConditionTrue(mWL.Status.Conditions, "Finished") ||
		schema.HasMetaConditionTrue(mWL.Status.Conditions, "Evicted") ||
		schema.HasMetaConditionTrue(mWL.Status.Conditions, "Preempted")
	if mgrTerminal {
		return *mWL.DeepCopy()
	}
	if isWorkerStale {
		if schema.HasMetaConditionTrue(mWL.Status.Conditions, "Admitted") || schema.HasMetaConditionTrue(wWL.Status.Conditions, "Admitted") {
			return markTypedWorkloadStaleInterrupted(mWL)
		}
		return *mWL.DeepCopy()
	}
	return *wWL.DeepCopy()
}

func workerSnapshotStaleness(
	bundle *MultiKueueMetricsBundle,
	wName string,
	outageIntervalsByWorker map[string][]OutageInterval,
) (bool, *float64) {
	if bundle == nil {
		return false, nil
	}
	payload := bundle.Workers[wName]
	var snap *k8sclient.ClusterSnapshot
	if payload != nil {
		snap = payload.Snapshot
	}
	var capturedAt *float64
	if snap != nil && snap.CapturedAtEpoch > 0 && isFiniteFloat(snap.CapturedAtEpoch) {
		f := snap.CapturedAtEpoch
		capturedAt = &f
	}

	capturedPreOrInOutage := false
	for _, iv := range outageIntervalsByWorker[wName] {
		if iv.UpAt == nil {
			if capturedAt == nil || *capturedAt <= iv.DownAt+2.0 {
				capturedPreOrInOutage = true
				break
			}
		} else if capturedAt != nil && *capturedAt >= iv.DownAt-1e-6 && *capturedAt < *iv.UpAt-1e-6 {
			capturedPreOrInOutage = true
			break
		}
	}

	payloadStale := (payload != nil && payload.SnapshotIsStale) || (snap != nil && snap.SnapshotIsStale)
	isStale := bundle.OfflineWorkers[wName] ||
		payloadStale ||
		capturedPreOrInOutage ||
		(capturedAt != nil && isFiniteFloat(bundle.EndEpoch) && *capturedAt < bundle.EndEpoch-2.0)

	return isStale, capturedAt
}

func mkOriginCopyRankTyped(wWL *kueuev1beta2.Workload, isWorkerStale bool) int {
	if wWL == nil {
		return 0
	}
	conds := wWL.Status.Conditions
	evicted := schema.HasMetaConditionTrue(conds, "Evicted") || schema.HasMetaConditionTrue(conds, "Preempted")
	cFin := schema.FindLastMetaCondition(conds, "Finished")
	finishedOK := cFin != nil && cFin.Status == metav1.ConditionTrue &&
		!schema.IsFailedFinishCondition(cFin.Reason, cFin.Message)
	if finishedOK && !evicted {
		return 3
	}
	if !isWorkerStale &&
		schema.HasMetaConditionTrue(conds, "Admitted") &&
		!schema.HasMetaConditionTrue(conds, "Finished") &&
		!evicted {
		return 2
	}
	if isWorkerStale {
		return 0
	}
	return 1
}

func isManagementLocalRunningOrCompletedTyped(wl *kueuev1beta2.Workload) bool {
	if wl == nil {
		return false
	}
	conds := wl.Status.Conditions
	if schema.HasMetaConditionTrue(conds, "Evicted") || schema.HasMetaConditionTrue(conds, "Preempted") {
		return false
	}
	if schema.HasMetaConditionTrue(conds, "Admitted") {
		return true
	}
	if cFin := schema.FindLastMetaCondition(conds, "Finished"); cFin != nil && cFin.Status == metav1.ConditionTrue {
		return !schema.IsFailedFinishCondition(cFin.Reason, cFin.Message)
	}
	return false
}

func workerSnapshotMissingCapacityTyped(
	bundle *MultiKueueMetricsBundle,
	wName string,
	payload *ChamberMetricsPayload,
	typedSnap *k8sclient.ClusterSnapshot,
) (bool, string) {
	if payload == nil || payload.Snapshot == nil || typedSnap == nil {
		ns := ""
		if payload != nil {
			ns = payload.Namespace
		}
		return true, fmt.Sprintf(
			"Cluster snapshot missing for worker '%s' (%s); excluding '%s' workloads from worker fleet saturation to avoid inflating utilization without node capacity.",
			wName, ns, wName,
		)
	}
	if bundle != nil && bundle.OfflineWorkers[wName] &&
		len(typedSnap.Nodes) == 0 &&
		len(typedSnap.NodeCapacityTimeline) == 0 {
		return true, fmt.Sprintf(
			"Offline worker '%s' (%s) snapshot has no nodes or nodeCapacityTimeline; excluding '%s' workloads from worker fleet saturation.",
			wName, payload.Namespace, wName,
		)
	}
	return false, ""
}

func reconcileMultiKueueTypedSnapshots(
	bundle *MultiKueueMetricsBundle,
) (
	map[string]*k8sclient.ClusterSnapshot,
	map[string]WorkerSaturationProvenance,
	[]kueuev1beta2.Workload,
	map[string]bool,
	[]string,
) {
	if bundle == nil {
		return map[string]*k8sclient.ClusterSnapshot{},
			map[string]WorkerSaturationProvenance{},
			nil,
			map[string]bool{},
			[]string{}
	}

	var mgrTypedSnap *k8sclient.ClusterSnapshot
	if bundle.Manager != nil {
		mgrTypedSnap = bundle.Manager.Snapshot
	}

	mgrByWorker := make(map[string][]*kueuev1beta2.Workload, len(bundle.Workers))
	for w := range bundle.Workers {
		mgrByWorker[w] = nil
	}
	mgrWLByKey := make(map[NamespacedKey]*kueuev1beta2.Workload)
	var mgrUnassigned []kueuev1beta2.Workload
	warnings := make([]string, 0)

	if mgrTypedSnap != nil {
		for i := range mgrTypedSnap.Workloads {
			wl := &mgrTypedSnap.Workloads[i]
			ns := cmp.Or(wl.Namespace, schema.DefaultNamespace)
			if schema.SatSystemNamespaces[ns] {
				continue
			}
			if wl.Name != "" {
				mgrWLByKey[NamespacedKey{Namespace: ns, Name: wl.Name}] = wl
			}
			target := typedWorkloadClusterTarget(wl)
			if _, knownWorker := mgrByWorker[target]; knownWorker {
				mgrByWorker[target] = append(mgrByWorker[target], wl)
			} else if target == "" {
				if !isManagementLocalRunningOrCompletedTyped(wl) {
					mgrUnassigned = append(mgrUnassigned, *wl)
				}
			} else {
				if isManagementLocalRunningOrCompletedTyped(wl) {
					warnings = append(warnings, fmt.Sprintf(
						"Manager workload '%s/%s' references unrecognized clusterName '%s'; skipped as management-local.",
						ns, wl.Name, target,
					))
				} else {
					mgrUnassigned = append(mgrUnassigned, *wl)
					warnings = append(warnings, fmt.Sprintf(
						"Manager workload '%s/%s' references unrecognized clusterName '%s'; routed to fleet-level unassigned.",
						ns, wl.Name, target,
					))
				}
			}
		}
	}

	outageIntervalsByWorker := collectWorkerOutageIntervals(bundle)
	workerNames := schema.SortedKeys(bundle.Workers)

	rawWorkerTyped := make(map[string]*k8sclient.ClusterSnapshot, len(workerNames))
	for _, wName := range workerNames {
		if payload := bundle.Workers[wName]; payload != nil && payload.Snapshot != nil {
			rawWorkerTyped[wName] = payload.Snapshot
		}
	}

	type originKey struct {
		origin string
		ns     string
		name   string
	}
	type originOwner struct {
		rank  int
		wName string
	}
	mkOriginOwner := make(map[originKey]originOwner)
	if mgrTypedSnap == nil {
		for _, wName := range workerNames {
			wIsStale, _ := workerSnapshotStaleness(bundle, wName, outageIntervalsByWorker)
			wTyped := rawWorkerTyped[wName]
			if wTyped == nil {
				continue
			}
			for i := range wTyped.Workloads {
				wWL := &wTyped.Workloads[i]
				origin := strings.TrimSpace(wWL.Labels["kueue.x-k8s.io/multikueue-origin"])
				if origin == "" || wWL.Name == "" {
					continue
				}
				wNS := cmp.Or(wWL.Namespace, schema.DefaultNamespace)
				okey := originKey{origin: origin, ns: wNS, name: wWL.Name}
				rank := mkOriginCopyRankTyped(wWL, wIsStale)
				if prev, exists := mkOriginOwner[okey]; !exists || rank > prev.rank {
					mkOriginOwner[okey] = originOwner{rank: rank, wName: wName}
				}
			}
		}
	}

	workerSnaps := make(map[string]*k8sclient.ClusterSnapshot, len(workerNames))
	provenance := make(map[string]WorkerSaturationProvenance, len(workerNames))
	missingCapByWorker := make(map[string]bool, len(workerNames))

	for _, wName := range workerNames {
		payload := bundle.Workers[wName]
		wTyped := rawWorkerTyped[wName]
		missingCap, missingWarn := workerSnapshotMissingCapacityTyped(bundle, wName, payload, wTyped)
		missingCapByWorker[wName] = missingCap
		if missingWarn != "" {
			warnings = append(warnings, missingWarn)
		}

		var nodes []corev1.Node
		var rawLiveWls []kueuev1beta2.Workload
		var rawPods []corev1.Pod
		var nodeTimeline []k8sclient.NodeCapacityPoint
		var priorityClasses map[string]int32
		var legacyPriorityClassNames map[[2]string]string
		if wTyped != nil {
			nodes = wTyped.Nodes
			rawLiveWls = wTyped.Workloads
			rawPods = wTyped.Pods
			nodeTimeline = wTyped.NodeCapacityTimeline
			priorityClasses = wTyped.PriorityClasses
			legacyPriorityClassNames = wTyped.LegacyPriorityClassNames
		}

		isWorkerStale, capturedAt := workerSnapshotStaleness(bundle, wName, outageIntervalsByWorker)

		var pods []corev1.Pod
		if isWorkerStale {
			for i := range rawPods {
				if cmp.Or(rawPods[i].Namespace, schema.DefaultNamespace) != schema.ChamberInfraNamespace {
					pods = append(pods, rawPods[i])
				}
			}
		} else {
			pods = rawPods
		}

		var reconciledWls []kueuev1beta2.Workload
		liveKeys := make(map[NamespacedKey]struct{})
		for i := range rawLiveWls {
			wWL := &rawLiveWls[i]
			wNS := cmp.Or(wWL.Namespace, schema.DefaultNamespace)
			wKey := NamespacedKey{Namespace: wNS, Name: wWL.Name}

			var mWL *kueuev1beta2.Workload
			if wWL.Name != "" {
				mWL = mgrWLByKey[wKey]
			}
			var effWL kueuev1beta2.Workload
			if mWL != nil {
				if typedWorkloadClusterTarget(mWL) != wName {
					continue
				}
				effWL = reconcileTypedWorkerWorkloadWithManager(wWL, mWL, isWorkerStale)
			} else {
				if mgrTypedSnap == nil && wWL.Name != "" {
					if origin := strings.TrimSpace(wWL.Labels["kueue.x-k8s.io/multikueue-origin"]); origin != "" {
						if owner, ok := mkOriginOwner[originKey{origin: origin, ns: wNS, name: wWL.Name}]; ok && owner.wName != wName {
							continue
						}
					}
				}
				if isWorkerStale && schema.HasMetaConditionTrue(wWL.Status.Conditions, "Admitted") && !schema.HasMetaConditionTrue(wWL.Status.Conditions, "Finished") {
					effWL = markTypedWorkloadStaleInterrupted(wWL)
				} else {
					effWL = *wWL
				}
			}
			reconciledWls = append(reconciledWls, effWL)
			if wWL.Name != "" {
				liveKeys[wKey] = struct{}{}
			}
		}

		supplemented := 0
		for _, mWL := range mgrByWorker[wName] {
			mKey := NamespacedKey{
				Namespace: cmp.Or(mWL.Namespace, schema.DefaultNamespace),
				Name:      mWL.Name,
			}
			if _, exists := liveKeys[mKey]; !exists {
				effMWL := *mWL
				if isWorkerStale && schema.HasMetaConditionTrue(mWL.Status.Conditions, "Admitted") && !schema.HasMetaConditionTrue(mWL.Status.Conditions, "Finished") {
					effMWL = markTypedWorkloadStaleInterrupted(mWL)
				}
				reconciledWls = append(reconciledWls, effMWL)
				liveKeys[mKey] = struct{}{}
				supplemented++
			}
		}

		provenance[wName] = WorkerSaturationProvenance{
			Nodes:                   len(nodes),
			LiveWorkerWorkloads:     len(reconciledWls) - supplemented,
			ManagerRecoveredAfterGC: supplemented,
			LiveWorkerPods:          len(pods),
		}
		capAt := 0.0
		if capturedAt != nil {
			capAt = *capturedAt
		} else if !isWorkerStale {
			capAt = bundle.EndEpoch
		}
		workerSnaps[wName] = &k8sclient.ClusterSnapshot{
			CapturedAtEpoch:          capAt,
			Nodes:                    nodes,
			Pods:                     pods,
			Workloads:                reconciledWls,
			PriorityClasses:          priorityClasses,
			NodeCapacityTimeline:     nodeTimeline,
			LegacyPriorityClassNames: legacyPriorityClassNames,
		}
	}

	return workerSnaps, provenance, mgrUnassigned, missingCapByWorker, warnings
}

// AggregateFleetSaturation computes Section 5 fleet and per-worker effective uninterrupted saturation
// in a single pass using typed Kubernetes structs.
func AggregateFleetSaturation(bundle *MultiKueueMetricsBundle) FleetSaturationReport {
	if bundle == nil {
		return FleetSaturationReport{
			FleetRows:  [][]string{},
			PerWorker:  map[string]WorkerSaturationReport{},
			Provenance: map[string]WorkerSaturationProvenance{},
			Warnings:   []string{},
		}
	}
	workerSnaps, provenance, mgrUnassigned, missingCapByWorker, warnings := reconcileMultiKueueTypedSnapshots(bundle)
	evalDuration, _ := validEvalWindow(bundle.StartEpoch, bundle.EndEpoch)

	workerNames := schema.SortedKeys(bundle.Workers)
	perWorker := make(map[string]WorkerSaturationReport, len(workerNames))
	fleetCapResSec := make(map[string]float64)
	var accumulators []*SaturationAccumulator

	for _, wName := range workerNames {
		wSnap := workerSnaps[wName]
		comp := ComputeSaturationComponents(wSnap, bundle.StartEpoch, bundle.EndEpoch)
		var wRows [][]string
		var wSub string
		if comp != nil {
			wRows, wSub = FormatSaturationReport(comp.CapResSec, comp.AvgCap, comp.Acc, evalDuration)
			for rk, val := range comp.CapResSec {
				fleetCapResSec[rk] += val
			}
			accumulators = append(accumulators, comp.Acc)
		} else {
			wRows = [][]string{}
			if !missingCapByWorker[wName] && evalDuration > 0.0 && wSnap != nil && len(wSnap.Workloads) > 0 {
				nodelessAcc := NewSaturationAccumulator()
				pByWL, pByName, _ := partitionAndIndexTypedPods(wSnap.Pods)
				accumulateTypedKueueWorkloads(nodelessAcc, wSnap.Workloads, pByWL, pByName, bundle.StartEpoch, bundle.EndEpoch)
				accumulators = append(accumulators, nodelessAcc)
			}
		}
		perWorker[wName] = WorkerSaturationReport{
			Rows:       wRows,
			Subtitle:   wSub,
			Provenance: provenance[wName],
		}
	}

	if len(mgrUnassigned) > 0 && evalDuration > 0.0 {
		unassignedAcc := NewSaturationAccumulator()
		for _, uWL := range iterDeduplicatedTypedWorkloads(mgrUnassigned) {
			cls := classifyTypedWorkloadForSaturation(uWL, nil, bundle.StartEpoch, bundle.EndEpoch)
			switch cls.Outcome {
			case "excluded_interrupted":
				unassignedAcc.CntExcludedInterrupted++
				unassignedAcc.PodsExcludedInterrupted += cls.PodCount
			case "admitted_pending_pods":
				unassignedAcc.CntAdmittedPendingPods++
				unassignedAcc.PodsAdmittedPendingPods += cls.PodCount
			case "pending":
				unassignedAcc.CntPending++
				unassignedAcc.PodsPending += cls.PodCount
			}
		}
		accumulators = append(accumulators, unassignedAcc)
	}

	fleetRows := make([][]string, 0)
	fleetSubtitle := ""
	if len(fleetCapResSec) > 0 && evalDuration > 0.0 {
		fleetAvgCap := make(map[string]float64, len(fleetCapResSec))
		for rk, val := range fleetCapResSec {
			if val > 0.0 {
				fleetAvgCap[rk] = val / evalDuration
			}
		}
		fleetAcc := MergeSaturationAccumulators(accumulators)
		fleetRows, fleetSubtitle = FormatSaturationReport(fleetCapResSec, fleetAvgCap, fleetAcc, evalDuration)
	}

	return FleetSaturationReport{
		FleetRows:     fleetRows,
		FleetSubtitle: fleetSubtitle,
		PerWorker:     perWorker,
		Provenance:    provenance,
		Warnings:      warnings,
	}
}
