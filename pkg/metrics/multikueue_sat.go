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
	"fmt"
	"maps"
	"strings"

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

func workloadClusterTarget(wl map[string]any) string {
	return strings.TrimSpace(schema.AnyToString(schema.AsMap(wl["status"])["clusterName"]))
}

func markWorkloadStaleInterrupted(wl map[string]any) map[string]any {
	out := maps.Clone(wl)
	if out == nil {
		out = make(map[string]any)
	}
	st := maps.Clone(schema.AsMap(wl["status"]))
	if st == nil {
		st = make(map[string]any)
	}
	existing := schema.SliceOfMaps(st["conditions"])
	updated := make([]any, 0, len(existing)+2)
	for _, c := range existing {
		t := schema.AnyToString(c["type"])
		if t != "Admitted" && t != "Evicted" {
			updated = append(updated, c)
		}
	}
	updated = append(updated,
		map[string]any{"type": "Admitted", "status": "False", "reason": "WorkerOfflineStaleSnapshot"},
		map[string]any{"type": "Evicted", "status": "True", "reason": "WorkerOfflineStaleSnapshot"},
	)
	st["conditions"] = updated
	out["status"] = st
	return out
}

func reconcileWorkerWorkloadWithManager(wWL, mWL map[string]any, isWorkerStale bool) map[string]any {
	mgrTerminal := schema.HasConditionTrue(mWL, "Finished") ||
		schema.HasConditionTrue(mWL, "Evicted") ||
		schema.HasConditionTrue(mWL, "Preempted")
	if mgrTerminal {
		return mWL
	}
	if isWorkerStale {
		if schema.HasConditionTrue(mWL, "Admitted") || schema.HasConditionTrue(wWL, "Admitted") {
			return markWorkloadStaleInterrupted(mWL)
		}
		return mWL
	}
	return wWL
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
	var rawSnap map[string]any
	if payload != nil {
		rawSnap = payload.Snapshot
	}
	var capturedAt *float64
	if rawSnap != nil {
		if f, ok := parseFloatAny(rawSnap["capturedAtEpoch"]); ok {
			capturedAt = &f
		}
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

	snapFlag := false
	if rawSnap != nil {
		if b, ok := schema.AsBool(rawSnap["snapshotIsStale"]); ok && b {
			snapFlag = true
		}
	}
	payloadStale := payload != nil && payload.SnapshotIsStale
	isStale := bundle.OfflineWorkers[wName] ||
		payloadStale ||
		snapFlag ||
		capturedPreOrInOutage ||
		(capturedAt != nil && isFiniteFloat(bundle.EndEpoch) && *capturedAt < bundle.EndEpoch-2.0)

	return isStale, capturedAt
}

func mkOriginCopyRank(wWL map[string]any, isWorkerStale bool) int {
	evicted := schema.HasConditionTrue(wWL, "Evicted") || schema.HasConditionTrue(wWL, "Preempted")
	cFin := schema.GetCondition(wWL, "Finished")
	finishedOK := cFin != nil && isTrueString(cFin["status"]) &&
		!schema.IsFailedFinishCondition(schema.AnyToString(cFin["reason"]), schema.AnyToString(cFin["message"]))
	if finishedOK && !evicted {
		return 3
	}
	if !isWorkerStale &&
		schema.HasConditionTrue(wWL, "Admitted") &&
		!schema.HasConditionTrue(wWL, "Finished") &&
		!evicted {
		return 2
	}
	if isWorkerStale {
		return 0
	}
	return 1
}

func isManagementLocalRunningOrCompleted(wl map[string]any) bool {
	if schema.HasConditionTrue(wl, "Evicted") || schema.HasConditionTrue(wl, "Preempted") {
		return false
	}
	if schema.HasConditionTrue(wl, "Admitted") {
		return true
	}
	if cFin := schema.GetCondition(wl, "Finished"); cFin != nil && schema.AsString(cFin["status"]) == "True" {
		return !schema.IsFailedFinishCondition(schema.AnyToString(cFin["reason"]), schema.AnyToString(cFin["message"]))
	}
	return false
}

func workerSnapshotMissingCapacity(
	bundle *MultiKueueMetricsBundle,
	wName string,
	payload *ChamberMetricsPayload,
) (bool, string) {
	if payload == nil || payload.Snapshot == nil {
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
		len(schema.SliceOfMaps(payload.Snapshot["nodes"])) == 0 &&
		len(schema.SliceOfMaps(payload.Snapshot["nodeCapacityTimeline"])) == 0 {
		return true, fmt.Sprintf(
			"Offline worker '%s' (%s) snapshot has no nodes or nodeCapacityTimeline; excluding '%s' workloads from worker fleet saturation.",
			wName, payload.Namespace, wName,
		)
	}
	return false, ""
}

func reconcileMultiKueueWorkerSnapshots(
	bundle *MultiKueueMetricsBundle,
) (
	map[string]map[string]any,
	map[string]WorkerSaturationProvenance,
	[]map[string]any,
	[]string,
) {
	if bundle == nil {
		return map[string]map[string]any{}, map[string]WorkerSaturationProvenance{}, nil, []string{}
	}
	var mgrSnap map[string]any
	if bundle.Manager != nil {
		mgrSnap = bundle.Manager.Snapshot
	}
	mgrByWorker := make(map[string][]map[string]any, len(bundle.Workers))
	for w := range bundle.Workers {
		mgrByWorker[w] = nil
	}
	mgrWLByKey := make(map[NamespacedKey]map[string]any)
	var mgrUnassigned []map[string]any
	warnings := make([]string, 0)

	if mgrSnap != nil {
		for _, wl := range schema.SliceOfMaps(mgrSnap["workloads"]) {
			ns := defaultNamespace(schema.MetaNamespace(wl))
			if schema.SatSystemNamespaces[ns] {
				continue
			}
			name := schema.MetaName(wl)
			if name != "" {
				mgrWLByKey[NamespacedKey{Namespace: ns, Name: name}] = wl
			}
			target := workloadClusterTarget(wl)
			if _, knownWorker := mgrByWorker[target]; knownWorker {
				mgrByWorker[target] = append(mgrByWorker[target], wl)
			} else if target == "" {
				if !isManagementLocalRunningOrCompleted(wl) {
					mgrUnassigned = append(mgrUnassigned, wl)
				}
			} else {
				if isManagementLocalRunningOrCompleted(wl) {
					warnings = append(warnings, fmt.Sprintf(
						"Manager workload '%s/%s' references unrecognized clusterName '%s'; skipped as management-local.",
						ns, name, target,
					))
				} else {
					mgrUnassigned = append(mgrUnassigned, wl)
					warnings = append(warnings, fmt.Sprintf(
						"Manager workload '%s/%s' references unrecognized clusterName '%s'; routed to fleet-level unassigned.",
						ns, name, target,
					))
				}
			}
		}
	}

	outageIntervalsByWorker := collectWorkerOutageIntervals(bundle)
	workerNames := schema.SortedKeys(bundle.Workers)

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
	if mgrSnap == nil {
		for _, wName := range workerNames {
			wIsStale, _ := workerSnapshotStaleness(bundle, wName, outageIntervalsByWorker)
			var rawSnap map[string]any
			if payload := bundle.Workers[wName]; payload != nil {
				rawSnap = payload.Snapshot
			}
			for _, wWL := range schema.SliceOfMaps(rawSnap["workloads"]) {
				origin := strings.TrimSpace(schema.AnyToString(schema.MetaLabels(wWL)["kueue.x-k8s.io/multikueue-origin"]))
				wWLName := schema.MetaName(wWL)
				if origin == "" || wWLName == "" {
					continue
				}
				wNS := defaultNamespace(schema.MetaNamespace(wWL))
				okey := originKey{origin: origin, ns: wNS, name: wWLName}
				rank := mkOriginCopyRank(wWL, wIsStale)
				if prev, exists := mkOriginOwner[okey]; !exists || rank > prev.rank {
					mkOriginOwner[okey] = originOwner{rank: rank, wName: wName}
				}
			}
		}
	}

	workerSnaps := make(map[string]map[string]any, len(workerNames))
	provenance := make(map[string]WorkerSaturationProvenance, len(workerNames))

	for _, wName := range workerNames {
		payload := bundle.Workers[wName]
		if _, missingWarn := workerSnapshotMissingCapacity(bundle, wName, payload); missingWarn != "" {
			warnings = append(warnings, missingWarn)
		}
		var rawSnap map[string]any
		if payload != nil {
			rawSnap = payload.Snapshot
		}
		nodes := schema.SliceOfMaps(rawSnap["nodes"])
		rawLiveWls := schema.SliceOfMaps(rawSnap["workloads"])
		rawPods := schema.SliceOfMaps(rawSnap["pods"])

		isWorkerStale, capturedAt := workerSnapshotStaleness(bundle, wName, outageIntervalsByWorker)

		var pods []map[string]any
		if isWorkerStale {
			for _, p := range rawPods {
				if defaultNamespace(schema.MetaNamespace(p)) != schema.ChamberInfraNamespace {
					pods = append(pods, p)
				}
			}
		} else {
			pods = rawPods
		}

		var reconciledWls []map[string]any
		liveKeys := make(map[NamespacedKey]struct{})
		for _, wWL := range rawLiveWls {
			wNS := defaultNamespace(schema.MetaNamespace(wWL))
			wWLName := schema.MetaName(wWL)
			wKey := NamespacedKey{Namespace: wNS, Name: wWLName}

			var mWL map[string]any
			if wWLName != "" {
				mWL = mgrWLByKey[wKey]
			}
			var effWL map[string]any
			if mWL != nil {
				if workloadClusterTarget(mWL) != wName {
					continue
				}
				effWL = reconcileWorkerWorkloadWithManager(wWL, mWL, isWorkerStale)
			} else {
				if mgrSnap == nil && wWLName != "" {
					if origin := strings.TrimSpace(schema.AnyToString(schema.MetaLabels(wWL)["kueue.x-k8s.io/multikueue-origin"])); origin != "" {
						if owner, ok := mkOriginOwner[originKey{origin: origin, ns: wNS, name: wWLName}]; ok && owner.wName != wName {
							continue
						}
					}
				}
				if isWorkerStale && schema.HasConditionTrue(wWL, "Admitted") && !schema.HasConditionTrue(wWL, "Finished") {
					effWL = markWorkloadStaleInterrupted(wWL)
				} else {
					effWL = wWL
				}
			}
			reconciledWls = append(reconciledWls, effWL)
			if wWLName != "" {
				liveKeys[wKey] = struct{}{}
			}
		}

		supplemented := 0
		for _, mWL := range mgrByWorker[wName] {
			mKey := NamespacedKey{
				Namespace: defaultNamespace(schema.MetaNamespace(mWL)),
				Name:      schema.MetaName(mWL),
			}
			if _, exists := liveKeys[mKey]; !exists {
				effMWL := mWL
				if isWorkerStale && schema.HasConditionTrue(mWL, "Admitted") && !schema.HasConditionTrue(mWL, "Finished") {
					effMWL = markWorkloadStaleInterrupted(mWL)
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
		wSnap := map[string]any{
			"nodes":     nodes,
			"workloads": reconciledWls,
			"pods":      pods,
		}
		if capturedAt != nil {
			wSnap["capturedAtEpoch"] = *capturedAt
		} else if !isWorkerStale {
			wSnap["capturedAtEpoch"] = bundle.EndEpoch
		}
		if isWorkerStale {
			wSnap["snapshotIsStale"] = true
		}
		if rawSnap != nil && rawSnap["nodeCapacityTimeline"] != nil {
			if tl := schema.SliceOfMaps(rawSnap["nodeCapacityTimeline"]); len(tl) > 0 {
				wSnap["nodeCapacityTimeline"] = tl
			}
		}
		workerSnaps[wName] = wSnap
	}

	return workerSnaps, provenance, mgrUnassigned, warnings
}

// AggregateFleetSaturation computes Section 5 fleet and per-worker effective uninterrupted saturation
// in a single pass.
func AggregateFleetSaturation(bundle *MultiKueueMetricsBundle) FleetSaturationReport {
	if bundle == nil {
		return FleetSaturationReport{
			FleetRows:  [][]string{},
			PerWorker:  map[string]WorkerSaturationReport{},
			Provenance: map[string]WorkerSaturationProvenance{},
			Warnings:   []string{},
		}
	}
	workerSnaps, provenance, mgrUnassigned, warnings := reconcileMultiKueueWorkerSnapshots(bundle)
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
			payload := bundle.Workers[wName]
			missingCap, _ := workerSnapshotMissingCapacity(bundle, wName, payload)
			if !missingCap && evalDuration > 0.0 && len(schema.SliceOfMaps(wSnap["workloads"])) > 0 {
				nodelessAcc := NewSaturationAccumulator()
				pByWL, pByName, _ := PartitionAndIndexPods(schema.SliceOfMaps(wSnap["pods"]))
				accumulateKueueWorkloads(nodelessAcc, schema.SliceOfMaps(wSnap["workloads"]), pByWL, pByName, bundle.StartEpoch, bundle.EndEpoch)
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
		for _, uWL := range IterDeduplicatedKueueWorkloads(mgrUnassigned) {
			cls := ClassifyWorkloadForSaturation(uWL, nil, bundle.StartEpoch, bundle.EndEpoch)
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
