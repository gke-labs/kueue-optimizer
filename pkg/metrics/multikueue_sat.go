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
	"math"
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
	return strings.TrimSpace(asString(asMap(wl["status"])["clusterName"]))
}

func withScopedNamespace(obj map[string]any, prefix string) map[string]any {
	out := maps.Clone(obj)
	if out == nil {
		out = make(map[string]any)
	}
	meta := maps.Clone(asMap(obj["metadata"]))
	if meta == nil {
		meta = make(map[string]any)
	}
	ns := defaultNamespace(asString(meta["namespace"]))
	if !SatSystemNamespaces[ns] {
		meta["namespace"] = prefix + "__" + ns
	}
	out["metadata"] = meta
	return out
}

func scopeSnapshotWorkloadsAndPods(workerName string, snap map[string]any) ([]map[string]any, []map[string]any) {
	rawWls := asMapSlice(snap["workloads"])
	scopedWls := make([]map[string]any, 0, len(rawWls))
	for _, wl := range rawWls {
		scopedWls = append(scopedWls, withScopedNamespace(wl, workerName))
	}
	rawPods := asMapSlice(snap["pods"])
	scopedPods := make([]map[string]any, 0, len(rawPods))
	for _, pod := range rawPods {
		scopedPods = append(scopedPods, withScopedNamespace(pod, workerName))
	}
	return scopedWls, scopedPods
}

func workloadHasTrueCondition(wl map[string]any, condType string) bool {
	for _, c := range asMapSlice(asMap(wl["status"])["conditions"]) {
		if asString(c["type"]) == condType && asString(c["status"]) == "True" {
			return true
		}
	}
	return false
}

func markWorkloadStaleInterrupted(wl map[string]any) map[string]any {
	out := maps.Clone(wl)
	if out == nil {
		out = make(map[string]any)
	}
	st := maps.Clone(asMap(wl["status"]))
	if st == nil {
		st = make(map[string]any)
	}
	existing := asMapSlice(st["conditions"])
	updated := make([]any, 0, len(existing)+2)
	for _, c := range existing {
		t := asString(c["type"])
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
	mgrTerminal := workloadHasTrueCondition(mWL, "Finished") ||
		workloadHasTrueCondition(mWL, "Evicted") ||
		workloadHasTrueCondition(mWL, "Preempted")
	if mgrTerminal {
		return mWL
	}
	if isWorkerStale {
		if workloadHasTrueCondition(mWL, "Admitted") || workloadHasTrueCondition(wWL, "Admitted") {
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
	payload := bundle.Workers[wName]
	rawSnap := payload.Snapshot
	var capturedAt *float64
	if rawSnap != nil {
		if rawCap, ok := rawSnap["capturedAtEpoch"]; ok && rawCap != nil {
			if _, isBool := rawCap.(bool); !isBool {
				if f, ok := parseFloatAny(rawCap); ok && !math.IsNaN(f) && !math.IsInf(f, 0) {
					capturedAt = &f
				}
			}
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
		if b, ok := rawSnap["snapshotIsStale"].(bool); ok && b {
			snapFlag = true
		}
	}
	isStale := bundle.OfflineWorkers[wName] ||
		payload.SnapshotIsStale ||
		snapFlag ||
		capturedPreOrInOutage ||
		(capturedAt != nil && *capturedAt < bundle.EndEpoch-2.0)

	return isStale, capturedAt
}

func mkOriginCopyRank(wWL map[string]any, isWorkerStale bool) int {
	finishedOK := false
	evicted := workloadHasTrueCondition(wWL, "Evicted") || workloadHasTrueCondition(wWL, "Preempted")
	for _, cond := range asMapSlice(asMap(wWL["status"])["conditions"]) {
		if asString(cond["type"]) == "Finished" && strings.EqualFold(asString(cond["status"]), "true") {
			if !IsFailedFinishCondition(asString(cond["reason"]), asString(cond["message"])) {
				finishedOK = true
				break
			}
		}
	}
	if finishedOK && !evicted {
		return 3
	}
	if !isWorkerStale &&
		workloadHasTrueCondition(wWL, "Admitted") &&
		!workloadHasTrueCondition(wWL, "Finished") &&
		!evicted {
		return 2
	}
	if isWorkerStale {
		return 0
	}
	return 1
}

func isManagementLocalRunningOrCompleted(wl map[string]any) bool {
	if workloadHasTrueCondition(wl, "Evicted") || workloadHasTrueCondition(wl, "Preempted") {
		return false
	}
	if workloadHasTrueCondition(wl, "Admitted") {
		return true
	}
	for _, cond := range asMapSlice(asMap(wl["status"])["conditions"]) {
		if asString(cond["type"]) == "Finished" && asString(cond["status"]) == "True" {
			return !IsFailedFinishCondition(asString(cond["reason"]), asString(cond["message"]))
		}
	}
	return false
}

func workerSnapshotMissingCapacity(
	bundle *MultiKueueMetricsBundle,
	wName string,
	payload *ChamberMetricsPayload,
) (bool, string) {
	if payload.Snapshot == nil {
		return true, fmt.Sprintf(
			"Cluster snapshot missing for worker '%s' (%s); excluding '%s' workloads from worker fleet saturation to avoid inflating utilization without node capacity.",
			wName, payload.Namespace, wName,
		)
	}
	if bundle.OfflineWorkers[wName] &&
		len(asMapSlice(payload.Snapshot["nodes"])) == 0 &&
		len(asMapSlice(payload.Snapshot["nodeCapacityTimeline"])) == 0 {
		return true, fmt.Sprintf(
			"Offline worker '%s' (%s) snapshot has no nodes or nodeCapacityTimeline; excluding '%s' workloads from worker fleet saturation.",
			wName, payload.Namespace, wName,
		)
	}
	return false, ""
}

func synthesizeMultiKueueWorkerSnapshotsDetailed(
	bundle *MultiKueueMetricsBundle,
	buildFleetSnapshot bool,
) (
	map[string]map[string]any,
	map[string]any,
	map[string]WorkerSaturationProvenance,
	[]map[string]any,
	[]string,
) {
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
		for _, wl := range asMapSlice(mgrSnap["workloads"]) {
			meta := asMap(wl["metadata"])
			ns := defaultNamespace(asString(meta["namespace"]))
			if SatSystemNamespaces[ns] {
				continue
			}
			name := asString(meta["name"])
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
	workerNames := sortedWorkerKeys(bundle.Workers)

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
			rawSnap := bundle.Workers[wName].Snapshot
			for _, wWL := range asMapSlice(rawSnap["workloads"]) {
				wMeta := asMap(wWL["metadata"])
				origin := strings.TrimSpace(asString(asMap(wMeta["labels"])["kueue.x-k8s.io/multikueue-origin"]))
				wWLName := asString(wMeta["name"])
				if origin == "" || wWLName == "" {
					continue
				}
				wNS := defaultNamespace(asString(wMeta["namespace"]))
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
	var fleetNodes []map[string]any
	var fleetWorkloads []map[string]any
	var fleetPods []map[string]any

	for _, wName := range workerNames {
		payload := bundle.Workers[wName]
		missingCap, missingWarn := workerSnapshotMissingCapacity(bundle, wName, payload)
		if missingWarn != "" {
			warnings = append(warnings, missingWarn)
		}
		rawSnap := payload.Snapshot
		nodes := asMapSlice(rawSnap["nodes"])
		rawLiveWls := asMapSlice(rawSnap["workloads"])
		rawPods := asMapSlice(rawSnap["pods"])

		isWorkerStale, capturedAt := workerSnapshotStaleness(bundle, wName, outageIntervalsByWorker)

		var pods []map[string]any
		if isWorkerStale {
			for _, p := range rawPods {
				if defaultNamespace(asString(asMap(p["metadata"])["namespace"])) != schema.ChamberInfraNamespace {
					pods = append(pods, p)
				}
			}
		} else {
			pods = rawPods
		}

		var reconciledWls []map[string]any
		liveKeys := make(map[NamespacedKey]struct{})
		for _, wWL := range rawLiveWls {
			wMeta := asMap(wWL["metadata"])
			wNS := defaultNamespace(asString(wMeta["namespace"]))
			wWLName := asString(wMeta["name"])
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
					if origin := strings.TrimSpace(asString(asMap(wMeta["labels"])["kueue.x-k8s.io/multikueue-origin"])); origin != "" {
						if owner, ok := mkOriginOwner[originKey{origin: origin, ns: wNS, name: wWLName}]; ok && owner.wName != wName {
							continue
						}
					}
				}
				if isWorkerStale && workloadHasTrueCondition(wWL, "Admitted") && !workloadHasTrueCondition(wWL, "Finished") {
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
			mMeta := asMap(mWL["metadata"])
			mKey := NamespacedKey{
				Namespace: defaultNamespace(asString(mMeta["namespace"])),
				Name:      asString(mMeta["name"]),
			}
			if _, exists := liveKeys[mKey]; !exists {
				effMWL := mWL
				if isWorkerStale && workloadHasTrueCondition(mWL, "Admitted") && !workloadHasTrueCondition(mWL, "Finished") {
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
			if tl := asMapSlice(rawSnap["nodeCapacityTimeline"]); len(tl) > 0 {
				wSnap["nodeCapacityTimeline"] = tl
			}
		}
		workerSnaps[wName] = wSnap

		if buildFleetSnapshot && !missingCap {
			fleetNodes = append(fleetNodes, nodes...)
			sWls, sPods := scopeSnapshotWorkloadsAndPods(wName, wSnap)
			fleetWorkloads = append(fleetWorkloads, sWls...)
			fleetPods = append(fleetPods, sPods...)
		}
	}

	var fleetSnap map[string]any
	if buildFleetSnapshot {
		for _, uWL := range mgrUnassigned {
			fleetWorkloads = append(fleetWorkloads, withScopedNamespace(uWL, "manager"))
		}
		fleetTimeline := synthesizeFleetNodeCapacityTimeline(workerSnaps, bundle.StartEpoch)
		if len(fleetNodes) > 0 || len(fleetTimeline) > 0 {
			fleetSnap = map[string]any{
				"capturedAtEpoch": bundle.EndEpoch,
				"nodes":           fleetNodes,
				"workloads":       fleetWorkloads,
				"pods":            fleetPods,
			}
			if len(fleetTimeline) > 0 {
				fleetSnap["nodeCapacityTimeline"] = fleetTimeline
			}
		}
	}

	return workerSnaps, fleetSnap, provenance, mgrUnassigned, warnings
}

// SynthesizeMultiKueueWorkerSnapshots builds reconciled per-worker and fleet snapshots combining
// live worker state with management Workload records (recovering GC'd finished workloads).
func SynthesizeMultiKueueWorkerSnapshots(
	bundle *MultiKueueMetricsBundle,
) (map[string]map[string]any, map[string]any, map[string]WorkerSaturationProvenance) {
	workerSnaps, fleetSnap, provenance, _, _ := synthesizeMultiKueueWorkerSnapshotsDetailed(bundle, true)
	return workerSnaps, fleetSnap, provenance
}

// AggregateFleetSaturation computes Section 5 fleet and per-worker effective uninterrupted saturation
// in a single pass.
func AggregateFleetSaturation(bundle *MultiKueueMetricsBundle) FleetSaturationReport {
	workerSnaps, _, provenance, mgrUnassigned, warnings := synthesizeMultiKueueWorkerSnapshotsDetailed(bundle, false)
	evalDuration := math.Max(0.0, bundle.EndEpoch-bundle.StartEpoch)

	workerNames := sortedWorkerKeys(bundle.Workers)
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
			if !missingCap && evalDuration > 0.0 && len(asMapSlice(wSnap["workloads"])) > 0 {
				nodelessAcc := NewSaturationAccumulator()
				pByWL, pByName, _ := PartitionAndIndexPods(asMapSlice(wSnap["pods"]))
				accumulateKueueWorkloads(nodelessAcc, asMapSlice(wSnap["workloads"]), pByWL, pByName, bundle.StartEpoch, bundle.EndEpoch)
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
