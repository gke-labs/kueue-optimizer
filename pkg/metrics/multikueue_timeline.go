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
	"maps"
	"math"
	"sort"
)

type capTimelineStep struct {
	epoch float64
	cap   map[string]float64
}

func workerCapacitySteps(wSnap map[string]any, startEpoch float64) []capTimelineStep {
	if timeline := asMapSlice(wSnap["nodeCapacityTimeline"]); len(timeline) > 0 {
		byEpoch := make(map[float64]map[string]float64, len(timeline))
		for _, entry := range timeline {
			rawEp, ok := entry["epoch"]
			if !ok || rawEp == nil {
				continue
			}
			if _, isBool := rawEp.(bool); isBool {
				continue
			}
			ep, ok := parseFloatAny(rawEp)
			if !ok || math.IsNaN(ep) || math.IsInf(ep, 0) {
				continue
			}
			rawCap := asMap(entry["capacity"])
			if rawCap == nil {
				rawCap = asMap(entry["allocatable"])
			}
			byEpoch[ep] = parseCapacityMapping(rawCap)
		}
		if len(byEpoch) > 0 {
			eps := make([]float64, 0, len(byEpoch))
			for ep := range byEpoch {
				eps = append(eps, ep)
			}
			sort.Float64s(eps)
			steps := make([]capTimelineStep, len(eps))
			for i, ep := range eps {
				steps[i] = capTimelineStep{epoch: ep, cap: byEpoch[ep]}
			}
			return steps
		}
	}

	nodes := asMapSlice(wSnap["nodes"])
	if len(nodes) == 0 {
		return nil
	}
	initialCap := make(map[string]float64)
	deltasByTS := make(map[float64]map[string]float64)
	for _, node := range nodes {
		meta := asMap(node["metadata"])
		st := asMap(node["status"])
		rawAlloc := asMap(st["allocatable"])
		if len(rawAlloc) == 0 {
			rawAlloc = asMap(st["capacity"])
		}
		alloc := parseCapacityMapping(rawAlloc)
		if len(alloc) == 0 {
			continue
		}
		tCreated, hasCreated := parseRFC3339Opt(meta["creationTimestamp"])
		tDeleted, hasDeleted := parseRFC3339Opt(meta["deletionTimestamp"])
		if hasDeleted && tDeleted <= startEpoch {
			continue
		}
		if !hasCreated || tCreated <= startEpoch {
			for rk, rv := range alloc {
				initialCap[rk] += rv
			}
		} else {
			if deltasByTS[tCreated] == nil {
				deltasByTS[tCreated] = make(map[string]float64)
			}
			for rk, rv := range alloc {
				deltasByTS[tCreated][rk] += rv
			}
		}
		if hasDeleted {
			if deltasByTS[tDeleted] == nil {
				deltasByTS[tDeleted] = make(map[string]float64)
			}
			for rk, rv := range alloc {
				deltasByTS[tDeleted][rk] -= rv
			}
		}
	}

	steps := []capTimelineStep{{epoch: startEpoch, cap: maps.Clone(initialCap)}}
	running := maps.Clone(initialCap)
	tsList := make([]float64, 0, len(deltasByTS))
	for ts := range deltasByTS {
		tsList = append(tsList, ts)
	}
	sort.Float64s(tsList)
	for _, ts := range tsList {
		for rk, dv := range deltasByTS[ts] {
			nxt := running[rk] + dv
			if nxt > 1e-9 {
				running[rk] = nxt
			} else {
				delete(running, rk)
			}
		}
		steps = append(steps, capTimelineStep{epoch: ts, cap: maps.Clone(running)})
	}
	return steps
}

func synthesizeFleetNodeCapacityTimeline(workerSnaps map[string]map[string]any, startEpoch float64) []map[string]any {
	anyTimeline := false
	for _, snap := range workerSnaps {
		if len(asMapSlice(snap["nodeCapacityTimeline"])) > 0 {
			anyTimeline = true
			break
		}
	}
	if !anyTimeline {
		return nil
	}

	var perWorkerSteps [][]capTimelineStep
	transitionSet := map[float64]struct{}{startEpoch: {}}
	for _, snap := range workerSnaps {
		steps := workerCapacitySteps(snap, startEpoch)
		if len(steps) == 0 {
			continue
		}
		perWorkerSteps = append(perWorkerSteps, steps)
		for _, st := range steps {
			if st.epoch >= startEpoch-1e-3 {
				transitionSet[math.Max(startEpoch, st.epoch)] = struct{}{}
			}
		}
	}
	if len(perWorkerSteps) == 0 {
		return nil
	}

	capAt := func(steps []capTimelineStep, t float64) map[string]float64 {
		tol := 1e-9
		if t == startEpoch {
			tol = 1e-3
		}
		var cur map[string]float64
		matched := false
		for _, st := range steps {
			if st.epoch <= t+tol {
				cur = st.cap
				matched = true
			} else {
				break
			}
		}
		if !matched {
			return nil
		}
		return cur
	}

	var fleetTimeline []map[string]any
	var prevCap map[string]float64
	for _, t := range sortedFloatSet(transitionSet) {
		tot := make(map[string]float64)
		for _, steps := range perWorkerSteps {
			for rk, rv := range capAt(steps, t) {
				if rv > 0.0 {
					tot[rk] += rv
				}
			}
		}
		if prevCap == nil || !maps.Equal(tot, prevCap) {
			capAny := make(map[string]any, len(tot))
			for rk, rv := range tot {
				capAny[rk] = rv
			}
			fleetTimeline = append(fleetTimeline, map[string]any{"epoch": t, "capacity": capAny})
			prevCap = tot
		}
	}
	if len(fleetTimeline) == 0 {
		return nil
	}
	return fleetTimeline
}
