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

package schema

import (
	"fmt"
	"maps"
	"math"
	"slices"
	"sort"
	"strings"
)

// LookupOptions supplies optional disambiguation hints for ExecutionTimeIndex lookups.
type LookupOptions struct {
	ParentJobSetName string
	CreationEpoch    *float64
	IncarnationIndex *int
}

// WorkloadExecutionInfo holds indexed execution timing metadata for a single workload
// aggregated from execution-time.json.
type WorkloadExecutionInfo struct {
	WorkloadName                 string
	Namespace                    string
	OwnerKind                    string
	OwnerName                    string
	LocalQueueName               string
	ClusterQueueName             string
	AssignedClusterName          string
	AssignedClusterHistory       []string
	MultiKueueOrigin             string
	PrebuiltWorkloadName         string
	PriorityClassName            string
	Priority                     *int
	PodSetAssignments            []map[string]any
	UnhealthyNodes               []string
	CreationEpoch                *float64
	FullDurationSec              *float64
	FullEndEpoch                 *float64
	TerminalEndEpoch             *float64
	PartialDurationsSec          []float64
	AdmittedEpochs               []float64
	PreemptedEpochs              []float64
	InterruptedEpochs            []float64
	RequeueableInterruptedEpochs []float64
	InterruptionReasons          []string
	TrueDurationSec              *float64
	MissingDurationMultiplier    *float64
	MultiKueueOriginUID          string
}

// InitialAssignedClusterName returns the earliest observed assigned cluster (t0 cluster across failovers).
func (w *WorkloadExecutionInfo) InitialAssignedClusterName() string {
	if len(w.AssignedClusterHistory) > 0 {
		return w.AssignedClusterHistory[0]
	}
	return w.AssignedClusterName
}

// IsInterruptedOnly reports whether the workload recorded PartialExecution(s) without FullExecution.
func (w *WorkloadExecutionInfo) IsInterruptedOnly() bool {
	return (w.FullDurationSec == nil || *w.FullDurationSec < 0) && len(w.PartialDurationsSec) > 0
}

// HasExternalInterruption reports whether at least one PartialExecution was not a Failed/Deleted exit.
func (w *WorkloadExecutionInfo) HasExternalInterruption() bool {
	if len(w.InterruptionReasons) == 0 {
		return true
	}
	for _, r := range w.InterruptionReasons {
		if r != "Failed" && r != "Deleted" {
			return true
		}
	}
	return false
}

// SelectIncarnation chooses the best matching workload incarnation by creationEpoch (within 2s skew),
// falling back to incarnationIndex and finally the first candidate.
func SelectIncarnation(candidates []*WorkloadExecutionInfo, creationEpoch *float64, incarnationIndex *int) *WorkloadExecutionInfo {
	if len(candidates) == 0 {
		return nil
	}
	if len(candidates) == 1 {
		return candidates[0]
	}
	if creationEpoch != nil {
		type score struct {
			beforePenalty int
			absDiff       float64
			idx           int
		}
		var scored []score
		for idx, cand := range candidates {
			var refEp *float64
			if cand.CreationEpoch != nil {
				refEp = cand.CreationEpoch
			} else if len(cand.AdmittedEpochs) > 0 {
				minAdm := slices.Min(cand.AdmittedEpochs)
				refEp = &minAdm
			}
			if refEp != nil {
				penalty := 1
				if *refEp >= *creationEpoch-2.0 {
					penalty = 0
				}
				scored = append(scored, score{penalty, math.Abs(*refEp - *creationEpoch), idx})
			}
		}
		if len(scored) > 0 {
			sort.Slice(scored, func(i, j int) bool {
				if scored[i].beforePenalty != scored[j].beforePenalty {
					return scored[i].beforePenalty < scored[j].beforePenalty
				}
				if scored[i].absDiff != scored[j].absDiff {
					return scored[i].absDiff < scored[j].absDiff
				}
				return scored[i].idx < scored[j].idx
			})
			return candidates[scored[0].idx]
		}
	}
	if incarnationIndex != nil && *incarnationIndex >= 0 && *incarnationIndex < len(candidates) {
		return candidates[*incarnationIndex]
	}
	return candidates[0]
}

// ExecutionTimeIndex is a pre-computed lookup index over execution-time.json events.
type ExecutionTimeIndex struct {
	ByOwnerKindName        map[OwnerKindNameKey]*WorkloadExecutionInfo
	ByOwnerName            map[NamespaceNameKey]*WorkloadExecutionInfo
	ByWorkloadName         map[NamespaceNameKey]*WorkloadExecutionInfo
	ByPrebuiltWorkloadName map[NamespaceNameKey]*WorkloadExecutionInfo
	ByOwnerKindNameList    map[OwnerKindNameKey][]*WorkloadExecutionInfo
	ByOwnerNameList        map[NamespaceNameKey][]*WorkloadExecutionInfo
	AllWorkloads           []*WorkloadExecutionInfo
	TotalEvents            int
	AdmittedEvents         int
	PartialEvents          int
	FullEvents             int
	FirstEventEpoch        *float64
	LastEventEpoch         *float64
}

func newExecutionTimeIndex() *ExecutionTimeIndex {
	return &ExecutionTimeIndex{
		ByOwnerKindName:        make(map[OwnerKindNameKey]*WorkloadExecutionInfo),
		ByOwnerName:            make(map[NamespaceNameKey]*WorkloadExecutionInfo),
		ByWorkloadName:         make(map[NamespaceNameKey]*WorkloadExecutionInfo),
		ByPrebuiltWorkloadName: make(map[NamespaceNameKey]*WorkloadExecutionInfo),
		ByOwnerKindNameList:    make(map[OwnerKindNameKey][]*WorkloadExecutionInfo),
		ByOwnerNameList:        make(map[NamespaceNameKey][]*WorkloadExecutionInfo),
	}
}

// Lookup finds execution metadata for a workflow object by (namespace, kind, name), workload name,
// prebuilt workload name, or parent JobSet name.
func (idx *ExecutionTimeIndex) Lookup(namespace, objectKind, name string, opts *LookupOptions) *WorkloadExecutionInfo {
	if idx == nil {
		return nil
	}
	var parentJS string
	var creationEp *float64
	var incIdx *int
	if opts != nil {
		parentJS = opts.ParentJobSetName
		creationEp = opts.CreationEpoch
		incIdx = opts.IncarnationIndex
	}
	if cands := idx.ByOwnerKindNameList[OwnerKindNameKey{namespace, objectKind, name}]; len(cands) > 0 {
		return SelectIncarnation(cands, creationEp, incIdx)
	}
	if info := idx.ByOwnerKindName[OwnerKindNameKey{namespace, objectKind, name}]; info != nil {
		return info
	}
	if cands := idx.ByOwnerNameList[NamespaceNameKey{namespace, name}]; len(cands) > 0 {
		return SelectIncarnation(cands, creationEp, incIdx)
	}
	if info := idx.ByOwnerName[NamespaceNameKey{namespace, name}]; info != nil {
		return info
	}
	if info := idx.ByWorkloadName[NamespaceNameKey{namespace, name}]; info != nil {
		return info
	}
	if info := idx.ByPrebuiltWorkloadName[NamespaceNameKey{namespace, name}]; info != nil {
		return info
	}
	if parentJS != "" {
		if cands := idx.ByOwnerKindNameList[OwnerKindNameKey{namespace, "JobSet", parentJS}]; len(cands) > 0 {
			return SelectIncarnation(cands, creationEp, incIdx)
		}
		if info := idx.ByOwnerKindName[OwnerKindNameKey{namespace, "JobSet", parentJS}]; info != nil {
			return info
		}
		if cands := idx.ByOwnerNameList[NamespaceNameKey{namespace, parentJS}]; len(cands) > 0 {
			return SelectIncarnation(cands, creationEp, incIdx)
		}
		if info := idx.ByOwnerName[NamespaceNameKey{namespace, parentJS}]; info != nil {
			return info
		}
	}
	return nil
}

// ResolveDurationSec returns (durationSeconds, foundInIndex, err) for a workflow.
func (idx *ExecutionTimeIndex) ResolveDurationSec(
	namespace, objectKind, name string,
	fallbackSec float64,
	lookupOpts *LookupOptions,
	durOpts *ResolveDurationOptions,
) (float64, bool, error) {
	info := idx.Lookup(namespace, objectKind, name, lookupOpts)
	if info != nil && ((info.FullDurationSec != nil && *info.FullDurationSec >= 0) || len(info.PartialDurationsSec) > 0) {
		dur, err := info.ResolvedDurationSec(fallbackSec, durOpts)
		if err != nil {
			return 0, true, err
		}
		return dur, true, nil
	}
	return fallbackSec, false, nil
}

func applyExecutionPayloadMetadata(info *WorkloadExecutionInfo, pl map[string]any, strictTimestamps bool) error {
	if v := asString(pl["ownerName"]); v != "" && info.OwnerName == "" {
		info.OwnerName = v
	}
	if v := asString(pl["ownerKind"]); v != "" && info.OwnerKind == "" {
		info.OwnerKind = v
	}
	if v := asString(pl["localQueueName"]); v != "" && info.LocalQueueName == "" {
		info.LocalQueueName = v
	}
	if v := asString(pl["clusterQueueName"]); v != "" && info.ClusterQueueName == "" {
		info.ClusterQueueName = v
	}
	if assigned := strings.TrimSpace(asString(pl["assignedClusterName"])); assigned != "" {
		info.AssignedClusterName = assigned
		if len(info.AssignedClusterHistory) == 0 || info.AssignedClusterHistory[len(info.AssignedClusterHistory)-1] != assigned {
			info.AssignedClusterHistory = append(info.AssignedClusterHistory, assigned)
		}
	}
	if v := asString(pl["multiKueueOrigin"]); v != "" && info.MultiKueueOrigin == "" {
		info.MultiKueueOrigin = v
	}
	if v := strings.TrimSpace(asString(pl["prebuiltWorkloadName"])); v != "" && info.PrebuiltWorkloadName == "" {
		info.PrebuiltWorkloadName = v
	}
	if v := strings.TrimSpace(asString(pl["multiKueueOriginUID"])); v != "" && info.MultiKueueOriginUID == "" {
		info.MultiKueueOriginUID = v
	}
	if v := asString(pl["priorityClassName"]); v != "" && info.PriorityClassName == "" {
		info.PriorityClassName = v
	}
	if pl["priority"] != nil && info.Priority == nil {
		if prio, ok := asInt(pl["priority"]); ok {
			info.Priority = &prio
		}
	}
	if info.CreationEpoch == nil {
		if rawCT := asString(pl["creationTime"]); rawCT != "" {
			ct, hasCT, err := ParseRFC3339Epoch(rawCT, strictTimestamps)
			if err != nil {
				return fmt.Errorf("creationTime: %w", err)
			}
			if hasCT {
				info.CreationEpoch = &ct
			}
		}
	}
	if td, ok := asFloat(pl["trueDurationSeconds"]); ok && td > 0 {
		info.TrueDurationSec = &td
	}
	if mm, ok := asFloat(pl["missingDurationMultiplier"]); ok && mm > 1.0 {
		info.MissingDurationMultiplier = &mm
	}
	if unhealthyRaw, ok := asAnySlice(pl["unhealthyNodes"]); ok {
		for _, un := range unhealthyRaw {
			if unS := strings.TrimSpace(asString(un)); unS != "" && !slices.Contains(info.UnhealthyNodes, unS) {
				info.UnhealthyNodes = append(info.UnhealthyNodes, unS)
			}
		}
	}
	if psaRaw, ok := asAnySlice(pl["podSetAssignments"]); ok && len(psaRaw) > 0 {
		copied := make([]map[string]any, 0, len(psaRaw))
		for _, item := range psaRaw {
			if m := asMap(item); m != nil {
				copied = append(copied, maps.Clone(m))
			}
		}
		info.PodSetAssignments = copied
	}
	return nil
}

func insertWorkloadInOrder(bucket []*WorkloadExecutionInfo, item *WorkloadExecutionInfo, order map[*WorkloadExecutionInfo]int, fallbackPos int) []*WorkloadExecutionInfo {
	for _, existing := range bucket {
		if existing == item {
			return bucket
		}
	}
	itemPos, ok := order[item]
	if !ok {
		itemPos = fallbackPos
	}
	for i, existing := range bucket {
		exPos, ok := order[existing]
		if !ok {
			exPos = fallbackPos
		}
		if exPos > itemPos {
			bucket = append(bucket, nil)
			copy(bucket[i+1:], bucket[i:])
			bucket[i] = item
			return bucket
		}
	}
	return append(bucket, item)
}

// IndexExecutionTimes parses and indexes execution-time.json into an ExecutionTimeIndex.
func IndexExecutionTimes(executionTimePath string, missingOK, strictTimestamps bool) (*ExecutionTimeIndex, error) {
	idx := newExecutionTimeIndex()
	events, err := LoadJSONLEvents(executionTimePath, missingOK)
	if err != nil {
		return nil, err
	}
	idx.TotalEvents = len(events)
	infoOrder := make(map[*WorkloadExecutionInfo]int)

	for evIdx, ev := range events {
		evType := asString(ev["eventType"])
		if strictTimestamps && !ContractExecutionEventTypes[evType] {
			return nil, fmt.Errorf("%s event #%d: disallowed execution eventType %q", executionTimePath, evIdx, evType)
		}
		rawEvTs := asString(ev["timestamp"])
		if strictTimestamps && strings.TrimSpace(rawEvTs) == "" {
			return nil, fmt.Errorf("%s event #%d: missing required 'timestamp' field", executionTimePath, evIdx)
		}
		evTs, hasEvTs, err := ParseRFC3339Epoch(rawEvTs, strictTimestamps)
		if err != nil {
			return nil, fmt.Errorf("%s event #%d: %w", executionTimePath, evIdx, err)
		}
		if hasEvTs {
			if idx.FirstEventEpoch == nil || evTs < *idx.FirstEventEpoch {
				v := evTs
				idx.FirstEventEpoch = &v
			}
			if idx.LastEventEpoch == nil || evTs > *idx.LastEventEpoch {
				v := evTs
				idx.LastEventEpoch = &v
			}
		}

		pl := asMap(ev["payload"])
		wlName := asString(pl["workloadName"])
		ns := asString(pl["namespace"])
		if ns == "" {
			ns = "default"
		}
		ownerKind := asString(pl["ownerKind"])
		ownerName := asString(pl["ownerName"])

		var info *WorkloadExecutionInfo
		if wlName != "" {
			info = idx.ByWorkloadName[NamespaceNameKey{ns, wlName}]
		}
		if info == nil && ownerName != "" {
			cand := idx.ByOwnerKindName[OwnerKindNameKey{ns, ownerKind, ownerName}]
			if cand == nil {
				cand = idx.ByOwnerName[NamespaceNameKey{ns, ownerName}]
			}
			if cand != nil && (wlName == "" || cand.WorkloadName == "" || cand.WorkloadName == wlName) {
				info = cand
			}
		}
		isNewInfo := false
		if info == nil {
			isNewInfo = true
			info = &WorkloadExecutionInfo{
				WorkloadName:     wlName,
				Namespace:        ns,
				OwnerKind:        ownerKind,
				OwnerName:        ownerName,
				LocalQueueName:   asString(pl["localQueueName"]),
				ClusterQueueName: asString(pl["clusterQueueName"]),
			}
		} else if wlName != "" && info.WorkloadName == "" {
			info.WorkloadName = wlName
		}

		if err := applyExecutionPayloadMetadata(info, pl, strictTimestamps); err != nil {
			return nil, fmt.Errorf("%s event #%d %w", executionTimePath, evIdx, err)
		}

		var durVal float64
		hasDur := false
		if pl["executionDurationSeconds"] != nil {
			if f, ok := asFloat(pl["executionDurationSeconds"]); ok {
				durVal, hasDur = f, true
			}
		}
		if !hasDur && pl["executionDuration"] != nil && asString(pl["executionDuration"]) != "" {
			if f, ok, err := ParseDurationSeconds(pl["executionDuration"]); err == nil && ok {
				durVal, hasDur = f, true
			}
		}

		admTsAny, hasAdmTsAny, err := ParseRFC3339Epoch(asString(pl["admittedTime"]), strictTimestamps)
		if err != nil {
			return nil, fmt.Errorf("%s event #%d admittedTime: %w", executionTimePath, evIdx, err)
		}
		if evType == "Admitted" {
			idx.AdmittedEvents++
			admTs, hasAdm := admTsAny, hasAdmTsAny
			if !hasAdm && hasEvTs {
				admTs, hasAdm = evTs, true
			}
			if hasAdm && !slices.Contains(info.AdmittedEpochs, admTs) {
				info.AdmittedEpochs = append(info.AdmittedEpochs, admTs)
			}
		} else if hasAdmTsAny && !slices.Contains(info.AdmittedEpochs, admTsAny) {
			info.AdmittedEpochs = append(info.AdmittedEpochs, admTsAny)
		}

		if evType == "PartialExecution" {
			idx.PartialEvents++
			if hasDur && durVal >= 0 {
				info.PartialDurationsSec = append(info.PartialDurationsSec, durVal)
			}
			intReason := strings.TrimSpace(asString(pl["interruptionReason"]))
			preemptedRaw, hasPreempted := pl["preempted"]
			preemptedExplicitFalse := false
			if b, ok := preemptedRaw.(bool); ok && !b {
				preemptedExplicitFalse = true
			}
			if intReason == "" {
				if !preemptedExplicitFalse {
					intReason = "Preempted"
				} else {
					intReason = "Interrupted"
				}
			}
			info.InterruptionReasons = append(info.InterruptionReasons, intReason)
			endTs, hasEndTs, err := ParseRFC3339Epoch(asString(pl["endTime"]), strictTimestamps)
			if err != nil {
				return nil, fmt.Errorf("%s event #%d endTime: %w", executionTimePath, evIdx, err)
			}
			if !hasEndTs && hasEvTs {
				endTs, hasEndTs = evTs, true
			}
			if hasEndTs {
				if intReason != "ScrapeEnded" {
					info.InterruptedEpochs = append(info.InterruptedEpochs, endTs)
				}
				if intReason != "ScrapeEnded" && intReason != "Failed" && intReason != "Deleted" {
					info.RequeueableInterruptedEpochs = append(info.RequeueableInterruptedEpochs, endTs)
				} else if intReason == "Failed" || intReason == "Deleted" {
					if info.TerminalEndEpoch == nil || endTs > *info.TerminalEndEpoch {
						v := endTs
						info.TerminalEndEpoch = &v
					}
				}
				if (hasPreempted && isTruthy(preemptedRaw)) || intReason == "Preempted" {
					info.PreemptedEpochs = append(info.PreemptedEpochs, endTs)
				}
			}
		} else if evType == "FullExecution" {
			idx.FullEvents++
			if hasDur && durVal >= 0 {
				v := durVal
				info.FullDurationSec = &v
			}
			endTs, hasEndTs, err := ParseRFC3339Epoch(asString(pl["endTime"]), strictTimestamps)
			if err != nil {
				return nil, fmt.Errorf("%s event #%d endTime: %w", executionTimePath, evIdx, err)
			}
			if !hasEndTs && hasEvTs {
				endTs, hasEndTs = evTs, true
			}
			if hasEndTs {
				v := endTs
				info.FullEndEpoch = &v
			}
		}

		if isNewInfo {
			infoOrder[info] = len(idx.AllWorkloads)
			idx.AllWorkloads = append(idx.AllWorkloads, info)
		}
		if wlName != "" {
			idx.ByWorkloadName[NamespaceNameKey{ns, wlName}] = info
		}
		if info.PrebuiltWorkloadName != "" {
			idx.ByPrebuiltWorkloadName[NamespaceNameKey{ns, info.PrebuiltWorkloadName}] = info
		}
		effOwnerName := info.OwnerName
		if effOwnerName == "" {
			effOwnerName = ownerName
		}
		effOwnerKind := info.OwnerKind
		if effOwnerKind == "" {
			effOwnerKind = ownerKind
		}
		if effOwnerName != "" {
			keyName := NamespaceNameKey{ns, effOwnerName}
			bucket := insertWorkloadInOrder(idx.ByOwnerNameList[keyName], info, infoOrder, len(idx.AllWorkloads))
			idx.ByOwnerNameList[keyName] = bucket
			idx.ByOwnerName[keyName] = bucket[0]
			if effOwnerKind != "" {
				keyKind := OwnerKindNameKey{ns, effOwnerKind, effOwnerName}
				kbucket := insertWorkloadInOrder(idx.ByOwnerKindNameList[keyKind], info, infoOrder, len(idx.AllWorkloads))
				idx.ByOwnerKindNameList[keyKind] = kbucket
				idx.ByOwnerKindName[keyKind] = kbucket[0]
			}
		}
	}
	return idx, nil
}
