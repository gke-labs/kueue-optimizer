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
	"math"
	"slices"
	"sort"
	"strings"

	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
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
	PodSetAssignments            []kueuev1beta2.PodSetAssignment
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

type executionTimeEvent struct {
	Timestamp     string
	EventType     string
	ClusterName   string
	WorkloadState string
	Payload       executionTimePayload
}

type executionTimePayload struct {
	WorkloadName              string
	Namespace                 string
	OwnerKind                 string
	OwnerName                 string
	LocalQueueName            string
	ClusterQueueName          string
	AssignedClusterName       string
	MultiKueueOrigin          string
	PrebuiltWorkloadName      string
	MultiKueueOriginUID       string
	PriorityClassName         string
	Priority                  *int
	CreationTime              string
	AdmittedTime              string
	EndTime                   string
	ExecutionDurationSeconds  *float64
	ExecutionDurationRaw      any
	TrueDurationSeconds       *float64
	MissingDurationMultiplier *float64
	UnhealthyNodes            []string
	PodSetAssignments         []kueuev1beta2.PodSetAssignment
	InterruptionReason        string
	HasPreempted              bool
	PreemptedRaw              any
	PreemptedExplicitFalse    bool
}

func isTruthy(v any) bool {
	if v == nil {
		return false
	}
	switch x := v.(type) {
	case bool:
		return x
	case string:
		return x != ""
	default:
		if f, ok := rawNumericToFloat(v); ok {
			return f != 0
		}
		return true
	}
}

func decodeExecutionTimeEvent(raw map[string]any) executionTimeEvent {
	ev := executionTimeEvent{
		Timestamp:     FormatScalar(raw["timestamp"]),
		EventType:     FormatScalar(raw["eventType"]),
		ClusterName:   FormatScalar(raw["clusterName"]),
		WorkloadState: FormatScalar(raw["workloadState"]),
	}
	pl := AsMap(raw["payload"])
	if pl == nil {
		return ev
	}
	if ev.ClusterName == "" {
		ev.ClusterName = FormatScalar(pl["clusterName"])
	}
	p := executionTimePayload{
		WorkloadName:         FormatScalar(pl["workloadName"]),
		Namespace:            FormatScalar(pl["namespace"]),
		OwnerKind:            FormatScalar(pl["ownerKind"]),
		OwnerName:            FormatScalar(pl["ownerName"]),
		LocalQueueName:       FormatScalar(pl["localQueueName"]),
		ClusterQueueName:     FormatScalar(pl["clusterQueueName"]),
		AssignedClusterName:  FormatScalar(pl["assignedClusterName"]),
		MultiKueueOrigin:     FormatScalar(pl["multiKueueOrigin"]),
		PrebuiltWorkloadName: FormatScalar(pl["prebuiltWorkloadName"]),
		MultiKueueOriginUID:  FormatScalar(pl["multiKueueOriginUID"]),
		PriorityClassName:    FormatScalar(pl["priorityClassName"]),
		CreationTime:         FormatScalar(pl["creationTime"]),
		AdmittedTime:         FormatScalar(pl["admittedTime"]),
		EndTime:              FormatScalar(pl["endTime"]),
		ExecutionDurationRaw: pl["executionDuration"],
		InterruptionReason:   FormatScalar(pl["interruptionReason"]),
	}
	if pl["priority"] != nil {
		if prio, ok := ParseInt(pl["priority"]); ok {
			p.Priority = &prio
		}
	}
	if pl["executionDurationSeconds"] != nil {
		if f, ok := ParseFloat64(pl["executionDurationSeconds"]); ok {
			p.ExecutionDurationSeconds = &f
		}
	}
	if td, ok := ParseFloat64(pl["trueDurationSeconds"]); ok && td > 0 {
		p.TrueDurationSeconds = &td
	}
	if mm, ok := ParseFloat64(pl["missingDurationMultiplier"]); ok && mm > 1.0 {
		p.MissingDurationMultiplier = &mm
	}
	if unhealthyRaw := AsSlice(pl["unhealthyNodes"]); len(unhealthyRaw) > 0 {
		p.UnhealthyNodes = make([]string, 0, len(unhealthyRaw))
		for _, un := range unhealthyRaw {
			if unS := strings.TrimSpace(FormatScalar(un)); unS != "" {
				p.UnhealthyNodes = append(p.UnhealthyNodes, unS)
			}
		}
	}
	if psaRaw := AsSlice(pl["podSetAssignments"]); len(psaRaw) > 0 {
		copied := make([]kueuev1beta2.PodSetAssignment, 0, len(psaRaw))
		for _, item := range psaRaw {
			if m := AsMap(item); m != nil {
				norm := normalizeLegacyPodSetAssignmentMap(m)
				if psa, err := MapToTyped[kueuev1beta2.PodSetAssignment](norm); err == nil && psa != nil {
					copied = append(copied, *psa)
				}
			}
		}
		if len(copied) > 0 {
			p.PodSetAssignments = copied
		}
	}
	if preemptedRaw, hasPreempted := pl["preempted"]; hasPreempted {
		p.HasPreempted = true
		p.PreemptedRaw = preemptedRaw
		if b, ok := preemptedRaw.(bool); ok && !b {
			p.PreemptedExplicitFalse = true
		}
	}
	ev.Payload = p
	return ev
}

// normalizeLegacyPodSetAssignmentMap upgrades legacy Kueue v1beta1 TopologyAssignment.domains
// ([{values: [...], count: N}]) into v1beta2 TopologyAssignment.slices so historical scrapes
// preserve full TAS placement details when decoded into kueuev1beta2.PodSetAssignment.
func normalizeLegacyPodSetAssignmentMap(m map[string]any) map[string]any {
	ta := AsMap(m["topologyAssignment"])
	if ta == nil {
		return m
	}
	if len(AsSlice(ta["slices"])) > 0 {
		return m
	}
	rawDomains := SliceOfMaps(ta["domains"])
	if len(rawDomains) == 0 {
		return m
	}
	levels := decodeStringSlice(ta["levels"])
	if len(levels) == 0 {
		return m
	}
	domainCount := len(rawDomains)
	valuesPerLevel := make([]any, 0, len(levels))
	for li := range levels {
		roots := make([]any, domainCount)
		allSame := true
		var first string
		for di, dom := range rawDomains {
			vals := decodeStringSlice(dom["values"])
			v := ""
			if li < len(vals) {
				v = vals[li]
			}
			roots[di] = v
			if di == 0 {
				first = v
			} else if v != first {
				allSame = false
			}
		}
		if allSame {
			valuesPerLevel = append(valuesPerLevel, map[string]any{"universal": first})
		} else {
			valuesPerLevel = append(valuesPerLevel, map[string]any{
				"individual": map[string]any{"roots": roots},
			})
		}
	}
	counts := make([]any, domainCount)
	allSameCount := true
	var firstCount int64
	for di, dom := range rawDomains {
		c := int64(max(0, ParseIntOr(dom["count"], 1)))
		counts[di] = c
		if di == 0 {
			firstCount = c
		} else if c != firstCount {
			allSameCount = false
		}
	}
	var podCounts map[string]any
	if allSameCount {
		podCounts = map[string]any{"universal": firstCount}
	} else {
		podCounts = map[string]any{"individual": counts}
	}
	cp := DeepCopyMap(m)
	taCopy := AsMap(cp["topologyAssignment"])
	delete(taCopy, "domains")
	taCopy["slices"] = []any{
		map[string]any{
			"domainCount":    int64(domainCount),
			"valuesPerLevel": valuesPerLevel,
			"podCounts":      podCounts,
		},
	}
	cp["topologyAssignment"] = taCopy
	return cp
}

func applyExecutionPayloadMetadata(info *WorkloadExecutionInfo, pl executionTimePayload, strictTimestamps bool) error {
	if pl.OwnerName != "" && info.OwnerName == "" {
		info.OwnerName = pl.OwnerName
	}
	if pl.OwnerKind != "" && info.OwnerKind == "" {
		info.OwnerKind = pl.OwnerKind
	}
	if pl.LocalQueueName != "" && info.LocalQueueName == "" {
		info.LocalQueueName = pl.LocalQueueName
	}
	if pl.ClusterQueueName != "" && info.ClusterQueueName == "" {
		info.ClusterQueueName = pl.ClusterQueueName
	}
	if assigned := strings.TrimSpace(pl.AssignedClusterName); assigned != "" {
		info.AssignedClusterName = assigned
		if len(info.AssignedClusterHistory) == 0 || info.AssignedClusterHistory[len(info.AssignedClusterHistory)-1] != assigned {
			info.AssignedClusterHistory = append(info.AssignedClusterHistory, assigned)
		}
	}
	if pl.MultiKueueOrigin != "" && info.MultiKueueOrigin == "" {
		info.MultiKueueOrigin = pl.MultiKueueOrigin
	}
	if v := strings.TrimSpace(pl.PrebuiltWorkloadName); v != "" && info.PrebuiltWorkloadName == "" {
		info.PrebuiltWorkloadName = v
	}
	if v := strings.TrimSpace(pl.MultiKueueOriginUID); v != "" && info.MultiKueueOriginUID == "" {
		info.MultiKueueOriginUID = v
	}
	if pl.PriorityClassName != "" && info.PriorityClassName == "" {
		info.PriorityClassName = pl.PriorityClassName
	}
	if pl.Priority != nil && info.Priority == nil {
		prio := *pl.Priority
		info.Priority = &prio
	}
	if info.CreationEpoch == nil && pl.CreationTime != "" {
		ct, hasCT, err := ParseRFC3339Epoch(pl.CreationTime, strictTimestamps)
		if err != nil {
			return fmt.Errorf("creationTime: %w", err)
		}
		if hasCT {
			info.CreationEpoch = &ct
		}
	}
	if pl.TrueDurationSeconds != nil {
		td := *pl.TrueDurationSeconds
		info.TrueDurationSec = &td
	}
	if pl.MissingDurationMultiplier != nil {
		mm := *pl.MissingDurationMultiplier
		info.MissingDurationMultiplier = &mm
	}
	for _, unS := range pl.UnhealthyNodes {
		if !slices.Contains(info.UnhealthyNodes, unS) {
			info.UnhealthyNodes = append(info.UnhealthyNodes, unS)
		}
	}
	if pl.PodSetAssignments != nil {
		info.PodSetAssignments = pl.PodSetAssignments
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
	events, err := loadJSONLEvents(executionTimePath, missingOK)
	if err != nil {
		return nil, err
	}
	idx.TotalEvents = len(events)
	infoOrder := make(map[*WorkloadExecutionInfo]int)

	for evIdx, rawEv := range events {
		ev := decodeExecutionTimeEvent(rawEv)
		evType := ev.EventType
		if strictTimestamps && !ContractExecutionEventTypes[evType] {
			return nil, fmt.Errorf("%s event #%d: disallowed execution eventType %q", executionTimePath, evIdx, evType)
		}
		rawEvTs := ev.Timestamp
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

		pl := ev.Payload
		wlName := pl.WorkloadName
		ns := pl.Namespace
		if ns == "" {
			ns = "default"
		}
		ownerKind := pl.OwnerKind
		ownerName := pl.OwnerName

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
				LocalQueueName:   pl.LocalQueueName,
				ClusterQueueName: pl.ClusterQueueName,
			}
		} else if wlName != "" && info.WorkloadName == "" {
			info.WorkloadName = wlName
		}

		if err := applyExecutionPayloadMetadata(info, pl, strictTimestamps); err != nil {
			return nil, fmt.Errorf("%s event #%d %w", executionTimePath, evIdx, err)
		}

		var durVal float64
		hasDur := false
		if pl.ExecutionDurationSeconds != nil {
			durVal, hasDur = *pl.ExecutionDurationSeconds, true
		}
		if !hasDur && pl.ExecutionDurationRaw != nil {
			if f, ok, err := ParseDurationSeconds(pl.ExecutionDurationRaw); err == nil && ok {
				durVal, hasDur = f, true
			}
		}

		admTsAny, hasAdmTsAny, err := ParseRFC3339Epoch(pl.AdmittedTime, strictTimestamps)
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
			intReason := strings.TrimSpace(pl.InterruptionReason)
			if intReason == "" {
				if !pl.PreemptedExplicitFalse {
					intReason = "Preempted"
				} else {
					intReason = "Interrupted"
				}
			}
			info.InterruptionReasons = append(info.InterruptionReasons, intReason)
			endTs, hasEndTs, err := ParseRFC3339Epoch(pl.EndTime, strictTimestamps)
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
				if (pl.HasPreempted && isTruthy(pl.PreemptedRaw)) || intReason == "Preempted" {
					info.PreemptedEpochs = append(info.PreemptedEpochs, endTs)
				}
			}
		} else if evType == "FullExecution" {
			idx.FullEvents++
			if hasDur && durVal >= 0 {
				v := durVal
				info.FullDurationSec = &v
			}
			endTs, hasEndTs, err := ParseRFC3339Epoch(pl.EndTime, strictTimestamps)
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
