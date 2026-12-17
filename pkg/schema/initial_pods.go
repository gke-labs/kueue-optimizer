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
	"sort"
	"strings"
)

// CollectKnownParentWorkflows collects (namespace, kind, name) keys of all parent JobSet and RayJob
// objects present in workflowEvents.
func CollectKnownParentWorkflows(workflowEvents []map[string]any, overrideWorkloadNamespace string) map[OwnerKindNameKey]bool {
	knownParents := make(map[OwnerKindNameKey]bool)
	for _, ev := range workflowEvents {
		pl := asMap(ev["payload"])
		obj := asMap(pl["object"])
		meta := asMap(obj["metadata"])
		kind := asString(pl["objectKind"])
		if kind == "" {
			kind = asString(obj["kind"])
		}
		name := asString(pl["name"])
		if name == "" {
			name = asString(meta["name"])
		}
		ns := overrideWorkloadNamespace
		if ns == "" {
			ns = asString(pl["namespace"])
			if ns == "" {
				ns = asString(meta["namespace"])
			}
			if ns == "" {
				ns = "default"
			}
		}
		if (kind == "JobSet" || kind == "RayJob") && name != "" {
			knownParents[OwnerKindNameKey{Namespace: ns, Kind: kind, Name: name}] = true
		}
	}
	return knownParents
}

// IsChildWorkflowOwnedByTrackedParent reports whether obj is a child workflow managed by a tracked
// parent JobSet or RayJob, along with any associated parent JobSet name.
func IsChildWorkflowOwnedByTrackedParent(
	obj map[string]any,
	objectKind, namespace string,
	knownParents map[OwnerKindNameKey]bool,
) (bool, string) {
	meta := asMap(obj["metadata"])
	labels := asMap(meta["labels"])
	annotations := asMap(meta["annotations"])

	jsName := asString(labels["jobset.sigs.k8s.io/jobset-name"])
	if jsName == "" {
		jsName = asString(annotations["jobset.sigs.k8s.io/jobset-name"])
	}
	if objectKind == "Job" && jsName != "" {
		if knownParents[OwnerKindNameKey{Namespace: namespace, Kind: "JobSet", Name: jsName}] {
			return true, jsName
		}
	}

	if refs, ok := asAnySlice(meta["ownerReferences"]); ok {
		for _, item := range refs {
			ref := asMap(item)
			if ref == nil {
				continue
			}
			refKind := asString(ref["kind"])
			refName := asString(ref["name"])
			if refKind != "" && refName != "" && knownParents[OwnerKindNameKey{Namespace: namespace, Kind: refKind, Name: refName}] {
				if refKind == "JobSet" {
					return true, refName
				}
				return true, ""
			}
		}
	}

	return false, jsName
}

// CollectNotAdmittedWorkflowAdmitEpochs returns the earliest admission epoch per namespace for
// top-level workflows first observed as NotAdmitted.
func CollectNotAdmittedWorkflowAdmitEpochs(
	workflowEvents []map[string]any,
	knownParents map[OwnerKindNameKey]bool,
	overrideWorkloadNamespace string,
	strictTimestamps bool,
) (map[string]float64, error) {
	firstSeenState := make(map[OwnerKindNameKey]string)
	earliestAdmitByNS := make(map[string]float64)

	for _, ev := range workflowEvents {
		if asString(ev["eventType"]) == "Deleted" {
			continue
		}
		evEp, hasEvEp, err := ParseRFC3339Epoch(asString(ev["timestamp"]), strictTimestamps)
		if err != nil {
			return nil, err
		}
		wlState := asString(ev["workloadState"])
		pl := asMap(ev["payload"])
		rawObj := asMap(pl["object"])
		if rawObj == nil {
			continue
		}
		meta := asMap(rawObj["metadata"])
		kind := asString(pl["objectKind"])
		if kind == "" {
			kind = asString(rawObj["kind"])
		}
		name := asString(pl["name"])
		if name == "" {
			name = asString(meta["name"])
		}
		ns := overrideWorkloadNamespace
		if ns == "" {
			ns = asString(pl["namespace"])
			if ns == "" {
				ns = asString(meta["namespace"])
			}
			if ns == "" {
				ns = "default"
			}
		}
		if kind == "" || name == "" {
			continue
		}
		if isChild, _ := IsChildWorkflowOwnedByTrackedParent(rawObj, kind, ns, knownParents); isChild {
			continue
		}
		if wlState == "" {
			spec := asMap(rawObj["spec"])
			if suspend, ok := spec["suspend"].(bool); ok && suspend {
				wlState = "NotAdmitted"
			} else {
				wlState = "Admitted"
			}
		}
		key := OwnerKindNameKey{Namespace: ns, Kind: kind, Name: name}
		if first, seen := firstSeenState[key]; !seen {
			firstSeenState[key] = wlState
		} else if first == "NotAdmitted" && (wlState == "Admitted" || wlState == "AdmissionInProgress") {
			if hasEvEp {
				if prev, ok := earliestAdmitByNS[ns]; !ok || evEp < prev {
					earliestAdmitByNS[ns] = evEp
				}
			}
		}
	}

	return earliestAdmitByNS, nil
}

// InitialPodEvent pairs a Pod New event timestamp with its decoded payload.
type InitialPodEvent struct {
	Epoch   float64
	Payload map[string]any
}

// InitialPodEntry represents a single Pod incarnation evaluated by FilterInitialRunningPods.
type InitialPodEntry struct {
	Namespace   string
	PodName     string
	EvEpoch     float64
	Payload     map[string]any
	DeleteEpoch *float64
}

// FilterInitialRunningPodsOptions configures FilterInitialRunningPods.
type FilterInitialRunningPodsOptions struct {
	T0Epoch                  float64
	EffectiveStartEpoch      float64
	InitialWindowSec         *float64
	NotAdmittedWorkflowNames []NamespaceNameKey
	EarliestAdmitByNS        map[string]float64
	StrictTimestamps         bool
	PodIncarnations          []InitialPodEntry
}

// FilterInitialRunningPods selects pods from infra.json that were genuinely running at the start
// of the test, handling plain names, HMAC-SHA256 hashed names, enriched owner/workload linkage,
// 1-second metav1.Time floor truncation, and multi-incarnation pod lists.
// Returns (qualifyingPods, expiredBeforeEffectiveStartCount, err).
func FilterInitialRunningPods(
	podNewEvents map[NamespaceNameKey]InitialPodEvent,
	podDeleteEpochs map[NamespaceNameKey]float64,
	opts FilterInitialRunningPodsOptions,
) ([]InitialPodEntry, int, error) {
	initialWindowSec := 1.0
	if opts.InitialWindowSec != nil {
		initialWindowSec = *opts.InitialWindowSec
	}

	notAdmittedExact := make(map[NamespaceNameKey]bool, len(opts.NotAdmittedWorkflowNames))
	prefixesByNS := make(map[string][]string)
	for _, key := range opts.NotAdmittedWorkflowNames {
		if key.Name == "" {
			continue
		}
		if notAdmittedExact[key] {
			continue
		}
		notAdmittedExact[key] = true
		if !(strings.HasPrefix(key.Name, "h-") && len(key.Name) == 34) {
			prefixesByNS[key.Namespace] = append(prefixesByNS[key.Namespace], key.Name+"-")
		}
	}

	var podEntries []InitialPodEntry
	if opts.PodIncarnations != nil {
		podEntries = make([]InitialPodEntry, len(opts.PodIncarnations))
		copy(podEntries, opts.PodIncarnations)
		sort.Slice(podEntries, func(i, j int) bool {
			if podEntries[i].Namespace != podEntries[j].Namespace {
				return podEntries[i].Namespace < podEntries[j].Namespace
			}
			if podEntries[i].PodName != podEntries[j].PodName {
				return podEntries[i].PodName < podEntries[j].PodName
			}
			return podEntries[i].EvEpoch < podEntries[j].EvEpoch
		})
	} else {
		podEntries = make([]InitialPodEntry, 0, len(podNewEvents))
		for key, ev := range podNewEvents {
			var delPtr *float64
			if delEp, ok := podDeleteEpochs[key]; ok {
				v := delEp
				delPtr = &v
			}
			podEntries = append(podEntries, InitialPodEntry{
				Namespace:   key.Namespace,
				PodName:     key.Name,
				EvEpoch:     ev.Epoch,
				Payload:     ev.Payload,
				DeleteEpoch: delPtr,
			})
		}
		sort.Slice(podEntries, func(i, j int) bool {
			if podEntries[i].Namespace != podEntries[j].Namespace {
				return podEntries[i].Namespace < podEntries[j].Namespace
			}
			return podEntries[i].PodName < podEntries[j].PodName
		})
	}

	hasEnrichedLinkage := false
	for _, entry := range podEntries {
		if asString(entry.Payload["workloadName"]) != "" || asString(entry.Payload["ownerName"]) != "" {
			hasEnrichedLinkage = true
			break
		}
	}

	qualifying := []InitialPodEntry{}
	expiredCount := 0
	windowEnd := math.Max(opts.T0Epoch+initialWindowSec, opts.EffectiveStartEpoch)

	for _, entry := range podEntries {
		pNS := entry.Namespace
		pName := entry.PodName
		pl := entry.Payload

		if notAdmittedExact[NamespaceNameKey{Namespace: pNS, Name: pName}] {
			continue
		}
		pOwner := asString(pl["ownerName"])
		pWL := asString(pl["workloadName"])
		if pOwner != "" {
			if notAdmittedExact[NamespaceNameKey{Namespace: pNS, Name: pOwner}] {
				continue
			}
		} else if pWL != "" {
			if notAdmittedExact[NamespaceNameKey{Namespace: pNS, Name: pWL}] {
				continue
			}
		} else if !hasEnrichedLinkage {
			matchedPrefix := false
			for _, pfx := range prefixesByNS[pNS] {
				if strings.HasPrefix(pName, pfx) {
					matchedPrefix = true
					break
				}
			}
			if matchedPrefix {
				continue
			}
		}

		schedEp, hasSched, err := ParseRFC3339Epoch(asString(pl["schedulingTime"]), opts.StrictTimestamps)
		if err != nil {
			return nil, 0, err
		}
		firstNoticeEp, hasFirstNotice, err := ParseRFC3339Epoch(asString(pl["firstNoticeTime"]), opts.StrictTimestamps)
		if err != nil {
			return nil, 0, err
		}

		var isInitial bool
		if nsFirstAdmit, hasAdmit := opts.EarliestAdmitByNS[pNS]; hasAdmit {
			secFloorAdmit := math.Floor(nsFirstAdmit)
			var evInitial bool
			if windowEnd < nsFirstAdmit {
				evInitial = entry.EvEpoch <= windowEnd
			} else {
				evInitial = entry.EvEpoch < nsFirstAdmit
			}
			isInitial = evInitial ||
				(hasSched && schedEp < secFloorAdmit && schedEp <= opts.EffectiveStartEpoch) ||
				(hasFirstNotice && firstNoticeEp < secFloorAdmit && firstNoticeEp <= opts.EffectiveStartEpoch)
		} else {
			isInitial = entry.EvEpoch <= windowEnd ||
				(hasSched && schedEp <= opts.EffectiveStartEpoch) ||
				(hasFirstNotice && firstNoticeEp <= opts.EffectiveStartEpoch)
		}
		if !isInitial {
			continue
		}

		if entry.DeleteEpoch != nil && *entry.DeleteEpoch <= opts.EffectiveStartEpoch {
			expiredCount++
			continue
		}
		qualifying = append(qualifying, entry)
	}

	return qualifying, expiredCount, nil
}

func encodeDomainKey(vals []string) string {
	var b strings.Builder
	for _, v := range vals {
		fmt.Fprintf(&b, "%d:%s;", len(v), v)
	}
	return b.String()
}

// BuildTopologyAssignment constructs a Kueue v1beta2 TopologyAssignment map from pod placements
// and Topology levels, respecting Kueue's tasCache hostname shortcut and universal/individual compression.
func BuildTopologyAssignment(
	placements []string,
	topologyLevels []string,
	nodesByName map[string]map[string]any,
) map[string]any {
	validPlacements := make([]string, 0, len(placements))
	for _, p := range placements {
		if p != "" {
			validPlacements = append(validPlacements, p)
		}
	}
	cleanLevels := make([]string, 0, len(topologyLevels))
	for _, lv := range topologyLevels {
		if trimmed := strings.TrimSpace(lv); trimmed != "" {
			cleanLevels = append(cleanLevels, trimmed)
		}
	}
	if len(validPlacements) == 0 || len(cleanLevels) == 0 {
		return nil
	}

	effLevels := cleanLevels
	if cleanLevels[len(cleanLevels)-1] == "kubernetes.io/hostname" {
		effLevels = []string{"kubernetes.io/hostname"}
	}

	domainIdx := make(map[string]int)
	var domains [][]string
	var counts []int64
	for _, nodeName := range validPlacements {
		nd := nodesByName[nodeName]
		labels := asMap(asMap(nd["metadata"])["labels"])
		vals := make([]string, 0, len(effLevels))
		for _, lk := range effLevels {
			if lk == "kubernetes.io/hostname" {
				v := asString(labels[lk])
				if v == "" {
					v = nodeName
				}
				vals = append(vals, v)
			} else {
				v := asString(labels[lk])
				if v == "" {
					return nil
				}
				vals = append(vals, v)
			}
		}
		key := encodeDomainKey(vals)
		if idx, exists := domainIdx[key]; exists {
			counts[idx]++
		} else {
			domainIdx[key] = len(domains)
			domains = append(domains, vals)
			counts = append(counts, 1)
		}
	}
	if len(domains) == 0 {
		return nil
	}

	valuesPerLevel := make([]any, 0, len(effLevels))
	for li := range effLevels {
		first := domains[0][li]
		allSame := true
		roots := make([]any, len(domains))
		for di, d := range domains {
			roots[di] = d[li]
			if d[li] != first {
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

	allCountsSame := true
	for _, c := range counts[1:] {
		if c != counts[0] {
			allCountsSame = false
			break
		}
	}
	var podCounts map[string]any
	if allCountsSame {
		podCounts = map[string]any{"universal": counts[0]}
	} else {
		indiv := make([]any, len(counts))
		for i, c := range counts {
			indiv[i] = c
		}
		podCounts = map[string]any{"individual": indiv}
	}

	levelsAny := make([]any, len(effLevels))
	for i, lv := range effLevels {
		levelsAny[i] = lv
	}
	return map[string]any{
		"levels": levelsAny,
		"slices": []any{
			map[string]any{
				"domainCount":    int64(len(domains)),
				"valuesPerLevel": valuesPerLevel,
				"podCounts":      podCounts,
			},
		},
	}
}
