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

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/utils/ptr"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
)

// CollectKnownParentWorkflowsFromEvents collects (namespace, kind, name) keys of all parent
// JobSet and RayJob objects present in typed workflowEvents.
func CollectKnownParentWorkflowsFromEvents(workflowEvents []WorkflowEvent, overrideWorkloadNamespace string) map[OwnerKindNameKey]bool {
	knownParents := make(map[OwnerKindNameKey]bool)
	for _, ev := range workflowEvents {
		pl := ev.Payload
		kind := pl.ObjectKind
		name := pl.Name
		ns := pl.Namespace
		if pl.Object != nil {
			if kind == "" {
				kind = pl.Object.GetKind()
			}
			if name == "" {
				name = pl.Object.GetName()
			}
			if ns == "" {
				ns = pl.Object.GetNamespace()
			}
		}
		if overrideWorkloadNamespace != "" {
			ns = overrideWorkloadNamespace
		} else if ns == "" {
			ns = "default"
		}
		if (kind == "JobSet" || kind == "RayJob") && name != "" {
			knownParents[OwnerKindNameKey{Namespace: ns, Kind: kind, Name: name}] = true
		}
	}
	return knownParents
}

// IsChildWorkflowOwnedByTrackedParentObj reports whether obj is a child workflow managed by a
// tracked parent JobSet or RayJob, along with any associated parent JobSet name.
func IsChildWorkflowOwnedByTrackedParentObj(
	obj metav1.Object,
	objectKind, namespace string,
	knownParents map[OwnerKindNameKey]bool,
) (bool, string) {
	if isNilInterface(obj) {
		return false, ""
	}
	jsName := obj.GetLabels()["jobset.sigs.k8s.io/jobset-name"]
	if jsName == "" {
		jsName = obj.GetAnnotations()["jobset.sigs.k8s.io/jobset-name"]
	}
	if objectKind == "Job" && jsName != "" {
		if knownParents[OwnerKindNameKey{Namespace: namespace, Kind: "JobSet", Name: jsName}] {
			return true, jsName
		}
	}
	for _, ref := range obj.GetOwnerReferences() {
		if ref.Kind != "" && ref.Name != "" && knownParents[OwnerKindNameKey{Namespace: namespace, Kind: ref.Kind, Name: ref.Name}] {
			if ref.Kind == "JobSet" {
				return true, ref.Name
			}
			return true, ""
		}
	}
	return false, jsName
}

// CollectNotAdmittedWorkflowAdmitEpochsFromEvents returns the earliest admission epoch per
// namespace for top-level workflows first observed as NotAdmitted in typed workflowEvents.
func CollectNotAdmittedWorkflowAdmitEpochsFromEvents(
	workflowEvents []WorkflowEvent,
	knownParents map[OwnerKindNameKey]bool,
	overrideWorkloadNamespace string,
	strictTimestamps bool,
) (map[string]float64, error) {
	firstSeenState := make(map[OwnerKindNameKey]string)
	earliestAdmitByNS := make(map[string]float64)

	for _, ev := range workflowEvents {
		if ev.EventType == "Deleted" {
			continue
		}
		evEp, hasEvEp, err := ParseRFC3339Epoch(ev.Timestamp, strictTimestamps)
		if err != nil {
			return nil, err
		}
		pl := ev.Payload
		if pl.Object == nil || pl.Object.Object == nil {
			continue
		}
		kind := pl.ObjectKind
		if kind == "" {
			kind = pl.Object.GetKind()
		}
		name := pl.Name
		if name == "" {
			name = pl.Object.GetName()
		}
		ns := overrideWorkloadNamespace
		if ns == "" {
			ns = pl.Namespace
			if ns == "" {
				ns = pl.Object.GetNamespace()
			}
			if ns == "" {
				ns = "default"
			}
		}
		if kind == "" || name == "" {
			continue
		}
		if isChild, _ := IsChildWorkflowOwnedByTrackedParentObj(pl.Object, kind, ns, knownParents); isChild {
			continue
		}
		wlState := ev.WorkloadState
		if wlState == "" {
			if suspend, ok, _ := unstructured.NestedBool(pl.Object.Object, "spec", "suspend"); ok && suspend {
				wlState = "NotAdmitted"
			} else {
				wlState = "Admitted"
			}
		}
		key := OwnerKindNameKey{Namespace: ns, Kind: kind, Name: name}
		if first, seen := firstSeenState[key]; !seen {
			firstSeenState[key] = wlState
		} else if first == "NotAdmitted" && (wlState == "Admitted" || wlState == "AdmissionInProgress") && hasEvEp {
			if prev, ok := earliestAdmitByNS[key.Namespace]; !ok || evEp < prev {
				earliestAdmitByNS[key.Namespace] = evEp
			}
		}
	}

	return earliestAdmitByNS, nil
}

// ScrapedPodEvent pairs a Pod New event timestamp with its typed ScrapedPodPayload.
type ScrapedPodEvent struct {
	Epoch   float64
	Payload *ScrapedPodPayload
}

// ScrapedPodEntry represents a single typed Pod incarnation evaluated by FilterInitialScrapedPods.
type ScrapedPodEntry struct {
	Namespace   string
	PodName     string
	EvEpoch     float64
	Payload     *ScrapedPodPayload
	DeleteEpoch *float64
}

// FilterInitialScrapedPodsOptions configures FilterInitialScrapedPods.
type FilterInitialScrapedPodsOptions struct {
	T0Epoch                       float64
	EffectiveStartEpoch           float64
	InitialWindowSec              *float64
	NotAdmittedWorkflowNames      []NamespaceNameKey
	ExcludedWorkloadNames         []NamespaceNameKey
	ExcludedOwnerNames            []NamespaceNameKey
	ExcludedOwnerNamesAnyWorkload []NamespaceNameKey
	EarliestAdmitByNS             map[string]float64
	StrictTimestamps              bool
	PodIncarnations               []ScrapedPodEntry
}

// FilterInitialScrapedPods selects pods from infra.json that were genuinely running at the start
// of the test, handling plain names, HMAC-SHA256 hashed names, enriched owner/workload linkage,
// 1-second metav1.Time floor truncation, and multi-incarnation pod lists.
// Returns (qualifyingPods, expiredBeforeEffectiveStartCount, err).
func FilterInitialScrapedPods(
	podNewEvents map[NamespaceNameKey]ScrapedPodEvent,
	podDeleteEpochs map[NamespaceNameKey]float64,
	opts FilterInitialScrapedPodsOptions,
) ([]ScrapedPodEntry, int, error) {
	fromIncarnations := opts.PodIncarnations != nil
	var podEntries []ScrapedPodEntry
	if fromIncarnations {
		podEntries = slices.Clone(opts.PodIncarnations)
	} else {
		podEntries = make([]ScrapedPodEntry, 0, len(podNewEvents))
		for key, ev := range podNewEvents {
			var delPtr *float64
			if delEp, ok := podDeleteEpochs[key]; ok {
				v := delEp
				delPtr = &v
			}
			podEntries = append(podEntries, ScrapedPodEntry{
				Namespace:   key.Namespace,
				PodName:     key.Name,
				EvEpoch:     ev.Epoch,
				Payload:     ev.Payload,
				DeleteEpoch: delPtr,
			})
		}
	}

	initialWindowSec := 1.0
	if opts.InitialWindowSec != nil {
		initialWindowSec = *opts.InitialWindowSec
	}

	notAdmittedExact := make(map[NamespaceNameKey]bool, len(opts.NotAdmittedWorkflowNames))
	prefixesByNS := make(map[string][]string)
	for _, key := range opts.NotAdmittedWorkflowNames {
		if key.Name == "" || notAdmittedExact[key] {
			continue
		}
		notAdmittedExact[key] = true
		if !(strings.HasPrefix(key.Name, "h-") && len(key.Name) == 34) {
			prefixesByNS[key.Namespace] = append(prefixesByNS[key.Namespace], key.Name+"-")
		}
	}
	toKeySet := func(keys []NamespaceNameKey) map[NamespaceNameKey]bool {
		if len(keys) == 0 {
			return nil
		}
		set := make(map[NamespaceNameKey]bool, len(keys))
		for _, key := range keys {
			if key.Name != "" {
				set[key] = true
			}
		}
		return set
	}
	excludedWL := toKeySet(opts.ExcludedWorkloadNames)
	excludedOwner := toKeySet(opts.ExcludedOwnerNames)
	excludedOwnerAnyWL := toKeySet(opts.ExcludedOwnerNamesAnyWorkload)

	sort.Slice(podEntries, func(i, j int) bool {
		if podEntries[i].Namespace != podEntries[j].Namespace {
			return podEntries[i].Namespace < podEntries[j].Namespace
		}
		if podEntries[i].PodName != podEntries[j].PodName {
			return podEntries[i].PodName < podEntries[j].PodName
		}
		if fromIncarnations {
			return podEntries[i].EvEpoch < podEntries[j].EvEpoch
		}
		return false
	})

	hasEnrichedLinkage := false
	for _, entry := range podEntries {
		if entry.Payload != nil && (entry.Payload.WorkloadName != "" || entry.Payload.OwnerName != "") {
			hasEnrichedLinkage = true
			break
		}
	}

	qualifying := make([]ScrapedPodEntry, 0)
	expiredCount := 0
	windowEnd := math.Max(opts.T0Epoch+initialWindowSec, opts.EffectiveStartEpoch)

	for _, entry := range podEntries {
		pNS := entry.Namespace
		pName := entry.PodName
		podKey := NamespaceNameKey{Namespace: pNS, Name: pName}
		var pOwner, pWL, schedulingTime, firstNoticeTime string
		if entry.Payload != nil {
			pOwner = entry.Payload.OwnerName
			pWL = entry.Payload.WorkloadName
			schedulingTime = entry.Payload.SchedulingTime
			firstNoticeTime = entry.Payload.FirstNoticeTime
		}

		if pWL == "" && pOwner == "" {
			if notAdmittedExact[podKey] || excludedOwnerAnyWL[podKey] || excludedWL[podKey] || excludedOwner[podKey] {
				continue
			}
			if !hasEnrichedLinkage {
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
		} else if pWL != "" {
			if notAdmittedExact[NamespaceNameKey{Namespace: pNS, Name: pWL}] ||
				excludedWL[NamespaceNameKey{Namespace: pNS, Name: pWL}] ||
				(pOwner != "" && (notAdmittedExact[NamespaceNameKey{Namespace: pNS, Name: pOwner}] ||
					excludedOwnerAnyWL[NamespaceNameKey{Namespace: pNS, Name: pOwner}])) {
				continue
			}
		} else if notAdmittedExact[NamespaceNameKey{Namespace: pNS, Name: pOwner}] ||
			excludedOwner[NamespaceNameKey{Namespace: pNS, Name: pOwner}] ||
			excludedOwnerAnyWL[NamespaceNameKey{Namespace: pNS, Name: pOwner}] {
			continue
		}

		schedEp, hasSched, err := ParseRFC3339Epoch(schedulingTime, opts.StrictTimestamps)
		if err != nil {
			return nil, 0, err
		}
		firstNoticeEp, hasFirstNotice, err := ParseRFC3339Epoch(firstNoticeTime, opts.StrictTimestamps)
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

// BuildTopologyAssignment constructs a Kueue v1beta2 TopologyAssignment from pod placements
// and Topology levels, respecting Kueue's tasCache hostname shortcut and universal/individual compression.
func BuildTopologyAssignment(
	placements []string,
	topologyLevels []string,
	nodesByName map[string]*corev1.Node,
) *kueuev1beta2.TopologyAssignment {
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
	var counts []int32
	for _, nodeName := range validPlacements {
		var labels map[string]string
		if nd := nodesByName[nodeName]; nd != nil {
			labels = nd.Labels
		}
		vals := make([]string, 0, len(effLevels))
		for _, lk := range effLevels {
			v := labels[lk]
			if lk == "kubernetes.io/hostname" && v == "" {
				v = nodeName
			} else if v == "" {
				return nil
			}
			vals = append(vals, v)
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

	valuesPerLevel := make([]kueuev1beta2.TopologyAssignmentSliceLevelValues, 0, len(effLevels))
	for li := range effLevels {
		first := domains[0][li]
		allSame := true
		roots := make([]string, len(domains))
		for di, d := range domains {
			roots[di] = d[li]
			if d[li] != first {
				allSame = false
			}
		}
		if allSame {
			valuesPerLevel = append(valuesPerLevel, kueuev1beta2.TopologyAssignmentSliceLevelValues{
				Universal: ptr.To(first),
			})
		} else {
			valuesPerLevel = append(valuesPerLevel, kueuev1beta2.TopologyAssignmentSliceLevelValues{
				Individual: &kueuev1beta2.TopologyAssignmentSliceLevelIndividualValues{Roots: roots},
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
	var podCounts kueuev1beta2.TopologyAssignmentSlicePodCounts
	if allCountsSame {
		podCounts.Universal = ptr.To(counts[0])
	} else {
		podCounts.Individual = counts
	}

	return &kueuev1beta2.TopologyAssignment{
		Levels: effLevels,
		Slices: []kueuev1beta2.TopologyAssignmentSlice{
			{
				DomainCount:    int32(len(domains)),
				ValuesPerLevel: valuesPerLevel,
				PodCounts:      podCounts,
			},
		},
	}
}

// IsNonAccelResource reports whether resourceKey is a standard non-accelerator resource
// (cpu, memory, pods, ephemeral-storage, or hugepages-*).
func IsNonAccelResource(resourceKey string) bool {
	return resourceKey == "cpu" ||
		resourceKey == "memory" ||
		resourceKey == "pods" ||
		resourceKey == "ephemeral-storage" ||
		strings.HasPrefix(resourceKey, "hugepages-")
}

func formatCanonicalProfile(req map[string]float64, skip func(string) bool) string {
	if len(req) == 0 {
		return ""
	}
	var b strings.Builder
	for _, rk := range SortedKeys(req) {
		if skip(rk) {
			continue
		}
		raw := req[rk]
		if math.IsNaN(raw) || math.IsInf(raw, 0) {
			continue
		}
		val := math.RoundToEven(raw*1e6) / 1e6
		if val > 0.0 {
			fmt.Fprintf(&b, "%d:%s=%.6f;", len(rk), rk, val)
		}
	}
	return b.String()
}

// CanonicalResourceProfile returns a collision-free canonical profile key for positive
// resource requests in req (excluding "pods" and "ephemeral-storage"), rounded to 6 decimals.
func CanonicalResourceProfile(req map[string]float64) string {
	return formatCanonicalProfile(req, func(rk string) bool {
		return rk == "pods" || rk == "ephemeral-storage"
	})
}

// CanonicalAccelProfile returns a collision-free canonical profile key for positive
// accelerator resource requests in req (excluding standard non-accelerator resources).
func CanonicalAccelProfile(req map[string]float64) string {
	return formatCanonicalProfile(req, IsNonAccelResource)
}

var podExecTimeAnnotationKeys = []string{
	"kueue-optimizer.gke.io/pod-execution-time-seconds",
	"kueue-optimizer.gke.io/real-duration-sec",
}

// ExtractExistingPodExecSeconds returns the first positive execution duration (in seconds)
// annotated on obj's top-level metadata or any of its extracted pod templates.
func ExtractExistingPodExecSeconds(obj map[string]any) (float64, bool) {
	if obj == nil {
		return 0, false
	}
	if top, ok := ParsePositiveDurationAnnotation(MetaAnnotations(obj), podExecTimeAnnotationKeys...); ok {
		return top, true
	}
	for _, tpl := range IterWorkflowPodTemplates(obj, "") {
		tplAnn := MetaAnnotations(tpl.Template)
		if val, ok := ParsePositiveDurationAnnotation(tplAnn, podExecTimeAnnotationKeys...); ok {
			return val, true
		}
	}
	return 0, false
}

// ExtractWorkflowTrueDurationAndMultiplier extracts optional true-execution-time and
// missing-duration-multiplier (> 1.0) hints from obj.metadata.annotations.
func ExtractWorkflowTrueDurationAndMultiplier(obj map[string]any) (trueDurSec *float64, missingMult *float64) {
	ann := MetaAnnotations(obj)
	if ann == nil {
		return nil, nil
	}
	if td, ok := ParsePositiveDurationAnnotation(
		ann,
		"kueue-optimizer.gke.io/true-execution-time-seconds",
		"kueue-optimizer.gke.io/expected-execution-time-seconds",
	); ok {
		trueDurSec = &td
	}
	if rawMult, ok := ann["kueue-optimizer.gke.io/missing-duration-multiplier"]; ok {
		if f, ok := ParseFloat64(rawMult); ok && f > 1.0 {
			missingMult = &f
		}
	}
	return trueDurSec, missingMult
}
