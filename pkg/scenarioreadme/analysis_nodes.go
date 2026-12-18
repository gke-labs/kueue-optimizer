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

package scenarioreadme

import (
	"cmp"
	"fmt"
	"regexp"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

var (
	hashedNameRe              = regexp.MustCompile(`^h-[0-9a-f]{32}$`)
	numericIndexSuffixRe      = regexp.MustCompile(`[-_]\d+$`)
	groupNormalizeLabelTokens = []string{
		"nodepool",
		"node-pool",
		"superpod",
		"subblock",
		"slice",
		"rack",
		"island",
	}
)

func isUniqueNodeLabel(labelKey string) bool {
	if UniqueNodeLabelKeys[labelKey] {
		return true
	}
	lk := strings.ToLower(labelKey)
	for _, sub := range UniqueNodeLabelSubstrings {
		if strings.Contains(lk, sub) {
			return true
		}
	}
	return false
}

func normalizeGroupLabelValue(labelKey, labelVal string) string {
	lk := strings.ToLower(labelKey)
	if hashedNameRe.MatchString(labelVal) {
		for _, tok := range groupNormalizeLabelTokens {
			if strings.Contains(lk, tok) {
				return "h-*"
			}
		}
		if strings.Contains(lk, "reservation") {
			return "h-*"
		}
		return labelVal
	}
	for _, tok := range groupNormalizeLabelTokens {
		if strings.Contains(lk, tok) {
			return numericIndexSuffixRe.ReplaceAllString(labelVal, "-*")
		}
	}
	return labelVal
}

func sortPairList(pairs [][2]string) {
	slices.SortFunc(pairs, func(a, b [2]string) int {
		return cmp.Or(cmp.Compare(a[0], b[0]), cmp.Compare(a[1], b[1]))
	})
}

func sortedPlainPairs(m map[string]string) [][2]string {
	pairs := make([][2]string, 0, len(m))
	for k, v := range m {
		pairs = append(pairs, [2]string{k, v})
	}
	sortPairList(pairs)
	return pairs
}

func resourceListStrings(rl corev1.ResourceList) map[string]string {
	if len(rl) == 0 {
		return nil
	}
	out := make(map[string]string, len(rl))
	for rk, qty := range rl {
		out[string(rk)] = qty.String()
	}
	return out
}

func nodeResourceStrings(node *corev1.Node, raw *unstructured.Unstructured, field string) map[string]string {
	if raw != nil {
		return nestedScalarMap(raw, "status", field)
	}
	if node == nil {
		return nil
	}
	if field == "allocatable" {
		return resourceListStrings(node.Status.Allocatable)
	}
	return resourceListStrings(node.Status.Capacity)
}

func encodePairList(b *strings.Builder, pairs [][2]string) {
	fmt.Fprintf(b, "%d[", len(pairs))
	for _, p := range pairs {
		fmt.Fprintf(b, "%d:%s=%d:%s;", len(p[0]), p[0], len(p[1]), p[1])
	}
	b.WriteByte(']')
}

// NodeGroupFingerprint computes a deterministic signature defining a distinct hardware/label node group.
func NodeGroupFingerprint(nodeObj *corev1.Node, nonUniqueLabelKeys map[string]bool) string {
	return nodeGroupFingerprintWithRaw(nodeObj, nil, nonUniqueLabelKeys)
}

func nodeGroupFingerprintWithRaw(nodeObj *corev1.Node, raw *unstructured.Unstructured, nonUniqueLabelKeys map[string]bool) string {
	capMap := nodeResourceStrings(nodeObj, raw, "capacity")
	allocMap := nodeResourceStrings(nodeObj, raw, "allocatable")
	if len(allocMap) == 0 {
		allocMap = capMap
	}

	var labels map[string]string
	var taints []corev1.Taint
	if nodeObj != nil {
		labels = nodeObj.Labels
		taints = nodeObj.Spec.Taints
	}

	groupLabels := make([][2]string, 0)
	for k := range nonUniqueLabelKeys {
		if v, ok := labels[k]; ok {
			groupLabels = append(groupLabels, [2]string{k, normalizeGroupLabelValue(k, v)})
		}
	}
	sortPairList(groupLabels)
	capSig := sortedPlainPairs(capMap)
	allocSig := sortedPlainPairs(allocMap)

	var taintsSig [][3]string
	for _, t := range taints {
		taintsSig = append(taintsSig, [3]string{t.Key, t.Value, string(t.Effect)})
	}
	slices.SortFunc(taintsSig, func(a, b [3]string) int {
		return cmp.Or(cmp.Compare(a[0], b[0]), cmp.Compare(a[1], b[1]), cmp.Compare(a[2], b[2]))
	})

	var b strings.Builder
	encodePairList(&b, capSig)
	b.WriteByte('|')
	encodePairList(&b, allocSig)
	b.WriteByte('|')
	encodePairList(&b, groupLabels)
	b.WriteByte('|')
	fmt.Fprintf(&b, "%d[", len(taintsSig))
	for _, t := range taintsSig {
		fmt.Fprintf(&b, "%d:%s=%d:%s:%d:%s;", len(t[0]), t[0], len(t[1]), t[1], len(t[2]), t[2])
	}
	b.WriteByte(']')
	return b.String()
}

func nodePoolLabel(labels map[string]string) string {
	return firstNonEmpty(
		labels["cloud.google.com/gke-nodepool"],
		labels["kueue.x-k8s.io/resource-flavor"],
		labels["kueue-optimizer.gke.io/node-pool"],
		labels["node-role.kubernetes.io/role"],
	)
}

// DescribeNodeGroup produces a concise human-readable title for a node group.
func DescribeNodeGroup(sampleNode *corev1.Node, groupIdx int, groupNodes []*corev1.Node) string {
	return describeNodeGroupWithCap(sampleNode, groupIdx, groupNodes, nodeResourceStrings(sampleNode, nil, "capacity"))
}

func describeNodeGroupWithCap(sampleNode *corev1.Node, groupIdx int, groupNodes []*corev1.Node, capMap map[string]string) string {
	var labels map[string]string
	if sampleNode != nil {
		labels = sampleNode.Labels
	}

	machine := firstNonEmpty(
		labels["node.kubernetes.io/instance-type"],
		labels["beta.kubernetes.io/instance-type"],
		labels["cloud.google.com/gce-machine-type"],
		labels["kueue-optimizer.gke.io/machine-type"],
	)
	accel := firstNonEmpty(
		labels["cloud.google.com/gke-tpu-accelerator"],
		labels["nvidia.com/gpu.product"],
		labels["cloud.google.com/gke-accelerator"],
		labels["kueue-optimizer.gke.io/accelerator"],
	)
	pool := nodePoolLabel(labels)

	var parts []string
	if machine != "" {
		parts = append(parts, fmt.Sprintf("`%s`", machine))
	}
	if accel != "" && !strings.Contains(machine, accel) {
		parts = append(parts, fmt.Sprintf("accel=`%s`", accel))
	}
	if pool != "" && !strings.Contains(machine, pool) {
		distinctPools := make(map[string]bool)
		for _, gn := range groupNodes {
			if gn == nil {
				continue
			}
			if gp := nodePoolLabel(gn.Labels); gp != "" {
				distinctPools[gp] = true
			}
		}
		if len(distinctPools) > 1 {
			allHashed := true
			for dp := range distinctPools {
				if !hashedNameRe.MatchString(dp) {
					allHashed = false
					break
				}
			}
			var normPool string
			if allHashed || hashedNameRe.MatchString(pool) {
				normPool = "h-*"
			} else {
				normPool = numericIndexSuffixRe.ReplaceAllString(pool, "-*")
			}
			parts = append(parts, fmt.Sprintf("pool=`%s` (%d pools)", normPool, len(distinctPools)))
		} else {
			parts = append(parts, fmt.Sprintf("pool=`%s`", pool))
		}
	}

	if len(parts) == 0 {
		capKeys := make([]string, 0, len(capMap))
		for k := range capMap {
			if !schema.IsNonAccelResource(k) {
				capKeys = append(capKeys, k)
			}
		}
		slices.Sort(capKeys)
		accelRes := make([]string, 0, len(capKeys))
		for _, k := range capKeys {
			accelRes = append(accelRes, fmt.Sprintf("%sx %s", capMap[k], k))
		}
		cpuS := stringOr(capMap["cpu"], "?")
		memS := stringOr(capMap["memory"], "?")
		if len(accelRes) > 0 {
			parts = append(parts, fmt.Sprintf("%s (%s CPU, %s RAM)", strings.Join(accelRes, ", "), cpuS, memS))
		} else {
			parts = append(parts, fmt.Sprintf("CPU Node (%s CPU, %s RAM)", cpuS, memS))
		}
	}

	return fmt.Sprintf("Group %d: %s", groupIdx+1, strings.Join(parts, " / "))
}

// RGTotals holds summarized Cohort or ClusterQueue resourceGroup quotas and limits.
type RGTotals struct {
	NomTotals    map[string]float64
	NomOrder     []string
	BorrowLimits map[string]string
	LendLimits   map[string]string
	FlavorsUsed  []string
}

// ExtractRGTotals summarizes resourceGroups nominalQuota, borrowing/lending limits, and flavors.
func ExtractRGTotals(resourceGroups []kueuev1beta2.ResourceGroup) RGTotals {
	return extractRGTotalsWithRaw(resourceGroups, nil)
}

func extractRGTotalsWithRaw(resourceGroups []kueuev1beta2.ResourceGroup, rawRGs []rawResourceGroup) RGTotals {
	res := RGTotals{
		NomTotals:    make(map[string]float64),
		BorrowLimits: make(map[string]string),
		LendLimits:   make(map[string]string),
	}
	type flavorLimit struct {
		flavor string
		limit  string
	}
	borrowEntries := make(map[string][]flavorLimit)
	lendEntries := make(map[string][]flavorLimit)
	resFlavorCount := make(map[string]int)
	seenFlavors := make(map[string]bool)
	seenNom := make(map[string]bool)
	hasRaw := rawRGs != nil
	for rgIdx, rg := range resourceGroups {
		for flvIdx, flv := range rg.Flavors {
			fName := string(flv.Name)
			if fName != "" && !seenFlavors[fName] {
				seenFlavors[fName] = true
				res.FlavorsUsed = append(res.FlavorsUsed, fName)
			}
			for reIdx, re := range flv.Resources {
				rName := string(re.Name)
				if rName == "" {
					continue
				}
				resFlavorCount[rName]++
				var rawRQ *rawResourceQuota
				if hasRaw && rgIdx < len(rawRGs) && flvIdx < len(rawRGs[rgIdx].Flavors) && reIdx < len(rawRGs[rgIdx].Flavors[flvIdx].Resources) {
					rawRQ = &rawRGs[rgIdx].Flavors[flvIdx].Resources[reIdx]
				}
				hasNominal := rawRQ == nil || rawRQ.NominalQuota != nil
				if hasNominal {
					if !seenNom[rName] {
						seenNom[rName] = true
						res.NomOrder = append(res.NomOrder, rName)
					}
					res.NomTotals[rName] += schema.QuantityToStandardFloat(re.NominalQuota, rName)
				}
				var blText string
				if rawRQ != nil {
					blText = rawRQ.BorrowingLimit.value()
				} else if re.BorrowingLimit != nil {
					blText = re.BorrowingLimit.String()
				}
				if blText != "" {
					borrowEntries[rName] = append(borrowEntries[rName], flavorLimit{flavor: fName, limit: blText})
				}
				var llText string
				if rawRQ != nil {
					llText = rawRQ.LendingLimit.value()
				} else if re.LendingLimit != nil {
					llText = re.LendingLimit.String()
				}
				if llText != "" {
					lendEntries[rName] = append(lendEntries[rName], flavorLimit{flavor: fName, limit: llText})
				}
			}
		}
	}
	formatLimits := func(entries map[string][]flavorLimit, dst map[string]string) {
		for rName, list := range entries {
			if len(list) == 1 && resFlavorCount[rName] <= 1 {
				dst[rName] = list[0].limit
				continue
			}
			parts := make([]string, 0, len(list))
			for _, item := range list {
				if item.flavor != "" {
					parts = append(parts, fmt.Sprintf("%s:%s", item.flavor, item.limit))
				} else {
					parts = append(parts, item.limit)
				}
			}
			dst[rName] = strings.Join(parts, ", ")
		}
	}
	formatLimits(borrowEntries, res.BorrowLimits)
	formatLimits(lendEntries, res.LendLimits)
	return res
}

type classifiedNodes struct {
	allNodes           []*corev1.Node
	totalNodeCount     int
	labelValSets       map[string]map[string]bool
	nonUniqueLabelKeys map[string]bool
	nodeGroups         [][]*corev1.Node
	clusterCap         map[string]float64
	clusterAlloc       map[string]float64
	accelResources     []string
	orderedResKeys     []string
}

func classifyNodes(nodesByName map[string]*corev1.Node, nodeOrder []string, rawNodes map[*corev1.Node]*unstructured.Unstructured) *classifiedNodes {
	allNodes := make([]*corev1.Node, 0, len(nodeOrder))
	for _, name := range nodeOrder {
		if nObj, ok := nodesByName[name]; ok {
			allNodes = append(allNodes, nObj)
		}
	}
	totalNodeCount := len(allNodes)

	labelValSets := make(map[string]map[string]bool)
	for _, nObj := range allNodes {
		for lk, lv := range nObj.Labels {
			if labelValSets[lk] == nil {
				labelValSets[lk] = make(map[string]bool)
			}
			labelValSets[lk][lv] = true
		}
	}

	nonUniqueLabelKeys := make(map[string]bool)
	maxDistinct := max(totalNodeCount/8, 8)
	for lk, vset := range labelValSets {
		if isUniqueNodeLabel(lk) {
			continue
		}
		if len(vset) <= maxDistinct {
			nonUniqueLabelKeys[lk] = true
		}
	}

	var fpOrder []string
	groupedMap := make(map[string][]*corev1.Node)
	for _, nObj := range allNodes {
		fp := nodeGroupFingerprintWithRaw(nObj, rawNodes[nObj], nonUniqueLabelKeys)
		if _, exists := groupedMap[fp]; !exists {
			fpOrder = append(fpOrder, fp)
		}
		groupedMap[fp] = append(groupedMap[fp], nObj)
	}

	nodeGroups := make([][]*corev1.Node, 0, len(fpOrder))
	for _, fp := range fpOrder {
		nodeGroups = append(nodeGroups, groupedMap[fp])
	}
	slices.SortStableFunc(nodeGroups, func(a, b []*corev1.Node) int {
		if c := cmp.Compare(len(b), len(a)); c != 0 {
			return c
		}
		return cmp.Compare(a[0].Name, b[0].Name)
	})

	clusterCap := make(map[string]float64)
	clusterAlloc := make(map[string]float64)
	for _, nObj := range allNodes {
		capList := nObj.Status.Capacity
		allocList := nObj.Status.Allocatable
		if len(allocList) == 0 {
			allocList = capList
		}
		for rk, qty := range capList {
			name := string(rk)
			clusterCap[name] += schema.QuantityToStandardFloat(qty, name)
		}
		for rk, qty := range allocList {
			name := string(rk)
			clusterAlloc[name] += schema.QuantityToStandardFloat(qty, name)
		}
	}

	var accelResources []string
	var otherRes []string
	for rk := range clusterCap {
		if !schema.IsNonAccelResource(rk) {
			accelResources = append(accelResources, rk)
		}
		if rk != "cpu" && rk != "memory" && rk != "pods" {
			otherRes = append(otherRes, rk)
		}
	}
	slices.Sort(accelResources)
	slices.Sort(otherRes)

	orderedResKeys := append([]string{"cpu", "memory", "pods"}, otherRes...)

	return &classifiedNodes{
		allNodes:           allNodes,
		totalNodeCount:     totalNodeCount,
		labelValSets:       labelValSets,
		nonUniqueLabelKeys: nonUniqueLabelKeys,
		nodeGroups:         nodeGroups,
		clusterCap:         clusterCap,
		clusterAlloc:       clusterAlloc,
		accelResources:     accelResources,
		orderedResKeys:     orderedResKeys,
	}
}
