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

func sortedPlainPairs(m map[string]any) [][2]string {
	pairs := make([][2]string, 0, len(m))
	for k, v := range m {
		pairs = append(pairs, [2]string{k, schema.AnyToString(v)})
	}
	sortPairList(pairs)
	return pairs
}

func encodePairList(b *strings.Builder, pairs [][2]string) {
	fmt.Fprintf(b, "%d[", len(pairs))
	for _, p := range pairs {
		fmt.Fprintf(b, "%d:%s=%d:%s;", len(p[0]), p[0], len(p[1]), p[1])
	}
	b.WriteByte(']')
}

// NodeGroupFingerprint computes a deterministic signature defining a distinct hardware/label node group.
func NodeGroupFingerprint(nodeObj map[string]any, nonUniqueLabelKeys map[string]bool) string {
	meta := schema.AsMap(nodeObj["metadata"])
	labels := schema.AsMap(meta["labels"])
	spec := schema.AsMap(nodeObj["spec"])
	status := schema.AsMap(nodeObj["status"])
	capMap := schema.AsMap(status["capacity"])
	allocMap := schema.AsMap(status["allocatable"])
	if len(allocMap) == 0 {
		allocMap = capMap
	}

	groupLabels := make([][2]string, 0)
	for k := range nonUniqueLabelKeys {
		if v, ok := labels[k]; ok {
			groupLabels = append(groupLabels, [2]string{k, normalizeGroupLabelValue(k, schema.AnyToString(v))})
		}
	}
	sortPairList(groupLabels)
	capSig := sortedPlainPairs(capMap)
	allocSig := sortedPlainPairs(allocMap)

	var taintsSig [][3]string
	for _, rawT := range schema.AsSlice(spec["taints"]) {
		t := schema.AsMap(rawT)
		if t == nil {
			continue
		}
		taintsSig = append(taintsSig, [3]string{
			schema.AnyToString(t["key"]),
			schema.AnyToString(t["value"]),
			schema.AnyToString(t["effect"]),
		})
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

func nodePoolLabel(labels map[string]any) string {
	return firstNonEmpty(
		labels["cloud.google.com/gke-nodepool"],
		labels["kueue.x-k8s.io/resource-flavor"],
		labels["kueue-optimizer.gke.io/node-pool"],
		labels["node-role.kubernetes.io/role"],
	)
}

// DescribeNodeGroup produces a concise human-readable title for a node group.
func DescribeNodeGroup(sampleNode map[string]any, groupIdx int, groupNodes []map[string]any) string {
	labels := schema.AsMap(schema.AsMap(sampleNode["metadata"])["labels"])
	capMap := schema.AsMap(schema.AsMap(sampleNode["status"])["capacity"])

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
			if gp := nodePoolLabel(schema.AsMap(schema.AsMap(gn["metadata"])["labels"])); gp != "" {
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
			accelRes = append(accelRes, fmt.Sprintf("%sx %s", schema.AnyToString(capMap[k]), k))
		}
		cpuS := mapStringOr(capMap, "cpu", "?")
		memS := mapStringOr(capMap, "memory", "?")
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
func ExtractRGTotals(objSpec map[string]any) RGTotals {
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
	for _, rawRG := range schema.AsSlice(objSpec["resourceGroups"]) {
		rg := schema.AsMap(rawRG)
		if rg == nil {
			continue
		}
		for _, rawFlv := range schema.AsSlice(rg["flavors"]) {
			flv := schema.AsMap(rawFlv)
			if flv == nil {
				continue
			}
			fName := schema.AsString(flv["name"])
			if fName != "" && !seenFlavors[fName] {
				seenFlavors[fName] = true
				res.FlavorsUsed = append(res.FlavorsUsed, fName)
			}
			for _, rawRE := range schema.AsSlice(flv["resources"]) {
				re := schema.AsMap(rawRE)
				if re == nil {
					continue
				}
				rName := schema.AsString(re["name"])
				if rName == "" {
					continue
				}
				resFlavorCount[rName]++
				if nomVal, exists := re["nominalQuota"]; exists && nomVal != nil {
					if !seenNom[rName] {
						seenNom[rName] = true
						res.NomOrder = append(res.NomOrder, rName)
					}
					res.NomTotals[rName] += schema.ParseK8sQuantity(nomVal, rName)
				}
				if bl := re["borrowingLimit"]; bl != nil {
					if s := schema.AnyToString(bl); s != "" {
						borrowEntries[rName] = append(borrowEntries[rName], flavorLimit{flavor: fName, limit: s})
					}
				}
				if ll := re["lendingLimit"]; ll != nil {
					if s := schema.AnyToString(ll); s != "" {
						lendEntries[rName] = append(lendEntries[rName], flavorLimit{flavor: fName, limit: s})
					}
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
	allNodes             []map[string]any
	totalNodeCount       int
	labelValSets         map[string]map[string]bool
	nonUniqueLabelKeys   map[string]bool
	nodeGroups           [][]map[string]any
	clusterCap           map[string]float64
	clusterAlloc         map[string]float64
	accelResources       []string
	primaryAccelResource string
	orderedResKeys       []string
}

func classifyNodes(nodesByName map[string]map[string]any, nodeOrder []string) *classifiedNodes {
	allNodes := make([]map[string]any, 0, len(nodeOrder))
	for _, name := range nodeOrder {
		if nObj, ok := nodesByName[name]; ok {
			allNodes = append(allNodes, nObj)
		}
	}
	totalNodeCount := len(allNodes)

	labelValSets := make(map[string]map[string]bool)
	for _, nObj := range allNodes {
		labels := schema.AsMap(schema.AsMap(nObj["metadata"])["labels"])
		for lk, lv := range labels {
			if labelValSets[lk] == nil {
				labelValSets[lk] = make(map[string]bool)
			}
			labelValSets[lk][schema.AnyToString(lv)] = true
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
	groupedMap := make(map[string][]map[string]any)
	for _, nObj := range allNodes {
		fp := NodeGroupFingerprint(nObj, nonUniqueLabelKeys)
		if _, exists := groupedMap[fp]; !exists {
			fpOrder = append(fpOrder, fp)
		}
		groupedMap[fp] = append(groupedMap[fp], nObj)
	}

	nodeGroups := make([][]map[string]any, 0, len(fpOrder))
	for _, fp := range fpOrder {
		nodeGroups = append(nodeGroups, groupedMap[fp])
	}
	slices.SortStableFunc(nodeGroups, func(a, b []map[string]any) int {
		if c := cmp.Compare(len(b), len(a)); c != 0 {
			return c
		}
		na := schema.MetaName(a[0])
		nb := schema.MetaName(b[0])
		return cmp.Compare(na, nb)
	})

	clusterCap := make(map[string]float64)
	clusterAlloc := make(map[string]float64)
	for _, nObj := range allNodes {
		st := schema.AsMap(nObj["status"])
		capMap := schema.AsMap(st["capacity"])
		allocMap := schema.AsMap(st["allocatable"])
		if len(allocMap) == 0 {
			allocMap = capMap
		}
		for rk, rv := range capMap {
			clusterCap[rk] += schema.ParseK8sQuantity(rv, rk)
		}
		for rk, rv := range allocMap {
			clusterAlloc[rk] += schema.ParseK8sQuantity(rv, rk)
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

	primaryAccel := ""
	if len(accelResources) > 0 {
		primaryAccel = accelResources[0]
	}
	orderedResKeys := append([]string{"cpu", "memory", "pods"}, otherRes...)

	return &classifiedNodes{
		allNodes:             allNodes,
		totalNodeCount:       totalNodeCount,
		labelValSets:         labelValSets,
		nonUniqueLabelKeys:   nonUniqueLabelKeys,
		nodeGroups:           nodeGroups,
		clusterCap:           clusterCap,
		clusterAlloc:         clusterAlloc,
		accelResources:       accelResources,
		primaryAccelResource: primaryAccel,
		orderedResKeys:       orderedResKeys,
	}
}
