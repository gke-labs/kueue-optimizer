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
	"fmt"
	"regexp"
	"sort"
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
	baseNodeResourceKeys = map[string]bool{
		"cpu":               true,
		"memory":            true,
		"pods":              true,
		"ephemeral-storage": true,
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

func isNonAccelResource(resourceKey string) bool {
	return baseNodeResourceKeys[resourceKey] || strings.HasPrefix(resourceKey, "hugepages-")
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
	meta := asMap(nodeObj["metadata"])
	labels := asMap(meta["labels"])
	spec := asMap(nodeObj["spec"])
	status := asMap(nodeObj["status"])
	capMap := asMap(status["capacity"])
	allocMap := asMap(status["allocatable"])
	if len(allocMap) == 0 {
		allocMap = capMap
	}

	groupLabels := make([][2]string, 0)
	for k := range nonUniqueLabelKeys {
		if v, ok := labels[k]; ok {
			groupLabels = append(groupLabels, [2]string{k, normalizeGroupLabelValue(k, pyStr(v))})
		}
	}
	sort.Slice(groupLabels, func(i, j int) bool {
		if groupLabels[i][0] != groupLabels[j][0] {
			return groupLabels[i][0] < groupLabels[j][0]
		}
		return groupLabels[i][1] < groupLabels[j][1]
	})

	capSig := make([][2]string, 0, len(capMap))
	for k, v := range capMap {
		capSig = append(capSig, [2]string{k, pyStr(v)})
	}
	sort.Slice(capSig, func(i, j int) bool {
		if capSig[i][0] != capSig[j][0] {
			return capSig[i][0] < capSig[j][0]
		}
		return capSig[i][1] < capSig[j][1]
	})

	allocSig := make([][2]string, 0, len(allocMap))
	for k, v := range allocMap {
		allocSig = append(allocSig, [2]string{k, pyStr(v)})
	}
	sort.Slice(allocSig, func(i, j int) bool {
		if allocSig[i][0] != allocSig[j][0] {
			return allocSig[i][0] < allocSig[j][0]
		}
		return allocSig[i][1] < allocSig[j][1]
	})

	var taintsSig [][3]string
	for _, rawT := range asSlice(spec["taints"]) {
		t := asMap(rawT)
		if t == nil {
			continue
		}
		taintsSig = append(taintsSig, [3]string{
			pyStrOrEmpty(t["key"]),
			pyStrOrEmpty(t["value"]),
			pyStrOrEmpty(t["effect"]),
		})
	}
	sort.Slice(taintsSig, func(i, j int) bool {
		if taintsSig[i][0] != taintsSig[j][0] {
			return taintsSig[i][0] < taintsSig[j][0]
		}
		if taintsSig[i][1] != taintsSig[j][1] {
			return taintsSig[i][1] < taintsSig[j][1]
		}
		return taintsSig[i][2] < taintsSig[j][2]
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

// DescribeNodeGroup produces a concise human-readable title for a node group.
func DescribeNodeGroup(sampleNode map[string]any, groupIdx int, groupNodes []map[string]any) string {
	labels := asMap(asMap(sampleNode["metadata"])["labels"])
	capMap := asMap(asMap(sampleNode["status"])["capacity"])

	machine := firstTruthyStr(
		labels["node.kubernetes.io/instance-type"],
		labels["beta.kubernetes.io/instance-type"],
		labels["cloud.google.com/gce-machine-type"],
		labels["kueue-optimizer.gke.io/machine-type"],
	)
	accel := firstTruthyStr(
		labels["cloud.google.com/gke-tpu-accelerator"],
		labels["nvidia.com/gpu.product"],
		labels["cloud.google.com/gke-accelerator"],
		labels["kueue-optimizer.gke.io/accelerator"],
	)
	pool := firstTruthyStr(
		labels["cloud.google.com/gke-nodepool"],
		labels["kueue.x-k8s.io/resource-flavor"],
		labels["kueue-optimizer.gke.io/node-pool"],
		labels["node-role.kubernetes.io/role"],
	)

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
			gl := asMap(asMap(gn["metadata"])["labels"])
			gp := firstTruthyStr(
				gl["cloud.google.com/gke-nodepool"],
				gl["kueue.x-k8s.io/resource-flavor"],
				gl["kueue-optimizer.gke.io/node-pool"],
				gl["node-role.kubernetes.io/role"],
			)
			if gp != "" {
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
			if !isNonAccelResource(k) {
				capKeys = append(capKeys, k)
			}
		}
		sort.Strings(capKeys)
		accelRes := make([]string, 0, len(capKeys))
		for _, k := range capKeys {
			accelRes = append(accelRes, fmt.Sprintf("%sx %s", pyStr(capMap[k]), k))
		}
		cpuS := "?"
		if v, ok := capMap["cpu"]; ok {
			cpuS = pyStr(v)
		}
		memS := "?"
		if v, ok := capMap["memory"]; ok {
			memS = pyStr(v)
		}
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
	seenFlavors := make(map[string]bool)
	seenNom := make(map[string]bool)
	for _, rawRG := range asSlice(objSpec["resourceGroups"]) {
		rg := asMap(rawRG)
		if rg == nil {
			continue
		}
		for _, rawFlv := range asSlice(rg["flavors"]) {
			flv := asMap(rawFlv)
			if flv == nil {
				continue
			}
			fName := pyStrOrEmpty(flv["name"])
			if fName != "" && !seenFlavors[fName] {
				seenFlavors[fName] = true
				res.FlavorsUsed = append(res.FlavorsUsed, fName)
			}
			for _, rawRE := range asSlice(flv["resources"]) {
				re := asMap(rawRE)
				if re == nil {
					continue
				}
				rName := pyStrOrEmpty(re["name"])
				if rName == "" {
					continue
				}
				if nomVal, exists := re["nominalQuota"]; exists && nomVal != nil {
					if !seenNom[rName] {
						seenNom[rName] = true
						res.NomOrder = append(res.NomOrder, rName)
					}
					res.NomTotals[rName] += schema.ParseK8sQuantity(nomVal, rName)
				}
				if bl := re["borrowingLimit"]; bl != nil {
					res.BorrowLimits[rName] = pyStr(bl)
				}
				if ll := re["lendingLimit"]; ll != nil {
					res.LendLimits[rName] = pyStr(ll)
				}
			}
		}
	}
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
		labels := asMap(asMap(nObj["metadata"])["labels"])
		for lk, lv := range labels {
			if labelValSets[lk] == nil {
				labelValSets[lk] = make(map[string]bool)
			}
			labelValSets[lk][pyStr(lv)] = true
		}
	}

	nonUniqueLabelKeys := make(map[string]bool)
	maxDistinct := totalNodeCount / 8
	if maxDistinct < 8 {
		maxDistinct = 8
	}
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
	sort.SliceStable(nodeGroups, func(i, j int) bool {
		if len(nodeGroups[i]) != len(nodeGroups[j]) {
			return len(nodeGroups[i]) > len(nodeGroups[j])
		}
		ni := pyStrOrEmpty(asMap(nodeGroups[i][0]["metadata"])["name"])
		nj := pyStrOrEmpty(asMap(nodeGroups[j][0]["metadata"])["name"])
		return ni < nj
	})

	clusterCap := make(map[string]float64)
	clusterAlloc := make(map[string]float64)
	for _, nObj := range allNodes {
		st := asMap(nObj["status"])
		capMap := asMap(st["capacity"])
		allocMap := asMap(st["allocatable"])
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
		if !isNonAccelResource(rk) {
			accelResources = append(accelResources, rk)
		}
		if rk != "cpu" && rk != "memory" && rk != "pods" {
			otherRes = append(otherRes, rk)
		}
	}
	sort.Strings(accelResources)
	sort.Strings(otherRes)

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
