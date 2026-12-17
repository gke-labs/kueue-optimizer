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
	"slices"
	"sort"
	"strings"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

var standardIgnoredNodeLabels = map[string]bool{
	"beta.kubernetes.io/arch":       true,
	"beta.kubernetes.io/os":         true,
	"kubernetes.io/arch":            true,
	"kubernetes.io/os":              true,
	"node-role.kubernetes.io/agent": true,
}

func renderNodesSection(a *ScenarioAnalysis) []string {
	perNodeAvgNodes := "0"
	if a.TotalNodeCount > 0 {
		perNodeAvgNodes = "1"
	}
	md := []string{
		"---",
		"",
		"## 2. Cluster Nodes & Distinct Node Groups",
		"",
		fmt.Sprintf(
			"The cluster contains **%s** `v1/Node` objects partitioned into **%d** distinct hardware/label configuration group(s).",
			formatCommaInt(int64(a.TotalNodeCount)),
			len(a.NodeGroups),
		),
		"",
		"### 2.1 Aggregate Physical Cluster Capacity & Allocatable Resources",
		"",
		"| Resource | Total Capacity | Total Allocatable | Per-Node Average (Capacity) |",
		"| :--- | ---: | ---: | ---: |",
		fmt.Sprintf("| `nodes` | **%s** | **%s** | `%s` |", formatCommaInt(int64(a.TotalNodeCount)), formatCommaInt(int64(a.TotalNodeCount)), perNodeAvgNodes),
	}

	for _, rk := range a.OrderedResKeys {
		_, inCap := a.ClusterCap[rk]
		_, inAlloc := a.ClusterAlloc[rk]
		if !inCap && !inAlloc {
			continue
		}
		cVal := a.ClusterCap[rk]
		aVal := a.ClusterAlloc[rk]
		perNode := 0.0
		if a.TotalNodeCount > 0 {
			perNode = cVal / float64(a.TotalNodeCount)
		}
		md = append(md, fmt.Sprintf(
			"| `%s` | **%s** | **%s** | %s |",
			rk, FmtQuantity(cVal, rk), FmtQuantity(aVal, rk), FmtQuantity(perNode, rk),
		))
	}
	md = append(md, "", "### 2.2 Summary of Distinct Node Groups", "")

	accelColHdr := "Accelerators"
	accelColSep := ":---:"
	if len(a.AccelResources) > 0 {
		hdrs := make([]string, len(a.AccelResources))
		seps := make([]string, len(a.AccelResources))
		for i, ar := range a.AccelResources {
			hdrs[i] = fmt.Sprintf("`%s` / Node", ar)
			seps[i] = "---:"
		}
		accelColHdr = strings.Join(hdrs, " | ")
		accelColSep = strings.Join(seps, " | ")
	}
	md = append(md, fmt.Sprintf("| Group | Node Count | Share | Sample Node Name | `cpu` / Node | `memory` / Node | `pods` / Node | %s | Key Identifying Labels |", accelColHdr))
	md = append(md, fmt.Sprintf("| :--- | ---: | ---: | :--- | ---: | ---: | ---: | %s | :--- |", accelColSep))

	for gIdx, grp := range a.NodeGroups {
		sampleN := grp[0]
		gCnt := len(grp)
		gShare := 0.0
		if a.TotalNodeCount > 0 {
			gShare = 100.0 * float64(gCnt) / float64(a.TotalNodeCount)
		}
		nMeta := asMap(sampleN["metadata"])
		nLabels := asMap(nMeta["labels"])
		nCap := asMap(asMap(sampleN["status"])["capacity"])
		gTitle := DescribeNodeGroup(sampleN, gIdx, grp)

		accelCells := "none"
		if len(a.AccelResources) > 0 {
			cells := make([]string, len(a.AccelResources))
			for i, ar := range a.AccelResources {
				if v, ok := nCap[ar]; ok {
					cells[i] = pyStr(v)
				} else {
					cells[i] = "0"
				}
			}
			accelCells = strings.Join(cells, " | ")
		}

		labelKeys := make([]string, 0, len(nLabels))
		for k := range nLabels {
			labelKeys = append(labelKeys, k)
		}
		sort.Strings(labelKeys)
		var keyLblItems []string
		for _, k := range labelKeys {
			if a.NonUniqueLabelKeys[k] && !standardIgnoredNodeLabels[k] {
				vs := pyStr(nLabels[k])
				if vs != "" {
					keyLblItems = append(keyLblItems, fmt.Sprintf("`%s=%s`", k, vs))
				}
			}
		}
		keyLblStr := "*(standard KWOK labels)*"
		if len(keyLblItems) > 0 {
			if len(keyLblItems) > 5 {
				keyLblItems = keyLblItems[:5]
			}
			keyLblStr = strings.Join(keyLblItems, ", ")
		}

		nodeName := "?"
		if v, ok := nMeta["name"]; ok {
			nodeName = pyStr(v)
		}
		cpuCap := "?"
		if v, ok := nCap["cpu"]; ok {
			cpuCap = pyStr(v)
		}
		memCap := "?"
		if v, ok := nCap["memory"]; ok {
			memCap = pyStr(v)
		}
		podsCap := "?"
		if v, ok := nCap["pods"]; ok {
			podsCap = pyStr(v)
		}

		md = append(md, fmt.Sprintf(
			"| **%s** | **%s** | %.1f%% | `%s` | `%s` | `%s` | `%s` | %s | %s |",
			gTitle, formatCommaInt(int64(gCnt)), gShare, nodeName, cpuCap, memCap, podsCap, accelCells, keyLblStr,
		))
	}
	md = append(md, "", "### 2.3 Sample Node Manifest (YAML) from Each Distinct Group", "")

	for gIdx, grp := range a.NodeGroups {
		sampleN := grp[0]
		gTitle := DescribeNodeGroup(sampleN, gIdx, grp)
		nMeta := asMap(sampleN["metadata"])
		nName := fmt.Sprintf("node-%d", gIdx)
		if v, ok := nMeta["name"]; ok {
			nName = pyStr(v)
		}
		var yamlObj any = sampleN
		if ord, ok := a.OrderedNodes[nName]; ok {
			yamlObj = ord
		}
		md = append(md,
			fmt.Sprintf("#### %s — Sample Node `%s` (%s nodes in group)", gTitle, nName, formatCommaInt(int64(len(grp)))),
			"",
			"```yaml",
			schema.ToCleanYAML(yamlObj),
			"```",
			"",
		)
	}
	return md
}

func countNonEmptyNodeLabels(nodes []map[string]any, labelKey string) map[string]int {
	counts := make(map[string]int)
	for _, nObj := range nodes {
		labels := asMap(asMap(nObj["metadata"])["labels"])
		if val, ok := labels[labelKey]; ok && val != nil {
			vs := pyStr(val)
			if vs != "" {
				counts[vs]++
			}
		}
	}
	return counts
}

var extraTopoSubstrings = []string{"topology", "partition", "rack", "island", "cube", "zone", "block", "switch"}

func renderTopologySection(a *ScenarioAnalysis) []string {
	md := []string{"---", "", "## 3. Cluster Topology & Node Distribution", ""}

	if len(a.TopologiesByName) > 0 {
		md = append(md,
			fmt.Sprintf("This scenario defines **%d** Kueue `Topology` resource(s) for Topology-Aware Scheduling (`TAS`):", len(a.TopologiesByName)),
			"",
		)
		topoNames := make([]string, 0, len(a.TopologiesByName))
		for tName := range a.TopologiesByName {
			topoNames = append(topoNames, tName)
		}
		sort.Strings(topoNames)

		for idx, tName := range topoNames {
			tIdx := idx + 1
			tObj := a.TopologiesByName[tName]
			var levels []string
			for _, rawLv := range asSlice(asMap(tObj["spec"])["levels"]) {
				lv := asMap(rawLv)
				if lv != nil && isTruthy(lv["nodeLabel"]) {
					levels = append(levels, pyStr(lv["nodeLabel"]))
				}
			}
			var yamlObj any = tObj
			if ord, ok := a.OrderedTopologies[tName]; ok {
				yamlObj = ord
			}
			md = append(md,
				fmt.Sprintf("### 3.%d Topology `%s` (%d Hierarchy Level%s)", tIdx, tName, len(levels), pluralS(len(levels))),
				"",
				"```yaml",
				schema.ToCleanYAML(yamlObj),
				"```",
				"",
				fmt.Sprintf("#### Node Distribution Across `%s` Hierarchy Levels", tName),
				"",
				"| Level | Topology Label (`nodeLabel`) | Distinct Domains | Nodes w/ Label | Min Nodes/Domain | Median (P50) | Mean Nodes/Domain | Max Nodes/Domain | Domain Balance | Sample Domain Counts |",
				"| :---: | :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- | :--- |",
			)

			domCountsByLevel := make(map[string]map[string]int, len(levels))
			for _, lblKey := range levels {
				domCountsByLevel[lblKey] = countNonEmptyNodeLabels(a.AllNodes, lblKey)
			}

			for i, lblKey := range levels {
				lvIdx := i + 1
				domCounts := domCountsByLevel[lblKey]
				if len(domCounts) == 0 {
					md = append(md, fmt.Sprintf(
						"| `L%d` | `%s` | `0` | `0 / %s` | — | — | — | — | Unused | *(label absent on nodes)* |",
						lvIdx, lblKey, formatCommaInt(int64(a.TotalNodeCount)),
					))
					continue
				}
				cntVals := make([]float64, 0, len(domCounts))
				distOfSizes := make(map[int]int)
				for _, c := range domCounts {
					cntVals = append(cntVals, float64(c))
					distOfSizes[c]++
				}
				stC := schema.CalcSummaryStats(cntVals)
				covered := int64(stC.Sum)
				balanced := "Uniform"
				if stC.Min != stC.Max {
					balanced = fmt.Sprintf("Asymmetric (`%d..%d`)", int(stC.Min), int(stC.Max))
				}
				var sampleDoms string
				if len(distOfSizes) == 1 {
					var sizeVal int
					for sz := range distOfSizes {
						sizeVal = sz
					}
					domNames := make([]string, 0, len(domCounts))
					for d := range domCounts {
						domNames = append(domNames, d)
					}
					sort.Strings(domNames)
					limit := min(3, len(domNames))
					sParts := make([]string, limit)
					for j := 0; j < limit; j++ {
						d := domNames[j]
						sParts[j] = fmt.Sprintf("`%s` (%d)", d, domCounts[d])
					}
					sampleDoms = strings.Join(sParts, ", ")
					if len(domCounts) > 3 {
						sampleDoms += fmt.Sprintf(", … (%dx `%d` nodes)", len(domCounts), sizeVal)
					}
				} else {
					sizes := make([]int, 0, len(distOfSizes))
					for sz := range distOfSizes {
						sizes = append(sizes, sz)
					}
					sort.Sort(sort.Reverse(sort.IntSlice(sizes)))
					sParts := make([]string, len(sizes))
					for j, sz := range sizes {
						numD := distOfSizes[sz]
						sParts[j] = fmt.Sprintf("%d domain%s × %d nodes", numD, pluralS(numD), sz)
					}
					sampleDoms = strings.Join(sParts, ", ")
				}
				md = append(md, fmt.Sprintf(
					"| `L%d` | `%s` | **%s** | `%s / %s` | `%d` | `%d` | `%.1f` | `%d` | %s | %s |",
					lvIdx, lblKey, formatCommaInt(int64(len(domCounts))),
					formatCommaInt(covered), formatCommaInt(int64(a.TotalNodeCount)),
					int(stC.Min), int(stC.P50), stC.Avg, int(stC.Max), balanced, sampleDoms,
				))
			}
			md = append(md, "")

			if len(levels) >= 2 {
				md = append(md,
					fmt.Sprintf("#### Hierarchical Tree Branching Summary (`%s`)", tName),
					"",
					"```text",
					fmt.Sprintf("Cluster Total: %s nodes", formatCommaInt(int64(a.TotalNodeCount))),
				)
				for i, lblKey := range levels {
					lvIdx := i + 1
					domCounts := domCountsByLevel[lblKey]
					indentStr := strings.Repeat("  ", lvIdx)
					if len(domCounts) == 0 {
						md = append(md, fmt.Sprintf("%s└── L%d [%s]: 0 domains (not labeled on nodes)", indentStr, lvIdx, lblKey))
						continue
					}
					sizeHist := make(map[int]int)
					for _, c := range domCounts {
						sizeHist[c]++
					}
					sizes := make([]int, 0, len(sizeHist))
					for sz := range sizeHist {
						sizes = append(sizes, sz)
					}
					sort.Sort(sort.Reverse(sort.IntSlice(sizes)))
					hParts := make([]string, len(sizes))
					for j, sz := range sizes {
						hParts[j] = fmt.Sprintf("%d domain(s) of %d node(s)", sizeHist[sz], sz)
					}
					md = append(md, fmt.Sprintf(
						"%s└── L%d [%s]: %s total domains (%s)",
						indentStr, lvIdx, lblKey, formatCommaInt(int64(len(domCounts))), strings.Join(hParts, ", "),
					))
				}
				md = append(md, "```", "")
			}
		}
	} else {
		md = append(md,
			"No `kueue.x-k8s.io/Topology` CRD is defined in `infra.json` (Topology-Aware Scheduling is not explicitly configured via a `Topology` object).",
			"",
		)
	}

	coveredTopoKeys := make(map[string]bool)
	for _, tObj := range a.TopologiesByName {
		for _, rawLv := range asSlice(asMap(tObj["spec"])["levels"]) {
			if lv := asMap(rawLv); lv != nil {
				coveredTopoKeys[pyStrOrEmpty(lv["nodeLabel"])] = true
			}
		}
	}

	allLabelKeys := make([]string, 0, len(a.LabelValSets))
	for lk := range a.LabelValSets {
		allLabelKeys = append(allLabelKeys, lk)
	}
	sort.Strings(allLabelKeys)

	var extraTopoKeys []string
	for _, lk := range allLabelKeys {
		if coveredTopoKeys[lk] || lk == "kubernetes.io/hostname" {
			continue
		}
		isCandidate := slices.Contains(CommonTopologyLabelCandidates, lk)
		if !isCandidate {
			lower := strings.ToLower(lk)
			for _, sub := range extraTopoSubstrings {
				if strings.Contains(lower, sub) {
					isCandidate = true
					break
				}
			}
		}
		if !isCandidate {
			continue
		}
		nonEmptyCnt := 0
		for v := range a.LabelValSets[lk] {
			if v != "" {
				nonEmptyCnt++
			}
		}
		if nonEmptyCnt > 1 && nonEmptyCnt < a.TotalNodeCount {
			extraTopoKeys = append(extraTopoKeys, lk)
		}
	}

	if len(extraTopoKeys) > 0 {
		md = append(md,
			"### Additional Node Placement / Topology Labels on Nodes",
			"",
			"| Node Label Key | Distinct Values | Min Nodes/Value | Median (P50) | Mean Nodes/Value | Max Nodes/Value | Distribution Summary |",
			"| :--- | ---: | ---: | ---: | ---: | ---: | :--- |",
		)
		for _, lk := range extraTopoKeys {
			domCounts := countNonEmptyNodeLabels(a.AllNodes, lk)
			if len(domCounts) == 0 {
				continue
			}
			cntVals := make([]float64, 0, len(domCounts))
			sizeHist := make(map[int]int)
			for _, c := range domCounts {
				cntVals = append(cntVals, float64(c))
				sizeHist[c]++
			}
			stC := schema.CalcSummaryStats(cntVals)
			sizes := make([]int, 0, len(sizeHist))
			for sz := range sizeHist {
				sizes = append(sizes, sz)
			}
			sort.Sort(sort.Reverse(sort.IntSlice(sizes)))
			hParts := make([]string, len(sizes))
			for j, sz := range sizes {
				hParts[j] = fmt.Sprintf("%d × %d nodes", sizeHist[sz], sz)
			}
			md = append(md, fmt.Sprintf(
				"| `%s` | **%s** | `%d` | `%d` | `%.1f` | `%d` | %s |",
				lk, formatCommaInt(int64(len(domCounts))), int(stC.Min), int(stC.P50), stC.Avg, int(stC.Max), strings.Join(hParts, ", "),
			))
		}
		md = append(md, "")
	}
	return md
}
