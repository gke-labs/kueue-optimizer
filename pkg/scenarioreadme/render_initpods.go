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
	"math"
	"slices"
	"strings"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

type countEntry struct {
	key   string
	count int
}

func sortedCountEntriesDesc(m map[string]int) []countEntry {
	items := make([]countEntry, 0, len(m))
	for k, c := range m {
		items = append(items, countEntry{key: k, count: c})
	}
	slices.SortFunc(items, func(a, b countEntry) int {
		return cmp.Or(cmp.Compare(b.count, a.count), cmp.Compare(a.key, b.key))
	})
	return items
}

func renderInitialPodsSection(a *ScenarioAnalysis) []string {
	md := []string{"---", "", "## 4. Initial Running Pods & Initial Cluster Utilization at $t_0$", ""}

	if a.TotalInitialPods == 0 {
		md = append(md, fmt.Sprintf(
			"- **Initial Running Pods in `infra.json`**: **`0`** (the cluster starts completely empty at $t_0 = %s$).",
			schema.FormatEpochISO(a.T0Epoch, false),
		))
		if len(a.AdmittedAtStartWFs) > 0 {
			md = append(md, fmt.Sprintf(
				"- Note: `workflows.json` records **%d** workflow(s) marked with `workloadState: \"Admitted\"` at $t_0$.",
				len(a.AdmittedAtStartWFs),
			))
		}
		md = append(md, "- **Initial Cluster Utilization**: **`0.00%`** across all resources (`cpu`, `memory`, `pods`, accelerators).", "")
		return md
	}

	lifeStats := schema.CalcSummaryStats(a.InitPodLifetimes)
	observedPods := a.TotalInitialPods - a.SynthesizedInitialPods
	freeNodes := max(0, a.TotalNodeCount-len(a.InitNodesUsed))
	denomNodes := max(1, a.TotalNodeCount)
	occPct := 100.0 * float64(len(a.InitNodesUsed)) / float64(denomNodes)

	if a.SynthesizedInitialPods > 0 {
		md = append(md, fmt.Sprintf(
			"At scenario start ($t_0 = %s$), **`%s`** initial running `Pod` objects are accounted for: **`%s`** observed pod(s) placed across **`%s`** of the **`%s`** cluster nodes (`%.1f%%` of nodes occupied; `%s` nodes completely free), plus **`%s`** synthesized pod(s) (without recorded node placement) from pre-admitted $t_0$ workloads.",
			schema.FormatEpochISO(a.T0Epoch, false),
			schema.FormatCommaInt(int64(a.TotalInitialPods)),
			schema.FormatCommaInt(int64(observedPods)),
			schema.FormatCommaInt(int64(len(a.InitNodesUsed))),
			schema.FormatCommaInt(int64(a.TotalNodeCount)),
			occPct,
			schema.FormatCommaInt(int64(freeNodes)),
			schema.FormatCommaInt(int64(a.SynthesizedInitialPods)),
		))
	} else {
		md = append(md, fmt.Sprintf(
			"At scenario start ($t_0 = %s$), **`%s`** running `Pod` objects are pre-placed across **`%s`** of the **`%s`** cluster nodes (`%.1f%%` of nodes occupied; `%s` nodes completely free).",
			schema.FormatEpochISO(a.T0Epoch, false),
			schema.FormatCommaInt(int64(a.TotalInitialPods)),
			schema.FormatCommaInt(int64(len(a.InitNodesUsed))),
			schema.FormatCommaInt(int64(a.TotalNodeCount)),
			occPct,
			schema.FormatCommaInt(int64(freeNodes)),
		))
	}

	if a.AggregatedInitialNodeRecords > 0 {
		md = append(md, fmt.Sprintf(
			"Includes **`%s`** out-of-scope unmanaged pod(s) represented by **`%s`** per-node `unmanaged-pods-*` aggregate record(s) in `infra-pods` (occupying `%s` chamber pod slot(s)).",
			schema.FormatCommaInt(int64(a.AggregatedInitialPods)),
			schema.FormatCommaInt(int64(a.AggregatedInitialNodeRecords)),
			schema.FormatCommaInt(int64(a.AggregatedInitialNodeRecords)),
		))
	}

	if len(a.AdmittedAtStartWFs) > 0 {
		kindCounts := make(map[string]int)
		for _, w := range a.AdmittedAtStartWFs {
			kindCounts[w.Kind]++
		}
		if len(kindCounts) == 1 {
			var onlyKind string
			for k := range kindCounts {
				onlyKind = k
			}
			md = append(md, fmt.Sprintf(
				"Additionally, `workflows.json` records **`%s`** pre-existing `Admitted` `%s` warmup workflow object(s) at $t_0$.",
				schema.FormatCommaInt(int64(len(a.AdmittedAtStartWFs))),
				onlyKind,
			))
		} else {
			items := sortedCountEntriesDesc(kindCounts)
			kParts := make([]string, len(items))
			for i, it := range items {
				kParts[i] = fmt.Sprintf("%s `%s`", schema.FormatCommaInt(int64(it.count)), it.key)
			}
			md = append(md, fmt.Sprintf(
				"Additionally, `workflows.json` records **`%s`** pre-existing `Admitted` warmup workflow object(s) at $t_0$ (%s).",
				schema.FormatCommaInt(int64(len(a.AdmittedAtStartWFs))),
				strings.Join(kParts, ", "),
			))
		}
	}
	md = append(md,
		"",
		"### 4.1 Initial Cluster Utilization Breakdown",
		"",
		"| Resource | Initial Pods Requested | Cluster Allocatable | Free Allocatable at $t_0$ | Initial Utilization (% Allocatable) | Initial Utilization (% Capacity) |",
		"| :--- | ---: | ---: | ---: | ---: | ---: |",
	)

	inOrdered := make(map[string]bool, len(a.OrderedResKeys))
	for _, rk := range a.OrderedResKeys {
		inOrdered[rk] = true
	}
	var extraInitKeys []string
	for rk := range a.InitPodRequestsSum {
		if !inOrdered[rk] {
			extraInitKeys = append(extraInitKeys, rk)
		}
	}
	slices.Sort(extraInitKeys)
	initResKeys := append(slices.Clone(a.OrderedResKeys), extraInitKeys...)

	for _, rk := range initResKeys {
		_, inAlloc := a.ClusterAlloc[rk]
		_, inReq := a.InitPodRequestsSum[rk]
		if !inAlloc && !inReq {
			continue
		}
		used := a.InitPodRequestsSum[rk]
		allocV := a.ClusterAlloc[rk]
		capV := a.ClusterCap[rk]
		freeV := math.Max(0.0, allocV-used)
		pctAlloc := 0.0
		if allocV > 0 {
			pctAlloc = 100.0 * used / allocV
		}
		pctCap := 0.0
		if capV > 0 {
			pctCap = 100.0 * used / capV
		}
		md = append(md, fmt.Sprintf(
			"| `%s` | **%s** | %s | %s | **%.2f%%** | %.2f%% |",
			rk, FmtQuantity(used, rk), FmtQuantity(allocV, rk), FmtQuantity(freeV, rk), pctAlloc, pctCap,
		))
	}
	md = append(md, "", "### 4.2 Initial Pod Remaining Lifetimes & Request Profiles", "")

	if len(a.InitPodLifetimes) > 0 {
		md = append(md, fmt.Sprintf(
			"- **Pods with Finite Remaining Lifetime (`deletionTime - t0`)**: **%s** pods — `min=%s`, `P50=%s`, `AVG=%s`, `P90=%s`, `P99=%s`, `max=%s`",
			schema.FormatCommaInt(int64(len(a.InitPodLifetimes))),
			schema.FormatDurationShort(lifeStats.Min),
			schema.FormatDurationShort(lifeStats.P50),
			schema.FormatDurationShort(lifeStats.Avg),
			schema.FormatDurationShort(lifeStats.P90),
			schema.FormatDurationShort(lifeStats.P99),
			schema.FormatDurationShort(lifeStats.Max),
		))
	}
	if a.InitPodInfiniteCount > 0 {
		md = append(md, fmt.Sprintf(
			"- **Pods with No Deletion Event (Run Entire Scenario / Infinite Duration)**: **%s** pods",
			schema.FormatCommaInt(int64(a.InitPodInfiniteCount)),
		))
	}
	if len(a.InitNodesUsed) > 0 {
		nodeVals := make([]float64, 0, len(a.InitNodesUsed))
		for _, c := range a.InitNodesUsed {
			nodeVals = append(nodeVals, float64(c))
		}
		podsPerOccNode := schema.CalcSummaryStats(nodeVals)
		var occLabel string
		if a.SynthesizedInitialPods > 0 {
			occLabel = fmt.Sprintf(
				"**Observed Pods per Occupied Node (`%s` active nodes; excludes `%s` synthesized pod(s) without recorded placement)**",
				schema.FormatCommaInt(int64(len(a.InitNodesUsed))),
				schema.FormatCommaInt(int64(a.SynthesizedInitialPods)),
			)
		} else {
			occLabel = fmt.Sprintf("**Pods per Occupied Node (`%s` active nodes)**", schema.FormatCommaInt(int64(len(a.InitNodesUsed))))
		}
		md = append(md, fmt.Sprintf(
			"- %s: `min=%d`, `P50=%d`, `AVG=%.2f`, `P90=%d`, `max=%d`",
			occLabel, int(podsPerOccNode.Min), int(podsPerOccNode.P50), podsPerOccNode.Avg, int(podsPerOccNode.P90), int(podsPerOccNode.Max),
		))
	}
	if len(a.InitNSCounts) > 0 {
		items := sortedCountEntriesDesc(a.InitNSCounts)
		nsParts := make([]string, len(items))
		for i, it := range items {
			if it.key == "infra-pods" && a.AggregatedInitialNodeRecords > 0 {
				nsParts[i] = fmt.Sprintf(
					"`%s`: **%s** (includes `%s` via `%s` per-node aggregate record(s))",
					it.key,
					schema.FormatCommaInt(int64(it.count)),
					schema.FormatCommaInt(int64(a.AggregatedInitialPods)),
					schema.FormatCommaInt(int64(a.AggregatedInitialNodeRecords)),
				)
			} else {
				nsParts[i] = fmt.Sprintf("`%s`: **%s**", it.key, schema.FormatCommaInt(int64(it.count)))
			}
		}
		md = append(md, fmt.Sprintf("- **Initial Pods by Namespace**: %s", strings.Join(nsParts, ", ")))
	}
	if a.AggregatedInitialNodeRecords > 0 {
		var aggResOrder []string
		for _, rk := range []string{"cpu", "memory"} {
			if _, ok := a.AggregatedInitialRequestsSum[rk]; ok {
				aggResOrder = append(aggResOrder, rk)
			}
		}
		var otherAgg []string
		for rk, val := range a.AggregatedInitialRequestsSum {
			if rk != "cpu" && rk != "memory" && rk != "pods" && val > 0.0 {
				otherAgg = append(otherAgg, rk)
			}
		}
		slices.Sort(otherAgg)
		aggResOrder = append(aggResOrder, otherAgg...)
		aggResDesc := "*(unspecified)*"
		if len(aggResOrder) > 0 {
			rParts := make([]string, len(aggResOrder))
			for i, rk := range aggResOrder {
				rParts[i] = fmt.Sprintf("`%s`: %s", rk, FmtQuantity(a.AggregatedInitialRequestsSum[rk], rk))
			}
			aggResDesc = strings.Join(rParts, ", ")
		}
		md = append(md, fmt.Sprintf(
			"- **Per-Node Unmanaged Aggregates (`infra-pods/unmanaged-pods-*`)**: **%s** node aggregate record(s) representing **%s** unmanaged pod(s) (%.1f%% of initial pods; summed requests: %s)",
			schema.FormatCommaInt(int64(a.AggregatedInitialNodeRecords)),
			schema.FormatCommaInt(int64(a.AggregatedInitialPods)),
			100.0*float64(a.AggregatedInitialPods)/float64(a.TotalInitialPods),
			aggResDesc,
		))
	}
	md = append(md, "")

	if a.InitPodProfiles.Len() > 0 {
		md = append(md,
			"| Rank | Initial Pod Resource Request Profile | Pod Count | Share of Initial Pods |",
			"| :---: | :--- | ---: | ---: |",
		)
		for idx, item := range a.InitPodProfiles.MostCommon(10) {
			profStr := "*(unspecified)*"
			if len(item.Profile) > 0 {
				pParts := make([]string, len(item.Profile))
				for i, kv := range item.Profile {
					pParts[i] = fmt.Sprintf("`%s: %s`", kv.Key, kv.Value)
				}
				profStr = strings.Join(pParts, ", ")
			}
			md = append(md, fmt.Sprintf(
				"| `%d` | %s | **%s** | %.1f%% |",
				idx+1, profStr, schema.FormatCommaInt(int64(item.Count)), 100.0*float64(item.Count)/float64(a.TotalInitialPods),
			))
		}
		md = append(md, "")
	} else if a.AggregatedInitialNodeRecords > 0 {
		md = append(md, "*(All initial pods are represented by per-node unmanaged aggregates summarized above.)*", "")
	}
	return md
}
