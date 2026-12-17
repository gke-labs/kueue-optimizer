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
	"math"
	"slices"
	"sort"
	"strings"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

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
	freeNodes := a.TotalNodeCount - len(a.InitNodesUsed)
	if freeNodes < 0 {
		freeNodes = 0
	}
	denomNodes := a.TotalNodeCount
	if denomNodes < 1 {
		denomNodes = 1
	}
	occPct := 100.0 * float64(len(a.InitNodesUsed)) / float64(denomNodes)

	if a.SynthesizedInitialPods > 0 {
		md = append(md, fmt.Sprintf(
			"At scenario start ($t_0 = %s$), **`%s`** initial running `Pod` objects are accounted for: **`%s`** observed pod(s) placed across **`%s`** of the **`%s`** cluster nodes (`%.1f%%` of nodes occupied; `%s` nodes completely free), plus **`%s`** synthesized pod(s) (without recorded node placement) from pre-admitted $t_0$ workloads.",
			schema.FormatEpochISO(a.T0Epoch, false),
			formatCommaInt(int64(a.TotalInitialPods)),
			formatCommaInt(int64(observedPods)),
			formatCommaInt(int64(len(a.InitNodesUsed))),
			formatCommaInt(int64(a.TotalNodeCount)),
			occPct,
			formatCommaInt(int64(freeNodes)),
			formatCommaInt(int64(a.SynthesizedInitialPods)),
		))
	} else {
		md = append(md, fmt.Sprintf(
			"At scenario start ($t_0 = %s$), **`%s`** running `Pod` objects are pre-placed across **`%s`** of the **`%s`** cluster nodes (`%.1f%%` of nodes occupied; `%s` nodes completely free).",
			schema.FormatEpochISO(a.T0Epoch, false),
			formatCommaInt(int64(a.TotalInitialPods)),
			formatCommaInt(int64(len(a.InitNodesUsed))),
			formatCommaInt(int64(a.TotalNodeCount)),
			occPct,
			formatCommaInt(int64(freeNodes)),
		))
	}

	if a.AggregatedInitialNodeRecords > 0 {
		md = append(md, fmt.Sprintf(
			"Includes **`%s`** out-of-scope unmanaged pod(s) represented by **`%s`** per-node `unmanaged-pods-*` aggregate record(s) in `infra-pods` (occupying `%s` chamber pod slot(s)).",
			formatCommaInt(int64(a.AggregatedInitialPods)),
			formatCommaInt(int64(a.AggregatedInitialNodeRecords)),
			formatCommaInt(int64(a.AggregatedInitialNodeRecords)),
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
				formatCommaInt(int64(len(a.AdmittedAtStartWFs))),
				onlyKind,
			))
		} else {
			type kc struct {
				k string
				c int
			}
			items := make([]kc, 0, len(kindCounts))
			for k, c := range kindCounts {
				items = append(items, kc{k, c})
			}
			sort.Slice(items, func(i, j int) bool {
				if items[i].c != items[j].c {
					return items[i].c > items[j].c
				}
				return items[i].k < items[j].k
			})
			kParts := make([]string, len(items))
			for i, it := range items {
				kParts[i] = fmt.Sprintf("%s `%s`", formatCommaInt(int64(it.c)), it.k)
			}
			md = append(md, fmt.Sprintf(
				"Additionally, `workflows.json` records **`%s`** pre-existing `Admitted` warmup workflow object(s) at $t_0$ (%s).",
				formatCommaInt(int64(len(a.AdmittedAtStartWFs))),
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
	sort.Strings(extraInitKeys)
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
			formatCommaInt(int64(len(a.InitPodLifetimes))),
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
			formatCommaInt(int64(a.InitPodInfiniteCount)),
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
				formatCommaInt(int64(len(a.InitNodesUsed))),
				formatCommaInt(int64(a.SynthesizedInitialPods)),
			)
		} else {
			occLabel = fmt.Sprintf("**Pods per Occupied Node (`%s` active nodes)**", formatCommaInt(int64(len(a.InitNodesUsed))))
		}
		md = append(md, fmt.Sprintf(
			"- %s: `min=%d`, `P50=%d`, `AVG=%.2f`, `P90=%d`, `max=%d`",
			occLabel, int(podsPerOccNode.Min), int(podsPerOccNode.P50), podsPerOccNode.Avg, int(podsPerOccNode.P90), int(podsPerOccNode.Max),
		))
	}
	if len(a.InitNSCounts) > 0 {
		type nc struct {
			ns  string
			cnt int
		}
		items := make([]nc, 0, len(a.InitNSCounts))
		for ns, cnt := range a.InitNSCounts {
			items = append(items, nc{ns, cnt})
		}
		sort.Slice(items, func(i, j int) bool {
			if items[i].cnt != items[j].cnt {
				return items[i].cnt > items[j].cnt
			}
			return items[i].ns < items[j].ns
		})
		nsParts := make([]string, len(items))
		for i, it := range items {
			if it.ns == "infra-pods" && a.AggregatedInitialNodeRecords > 0 {
				nsParts[i] = fmt.Sprintf(
					"`%s`: **%s** (includes `%s` via `%s` per-node aggregate record(s))",
					it.ns,
					formatCommaInt(int64(it.cnt)),
					formatCommaInt(int64(a.AggregatedInitialPods)),
					formatCommaInt(int64(a.AggregatedInitialNodeRecords)),
				)
			} else {
				nsParts[i] = fmt.Sprintf("`%s`: **%s**", it.ns, formatCommaInt(int64(it.cnt)))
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
		sort.Strings(otherAgg)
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
			formatCommaInt(int64(a.AggregatedInitialNodeRecords)),
			formatCommaInt(int64(a.AggregatedInitialPods)),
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
				idx+1, profStr, formatCommaInt(int64(item.Count)), 100.0*float64(item.Count)/float64(a.TotalInitialPods),
			))
		}
		md = append(md, "")
	} else if a.AggregatedInitialNodeRecords > 0 {
		md = append(md, "*(All initial pods are represented by per-node unmanaged aggregates summarized above.)*", "")
	}
	return md
}

// RenderScenarioReadme renders a full scenario README.md document from a precomputed ScenarioAnalysis.
