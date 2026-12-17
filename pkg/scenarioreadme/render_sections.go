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
	"sort"
	"strings"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func renderKueueSetupSection(a *ScenarioAnalysis) []string {
	md := []string{
		"---",
		"",
		"## 5. Kueue Setup: ResourceFlavors, Cohorts, ClusterQueues, Namespaces & LocalQueues",
		"",
	}
	if a.KueueConfiguration != nil {
		var cfgObj any = a.KueueConfiguration
		if a.OrderedKueueConfig != nil {
			cfgObj = *a.OrderedKueueConfig
		}
		md = append(md,
			"### 5.0 Kueue Controller `Configuration` (`infra.json`)",
			"",
			"When replaying this scenario, `kueue-optimizer testrunner` applies the following declarative Kueue `Configuration` statement into `ConfigMap/kueue-manager-config` when deploying the `kueue-optimizer` chamber:",
			"",
			"```yaml",
			schema.ToCleanYAML(cfgObj),
			"```",
			"",
		)
	}
	md = append(md, "### 5.1 ResourceFlavors (`ResourceFlavor`) & Topology Binding", "")

	if len(a.FlavorsByName) > 0 {
		md = append(md,
			"| ResourceFlavor Name | Bound `topologyName` | Node Selector Labels (`spec.nodeLabels`) | Node Taints / Tolerations |",
			"| :--- | :--- | :--- | :--- |",
		)
		rfNames := make([]string, 0, len(a.FlavorsByName))
		for k := range a.FlavorsByName {
			rfNames = append(rfNames, k)
		}
		sort.Strings(rfNames)
		for _, rfName := range rfNames {
			rfSpec := asMap(a.FlavorsByName[rfName]["spec"])
			topoRaw := strings.TrimSpace(pyStrOrEmpty(rfSpec["topologyName"]))
			topoRef := "*(none)*"
			if topoRaw != "" {
				topoRef = fmt.Sprintf("`%s`", topoRaw)
			}
			nLbls := asMap(rfSpec["nodeLabels"])
			nLblStr := "*(matches all nodes)*"
			if len(nLbls) > 0 {
				lKeys := make([]string, 0, len(nLbls))
				for k := range nLbls {
					lKeys = append(lKeys, k)
				}
				sort.Strings(lKeys)
				lParts := make([]string, len(lKeys))
				for i, k := range lKeys {
					lParts[i] = fmt.Sprintf("`%s=%s`", k, pyStr(nLbls[k]))
				}
				nLblStr = strings.Join(lParts, ", ")
			}
			taints := asSlice(rfSpec["nodeTaints"])
			tols := asSlice(rfSpec["tolerations"])
			var ttParts []string
			if len(taints) > 0 {
				ttParts = append(ttParts, fmt.Sprintf("%d taint(s)", len(taints)))
			}
			if len(tols) > 0 {
				ttParts = append(ttParts, fmt.Sprintf("%d toleration(s)", len(tols)))
			}
			ttStr := "none"
			if len(ttParts) > 0 {
				ttStr = strings.Join(ttParts, ", ")
			}
			md = append(md, fmt.Sprintf("| `%s` | %s | %s | %s |", rfName, topoRef, nLblStr, ttStr))
		}
		md = append(md, "")
	} else {
		md = append(md, "*(No `ResourceFlavor` objects defined in `infra.json`.)*", "")
	}

	md = append(md, "### 5.2 Workload Priority Classes (`WorkloadPriorityClass`)", "")
	if len(a.WPCByName) > 0 {
		md = append(md,
			"| Priority Class Name | Priority `value` | API Version | Description |",
			"| :--- | ---: | :--- | :--- |",
		)
		wpcs := make([]map[string]any, 0, len(a.WPCByName))
		for _, wObj := range a.WPCByName {
			wpcs = append(wpcs, wObj)
		}
		sort.Slice(wpcs, func(i, j int) bool {
			vi, _ := asInt(wpcs[i]["value"])
			vj, _ := asInt(wpcs[j]["value"])
			if vi != vj {
				return vi > vj
			}
			ni := pyStrOrEmpty(asMap(wpcs[i]["metadata"])["name"])
			nj := pyStrOrEmpty(asMap(wpcs[j]["metadata"])["name"])
			return ni < nj
		})
		for _, wObj := range wpcs {
			wm := asMap(wObj["metadata"])
			wName := "?"
			if v, ok := wm["name"]; ok {
				wName = pyStr(v)
			}
			wVal := "0"
			if v, ok := wObj["value"]; ok {
				wVal = pyStr(v)
			}
			wAPI := ""
			if v, ok := wObj["apiVersion"]; ok {
				wAPI = pyStr(v)
			}
			wDesc := pyStrOrEmpty(wObj["description"])
			if wDesc == "" {
				wDesc = "—"
			}
			md = append(md, fmt.Sprintf("| `%s` | **`%s`** | `%s` | %s |", wName, wVal, wAPI, wDesc))
		}
		md = append(md, "")
	} else {
		md = append(md, "*(No explicit `WorkloadPriorityClass` objects defined in `infra.json`; all workloads run at default priority unless annotated.)*", "")
	}

	md = append(md, "### 5.3 Cohorts & ClusterQueues — Quotas, Preemption & Fair Sharing", "")

	cqRGCache := make(map[string]RGTotals, len(a.CQsByName))
	for cqName, cqObj := range a.CQsByName {
		cqRGCache[cqName] = ExtractRGTotals(asMap(cqObj["spec"]))
	}
	cohortRGCache := make(map[string]RGTotals, len(a.CohortsByName))
	for chName, chObj := range a.CohortsByName {
		cohortRGCache[chName] = ExtractRGTotals(asMap(chObj["spec"]))
	}

	allQuotaResSet := make(map[string]bool)
	for _, rg := range cqRGCache {
		for rk := range rg.NomTotals {
			allQuotaResSet[rk] = true
		}
	}
	for _, rg := range cohortRGCache {
		for rk := range rg.NomTotals {
			allQuotaResSet[rk] = true
		}
	}
	var quotaResOrdered []string
	for _, base := range []string{"cpu", "memory", "pods"} {
		if allQuotaResSet[base] {
			quotaResOrdered = append(quotaResOrdered, base)
		}
	}
	var otherQuotaRes []string
	for rk := range allQuotaResSet {
		if rk != "cpu" && rk != "memory" && rk != "pods" {
			otherQuotaRes = append(otherQuotaRes, rk)
		}
	}
	sort.Strings(otherQuotaRes)
	quotaResOrdered = append(quotaResOrdered, otherQuotaRes...)

	allCohortSet := make(map[string]bool, len(a.CohortsByName))
	for chName := range a.CohortsByName {
		allCohortSet[chName] = true
	}
	for _, cqObj := range a.CQsByName {
		cSpec := asMap(cqObj["spec"])
		cRef := strings.TrimSpace(firstTruthyStr(cSpec["cohortName"], cSpec["cohort"]))
		if cRef != "" {
			allCohortSet[cRef] = true
		}
	}
	allCohortNames := make([]string, 0, len(allCohortSet))
	for chName := range allCohortSet {
		allCohortNames = append(allCohortNames, chName)
	}
	sort.Strings(allCohortNames)

	cqNamesSorted := make([]string, 0, len(a.CQsByName))
	for k := range a.CQsByName {
		cqNamesSorted = append(cqNamesSorted, k)
	}
	sort.Strings(cqNamesSorted)

	if len(allCohortNames) > 0 {
		md = append(md,
			"#### Cohort Configuration",
			"",
			"| Cohort Name | Explicit CRD in `infra.json` | Parent Cohort | Fair-Sharing Weight | Member ClusterQueues | Direct Cohort Remainder Quota |",
			"| :--- | :---: | :--- | :---: | :---: | :--- |",
		)
		for _, chName := range allCohortNames {
			chObj, hasExplicit := a.CohortsByName[chName]
			chSpec := asMap(chObj["spec"])
			hasCRD := "Implicit (via CQ `spec.cohort`)"
			if hasExplicit {
				hasCRD = "Yes"
			}
			parentRaw := strings.TrimSpace(firstTruthyStr(chSpec["parentName"], chSpec["parent"]))
			parentC := "*(root)*"
			if parentRaw != "" {
				parentC = fmt.Sprintf("`%s`", parentRaw)
			}
			fsW := pyStrOrEmpty(asMap(chSpec["fairSharing"])["weight"])
			if fsW == "" {
				fsW = "1 (default)"
			}
			var memberCQs []string
			for _, cqN := range cqNamesSorted {
				cqSpec := asMap(a.CQsByName[cqN]["spec"])
				if firstTruthyStr(cqSpec["cohortName"], cqSpec["cohort"]) == chName {
					memberCQs = append(memberCQs, cqN)
				}
			}
			memberStr := "none"
			if len(memberCQs) > 0 {
				qCQs := make([]string, len(memberCQs))
				for i, c := range memberCQs {
					qCQs[i] = fmt.Sprintf("`%s`", c)
				}
				memberStr = strings.Join(qCQs, ", ")
			}
			remStr := "none (`0`)"
			if rg, ok := cohortRGCache[chName]; ok && len(rg.NomOrder) > 0 {
				rParts := make([]string, len(rg.NomOrder))
				for i, rk := range rg.NomOrder {
					rParts[i] = fmt.Sprintf("`%s`: %s", rk, FmtQuantity(rg.NomTotals[rk], rk))
				}
				remStr = strings.Join(rParts, ", ")
			}
			md = append(md, fmt.Sprintf(
				"| `%s` | %s | %s | `%s` | **%d** (%s) | %s |",
				chName, hasCRD, parentC, fsW, len(memberCQs), memberStr, remStr,
			))
		}
		md = append(md, "")
	}

	md = append(md, "#### ClusterQueue Quotas, Preemption & Fair-Sharing Configuration", "")
	if len(a.CQsByName) > 0 {
		resHdrParts := make([]string, len(quotaResOrdered))
		resSepParts := make([]string, len(quotaResOrdered))
		for i, rk := range quotaResOrdered {
			resHdrParts[i] = fmt.Sprintf("Nominal `%s`", rk)
			resSepParts[i] = "---:"
		}
		md = append(md,
			fmt.Sprintf("| ClusterQueue | Cohort | Queueing Strategy | FS Weight | Flavors | %s | Borrowing / Lending Limits | Preemption Policy (`withinCQ` / `reclaim` / `borrow`) |", strings.Join(resHdrParts, " | ")),
			fmt.Sprintf("| :--- | :--- | :--- | :---: | :--- | %s | :--- | :--- |", strings.Join(resSepParts, " | ")),
		)

		totalNomAcrossAll := make(map[string]float64)
		for _, rg := range cohortRGCache {
			for rk, rv := range rg.NomTotals {
				totalNomAcrossAll[rk] += rv
			}
		}

		for _, cqName := range cqNamesSorted {
			cqSpec := asMap(a.CQsByName[cqName]["spec"])
			cRaw := strings.TrimSpace(firstTruthyStr(cqSpec["cohortName"], cqSpec["cohort"]))
			cRef := "*(standalone)*"
			if cRaw != "" {
				cRef = fmt.Sprintf("`%s`", cRaw)
			}
			qStrat := pyStrOrEmpty(cqSpec["queueingStrategy"])
			if qStrat == "" {
				qStrat = "BestEffortFIFO"
			}
			fsW := pyStrOrEmpty(asMap(cqSpec["fairSharing"])["weight"])
			if fsW == "" {
				fsW = "1"
			}
			rg := cqRGCache[cqName]
			for rk, rv := range rg.NomTotals {
				totalNomAcrossAll[rk] += rv
			}

			nomCells := make([]string, len(quotaResOrdered))
			for i, rk := range quotaResOrdered {
				nomCells[i] = fmt.Sprintf("**%s**", FmtQuantity(rg.NomTotals[rk], rk))
			}

			var blParts []string
			if len(rg.BorrowLimits) > 0 {
				bKeys := make([]string, 0, len(rg.BorrowLimits))
				for k := range rg.BorrowLimits {
					bKeys = append(bKeys, k)
				}
				sort.Strings(bKeys)
				bItems := make([]string, len(bKeys))
				for i, k := range bKeys {
					bItems[i] = fmt.Sprintf("`%s=%s`", k, rg.BorrowLimits[k])
				}
				blParts = append(blParts, "borrow: "+strings.Join(bItems, ", "))
			}
			if len(rg.LendLimits) > 0 {
				lKeys := make([]string, 0, len(rg.LendLimits))
				for k := range rg.LendLimits {
					lKeys = append(lKeys, k)
				}
				sort.Strings(lKeys)
				lItems := make([]string, len(lKeys))
				for i, k := range lKeys {
					lItems[i] = fmt.Sprintf("`%s=%s`", k, rg.LendLimits[k])
				}
				blParts = append(blParts, "lend: "+strings.Join(lItems, ", "))
			}
			blStr := "unbounded (default)"
			if len(blParts) > 0 {
				blStr = strings.Join(blParts, "; ")
			}

			pre := asMap(cqSpec["preemption"])
			wCQ := pyStrOrEmpty(pre["withinClusterQueue"])
			if wCQ == "" {
				wCQ = "Never"
			}
			rec := pyStrOrEmpty(pre["reclaimWithinCohort"])
			if rec == "" {
				rec = "Never"
			}
			bwc := "Never"
			if bwcRaw, ok := pre["borrowWithinCohort"]; ok && bwcRaw != nil {
				if bwcMap := asMap(bwcRaw); bwcMap != nil {
					if p := pyStrOrEmpty(bwcMap["policy"]); p != "" {
						bwc = p
					}
				} else {
					bwc = pyStr(bwcRaw)
				}
			}
			preStr := fmt.Sprintf("`%s` / `%s` / `%s`", wCQ, rec, bwc)

			flvStr := "—"
			if len(rg.FlavorsUsed) > 0 {
				qFlvs := make([]string, len(rg.FlavorsUsed))
				for i, f := range rg.FlavorsUsed {
					qFlvs[i] = fmt.Sprintf("`%s`", f)
				}
				flvStr = strings.Join(qFlvs, ", ")
			}

			md = append(md, fmt.Sprintf(
				"| `%s` | %s | `%s` | `%s` | %s | %s | %s | %s |",
				cqName, cRef, qStrat, fsW, flvStr, strings.Join(nomCells, " | "), blStr, preStr,
			))
		}

		totCells := make([]string, len(quotaResOrdered))
		for i, rk := range quotaResOrdered {
			tVal := totalNomAcrossAll[rk]
			cCap := a.ClusterCap[rk]
			pctS := ""
			if cCap > 0 {
				pctS = fmt.Sprintf(" (%.1f%% of cluster)", 100.0*tVal/cCap)
			}
			totCells[i] = fmt.Sprintf("**%s**%s", FmtQuantity(tVal, rk), pctS)
		}
		md = append(md, fmt.Sprintf("| **Total Nominal Quota (CQs + Cohort)** | — | — | — | — | %s | — | — |", strings.Join(totCells, " | ")), "")
	} else {
		md = append(md, "*(No `ClusterQueue` objects defined in `infra.json`.)*", "")
	}

	md = append(md, "### 5.4 Namespaces & LocalQueues (`Namespace` & `LocalQueue`)", "")
	nsSet := make(map[string]bool)
	for ns := range a.NamespacesByName {
		nsSet[ns] = true
	}
	for k := range a.LQsByKey {
		nsSet[k.Namespace] = true
	}
	for _, w := range a.UnadmittedWFs {
		nsSet[w.Namespace] = true
	}
	allNSNames := make([]string, 0, len(nsSet))
	for ns := range nsSet {
		allNSNames = append(allNSNames, ns)
	}
	sort.Strings(allNSNames)
	nsListStr := "*(default)*"
	if len(allNSNames) > 0 {
		qNS := make([]string, len(allNSNames))
		for i, ns := range allNSNames {
			qNS[i] = fmt.Sprintf("`%s`", ns)
		}
		nsListStr = strings.Join(qNS, ", ")
	}
	md = append(md, fmt.Sprintf("- **Namespaces (`%d`)**: %s", len(allNSNames), nsListStr), "")

	if len(a.LQsByKey) > 0 {
		wfCountByLQ := make(map[schema.NamespaceNameKey]int)
		for _, w := range a.UnadmittedWFs {
			wfCountByLQ[schema.NamespaceNameKey{Namespace: w.Namespace, Name: w.LocalQueue}]++
		}
		md = append(md,
			"| Namespace | LocalQueue Name | Target `ClusterQueue` (`spec.clusterQueue`) | Target CQ Exists? | Target Cohort | Unadmitted Workloads Submitted |",
			"| :--- | :--- | :--- | :---: | :--- | ---: |",
		)
		sortedLQs := make([]schema.NamespaceNameKey, 0, len(a.LQsByKey))
		for k := range a.LQsByKey {
			sortedLQs = append(sortedLQs, k)
		}
		sort.Slice(sortedLQs, func(i, j int) bool {
			if sortedLQs[i].Namespace != sortedLQs[j].Namespace {
				return sortedLQs[i].Namespace < sortedLQs[j].Namespace
			}
			return sortedLQs[i].Name < sortedLQs[j].Name
		})
		for _, k := range sortedLQs {
			targetCQ := pyStrOrEmpty(asMap(a.LQsByKey[k]["spec"])["clusterQueue"])
			cqObj, cqExists := a.CQsByName[targetCQ]
			targetCohort := "*(missing CQ)*"
			cqExistsStr := "**NO**"
			if cqExists {
				cqExistsStr = "Yes"
				cqSpec := asMap(cqObj["spec"])
				tcRaw := strings.TrimSpace(firstTruthyStr(cqSpec["cohortName"], cqSpec["cohort"]))
				if tcRaw != "" {
					targetCohort = fmt.Sprintf("`%s`", tcRaw)
				} else {
					targetCohort = "*(standalone)*"
				}
			}
			md = append(md, fmt.Sprintf(
				"| `%s` | `%s` | `%s` | %s | %s | **%s** |",
				k.Namespace, k.Name, targetCQ, cqExistsStr, targetCohort, formatCommaInt(int64(wfCountByLQ[k])),
			))
		}
		var undeclared []schema.NamespaceNameKey
		for k, cnt := range wfCountByLQ {
			if _, exists := a.LQsByKey[k]; !exists && cnt > 0 {
				undeclared = append(undeclared, k)
			}
		}
		sort.Slice(undeclared, func(i, j int) bool {
			if undeclared[i].Namespace != undeclared[j].Namespace {
				return undeclared[i].Namespace < undeclared[j].Namespace
			}
			return undeclared[i].Name < undeclared[j].Name
		})
		for _, u := range undeclared {
			md = append(md, fmt.Sprintf(
				"| `%s` | `%s` *(undeclared in `infra.json`)* | *(none)* | **NO** | — | **%s** |",
				u.Namespace, u.Name, formatCommaInt(int64(wfCountByLQ[u])),
			))
		}
		md = append(md, "")
	} else {
		md = append(md, "*(No `LocalQueue` objects defined in `infra.json`.)*", "")
	}
	return md
}

func renderTimelineSection(a *ScenarioAnalysis) []string {
	md := []string{"---", "", "## 6. Scenario Timeline & Arrival Dynamics", ""}

	var interArrivals []float64
	for i := 1; i < len(a.UnadmittedWFs); i++ {
		interArrivals = append(interArrivals, a.UnadmittedWFs[i].ArrivalEpoch-a.UnadmittedWFs[i-1].ArrivalEpoch)
	}
	iaStats := schema.CalcSummaryStats(interArrivals)
	arrivalRatePerMin := 0.0
	arrivalRatePerHr := 0.0
	if a.TestLengthSec > 0 {
		arrivalRatePerMin = float64(len(a.UnadmittedWFs)) / (a.TestLengthSec / 60.0)
		arrivalRatePerHr = float64(len(a.UnadmittedWFs)) / (a.TestLengthSec / 3600.0)
	}

	t0Val := 0.0
	if a.T0Epoch != nil {
		t0Val = *a.T0Epoch
	}
	tFirstVal := 0.0
	if a.TFirstUnadmitted != nil {
		tFirstVal = *a.TFirstUnadmitted
	}
	tLastVal := 0.0
	if a.TLastUnadmitted != nil {
		tLastVal = *a.TLastUnadmitted
	}

	md = append(md,
		"| Timeline Metric | Value |",
		"| :--- | :--- |",
		fmt.Sprintf("| **Infrastructure Bootstrap Timestamp ($t_0$)** | `%s` |", schema.FormatEpochISO(a.T0Epoch, false)),
		fmt.Sprintf("| **First Unadmitted Workload Arrival ($t_{\\text{first}}$)** | `%s` (offset `+%.2fs` from $t_0$) |", schema.FormatEpochISO(a.TFirstUnadmitted, false), math.Max(0.0, tFirstVal-t0Val)),
		fmt.Sprintf("| **Last Unadmitted Workload Arrival ($t_{\\text{last}}$)** | `%s` (offset `+%.2fs` from $t_0$) |", schema.FormatEpochISO(a.TLastUnadmitted, false), math.Max(0.0, tLastVal-t0Val)),
		fmt.Sprintf("| **Active Test Arrival Duration ($T_{\\text{test}} = t_{\\text{last}} - t_{\\text{first}}$)** | **%s** |", schema.FormatDurationHuman(a.TestLengthSec)),
		fmt.Sprintf("| **Unadmitted Workload Submission Count** | **%s** workloads (plus **%s** pre-admitted at $t_0$) |", formatCommaInt(int64(len(a.UnadmittedWFs))), formatCommaInt(int64(len(a.AdmittedAtStartWFs)))),
	)

	if len(a.DeploymentUpdateEvents) > 0 {
		updTypeCounts := make(map[string]int)
		for _, du := range a.DeploymentUpdateEvents {
			for _, ut := range du.UpdateTypes {
				updTypeCounts[ut]++
			}
		}
		utKeys := make([]string, 0, len(updTypeCounts))
		for k := range updTypeCounts {
			utKeys = append(utKeys, k)
		}
		sort.Strings(utKeys)
		utParts := make([]string, len(utKeys))
		for i, k := range utKeys {
			utParts[i] = fmt.Sprintf("%d `%s`", updTypeCounts[k], k)
		}
		md = append(md, fmt.Sprintf(
			"| **Deployment Lifecycle Updates** | **%s** `Update` event(s) (%s) |",
			formatCommaInt(int64(len(a.DeploymentUpdateEvents))),
			strings.Join(utParts, ", "),
		))
	}
	if a.TestLengthSec > 0 {
		md = append(md, fmt.Sprintf(
			"| **Mean Arrival Rate ($\\lambda$)** | **%.2f workloads/min** (**%.1f workloads/hour**) |",
			arrivalRatePerMin, arrivalRatePerHr,
		))
	}
	if len(interArrivals) > 0 {
		md = append(md, fmt.Sprintf(
			"| **Inter-Arrival Time ($\\Delta t_i$) Distribution** | `min=%.2fs`, `P50=%.2fs`, `AVG=%.2fs`, `P90=%.2fs`, `P99=%.2fs`, `max=%.2fs` |",
			iaStats.Min, iaStats.P50, iaStats.Avg, iaStats.P90, iaStats.P99, iaStats.Max,
		))
	}
	md = append(md, "")

	if len(a.UnadmittedWFs) > 0 {
		relArrivals := make([]float64, len(a.UnadmittedWFs))
		for i, w := range a.UnadmittedWFs {
			relArrivals[i] = math.Max(0.0, w.ArrivalEpoch-tFirstVal)
		}
		md = append(md, "```text", RenderTimelineArrivalHistogram(relArrivals, a.TestLengthSec, 12, 32), "```", "")
	}
	return md
}
