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
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"

	schedulingv1 "k8s.io/api/scheduling/v1"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func fairSharingWeightText(fs *kueuev1beta2.FairSharing, rawWeight string) string {
	if rawWeight != "" {
		return rawWeight
	}
	if fs != nil && fs.Weight != nil {
		return fs.Weight.String()
	}
	return ""
}

var markdownTableCellReplacer = strings.NewReplacer("\r\n", " ", "\r", " ", "\n", " ", "|", `\|`)

func escapeMarkdownTableCell(s string) string {
	return markdownTableCellReplacer.Replace(s)
}

func renderKueueSetupSection(a *ScenarioAnalysis, cqRGCache map[string]RGTotals, testrunnerLabel string) []string {
	if testrunnerLabel == "" {
		testrunnerLabel = DefaultTestrunnerLabel
	}
	md := []string{
		"---",
		"",
		"## 5. Kueue Setup: ResourceFlavors, Cohorts, ClusterQueues, Namespaces & LocalQueues",
		"",
	}
	if a.KueueConfiguration != nil {
		md = append(md,
			"### 5.0 Kueue Controller `Configuration` (`infra.json`)",
			"",
			fmt.Sprintf(
				"When replaying this scenario, `%s` applies the following declarative Kueue `Configuration` statement into `ConfigMap/kueue-manager-config` when deploying the `kueue-optimizer` chamber:",
				testrunnerLabel,
			),
			"",
			"```yaml",
			schema.ToCleanYAML(a.KueueConfiguration.Object),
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
		for _, rfName := range slices.Sorted(maps.Keys(a.FlavorsByName)) {
			rfObj := a.FlavorsByName[rfName]
			topoRaw := ""
			var nLbls map[string]string
			taintCnt, tolCnt := 0, 0
			if rfObj != nil {
				if rfObj.Spec.TopologyName != nil {
					topoRaw = strings.TrimSpace(string(*rfObj.Spec.TopologyName))
				}
				nLbls = rfObj.Spec.NodeLabels
				taintCnt = len(rfObj.Spec.NodeTaints)
				tolCnt = len(rfObj.Spec.Tolerations)
			}
			topoRef := "*(none)*"
			if topoRaw != "" {
				topoRef = fmt.Sprintf("`%s`", topoRaw)
			}
			nLblStr := "*(matches all nodes)*"
			if len(nLbls) > 0 {
				nLblStr = formatCodeKVMap(nLbls)
			}
			var ttParts []string
			if taintCnt > 0 {
				ttParts = append(ttParts, fmt.Sprintf("%d taint(s)", taintCnt))
			}
			if tolCnt > 0 {
				ttParts = append(ttParts, fmt.Sprintf("%d toleration(s)", tolCnt))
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
		wpcs := slices.Collect(maps.Values(a.WPCByName))
		slices.SortFunc(wpcs, func(a, b *kueuev1beta2.WorkloadPriorityClass) int {
			var va, vb int32
			var na, nb string
			if a != nil {
				va, na = a.Value, a.Name
			}
			if b != nil {
				vb, nb = b.Value, b.Name
			}
			return cmp.Or(cmp.Compare(vb, va), cmp.Compare(na, nb))
		})
		for _, wObj := range wpcs {
			var wName, wAPIVer, wDesc string
			var wVal int32
			if wObj != nil {
				wName, wVal, wAPIVer, wDesc = wObj.Name, wObj.Value, wObj.APIVersion, wObj.Description
			}
			md = append(md, fmt.Sprintf(
				"| `%s` | **`%s`** | `%s` | %s |",
				stringOr(wName, "?"),
				strconv.FormatInt(int64(wVal), 10),
				wAPIVer,
				escapeMarkdownTableCell(stringOr(wDesc, "—")),
			))
		}
		md = append(md, "")
	} else if len(a.K8sPCByName) == 0 {
		md = append(md, "*(No explicit `WorkloadPriorityClass` objects defined in `infra.json`; all workloads run at default priority unless annotated.)*", "")
	}
	if len(a.K8sPCByName) > 0 {
		md = append(md, "#### Kubernetes Priority Classes (`PriorityClass`)", "")
		md = append(md,
			"| Priority Class Name | Priority `value` | API Version | Description |",
			"| :--- | ---: | :--- | :--- |",
		)
		k8sPCs := slices.Collect(maps.Values(a.K8sPCByName))
		slices.SortFunc(k8sPCs, func(a, b *schedulingv1.PriorityClass) int {
			var va, vb int32
			var na, nb string
			if a != nil {
				va, na = a.Value, a.Name
			}
			if b != nil {
				vb, nb = b.Value, b.Name
			}
			return cmp.Or(cmp.Compare(vb, va), cmp.Compare(na, nb))
		})
		for _, pcObj := range k8sPCs {
			var pName, pAPIVer, pDesc string
			var pVal int32
			var pGD bool
			if pcObj != nil {
				pName, pVal, pAPIVer, pDesc, pGD = pcObj.Name, pcObj.Value, pcObj.APIVersion, pcObj.Description, pcObj.GlobalDefault
			}
			if pGD {
				if pDesc == "" {
					pDesc = "`globalDefault: true`"
				} else {
					pDesc += " (`globalDefault: true`)"
				}
			}
			md = append(md, fmt.Sprintf(
				"| `%s` | **`%s`** | `%s` | %s |",
				stringOr(pName, "?"),
				strconv.FormatInt(int64(pVal), 10),
				pAPIVer,
				escapeMarkdownTableCell(stringOr(pDesc, "—")),
			))
		}
		md = append(md, "")
	}

	md = append(md, "### 5.3 Cohorts & ClusterQueues — Quotas, Preemption & Fair Sharing", "")

	cohortRGCache := make(map[string]RGTotals, len(a.CohortsByName))
	for chName, chObj := range a.CohortsByName {
		if chObj != nil {
			cohortRGCache[chName] = extractRGTotalsWithRaw(chObj.Spec.ResourceGroups, a.rawCohorts[chName].resourceGroups)
		} else {
			cohortRGCache[chName] = ExtractRGTotals(nil)
		}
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
	slices.Sort(otherQuotaRes)
	quotaResOrdered = append(quotaResOrdered, otherQuotaRes...)

	allCohortSet := make(map[string]bool, len(a.CohortsByName))
	for chName := range a.CohortsByName {
		allCohortSet[chName] = true
	}
	for _, cqObj := range a.CQsByName {
		if cqObj == nil {
			continue
		}
		if cRef := strings.TrimSpace(string(cqObj.Spec.CohortName)); cRef != "" {
			allCohortSet[cRef] = true
		}
	}
	allCohortNames := slices.Sorted(maps.Keys(allCohortSet))
	cqNamesSorted := slices.Sorted(maps.Keys(a.CQsByName))

	if len(allCohortNames) > 0 {
		md = append(md,
			"#### Cohort Configuration",
			"",
			"| Cohort Name | Explicit CRD in `infra.json` | Parent Cohort | Fair-Sharing Weight | Member ClusterQueues | Direct Cohort Remainder Quota |",
			"| :--- | :---: | :--- | :---: | :---: | :--- |",
		)
		for _, chName := range allCohortNames {
			chObj, hasExplicit := a.CohortsByName[chName]
			hasCRD := "Implicit (via CQ `spec.cohort`)"
			if hasExplicit {
				hasCRD = "Yes"
			}
			var parentRaw string
			var chFS *kueuev1beta2.FairSharing
			if chObj != nil {
				parentRaw = strings.TrimSpace(string(chObj.Spec.ParentName))
				chFS = chObj.Spec.FairSharing
			}
			parentC := "*(root)*"
			if parentRaw != "" {
				parentC = fmt.Sprintf("`%s`", parentRaw)
			}
			fsW := stringOr(fairSharingWeightText(chFS, a.rawCohorts[chName].rawWeight), "1 (default)")
			var memberCQs []string
			for _, cqN := range cqNamesSorted {
				cqObj := a.CQsByName[cqN]
				if cqObj != nil && strings.TrimSpace(string(cqObj.Spec.CohortName)) == chName {
					memberCQs = append(memberCQs, cqN)
				}
			}
			memberStr := joinCodeList(memberCQs, "none")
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
		hasQuotaCols := len(quotaResOrdered) > 0
		if hasQuotaCols {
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
		} else {
			md = append(md,
				"| ClusterQueue | Cohort | Queueing Strategy | FS Weight | Flavors | Borrowing / Lending Limits | Preemption Policy (`withinCQ` / `reclaim` / `borrow`) |",
				"| :--- | :--- | :--- | :---: | :--- | :--- | :--- |",
			)
		}

		totalNomAcrossAll := make(map[string]float64)
		for _, chName := range slices.Sorted(maps.Keys(cohortRGCache)) {
			rg := cohortRGCache[chName]
			for _, rk := range slices.Sorted(maps.Keys(rg.NomTotals)) {
				totalNomAcrossAll[rk] += rg.NomTotals[rk]
			}
		}

		for _, cqName := range cqNamesSorted {
			cqObj := a.CQsByName[cqName]
			var cqSpec kueuev1beta2.ClusterQueueSpec
			if cqObj != nil {
				cqSpec = cqObj.Spec
			}
			cRaw := strings.TrimSpace(string(cqSpec.CohortName))
			cRef := "*(standalone)*"
			if cRaw != "" {
				cRef = fmt.Sprintf("`%s`", cRaw)
			}
			qStrat := stringOr(string(cqSpec.QueueingStrategy), "BestEffortFIFO")
			fsW := stringOr(fairSharingWeightText(cqSpec.FairSharing, a.rawCQs[cqName].rawWeight), "1")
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
				blParts = append(blParts, "borrow: "+formatCodeKVMap(rg.BorrowLimits))
			}
			if len(rg.LendLimits) > 0 {
				blParts = append(blParts, "lend: "+formatCodeKVMap(rg.LendLimits))
			}
			blStr := "unbounded (default)"
			if len(blParts) > 0 {
				blStr = strings.Join(blParts, "; ")
			}

			wCQ, rec, bwc := "Never", "Never", "Never"
			hasBWC := false
			if pre := cqSpec.Preemption; pre != nil {
				wCQ = stringOr(string(pre.WithinClusterQueue), "Never")
				rec = stringOr(string(pre.ReclaimWithinCohort), "Never")
				if pre.BorrowWithinCohort != nil {
					hasBWC = true
					bwc = stringOr(string(pre.BorrowWithinCohort.Policy), "Never")
				}
			}
			if !hasBWC && a.rawCQs[cqName].legacyBWC != "" {
				bwc = a.rawCQs[cqName].legacyBWC
			}
			preStr := fmt.Sprintf("`%s` / `%s` / `%s`", wCQ, rec, bwc)
			flvStr := joinCodeList(rg.FlavorsUsed, "—")

			if hasQuotaCols {
				md = append(md, fmt.Sprintf(
					"| `%s` | %s | `%s` | `%s` | %s | %s | %s | %s |",
					cqName, cRef, qStrat, fsW, flvStr, strings.Join(nomCells, " | "), blStr, preStr,
				))
			} else {
				md = append(md, fmt.Sprintf(
					"| `%s` | %s | `%s` | `%s` | %s | %s | %s |",
					cqName, cRef, qStrat, fsW, flvStr, blStr, preStr,
				))
			}
		}

		if hasQuotaCols {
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
			md = append(md, "")
		}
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
	allNSNames := slices.Sorted(maps.Keys(nsSet))
	nsListStr := joinCodeList(allNSNames, "*(default)*")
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
		for _, k := range slices.SortedFunc(maps.Keys(a.LQsByKey), cmpNamespaceNameKey) {
			targetCQ := ""
			if lqObj := a.LQsByKey[k]; lqObj != nil {
				targetCQ = string(lqObj.Spec.ClusterQueue)
			}
			cqObj, cqExists := a.CQsByName[targetCQ]
			targetCohort := "*(missing CQ)*"
			cqExistsStr := "**NO**"
			if cqExists {
				cqExistsStr = "Yes"
				tcRaw := ""
				if cqObj != nil {
					tcRaw = strings.TrimSpace(string(cqObj.Spec.CohortName))
				}
				if tcRaw != "" {
					targetCohort = fmt.Sprintf("`%s`", tcRaw)
				} else {
					targetCohort = "*(standalone)*"
				}
			}
			md = append(md, fmt.Sprintf(
				"| `%s` | `%s` | `%s` | %s | %s | **%s** |",
				k.Namespace, k.Name, targetCQ, cqExistsStr, targetCohort, schema.FormatCommaInt(int64(wfCountByLQ[k])),
			))
		}
		var undeclared []schema.NamespaceNameKey
		for k, cnt := range wfCountByLQ {
			if _, exists := a.LQsByKey[k]; !exists && cnt > 0 {
				undeclared = append(undeclared, k)
			}
		}
		slices.SortFunc(undeclared, cmpNamespaceNameKey)
		for _, u := range undeclared {
			md = append(md, fmt.Sprintf(
				"| `%s` | `%s` *(undeclared in `infra.json`)* | *(none)* | **NO** | — | **%s** |",
				u.Namespace, u.Name, schema.FormatCommaInt(int64(wfCountByLQ[u])),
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
	nArrivals := len(a.UnadmittedWFs)
	hasArrivalRate := nArrivals > 1 && a.TestLengthSec >= 1.0
	arrivalRatePerMin := 0.0
	arrivalRatePerHr := 0.0
	if hasArrivalRate {
		arrivalRatePerMin = float64(nArrivals-1) / a.TestLengthSec * 60.0
		arrivalRatePerHr = float64(nArrivals-1) / a.TestLengthSec * 3600.0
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
		fmt.Sprintf("| **Unadmitted Workload Submission Count** | **%s** workloads (plus **%s** pre-admitted at $t_0$) |", schema.FormatCommaInt(int64(len(a.UnadmittedWFs))), schema.FormatCommaInt(int64(len(a.AdmittedAtStartWFs)))),
	)

	if len(a.DeploymentUpdateEvents) > 0 {
		md = append(md, fmt.Sprintf(
			"| **Deployment Lifecycle Updates** | **%s** `Update` event(s) (%s) |",
			schema.FormatCommaInt(int64(len(a.DeploymentUpdateEvents))),
			formatDeploymentUpdateCounts(a.DeploymentUpdateEvents),
		))
	}
	if hasArrivalRate {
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
