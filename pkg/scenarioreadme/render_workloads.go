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
	"sort"
	"strings"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

type prioKey struct {
	name string
	val  int
}

func offeredColHdr(rk string, short bool) string {
	if rk == "cpu" {
		return "Offered Core-Hours"
	}
	if rk == "memory" {
		if short {
			return "Offered GiB-h"
		}
		return "Offered GiB-Hours"
	}
	if short {
		return fmt.Sprintf("Offered `%s`-h", rk)
	}
	return fmt.Sprintf("Offered `%s`-Hours", rk)
}

func fmtSatCell(val *float64, bold bool) string {
	if val == nil {
		return "n/a"
	}
	if bold {
		return fmt.Sprintf("**%.2f%%**", *val)
	}
	return fmt.Sprintf("%.2f%%", *val)
}

func fmtSubsetDur(subset []*ParsedWorkload) string {
	if len(subset) == 0 {
		return "—"
	}
	var finiteDurs []float64
	for _, w := range subset {
		if !isLongRunningDeployment(w) {
			finiteDurs = append(finiteDurs, w.DurationSec)
		}
	}
	if len(finiteDurs) == 0 {
		return "*(long-running)*"
	}
	dSt := schema.CalcSummaryStats(finiteDurs)
	return fmt.Sprintf("`%.0fs / %.0fs / %.0fs / %.0fs`", dSt.P50, dSt.Avg, dSt.P90, dSt.P99)
}

func renderWorkloadAnalysisSection(a *ScenarioAnalysis, plan5m, plan10m *TargetWindowPlan, testrunnerCmd string) []string {
	md := []string{
		"---",
		"",
		"## 7. Workload Priorities, Cluster Saturation, Per-LocalQueue Dissection & Duration Histograms",
		"",
		"### 7.0 Three-Part Offered Cluster Saturation & Recommended `5m` / `10m` Replay Settings",
		"",
		"For any resource $r \\in \\{\\text{accelerators}, \\text{cpu}, \\text{memory}\\}$ with physical cluster capacity $C_{\\text{cluster}}(r)$ and total offered resource-seconds $W(r) = \\sum_{w} \\left(\\text{size}_w(r) \\times \\text{duration}_w\\right)$, let $T_{100\\%}(r) = W(r) / C_{\\text{cluster}}(r)$ denote the ideal `1.0x` full-cluster service time required at continuous `100%` utilization:",
		"",
		"$$\\text{Sat}_{\\text{window}}(r) = \\frac{W(r)}{T_{\\text{window}} \\times C_{\\text{cluster}}(r)} \\times 100\\% = \\frac{T_{100\\%}(r)}{T_{\\text{window}}} \\times 100\\%, \\qquad N_{100\\%}(T_{\\text{target}}) = \\frac{T_{100\\%}(r^*)}{T_{\\text{target}}}$$",
		"",
		"#### Parts 1 & 2 — Offered Saturation: Active Arrival Window ($T_{\\text{test}}$) vs. Default `6h` (`21,600s`) Duration",
		"",
		fmt.Sprintf(
			"| Resource ($r$) | Physical Cluster Capacity $C_{\\text{cluster}}(r)$ | Total Offered Work ($1.0\\text{x}$) | Ideal `100%%`-Util Service Time $T_{100\\%%}(r)$ | (1) Saturation over Arrival Window ($T_{\\text{test}} = %s$) | (2) Saturation over Default `6h` ($21{,}600\\text{s}$) |",
			schema.FormatDurationShort(a.TestLengthSec),
		),
		"| :--- | ---: | ---: | ---: | ---: | ---: |",
	}

	var satSummaryResKeys []string
	seenSatRes := make(map[string]bool)
	addSatRes := func(rk string) {
		if rk == "" || seenSatRes[rk] {
			return
		}
		if _, ok := a.ClusterCap[rk]; ok {
			seenSatRes[rk] = true
			satSummaryResKeys = append(satSummaryResKeys, rk)
		}
	}
	addSatRes(a.PrimaryAccelResource)
	for _, ar := range a.AccelResources {
		addSatRes(ar)
	}
	addSatRes("cpu")
	addSatRes("memory")

	for _, rk := range satSummaryResKeys {
		cVal := a.ClusterCap[rk]
		wSec := a.OfferedResourceSeconds(a.UnadmittedWFs, rk)
		wHrs := wSec / 3600.0
		t100RK := a.IdealFullCapacitySec(a.UnadmittedWFs, rk)
		sArr := a.SaturationOverWindowPct(a.UnadmittedWFs, rk, a.TestLengthSec)
		s6h := a.SaturationOverWindowPct(a.UnadmittedWFs, rk, DefaultSixHourSec)
		isDom := rk == a.PrimarySatResource
		rkDisp := fmt.Sprintf("`%s`", rk)
		if isDom {
			rkDisp = fmt.Sprintf("**`%s`** *(bottleneck)*", rk)
		}
		unitHr := fmt.Sprintf("`%s`-h", rk)
		if rk == "cpu" {
			unitHr = "core-h"
		} else if rk == "memory" {
			unitHr = "GiB-h"
		}
		sArrStr := "n/a ($T_{\\text{test}}=0$)"
		if sArr != nil {
			if isDom {
				sArrStr = fmt.Sprintf("**%.2f%%**", *sArr)
			} else {
				sArrStr = fmt.Sprintf("%.2f%%", *sArr)
			}
		}
		s6hStr := "n/a"
		if s6h != nil {
			if isDom {
				s6hStr = fmt.Sprintf("**%.2f%%**", *s6h)
			} else {
				s6hStr = fmt.Sprintf("%.2f%%", *s6h)
			}
		}
		t100Str := "n/a"
		if t100RK != nil {
			t100Str = schema.FormatDurationHuman(*t100RK)
		}
		md = append(md, fmt.Sprintf(
			"| %s | %s | `%s` %s | `%s` | %s | %s |",
			rkDisp, FmtQuantity(cVal, rk), formatCommaFloat(wHrs, 2), unitHr, t100Str, sArrStr, s6hStr,
		))
	}
	md = append(md,
		"",
		"#### Part 3 — Recommended `kueue-optimizer testrunner` Settings for `100%` Saturation in `5m` (`300s`) & `10m` (`600s`)",
		"",
	)

	if plan5m != nil && plan10m != nil {
		md = append(md,
			"| Target Wall-Clock Window ($T_{\\text{target}}$) | Bottleneck Resource ($r^*$) | Recommended `--speedup` ($N_{100\\%}$) | Recommended `--duration` | Compressed Arrival Span ($T_{\\text{test}} / N_{100\\%}$) | Execution & Drain Behavior |",
			"| :--- | :---: | :---: | :---: | :---: | :--- |",
		)
		for _, plan := range []*TargetWindowPlan{plan5m, plan10m} {
			md = append(md, fmt.Sprintf(
				"| **`%s` (`%ds`)** | `%s` | **`--speedup %s`** | **`--duration %s`** | `%.1fs` | %s |",
				plan.TargetLabel, int(plan.TargetSec), a.PrimarySatResource,
				plan.SpeedupStr, plan.RecDurationFlag, plan.CompArrivalSec, plan.Note,
			))
		}
		quotedRel := shlexQuote(a.RelDir)
		md = append(md,
			"",
			"```bash",
			fmt.Sprintf("# Run at 100%% offered %s saturation in a 5-minute (300s) wall-clock window:", a.PrimarySatResource),
			fmt.Sprintf("%s %s --speedup %s --duration %s", testrunnerCmd, quotedRel, plan5m.SpeedupStr, plan5m.RecDurationFlag),
			"",
			fmt.Sprintf("# Run at 100%% offered %s saturation in a 10-minute (600s) wall-clock window:", a.PrimarySatResource),
			fmt.Sprintf("%s %s --speedup %s --duration %s", testrunnerCmd, quotedRel, plan10m.SpeedupStr, plan10m.RecDurationFlag),
			"```",
			"",
		)
	}

	md = append(md, "### 7.1 Workload Breakdown & Cluster Saturation by Priority Class", "")

	wfsByPrio := make(map[prioKey][]*ParsedWorkload)
	for _, w := range a.UnadmittedWFs {
		effVal := w.PriorityValue
		if v, ok := a.PriorityValueByName[w.PriorityClass]; ok {
			effVal = v
		}
		pk := prioKey{name: w.PriorityClass, val: effVal}
		wfsByPrio[pk] = append(wfsByPrio[pk], w)
	}
	orderedPriorities := make([]prioKey, 0, len(wfsByPrio))
	for pk := range wfsByPrio {
		orderedPriorities = append(orderedPriorities, pk)
	}
	sort.Slice(orderedPriorities, func(i, j int) bool {
		if orderedPriorities[i].val != orderedPriorities[j].val {
			return orderedPriorities[i].val > orderedPriorities[j].val
		}
		return orderedPriorities[i].name < orderedPriorities[j].name
	})

	var orderedPriorityNames []string
	seenPrioNames := make(map[string]bool)
	for _, pk := range orderedPriorities {
		if !seenPrioNames[pk.name] {
			seenPrioNames[pk.name] = true
			orderedPriorityNames = append(orderedPriorityNames, pk.name)
		}
	}

	hasAccel := a.PrimaryAccelResource != "" && a.TotalWFAccel > 0
	primSat := a.PrimarySatResource

	if hasAccel {
		md = append(md,
			fmt.Sprintf("| Priority Class | Priority Value | Workloads | Share | Total Pods | Gang Size (`min / P50 / P90 / max`) | Duration (`P50 / AVG / P90 / P99`) | %s | `%s` Saturation | `cpu` Saturation | `memory` Saturation |", offeredColHdr(primSat, false), a.PrimaryAccelResource),
			"| :--- | ---: | ---: | ---: | ---: | :---: | :---: | ---: | ---: | ---: | ---: |",
		)
	} else {
		md = append(md,
			fmt.Sprintf("| Priority Class | Priority Value | Workloads | Share | Total Pods | Gang Size (`min / P50 / P90 / max`) | Duration (`P50 / AVG / P90 / P99`) | %s | `cpu` Saturation | `memory` Saturation |", offeredColHdr(primSat, false)),
			"| :--- | ---: | ---: | ---: | ---: | :---: | :---: | ---: | ---: | ---: |",
		)
	}

	formatPrioRow := func(labelStr, prioValStr string, subset []*ParsedWorkload, boldTotal bool) string {
		wCnt := len(subset)
		wShare := 0.0
		if len(a.UnadmittedWFs) > 0 {
			wShare = 100.0 * float64(wCnt) / float64(len(a.UnadmittedWFs))
		}
		podVals := make([]float64, len(subset))
		for i, w := range subset {
			podVals[i] = float64(w.TotalPods)
		}
		pSt := schema.CalcSummaryStats(podVals)
		gangStr := fmt.Sprintf("`%d / %d / %d / %d`", int(pSt.Min), int(pSt.P50), int(pSt.P90), int(pSt.Max))
		durStr := fmtSubsetDur(subset)
		primHrs := a.OfferedResourceSeconds(subset, primSat) / 3600.0
		cSatS := fmtSatCell(a.SaturationPct(subset, "cpu"), primSat == "cpu" || boldTotal)
		mSatS := fmtSatCell(a.SaturationPct(subset, "memory"), primSat == "memory" || boldTotal)
		cntStr := formatCommaInt(int64(wCnt))
		if boldTotal {
			cntStr = "**" + cntStr + "**"
		}
		if hasAccel {
			aSatS := fmtSatCell(a.SaturationPct(subset, a.PrimaryAccelResource), primSat == a.PrimaryAccelResource || boldTotal)
			return fmt.Sprintf(
				"| %s | %s | %s | %.1f%% | %s | %s | %s | %s | %s | %s | %s |",
				labelStr, prioValStr, cntStr, wShare, formatCommaInt(int64(pSt.Sum)), gangStr, durStr,
				formatCommaFloat(primHrs, 1), aSatS, cSatS, mSatS,
			)
		}
		return fmt.Sprintf(
			"| %s | %s | %s | %.1f%% | %s | %s | %s | %s | %s | %s |",
			labelStr, prioValStr, cntStr, wShare, formatCommaInt(int64(pSt.Sum)), gangStr, durStr,
			formatCommaFloat(primHrs, 1), cSatS, mSatS,
		)
	}

	for _, pk := range orderedPriorities {
		md = append(md, formatPrioRow(fmt.Sprintf("`%s`", pk.name), fmt.Sprintf("`%d`", pk.val), wfsByPrio[pk], false))
	}
	if len(a.UnadmittedWFs) > 0 {
		md = append(md, formatPrioRow("**ALL (Total)**", "—", a.UnadmittedWFs, true))
	}
	md = append(md, "", "### 7.2 Workload Dissection per `LocalQueue` (and Target `ClusterQueue`)", "")

	wfsByLQ := make(map[schema.NamespaceNameKey][]*ParsedWorkload)
	for _, w := range a.UnadmittedWFs {
		k := schema.NamespaceNameKey{Namespace: w.Namespace, Name: w.LocalQueue}
		wfsByLQ[k] = append(wfsByLQ[k], w)
	}

	lqKeySet := make(map[schema.NamespaceNameKey]bool)
	for k := range a.LQsByKey {
		lqKeySet[k] = true
	}
	for k := range wfsByLQ {
		lqKeySet[k] = true
	}
	orderedLQKeys := make([]schema.NamespaceNameKey, 0, len(lqKeySet))
	for k := range lqKeySet {
		orderedLQKeys = append(orderedLQKeys, k)
	}
	sort.Slice(orderedLQKeys, func(i, j int) bool {
		ci, cj := len(wfsByLQ[orderedLQKeys[i]]), len(wfsByLQ[orderedLQKeys[j]])
		if ci != cj {
			return ci > cj
		}
		if orderedLQKeys[i].Namespace != orderedLQKeys[j].Namespace {
			return orderedLQKeys[i].Namespace < orderedLQKeys[j].Namespace
		}
		return orderedLQKeys[i].Name < orderedLQKeys[j].Name
	})

	lqCQSatHdr := "Target CQ Nominal Quota Saturation"
	if primSat == "cpu" || primSat == "memory" {
		lqCQSatHdr = fmt.Sprintf("Target CQ Nominal `%s` Saturation", primSat)
	}
	md = append(md,
		fmt.Sprintf("| LocalQueue (`ns/name`) | Target `ClusterQueue` | Workloads | Share | Total Pods | Duration (`P50 / AVG / P90 / P99`) | %s | Cluster `%s` Saturation | %s | Priority Breakdown (Count) |", offeredColHdr(primSat, true), primSat, lqCQSatHdr),
		"| :--- | :--- | ---: | ---: | ---: | :---: | ---: | ---: | ---: | :--- |",
	)

	cqNomCache := make(map[string]map[string]float64, len(a.CQsByName))
	for cqN, cqO := range a.CQsByName {
		cqNomCache[cqN] = ExtractRGTotals(asMap(cqO["spec"])).NomTotals
	}

	for _, lqK := range orderedLQKeys {
		subset := wfsByLQ[lqK]
		lqObj := a.LQsByKey[lqK]
		targetCQRaw := strings.TrimSpace(pyStrOrEmpty(asMap(lqObj["spec"])["clusterQueue"]))
		targetCQDisp := "*(undeclared)*"
		if targetCQRaw != "" {
			targetCQDisp = fmt.Sprintf("`%s`", targetCQRaw)
		}
		cqNom := cqNomCache[targetCQRaw]

		wCnt := len(subset)
		wShare := 0.0
		if len(a.UnadmittedWFs) > 0 {
			wShare = 100.0 * float64(wCnt) / float64(len(a.UnadmittedWFs))
		}
		podVals := make([]float64, len(subset))
		prioC := make(map[string]int)
		for i, w := range subset {
			podVals[i] = float64(w.TotalPods)
			prioC[w.PriorityClass]++
		}
		pSt := schema.CalcSummaryStats(podVals)
		durStr := fmtSubsetDur(subset)
		var pbParts []string
		for _, p := range orderedPriorityNames {
			if c := prioC[p]; c > 0 {
				pbParts = append(pbParts, fmt.Sprintf("`%s`:%d", p, c))
			}
		}
		prioBrk := "none"
		if len(pbParts) > 0 {
			prioBrk = strings.Join(pbParts, ", ")
		}

		offeredSec := a.OfferedResourceSeconds(subset, primSat)
		clSat := a.SaturationPct(subset, primSat)
		cqQVal := cqNom[primSat]
		var cqSat *float64
		if a.TestLengthSec > 0 && cqQVal > 0 {
			v := 100.0 * offeredSec / (a.TestLengthSec * cqQVal)
			cqSat = &v
		}
		md = append(md, fmt.Sprintf(
			"| `%s/%s` | %s | **%s** | %.1f%% | %s | %s | %s | %s | %s | %s |",
			lqK.Namespace, lqK.Name, targetCQDisp, formatCommaInt(int64(wCnt)), wShare,
			formatCommaInt(int64(pSt.Sum)), durStr, formatCommaFloat(offeredSec/3600.0, 1),
			fmtSatCell(clSat, true), fmtSatCell(cqSat, true), prioBrk,
		))
	}
	md = append(md, "")

	if len(orderedLQKeys) > 0 && len(a.UnadmittedWFs) > 0 {
		md = append(md, "#### Detailed Per-`LocalQueue` × Priority Dissection", "")
		var detCol1, detCol2 string
		if hasAccel {
			if primSat == a.PrimaryAccelResource {
				detCol1, detCol2 = a.PrimaryAccelResource, "cpu"
			} else {
				detCol1, detCol2 = primSat, a.PrimaryAccelResource
			}
		} else if primSat == "memory" {
			detCol1, detCol2 = "memory", "cpu"
		} else {
			detCol1, detCol2 = "cpu", "memory"
		}

		for _, lqK := range orderedLQKeys {
			subset := wfsByLQ[lqK]
			if len(subset) == 0 {
				continue
			}
			lqObj := a.LQsByKey[lqK]
			targetCQRaw := strings.TrimSpace(pyStrOrEmpty(asMap(lqObj["spec"])["clusterQueue"]))
			targetCQHTML := "<i>(undeclared)</i>"
			if targetCQRaw != "" {
				targetCQHTML = fmt.Sprintf("<code>%s</code>", targetCQRaw)
			}
			md = append(md,
				"<details>",
				fmt.Sprintf("<summary><b>LocalQueue <code>%s/%s</code> → ClusterQueue %s</b> (%s workloads)</summary>", lqK.Namespace, lqK.Name, targetCQHTML, formatCommaInt(int64(len(subset)))),
				"",
				fmt.Sprintf("| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `%s` Saturation | Cluster `%s` Saturation |", detCol1, detCol2),
				"| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |",
			)
			for _, pk := range orderedPriorities {
				var pSub []*ParsedWorkload
				sumPods := 0
				for _, w := range subset {
					effVal := w.PriorityValue
					if v, ok := a.PriorityValueByName[w.PriorityClass]; ok {
						effVal = v
					}
					if w.PriorityClass == pk.name && effVal == pk.val {
						pSub = append(pSub, w)
						sumPods += w.TotalPods
					}
				}
				if len(pSub) == 0 {
					continue
				}
				md = append(md, fmt.Sprintf(
					"| `%s` | `%d` | **%s** | %.1f%% | %s | %s | %s | %s |",
					pk.name, pk.val, formatCommaInt(int64(len(pSub))),
					100.0*float64(len(pSub))/float64(len(subset)),
					formatCommaInt(int64(sumPods)), fmtSubsetDur(pSub),
					fmtSatCell(a.SaturationPct(pSub, detCol1), false),
					fmtSatCell(a.SaturationPct(pSub, detCol2), false),
				))
			}
			md = append(md, "", "</details>", "")
		}
	}

	var allFiniteDurs []float64
	for _, w := range a.UnadmittedWFs {
		if !isLongRunningDeployment(w) {
			allFiniteDurs = append(allFiniteDurs, w.DurationSec)
		}
	}
	md = append(md,
		"### 7.3 Workload Execution Duration Histograms (Aggregated & Per Priority)",
		"",
		"#### Aggregated Duration Histogram (All Unadmitted Workloads)",
		"",
		"```text",
		RenderDurationHistogram("ALL PRIORITIES (Aggregated)", allFiniteDurs, nil, 32),
		"```",
		"",
	)

	if len(orderedPriorities) > 0 {
		md = append(md, "#### Per-Priority Duration Histograms", "", "```text")
		histBlocks := make([]string, 0, len(orderedPriorities))
		for _, pk := range orderedPriorities {
			var pDurs []float64
			for _, w := range wfsByPrio[pk] {
				if !isLongRunningDeployment(w) {
					pDurs = append(pDurs, w.DurationSec)
				}
			}
			histBlocks = append(histBlocks, RenderDurationHistogram(
				fmt.Sprintf("Priority: %s (value=%d)", pk.name, pk.val),
				pDurs, nil, 32,
			))
		}
		md = append(md, strings.Join(histBlocks, "\n\n"), "```", "")
	}
	return md
}
