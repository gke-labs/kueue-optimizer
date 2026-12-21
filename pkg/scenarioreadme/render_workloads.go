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
	"html"
	"maps"
	"slices"
	"strings"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

type prioKey struct {
	name string
	val  int
	kind string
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

func renderWorkloadAnalysisSection(a *ScenarioAnalysis, cqRGCache map[string]RGTotals, plan5m, plan10m *TargetWindowPlan, testrunnerCmd, testrunnerLabel string) []string {
	if testrunnerLabel == "" {
		testrunnerLabel = DefaultTestrunnerLabel
	}
	md := []string{
		"---",
		"",
		"## 7. Workload Priorities, Cluster Saturation, Per-LocalQueue Dissection & Duration Histograms",
		"",
		"### 7.0 Three-Part Offered Cluster Saturation & `5m` / `10m` Replay Settings",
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
			sArrStr = fmtSatCell(sArr, isDom)
		}
		s6hStr := fmtSatCell(s6h, isDom)
		t100Str := "n/a"
		if t100RK != nil {
			t100Str = schema.FormatDurationHuman(*t100RK)
		}
		md = append(md, fmt.Sprintf(
			"| %s | %s | `%s` %s | `%s` | %s | %s |",
			rkDisp, FmtQuantity(cVal, rk), schema.FormatCommaFloat(wHrs, 2), unitHr, t100Str, sArrStr, s6hStr,
		))
	}
	md = append(md,
		"",
		fmt.Sprintf("#### Part 3 — `%s` Settings for `100%%` Offered Saturation in `5m` (`300s`) & `10m` (`600s`)", testrunnerLabel),
		"",
	)

	var targetPlans []*TargetWindowPlan
	if plan5m != nil {
		targetPlans = append(targetPlans, plan5m)
	}
	if plan10m != nil {
		targetPlans = append(targetPlans, plan10m)
	}

	if len(targetPlans) > 0 {
		md = append(md,
			"| Target Wall-Clock Window ($T_{\\text{target}}$) | Bottleneck Resource ($r^*$) | `--speedup` ($N_{100\\%}$) | `--duration` | Compressed Arrival Span ($T_{\\text{test}} / N_{100\\%}$) | Execution & Drain Behavior |",
			"| :--- | :---: | :---: | :---: | :---: | :--- |",
		)
		for _, plan := range targetPlans {
			md = append(md, fmt.Sprintf(
				"| **`%s` (`%ds`)** | `%s` | **`--speedup %s`** | **`--duration %s`** | `%.1fs` | %s%s |",
				plan.TargetLabel, int(plan.TargetSec), a.PrimarySatResource,
				plan.SpeedupStr, plan.RecDurationFlag, plan.CompArrivalSec, plan.Note, planFidelityNote(plan),
			))
		}
		quotedRel := schema.ShlexQuote(a.RelDir)
		md = append(md, "", "```bash")
		for i, plan := range targetPlans {
			if i > 0 {
				md = append(md, "")
			}
			md = append(md,
				fmt.Sprintf("# Run at 100%% offered %s saturation in a %s (%ds) wall-clock window:", a.PrimarySatResource, plan.TargetLabel, int(plan.TargetSec)),
				fmt.Sprintf("%s %s --speedup %s --duration %s", testrunnerCmd, quotedRel, plan.SpeedupStr, plan.RecDurationFlag),
			)
		}
		md = append(md, "```", "")
		md = append(md, renderFidelityLimitsPart(a, targetPlans...)...)
	} else if t100 := a.IdealFullCapacitySec(a.UnadmittedWFs, a.PrimarySatResource); t100 != nil && *t100 > 0 {
		md = append(md, fmt.Sprintf(
			"*(Ideal `1.0x` full-cluster service time $T_{100\\%%} = %s$ is shorter than `5m` (`300s`); compressed `--speedup` targets are omitted to avoid slow-motion `< 1.0x` replays. Run at native speed with `--speedup 1`.)*",
			schema.FormatDurationHuman(*t100),
		), "")
	} else {
		md = append(md, "*(Not applicable — no finite offered workload duration on non-zero cluster capacity.)*", "")
	}

	md = append(md, "### 7.1 Workload Breakdown & Cluster Saturation by Priority Class", "")

	wfsByPrio := make(map[prioKey][]*ParsedWorkload)
	for _, w := range a.UnadmittedWFs {
		pk := prioKey{name: w.PriorityClass, val: w.PriorityValue, kind: w.PriorityKind}
		wfsByPrio[pk] = append(wfsByPrio[pk], w)
	}
	orderedPriorities := slices.SortedFunc(maps.Keys(wfsByPrio), func(a, b prioKey) int {
		return cmp.Or(cmp.Compare(b.val, a.val), cmp.Compare(a.name, b.name), cmp.Compare(a.kind, b.kind))
	})

	prioNameCounts := make(map[string]int, len(orderedPriorities))
	prioNameKindCounts := make(map[[2]string]int, len(orderedPriorities))
	for _, pk := range orderedPriorities {
		prioNameCounts[pk.name]++
		prioNameKindCounts[[2]string{pk.name, pk.kind}]++
	}
	formatPrioLabel := func(pk prioKey) string {
		if prioNameCounts[pk.name] <= 1 {
			return pk.name
		}
		if pk.kind != "" && prioNameKindCounts[[2]string{pk.name, pk.kind}] <= 1 {
			return fmt.Sprintf("%s (%s)", pk.name, pk.kind)
		}
		if pk.kind != "" {
			return fmt.Sprintf("%s (%s, %d)", pk.name, pk.kind, pk.val)
		}
		return fmt.Sprintf("%s (%d)", pk.name, pk.val)
	}

	hasAccel := a.PrimaryAccelResource != "" && a.TotalWFAccel > 0
	primSat := a.PrimarySatResource

	accelHdr, accelSep := "", ""
	if hasAccel {
		accelHdr = fmt.Sprintf(" `%s` Saturation |", a.PrimaryAccelResource)
		accelSep = " ---: |"
	}
	md = append(md,
		fmt.Sprintf("| Priority Class | Priority Value | Workloads | Share | Total Pods | Gang Size (`min / P50 / P90 / max`) | Duration (`P50 / AVG / P90 / P99`) | %s |%s `cpu` Saturation | `memory` Saturation |", offeredColHdr(primSat, false), accelHdr),
		fmt.Sprintf("| :--- | ---: | ---: | ---: | ---: | :---: | :---: | ---: |%s ---: | ---: |", accelSep),
	)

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
		cntStr := schema.FormatCommaInt(int64(wCnt))
		if boldTotal {
			cntStr = "**" + cntStr + "**"
		}
		accelCell := ""
		if hasAccel {
			accelCell = fmt.Sprintf(" %s |", fmtSatCell(a.SaturationPct(subset, a.PrimaryAccelResource), primSat == a.PrimaryAccelResource || boldTotal))
		}
		return fmt.Sprintf(
			"| %s | %s | %s | %.1f%% | %s | %s | %s | %s |%s %s | %s |",
			labelStr, prioValStr, cntStr, wShare, schema.FormatCommaInt(int64(pSt.Sum)), gangStr, durStr,
			schema.FormatCommaFloat(primHrs, 1), accelCell, cSatS, mSatS,
		)
	}

	for _, pk := range orderedPriorities {
		md = append(md, formatPrioRow(fmt.Sprintf("`%s`", formatPrioLabel(pk)), fmt.Sprintf("`%d`", pk.val), wfsByPrio[pk], false))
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
	orderedLQKeys := slices.SortedFunc(maps.Keys(lqKeySet), func(a, b schema.NamespaceNameKey) int {
		return cmp.Or(cmp.Compare(len(wfsByLQ[b]), len(wfsByLQ[a])), cmpNamespaceNameKey(a, b))
	})

	lqCQSatHdr := "Target CQ Nominal Quota Saturation"
	if primSat == "cpu" || primSat == "memory" {
		lqCQSatHdr = fmt.Sprintf("Target CQ Nominal `%s` Saturation", primSat)
	}
	md = append(md,
		fmt.Sprintf("| LocalQueue (`ns/name`) | Target `ClusterQueue` | Workloads | Share | Total Pods | Duration (`P50 / AVG / P90 / P99`) | %s | Cluster `%s` Saturation | %s | Priority Breakdown (Count) |", offeredColHdr(primSat, true), primSat, lqCQSatHdr),
		"| :--- | :--- | ---: | ---: | ---: | :---: | ---: | ---: | ---: | :--- |",
	)

	for _, lqK := range orderedLQKeys {
		subset := wfsByLQ[lqK]
		targetCQRaw := ""
		if lqObj := a.LQsByKey[lqK]; lqObj != nil {
			targetCQRaw = strings.TrimSpace(string(lqObj.Spec.ClusterQueue))
		}
		targetCQDisp := "*(undeclared)*"
		if targetCQRaw != "" {
			targetCQDisp = fmt.Sprintf("`%s`", targetCQRaw)
		}
		cqNom := cqRGCache[targetCQRaw].NomTotals

		wCnt := len(subset)
		wShare := 0.0
		if len(a.UnadmittedWFs) > 0 {
			wShare = 100.0 * float64(wCnt) / float64(len(a.UnadmittedWFs))
		}
		podVals := make([]float64, len(subset))
		prioC := make(map[prioKey]int)
		for i, w := range subset {
			podVals[i] = float64(w.TotalPods)
			prioC[prioKey{name: w.PriorityClass, val: w.PriorityValue, kind: w.PriorityKind}]++
		}
		pSt := schema.CalcSummaryStats(podVals)
		durStr := fmtSubsetDur(subset)
		var pbParts []string
		for _, pk := range orderedPriorities {
			if c := prioC[pk]; c > 0 {
				pbParts = append(pbParts, fmt.Sprintf("`%s`:%d", formatPrioLabel(pk), c))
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
			lqK.Namespace, lqK.Name, targetCQDisp, schema.FormatCommaInt(int64(wCnt)), wShare,
			schema.FormatCommaInt(int64(pSt.Sum)), durStr, schema.FormatCommaFloat(offeredSec/3600.0, 1),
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
			targetCQRaw := ""
			if lqObj := a.LQsByKey[lqK]; lqObj != nil {
				targetCQRaw = strings.TrimSpace(string(lqObj.Spec.ClusterQueue))
			}
			targetCQHTML := "<i>(undeclared)</i>"
			if targetCQRaw != "" {
				targetCQHTML = fmt.Sprintf("<code>%s</code>", targetCQRaw)
			}
			md = append(md,
				"<details>",
				fmt.Sprintf("<summary><b>LocalQueue <code>%s/%s</code> → ClusterQueue %s</b> (%s workloads)</summary>", html.EscapeString(lqK.Namespace), html.EscapeString(lqK.Name), targetCQHTML, schema.FormatCommaInt(int64(len(subset)))),
				"",
				fmt.Sprintf("| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `%s` Saturation | Cluster `%s` Saturation |", detCol1, detCol2),
				"| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |",
			)
			for _, pk := range orderedPriorities {
				var pSub []*ParsedWorkload
				sumPods := 0
				for _, w := range subset {
					if w.PriorityClass == pk.name && w.PriorityValue == pk.val && w.PriorityKind == pk.kind {
						pSub = append(pSub, w)
						sumPods += w.TotalPods
					}
				}
				if len(pSub) == 0 {
					continue
				}
				md = append(md, fmt.Sprintf(
					"| `%s` | `%d` | **%s** | %.1f%% | %s | %s | %s | %s |",
					formatPrioLabel(pk), pk.val, schema.FormatCommaInt(int64(len(pSub))),
					100.0*float64(len(pSub))/float64(len(subset)),
					schema.FormatCommaInt(int64(sumPods)), fmtSubsetDur(pSub),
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
	if len(orderedPriorities) > 1 {
		md = append(md,
			"### 7.3 Workload Execution Duration Histograms (Aggregated & Per Priority)",
			"",
			"#### Aggregated Duration Histogram (All Unadmitted Workloads)",
			"",
			"```text",
			RenderDurationHistogram("ALL PRIORITIES (Aggregated)", allFiniteDurs, nil, 32),
			"```",
			"",
			"#### Per-Priority Duration Histograms",
			"",
			"```text",
		)
		histBlocks := make([]string, 0, len(orderedPriorities))
		for _, pk := range orderedPriorities {
			var pDurs []float64
			for _, w := range wfsByPrio[pk] {
				if !isLongRunningDeployment(w) {
					pDurs = append(pDurs, w.DurationSec)
				}
			}
			histBlocks = append(histBlocks, RenderDurationHistogram(
				fmt.Sprintf("Priority: %s (value=%d)", formatPrioLabel(pk), pk.val),
				pDurs, nil, 32,
			))
		}
		md = append(md, strings.Join(histBlocks, "\n\n"), "```", "")
	} else {
		title := "ALL PRIORITIES (Aggregated)"
		if len(orderedPriorities) == 1 {
			pk := orderedPriorities[0]
			title = fmt.Sprintf("Priority: %s (value=%d)", formatPrioLabel(pk), pk.val)
		}
		md = append(md,
			"### 7.3 Workload Execution Duration Histogram",
			"",
			"```text",
			RenderDurationHistogram(title, allFiniteDurs, nil, 32),
			"```",
			"",
		)
	}
	return md
}
