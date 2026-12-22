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
	"maps"
	"math"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"unicode"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// ExtractChamberLengthWarning returns the marked chamber-length warning block of AGENTS.md
// (markers included) with MultiKueue parent AGENTS.md fallback, or empty string if absent.
func ExtractChamberLengthWarning(scenarioDir string) (string, error) {
	return schema.ExtractChamberLengthWarningE(scenarioDir)
}

func FmtQuantity(val float64, resourceName string) string {
	return schema.FormatResourceQuantity(val, resourceName, true)
}

func joinCodeList(items []string, emptyFallback string) string {
	if len(items) == 0 {
		return emptyFallback
	}
	quoted := make([]string, len(items))
	for i, item := range items {
		quoted[i] = fmt.Sprintf("`%s`", item)
	}
	return strings.Join(quoted, ", ")
}

func formatCodeKVMap(m map[string]string) string {
	keys := slices.Sorted(maps.Keys(m))
	parts := make([]string, len(keys))
	for i, k := range keys {
		parts[i] = fmt.Sprintf("`%s=%s`", k, m[k])
	}
	return strings.Join(parts, ", ")
}

func formatSortedCodeCounts(counts map[string]int) string {
	keys := slices.Sorted(maps.Keys(counts))
	parts := make([]string, len(keys))
	for i, k := range keys {
		parts[i] = fmt.Sprintf("%d `%s`", counts[k], k)
	}
	return strings.Join(parts, ", ")
}

func formatDeploymentUpdateCounts(events []DeploymentUpdateEvent) string {
	counts := make(map[string]int)
	for _, du := range events {
		for _, ut := range du.UpdateTypes {
			counts[ut]++
		}
	}
	return formatSortedCodeCounts(counts)
}

func formatNamespaceSelector(selector *metav1.LabelSelector) string {
	var parts []string
	if selector != nil {
		for _, k := range slices.Sorted(maps.Keys(selector.MatchLabels)) {
			parts = append(parts, fmt.Sprintf("%s=%s", k, selector.MatchLabels[k]))
		}
		for _, expr := range selector.MatchExpressions {
			if len(expr.Values) > 0 {
				parts = append(parts, fmt.Sprintf("%s %s [%s]", expr.Key, expr.Operator, strings.Join(expr.Values, ", ")))
			} else {
				parts = append(parts, fmt.Sprintf("%s %s", expr.Key, expr.Operator))
			}
		}
	}
	if len(parts) == 0 {
		return "all namespaces (`{}`)"
	}
	return fmt.Sprintf("`%s`", strings.Join(parts, "; "))
}

func isLongRunningDeployment(w *ParsedWorkload) bool {
	return w.Kind == "Deployment" && !w.FoundDuration
}

func formatWindowSatParts(a *ScenarioAnalysis, windowSec float64) []string {
	var parts []string
	headlineSat := a.SaturationOverWindowPct(a.UnadmittedWFs, a.PrimarySatResource, windowSec)
	cpuSat := a.SaturationOverWindowPct(a.UnadmittedWFs, "cpu", windowSec)
	memSat := a.SaturationOverWindowPct(a.UnadmittedWFs, "memory", windowSec)
	if headlineSat != nil {
		parts = append(parts, fmt.Sprintf("%s: **%.2f%%**", a.PrimarySatLabel, *headlineSat))
	}
	if a.PrimarySatResource != "cpu" && cpuSat != nil {
		parts = append(parts, fmt.Sprintf("`cpu`: **%.2f%%**", *cpuSat))
	}
	if a.PrimarySatResource != "memory" && memSat != nil {
		parts = append(parts, fmt.Sprintf("`memory`: **%.2f%%**", *memSat))
	}
	if a.PrimaryAccelResource != "" && a.PrimaryAccelResource != a.PrimarySatResource && a.TotalWFAccel > 0 {
		if accSat := a.SaturationOverWindowPct(a.UnadmittedWFs, a.PrimaryAccelResource, windowSec); accSat != nil {
			parts = append(parts, fmt.Sprintf("`%s`: **%.2f%%**", a.PrimaryAccelResource, *accSat))
		}
	}
	return parts
}

var planFidelityNotes = map[string]string{
	"decision-grade": "within the decision-grade limits",
	"screening":      "screening only, use it for large A/B differences because wait times and evictions stay biased",
	"smoke-only":     "smoke-only, it exceeds the screening limits and scheduling metrics are not representative",
}

var fidelityTierReplicates = []struct {
	tier       string
	replicates string
}{
	{"decision-grade", "3"},
	{"screening", "3"},
}

func planFidelityTag(plan *TargetWindowPlan) string {
	if plan == nil || plan.Fidelity == "" {
		return ""
	}
	return fmt.Sprintf(" *(%s)*", plan.Fidelity)
}

func planFidelityNote(plan *TargetWindowPlan) string {
	if plan == nil || plan.Fidelity == "" {
		return ""
	}
	return fmt.Sprintf(" **Time-compression fidelity (`SPEEDUP.md`): %s.**", planFidelityNotes[plan.Fidelity])
}

func compressingPlanLimits(a *ScenarioAnalysis, plans ...*TargetWindowPlan) *TraceSpeedupFidelityLimits {
	hasCompressing := false
	for _, p := range plans {
		if p != nil && p.Fidelity != "" {
			hasCompressing = true
			break
		}
	}
	if !hasCompressing {
		return nil
	}
	return a.SpeedupFidelityLimits()
}

func fidelityLimitsSummary(a *ScenarioAnalysis, plans ...*TargetWindowPlan) string {
	limits := compressingPlanLimits(a, plans...)
	if limits == nil {
		return ""
	}
	parts := make([]string, 0, len(fidelityTierReplicates))
	allSub1x := true
	for _, tr := range fidelityTierReplicates {
		c := limits.Tiers[tr.tier]
		if c.MaxSpeedup < 1.0 {
			parts = append(parts, fmt.Sprintf("%s: not reachable with time compression *(limited by %s)*", tr.tier, c.Binding))
		} else {
			allSub1x = false
			parts = append(parts, fmt.Sprintf("%s: `--speedup <= %s` *(limited by %s)*", tr.tier, FormatSpeedupCap(c.MaxSpeedup), c.Binding))
		}
	}
	if allSub1x {
		return strings.Join(parts, " · ") + ". Any time-compressed replay is smoke-only."
	}
	return strings.Join(parts, " · ") + ". Faster replays are smoke-only."
}

func renderFidelityLimitsPart(a *ScenarioAnalysis, plans ...*TargetWindowPlan) []string {
	limits := compressingPlanLimits(a, plans...)
	if limits == nil {
		return nil
	}
	var rateNote string
	if limits.WorkloadsPerSec != nil && limits.PodsPerSec != nil {
		rateNote = fmt.Sprintf("`%.3f` workloads/s and `%.3f` pods/s", *limits.WorkloadsPerSec, *limits.PodsPerSec)
	} else {
		rateNote = "not evaluated because the arrival window is shorter than `5m`"
	}
	md := []string{
		"#### `SPEEDUP.md` Trace-Content Limits: Largest `--speedup` for This Trace",
		"",
		fmt.Sprintf(
			"Part 3 only matches offered work to cluster capacity. The limits below apply rules 1 and 2 of `SPEEDUP.md` "+
				"to this trace: harmonic-mean job duration `%s`, shortest job `%s`, and average arrival rates %s. "+
				"They do not cover peak arrival bursts, host-cluster parallelism, or the post-run sanity checks. "+
				"Replays are not deterministic, so run the listed number of replicates per arm.",
			schema.FormatDurationShort(limits.HMDurationSec),
			schema.FormatDurationShort(limits.MinDurationSec),
			rateNote,
		),
		"",
		"| Evaluation Goal | Largest `--speedup` | Limited By | `--duration` for the Full Arrival Window | Replicates per Arm |",
		"| :--- | :---: | :--- | :---: | :---: |",
	}
	for _, tr := range fidelityTierReplicates {
		c := limits.Tiers[tr.tier]
		if c.MaxSpeedup < 1.0 {
			md = append(md, fmt.Sprintf("| **%s** | not reachable with time compression | %s | n/a | %s |", tr.tier, c.Binding, tr.replicates))
			continue
		}
		capStr := FormatSpeedupCap(c.MaxSpeedup)
		durationCell := "n/a"
		if a.TestLengthSec > 0.0 {
			capFloat, _ := strconv.ParseFloat(capStr, 64)
			durationSec := int(math.Ceil(a.TestLengthSec / capFloat))
			durationCell = fmt.Sprintf("`--duration %ds` (`%.1fm`)", durationSec, float64(durationSec)/60.0)
		}
		md = append(md, fmt.Sprintf("| **%s** | `--speedup %s` | %s | %s | %s |", tr.tier, capStr, c.Binding, durationCell, tr.replicates))
	}
	md = append(md, "")
	return md
}

func pluralS(n int) string {
	if n != 1 {
		return "s"
	}
	return ""
}

func renderOverviewSection(a *ScenarioAnalysis, plan5m, plan10m *TargetWindowPlan) []string {
	md := []string{"## 1. Scenario Overview", ""}

	finiteUnadmitted := make([]*ParsedWorkload, 0, len(a.UnadmittedWFs))
	finiteDurs := make([]float64, 0, len(a.UnadmittedWFs))
	allPods := make([]float64, 0, len(a.UnadmittedWFs))
	for _, w := range a.UnadmittedWFs {
		allPods = append(allPods, float64(w.TotalPods))
		if !isLongRunningDeployment(w) {
			finiteUnadmitted = append(finiteUnadmitted, w)
			finiteDurs = append(finiteDurs, w.DurationSec)
		}
	}
	longRunningDeps := len(a.UnadmittedWFs) - len(finiteUnadmitted)
	totalWFDurStats := schema.CalcSummaryStats(finiteDurs)
	totalWFPodStats := schema.CalcSummaryStats(allPods)

	capSummaryParts := []string{
		fmt.Sprintf("**%s nodes**", schema.FormatCommaInt(int64(a.TotalNodeCount))),
		fmt.Sprintf("`%s`", FmtQuantity(a.ClusterCap["cpu"], "cpu")),
		fmt.Sprintf("`%s`", FmtQuantity(a.ClusterCap["memory"], "memory")),
	}
	for _, ar := range a.AccelResources {
		capSummaryParts = append(capSummaryParts, fmt.Sprintf("`%s` `%s`", FmtQuantity(a.ClusterCap[ar], ar), ar))
	}

	md = append(md, "| Dimension | Summary |", "| :--- | :--- |")
	md = append(md, fmt.Sprintf("| **Scenario Directory** | `%s` |", a.RelDir))
	md = append(md, fmt.Sprintf(
		"| **Raw Event Counts** | `infra.json`: **%s** events · `workflows.json`: **%s** events · `execution-time.json`: **%s** events |",
		schema.FormatCommaInt(int64(a.InfraEventsCount)),
		schema.FormatCommaInt(int64(a.WorkflowEventsCount)),
		schema.FormatCommaInt(int64(a.ExecIndex.TotalEvents)),
	))

	postT0NodeNote := ""
	if len(a.PostT0NodeEvents) > 0 {
		evCounts := make(map[string]int)
		for _, e := range a.PostT0NodeEvents {
			evCounts[e.EventType]++
		}
		postT0NodeNote = fmt.Sprintf("; +%d post-$t_0$ `Node` event(s): %s", len(a.PostT0NodeEvents), formatSortedCodeCounts(evCounts))
	}
	md = append(md, fmt.Sprintf(
		"| **Cluster Capacity** | %s (%d distinct node group%s%s) |",
		strings.Join(capSummaryParts, " · "),
		len(a.NodeGroups),
		pluralS(len(a.NodeGroups)),
		postT0NodeNote,
	))

	topoListStr := joinCodeList(slices.Sorted(maps.Keys(a.TopologiesByName)), "none")
	md = append(md, fmt.Sprintf("| **Topology Configuration** | **%d** `Topology` CRD(s) (%s) |", len(a.TopologiesByName), topoListStr))

	initPrimPct := 0.0
	if allocV := a.ClusterAlloc[a.PrimarySatResource]; allocV > 0 {
		initPrimPct = 100.0 * a.InitPodRequestsSum[a.PrimarySatResource] / allocV
	}
	var initNotes []string
	if a.SynthesizedInitialPods > 0 {
		initNotes = append(initNotes, fmt.Sprintf("includes %s synthesized from pre-admitted $t_0$ workloads", schema.FormatCommaInt(int64(a.SynthesizedInitialPods))))
	}
	if a.AggregatedInitialNodeRecords > 0 {
		initNotes = append(initNotes, fmt.Sprintf(
			"includes %s unmanaged pod(s) from %s per-node aggregate record(s)",
			schema.FormatCommaInt(int64(a.AggregatedInitialPods)),
			schema.FormatCommaInt(int64(a.AggregatedInitialNodeRecords)),
		))
	}
	extraInitNote := ""
	if len(initNotes) > 0 {
		extraInitNote = "; " + strings.Join(initNotes, "; ")
	}
	md = append(md, fmt.Sprintf(
		"| **Initial In-Flight Pods at $t_0$** | **%s** pods across **%s** / %s nodes (initial `%s` utilization: **%.2f%%**%s) |",
		schema.FormatCommaInt(int64(a.TotalInitialPods)),
		schema.FormatCommaInt(int64(len(a.InitNodesUsed))),
		schema.FormatCommaInt(int64(a.TotalNodeCount)),
		a.PrimarySatResource,
		initPrimPct,
		extraInitNote,
	))
	kueueObjRow := fmt.Sprintf(
		"| **Kueue Objects** | **%d** `ResourceFlavor`(s) · **%d** `Cohort`(s) · **%d** `ClusterQueue`(s) · **%d** `LocalQueue`(s) · **%d** `WorkloadPriorityClass`(es)",
		len(a.FlavorsByName),
		len(a.CohortsByName),
		len(a.CQsByName),
		len(a.LQsByKey),
		len(a.WPCByName),
	)
	if len(a.K8sPCByName) > 0 {
		kueueObjRow += fmt.Sprintf(" · **%d** `PriorityClass`(es)", len(a.K8sPCByName))
	}
	md = append(md, kueueObjRow+" |")

	if a.KueueConfiguration != nil {
		fsBlk, hasFS, _ := unstructured.NestedMap(a.KueueConfiguration.Object, "fairSharing")
		var fsSummary string
		fsDisabled := !hasFS
		if !fsDisabled {
			if en, ok, _ := unstructured.NestedBool(fsBlk, "enable"); ok && !en {
				fsDisabled = true
			}
		}
		if !fsDisabled {
			strats := nestedScalarSlice(a.KueueConfiguration, "fairSharing", "preemptionStrategies")
			if len(strats) == 0 {
				strats = schema.DefaultFairSharingPreemptionStrategies
			}
			fsSummary = fmt.Sprintf("enabled (`[%s]`)", strings.Join(strats, ", "))
		} else {
			fsSummary = "**disabled globally** (`Classical Preemption`)"
		}

		_, hasAFS, _ := unstructured.NestedMap(a.KueueConfiguration.Object, "admissionFairSharing")
		afsSummary := "disabled"
		if hasAFS {
			hl := stringOr(nestedScalar(a.KueueConfiguration, "admissionFairSharing", "usageHalfLifeTime"), "0s")
			si := stringOr(nestedScalar(a.KueueConfiguration, "admissionFairSharing", "usageSamplingInterval"), "5m")
			afsSummary = fmt.Sprintf("enabled (`usageHalfLifeTime=%s`, `usageSamplingInterval=%s`)", hl, si)
		}

		cfgParts := []string{
			fmt.Sprintf("`fairSharing`: %s", fsSummary),
			fmt.Sprintf("`admissionFairSharing`: %s", afsSummary),
		}
		if mjwqRaw, ok, _ := unstructured.NestedFieldNoCopy(a.KueueConfiguration.Object, "manageJobsWithoutQueueName"); ok && mjwqRaw != nil {
			mjwq := "false"
			if isManageJobsWithoutQueueName(a.KueueConfiguration) {
				mjwq = "true"
			}
			cfgParts = append(cfgParts, fmt.Sprintf("`manageJobsWithoutQueueName`: `%s`", mjwq))
		}
		if sel, ok := extractManagedJobsNamespaceSelector(a.KueueConfiguration); ok {
			cfgParts = append(cfgParts, fmt.Sprintf("`managedJobsNamespaceSelector`: %s", formatNamespaceSelector(sel)))
		}
		md = append(md, fmt.Sprintf("| **Kueue Controller `Configuration`** | %s |", strings.Join(cfgParts, " · ")))
	}

	md = append(md, fmt.Sprintf(
		"| **Test Arrival Window ($T_{\\text{test}}$)** | **%s** (`%s` $\\rightarrow$ `%s`) |",
		schema.FormatDurationHuman(a.TestLengthSec),
		schema.FormatEpochISO(a.TFirstUnadmitted, false),
		schema.FormatEpochISO(a.TLastUnadmitted, false),
	))

	depUpdNote := ""
	if len(a.DeploymentUpdateEvents) > 0 {
		depUpdNote = fmt.Sprintf(" + **%s** `Deployment` `Update` event(s) (%s)", schema.FormatCommaInt(int64(len(a.DeploymentUpdateEvents))), formatDeploymentUpdateCounts(a.DeploymentUpdateEvents))
	}

	if len(a.UnadmittedWFs) > 0 {
		hasScaledPeak := false
		for _, w := range a.UnadmittedWFs {
			if w.PeakReplicas != nil && *w.PeakReplicas > w.TotalPods {
				hasScaledPeak = true
				break
			}
		}
		peakNote := ""
		if hasScaledPeak {
			peakTotal := 0
			for _, w := range a.UnadmittedWFs {
				if w.PeakReplicas != nil && *w.PeakReplicas > w.TotalPods {
					peakTotal += *w.PeakReplicas
				} else {
					peakTotal += w.TotalPods
				}
			}
			peakNote = fmt.Sprintf(", peak %s after `ScaleUp`", schema.FormatCommaInt(int64(peakTotal)))
		}
		md = append(md, fmt.Sprintf(
			"| **Unadmitted Workloads** | **%s** `NotAdmitted` arrivals (%s total pods%s; gang size min=%d, p50=%d, p90=%d, max=%d) + **%s** pre-admitted at $t_0$%s |",
			schema.FormatCommaInt(int64(len(a.UnadmittedWFs))),
			schema.FormatCommaInt(int64(totalWFPodStats.Sum)),
			peakNote,
			int(totalWFPodStats.Min),
			int(totalWFPodStats.P50),
			int(totalWFPodStats.P90),
			int(totalWFPodStats.Max),
			schema.FormatCommaInt(int64(len(a.AdmittedAtStartWFs))),
			depUpdNote,
		))
	} else {
		md = append(md, fmt.Sprintf(
			"| **Unadmitted Workloads** | **0** `NotAdmitted` arrivals + **%s** pre-admitted at $t_0$%s |",
			schema.FormatCommaInt(int64(len(a.AdmittedAtStartWFs))),
			depUpdNote,
		))
	}

	if len(finiteUnadmitted) > 0 {
		lrNote := ""
		if longRunningDeps > 0 {
			lrNote = fmt.Sprintf(" *(excludes %s long-running `Deployment` workload(s))*", schema.FormatCommaInt(int64(longRunningDeps)))
		}
		md = append(md, fmt.Sprintf(
			"| **Execution Duration Quantiles** | `min=%s`, `P50=%s`, `AVG=%s`, `P90=%s`, `P99=%s`, `max=%s`%s |",
			schema.FormatDurationShort(totalWFDurStats.Min),
			schema.FormatDurationShort(totalWFDurStats.P50),
			schema.FormatDurationShort(totalWFDurStats.Avg),
			schema.FormatDurationShort(totalWFDurStats.P90),
			schema.FormatDurationShort(totalWFDurStats.P99),
			schema.FormatDurationShort(totalWFDurStats.Max),
			lrNote,
		))
	} else if longRunningDeps > 0 {
		md = append(md, fmt.Sprintf(
			"| **Execution Duration Quantiles** | n/a *(all %s unadmitted workload(s) are long-running `Deployment`s without finite duration)* |",
			schema.FormatCommaInt(int64(longRunningDeps)),
		))
	} else {
		md = append(md, "| **Execution Duration Quantiles** | n/a |")
	}

	if longRunningDeps > 0 && len(finiteUnadmitted) == 0 {
		lrSatNote := "n/a *(long-running `Deployment` workloads without finite duration)*"
		md = append(md, fmt.Sprintf(
			"| **1. Saturation (Arrival Window $T_{\\text{test}}$)** | %s *(over $T_{\\text{test}} = %s$)* |",
			lrSatNote, schema.FormatDurationShort(a.TestLengthSec),
		))
		md = append(md, fmt.Sprintf(
			"| **2. Saturation (Reference `6h` / `21,600s` Window)** | %s *(over $T_{6\\text{h}} = 21{,}600\\text{s}$)* |",
			lrSatNote,
		))
	} else {
		satParts := formatWindowSatParts(a, a.TestLengthSec)
		sat6hParts := formatWindowSatParts(a, DefaultSixHourSec)
		satWindowSummary := "n/a (instantaneous $t=0$ burst: $T_{\\text{test}} = 0$)"
		if len(satParts) > 0 {
			satWindowSummary = strings.Join(satParts, " · ")
		}
		sat6hSummary := "n/a"
		if len(sat6hParts) > 0 {
			sat6hSummary = strings.Join(sat6hParts, " · ")
		}
		md = append(md, fmt.Sprintf(
			"| **1. Saturation (Arrival Window $T_{\\text{test}}$)** | %s *(over $T_{\\text{test}} = %s$)* |",
			satWindowSummary, schema.FormatDurationShort(a.TestLengthSec),
		))
		md = append(md, fmt.Sprintf(
			"| **2. Saturation (Reference `6h` / `21,600s` Window)** | %s *(over $T_{6\\text{h}} = 21{,}600\\text{s}$)* |",
			sat6hSummary,
		))
	}

	switch {
	case plan5m != nil && plan10m != nil:
		md = append(md, fmt.Sprintf(
			"| **3. `100%%`-Saturation Replay Settings (`5m` & `10m`)** | **5m (`300s`)**: `--speedup %s --duration %s`%s · **10m (`600s`)**: `--speedup %s --duration %s`%s *(bottleneck: %s, $T_{100\\%%} = %s$)* |",
			plan5m.SpeedupStr, plan5m.RecDurationFlag, planFidelityTag(plan5m),
			plan10m.SpeedupStr, plan10m.RecDurationFlag, planFidelityTag(plan10m),
			a.PrimarySatLabel, schema.FormatDurationHuman(plan5m.T100Sec),
		))
		if summary := fidelityLimitsSummary(a, plan5m, plan10m); summary != "" {
			md = append(md, fmt.Sprintf("| **4. Time-Compression Fidelity Limits (`SPEEDUP.md`)** | %s |", summary))
		}
	case plan5m != nil:
		md = append(md, fmt.Sprintf(
			"| **3. `100%%`-Saturation Replay Settings (`5m` & `10m`)** | **5m (`300s`)**: `--speedup %s --duration %s`%s · **10m (`600s`)**: n/a *(would require `--speedup < 1.0`)* *(bottleneck: %s, $T_{100\\%%} = %s$)* |",
			plan5m.SpeedupStr, plan5m.RecDurationFlag, planFidelityTag(plan5m),
			a.PrimarySatLabel, schema.FormatDurationHuman(plan5m.T100Sec),
		))
		if summary := fidelityLimitsSummary(a, plan5m); summary != "" {
			md = append(md, fmt.Sprintf("| **4. Time-Compression Fidelity Limits (`SPEEDUP.md`)** | %s |", summary))
		}
	default:
		if t100 := a.IdealFullCapacitySec(a.UnadmittedWFs, a.PrimarySatResource); t100 != nil && *t100 > 0 {
			md = append(md, fmt.Sprintf(
				"| **3. `100%%`-Saturation Replay Settings (`5m` & `10m`)** | n/a *($T_{100\\%%} = %s < 5\\text{m}$; run at `--speedup 1`)* |",
				schema.FormatDurationHuman(*t100),
			))
		} else {
			md = append(md, "| **3. `100%`-Saturation Replay Settings (`5m` & `10m`)** | n/a |")
		}
	}
	md = append(md, "")
	return md
}

func resolveTestrunnerLabel(explicitLabel, testrunnerCmd string) string {
	if trimmed := strings.TrimSpace(explicitLabel); trimmed != "" {
		return trimmed
	}
	trimmedCmd := strings.TrimSpace(testrunnerCmd)
	if trimmedCmd == "" || trimmedCmd == DefaultTestrunnerCmd {
		return DefaultTestrunnerLabel
	}
	fields := strings.Fields(trimmedCmd)
	if len(fields) == 0 {
		return DefaultTestrunnerLabel
	}
	firstBase := filepath.Base(fields[0])
	switch firstBase {
	case "python", "python3", "bash", "sh":
		if len(fields) >= 2 {
			parts := make([]string, 0, len(fields)-1)
			parts = append(parts, filepath.Base(fields[1]))
			parts = append(parts, fields[2:]...)
			return strings.Join(parts, " ")
		}
	}
	parts := make([]string, 0, len(fields))
	parts = append(parts, firstBase)
	parts = append(parts, fields[1:]...)
	return strings.Join(parts, " ")
}

// RenderScenarioReadme renders a full scenario README.md document from a precomputed ScenarioAnalysis.
func RenderScenarioReadme(analysis *ScenarioAnalysis, opts RenderOptions) string {
	repoRoot := resolveRepoRoot(analysis.ScenarioDir, opts.RepoRoot)
	genRef := opts.GeneratorRef
	if genRef == "" {
		genRef = DefaultGeneratorRef
	}
	testrunnerCmd := opts.TestrunnerCmd
	if testrunnerCmd == "" {
		testrunnerCmd = DefaultTestrunnerCmd
	}
	testrunnerLabel := resolveTestrunnerLabel(opts.TestrunnerLabel, testrunnerCmd)

	scriptPath := filepath.Join(repoRoot, filepath.FromSlash(genRef))
	relScript := genRef
	if rel, err := filepath.Rel(analysis.ScenarioDir, scriptPath); err == nil {
		relScript = filepath.ToSlash(rel)
	}

	plan5m := analysis.BuildTargetWindowPlan(300.0, "5m")
	plan10m := analysis.BuildTargetWindowPlan(600.0, "10m")
	cqRGCache := make(map[string]RGTotals, len(analysis.CQsByName))
	for cqName, cqObj := range analysis.CQsByName {
		if cqObj != nil {
			cqRGCache[cqName] = extractRGTotalsWithRaw(cqObj.Spec.ResourceGroups, analysis.rawCQs[cqName].resourceGroups)
		} else {
			cqRGCache[cqName] = ExtractRGTotals(nil)
		}
	}

	md := []string{
		fmt.Sprintf("# Test Scenario Summary: `%s`", analysis.ScenarioTitle),
		"",
		fmt.Sprintf(
			"> **Auto-generated scenario analysis** from [`%s/infra.json`](./infra.json), [`%s/workflows.json`](./workflows.json), and [`%s/execution-time.json`](./execution-time.json) via [`%s`](%s).",
			analysis.RelDir, analysis.RelDir, analysis.RelDir, genRef, relScript,
		),
		"",
	}
	if warning := strings.TrimSpace(opts.ChamberLengthWarning); warning != "" {
		md = append(md, warning, "")
	}
	md = append(md, renderOverviewSection(analysis, plan5m, plan10m)...)
	md = append(md, renderNodesSection(analysis)...)
	md = append(md, renderTopologySection(analysis)...)
	md = append(md, renderInitialPodsSection(analysis)...)
	md = append(md, renderKueueSetupSection(analysis, cqRGCache, testrunnerLabel)...)
	md = append(md, renderTimelineSection(analysis)...)
	md = append(md, renderWorkloadAnalysisSection(analysis, cqRGCache, plan5m, plan10m, testrunnerCmd, testrunnerLabel)...)

	out := strings.TrimRightFunc(strings.Join(md, "\n"), unicode.IsSpace) + "\n"
	if opts.CommandRewrite != nil {
		out = opts.CommandRewrite(out, analysis.ScenarioDir, analysis.RelDir)
	}
	return out
}

// GenerateReadmeForScenario analyzes scenarioDir and returns the complete rendered Markdown document,
// including any chamber-length warning mirrored from AGENTS.md.
func GenerateReadmeForScenario(scenarioDir string) (string, error) {
	return GenerateReadmeForScenarioWithOptions(scenarioDir, RenderOptions{})
}

// GenerateReadmeForScenarioWithOptions analyzes scenarioDir with opts and renders README.md content.
func GenerateReadmeForScenarioWithOptions(scenarioDir string, opts RenderOptions) (string, error) {
	analysis, err := AnalyzeScenarioWithOptions(scenarioDir, AnalyzeOptions{RepoRoot: opts.RepoRoot})
	if err != nil {
		return "", err
	}
	if opts.ChamberLengthWarning == "" {
		w, err := ExtractChamberLengthWarning(scenarioDir)
		if err != nil {
			return "", err
		}
		opts.ChamberLengthWarning = w
	}
	return RenderScenarioReadme(analysis, opts), nil
}
