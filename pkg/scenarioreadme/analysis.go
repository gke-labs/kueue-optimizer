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
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// FormatSpeedupVal formats a numeric speedup multiplier for CLI display.
func FormatSpeedupVal(val float64) string {
	if val >= 100.0 {
		return fmt.Sprintf("%.1f", val)
	}
	if val >= 10.0 {
		return fmt.Sprintf("%.2f", val)
	}
	if val >= 0.001 || val <= 0.0 {
		return fmt.Sprintf("%.3f", val)
	}
	return strconv.FormatFloat(val, 'g', 3, 64)
}

// FormatSpeedupCap rounds a --speedup upper bound down so the printed value never exceeds the limit.
func FormatSpeedupCap(val float64) string {
	if val >= 10.0 {
		return strconv.Itoa(int(math.Floor(val)))
	}
	return fmt.Sprintf("%.1f", math.Floor(val*10.0)/10.0)
}

// OfferedResourceSeconds computes total offered resource-seconds for workloadsSubset on resKey,
// excluding unannotated long-running Deployments.
func (a *ScenarioAnalysis) OfferedResourceSeconds(workloadsSubset []*ParsedWorkload, resKey string) float64 {
	total := 0.0
	for _, w := range workloadsSubset {
		if w.Kind == "Deployment" && !w.FoundDuration {
			continue
		}
		total += w.TotalRequests[resKey] * w.DurationSec
	}
	return total
}

// SaturationOverWindowPct computes offered saturation (%) over windowSec on resKey.
func (a *ScenarioAnalysis) SaturationOverWindowPct(workloadsSubset []*ParsedWorkload, resKey string, windowSec float64) *float64 {
	if windowSec <= 0.0 {
		return nil
	}
	capVal := a.ClusterCap[resKey]
	if capVal <= 0.0 {
		return nil
	}
	offered := a.OfferedResourceSeconds(workloadsSubset, resKey)
	pct := (offered / (windowSec * capVal)) * 100.0
	return &pct
}

// SaturationPct computes offered saturation (%) over the scenario arrival window TestLengthSec.
func (a *ScenarioAnalysis) SaturationPct(workloadsSubset []*ParsedWorkload, resKey string) *float64 {
	return a.SaturationOverWindowPct(workloadsSubset, resKey, a.TestLengthSec)
}

// IdealFullCapacitySec computes ideal 1.0x service time T_100%(r) = W(r) / C_cluster(r).
func (a *ScenarioAnalysis) IdealFullCapacitySec(workloadsSubset []*ParsedWorkload, resKey string) *float64 {
	capVal := a.ClusterCap[resKey]
	if capVal <= 0.0 {
		return nil
	}
	t := a.OfferedResourceSeconds(workloadsSubset, resKey) / capVal
	return &t
}

// BuildTargetWindowPlan computes recommended --speedup and --duration settings so offered work
// on PrimarySatResource saturates 100% of the cluster over targetSec wall-clock seconds.
// Returns nil when ideal 1.0x service time is shorter than targetSec (never recommends slow-motion --speedup < 1.0).
func (a *ScenarioAnalysis) BuildTargetWindowPlan(targetSec float64, targetLabel string) *TargetWindowPlan {
	t100 := a.IdealFullCapacitySec(a.UnadmittedWFs, a.PrimarySatResource)
	if t100 == nil || *t100 <= 0.0 || targetSec <= 0.0 || *t100 < targetSec {
		return nil
	}
	speedup100 := *t100 / targetSec
	compArrivalSec := 0.0
	if a.TestLengthSec > 0.0 {
		compArrivalSec = a.TestLengthSec / speedup100
	}
	compP90DurSec := 0.0
	if len(a.UnadmittedWFs) > 0 {
		durs := make([]float64, 0, len(a.UnadmittedWFs))
		for _, w := range a.UnadmittedWFs {
			if !(w.Kind == "Deployment" && !w.FoundDuration) {
				durs = append(durs, w.DurationSec)
			}
		}
		compP90DurSec = schema.CalcSummaryStats(durs).P90 / speedup100
	}
	recDurationFlag := targetLabel
	var note string
	if compArrivalSec <= targetSec+1e-6 {
		note = fmt.Sprintf(
			"All arrivals submit within `%.1fs` (≤ `%.0fs`); `--duration %s` captures `100%%` of arrivals and `100.0%%` full-cluster work in `%s`.",
			compArrivalSec, targetSec, targetLabel, targetLabel,
		)
	} else {
		fullDrainSec := int(math.Ceil(compArrivalSec + compP90DurSec))
		note = fmt.Sprintf(
			"Offered work equals `100.0%%` of `%s` (`%.0fs`), while compressed arrivals span `%.1fs` (since arrival-window saturation < `100%%`); "+
				"use `--duration %s` for a hard `%s` wall-clock window or `--duration %ds` to admit all late arrivals.",
			targetLabel, targetSec, compArrivalSec, targetLabel, targetLabel, fullDrainSec,
		)
	}
	return &TargetWindowPlan{
		TargetSec:       targetSec,
		TargetLabel:     targetLabel,
		T100Sec:         *t100,
		Speedup:         speedup100,
		SpeedupStr:      FormatSpeedupVal(speedup100),
		CompArrivalSec:  compArrivalSec,
		RecDurationFlag: recDurationFlag,
		Note:            note,
		Fidelity:        a.ClassifySpeedupFidelity(speedup100),
	}
}

// SpeedupFidelityLimits returns the largest --speedup that keeps this trace within the
// trace-content limits in SPEEDUP.md, or nil when no workload has a finite positive duration.
// Average arrival-rate limits apply only when TestLengthSec >= MinArrivalWindowForRateLimitsSec.
func (a *ScenarioAnalysis) SpeedupFidelityLimits() *TraceSpeedupFidelityLimits {
	var invSum float64
	var durCount int
	minDur := math.Inf(1)
	for _, w := range a.UnadmittedWFs {
		if (w.Kind == "Deployment" && !w.FoundDuration) || w.DurationSec <= 0.0 {
			continue
		}
		invSum += 1.0 / w.DurationSec
		durCount++
		if w.DurationSec < minDur {
			minDur = w.DurationSec
		}
	}
	if durCount == 0 {
		return nil
	}
	hmDur := float64(durCount) / invSum

	var workloadsPerSec, podsPerSec *float64
	if a.TestLengthSec >= MinArrivalWindowForRateLimitsSec {
		wps := float64(len(a.UnadmittedWFs)) / a.TestLengthSec
		totalPods := 0
		for _, w := range a.UnadmittedWFs {
			totalPods += w.TotalPods
		}
		pps := float64(totalPods) / a.TestLengthSec
		workloadsPerSec = &wps
		podsPerSec = &pps
	}

	tiers := make(map[string]SpeedupFidelityTierCap, len(SpeedupFidelityLimits))
	for tier, lim := range SpeedupFidelityLimits {
		caps := map[string]float64{
			"harmonic-mean job duration": hmDur / lim.HMDurationSec,
			"shortest job duration":      minDur / lim.MinDurationSec,
		}
		if workloadsPerSec != nil && *workloadsPerSec > 0.0 {
			caps["workload arrival rate"] = lim.WorkloadsPerSec / *workloadsPerSec
		}
		if podsPerSec != nil && *podsPerSec > 0.0 {
			caps["pod arrival rate"] = lim.PodsPerSec / *podsPerSec
		}
		binding := ""
		bestCap := math.Inf(1)
		for k, v := range caps {
			if binding == "" || v < bestCap || (v == bestCap && k < binding) {
				binding = k
				bestCap = v
			}
		}
		tiers[tier] = SpeedupFidelityTierCap{
			MaxSpeedup: bestCap,
			Binding:    binding,
		}
	}

	return &TraceSpeedupFidelityLimits{
		HMDurationSec:   hmDur,
		MinDurationSec:  minDur,
		WorkloadsPerSec: workloadsPerSec,
		PodsPerSec:      podsPerSec,
		Tiers:           tiers,
	}
}

// ClassifySpeedupFidelity returns the SPEEDUP.md evaluation goal that speedup supports for this trace.
// Compares against the same rounded-down cap printed in README tables (FormatSpeedupCap) so plan tags
// and fidelity limits never disagree. Returns "" when speedup <= 1.0 or no workload has a finite duration.
func (a *ScenarioAnalysis) ClassifySpeedupFidelity(speedup float64) string {
	if speedup <= 1.0 {
		return ""
	}
	limits := a.SpeedupFidelityLimits()
	if limits == nil {
		return ""
	}
	dgCap, _ := strconv.ParseFloat(FormatSpeedupCap(limits.Tiers["decision-grade"].MaxSpeedup), 64)
	if speedup <= dgCap+1e-9 {
		return "decision-grade"
	}
	scrCap, _ := strconv.ParseFloat(FormatSpeedupCap(limits.Tiers["screening"].MaxSpeedup), 64)
	if speedup <= scrCap+1e-9 {
		return "screening"
	}
	return "smoke-only"
}

func selectPrimaryResources(
	clusterCap map[string]float64,
	accelResources []string,
	unadmittedWFs []*ParsedWorkload,
	initPodRequestsSum map[string]float64,
) (string, float64, string, string) {
	accelSet := make(map[string]bool, len(accelResources))
	for _, ar := range accelResources {
		accelSet[ar] = true
	}

	tieRank := func(rk string) int {
		if accelSet[rk] {
			return 0
		}
		if rk == "cpu" {
			return 1
		}
		return 2
	}

	offeredSec := func(rk string) float64 {
		sum := 0.0
		for _, w := range unadmittedWFs {
			if w.Kind == "Deployment" && !w.FoundDuration {
				continue
			}
			sum += w.TotalRequests[rk] * w.DurationSec
		}
		return sum
	}

	pickHighestRatio := func(candidates []string, useInit bool) string {
		ratios := make(map[string]float64)
		maxRatio := -1.0
		for _, rk := range candidates {
			capVal := clusterCap[rk]
			if capVal <= 0.0 {
				continue
			}
			var demand float64
			if useInit {
				demand = initPodRequestsSum[rk]
			} else {
				demand = offeredSec(rk)
			}
			if demand > 0.0 {
				r := demand / capVal
				ratios[rk] = r
				if r > maxRatio {
					maxRatio = r
				}
			}
		}
		if len(ratios) == 0 {
			return ""
		}
		var tied []string
		for rk, r := range ratios {
			if r >= maxRatio*(1.0-1e-9)-1e-12 {
				tied = append(tied, rk)
			}
		}
		slices.SortFunc(tied, func(a, b string) int {
			return cmp.Or(cmp.Compare(tieRank(a), tieRank(b)), cmp.Compare(a, b))
		})
		return tied[0]
	}

	primaryAccel := ""
	if len(accelResources) > 0 {
		primaryAccel = pickHighestRatio(accelResources, false)
		if primaryAccel == "" {
			primaryAccel = pickHighestRatio(accelResources, true)
		}
		if primaryAccel == "" {
			primaryAccel = accelResources[0]
		}
	}

	totalWFAccel := 0.0
	if primaryAccel != "" {
		for _, w := range unadmittedWFs {
			totalWFAccel += w.TotalRequests[primaryAccel]
		}
	}

	allCandidates := make([]string, 0, len(accelResources)+2)
	allCandidates = append(allCandidates, accelResources...)
	for _, rk := range []string{"cpu", "memory"} {
		if _, ok := clusterCap[rk]; ok {
			allCandidates = append(allCandidates, rk)
		}
	}

	primarySat := pickHighestRatio(allCandidates, false)
	if primarySat == "" {
		primarySat = pickHighestRatio(allCandidates, true)
	}
	if primarySat == "" {
		if primaryAccel != "" && clusterCap[primaryAccel] > 0.0 {
			primarySat = primaryAccel
		} else {
			primarySat = "cpu"
		}
	}
	return primaryAccel, totalWFAccel, primarySat, fmt.Sprintf("`%s`", primarySat)
}

func findRepoRootFrom(startDir string) string {
	dir := resolvePathAbs(startDir)
	gitFallback := ""
	for {
		if (isRegularFile(filepath.Join(dir, "go.mod")) && dirExists(filepath.Join(dir, "testscenarios"))) ||
			isRegularFile(filepath.Join(dir, "deploy", "base", "kustomization.yaml")) {
			return dir
		}
		if gitFallback == "" && pathExists(filepath.Join(dir, ".git")) {
			gitFallback = dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return gitFallback
		}
		dir = parent
	}
}

func pathExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

func isRegularFile(path string) bool {
	fi, err := os.Stat(path)
	return err == nil && !fi.IsDir()
}

func resolvePathAbs(p string) string {
	abs, err := filepath.Abs(p)
	if err != nil {
		return filepath.Clean(p)
	}
	if resolved, err := filepath.EvalSymlinks(abs); err == nil {
		return resolved
	}
	return abs
}

func dirExists(path string) bool {
	fi, err := os.Stat(path)
	return err == nil && fi.IsDir()
}

func resolveRepoRoot(scenarioDir, explicit string) string {
	if explicit != "" {
		return resolvePathAbs(explicit)
	}
	if r := findRepoRootFrom(scenarioDir); r != "" {
		return r
	}
	if wd, err := os.Getwd(); err == nil {
		if r := findRepoRootFrom(wd); r != "" {
			return r
		}
		return resolvePathAbs(wd)
	}
	return resolvePathAbs(scenarioDir)
}

func relativeToRepo(targetPath, repoRoot string) string {
	rel, err := filepath.Rel(repoRoot, targetPath)
	if err != nil {
		return targetPath
	}
	slashed := filepath.ToSlash(rel)
	if slashed == ".." || strings.HasPrefix(slashed, "../") {
		return targetPath
	}
	return slashed
}

// AnalyzeScenario loads and analyzes infra.json, workflows.json, and execution-time.json in scenarioDir.
func AnalyzeScenario(scenarioDir string) (*ScenarioAnalysis, error) {
	return AnalyzeScenarioWithOptions(scenarioDir, AnalyzeOptions{})
}

// AnalyzeScenarioWithOptions loads and analyzes scenarioDir using explicit repository root resolution options.
func AnalyzeScenarioWithOptions(scenarioDir string, opts AnalyzeOptions) (*ScenarioAnalysis, error) {
	resolvedDir := resolvePathAbs(scenarioDir)
	repoRoot := resolveRepoRoot(resolvedDir, opts.RepoRoot)
	relDir := relativeToRepo(resolvedDir, repoRoot)

	parent := filepath.Dir(resolvedDir)
	baseName := filepath.Base(resolvedDir)
	parentName := filepath.Base(parent)
	isMultiKueueClusterDir := parent != resolvedDir && isRegularFile(filepath.Join(parent, "management", "infra.json"))

	var scenarioTitle string
	if baseName == "default" {
		scenarioTitle = fmt.Sprintf("%s/%s", parentName, baseName)
	} else if isMultiKueueClusterDir {
		scenarioTitle = fmt.Sprintf("%s — %s", parentName, baseName)
	} else {
		scenarioTitle = baseName
	}

	infraEvents, err := schema.LoadInfraEvents(filepath.Join(resolvedDir, "infra.json"), true)
	if err != nil {
		return nil, err
	}
	workflowEvents, err := schema.LoadWorkflowEvents(filepath.Join(resolvedDir, "workflows.json"), true)
	if err != nil {
		return nil, err
	}
	execIndex, err := schema.IndexExecutionTimes(filepath.Join(resolvedDir, "execution-time.json"), true, false)
	if err != nil {
		return nil, err
	}

	var t0Epoch *float64
	updateMinEpoch := func(raw string) {
		if ep := parseEpoch(raw); ep != nil && (t0Epoch == nil || *ep < *t0Epoch) {
			v := *ep
			t0Epoch = &v
		}
	}
	for _, ev := range infraEvents {
		updateMinEpoch(ev.Timestamp)
	}
	for _, ev := range workflowEvents {
		updateMinEpoch(ev.Timestamp)
	}

	infra := parseInfraEvents(infraEvents, t0Epoch, 1.0)
	nodesInfo := classifyNodes(infra.nodesByName, infra.nodeOrder, infra.rawNodes)
	prioMaps, admittedAtStart, unadmitted, earliestAdmitByNS, depUpdateEvents, err := parseWorkflows(
		workflowEvents, infra.wpcByName, infra.k8sPCByName, execIndex, t0Epoch, infra.kueueConfiguration, infra.namespacesByName,
	)
	if err != nil {
		return nil, err
	}

	var updateEpochs []float64
	for _, du := range depUpdateEvents {
		if du.Epoch != nil && (t0Epoch == nil || *du.Epoch >= *t0Epoch-1e-6) {
			updateEpochs = append(updateEpochs, *du.Epoch)
		}
	}

	var tFirstUnadmitted, tLastUnadmitted *float64
	testLengthSec := 0.0
	if len(unadmitted) > 0 {
		first := unadmitted[0].ArrivalEpoch
		last := unadmitted[len(unadmitted)-1].ArrivalEpoch
		if len(updateEpochs) > 0 {
			last = max(last, slices.Max(updateEpochs))
		}
		tFirstUnadmitted = &first
		tLastUnadmitted = &last
		testLengthSec = math.Max(0.0, last-first)
	} else if len(updateEpochs) > 0 {
		minUE, maxUE := slices.Min(updateEpochs), slices.Max(updateEpochs)
		if t0Epoch != nil {
			v := *t0Epoch
			tFirstUnadmitted = &v
		} else {
			tFirstUnadmitted = &minUE
		}
		tLastUnadmitted = &maxUE
		testLengthSec = math.Max(0.0, *tLastUnadmitted-*tFirstUnadmitted)
	} else {
		tFirstUnadmitted = t0Epoch
		tLastUnadmitted = t0Epoch
		testLengthSec = 0.0
	}

	initPods, err := summarizeInitialPods(
		infra.podNewEvents,
		infra.podDeleteEpochs,
		infra.podIncarnations,
		t0Epoch,
		tFirstUnadmitted,
		admittedAtStart,
		unadmitted,
		earliestAdmitByNS,
		infra.lqsByKey,
		infra.cqsByName,
		infra.kueueConfiguration,
		infra.namespacesByName,
		nodesInfo.totalNodeCount,
	)
	if err != nil {
		return nil, err
	}

	primaryAccel, totalWFAccel, primarySat, primarySatLabel := selectPrimaryResources(
		nodesInfo.clusterCap,
		nodesInfo.accelResources,
		unadmitted,
		initPods.initPodRequestsSum,
	)

	return &ScenarioAnalysis{
		ScenarioDir:                  resolvedDir,
		RelDir:                       relDir,
		ScenarioTitle:                scenarioTitle,
		InfraEventsCount:             len(infraEvents),
		WorkflowEventsCount:          len(workflowEvents),
		ExecIndex:                    execIndex,
		NodesByName:                  infra.nodesByName,
		NodeOrder:                    infra.nodeOrder,
		TopologiesByName:             infra.topologiesByName,
		FlavorsByName:                infra.flavorsByName,
		WPCByName:                    infra.wpcByName,
		K8sPCByName:                  infra.k8sPCByName,
		CohortsByName:                infra.cohortsByName,
		CQsByName:                    infra.cqsByName,
		LQsByKey:                     infra.lqsByKey,
		NamespacesByName:             infra.namespacesByName,
		KueueConfiguration:           infra.kueueConfiguration,
		rawNodes:                     infra.rawNodes,
		rawTopologies:                infra.rawTopologies,
		rawCohorts:                   infra.rawCohorts,
		rawCQs:                       infra.rawCQs,
		AllNodes:                     nodesInfo.allNodes,
		TotalNodeCount:               nodesInfo.totalNodeCount,
		LabelValSets:                 nodesInfo.labelValSets,
		NonUniqueLabelKeys:           nodesInfo.nonUniqueLabelKeys,
		NodeGroups:                   nodesInfo.nodeGroups,
		ClusterCap:                   nodesInfo.clusterCap,
		ClusterAlloc:                 nodesInfo.clusterAlloc,
		AccelResources:               nodesInfo.accelResources,
		PrimaryAccelResource:         primaryAccel,
		OrderedResKeys:               nodesInfo.orderedResKeys,
		PriorityValueByName:          prioMaps.combined,
		WPCValueByName:               prioMaps.wpc,
		K8sPCValueByName:             prioMaps.k8sPC,
		AdmittedAtStartWFs:           admittedAtStart,
		UnadmittedWFs:                unadmitted,
		T0Epoch:                      t0Epoch,
		TFirstUnadmitted:             tFirstUnadmitted,
		TLastUnadmitted:              tLastUnadmitted,
		TestLengthSec:                testLengthSec,
		TotalInitialPods:             initPods.totalInitialPods,
		InitPodRequestsSum:           initPods.initPodRequestsSum,
		InitPodLifetimes:             initPods.initPodLifetimes,
		InitPodInfiniteCount:         initPods.initPodInfiniteCount,
		InitNodesUsed:                initPods.initNodesUsed,
		InitNSCounts:                 initPods.initNSCounts,
		InitPodProfiles:              initPods.initPodProfiles,
		TotalWFAccel:                 totalWFAccel,
		PrimarySatResource:           primarySat,
		PrimarySatLabel:              primarySatLabel,
		PostT0NodeEvents:             infra.postT0NodeEvents,
		SynthesizedInitialPods:       initPods.synthesizedInitialPods,
		AggregatedInitialNodeRecords: initPods.aggregatedInitialNodeRecords,
		AggregatedInitialPods:        initPods.aggregatedInitialPods,
		AggregatedInitialRequestsSum: initPods.aggregatedInitialRequestsSum,
		DeploymentUpdateEvents:       depUpdateEvents,
	}, nil
}
