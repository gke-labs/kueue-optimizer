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

package runner

import (
	"fmt"
	"io"
	"math"
	"strings"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

var ignoreNodeLabelKeys = map[string]bool{
	"beta.kubernetes.io/arch":                     true,
	"beta.kubernetes.io/os":                       true,
	"kubernetes.io/arch":                          true,
	"kubernetes.io/hostname":                      true,
	"kubernetes.io/os":                            true,
	"kubernetes.io/role":                          true,
	"node-role.kubernetes.io/agent":               true,
	"kueue-optimizer.gke.io/node-role":            true,
	"kueue-optimizer.gke.io/trace-node":           true,
	"cloud.google.com/gke-nodepool":               true,
	"cloud.google.com/gce-topology-block":         true,
	"cloud.google.com/gce-topology-subblock":      true,
	"cloud.google.com/gke-tpu-partition-4x4x4-id": true,
	"cloud.google.com/gke-tpu-partition-2x4x4-id": true,
	"cloud.google.com/gke-tpu-partition-2x2x4-id": true,
	"cloud.google.com/gke-tpu-partition-2x2x2-id": true,
	"cloud.google.com/gke-tpu-partition-2x2x1-id": true,
}

// ScenarioOutlineOptions configures PrintScenarioOutline.
type ScenarioOutlineOptions struct {
	Speedup               float64
	EnableFairSharing     *bool
	ReusedChamber         bool
	WaitForPodsReady      *chamber.WaitForPodsReadyConfig
	FairSharingStrategies []string
	AdmissionFairSharing  *chamber.AdmissionFairSharingConfig
	ConfigFromScenario    bool
	Extensions            []*chamber.ChamberExtension
}

type nodeGroupEntry struct {
	role, nodeType, cpuStr, memStr, podsStr, accelStr, selectors string
	count, podsVal                                               int
	cpuVal, memVal                                               float64
	nodeNames                                                    []string
}

type clusterNodeSummary struct {
	groups      []*nodeGroupEntry
	totalCPU    float64
	totalMemGi  float64
	totalPods   int
	totalAccels map[string]int
}

type initialUsageSummary struct {
	cpuUsed       float64
	memUsedGi     float64
	accelsUsed    map[string]int
	podsByNode    map[string][]InitialPodSpec
	finiteDurs    []float64
	infiniteCount int
}

type cqLoadStat struct {
	workflows int
	pods      int
	cpu       float64
	memGi     float64
}

type queueLoadSummary struct {
	lqsForCQ       map[string][]string
	wfStatsByCQ    map[string]*cqLoadStat
	wfCountsByKind map[string]int
	wfCountsByReas map[string]int
	totalWFPods    int
	totalWFCPU     float64
	totalWFMemGi   float64
}

func summarizeNodeGroups(nodes []map[string]any) clusterNodeSummary {
	type grpKey struct{ role, nodeType, cpu, mem, accel, sel string }
	idxMap := map[grpKey]int{}
	out := clusterNodeSummary{totalAccels: map[string]int{}}

	for _, nd := range nodes {
		meta := asMap(nd["metadata"])
		labels := asMap(meta["labels"])
		alloc := asMap(asMap(nd["status"])["allocatable"])
		role := firstNonEmpty(asString(labels["kueue-optimizer.gke.io/node-role"]), asString(labels["kubernetes.io/role"]), "agent")
		nodeType := firstNonEmpty(
			asString(labels["cloud.google.com/gke-tpu-accelerator"]),
			asString(labels["cloud.google.com/gke-accelerator"]),
			asString(labels["cloud.google.com/machine-family"]),
			asString(labels["type"]),
			role+"-node",
		)
		cpuStr := firstNonEmpty(asString(alloc["cpu"]), "0")
		memStr := firstNonEmpty(asString(alloc["memory"]), "0")
		podsStr := firstNonEmpty(asString(alloc["pods"]), "110")
		cpuVal := schema.ParseK8sQuantity(cpuStr, "cpu")
		memVal := schema.ParseK8sQuantity(memStr, "memory")
		podsVal := int(math.Round(schema.ParseK8sQuantity(podsStr, "pods")))

		out.totalCPU += cpuVal
		out.totalMemGi += memVal
		out.totalPods += podsVal

		var accelParts []string
		for _, rk := range sortedMapKeys(alloc) {
			if rk != "cpu" && rk != "memory" && rk != "pods" && rk != "ephemeral-storage" && !strings.HasPrefix(rk, "hugepages-") {
				rv := asString(alloc[rk])
				accelParts = append(accelParts, rk+"="+rv)
				out.totalAccels[rk] += int(math.Round(schema.ParseK8sQuantity(rv, rk)))
			}
		}
		accelStr := "-"
		if len(accelParts) > 0 {
			accelStr = strings.Join(accelParts, ", ")
		}

		var selParts []string
		for _, k := range sortedMapKeys(labels) {
			if !ignoreNodeLabelKeys[k] {
				selParts = append(selParts, k+"="+asString(labels[k]))
			}
		}
		selStr := "type=kwok"
		if len(selParts) > 0 {
			selStr = strings.Join(selParts, ", ")
		}

		gk := grpKey{role: role, nodeType: nodeType, cpu: cpuStr, mem: memStr, accel: accelStr, sel: selStr}
		idx, ok := idxMap[gk]
		if !ok {
			idx = len(out.groups)
			idxMap[gk] = idx
			out.groups = append(out.groups, &nodeGroupEntry{
				role: role, nodeType: nodeType, cpuStr: cpuStr, memStr: memStr, podsStr: podsStr,
				accelStr: accelStr, selectors: selStr, cpuVal: cpuVal, memVal: memVal, podsVal: podsVal,
			})
		}
		out.groups[idx].count++
		out.groups[idx].nodeNames = append(out.groups[idx].nodeNames, asString(meta["name"]))
	}
	return out
}

func summarizeInitialPodUsage(pods []InitialPodSpec) initialUsageSummary {
	out := initialUsageSummary{
		accelsUsed: map[string]int{},
		podsByNode: map[string][]InitialPodSpec{},
	}
	for _, ipod := range pods {
		out.cpuUsed += schema.ParseK8sQuantity(ipod.ResourceRequest["cpu"], "cpu")
		out.memUsedGi += schema.ParseK8sQuantity(ipod.ResourceRequest["memory"], "memory")
		for rk, rv := range ipod.ResourceRequest {
			if rk != "cpu" && rk != "memory" && rk != "pods" && rk != "ephemeral-storage" && !strings.HasPrefix(rk, "hugepages-") {
				out.accelsUsed[rk] += int(math.Round(schema.ParseK8sQuantity(rv, rk)))
			}
		}
		nodeKey := ipod.Placement
		if nodeKey == "" {
			nodeKey = "<unassigned>"
		}
		out.podsByNode[nodeKey] = append(out.podsByNode[nodeKey], ipod)
		cnt := ipod.EffectivePodCount()
		if ipod.IsInfinite {
			out.infiniteCount += cnt
		} else {
			for i := 0; i < cnt; i++ {
				out.finiteDurs = append(out.finiteDurs, ipod.RemainingDurationSec)
			}
		}
	}
	return out
}

func summarizeQueueLoad(lqDocs []map[string]any, scheduled []ScheduledWorkflow) queueLoadSummary {
	lqToCQ := map[schema.NamespaceNameKey]string{}
	out := queueLoadSummary{
		lqsForCQ:       map[string][]string{},
		wfStatsByCQ:    map[string]*cqLoadStat{},
		wfCountsByKind: map[string]int{},
		wfCountsByReas: map[string]int{},
	}
	for _, lq := range lqDocs {
		meta := asMap(lq["metadata"])
		ns := firstNonEmpty(asString(meta["namespace"]), "default")
		name := asString(meta["name"])
		cqTarget := asString(asMap(lq["spec"])["clusterQueue"])
		lqToCQ[schema.NamespaceNameKey{Namespace: ns, Name: name}] = cqTarget
		out.lqsForCQ[cqTarget] = append(out.lqsForCQ[cqTarget], ns+"/"+name)
	}
	for _, sw := range scheduled {
		out.wfCountsByKind[sw.ObjectKind]++
		out.wfCountsByReas[sw.TriggerReason]++
		mKind := firstNonEmpty(asString(sw.Manifest["kind"]), sw.ObjectKind)
		_, wfTotReqs, _ := schema.ExtractWorkflowPodsAndRequests(sw.Manifest, mKind)
		wCPU := wfTotReqs["cpu"]
		wMem := wfTotReqs["memory"]
		out.totalWFPods += sw.PodCount
		out.totalWFCPU += wCPU
		out.totalWFMemGi += wMem

		cqName := lqToCQ[schema.NamespaceNameKey{Namespace: sw.Namespace, Name: sw.LocalQueueName}]
		if cqName == "" {
			cqName = firstNonEmpty(sw.LocalQueueName, "<unmapped>")
		}
		st := out.wfStatsByCQ[cqName]
		if st == nil {
			st = &cqLoadStat{}
			out.wfStatsByCQ[cqName] = st
		}
		st.workflows++
		st.pods += sw.PodCount
		st.cpu += wCPU
		st.memGi += wMem
	}
	return out
}

// PrintScenarioOutline prints the full structured description of a ScenarioBundle before replay or dry-run.
func PrintScenarioOutline(w io.Writer, bundle *ScenarioBundle, opts ScenarioOutlineOptions) {
	if bundle == nil {
		return
	}
	speedup := opts.Speedup
	if speedup <= 0 {
		speedup = 1.0
	}
	var cqDocs, lqDocs, rfDocs, topoDocs, cohortDocs []map[string]any
	for _, d := range bundle.PrereqAndQueueDocs {
		switch asString(d["kind"]) {
		case "ClusterQueue":
			cqDocs = append(cqDocs, d)
		case "LocalQueue":
			lqDocs = append(lqDocs, d)
		case "ResourceFlavor":
			rfDocs = append(rfDocs, d)
		case "Topology":
			topoDocs = append(topoDocs, d)
		case "Cohort":
			cohortDocs = append(cohortDocs, d)
		}
	}

	seenLQs := map[schema.NamespaceNameKey]bool{}
	allLQDocs := append([]map[string]any(nil), lqDocs...)
	for _, d := range lqDocs {
		meta := asMap(d["metadata"])
		seenLQs[schema.NamespaceNameKey{
			Namespace: firstNonEmpty(asString(meta["namespace"]), "default"),
			Name:      asString(meta["name"]),
		}] = true
	}
	for _, ie := range bundle.ScheduledInfraEvents {
		if ie.ObjectKind == "LocalQueue" && ie.EventType != "Deleted" && len(ie.Manifest) > 0 {
			meta := asMap(ie.Manifest["metadata"])
			k := schema.NamespaceNameKey{
				Namespace: firstNonEmpty(asString(meta["namespace"]), ie.Namespace, "default"),
				Name:      firstNonEmpty(asString(meta["name"]), ie.Name),
			}
			if !seenLQs[k] {
				seenLQs[k] = true
				allLQDocs = append(allLQDocs, ie.Manifest)
			}
		}
	}

	var allInitPods []InitialPodSpec
	for _, iwl := range bundle.InitialWorkloads {
		allInitPods = append(allInitPods, iwl.Pods...)
	}
	for _, idep := range bundle.InitialDeployments {
		for idxP := 0; idxP < idep.AdmittedReplicas; idxP++ {
			plc := ""
			if idxP < len(idep.Placements) {
				plc = idep.Placements[idxP]
			}
			allInitPods = append(allInitPods, InitialPodSpec{
				Name:                 fmt.Sprintf("%s-%d", idep.AppliedName, idxP),
				Namespace:            idep.Namespace,
				Placement:            plc,
				ResourceRequest:      copyStringMap(idep.PerPodRequests),
				RemainingDurationSec: DefaultInfinitePodDurationSec,
				IsInfinite:           true,
				AggregatedPodCount:   1,
			})
		}
	}
	allInitPods = append(allInitPods, bundle.InitialPods...)

	nodeSummary := summarizeNodeGroups(bundle.Nodes)
	initUsage := summarizeInitialPodUsage(allInitPods)
	queueLoad := summarizeQueueLoad(allLQDocs, bundle.ScheduledWorkflows)

	printOutlineTimelineAndIndex(w, bundle, speedup, opts)
	printOutlineNodesAndInitialUsage(w, bundle, nodeSummary, initUsage)
	printOutlineQueuesSection(w, cqDocs, lqDocs, rfDocs, topoDocs, cohortDocs, queueLoad)
	printOutlineWorkflowsSection(w, bundle, queueLoad)
}

func printOutlineTimelineAndIndex(w io.Writer, bundle *ScenarioBundle, speedup float64, opts ScenarioOutlineOptions) {
	idx := bundle.ExecIndex
	var allInfos []*schema.WorkloadExecutionInfo
	if idx != nil {
		if len(idx.AllWorkloads) > 0 {
			allInfos = idx.AllWorkloads
		} else {
			for _, v := range idx.ByWorkloadName {
				allInfos = append(allInfos, v)
			}
		}
	}
	var durations []float64
	var interruptedOnly []*schema.WorkloadExecutionInfo
	durOpts := &schema.ResolveDurationOptions{
		InterruptedDurationMultiplier: bundle.InterruptedDurationMultiplier,
		InterruptedDurationOverride:   bundle.InterruptedDurationOverride,
	}
	for _, info := range allInfos {
		if info.IsInterruptedOnly() {
			interruptedOnly = append(interruptedOnly, info)
		}
		if info.FullDurationSec == nil && len(info.PartialDurationsSec) == 0 {
			continue
		}
		d, err := info.ResolvedDurationSec(schema.DefaultFallbackExecSec, durOpts)
		if err != nil {
			if len(info.PartialDurationsSec) > 0 {
				mx := info.PartialDurationsSec[0]
				for _, p := range info.PartialDurationsSec[1:] {
					if p > mx {
						mx = p
					}
				}
				durations = append(durations, mx)
			}
		} else {
			durations = append(durations, d)
		}
	}
	durStats := schema.CalcSummaryStats(durations)

	rawSpan := max(0.0, bundle.TEndEpoch-bundle.T0Epoch)
	compSpan := rawSpan / speedup
	firstRaw, lastRaw, firstWall, lastWall := 0.0, 0.0, 0.0, 0.0
	if n := len(bundle.ScheduledWorkflows); n > 0 {
		firstRaw = bundle.ScheduledWorkflows[0].RawOffsetSec
		lastRaw = bundle.ScheduledWorkflows[n-1].RawOffsetSec
		firstWall = bundle.ScheduledWorkflows[0].TargetWallOffsetSec
		lastWall = bundle.ScheduledWorkflows[n-1].TargetWallOffsetSec
	}
	arrWinRaw := max(0.0, lastRaw-firstRaw)
	arrWinWall := max(0.0, lastWall-firstWall)
	rawExecSpan := PlannedActiveRawSpanSec(bundle, speedup)
	compExecSpan := rawExecSpan / speedup

	totalExecEvents := 0
	idxWLCount, admEv, partEv, fullEv := 0, 0, 0, 0
	if idx != nil {
		totalExecEvents = idx.TotalEvents
		idxWLCount = len(idx.ByWorkloadName)
		admEv = idx.AdmittedEvents
		partEv = idx.PartialEvents
		fullEv = idx.FullEvents
	}

	fmt.Fprintln(w)
	fmt.Fprintln(w, "========================================================================================")
	fmt.Fprintln(w, "  KUEUE-OPTIMIZER TESTRUNNER — SCENARIO & INFRASTRUCTURE DESCRIPTION")
	fmt.Fprintln(w, "========================================================================================")
	fmt.Fprintf(w, "  Scenario Directory        : %s\n", bundle.ScenarioDir)
	fmt.Fprintf(w, "  Input Trace Files         : infra.json (%d events), workflows.json (%d events), execution-time.json (%d events)\n",
		bundle.InfraEventCount, bundle.WorkflowEventCount, totalExecEvents)
	fmt.Fprintf(w, "  Time Compression (--speedup): %gx\n", speedup)

	var fsModeDesc string
	if opts.EnableFairSharing == nil {
		fsModeDesc = "inherited from running chamber (--skip-chamber-deploy)"
	} else {
		strats := opts.FairSharingStrategies
		if len(strats) == 0 {
			strats = schema.DefaultFairSharingPreemptionStrategies
		}
		if *opts.EnableFairSharing {
			fsModeDesc = fmt.Sprintf("enabled (%s)", strings.Join(strats, ", "))
		} else {
			fsModeDesc = "disabled (Classical Preemption)"
		}
		if opts.ReusedChamber {
			fsModeDesc += " [detected from live chamber]"
		} else if opts.ConfigFromScenario {
			fsModeDesc += " [from scenario Configuration]"
		}
	}
	fmt.Fprintf(w, "  Kueue FairSharing Config  : %s\n", fsModeDesc)
	if opts.AdmissionFairSharing != nil && opts.AdmissionFairSharing.Enabled {
		afsSrc := ""
		if opts.ConfigFromScenario {
			afsSrc = " [from scenario Configuration]"
		}
		fmt.Fprintf(w, "  AdmissionFairSharing      : %s%s\n", opts.AdmissionFairSharing.SummaryString(), afsSrc)
	} else if opts.ConfigFromScenario {
		fmt.Fprintln(w, "  AdmissionFairSharing      : disabled [from scenario Configuration]")
	}
	if opts.WaitForPodsReady != nil && (!opts.WaitForPodsReady.Enabled || opts.WaitForPodsReady.Configured) {
		fmt.Fprintf(w, "  WaitForPodsReady Config   : %s\n", opts.WaitForPodsReady.SummaryString())
	}
	if len(opts.Extensions) > 0 {
		var extParts []string
		for _, ext := range opts.Extensions {
			acSet := map[string]bool{}
			for _, n := range ext.AdmissionCheckNames {
				acSet[n] = true
			}
			for n := range ext.AdmissionCheckPolicy.PreserveNames {
				acSet[n] = true
			}
			for n := range ext.AdmissionCheckPolicy.AttachedCheckNames() {
				acSet[n] = true
			}
			acTag := ""
			if len(acSet) > 0 {
				acTag = fmt.Sprintf(" [AdmissionChecks: %s]", strings.Join(sortedMapKeys(acSet), ", "))
			}
			extParts = append(extParts, fmt.Sprintf("%s (%d dep(s), %d CRD(s)%s)", ext.Name, len(ext.DeploymentNames), len(ext.CRDNames), acTag))
		}
		fmt.Fprintf(w, "  Chamber Extensions        : %s\n", strings.Join(extParts, "; "))
	}

	fmt.Fprintln(w)
	fmt.Fprintln(w, "  [1] TEST CASE LENGTH & TIMELINE")
	fmt.Fprintf(w, "      Scenario Start (t0)   : %s\n", bundle.T0ISO)
	if bundle.InitialJumpRawSec > 0 {
		fmt.Fprintf(w, "      First Workload Start  : %s (immediately jumping ahead +%.2fs raw / +%.2fs wall)\n",
			bundle.EffectiveStartISO, bundle.InitialJumpRawSec, bundle.InitialJumpWallSec)
	}
	fmt.Fprintf(w, "      Scenario End (t_end)  : %s\n", bundle.TEndISO)
	fmt.Fprintf(w, "      Total Scraped Span    : %.2fs (%s) -> %.2fs (%s) at %gx\n",
		rawSpan, schema.FormatDurationHMS(rawSpan), compSpan, schema.FormatDurationHMS(compSpan), speedup)
	fmt.Fprintf(w, "      Workflow Arrival Span : +%.2fs .. +%.2fs from test start (window=%.2fs raw / %.2fs wall)\n",
		firstRaw, lastRaw, arrWinRaw, arrWinWall)
	fmt.Fprintf(w, "      Active Execution Span : %.2fs (%s) -> %.2fs (%s) at %gx (test start to last workload completion)\n",
		rawExecSpan, schema.FormatDurationHMS(rawExecSpan), compExecSpan, schema.FormatDurationHMS(compExecSpan), speedup)

	fmt.Fprintln(w)
	fmt.Fprintln(w, "  [2] WORKLOAD EXECUTION TIME INDEX (execution-time.json, indexed before cluster setup)")
	fmt.Fprintf(w, "      Indexed Workloads     : %d workloads (Admitted=%d, PartialExecution=%d, FullExecution=%d)\n",
		idxWLCount, admEv, partEv, fullEv)
	fmt.Fprintf(w, "      Execution Durations   : min=%.1fs, p50=%.1fs, avg=%.1fs, p90=%.1fs, max=%.1fs (at %gx: min=%.2fs .. max=%.2fs)\n",
		durStats.Min, durStats.P50, durStats.Avg, durStats.P90, durStats.Max, speedup, durStats.Min/speedup, durStats.Max/speedup)
	if len(interruptedOnly) > 0 {
		reasonsTally := map[string]int{}
		for _, inf := range interruptedOnly {
			if len(inf.InterruptionReasons) == 0 {
				reasonsTally["Interrupted"]++
			} else {
				for _, r := range inf.InterruptionReasons {
					reasonsTally[r]++
				}
			}
		}
		var rParts []string
		for _, k := range sortedMapKeys(reasonsTally) {
			rParts = append(rParts, fmt.Sprintf("%s=%d", k, reasonsTally[k]))
		}
		var polDesc string
		if bundle.InterruptedDurationOverride != nil {
			polDesc = "explicit true-length override (--interrupted-duration-override)"
		} else if bundle.InterruptedDurationMultiplier != nil {
			polDesc = fmt.Sprintf("CLI multiplier %gx (--interrupted-duration-multiplier)", *bundle.InterruptedDurationMultiplier)
		} else {
			polDesc = fmt.Sprintf("schema trueDurationSeconds / missingDurationMultiplier (default fallback %gx)", schema.DefaultInterruptedDurationMultiplier)
		}
		fmt.Fprintf(w, "      Interrupted Workloads : %d PartialExecution-only [%s] -> replay policy: %s\n",
			len(interruptedOnly), strings.Join(rParts, ", "), polDesc)
	}
	if len(bundle.ScheduledInfraEvents) > 0 {
		kindCounts := map[string]int{}
		for _, ie := range bundle.ScheduledInfraEvents {
			kLbl := firstNonEmpty(ie.ObjectKind, "Infra")
			kindCounts[kLbl]++
		}
		var kindDesc string
		if len(kindCounts) == 1 && kindCounts["Node"] > 0 {
			kindDesc = "Node lifecycle event(s)"
		} else {
			var parts []string
			for _, k := range sortedMapKeys(kindCounts) {
				parts = append(parts, fmt.Sprintf("%s=%d", k, kindCounts[k]))
			}
			kindDesc = fmt.Sprintf("infrastructure lifecycle event(s) (%s)", strings.Join(parts, ", "))
		}
		fmt.Fprintf(w, "      Dynamic Infra Events  : %d post-t0 %s scheduled\n", len(bundle.ScheduledInfraEvents), kindDesc)
	}
}
