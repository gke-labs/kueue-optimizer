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
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func printOutlineNodesAndInitialUsage(w io.Writer, bundle *ScenarioBundle, ns clusterNodeSummary, iu initialUsageSummary) {
	pgInitPods := 0
	for _, iwl := range bundle.InitialWorkloads {
		pgInitPods += len(iwl.Pods)
	}
	depInitPods := 0
	for _, idep := range bundle.InitialDeployments {
		depInitPods += idep.AdmittedReplicas
	}
	infraUnderlying := 0
	aggSpecCount := 0
	for _, p := range bundle.InitialPods {
		infraUnderlying += p.EffectivePodCount()
		hasAggAnn := false
		if p.Manifest != nil {
			_, hasAggAnn = p.Manifest.Annotations["kueue-optimizer.gke.io/aggregated-pod-count"]
		}
		if p.EffectivePodCount() > 1 || hasAggAnn {
			aggSpecCount++
		}
	}
	totalInitPods := pgInitPods + depInitPods + infraUnderlying
	pct := func(a, b float64) float64 {
		if b > 0 {
			return 100.0 * a / b
		}
		return 0.0
	}
	knownNodes := map[string]bool{}
	for _, nd := range bundle.Nodes {
		if nd != nil {
			knownNodes[nd.Name] = true
		}
	}
	activeNodes := 0
	for n := range iu.podsByNode {
		if n != "<unassigned>" && (len(knownNodes) == 0 || knownNodes[n]) {
			activeNodes++
		}
	}
	idleNodes := max(0, len(bundle.Nodes)-activeNodes)

	fmt.Fprintln(w)
	accelTotStr := ""
	if len(ns.totalAccels) > 0 {
		var parts []string
		for _, rk := range schema.SortedKeys(ns.totalAccels) {
			parts = append(parts, fmt.Sprintf("%d %s", ns.totalAccels[rk], rk))
		}
		accelTotStr = ", " + strings.Join(parts, ", ")
	}
	fmt.Fprintf(w, "  [3] CLUSTER NODES & INITIAL USAGE AT START (%d Nodes: %s CPU, %sGi Memory, %d Pods%s)\n",
		len(bundle.Nodes), fmtCompactFloat(ns.totalCPU), fmtCompactFloat(ns.totalMemGi), ns.totalPods, accelTotStr)
	if len(ns.groups) > 0 {
		fmt.Fprintf(w, "      %-8s  %-16s  %5s  %-30s  %-28s  %s\n",
			"ROLE", "NODE TYPE", "NODES", "PER-NODE CAPACITY", "POOL TOTAL CAPACITY", "NODE LABELS / SELECTORS")
		fmt.Fprintf(w, "      %-8s  %-16s  %5s  %-30s  %-28s  %s\n",
			strings.Repeat("-", 8), strings.Repeat("-", 16), strings.Repeat("-", 5),
			strings.Repeat("-", 30), strings.Repeat("-", 28), strings.Repeat("-", 26))
		for _, grp := range ns.groups {
			perNode := fmt.Sprintf("%s CPU, %s Mem, %s pods", grp.cpuStr, grp.memStr, grp.podsStr)
			if grp.accelStr != "-" {
				perNode += ", " + grp.accelStr
			}
			totPool := fmt.Sprintf("%s CPU, %sGi Mem, %d pods", fmtCompactFloat(float64(grp.count)*grp.cpuVal), fmtCompactFloat(float64(grp.count)*grp.memVal), grp.count*grp.podsVal)
			namesPreview := strings.Join(grp.nodeNames, ", ")
			if grp.count > 2 {
				namesPreview = grp.nodeNames[0] + ".." + grp.nodeNames[len(grp.nodeNames)-1]
			}
			fmt.Fprintf(w, "      %-8s  %-16s  %5d  %-30s  %-28s  %s (%s)\n",
				grp.role, grp.nodeType, grp.count, perNode, totPool, grp.selectors, namesPreview)
		}
	} else {
		fmt.Fprintln(w, "      No nodes recorded in infra.json")
	}

	fmt.Fprintln(w)
	expiredNote := ""
	if bundle.ExpiredInitialPodsCount > 0 {
		expiredNote = fmt.Sprintf(" (+ %d pod(s) from t0 already finished before +%.2fs jump)", bundle.ExpiredInitialPodsCount, bundle.InitialJumpRawSec)
	}
	aggSuffix := ""
	if aggSpecCount > 0 {
		aggSuffix = fmt.Sprintf(" [%d per-node aggregate(s)]", aggSpecCount)
	}
	if len(bundle.InitialWorkloads) > 0 || len(bundle.InitialDeployments) > 0 {
		var bp []string
		if len(bundle.InitialWorkloads) > 0 {
			bp = append(bp, fmt.Sprintf("%d pre-admitted Kueue PodGroup workload(s) [%d pod(s)]", len(bundle.InitialWorkloads), pgInitPods))
		}
		if len(bundle.InitialDeployments) > 0 {
			bp = append(bp, fmt.Sprintf("%d pre-admitted Deployment(s) [%d pod(s)]", len(bundle.InitialDeployments), depInitPods))
		}
		bp = append(bp, fmt.Sprintf("%d non-Kueue pod(s)%s in '%s'", infraUnderlying, aggSuffix, bundle.InfraPodsNamespace))
		fmt.Fprintf(w, "      Initial Usage at Start: %d running pod(s) (%s) across %d/%d active node(s) (%d idle)%s\n",
			totalInitPods, strings.Join(bp, " + "), activeNodes, len(bundle.Nodes), idleNodes, expiredNote)
	} else {
		fmt.Fprintf(w, "      Initial Usage at Start: %d running pod(s)%s in Kueue-excluded namespace '%s' (kueue.x-k8s.io/exclude=true) across %d/%d active node(s) (%d idle)%s\n",
			infraUnderlying, aggSuffix, bundle.InfraPodsNamespace, activeNodes, len(bundle.Nodes), idleNodes, expiredNote)
	}

	accelLoadStr := ""
	if len(ns.totalAccels) > 0 {
		var parts []string
		for _, rk := range schema.SortedKeys(ns.totalAccels) {
			totAcc := ns.totalAccels[rk]
			usedAcc := iu.accelsUsed[rk]
			parts = append(parts, fmt.Sprintf("%s=%d/%d (%.1f%%)", rk, usedAcc, totAcc, pct(float64(usedAcc), float64(totAcc))))
		}
		accelLoadStr = ", " + strings.Join(parts, ", ")
	}
	fmt.Fprintf(w, "      Initial Resource Load : CPU=%s/%s cores (%.1f%%), Memory=%s/%sGi (%.1f%%), Pods=%d/%d (%.1f%%)%s\n",
		fmtCompactFloat(iu.cpuUsed), fmtCompactFloat(ns.totalCPU), pct(iu.cpuUsed, ns.totalCPU),
		fmtCompactFloat(iu.memUsedGi), fmtCompactFloat(ns.totalMemGi), pct(iu.memUsedGi, ns.totalMemGi),
		totalInitPods, ns.totalPods, pct(float64(totalInitPods), float64(ns.totalPods)), accelLoadStr)

	if totalInitPods > 0 {
		finStr := "0 finite"
		if len(iu.finiteDurs) > 0 {
			minF, maxF := iu.finiteDurs[0], iu.finiteDurs[0]
			for _, d := range iu.finiteDurs[1:] {
				if d < minF {
					minF = d
				}
				if d > maxF {
					maxF = d
				}
			}
			finStr = fmt.Sprintf("%d finite (remaining %.1fs .. %.1fs)", len(iu.finiteDurs), minF, maxF)
		}
		fmt.Fprintf(w, "      Initial Pod Lifetimes : %s, %d infinite/super-long\n", finStr, iu.infiniteCount)
		sortedNodes := schema.SortedKeys(iu.podsByNode)
		for i, nName := range sortedNodes {
			if i >= 8 {
				fmt.Fprintf(w, "        - ... and %d more node(s) with initial pods\n", len(sortedNodes)-8)
				break
			}
			npods := iu.podsByNode[nName]
			nCPU, nMem, nCnt := 0.0, 0.0, 0
			for _, p := range npods {
				nCPU += schema.ParseK8sQuantity(p.ResourceRequest["cpu"], "cpu")
				nMem += schema.ParseK8sQuantity(p.ResourceRequest["memory"], "memory")
				nCnt += p.EffectivePodCount()
			}
			fmt.Fprintf(w, "        - %s: %d pod(s) requesting %s CPU, %sGi Memory\n", nName, nCnt, fmtCompactFloat(nCPU), fmtCompactFloat(nMem))
		}
	}
}

func printOutlineQueuesSection(
	w io.Writer,
	cqDocs []*kueuev1beta2.ClusterQueue,
	lqDocs []*kueuev1beta2.LocalQueue,
	rfDocs []*kueuev1beta2.ResourceFlavor,
	topoDocs []*kueuev1beta2.Topology,
	cohortDocs []*kueuev1beta2.Cohort,
	ql queueLoadSummary,
) {
	fmt.Fprintln(w)
	fmt.Fprintf(w, "  [4] KUEUE QUEUES — QUOTA, PREEMPTION, FAIR SHARING & RECLAIM SETTINGS (%d ClusterQueue(s), %d LocalQueue(s), %d ResourceFlavor(s))\n",
		len(cqDocs), len(lqDocs), len(rfDocs))
	if len(rfDocs) > 0 {
		var parts []string
		for _, rf := range rfDocs {
			if rf == nil {
				continue
			}
			rfName := firstNonEmpty(rf.Name, "?")
			rfLabels := rf.Spec.NodeLabels
			rfTopo := ""
			if rf.Spec.TopologyName != nil {
				rfTopo = string(*rf.Spec.TopologyName)
			}
			var lParts []string
			for _, k := range schema.SortedKeys(rfLabels) {
				lParts = append(lParts, k+"="+rfLabels[k])
			}
			lblS := "any"
			if len(lParts) > 0 {
				lblS = strings.Join(lParts, ",")
			}
			if rfTopo != "" {
				lblS += ", topology=" + rfTopo
			}
			parts = append(parts, fmt.Sprintf("%s[%s]", rfName, lblS))
		}
		fmt.Fprintf(w, "      ResourceFlavors       : %s\n", strings.Join(parts, ", "))
	}
	if len(topoDocs) > 0 {
		var parts []string
		for _, t := range topoDocs {
			if t == nil {
				continue
			}
			tName := firstNonEmpty(t.Name, "?")
			parts = append(parts, fmt.Sprintf("%s[levels=%s]", tName, strings.Join(extractTopologyLevels(t), "->")))
		}
		fmt.Fprintf(w, "      Topologies            : %s\n", strings.Join(parts, ", "))
	}
	if len(cohortDocs) > 0 {
		var parts []string
		for _, ch := range cohortDocs {
			if ch == nil {
				continue
			}
			chName := firstNonEmpty(ch.Name, "?")
			var qParts []string
			for _, rg := range ch.Spec.ResourceGroups {
				for _, flv := range rg.Flavors {
					for _, res := range flv.Resources {
						qParts = append(qParts, fmt.Sprintf("%s=%s", res.Name, res.NominalQuota.String()))
					}
				}
			}
			if len(qParts) > 0 {
				parts = append(parts, fmt.Sprintf("%s[nominalQuota: %s]", chName, strings.Join(qParts, ", ")))
			} else {
				parts = append(parts, chName)
			}
		}
		fmt.Fprintf(w, "      Cohorts               : %s\n", strings.Join(parts, ", "))
	}

	if len(cqDocs) > 0 {
		fmt.Fprintf(w, "      %-15s  %-14s  %-14s  %-14s  %-52s  %s\n",
			"CLUSTER QUEUE", "COHORT", "STRATEGY", "FAIR SHARING", "PREEMPTION (WITHIN / RECLAIM / BORROW)", "LOCAL QUEUES")
		fmt.Fprintf(w, "      %-15s  %-14s  %-14s  %-14s  %-52s  %s\n",
			strings.Repeat("-", 15), strings.Repeat("-", 14), strings.Repeat("-", 14),
			strings.Repeat("-", 14), strings.Repeat("-", 52), strings.Repeat("-", 20))
		for _, cq := range cqDocs {
			if cq == nil {
				continue
			}
			cqName := firstNonEmpty(cq.Name, "?")
			cohort := firstNonEmpty(string(cq.Spec.CohortName), "-")
			strategy := firstNonEmpty(string(cq.Spec.QueueingStrategy), "BestEffortFIFO")
			if cq.Spec.StopPolicy != nil {
				if stopPol := firstNonEmpty(string(*cq.Spec.StopPolicy), "None"); stopPol != "None" {
					strategy = fmt.Sprintf("%s(stop=%s)", strategy, stopPol)
				}
			}
			fsStr := "none"
			if cq.Spec.FairSharing != nil && cq.Spec.FairSharing.Weight != nil {
				fsStr = fmt.Sprintf("weight=%s", cq.Spec.FairSharing.Weight.String())
			}
			withinCQ, reclaimCoh, borrowPol := "Never", "Never", "Never"
			if preempt := cq.Spec.Preemption; preempt != nil {
				withinCQ = firstNonEmpty(string(preempt.WithinClusterQueue), "Never")
				reclaimCoh = firstNonEmpty(string(preempt.ReclaimWithinCohort), "Never")
				if borrowObj := preempt.BorrowWithinCohort; borrowObj != nil {
					borrowPol = firstNonEmpty(string(borrowObj.Policy), "Never")
					if borrowObj.MaxPriorityThreshold != nil {
						borrowPol += fmt.Sprintf("(maxPrio=%d)", *borrowObj.MaxPriorityThreshold)
					}
				}
			}
			preemptStr := fmt.Sprintf("within=%s, reclaim=%s, borrow=%s", withinCQ, reclaimCoh, borrowPol)
			mappedLQs := "-"
			if lqs := ql.lqsForCQ[cqName]; len(lqs) > 0 {
				mappedLQs = strings.Join(lqs, ", ")
			}
			fmt.Fprintf(w, "      %-15s  %-14s  %-14s  %-14s  %-52s  %s\n",
				cqName, cohort, strategy, fsStr, preemptStr, mappedLQs)

			fungStr := ""
			if fung := cq.Spec.FlavorFungibility; fung != nil && (fung.WhenCanBorrow != "" || fung.WhenCanPreempt != "" || fung.Preference != nil) {
				fungStr = fmt.Sprintf(" | flavorFungibility(borrow=%s, preempt=%s)",
					firstNonEmpty(string(fung.WhenCanBorrow), "MayStopSearch"),
					firstNonEmpty(string(fung.WhenCanPreempt), "TryNextFlavor"))
			}
			for rgIdx, rg := range cq.Spec.ResourceGroups {
				cov := make([]string, len(rg.CoveredResources))
				for i, x := range rg.CoveredResources {
					cov[i] = string(x)
				}
				covered := strings.Join(cov, ",")
				for _, flv := range rg.Flavors {
					flvName := firstNonEmpty(string(flv.Name), "default")
					var qParts []string
					for _, res := range flv.Resources {
						nom := res.NominalQuota.String()
						var extras []string
						if res.BorrowingLimit != nil {
							extras = append(extras, fmt.Sprintf("borrowLimit=%s", res.BorrowingLimit.String()))
						}
						if res.LendingLimit != nil {
							extras = append(extras, fmt.Sprintf("lendLimit=%s", res.LendingLimit.String()))
						}
						extraS := ""
						if len(extras) > 0 {
							extraS = " [" + strings.Join(extras, ", ") + "]"
						}
						qParts = append(qParts, fmt.Sprintf("%s: nominal=%s%s", res.Name, nom, extraS))
					}
					suffix := ""
					if rgIdx == 0 {
						suffix = fungStr
					}
					fmt.Fprintf(w, "        -> flavor='%s' (covered=[%s]): %s%s\n",
						flvName, covered, strings.Join(qParts, ", "), suffix)
				}
			}
			if wSt := ql.wfStatsByCQ[cqName]; wSt != nil {
				fmt.Fprintf(w, "        -> scenario load: %d workflow(s), %d pod(s), total demand=%s CPU, %sGi Memory\n",
					wSt.workflows, wSt.pods, fmtCompactFloat(wSt.cpu), fmtCompactFloat(wSt.memGi))
			}
		}
	} else {
		fmt.Fprintln(w, "      No ClusterQueues recorded in infra.json")
	}
}

func printOutlineWorkflowsSection(w io.Writer, bundle *ScenarioBundle, ql queueLoadSummary) {
	fmt.Fprintln(w)
	formatCounts := func(m map[string]int) string {
		if len(m) == 0 {
			return "none"
		}
		var parts []string
		for _, k := range schema.SortedKeys(m) {
			parts = append(parts, fmt.Sprintf("%s=%d", k, m[k]))
		}
		return strings.Join(parts, ", ")
	}
	fmt.Fprintf(w, "  [5] WORKFLOWS TO CREATE (%d top-level NotAdmitted workflows, %d total pods, %s CPU, %sGi Memory)\n",
		len(bundle.ScheduledWorkflows), ql.totalWFPods, fmtCompactFloat(ql.totalWFCPU), fmtCompactFloat(ql.totalWFMemGi))
	fmt.Fprintf(w, "      By Resource Kind      : %s\n", formatCounts(ql.wfCountsByKind))
	fmt.Fprintf(w, "      By Trigger Reason     : %s\n", formatCounts(ql.wfCountsByReas))
	if len(bundle.ScheduledWorkflowUpdates) > 0 {
		fmt.Fprintf(w, "      Scheduled Updates     : %d Deployment spec update event(s)\n", len(bundle.ScheduledWorkflowUpdates))
	}
	if len(bundle.ScheduledWorkflowDeletions) > 0 {
		fmt.Fprintf(w, "      Scheduled Deletions   : %d workflow deletion event(s)\n", len(bundle.ScheduledWorkflowDeletions))
	}
	fmt.Fprintf(w, "      Skipped Workflows     : %d already-admitted at t0, %d controller-managed child object(s)\n",
		len(bundle.SkippedAlreadyAdmittedWorkflows), bundle.SkippedChildWorkflows)
	for _, msg := range bundle.MissingDurationWarnings {
		fmt.Fprintf(w, "      WARNING (Durations)   : %s\n", msg)
	}
	fmt.Fprintln(w, "========================================================================================")
}

type dryRunAttachRule struct {
	Name          string   `json:"name"`
	ClusterQueues []string `json:"clusterQueues,omitempty"`
	OnFlavors     []string `json:"onFlavors,omitempty"`
}

type dryRunExtensionDoc struct {
	Name                  string             `json:"name"`
	Source                string             `json:"source"`
	CRDs                  []string           `json:"crds"`
	AdmissionChecks       []string           `json:"admissionChecks"`
	Deployments           []string           `json:"deployments"`
	AttachToClusterQueues []dryRunAttachRule `json:"attachToClusterQueues"`
	MetricsTargets        []string           `json:"metricsTargets"`
	BootstrapManifests    int                `json:"bootstrapManifests,omitempty"`
}

func nonNilStrings(s []string) []string {
	if s == nil {
		return []string{}
	}
	return s
}

func runtimeObjsToPrettyYAML[T runtime.Object](objs []T, keepStatus bool) string {
	if len(objs) == 0 {
		return ""
	}
	parts := make([]string, 0, len(objs))
	for _, obj := range objs {
		u, err := schema.ObjectToUnstructuredForSSA(obj, keepStatus)
		if err != nil || u == nil {
			continue
		}
		parts = append(parts, schema.ToCleanYAML(u.Object))
	}
	if len(parts) == 0 {
		return ""
	}
	return strings.Join(parts, "\n---\n") + "\n"
}

// PrintDryRunOutput prints the full dry-run scenario outline and sample YAML manifests for a single-cluster run.
func PrintDryRunOutput(
	w io.Writer,
	bundle *ScenarioBundle,
	outlineOpts ScenarioOutlineOptions,
	scrapeInterval string,
	autoScrapePlannedSec *float64,
	dryRunLimit int,
) {
	PrintScenarioOutline(w, bundle, outlineOpts)
	announceAutoScrape(w, scrapeInterval, autoScrapePlannedSec, false)

	limit := dryRunLimit
	sliceEnd := func(total int) int {
		if limit > 0 && limit < total {
			return limit
		}
		return total
	}

	if len(outlineOpts.Extensions) > 0 {
		extDocs := make([]dryRunExtensionDoc, 0, len(outlineOpts.Extensions))
		for _, ext := range outlineOpts.Extensions {
			attachDocs := make([]dryRunAttachRule, 0, len(ext.AdmissionCheckPolicy.AttachRules))
			for _, r := range ext.AdmissionCheckPolicy.AttachRules {
				attachDocs = append(attachDocs, dryRunAttachRule{
					Name:          r.Name,
					ClusterQueues: r.ClusterQueues,
					OnFlavors:     r.OnFlavors,
				})
			}
			mTargets := make([]string, 0, len(ext.MetricsTargets))
			for _, m := range ext.MetricsTargets {
				mTargets = append(mTargets, fmt.Sprintf("%s:%d%s", m.Service, m.Port, m.Path))
			}
			extDocs = append(extDocs, dryRunExtensionDoc{
				Name:                  ext.Name,
				Source:                ext.SourcePath,
				CRDs:                  nonNilStrings(ext.CRDNames),
				AdmissionChecks:       nonNilStrings(ext.AdmissionCheckNames),
				Deployments:           nonNilStrings(ext.DeploymentNames),
				AttachToClusterQueues: attachDocs,
				MetricsTargets:        mTargets,
				BootstrapManifests:    len(ext.BootstrapManifestDocs),
			})
		}
		fmt.Fprintln(w, "# === Chamber Extensions ===")
		fmt.Fprint(w, schema.ObjToPrettyYAML(extDocs))
		fmt.Fprintln(w, "---")
	}

	if bundle.KueueConfiguration != nil {
		fmt.Fprintln(w, "# === Kueue Controller Configuration (from scenario infra.json) ===")
		fmt.Fprint(w, schema.ObjToPrettyYAML(bundle.KueueConfiguration.RawDoc))
		fmt.Fprintln(w, "---")
	}

	sampleNodes := bundle.Nodes[:sliceEnd(len(bundle.Nodes))]
	fmt.Fprintf(w, "# === KWOK Nodes (showing %d of %d) ===\n", len(sampleNodes), len(bundle.Nodes))
	fmt.Fprint(w, runtimeObjsToPrettyYAML(sampleNodes, true))
	fmt.Fprintln(w, "---\n# === Namespaces, ResourceFlavors, Topologies, ClusterQueues, LocalQueues ===")
	fmt.Fprint(w, runtimeObjsToPrettyYAML(bundle.PrereqAndQueueDocs, false))

	if len(bundle.InitialDeployments) > 0 {
		sampleDeps := bundle.InitialDeployments[:sliceEnd(len(bundle.InitialDeployments))]
		docs := make([]*appsv1.Deployment, len(sampleDeps))
		for i, d := range sampleDeps {
			docs[i] = d.Manifest
		}
		fmt.Fprintf(w, "---\n# === Initial Pre-Admitted Deployments at t0 (showing %d of %d) ===\n", len(sampleDeps), len(bundle.InitialDeployments))
		fmt.Fprint(w, runtimeObjsToPrettyYAML(docs, false))
	}
	if len(bundle.InitialWorkloads) > 0 {
		sampleIWLs := bundle.InitialWorkloads[:sliceEnd(len(bundle.InitialWorkloads))]
		docs := make([]*kueuev1beta2.Workload, len(sampleIWLs))
		for i, iwl := range sampleIWLs {
			var wl *kueuev1beta2.Workload
			if iwl.WorkloadManifest != nil {
				wl = iwl.WorkloadManifest.DeepCopy()
			} else {
				wl = &kueuev1beta2.Workload{}
			}
			wl.Status = *iwl.WorkloadStatus.DeepCopy()
			docs[i] = wl
		}
		fmt.Fprintf(w, "---\n# === Initial Pre-Admitted Kueue PodGroup Workloads at t0 (showing %d of %d) ===\n", len(sampleIWLs), len(bundle.InitialWorkloads))
		fmt.Fprint(w, runtimeObjsToPrettyYAML(docs, true))
	}
	if len(bundle.InitialPods) > 0 {
		samplePods := bundle.InitialPods[:sliceEnd(len(bundle.InitialPods))]
		docs := make([]*corev1.Pod, len(samplePods))
		for i, p := range samplePods {
			docs[i] = p.Manifest
		}
		fmt.Fprintf(w, "---\n# === Initial Non-Kueue Running Pods at t0 (showing %d of %d) ===\n", len(samplePods), len(bundle.InitialPods))
		fmt.Fprint(w, runtimeObjsToPrettyYAML(docs, false))
	}
	sampleWFs := bundle.ScheduledWorkflows[:sliceEnd(len(bundle.ScheduledWorkflows))]
	wfDocs := make([]*unstructured.Unstructured, len(sampleWFs))
	for i, sw := range sampleWFs {
		wfDocs[i] = sw.Manifest
	}
	fmt.Fprintf(w, "---\n# === Scheduled Workflows (showing %d of %d) ===\n", len(sampleWFs), len(bundle.ScheduledWorkflows))
	fmt.Fprint(w, runtimeObjsToPrettyYAML(wfDocs, true))
}

func announceAutoScrape(w io.Writer, scrapeInterval string, plannedSec *float64, isMultiKueue bool) {
	if plannedSec == nil || w == nil {
		return
	}
	replayDesc := "the replay"
	if isMultiKueue {
		replayDesc = "the MultiKueue replay"
	}
	fmt.Fprintf(w,
		"==> Prometheus scrape interval: %s (auto-selected: %s is planned to last %.0fs, which is at most %.0fs; pass --scrape-interval to override)\n",
		scrapeInterval, replayDesc, *plannedSec, ShortRunMaxPlannedSec,
	)
}
