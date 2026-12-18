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
	"os"
	"sort"
	"strconv"
	"strings"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func schedulePostT0NonKueuePods(
	pi *parsedInfra,
	scheduledWorkflows []ScheduledWorkflow,
	initialWorkloads []InitialWorkloadPodGroup,
	initialDeployments []InitialDeploymentBootstrap,
	initialPods []InitialPodSpec,
	opts initialBuildOptions,
	suppressedWorkerMKNamesByNS map[string]map[string]bool,
) {
	var podEntries []schema.InitialPodEntry
	if len(pi.PodIncarnations) > 0 {
		podEntries = append(podEntries, pi.PodIncarnations...)
	} else {
		for pKey, ev := range pi.PodNewEvents {
			var delPtr *float64
			if dep, ok := pi.PodDeleteEpochs[pKey]; ok {
				d := dep
				delPtr = &d
			}
			podEntries = append(podEntries, schema.InitialPodEntry{
				Namespace:   pKey.Namespace,
				PodName:     pKey.Name,
				EvEpoch:     ev.Epoch,
				Payload:     ev.Payload,
				DeleteEpoch: delPtr,
			})
		}
	}

	hasAnyEnrichedLinkage := false
	for _, pe := range podEntries {
		if asString(pe.Payload["workloadName"]) != "" || asString(pe.Payload["ownerName"]) != "" {
			hasAnyEnrichedLinkage = true
			break
		}
	}

	kueueWFNamesByNS := map[string]map[string]bool{}
	addWFName := func(ns, name string) {
		if name == "" {
			return
		}
		if kueueWFNamesByNS[ns] == nil {
			kueueWFNamesByNS[ns] = map[string]bool{}
		}
		kueueWFNamesByNS[ns][name] = true
	}
	for _, sw := range scheduledWorkflows {
		addWFName(sw.Namespace, sw.Name)
		addWFName(sw.Namespace, sw.OwnerName())
	}
	for _, iwl := range initialWorkloads {
		addWFName(iwl.Namespace, iwl.OwnerName)
	}
	for _, idep := range initialDeployments {
		addWFName(idep.Namespace, idep.Name)
		addWFName(idep.Namespace, idep.AppliedName)
	}
	for sNS, sNames := range suppressedWorkerMKNamesByNS {
		for sName := range sNames {
			addWFName(sNS, sName)
		}
	}

	kueuePrefixesByNS := map[string][]string{}
	for ns, names := range kueueWFNamesByNS {
		var pfxs []string
		for _, nm := range sortedMapKeys(names) {
			if nm != "" && !(strings.HasPrefix(nm, "h-") && len(nm) == 34) {
				pfxs = append(pfxs, nm+"-")
			}
		}
		kueuePrefixesByNS[ns] = pfxs
	}

	nextSeq := 0
	usedNames := map[string]bool{}
	for _, ie := range pi.ScheduledInfraEvents {
		if ie.Seq >= nextSeq {
			nextSeq = ie.Seq + 1
		}
		if ie.ObjectKind == "Pod" {
			nm := asString(asMap(ie.Manifest["metadata"])["name"])
			if nm == "" {
				nm = ie.Name
			}
			if nm != "" {
				usedNames[nm] = true
			}
		}
	}
	for _, ip := range initialPods {
		nm := asString(asMap(ip.Manifest["metadata"])["name"])
		if nm == "" {
			nm = ip.Name
		}
		if nm != "" {
			usedNames[nm] = true
		}
	}

	sort.SliceStable(podEntries, func(i, j int) bool {
		if podEntries[i].EvEpoch != podEntries[j].EvEpoch {
			return podEntries[i].EvEpoch < podEntries[j].EvEpoch
		}
		if podEntries[i].Namespace != podEntries[j].Namespace {
			return podEntries[i].Namespace < podEntries[j].Namespace
		}
		return podEntries[i].PodName < podEntries[j].PodName
	})

	cutoff := max(opts.windowAnchorEpoch()+opts.InitialWindowSec, opts.EffectiveStartEpoch) + 1e-6
	for _, pe := range podEntries {
		if pe.EvEpoch <= cutoff {
			continue
		}
		pl := pe.Payload
		pMeta := asMap(pl["metadata"])
		pLabels := asMap(pMeta["labels"])
		pOwnerKind := asString(pl["ownerKind"])
		pOwnerName := asString(pl["ownerName"])
		isAgg := isAggregatedUnmanagedPodPayload(pl)
		isKueuePod := !isAgg && (asString(pl["workloadName"]) != "" ||
			asString(pLabels["kueue.x-k8s.io/queue-name"]) != "" ||
			getPodMetaAnnotationOrLabel(pMeta, "kueue.x-k8s.io/pod-group-name") != "" ||
			asString(pLabels["kueue.x-k8s.io/managed"]) == "true")

		if !isAgg && !isKueuePod && pOwnerName != "" && pOwnerKind != "DaemonSet" && pOwnerKind != "StatefulSet" && pOwnerKind != "Node" {
			if kueueWFNamesByNS[pe.Namespace][pOwnerName] {
				isKueuePod = true
			}
		}
		if !isAgg && !isKueuePod {
			nsNames := kueueWFNamesByNS[pe.Namespace]
			if nsNames[pe.PodName] {
				isKueuePod = true
			} else if pOwnerName == "" && !hasAnyEnrichedLinkage {
				for _, pfx := range kueuePrefixesByNS[pe.Namespace] {
					if strings.HasPrefix(pe.PodName, pfx) {
						isKueuePod = true
						break
					}
				}
				if !isKueuePod && len(nsNames) > 0 && strings.HasPrefix(pe.PodName, "h-") && len(pe.PodName) == 34 {
					isKueuePod = true
				}
			}
		}
		if isKueuePod {
			continue
		}
		if pe.DeleteEpoch != nil && *pe.DeleteEpoch <= pe.EvEpoch {
			continue
		}

		_, isInf, execStr := computeCompressedPodDuration(pe.EvEpoch, pe.DeleteEpoch, opts)
		placement := asString(pl["placement"])
		reqs := extractPodResourceRequests(pl)
		k8sPodName := allocateK8sName(pe.PodName, usedNames, "p", true)
		evTSISO := schema.FormatEpochISO(&pe.EvEpoch, true)
		aggCount := 1
		if isAgg {
			aggCount = max(1, asInt(pl["aggregatedPodCount"], 1))
		}
		postNodeTols := tolerationsFromNodeTaints(pi.Nodes[placement])
		pAnns := map[string]string{
			"kueue-optimizer.gke.io/pod-execution-time-seconds": execStr,
			"kueue-optimizer.gke.io/original-name":              pe.PodName,
			"kueue-optimizer.gke.io/original-namespace":         pe.Namespace,
		}
		if isInf {
			pAnns["kueue-optimizer.gke.io/infinite-duration"] = "true"
		}
		if isAgg {
			pAnns["kueue-optimizer.gke.io/aggregated-pod-count"] = strconv.Itoa(aggCount)
		}
		podDoc := buildKWOKPausePodManifest(
			k8sPodName,
			opts.InfraPodsNamespace,
			map[string]string{
				"kueue-optimizer.gke.io/post-t0-infra-pod": "true",
				"kueue-optimizer.gke.io/testrunner":        "true",
			},
			pAnns,
			opts.pauseImg(),
			reqs,
			placement,
			postNodeTols,
		)
		rawOff := max(0.0, pe.EvEpoch-opts.T0Epoch)
		pi.ScheduledInfraEvents = append(pi.ScheduledInfraEvents, ScheduledInfraEvent{
			TargetWallOffsetSec: rawOff / opts.Speedup,
			Seq:                 nextSeq,
			RawOffsetSec:        rawOff,
			RawOffsetFromT0Sec:  rawOff,
			EventTimestamp:      evTSISO,
			EventType:           "New",
			ObjectKind:          "Pod",
			Name:                k8sPodName,
			Namespace:           opts.InfraPodsNamespace,
			Manifest:            podDoc,
		})
		nextSeq++
	}

	sort.SliceStable(pi.ScheduledInfraEvents, func(i, j int) bool {
		if pi.ScheduledInfraEvents[i].TargetWallOffsetSec != pi.ScheduledInfraEvents[j].TargetWallOffsetSec {
			return pi.ScheduledInfraEvents[i].TargetWallOffsetSec < pi.ScheduledInfraEvents[j].TargetWallOffsetSec
		}
		return pi.ScheduledInfraEvents[i].Seq < pi.ScheduledInfraEvents[j].Seq
	})
}

func synthesizeReferencedObjects(
	pi *parsedInfra,
	initialWorkloads []InitialWorkloadPodGroup,
	initialDeployments []InitialDeploymentBootstrap,
	initialPods []InitialPodSpec,
	scheduledWorkflows []ScheduledWorkflow,
	scheduledUpdates []ScheduledWorkflowUpdate,
	infraPodsNamespace string,
) ([]map[string]any, []string, error) {
	referencedNS := map[string]bool{infraPodsNamespace: true}
	for ns := range pi.Namespaces {
		referencedNS[ns] = true
	}
	for lqKey := range pi.LQsByKey {
		referencedNS[lqKey.Namespace] = true
	}
	for lqKey := range pi.PostT0LQKeys {
		referencedNS[lqKey.Namespace] = true
	}
	for _, ie := range pi.ScheduledInfraEvents {
		if ie.Namespace != "" {
			referencedNS[ie.Namespace] = true
		} else if ie.ObjectKind == "Namespace" && ie.Name != "" {
			referencedNS[ie.Name] = true
		}
	}
	for _, iwl := range initialWorkloads {
		referencedNS[iwl.Namespace] = true
	}
	for _, idep := range initialDeployments {
		referencedNS[idep.Namespace] = true
	}
	for _, ipod := range initialPods {
		referencedNS[ipod.Namespace] = true
	}
	for _, sw := range scheduledWorkflows {
		referencedNS[sw.Namespace] = true
	}
	for _, su := range scheduledUpdates {
		referencedNS[su.Namespace] = true
	}

	pi.Namespaces[infraPodsNamespace] = chamber.BuildNamespaceManifest(
		infraPodsNamespace, "kueue-optimizer-testrunner", true, nil,
	)
	for _, nsName := range sortedMapKeys(referencedNS) {
		if !schema.SystemNamespaces[nsName] {
			if _, exists := pi.Namespaces[nsName]; !exists {
				pi.Namespaces[nsName] = chamber.BuildNamespaceManifest(
					nsName, "kueue-optimizer-testrunner", nsName == infraPodsNamespace, nil,
				)
			}
		}
	}

	ensureCohortForCQ := func(cqDoc map[string]any) error {
		if cName := asString(asMap(cqDoc["spec"])["cohortName"]); cName != "" {
			cClean, err := schema.ValidateDNSSubdomain(cName, "ClusterQueue spec.cohortName")
			if err != nil {
				return err
			}
			if _, exists := pi.CohortsByName[cClean]; !exists {
				pi.CohortsByName[cClean] = chamber.BuildCohortManifest(cClean)
			}
		}
		return nil
	}
	for _, cqDoc := range sortedMapValues(pi.CQs) {
		if err := ensureCohortForCQ(cqDoc); err != nil {
			return nil, nil, err
		}
	}
	for _, ie := range pi.ScheduledInfraEvents {
		if ie.ObjectKind == "ClusterQueue" && len(ie.Manifest) > 0 {
			if err := ensureCohortForCQ(ie.Manifest); err != nil {
				return nil, nil, err
			}
		}
	}

	for _, iwl := range initialWorkloads {
		if iwl.PriorityClassName != "" {
			if _, exists := pi.PriorityClassesByName[iwl.PriorityClassName]; !exists {
				prioVal := 0
				if iwl.Priority != nil {
					prioVal = *iwl.Priority
				} else {
					fmt.Fprintf(os.Stderr, "WARNING: WorkloadPriorityClass %q referenced by t0 workload %q not found in infra.json; synthesizing with neutral priority 0\n", iwl.PriorityClassName, iwl.WorkloadName)
				}
				pi.PriorityClassesByName[iwl.PriorityClassName] = chamber.BuildWorkloadPriorityClassManifest(
					iwl.PriorityClassName, prioVal,
				)
			}
		}
		for _, pInit := range iwl.Pods {
			pcRaw := strings.TrimSpace(asString(asMap(pInit.Manifest["spec"])["priorityClassName"]))
			if pcRaw != "" && pcRaw != "system-cluster-critical" && pcRaw != "system-node-critical" {
				pcK8s, err := schema.ValidateDNSSubdomain(pcRaw, "PodSpec priorityClassName")
				if err != nil {
					return nil, nil, err
				}
				if _, exists := pi.K8sPriorityClasses[pcK8s]; !exists {
					fmt.Fprintf(os.Stderr, "WARNING: PriorityClass %q referenced by t0 workload %q not found in infra.json; synthesizing with neutral priority 0\n", pcK8s, iwl.WorkloadName)
					pi.K8sPriorityClasses[pcK8s] = chamber.BuildPriorityClassManifest(pcK8s, 0, false, "")
				}
			}
		}
	}

	for _, idep := range initialDeployments {
		if idep.PriorityClassName != "" {
			if _, exists := pi.PriorityClassesByName[idep.PriorityClassName]; !exists {
				prioVal := 0
				if idep.Priority != nil {
					prioVal = *idep.Priority
				} else {
					fmt.Fprintf(os.Stderr, "WARNING: WorkloadPriorityClass %q referenced by t0 Deployment %q not found in infra.json; synthesizing with neutral priority 0\n", idep.PriorityClassName, idep.Name)
				}
				pi.PriorityClassesByName[idep.PriorityClassName] = chamber.BuildWorkloadPriorityClassManifest(
					idep.PriorityClassName, prioVal,
				)
			}
		}
	}

	type wfEntry struct {
		kind     string
		manifest map[string]any
	}
	var allWFManifests []wfEntry
	for _, sw := range scheduledWorkflows {
		allWFManifests = append(allWFManifests, wfEntry{kind: sw.ObjectKind, manifest: sw.Manifest})
	}
	for _, iwl := range initialWorkloads {
		if iwl.ResubmitItem != nil {
			allWFManifests = append(allWFManifests, wfEntry{kind: iwl.ResubmitItem.ObjectKind, manifest: iwl.ResubmitItem.Manifest})
		}
	}
	for _, idep := range initialDeployments {
		allWFManifests = append(allWFManifests, wfEntry{kind: "Deployment", manifest: idep.Manifest})
	}
	for _, su := range scheduledUpdates {
		allWFManifests = append(allWFManifests, wfEntry{kind: su.ObjectKind, manifest: su.Manifest})
	}

	for _, item := range allWFManifests {
		wMeta := asMap(item.manifest["metadata"])
		wLabels := asMap(wMeta["labels"])
		wAnn := asMap(wMeta["annotations"])
		if pcName := asString(wLabels["kueue.x-k8s.io/priority-class"]); pcName != "" {
			pcClean, err := schema.ValidateDNSSubdomain(pcName, "kueue.x-k8s.io/priority-class")
			if err != nil {
				return nil, nil, err
			}
			if _, exists := pi.PriorityClassesByName[pcClean]; !exists {
				var prioVal *int
				if rawP := wAnn["kueue-optimizer.gke.io/priority"]; rawP != nil {
					if iv, err := strconv.Atoi(strings.TrimSpace(asString(rawP))); err == nil {
						prioVal = &iv
					}
				}
				if prioVal == nil {
					if k8sPC, ok := pi.K8sPriorityClasses[pcClean]; ok {
						iv := asInt(k8sPC["value"], 0)
						prioVal = &iv
					}
				}
				effPrio := 0
				if prioVal != nil {
					effPrio = *prioVal
				} else {
					fmt.Fprintf(os.Stderr, "WARNING: WorkloadPriorityClass %q not found in infra.json; synthesizing with neutral priority 0\n", pcClean)
				}
				pi.PriorityClassesByName[pcClean] = chamber.BuildWorkloadPriorityClassManifest(pcClean, effPrio)
			}
		}

		mKind := asString(item.manifest["kind"])
		if mKind == "" {
			mKind = item.kind
		}
		for _, tpl := range schema.IterWorkflowPodTemplates(item.manifest, mKind) {
			pSp := asMap(tpl.Template["spec"])
			if pSp == nil {
				continue
			}
			if rcRaw := strings.TrimSpace(asString(pSp["runtimeClassName"])); rcRaw != "" {
				rcN, err := schema.ValidateDNSSubdomain(rcRaw, "PodSpec runtimeClassName")
				if err != nil {
					return nil, nil, err
				}
				if _, exists := pi.RuntimeClassesByName[rcN]; !exists {
					rcDoc := chamber.BuildRuntimeClassManifest(rcN, "kwok")
					if ovB := asMap(pSp["overhead"]); len(ovB) > 0 {
						podFixed := map[string]any{}
						for k, v := range ovB {
							podFixed[k] = asString(v)
						}
						rcDoc["overhead"] = map[string]any{"podFixed": podFixed}
					}
					pi.RuntimeClassesByName[rcN] = rcDoc
				}
			}
			if pcK8sRaw := strings.TrimSpace(asString(pSp["priorityClassName"])); pcK8sRaw != "" &&
				pcK8sRaw != "system-cluster-critical" && pcK8sRaw != "system-node-critical" {
				pcK8s, err := schema.ValidateDNSSubdomain(pcK8sRaw, "PodSpec priorityClassName")
				if err != nil {
					return nil, nil, err
				}
				if _, exists := pi.K8sPriorityClasses[pcK8s]; !exists {
					fmt.Fprintf(os.Stderr, "WARNING: PriorityClass %q not found in infra.json; synthesizing with neutral priority 0\n", pcK8s)
					pi.K8sPriorityClasses[pcK8s] = chamber.BuildPriorityClassManifest(pcK8s, 0, false, "")
				}
			}
		}
	}

	var prereqDocs []map[string]any
	appendSorted := func(m map[string]map[string]any) {
		for _, k := range sortedMapKeys(m) {
			prereqDocs = append(prereqDocs, m[k])
		}
	}
	appendSorted(pi.Namespaces)
	appendSorted(pi.RuntimeClassesByName)
	appendSorted(pi.K8sPriorityClasses)
	appendSorted(pi.Topologies)
	appendSorted(pi.FlavorsByName)
	appendSorted(pi.CohortsByName)
	appendSorted(pi.PriorityClassesByName)
	appendSorted(pi.MultiKueueClustersByName)
	appendSorted(pi.MultiKueueConfigsByName)
	appendSorted(pi.AdmissionChecksByName)
	appendSorted(pi.CQs)

	for _, k := range sortedNSNameKeys(pi.LQsByKey) {
		prereqDocs = append(prereqDocs, pi.LQsByKey[k])
	}

	workloadNS := sortedMapKeys(referencedNS)
	if len(workloadNS) == 0 {
		workloadNS = []string{"default"}
	}
	return prereqDocs, workloadNS, nil
}

func shiftScheduledEventOffsets(
	workflows []ScheduledWorkflow,
	infraEvents []ScheduledInfraEvent,
	updates []ScheduledWorkflowUpdate,
	deletions []ScheduledWorkflowDeletion,
	jumpRawSec float64,
	speedup float64,
) {
	for i := range workflows {
		workflows[i].RawOffsetSec = max(0.0, workflows[i].RawOffsetFromT0Sec-jumpRawSec)
		workflows[i].TargetWallOffsetSec = workflows[i].RawOffsetSec / speedup
	}
	for i := range infraEvents {
		infraEvents[i].RawOffsetSec = max(0.0, infraEvents[i].RawOffsetFromT0Sec-jumpRawSec)
		infraEvents[i].TargetWallOffsetSec = infraEvents[i].RawOffsetSec / speedup
	}
	for i := range updates {
		updates[i].RawOffsetSec = max(0.0, updates[i].RawOffsetFromT0Sec-jumpRawSec)
		updates[i].TargetWallOffsetSec = updates[i].RawOffsetSec / speedup
	}
	for i := range deletions {
		deletions[i].RawOffsetSec = max(0.0, deletions[i].RawOffsetFromT0Sec-jumpRawSec)
		deletions[i].TargetWallOffsetSec = deletions[i].RawOffsetSec / speedup
	}
}
