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

	corev1 "k8s.io/api/core/v1"
	nodev1 "k8s.io/api/node/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"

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
) error {
	var podEntries []schema.ScrapedPodEntry
	if len(pi.PodIncarnations) > 0 {
		podEntries = append(podEntries, pi.PodIncarnations...)
	} else {
		for pKey, ev := range pi.PodNewEvents {
			var delPtr *float64
			if dep, ok := pi.PodDeleteEpochs[pKey]; ok {
				d := dep
				delPtr = &d
			}
			podEntries = append(podEntries, schema.ScrapedPodEntry{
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
		if pe.Payload != nil && (pe.Payload.WorkloadName != "" || pe.Payload.OwnerName != "") {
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
		for _, nm := range schema.SortedKeys(names) {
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
			var nm string
			if ie.Manifest != nil {
				nm = ie.Manifest.GetName()
			}
			if nm == "" {
				nm = ie.Name
			}
			if nm != "" {
				usedNames[nm] = true
			}
		}
	}
	for _, ip := range initialPods {
		var nm string
		if ip.Manifest != nil {
			nm = ip.Manifest.Name
		}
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
		var pOwnerKind, pOwnerName, pWorkloadName, placement string
		var pLabels, pMetaAnns map[string]string
		if pl != nil {
			pOwnerKind = pl.OwnerKind
			pOwnerName = pl.OwnerName
			pWorkloadName = pl.WorkloadName
			placement = pl.Placement
			if pl.Metadata != nil {
				pLabels = pl.Metadata.Labels
				pMetaAnns = pl.Metadata.Annotations
			}
		}
		isAgg := isAggregatedUnmanagedPodPayload(pl)
		isKueuePod := !isAgg && (pWorkloadName != "" ||
			pLabels["kueue.x-k8s.io/queue-name"] != "" ||
			firstNonEmpty(strings.TrimSpace(pMetaAnns["kueue.x-k8s.io/pod-group-name"]), strings.TrimSpace(pLabels["kueue.x-k8s.io/pod-group-name"])) != "" ||
			pLabels["kueue.x-k8s.io/managed"] == "true")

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
		reqs := extractPodResourceRequests(pl)
		k8sPodName := allocateK8sName(pe.PodName, usedNames, "p", true)
		evTSISO := schema.FormatEpochISO(&pe.EvEpoch, true)
		aggCount := 1
		if cnt, ok := aggregatedPodCount(pl); ok {
			aggCount = max(1, cnt)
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
		podManifest, err := schema.ObjectToUnstructuredForSSA(podDoc, false)
		if err != nil {
			return fmt.Errorf("convert post-t0 pod %s/%s to unstructured: %w", opts.InfraPodsNamespace, k8sPodName, err)
		}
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
			Manifest:            podManifest,
		})
		nextSeq++
	}

	sort.SliceStable(pi.ScheduledInfraEvents, func(i, j int) bool {
		if pi.ScheduledInfraEvents[i].TargetWallOffsetSec != pi.ScheduledInfraEvents[j].TargetWallOffsetSec {
			return pi.ScheduledInfraEvents[i].TargetWallOffsetSec < pi.ScheduledInfraEvents[j].TargetWallOffsetSec
		}
		return pi.ScheduledInfraEvents[i].Seq < pi.ScheduledInfraEvents[j].Seq
	})
	return nil
}

func synthesizeReferencedObjects(
	pi *parsedInfra,
	initialWorkloads []InitialWorkloadPodGroup,
	initialDeployments []InitialDeploymentBootstrap,
	initialPods []InitialPodSpec,
	scheduledWorkflows []ScheduledWorkflow,
	scheduledUpdates []ScheduledWorkflowUpdate,
	infraPodsNamespace string,
) ([]runtime.Object, []string, error) {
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
	for _, nsName := range schema.SortedKeys(referencedNS) {
		if !schema.SystemNamespaces[nsName] {
			if _, exists := pi.Namespaces[nsName]; !exists {
				pi.Namespaces[nsName] = chamber.BuildNamespaceManifest(
					nsName, "kueue-optimizer-testrunner", nsName == infraPodsNamespace, nil,
				)
			}
		}
	}

	ensureCohortName := func(cName string) error {
		if cName == "" {
			return nil
		}
		cClean, err := schema.ValidateDNSSubdomain(cName, "ClusterQueue spec.cohortName")
		if err != nil {
			return err
		}
		if _, exists := pi.CohortsByName[cClean]; !exists {
			pi.CohortsByName[cClean] = chamber.BuildCohortManifest(cClean)
		}
		return nil
	}
	for _, cqDoc := range sortedMapValues(pi.CQs) {
		if cqDoc == nil {
			continue
		}
		if err := ensureCohortName(string(cqDoc.Spec.CohortName)); err != nil {
			return nil, nil, err
		}
	}
	for _, ie := range pi.ScheduledInfraEvents {
		if ie.ObjectKind == "ClusterQueue" && ie.Manifest != nil && len(ie.Manifest.Object) > 0 {
			cName, _, _ := unstructured.NestedString(ie.Manifest.Object, "spec", "cohortName")
			if err := ensureCohortName(cName); err != nil {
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
			if pInit.Manifest == nil {
				continue
			}
			pcRaw := strings.TrimSpace(pInit.Manifest.Spec.PriorityClassName)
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

	ensureWPCFromMeta := func(labels, anns map[string]string) error {
		if pcName := labels["kueue.x-k8s.io/priority-class"]; pcName != "" {
			pcClean, err := schema.ValidateDNSSubdomain(pcName, "kueue.x-k8s.io/priority-class")
			if err != nil {
				return err
			}
			if _, exists := pi.PriorityClassesByName[pcClean]; !exists {
				var prioVal *int
				if rawP := strings.TrimSpace(anns["kueue-optimizer.gke.io/priority"]); rawP != "" {
					if iv, err := strconv.Atoi(rawP); err == nil {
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
		return nil
	}
	ensureK8sPC := func(pcK8sRaw string) error {
		pcK8sRaw = strings.TrimSpace(pcK8sRaw)
		if pcK8sRaw == "" || pcK8sRaw == "system-cluster-critical" || pcK8sRaw == "system-node-critical" {
			return nil
		}
		pcK8s, err := schema.ValidateDNSSubdomain(pcK8sRaw, "PodSpec priorityClassName")
		if err != nil {
			return err
		}
		if _, exists := pi.K8sPriorityClasses[pcK8s]; !exists {
			fmt.Fprintf(os.Stderr, "WARNING: PriorityClass %q not found in infra.json; synthesizing with neutral priority 0\n", pcK8s)
			pi.K8sPriorityClasses[pcK8s] = chamber.BuildPriorityClassManifest(pcK8s, 0, false, "")
		}
		return nil
	}
	ensureRuntimeClass := func(rcRaw string, loadOverhead func() (corev1.ResourceList, error)) error {
		rcRaw = strings.TrimSpace(rcRaw)
		if rcRaw == "" {
			return nil
		}
		rcN, err := schema.ValidateDNSSubdomain(rcRaw, "PodSpec runtimeClassName")
		if err != nil {
			return err
		}
		if _, exists := pi.RuntimeClassesByName[rcN]; !exists {
			rcDoc := chamber.BuildRuntimeClassManifest(rcN, "kwok")
			if loadOverhead != nil {
				overhead, err := loadOverhead()
				if err != nil {
					return err
				}
				if len(overhead) > 0 {
					rcDoc.Overhead = &nodev1.Overhead{PodFixed: overhead}
				}
			}
			pi.RuntimeClassesByName[rcN] = rcDoc
		}
		return nil
	}
	inspectUnstructuredWF := func(kind string, manifest *unstructured.Unstructured) error {
		if manifest == nil || manifest.Object == nil {
			return nil
		}
		if err := ensureWPCFromMeta(
			unstructuredMetaStringMap(manifest, "labels"),
			unstructuredMetaStringMap(manifest, "annotations"),
		); err != nil {
			return err
		}
		mKind := manifest.GetKind()
		if mKind == "" {
			mKind = kind
		}
		for _, tpl := range schema.IterWorkflowPodTemplates(manifest.Object, mKind) {
			pSp := schema.AsMap(tpl.Template["spec"])
			if pSp == nil {
				continue
			}
			if rcRaw := schema.FormatScalar(pSp["runtimeClassName"]); strings.TrimSpace(rcRaw) != "" {
				if err := ensureRuntimeClass(rcRaw, func() (corev1.ResourceList, error) {
					ovB := schema.AsMap(pSp["overhead"])
					if len(ovB) == 0 {
						return nil, nil
					}
					podFixed := make(corev1.ResourceList, len(ovB))
					for k, v := range ovB {
						rawQ := schema.FormatScalar(v)
						qty, err := resource.ParseQuantity(rawQ)
						if err != nil {
							return nil, fmt.Errorf("parse PodSpec overhead %q=%q: %w", k, rawQ, err)
						}
						podFixed[corev1.ResourceName(k)] = qty
					}
					return podFixed, nil
				}); err != nil {
					return err
				}
			}
			if err := ensureK8sPC(schema.FormatScalar(pSp["priorityClassName"])); err != nil {
				return err
			}
		}
		return nil
	}

	for _, sw := range scheduledWorkflows {
		if err := inspectUnstructuredWF(sw.ObjectKind, sw.Manifest); err != nil {
			return nil, nil, err
		}
	}
	for _, iwl := range initialWorkloads {
		if iwl.ResubmitItem != nil {
			if err := inspectUnstructuredWF(iwl.ResubmitItem.ObjectKind, iwl.ResubmitItem.Manifest); err != nil {
				return nil, nil, err
			}
		}
	}
	for _, idep := range initialDeployments {
		if idep.Manifest == nil {
			continue
		}
		if err := ensureWPCFromMeta(idep.Manifest.Labels, idep.Manifest.Annotations); err != nil {
			return nil, nil, err
		}
		pSpec := &idep.Manifest.Spec.Template.Spec
		if pSpec.RuntimeClassName != nil {
			if err := ensureRuntimeClass(*pSpec.RuntimeClassName, func() (corev1.ResourceList, error) {
				if len(pSpec.Overhead) == 0 {
					return nil, nil
				}
				return pSpec.Overhead.DeepCopy(), nil
			}); err != nil {
				return nil, nil, err
			}
		}
		if err := ensureK8sPC(pSpec.PriorityClassName); err != nil {
			return nil, nil, err
		}
	}
	for _, su := range scheduledUpdates {
		if err := inspectUnstructuredWF(su.ObjectKind, su.Manifest); err != nil {
			return nil, nil, err
		}
	}

	var prereqDocs []runtime.Object
	prereqDocs = appendSortedRuntimeObjects(prereqDocs, pi.Namespaces)
	prereqDocs = appendSortedRuntimeObjects(prereqDocs, pi.RuntimeClassesByName)
	prereqDocs = appendSortedRuntimeObjects(prereqDocs, pi.K8sPriorityClasses)
	prereqDocs = appendSortedRuntimeObjects(prereqDocs, pi.Topologies)
	prereqDocs = appendSortedRuntimeObjects(prereqDocs, pi.FlavorsByName)
	prereqDocs = appendSortedRuntimeObjects(prereqDocs, pi.CohortsByName)
	prereqDocs = appendSortedRuntimeObjects(prereqDocs, pi.PriorityClassesByName)
	prereqDocs = appendSortedRuntimeObjects(prereqDocs, pi.MultiKueueClustersByName)
	prereqDocs = appendSortedRuntimeObjects(prereqDocs, pi.MultiKueueConfigsByName)
	prereqDocs = appendSortedRuntimeObjects(prereqDocs, pi.AdmissionChecksByName)
	prereqDocs = appendSortedRuntimeObjects(prereqDocs, pi.CQs)

	for _, k := range sortedNSNameKeys(pi.LQsByKey) {
		prereqDocs = append(prereqDocs, pi.LQsByKey[k])
	}

	workloadNS := schema.SortedKeys(referencedNS)
	if len(workloadNS) == 0 {
		workloadNS = []string{"default"}
	}
	return prereqDocs, workloadNS, nil
}

func appendSortedRuntimeObjects[V runtime.Object](dst []runtime.Object, m map[string]V) []runtime.Object {
	for _, k := range schema.SortedKeys(m) {
		dst = append(dst, m[k])
	}
	return dst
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
