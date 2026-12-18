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
	"math"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// extractCQResourceGroupFlavors extracts coveredResource -> flavor names and an ordered deduplicated
// list of all flavor names referenced by cq.Spec.ResourceGroups.
func extractCQResourceGroupFlavors(cq *kueuev1beta2.ClusterQueue) (map[string][]string, []string) {
	coveredToFlavors := make(map[string][]string)
	if cq == nil {
		return coveredToFlavors, nil
	}
	var allFlavors []string
	seen := make(map[string]bool)
	for _, rg := range cq.Spec.ResourceGroups {
		var flvs []string
		for _, f := range rg.Flavors {
			if fn := string(f.Name); fn != "" {
				flvs = append(flvs, fn)
				if !seen[fn] {
					seen[fn] = true
					allFlavors = append(allFlavors, fn)
				}
			}
		}
		for _, cr := range rg.CoveredResources {
			if name := string(cr); name != "" {
				coveredToFlavors[name] = flvs
			}
		}
	}
	return coveredToFlavors, allFlavors
}

// flavorFitsNode reports whether flv's nodeLabels match node (when non-nil) and flv's
// nodeTaints are tolerated by podSpec (when non-nil).
func flavorFitsNode(node *corev1.Node, flv *kueuev1beta2.ResourceFlavor, podSpec *corev1.PodSpec) bool {
	if flv == nil {
		return true
	}
	if node != nil && len(flv.Spec.NodeLabels) > 0 {
		for k, v := range flv.Spec.NodeLabels {
			nv, exists := node.Labels[k]
			if !exists || nv != v {
				return false
			}
		}
	}
	if podSpec != nil {
		for i := range flv.Spec.NodeTaints {
			if !PodToleratesTaint(podSpec, &flv.Spec.NodeTaints[i], false) {
				return false
			}
		}
	}
	return true
}

func nodeMatchesFlavor(node *corev1.Node, flv *kueuev1beta2.ResourceFlavor) bool {
	return flavorFitsNode(node, flv, nil)
}

func formatRequestQuantities(parsed map[string]float64) map[string]string {
	out := make(map[string]string, len(parsed))
	for res, val := range parsed {
		if val <= 0 {
			continue
		}
		switch res {
		case "cpu":
			mcpu := int64(math.Round(val * 1000))
			if mcpu <= 0 {
				continue
			}
			if mcpu%1000 == 0 {
				out[res] = fmt.Sprintf("%d", mcpu/1000)
			} else {
				out[res] = fmt.Sprintf("%dm", mcpu)
			}
		case "memory":
			const (
				ki = int64(1024)
				mi = ki * 1024
				gi = mi * 1024
			)
			memBytes := int64(math.Round(val * float64(gi)))
			if memBytes <= 0 {
				continue
			}
			switch {
			case memBytes%gi == 0:
				out[res] = fmt.Sprintf("%dGi", memBytes/gi)
			case memBytes%mi == 0:
				out[res] = fmt.Sprintf("%dMi", memBytes/mi)
			case memBytes%ki == 0:
				out[res] = fmt.Sprintf("%dKi", memBytes/ki)
			default:
				out[res] = fmt.Sprintf("%d", memBytes)
			}
		default:
			out[res] = fmt.Sprintf("%d", int64(math.Round(val)))
		}
	}
	return out
}

func extractTopologyLevels(topo *kueuev1beta2.Topology) []string {
	if topo == nil {
		return nil
	}
	var levels []string
	for _, lv := range topo.Spec.Levels {
		if lv.NodeLabel != "" {
			levels = append(levels, lv.NodeLabel)
		}
	}
	return levels
}

func selectTargetResources(reqs map[string]string, coveredToFlavors map[string][]string, fallbackOnlyIfUncovered bool) []string {
	var targetResources []string
	if fallbackOnlyIfUncovered && len(coveredToFlavors) > 0 {
		for rk := range reqs {
			if _, ok := coveredToFlavors[rk]; ok {
				targetResources = append(targetResources, rk)
			}
		}
	} else {
		for rk := range reqs {
			if _, ok := coveredToFlavors[rk]; ok {
				targetResources = append(targetResources, rk)
			}
		}
		if len(targetResources) == 0 {
			for rk := range reqs {
				if rk != "ephemeral-storage" {
					targetResources = append(targetResources, rk)
				}
			}
		}
	}
	slices.Sort(targetResources)
	return targetResources
}

type psaEntryResult struct {
	PSA          kueuev1beta2.PodSetAssignment
	AssignedFlvs map[string]bool
	TASTopology  string
}

func buildPodSetAssignmentEntry(
	name string,
	count int,
	targetResources []string,
	reqs map[string]string,
	coveredToFlavors map[string][]string,
	allCQFlavors []string,
	flavorsByName map[string]*kueuev1beta2.ResourceFlavor,
	sampleNode *corev1.Node,
	podSpec *corev1.PodSpec,
	pickScraped func(rk string, cands []string) string,
) psaEntryResult {
	flavorsMap := make(map[corev1.ResourceName]kueuev1beta2.ResourceFlavorReference, len(targetResources))
	assignedFlvs := make(map[string]bool, len(targetResources))
	resourceUsage := make(corev1.ResourceList, len(targetResources))
	tasTopology := ""

	for _, rk := range targetResources {
		cands := coveredToFlavors[rk]
		if len(cands) == 0 {
			cands = allCQFlavors
		}
		flvName := ""
		if pickScraped != nil {
			flvName = pickScraped(rk, cands)
		}
		if flvName == "" {
			for _, fn := range cands {
				if flavorFitsNode(sampleNode, flavorsByName[fn], podSpec) {
					flvName = fn
					break
				}
			}
			if flvName == "" {
				if len(cands) > 0 {
					flvName = cands[0]
				} else {
					flvName = "default-flavor"
				}
			}
		}
		rn := corev1.ResourceName(rk)
		flavorsMap[rn] = kueuev1beta2.ResourceFlavorReference(flvName)
		assignedFlvs[flvName] = true
		rawQty := reqs[rk]
		if rawQty == "" {
			rawQty = "0"
		}
		if qty, err := resource.ParseQuantity(schema.MultiplyK8sQuantityExact(rawQty, count, rk)); err == nil {
			resourceUsage[rn] = qty
		} else {
			resourceUsage[rn] = *resource.NewQuantity(0, resource.DecimalSI)
		}
		if tasTopology == "" {
			if flvDoc := flavorsByName[flvName]; flvDoc != nil && flvDoc.Spec.TopologyName != nil {
				tasTopology = string(*flvDoc.Spec.TopologyName)
			}
		}
	}

	return psaEntryResult{
		PSA: kueuev1beta2.PodSetAssignment{
			Name:          kueuev1beta2.PodSetReference(name),
			Count:         ptr.To(int32(count)),
			Flavors:       flavorsMap,
			ResourceUsage: resourceUsage,
		},
		AssignedFlvs: assignedFlvs,
		TASTopology:  tasTopology,
	}
}

func buildPreAdmittedWorkloadStatus(
	clusterQueue string,
	podSetAssignments []kueuev1beta2.PodSetAssignment,
	ts, admittedMsg string,
	admissionChecks []string,
	checkMsg string,
) kueuev1beta2.WorkloadStatus {
	var transitionTime metav1.Time
	if parsed, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(ts)); err == nil {
		transitionTime = metav1.NewTime(parsed.UTC())
	}
	cond := func(condType, reason, msg string) metav1.Condition {
		return metav1.Condition{
			Type:               condType,
			Status:             metav1.ConditionTrue,
			Reason:             reason,
			Message:            msg,
			LastTransitionTime: transitionTime,
			ObservedGeneration: 1,
		}
	}
	if podSetAssignments == nil {
		podSetAssignments = []kueuev1beta2.PodSetAssignment{}
	}
	statusDoc := kueuev1beta2.WorkloadStatus{
		Admission: &kueuev1beta2.Admission{
			ClusterQueue:      kueuev1beta2.ClusterQueueReference(clusterQueue),
			PodSetAssignments: podSetAssignments,
		},
		Conditions: []metav1.Condition{
			cond(kueuev1beta2.WorkloadQuotaReserved, "QuotaReserved", admittedMsg),
			cond(kueuev1beta2.WorkloadAdmitted, "Admitted", admittedMsg),
			cond(kueuev1beta2.WorkloadPodsReady, "Started", "All pods reached readiness and the workload is running"),
		},
	}
	if len(admissionChecks) > 0 {
		acList := make([]kueuev1beta2.AdmissionCheckState, 0, len(admissionChecks))
		for _, acName := range admissionChecks {
			acList = append(acList, kueuev1beta2.AdmissionCheckState{
				Name:               kueuev1beta2.AdmissionCheckReference(acName),
				State:              kueuev1beta2.CheckStateReady,
				LastTransitionTime: transitionTime,
				Message:            checkMsg,
			})
		}
		statusDoc.AdmissionChecks = acList
	}
	return statusDoc
}
