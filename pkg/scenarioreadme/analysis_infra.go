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
	"bytes"
	"encoding/json"
	"slices"

	corev1 "k8s.io/api/core/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func decodeTypedOrEmpty[T any](u *unstructured.Unstructured) *T {
	obj, err := schema.FromUnstructured[T](u)
	if err == nil && obj != nil {
		return obj
	}
	return new(T)
}

func decodeNode(u *unstructured.Unstructured) *corev1.Node {
	if n, err := schema.FromUnstructured[corev1.Node](u); err == nil && n != nil {
		return n
	}
	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:        u.GetName(),
			Labels:      nestedScalarMap(u, "metadata", "labels"),
			Annotations: nestedScalarMap(u, "metadata", "annotations"),
		},
	}
}

func decodeNamespace(u *unstructured.Unstructured) *corev1.Namespace {
	if ns, err := schema.FromUnstructured[corev1.Namespace](u); err == nil && ns != nil {
		return ns
	}
	return &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   u.GetName(),
			Labels: nestedScalarMap(u, "metadata", "labels"),
		},
	}
}

type rawFairSharing struct {
	Weight *rawScalar `json:"weight"`
}

type rawCohortEnvelope struct {
	Spec struct {
		Parent         *rawScalar         `json:"parent"`
		FairSharing    *rawFairSharing    `json:"fairSharing"`
		ResourceGroups []rawResourceGroup `json:"resourceGroups"`
	} `json:"spec"`
}

type rawClusterQueueEnvelope struct {
	Spec struct {
		Cohort      *rawScalar      `json:"cohort"`
		FairSharing *rawFairSharing `json:"fairSharing"`
		Preemption  *struct {
			BorrowWithinCohort json.RawMessage `json:"borrowWithinCohort"`
		} `json:"preemption"`
		ResourceGroups []rawResourceGroup `json:"resourceGroups"`
	} `json:"spec"`
}

func decodeCohort(u *unstructured.Unstructured) (*kueuev1beta2.Cohort, cohortRawMeta) {
	var meta cohortRawMeta
	if env, err := decodeViaJSON[rawCohortEnvelope](u); err == nil && env != nil {
		meta.legacyParent = env.Spec.Parent.value()
		if env.Spec.FairSharing != nil {
			meta.rawWeight = env.Spec.FairSharing.Weight.value()
		}
		meta.resourceGroups = env.Spec.ResourceGroups
	}
	ch := decodeTypedOrEmpty[kueuev1beta2.Cohort](u)
	if ch.Spec.ParentName == "" && meta.legacyParent != "" {
		ch.Spec.ParentName = kueuev1beta2.CohortReference(meta.legacyParent)
	}
	return ch, meta
}

func decodeClusterQueue(u *unstructured.Unstructured) (*kueuev1beta2.ClusterQueue, cqRawMeta) {
	var meta cqRawMeta
	target := u
	if env, err := decodeViaJSON[rawClusterQueueEnvelope](u); err == nil && env != nil {
		meta.legacyCohort = env.Spec.Cohort.value()
		if env.Spec.FairSharing != nil {
			meta.rawWeight = env.Spec.FairSharing.Weight.value()
		}
		meta.resourceGroups = env.Spec.ResourceGroups
		if env.Spec.Preemption != nil {
			if bwc := bytes.TrimSpace(env.Spec.Preemption.BorrowWithinCohort); len(bwc) > 0 && bwc[0] != '{' && !bytes.Equal(bwc, []byte("null")) {
				var sc rawScalar
				if json.Unmarshal(bwc, &sc) == nil {
					meta.legacyBWC = string(sc)
				}
				cp := &unstructured.Unstructured{Object: schema.DeepCopyMap(u.Object)}
				unstructured.RemoveNestedField(cp.Object, "spec", "preemption", "borrowWithinCohort")
				target = cp
			}
		}
	}
	cq := decodeTypedOrEmpty[kueuev1beta2.ClusterQueue](target)
	if cq.Spec.CohortName == "" && meta.legacyCohort != "" {
		cq.Spec.CohortName = kueuev1beta2.CohortReference(meta.legacyCohort)
	}
	return cq, meta
}

func mergeNodeUpdate(existing, update *unstructured.Unstructured) *unstructured.Unstructured {
	if existing == nil || existing.Object == nil {
		if update == nil {
			return &unstructured.Unstructured{}
		}
		return &unstructured.Unstructured{Object: schema.DeepCopyMap(update.Object)}
	}
	merged := schema.DeepCopyMap(existing.Object)
	if update == nil || update.Object == nil {
		return &unstructured.Unstructured{Object: merged}
	}
	for k, v := range update.Object {
		if k != "metadata" && k != "spec" && k != "status" && v != nil {
			merged[k] = schema.DeepCopy(v)
		}
	}

	oldMeta, _, _ := unstructured.NestedMap(existing.Object, "metadata")
	newMeta, _, _ := unstructured.NestedMap(update.Object, "metadata")
	if len(oldMeta) > 0 || len(newMeta) > 0 {
		mergedMeta := schema.EnsureMap(merged, "metadata")
		for k, v := range newMeta {
			if k == "labels" || k == "annotations" {
				if mv, ok, _ := unstructured.NestedMap(newMeta, k); ok && len(mv) > 0 {
					mergedSub := schema.EnsureMap(mergedMeta, k)
					for sk, sv := range mv {
						mergedSub[sk] = schema.DeepCopy(sv)
					}
				}
			} else if v != nil {
				mergedMeta[k] = schema.DeepCopy(v)
			}
		}
	}

	oldSpec, _, _ := unstructured.NestedMap(existing.Object, "spec")
	newSpec, _, _ := unstructured.NestedMap(update.Object, "spec")
	if len(oldSpec) > 0 || len(newSpec) > 0 {
		mergedSpec := schema.EnsureMap(merged, "spec")
		for k, v := range newSpec {
			if v != nil {
				mergedSpec[k] = schema.DeepCopy(v)
			}
		}
	}

	oldStatus, _, _ := unstructured.NestedMap(existing.Object, "status")
	newStatus, _, _ := unstructured.NestedMap(update.Object, "status")
	if len(oldStatus) > 0 || len(newStatus) > 0 {
		mergedStatus := schema.EnsureMap(merged, "status")
		for k, v := range newStatus {
			if k == "capacity" || k == "allocatable" {
				if stv, ok, _ := unstructured.NestedMap(newStatus, k); ok && len(stv) > 0 {
					mergedStatus[k] = schema.DeepCopyMap(stv)
				}
			} else if v != nil {
				mergedStatus[k] = schema.DeepCopy(v)
			}
		}
	}

	return &unstructured.Unstructured{Object: merged}
}

func applyInfraMapEvent[K comparable, V any](
	targetMap map[K]V,
	key K,
	hasKey bool,
	evType string,
	inInitialWindow bool,
	decode func() V,
	onSet func(),
	onDelete func(),
) {
	if !hasKey {
		return
	}
	if inInitialWindow {
		if evType == "Deleted" {
			delete(targetMap, key)
			if onDelete != nil {
				onDelete()
			}
		} else if evType == "New" || evType == "Update" || evType == "" {
			targetMap[key] = decode()
			if onSet != nil {
				onSet()
			}
		}
	} else if evType == "New" || evType == "Update" || evType == "" {
		if _, exists := targetMap[key]; !exists {
			targetMap[key] = decode()
			if onSet != nil {
				onSet()
			}
		}
	}
}

type parsedInfra struct {
	nodesByName        map[string]*corev1.Node
	rawNodes           map[*corev1.Node]*unstructured.Unstructured
	nodeOrder          []string
	postT0NodeEvents   []PostT0NodeEvent
	topologiesByName   map[string]*kueuev1beta2.Topology
	rawTopologies      map[string]*unstructured.Unstructured
	flavorsByName      map[string]*kueuev1beta2.ResourceFlavor
	wpcByName          map[string]*kueuev1beta2.WorkloadPriorityClass
	k8sPCByName        map[string]*schedulingv1.PriorityClass
	cohortsByName      map[string]*kueuev1beta2.Cohort
	rawCohorts         map[string]cohortRawMeta
	cqsByName          map[string]*kueuev1beta2.ClusterQueue
	rawCQs             map[string]cqRawMeta
	lqsByKey           map[schema.NamespaceNameKey]*kueuev1beta2.LocalQueue
	namespacesByName   map[string]*corev1.Namespace
	kueueConfiguration *unstructured.Unstructured
	podNewEvents       map[schema.NamespaceNameKey]schema.ScrapedPodEvent
	podDeleteEpochs    map[schema.NamespaceNameKey]float64
	podIncarnations    []schema.ScrapedPodEntry
}

type podIncMut struct {
	ns        string
	name      string
	evEp      float64
	payload   *schema.ScrapedPodPayload
	deleteEp  *float64
	schedTime *float64
}

func parseInfraEvents(
	events []schema.InfraEvent,
	t0Epoch *float64,
	initialWindowSec float64,
) *parsedInfra {
	out := &parsedInfra{
		nodesByName:      make(map[string]*corev1.Node),
		rawNodes:         make(map[*corev1.Node]*unstructured.Unstructured),
		topologiesByName: make(map[string]*kueuev1beta2.Topology),
		rawTopologies:    make(map[string]*unstructured.Unstructured),
		flavorsByName:    make(map[string]*kueuev1beta2.ResourceFlavor),
		wpcByName:        make(map[string]*kueuev1beta2.WorkloadPriorityClass),
		k8sPCByName:      make(map[string]*schedulingv1.PriorityClass),
		cohortsByName:    make(map[string]*kueuev1beta2.Cohort),
		rawCohorts:       make(map[string]cohortRawMeta),
		cqsByName:        make(map[string]*kueuev1beta2.ClusterQueue),
		rawCQs:           make(map[string]cqRawMeta),
		lqsByKey:         make(map[schema.NamespaceNameKey]*kueuev1beta2.LocalQueue),
		namespacesByName: make(map[string]*corev1.Namespace),
		podNewEvents:     make(map[schema.NamespaceNameKey]schema.ScrapedPodEvent),
		podDeleteEpochs:  make(map[schema.NamespaceNameKey]float64),
	}

	var podIncsMut []*podIncMut
	activePodIncByKey := make(map[schema.NamespaceNameKey]*podIncMut)

	for _, ev := range events {
		ep := parseEpoch(ev.Timestamp)
		inInitialWindow := t0Epoch == nil || ep == nil || *ep <= (*t0Epoch+initialWindowSec+1e-6)
		evType := ev.EventType
		pl := ev.Payload
		if pl == nil || pl.Object == nil {
			continue
		}

		kind := firstNonEmpty(pl.GetKind(), nestedString(pl, "objectKind"))
		name := firstNonEmpty(pl.GetName(), nestedString(pl, "name"))

		switch kind {
		case "Node":
			if name == "" {
				continue
			}
			if !inInitialWindow {
				et := stringOr(evType, "Update")
				out.postT0NodeEvents = append(out.postT0NodeEvents, PostT0NodeEvent{
					EventType: et,
					Name:      name,
					Epoch:     ep,
				})
				continue
			}
			if evType == "Deleted" {
				if old, exists := out.nodesByName[name]; exists {
					delete(out.nodesByName, name)
					delete(out.rawNodes, old)
					if idx := slices.Index(out.nodeOrder, name); idx >= 0 {
						out.nodeOrder = slices.Delete(out.nodeOrder, idx, idx+1)
					}
				}
			} else if evType == "Update" {
				if existing, exists := out.nodesByName[name]; exists {
					mergedRaw := mergeNodeUpdate(out.rawNodes[existing], pl)
					delete(out.rawNodes, existing)
					node := decodeNode(mergedRaw)
					out.nodesByName[name] = node
					out.rawNodes[node] = mergedRaw
				} else {
					node := decodeNode(pl)
					out.nodesByName[name] = node
					out.rawNodes[node] = pl
					out.nodeOrder = append(out.nodeOrder, name)
				}
			} else if evType == "New" || evType == "" {
				if old, exists := out.nodesByName[name]; exists {
					delete(out.rawNodes, old)
				} else {
					out.nodeOrder = append(out.nodeOrder, name)
				}
				node := decodeNode(pl)
				out.nodesByName[name] = node
				out.rawNodes[node] = pl
			}
		case "Topology":
			applyInfraMapEvent(out.topologiesByName, name, name != "", evType, inInitialWindow,
				func() *kueuev1beta2.Topology { return decodeTypedOrEmpty[kueuev1beta2.Topology](pl) },
				func() { out.rawTopologies[name] = pl },
				func() { delete(out.rawTopologies, name) },
			)
		case "ResourceFlavor":
			applyInfraMapEvent(out.flavorsByName, name, name != "", evType, inInitialWindow,
				func() *kueuev1beta2.ResourceFlavor { return decodeTypedOrEmpty[kueuev1beta2.ResourceFlavor](pl) },
				nil, nil,
			)
		case "WorkloadPriorityClass":
			applyInfraMapEvent(out.wpcByName, name, name != "", evType, inInitialWindow,
				func() *kueuev1beta2.WorkloadPriorityClass {
					return decodeTypedOrEmpty[kueuev1beta2.WorkloadPriorityClass](pl)
				},
				nil, nil,
			)
		case "PriorityClass":
			applyInfraMapEvent(out.k8sPCByName, name, name != "", evType, inInitialWindow,
				func() *schedulingv1.PriorityClass { return decodeTypedOrEmpty[schedulingv1.PriorityClass](pl) },
				nil, nil,
			)
		case "Cohort":
			var meta cohortRawMeta
			applyInfraMapEvent(out.cohortsByName, name, name != "", evType, inInitialWindow,
				func() *kueuev1beta2.Cohort {
					var ch *kueuev1beta2.Cohort
					ch, meta = decodeCohort(pl)
					return ch
				},
				func() { out.rawCohorts[name] = meta },
				func() { delete(out.rawCohorts, name) },
			)
		case "ClusterQueue":
			var meta cqRawMeta
			applyInfraMapEvent(out.cqsByName, name, name != "", evType, inInitialWindow,
				func() *kueuev1beta2.ClusterQueue {
					var cq *kueuev1beta2.ClusterQueue
					cq, meta = decodeClusterQueue(pl)
					return cq
				},
				func() { out.rawCQs[name] = meta },
				func() { delete(out.rawCQs, name) },
			)
		case "Namespace":
			applyInfraMapEvent(out.namespacesByName, name, name != "", evType, inInitialWindow,
				func() *corev1.Namespace { return decodeNamespace(pl) },
				nil, nil,
			)
		case "LocalQueue":
			ns := firstNonEmpty(pl.GetNamespace(), nestedString(pl, "namespace"), "default")
			applyInfraMapEvent(out.lqsByKey, schema.NamespaceNameKey{Namespace: ns, Name: name}, name != "", evType, inInitialWindow,
				func() *kueuev1beta2.LocalQueue { return decodeTypedOrEmpty[kueuev1beta2.LocalQueue](pl) },
				nil, nil,
			)
		case "Configuration":
			if inInitialWindow {
				if evType == "Deleted" {
					out.kueueConfiguration = nil
				} else if evType == "New" || evType == "Update" || evType == "" {
					out.kueueConfiguration = pl
				}
			} else if (evType == "New" || evType == "Update" || evType == "") && out.kueueConfiguration == nil {
				out.kueueConfiguration = pl
			}
		case "Pod":
			pod, ok := ev.ScrapedPod()
			if !ok {
				pod, _ = schema.FromUnstructured[schema.ScrapedPodPayload](pl)
			}
			if pod == nil {
				continue
			}
			metaName, metaNS := "", ""
			if pod.Metadata != nil {
				metaName = pod.Metadata.Name
				metaNS = pod.Metadata.Namespace
			}
			podName := firstNonEmpty(metaName, name, pod.Name)
			if podName == "" {
				continue
			}
			ns := firstNonEmpty(metaNS, pl.GetNamespace(), pod.Namespace, "default")
			pKey := schema.NamespaceNameKey{Namespace: ns, Name: podName}
			if evType == "New" {
				schedTS := parseEpoch(pod.SchedulingTime)
				evEpVal := 0.0
				if ep != nil {
					evEpVal = *ep
				}
				if _, exists := out.podNewEvents[pKey]; !exists {
					out.podNewEvents[pKey] = schema.ScrapedPodEvent{Epoch: evEpVal, Payload: pod}
				}
				curInc := activePodIncByKey[pKey]
				if curInc != nil && curInc.schedTime != nil && schedTS != nil && *schedTS > *curInc.schedTime+0.5 {
					v := evEpVal
					curInc.deleteEp = &v
					curInc = nil
				}
				if curInc == nil {
					newInc := &podIncMut{
						ns:        ns,
						name:      podName,
						evEp:      evEpVal,
						payload:   pod,
						schedTime: schedTS,
					}
					podIncsMut = append(podIncsMut, newInc)
					activePodIncByKey[pKey] = newInc
				}
			} else if evType == "Deleted" {
				delEp := parseEpoch(pod.DeletionTime)
				if delEp == nil || *delEp == 0 {
					delEp = ep
				}
				if delEp != nil {
					if _, exists := out.podDeleteEpochs[pKey]; !exists {
						out.podDeleteEpochs[pKey] = *delEp
					}
					if curInc, ok := activePodIncByKey[pKey]; ok {
						delete(activePodIncByKey, pKey)
						v := *delEp
						curInc.deleteEp = &v
					}
				}
			}
		}
	}

	out.podIncarnations = make([]schema.ScrapedPodEntry, 0, len(podIncsMut))
	for _, inc := range podIncsMut {
		out.podIncarnations = append(out.podIncarnations, schema.ScrapedPodEntry{
			Namespace:   inc.ns,
			PodName:     inc.name,
			EvEpoch:     inc.evEp,
			Payload:     inc.payload,
			DeleteEpoch: inc.deleteEp,
		})
	}
	return out
}
