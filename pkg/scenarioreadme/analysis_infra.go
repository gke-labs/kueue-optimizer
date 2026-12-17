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
	"slices"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func mergeOrderedNodeUpdate(existing, update schema.OrderedObj) schema.OrderedObj {
	merged := existing.Clone()
	for _, kv := range update {
		if kv.Key != "metadata" && kv.Key != "spec" && kv.Key != "status" && kv.Value != nil {
			merged.Set(kv.Key, kv.Value)
		}
	}

	oldMeta, _ := existing.GetObj("metadata")
	newMeta, _ := update.GetObj("metadata")
	if len(oldMeta) > 0 || len(newMeta) > 0 {
		mergedMeta := oldMeta.Clone()
		for _, kv := range newMeta {
			if kv.Key == "labels" || kv.Key == "annotations" {
				if mv, ok := schema.AsOrderedObj(kv.Value); ok && len(mv) > 0 {
					oldSub, _ := oldMeta.GetObj(kv.Key)
					mergedSub := oldSub.Clone()
					mergedSub.Merge(mv)
					mergedMeta.Set(kv.Key, mergedSub)
				}
			} else if kv.Value != nil {
				mergedMeta.Set(kv.Key, kv.Value)
			}
		}
		merged.Set("metadata", mergedMeta)
	}

	oldSpec, _ := existing.GetObj("spec")
	newSpec, _ := update.GetObj("spec")
	if len(oldSpec) > 0 || len(newSpec) > 0 {
		mergedSpec := oldSpec.Clone()
		for _, kv := range newSpec {
			if kv.Value != nil {
				mergedSpec.Set(kv.Key, kv.Value)
			}
		}
		merged.Set("spec", mergedSpec)
	}

	oldStatus, _ := existing.GetObj("status")
	newStatus, _ := update.GetObj("status")
	if len(oldStatus) > 0 || len(newStatus) > 0 {
		mergedStatus := oldStatus.Clone()
		for _, kv := range newStatus {
			if kv.Key == "capacity" || kv.Key == "allocatable" {
				if stv, ok := schema.AsOrderedObj(kv.Value); ok && len(stv) > 0 {
					mergedStatus.Set(kv.Key, stv.Clone())
				}
			} else if kv.Value != nil {
				mergedStatus.Set(kv.Key, kv.Value)
			}
		}
		merged.Set("status", mergedStatus)
	}

	return merged
}

func applyInfraMapEvent[K comparable, V any](
	targetMap map[K]V,
	key K,
	hasKey bool,
	evType string,
	val V,
	inInitialWindow bool,
) {
	if !hasKey {
		return
	}
	if inInitialWindow {
		if evType == "Deleted" {
			delete(targetMap, key)
		} else if evType == "New" || evType == "Update" || evType == "" {
			targetMap[key] = val
		}
	} else if evType == "New" || evType == "Update" || evType == "" {
		if _, exists := targetMap[key]; !exists {
			targetMap[key] = val
		}
	}
}

type parsedInfra struct {
	nodesByName        map[string]map[string]any
	orderedNodes       map[string]schema.OrderedObj
	nodeOrder          []string
	postT0NodeEvents   []PostT0NodeEvent
	topologiesByName   map[string]map[string]any
	orderedTopologies  map[string]schema.OrderedObj
	flavorsByName      map[string]map[string]any
	wpcByName          map[string]map[string]any
	cohortsByName      map[string]map[string]any
	cqsByName          map[string]map[string]any
	lqsByKey           map[schema.NamespaceNameKey]map[string]any
	namespacesByName   map[string]map[string]any
	kueueConfiguration map[string]any
	orderedKueueConfig *schema.OrderedObj
	podNewEvents       map[schema.NamespaceNameKey]schema.InitialPodEvent
	podDeleteEpochs    map[schema.NamespaceNameKey]float64
	podIncarnations    []schema.InitialPodEntry
	infraTimestamps    []float64
}

type podIncMut struct {
	ns        string
	name      string
	evEp      float64
	payload   map[string]any
	deleteEp  *float64
	schedTime *float64
}

func parseInfraEvents(
	orderedEvents []*schema.OrderedObj,
	t0Epoch *float64,
	initialWindowSec float64,
) *parsedInfra {
	out := &parsedInfra{
		nodesByName:       make(map[string]map[string]any),
		orderedNodes:      make(map[string]schema.OrderedObj),
		topologiesByName:  make(map[string]map[string]any),
		orderedTopologies: make(map[string]schema.OrderedObj),
		flavorsByName:     make(map[string]map[string]any),
		wpcByName:         make(map[string]map[string]any),
		cohortsByName:     make(map[string]map[string]any),
		cqsByName:         make(map[string]map[string]any),
		lqsByKey:          make(map[schema.NamespaceNameKey]map[string]any),
		namespacesByName:  make(map[string]map[string]any),
		podNewEvents:      make(map[schema.NamespaceNameKey]schema.InitialPodEvent),
		podDeleteEpochs:   make(map[schema.NamespaceNameKey]float64),
	}

	namedKindMaps := map[string]map[string]map[string]any{
		"Topology":              out.topologiesByName,
		"ResourceFlavor":        out.flavorsByName,
		"WorkloadPriorityClass": out.wpcByName,
		"Cohort":                out.cohortsByName,
		"ClusterQueue":          out.cqsByName,
		"Namespace":             out.namespacesByName,
	}

	var podIncsMut []*podIncMut
	activePodIncByKey := make(map[schema.NamespaceNameKey]*podIncMut)

	for _, orderedEv := range orderedEvents {
		if orderedEv == nil {
			continue
		}
		tsRaw, _ := orderedEv.Get("timestamp")
		ep := parseEpoch(tsRaw)
		if ep != nil {
			out.infraTimestamps = append(out.infraTimestamps, *ep)
		}
		inInitialWindow := t0Epoch == nil || ep == nil || *ep <= (*t0Epoch+initialWindowSec+1e-6)
		evTypeRaw, _ := orderedEv.Get("eventType")
		evType := pyStrOrEmpty(evTypeRaw)
		orderedPL, ok := orderedEv.GetObj("payload")
		if !ok {
			continue
		}

		rawKind, _ := orderedPL.Get("kind")
		rawObjKind, _ := orderedPL.Get("objectKind")
		kind := firstTruthyStr(rawKind, rawObjKind)
		orderedMeta, _ := orderedPL.GetObj("metadata")
		rawMetaName, _ := orderedMeta.Get("name")
		rawPLName, _ := orderedPL.Get("name")
		name := firstTruthyStr(rawMetaName, rawPLName)

		switch kind {
		case "Node":
			if name == "" {
				continue
			}
			if !inInitialWindow {
				et := evType
				if et == "" {
					et = "Update"
				}
				out.postT0NodeEvents = append(out.postT0NodeEvents, PostT0NodeEvent{
					EventType: et,
					Name:      name,
					Epoch:     ep,
				})
				continue
			}
			if evType == "Deleted" {
				if _, exists := out.orderedNodes[name]; exists {
					delete(out.orderedNodes, name)
					if idx := slices.Index(out.nodeOrder, name); idx >= 0 {
						out.nodeOrder = slices.Delete(out.nodeOrder, idx, idx+1)
					}
				}
			} else if evType == "Update" {
				if exOrd, exists := out.orderedNodes[name]; exists {
					out.orderedNodes[name] = mergeOrderedNodeUpdate(exOrd, orderedPL)
				} else {
					out.orderedNodes[name] = orderedPL
					out.nodeOrder = append(out.nodeOrder, name)
				}
			} else if evType == "New" || evType == "" {
				_, exists := out.orderedNodes[name]
				out.orderedNodes[name] = orderedPL
				if !exists {
					out.nodeOrder = append(out.nodeOrder, name)
				}
			}
		case "Topology", "ResourceFlavor", "WorkloadPriorityClass", "Cohort", "ClusterQueue", "Namespace":
			pl := orderedPL.ToPlainMap()
			applyInfraMapEvent(namedKindMaps[kind], name, name != "", evType, pl, inInitialWindow)
			if kind == "Topology" {
				applyInfraMapEvent(out.orderedTopologies, name, name != "", evType, orderedPL, inInitialWindow)
			}
		case "LocalQueue":
			pl := orderedPL.ToPlainMap()
			ns := firstTruthyStr(schema.AsMap(pl["metadata"])["namespace"], pl["namespace"])
			if ns == "" {
				ns = "default"
			}
			applyInfraMapEvent(out.lqsByKey, schema.NamespaceNameKey{Namespace: ns, Name: name}, name != "", evType, pl, inInitialWindow)
		case "Configuration":
			if evType == "Deleted" {
				out.kueueConfiguration = nil
				out.orderedKueueConfig = nil
			} else if evType == "New" || evType == "Update" || evType == "" {
				out.kueueConfiguration = orderedPL.ToPlainMap()
				cp := orderedPL.Clone()
				out.orderedKueueConfig = &cp
			}
		case "Pod":
			if name == "" {
				continue
			}
			pl := orderedPL.ToPlainMap()
			ns := firstTruthyStr(schema.AsMap(pl["metadata"])["namespace"], pl["namespace"])
			if ns == "" {
				ns = "default"
			}
			pKey := schema.NamespaceNameKey{Namespace: ns, Name: name}
			if evType == "New" {
				schedTS := parseEpoch(pl["schedulingTime"])
				evEpVal := 0.0
				if ep != nil {
					evEpVal = *ep
				}
				if _, exists := out.podNewEvents[pKey]; !exists {
					out.podNewEvents[pKey] = schema.InitialPodEvent{Epoch: evEpVal, Payload: pl}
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
						name:      name,
						evEp:      evEpVal,
						payload:   pl,
						schedTime: schedTS,
					}
					podIncsMut = append(podIncsMut, newInc)
					activePodIncByKey[pKey] = newInc
				}
			} else if evType == "Deleted" {
				delEp := parseEpoch(pl["deletionTime"])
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

	for name, ord := range out.orderedNodes {
		out.nodesByName[name] = ord.ToPlainMap()
	}

	out.podIncarnations = make([]schema.InitialPodEntry, 0, len(podIncsMut))
	for _, inc := range podIncsMut {
		out.podIncarnations = append(out.podIncarnations, schema.InitialPodEntry{
			Namespace:   inc.ns,
			PodName:     inc.name,
			EvEpoch:     inc.evEp,
			Payload:     inc.payload,
			DeleteEpoch: inc.deleteEp,
		})
	}
	return out
}
