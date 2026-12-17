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
	"maps"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func mergeNodeUpdate(existing, updatePL map[string]any) map[string]any {
	merged := maps.Clone(existing)
	if merged == nil {
		merged = make(map[string]any)
	}
	for k, v := range updatePL {
		if k != "metadata" && k != "spec" && k != "status" && v != nil {
			merged[k] = v
		}
	}

	oldMeta := asMap(existing["metadata"])
	newMeta := asMap(updatePL["metadata"])
	if len(oldMeta) > 0 || len(newMeta) > 0 {
		mergedMeta := maps.Clone(oldMeta)
		if mergedMeta == nil {
			mergedMeta = make(map[string]any)
		}
		for mk, mv := range newMeta {
			if mk == "labels" || mk == "annotations" {
				if subNew := asMap(mv); len(subNew) > 0 {
					mergedSub := maps.Clone(asMap(oldMeta[mk]))
					if mergedSub == nil {
						mergedSub = make(map[string]any)
					}
					maps.Copy(mergedSub, subNew)
					mergedMeta[mk] = mergedSub
				}
			} else if mv != nil {
				mergedMeta[mk] = mv
			}
		}
		merged["metadata"] = mergedMeta
	}

	oldSpec := asMap(existing["spec"])
	newSpec := asMap(updatePL["spec"])
	if len(oldSpec) > 0 || len(newSpec) > 0 {
		mergedSpec := maps.Clone(oldSpec)
		if mergedSpec == nil {
			mergedSpec = make(map[string]any)
		}
		for sk, sv := range newSpec {
			if sv != nil {
				mergedSpec[sk] = sv
			}
		}
		merged["spec"] = mergedSpec
	}

	oldStatus := asMap(existing["status"])
	newStatus := asMap(updatePL["status"])
	if len(oldStatus) > 0 || len(newStatus) > 0 {
		mergedStatus := maps.Clone(oldStatus)
		if mergedStatus == nil {
			mergedStatus = make(map[string]any)
		}
		for stk, stv := range newStatus {
			if stk == "capacity" || stk == "allocatable" {
				if subNew := asMap(stv); len(subNew) > 0 {
					mergedStatus[stk] = maps.Clone(subNew)
				}
			} else if stv != nil {
				mergedStatus[stk] = stv
			}
		}
		merged["status"] = mergedStatus
	}

	return merged
}

func applyInfraMapEvent[K comparable](
	targetMap map[K]map[string]any,
	key K,
	hasKey bool,
	evType string,
	payload map[string]any,
	inInitialWindow bool,
) {
	if !hasKey {
		return
	}
	if inInitialWindow {
		if evType == "Deleted" {
			delete(targetMap, key)
		} else if evType == "New" || evType == "Update" || evType == "" {
			targetMap[key] = payload
		}
	} else if evType == "New" || evType == "Update" || evType == "" {
		if _, exists := targetMap[key]; !exists {
			targetMap[key] = payload
		}
	}
}

func applyOrderedMapEvent(
	targetMap map[string]schema.OrderedObj,
	key string,
	evType string,
	orderedPL schema.OrderedObj,
	hasOrdered bool,
	inInitialWindow bool,
) {
	if key == "" || !hasOrdered {
		return
	}
	if inInitialWindow {
		if evType == "Deleted" {
			delete(targetMap, key)
		} else if evType == "New" || evType == "Update" || evType == "" {
			targetMap[key] = orderedPL
		}
	} else if evType == "New" || evType == "Update" || evType == "" {
		if _, exists := targetMap[key]; !exists {
			targetMap[key] = orderedPL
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

func removeStringFromSlice(s []string, target string) []string {
	for i, item := range s {
		if item == target {
			return append(s[:i], s[i+1:]...)
		}
	}
	return s
}

func parseInfraEvents(
	orderedEvents []schema.OrderedObj,
	plainEvents []map[string]any,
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

	for i, ev := range plainEvents {
		ep := parseEpoch(ev["timestamp"])
		if ep != nil {
			out.infraTimestamps = append(out.infraTimestamps, *ep)
		}
		inInitialWindow := t0Epoch == nil || ep == nil || *ep <= (*t0Epoch+initialWindowSec+1e-6)
		evType := pyStrOrEmpty(ev["eventType"])
		pl := asMap(ev["payload"])
		if pl == nil {
			continue
		}
		var orderedPL schema.OrderedObj
		var hasOrderedPL bool
		if i < len(orderedEvents) {
			if rawOPL, ok := orderedEvents[i].Get("payload"); ok {
				orderedPL, hasOrderedPL = asOrderedObj(rawOPL)
			}
		}

		kind := firstTruthyStr(pl["kind"], pl["objectKind"])
		meta := asMap(pl["metadata"])
		name := firstTruthyStr(meta["name"], pl["name"])
		ns := firstTruthyStr(meta["namespace"], pl["namespace"])
		if ns == "" {
			ns = "default"
		}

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
				if _, exists := out.nodesByName[name]; exists {
					delete(out.nodesByName, name)
					delete(out.orderedNodes, name)
					out.nodeOrder = removeStringFromSlice(out.nodeOrder, name)
				}
			} else if evType == "Update" {
				if existing, exists := out.nodesByName[name]; exists {
					out.nodesByName[name] = mergeNodeUpdate(existing, pl)
					if hasOrderedPL {
						if exOrd, ok := out.orderedNodes[name]; ok {
							out.orderedNodes[name] = mergeOrderedNodeUpdate(exOrd, orderedPL)
						} else {
							out.orderedNodes[name] = orderedPL
						}
					}
				} else {
					out.nodesByName[name] = pl
					if hasOrderedPL {
						out.orderedNodes[name] = orderedPL
					}
					out.nodeOrder = append(out.nodeOrder, name)
				}
			} else if evType == "New" || evType == "" {
				_, exists := out.nodesByName[name]
				out.nodesByName[name] = pl
				if hasOrderedPL {
					out.orderedNodes[name] = orderedPL
				}
				if !exists {
					out.nodeOrder = append(out.nodeOrder, name)
				}
			}
		case "Topology", "ResourceFlavor", "WorkloadPriorityClass", "Cohort", "ClusterQueue", "Namespace":
			applyInfraMapEvent(namedKindMaps[kind], name, name != "", evType, pl, inInitialWindow)
			if kind == "Topology" {
				applyOrderedMapEvent(out.orderedTopologies, name, evType, orderedPL, hasOrderedPL, inInitialWindow)
			}
		case "LocalQueue":
			applyInfraMapEvent(out.lqsByKey, schema.NamespaceNameKey{Namespace: ns, Name: name}, name != "", evType, pl, inInitialWindow)
		case "Configuration":
			if evType == "Deleted" {
				out.kueueConfiguration = nil
				out.orderedKueueConfig = nil
			} else if evType == "New" || evType == "Update" || evType == "" {
				out.kueueConfiguration = pl
				if hasOrderedPL {
					cp := cloneOrderedObj(orderedPL)
					out.orderedKueueConfig = &cp
				} else {
					out.orderedKueueConfig = nil
				}
			}
		case "Pod":
			if name == "" {
				continue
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
				if curInc != nil {
					if curInc.schedTime != nil && schedTS != nil && *schedTS > *curInc.schedTime+0.5 {
						v := evEpVal
						curInc.deleteEp = &v
						curInc = nil
					}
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
