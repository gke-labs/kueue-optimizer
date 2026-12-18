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

func mergeNodeUpdate(existing, update map[string]any) map[string]any {
	merged := schema.DeepCopyMap(existing)
	if merged == nil {
		merged = make(map[string]any)
	}
	for k, v := range update {
		if k != "metadata" && k != "spec" && k != "status" && v != nil {
			merged[k] = schema.DeepCopy(v)
		}
	}

	oldMeta := schema.AsMap(existing["metadata"])
	newMeta := schema.AsMap(update["metadata"])
	if len(oldMeta) > 0 || len(newMeta) > 0 {
		mergedMeta := schema.DeepCopyMap(oldMeta)
		if mergedMeta == nil {
			mergedMeta = make(map[string]any)
		}
		for k, v := range newMeta {
			if k == "labels" || k == "annotations" {
				if mv := schema.AsMap(v); len(mv) > 0 {
					mergedSub := schema.DeepCopyMap(schema.AsMap(oldMeta[k]))
					if mergedSub == nil {
						mergedSub = make(map[string]any, len(mv))
					}
					for sk, sv := range mv {
						mergedSub[sk] = schema.DeepCopy(sv)
					}
					mergedMeta[k] = mergedSub
				}
			} else if v != nil {
				mergedMeta[k] = schema.DeepCopy(v)
			}
		}
		merged["metadata"] = mergedMeta
	}

	oldSpec := schema.AsMap(existing["spec"])
	newSpec := schema.AsMap(update["spec"])
	if len(oldSpec) > 0 || len(newSpec) > 0 {
		mergedSpec := schema.DeepCopyMap(oldSpec)
		if mergedSpec == nil {
			mergedSpec = make(map[string]any)
		}
		for k, v := range newSpec {
			if v != nil {
				mergedSpec[k] = schema.DeepCopy(v)
			}
		}
		merged["spec"] = mergedSpec
	}

	oldStatus := schema.AsMap(existing["status"])
	newStatus := schema.AsMap(update["status"])
	if len(oldStatus) > 0 || len(newStatus) > 0 {
		mergedStatus := schema.DeepCopyMap(oldStatus)
		if mergedStatus == nil {
			mergedStatus = make(map[string]any)
		}
		for k, v := range newStatus {
			if k == "capacity" || k == "allocatable" {
				if stv := schema.AsMap(v); len(stv) > 0 {
					mergedStatus[k] = schema.DeepCopyMap(stv)
				}
			} else if v != nil {
				mergedStatus[k] = schema.DeepCopy(v)
			}
		}
		merged["status"] = mergedStatus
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
	nodeOrder          []string
	postT0NodeEvents   []PostT0NodeEvent
	topologiesByName   map[string]map[string]any
	flavorsByName      map[string]map[string]any
	wpcByName          map[string]map[string]any
	k8sPCByName        map[string]map[string]any
	cohortsByName      map[string]map[string]any
	cqsByName          map[string]map[string]any
	lqsByKey           map[schema.NamespaceNameKey]map[string]any
	namespacesByName   map[string]map[string]any
	kueueConfiguration map[string]any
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
	events []map[string]any,
	t0Epoch *float64,
	initialWindowSec float64,
) *parsedInfra {
	out := &parsedInfra{
		nodesByName:      make(map[string]map[string]any),
		topologiesByName: make(map[string]map[string]any),
		flavorsByName:    make(map[string]map[string]any),
		wpcByName:        make(map[string]map[string]any),
		k8sPCByName:      make(map[string]map[string]any),
		cohortsByName:    make(map[string]map[string]any),
		cqsByName:        make(map[string]map[string]any),
		lqsByKey:         make(map[schema.NamespaceNameKey]map[string]any),
		namespacesByName: make(map[string]map[string]any),
		podNewEvents:     make(map[schema.NamespaceNameKey]schema.InitialPodEvent),
		podDeleteEpochs:  make(map[schema.NamespaceNameKey]float64),
	}

	namedKindMaps := map[string]map[string]map[string]any{
		"Topology":              out.topologiesByName,
		"ResourceFlavor":        out.flavorsByName,
		"WorkloadPriorityClass": out.wpcByName,
		"PriorityClass":         out.k8sPCByName,
		"Cohort":                out.cohortsByName,
		"ClusterQueue":          out.cqsByName,
		"Namespace":             out.namespacesByName,
	}

	var podIncsMut []*podIncMut
	activePodIncByKey := make(map[schema.NamespaceNameKey]*podIncMut)

	for _, ev := range events {
		if ev == nil {
			continue
		}
		ep := parseEpoch(ev["timestamp"])
		if ep != nil {
			out.infraTimestamps = append(out.infraTimestamps, *ep)
		}
		inInitialWindow := t0Epoch == nil || ep == nil || *ep <= (*t0Epoch+initialWindowSec+1e-6)
		evType := schema.AsString(ev["eventType"])
		pl := schema.AsMap(ev["payload"])
		if pl == nil {
			continue
		}

		kind := firstNonEmpty(pl["kind"], pl["objectKind"])
		meta := schema.AsMap(pl["metadata"])
		name := firstNonEmpty(meta["name"], pl["name"])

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
					if idx := slices.Index(out.nodeOrder, name); idx >= 0 {
						out.nodeOrder = slices.Delete(out.nodeOrder, idx, idx+1)
					}
				}
			} else if evType == "Update" {
				if existing, exists := out.nodesByName[name]; exists {
					out.nodesByName[name] = mergeNodeUpdate(existing, pl)
				} else {
					out.nodesByName[name] = pl
					out.nodeOrder = append(out.nodeOrder, name)
				}
			} else if evType == "New" || evType == "" {
				_, exists := out.nodesByName[name]
				out.nodesByName[name] = pl
				if !exists {
					out.nodeOrder = append(out.nodeOrder, name)
				}
			}
		case "Topology", "ResourceFlavor", "WorkloadPriorityClass", "PriorityClass", "Cohort", "ClusterQueue", "Namespace":
			applyInfraMapEvent(namedKindMaps[kind], name, name != "", evType, pl, inInitialWindow)
		case "LocalQueue":
			ns := firstNonEmpty(meta["namespace"], pl["namespace"])
			if ns == "" {
				ns = "default"
			}
			applyInfraMapEvent(out.lqsByKey, schema.NamespaceNameKey{Namespace: ns, Name: name}, name != "", evType, pl, inInitialWindow)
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
			if name == "" {
				continue
			}
			ns := firstNonEmpty(meta["namespace"], pl["namespace"])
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
