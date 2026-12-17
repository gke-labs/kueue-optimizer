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
	"maps"
	"sort"
	"strings"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

type podUpdateKey struct {
	Namespace  string
	PodName    string
	StartEpoch float64
}

type podUpdateSample struct {
	Epoch   float64
	Payload map[string]any
}

type podIncarnationMut struct {
	Namespace   string
	PodName     string
	StartEpoch  float64
	Payload     map[string]any
	DeleteEpoch *float64
	SchedEpoch  *float64
}

type parsedInfra struct {
	Nodes                    *orderedMap[string, map[string]any]
	Namespaces               *orderedMap[string, map[string]any]
	RuntimeClassesByName     map[string]map[string]any
	Topologies               *orderedMap[string, map[string]any]
	FlavorsByName            map[string]map[string]any
	CohortsByName            map[string]map[string]any
	PriorityClassesByName    map[string]map[string]any // WorkloadPriorityClass
	K8sPriorityClasses       map[string]map[string]any // scheduling.k8s.io/v1 PriorityClass
	CQs                      *orderedMap[string, map[string]any]
	LQsByKey                 map[schema.NamespaceNameKey]map[string]any
	AdmissionChecksByName    map[string]map[string]any
	MultiKueueConfigsByName  map[string]map[string]any
	MultiKueueClustersByName map[string]map[string]any
	PostT0CQNames            map[string]bool
	PostT0LQKeys             map[schema.NamespaceNameKey]bool
	PodNewEvents             map[schema.NamespaceNameKey]schema.InitialPodEvent
	PodDeleteEpochs          map[schema.NamespaceNameKey]float64
	PodIncarnations          []schema.InitialPodEntry
	PodUpdateHistory         map[podUpdateKey][]podUpdateSample
	ScheduledInfraEvents     []ScheduledInfraEvent
	KueueConfiguration       *chamber.ParsedKueueConfiguration
}

type parseInfraOptions struct {
	T0Epoch                         float64
	InitialWindowSec                float64
	Speedup                         float64
	OverrideWorkloadNamespace       string
	OverrideQueueingStrategy        string
	OverrideCQFairSharingPreemption bool
	PreserveMultiKueue              bool
	InitialWindowAnchorEpoch        *float64
	IsMultiKueueWorker              bool
	InfraPodsNamespace              string
	AdmissionCheckPolicy            *chamber.ExtensionAdmissionCheckPolicy
}

func aggregatedPodCount(pl map[string]any) (int, bool) {
	if pl == nil {
		return 0, false
	}
	iv, ok := schema.AsInt(pl["aggregatedPodCount"])
	if !ok || iv <= 0 {
		return 0, false
	}
	return iv, true
}

func isAggregatedUnmanagedPodPayload(pl map[string]any) bool {
	_, ok := aggregatedPodCount(pl)
	return ok
}

func parseInfraResources(
	infraEvents []map[string]any,
	infraEventEpochs []float64,
	infFile string,
	opts parseInfraOptions,
) (*parsedInfra, error) {
	nodes := newOrderedMap[string, map[string]any]()
	nodeIdxByName := map[string]int{}
	var scheduledInfraEvents []ScheduledInfraEvent
	infraSeq := 0

	namespaces := newOrderedMap[string, map[string]any]()
	runtimeClassesByName := map[string]map[string]any{}
	k8sPriorityClasses := map[string]map[string]any{}
	topologies := newOrderedMap[string, map[string]any]()
	flavorsByName := map[string]map[string]any{}
	cohortsByName := map[string]map[string]any{}
	priorityClassesByName := map[string]map[string]any{}
	cqs := newOrderedMap[string, map[string]any]()
	lqsByKey := map[schema.NamespaceNameKey]map[string]any{}
	admissionChecksByName := map[string]map[string]any{}
	multiKueueConfigsByName := map[string]map[string]any{}
	multiKueueClustersByName := map[string]map[string]any{}

	multikueueACNames := map[string]bool{}
	preservedExtACNames := map[string]bool{}
	var extPolicy chamber.ExtensionAdmissionCheckPolicy
	if opts.AdmissionCheckPolicy != nil {
		extPolicy = *opts.AdmissionCheckPolicy
	}

	postT0CQNames := map[string]bool{}
	postT0LQKeys := map[schema.NamespaceNameKey]bool{}
	podNewEvents := map[schema.NamespaceNameKey]schema.InitialPodEvent{}
	podDeleteEpochs := map[schema.NamespaceNameKey]float64{}
	var podIncarnationsMut []*podIncarnationMut
	activePodIncByKey := map[schema.NamespaceNameKey]*podIncarnationMut{}
	podUpdateHistory := map[podUpdateKey][]podUpdateSample{}
	var kueueCfg *chamber.ParsedKueueConfiguration

	windowAnchor := opts.T0Epoch
	if opts.InitialWindowAnchorEpoch != nil {
		windowAnchor = *opts.InitialWindowAnchorEpoch
	}
	keepMKCRs := opts.PreserveMultiKueue && !opts.IsMultiKueueWorker
	preserveCQChecksPass1 := keepMKCRs || extPolicy.IsActive()

	infraPodsNS := opts.InfraPodsNamespace
	if infraPodsNS == "" {
		infraPodsNS = schema.DefaultInfraPodsNamespace
	}

	simpleClusterScopedMaps := map[string]map[string]map[string]any{
		"RuntimeClass":          runtimeClassesByName,
		"ResourceFlavor":        flavorsByName,
		"Cohort":                cohortsByName,
		"WorkloadPriorityClass": priorityClassesByName,
	}

	effSpeedup := max(1e-6, opts.Speedup)
	enqueuePostT0Infra := func(
		evEpoch float64,
		evTS, evType, objKind, objName, objNS string,
		doc map[string]any,
		readySt string,
		notReady, noExec, explicitCap, explicitLabels bool,
	) {
		rawOff := max(0.0, evEpoch-opts.T0Epoch)
		wallOff := rawOff / effSpeedup
		scheduledInfraEvents = append(scheduledInfraEvents, ScheduledInfraEvent{
			TargetWallOffsetSec: wallOff,
			Seq:                 infraSeq,
			RawOffsetSec:        rawOff,
			RawOffsetFromT0Sec:  rawOff,
			EventTimestamp:      evTS,
			EventType:           evType,
			ObjectKind:          objKind,
			Name:                objName,
			Namespace:           objNS,
			ReadyStatus:         readySt,
			IsNotReady:          notReady,
			HasNoExecuteTaint:   noExec,
			Manifest:            doc,
			HasExplicitCapacity: explicitCap,
			HasExplicitLabels:   explicitLabels,
		})
		infraSeq++
	}

	for idx, ev := range infraEvents {
		evType := asString(ev["eventType"])
		if !schema.ContractEventTypes[evType] {
			return nil, fmt.Errorf(
				"%s event #%d: disallowed infra eventType %q; allowed: %v.",
				infFile, idx, evType, sortedMapKeys(schema.ContractEventTypes),
			)
		}
		evEpoch := infraEventEpochs[idx]
		evTSStr := asString(ev["timestamp"])
		inInitialWindow := evEpoch <= (windowAnchor + opts.InitialWindowSec + 1e-6)
		pl := asMap(ev["payload"])
		if pl == nil {
			return nil, fmt.Errorf("%s event #%d: missing or non-object 'payload'.", infFile, idx)
		}
		apiVer := asString(pl["apiVersion"])
		kind := asString(pl["kind"])
		if !AllowedInfraGVKs[GVK{APIVersion: apiVer, Kind: kind}] {
			return nil, fmt.Errorf(
				"%s event #%d: disallowed infra (apiVersion, kind)=(%q, %q).",
				infFile, idx, apiVer, kind,
			)
		}

		switch kind {
		case "Node":
			nName, err := schema.ValidateDNSSubdomain(asString(asMap(pl["metadata"])["name"]), fmt.Sprintf("%s event #%d Node metadata.name", infFile, idx))
			if err != nil {
				return nil, err
			}
			nIdx, exists := nodeIdxByName[nName]
			if !exists {
				nIdx = len(nodeIdxByName)
				nodeIdxByName[nName] = nIdx
			}
			if inInitialWindow {
				if evType == "Deleted" {
					nodes.Delete(nName)
				} else {
					nodes.Set(nName, PrepareNodeManifest(pl, nIdx))
				}
			} else {
				readySt := ExtractNodeReadyStatus(pl)
				notReady, noExec := IsNodePayloadUnhealthy(pl)
				var prepNode map[string]any
				if evType != "Deleted" {
					prepNode = PrepareNodeManifest(pl, nIdx)
				}
				rawSt := asMap(pl["status"])
				explicitCap := evType != "Deleted" && rawSt != nil && (len(asMap(rawSt["allocatable"])) > 0 || len(asMap(rawSt["capacity"])) > 0)
				rawNMeta := asMap(pl["metadata"])
				explicitLabels := evType != "Deleted" && rawNMeta != nil && asMap(rawNMeta["labels"]) != nil
				enqueuePostT0Infra(evEpoch, evTSStr, evType, "Node", nName, "", prepNode, readySt, notReady, noExec, explicitCap, explicitLabels)
			}

		case "Namespace":
			nsName, err := schema.ValidateDNSLabel(schema.MetaName(pl), fmt.Sprintf("%s event #%d Namespace metadata.name", infFile, idx))
			if err != nil {
				return nil, err
			}
			if !schema.SystemNamespaces[nsName] {
				upsertOrEnqueueOrderedDoc(inInitialWindow, evType, namespaces, nsName,
					func() map[string]any { return prepareKueueOrNSDoc(pl, "", "", false, false, nil) },
					func(doc map[string]any) {
						enqueuePostT0Infra(evEpoch, evTSStr, evType, "Namespace", nsName, "", doc, "", false, false, false, true)
					},
				)
			}

		case "PriorityClass":
			pcName, err := schema.ValidateDNSSubdomain(schema.MetaName(pl), fmt.Sprintf("%s event #%d PriorityClass metadata.name", infFile, idx))
			if err != nil {
				return nil, err
			}
			if pcName != "system-cluster-critical" && pcName != "system-node-critical" {
				upsertOrEnqueueInfraDoc(inInitialWindow, evType, k8sPriorityClasses, pcName,
					func() map[string]any { return prepareKueueOrNSDoc(pl, "", "", false, false, nil) },
					func(doc map[string]any) {
						enqueuePostT0Infra(evEpoch, evTSStr, evType, "PriorityClass", pcName, "", doc, "", false, false, false, true)
					},
				)
			}

		case "Configuration":
			if inInitialWindow {
				if evType == "Deleted" {
					kueueCfg = nil
				} else {
					parsed, err := chamber.ParseKueueConfigurationPayload(pl, fmt.Sprintf("%s event #%d Configuration", infFile, idx))
					if err != nil {
						return nil, err
					}
					kueueCfg = parsed
				}
			} else if evType != "Deleted" {
				parsedLate, err := chamber.ParseKueueConfigurationPayload(pl, fmt.Sprintf("%s event #%d Configuration", infFile, idx))
				if err != nil {
					return nil, err
				}
				if kueueCfg == nil {
					kueueCfg = parsedLate
				}
			}

		case "Topology":
			objName, err := schema.ValidateDNSSubdomain(schema.MetaName(pl), fmt.Sprintf("%s event #%d Topology metadata.name", infFile, idx))
			if err != nil {
				return nil, err
			}
			upsertOrEnqueueOrderedDoc(inInitialWindow, evType, topologies, objName,
				func() map[string]any { return prepareKueueOrNSDoc(pl, "", "", false, false, nil) },
				func(doc map[string]any) {
					enqueuePostT0Infra(evEpoch, evTSStr, evType, "Topology", objName, "", doc, "", false, false, false, true)
				},
			)

		case "RuntimeClass", "ResourceFlavor", "Cohort", "WorkloadPriorityClass":
			objName, err := schema.ValidateDNSSubdomain(schema.MetaName(pl), fmt.Sprintf("%s event #%d %s metadata.name", infFile, idx, kind))
			if err != nil {
				return nil, err
			}
			upsertOrEnqueueInfraDoc(inInitialWindow, evType, simpleClusterScopedMaps[kind], objName,
				func() map[string]any { return prepareKueueOrNSDoc(pl, "", "", false, false, nil) },
				func(doc map[string]any) {
					enqueuePostT0Infra(evEpoch, evTSStr, evType, kind, objName, "", doc, "", false, false, false, true)
				},
			)

		case "ClusterQueue":
			cqName, err := schema.ValidateDNSSubdomain(schema.MetaName(pl), fmt.Sprintf("%s event #%d ClusterQueue metadata.name", infFile, idx))
			if err != nil {
				return nil, err
			}
			upsertOrEnqueueOrderedDoc(inInitialWindow, evType, cqs, cqName,
				func() map[string]any {
					return prepareKueueOrNSDoc(pl, "", opts.OverrideQueueingStrategy, opts.OverrideCQFairSharingPreemption, preserveCQChecksPass1, nil)
				},
				func(doc map[string]any) {
					postT0CQNames[cqName] = true
					enqueuePostT0Infra(evEpoch, evTSStr, evType, "ClusterQueue", cqName, "", doc, "", false, false, false, true)
				},
			)

		case "LocalQueue":
			meta := asMap(pl["metadata"])
			lqName, err := schema.ValidateDNSSubdomain(asString(meta["name"]), fmt.Sprintf("%s event #%d LocalQueue metadata.name", infFile, idx))
			if err != nil {
				return nil, err
			}
			rawLQNS := asString(meta["namespace"])
			if rawLQNS == "" {
				rawLQNS = "default"
			}
			rawLQNS, err = schema.ValidateDNSLabel(rawLQNS, fmt.Sprintf("%s event #%d LocalQueue metadata.namespace", infFile, idx))
			if err != nil {
				return nil, err
			}
			lqNS := rawLQNS
			if opts.OverrideWorkloadNamespace != "" {
				lqNS = opts.OverrideWorkloadNamespace
			}
			key := schema.NamespaceNameKey{Namespace: lqNS, Name: lqName}
			upsertOrEnqueueInfraDoc(inInitialWindow, evType, lqsByKey, key,
				func() map[string]any {
					return prepareKueueOrNSDoc(pl, opts.OverrideWorkloadNamespace, "", false, false, nil)
				},
				func(doc map[string]any) {
					postT0LQKeys[key] = true
					enqueuePostT0Infra(evEpoch, evTSStr, evType, "LocalQueue", lqName, lqNS, doc, "", false, false, false, true)
				},
			)

		case "AdmissionCheck":
			if keepMKCRs || extPolicy.IsActive() {
				acName, err := schema.ValidateDNSSubdomain(schema.MetaName(pl), fmt.Sprintf("%s event #%d AdmissionCheck metadata.name", infFile, idx))
				if err != nil {
					return nil, err
				}
				ctrlName := strings.TrimSpace(asString(asMap(pl["spec"])["controllerName"]))
				var isMKAC, isExtAC bool
				if evType != "Deleted" {
					isMKAC = keepMKCRs && ctrlName == MultiKueueControllerName
					isExtAC = extPolicy.PreserveControllers[ctrlName] || extPolicy.PreserveNames[acName]
				} else {
					isMKAC = keepMKCRs && multikueueACNames[acName]
					isExtAC = preservedExtACNames[acName]
				}
				if !isMKAC && !isExtAC {
					continue
				}
				if evType != "Deleted" {
					if isMKAC {
						multikueueACNames[acName] = true
					}
					if isExtAC {
						preservedExtACNames[acName] = true
					}
				} else if inInitialWindow {
					delete(multikueueACNames, acName)
					delete(preservedExtACNames, acName)
				}
				upsertOrEnqueueInfraDoc(inInitialWindow, evType, admissionChecksByName, acName,
					func() map[string]any { return prepareKueueOrNSDoc(pl, "", "", false, true, nil) },
					func(doc map[string]any) {
						enqueuePostT0Infra(evEpoch, evTSStr, evType, "AdmissionCheck", acName, "", doc, "", false, false, false, true)
					},
				)
			}

		case "MultiKueueConfig", "MultiKueueCluster":
			if keepMKCRs {
				mkName, err := schema.ValidateDNSSubdomain(schema.MetaName(pl), fmt.Sprintf("%s event #%d %s metadata.name", infFile, idx, kind))
				if err != nil {
					return nil, err
				}
				targetMap := multiKueueClustersByName
				if kind == "MultiKueueConfig" {
					targetMap = multiKueueConfigsByName
				}
				upsertOrEnqueueInfraDoc(inInitialWindow, evType, targetMap, mkName,
					func() map[string]any { return prepareKueueOrNSDoc(pl, "", "", false, true, nil) },
					func(doc map[string]any) {
						enqueuePostT0Infra(evEpoch, evTSStr, evType, kind, mkName, "", doc, "", false, false, false, true)
					},
				)
			}

		case "Pod":
			pMeta := asMap(pl["metadata"])
			rawPName := asString(pl["name"])
			if rawPName == "" {
				rawPName = asString(pMeta["name"])
			}
			pName, err := schema.ValidateDNSSubdomain(rawPName, fmt.Sprintf("%s event #%d Pod name", infFile, idx))
			if err != nil {
				return nil, err
			}
			rawPNS := asString(pl["namespace"])
			if rawPNS == "" {
				rawPNS = asString(pMeta["namespace"])
			}
			if rawPNS == "" {
				rawPNS = "default"
			}
			rawPNS, err = schema.ValidateDNSLabel(rawPNS, fmt.Sprintf("%s event #%d Pod namespace", infFile, idx))
			if err != nil {
				return nil, err
			}
			if plc := asString(pl["placement"]); plc != "" {
				if _, err := schema.ValidateDNSSubdomain(plc, fmt.Sprintf("%s event #%d Pod placement", infFile, idx)); err != nil {
					return nil, err
				}
			}
			schedTS, err := parseOptionalEventEpoch(pl["schedulingTime"], infFile, idx, "Pod schedulingTime")
			if err != nil {
				return nil, err
			}
			if _, err := parseOptionalEventEpoch(pl["firstNoticeTime"], infFile, idx, "Pod firstNoticeTime"); err != nil {
				return nil, err
			}
			delTS, err := parseOptionalEventEpoch(pl["deletionTime"], infFile, idx, "Pod deletionTime")
			if err != nil {
				return nil, err
			}
			isAgg := isAggregatedUnmanagedPodPayload(pl)
			preserveRawPodNS := isAgg ||
				schema.CoreSystemNamespaces[rawPNS] ||
				rawPNS == infraPodsNS ||
				rawPNS == schema.DefaultInfraPodsNamespace
			pNS := rawPNS
			if !preserveRawPodNS && opts.OverrideWorkloadNamespace != "" {
				pNS = opts.OverrideWorkloadNamespace
			}
			pKey := schema.NamespaceNameKey{Namespace: pNS, Name: pName}
			switch evType {
			case "New":
				if _, exists := podNewEvents[pKey]; !exists {
					podNewEvents[pKey] = schema.InitialPodEvent{Epoch: evEpoch, Payload: pl}
				}
				curInc := activePodIncByKey[pKey]
				if curInc != nil && curInc.SchedEpoch != nil && schedTS != nil && *schedTS > *curInc.SchedEpoch+0.5 {
					epCopy := evEpoch
					curInc.DeleteEpoch = &epCopy
					curInc = nil
				}
				if curInc == nil {
					newInc := &podIncarnationMut{
						Namespace:  pNS,
						PodName:    pName,
						StartEpoch: evEpoch,
						Payload:    pl,
						SchedEpoch: schedTS,
					}
					podIncarnationsMut = append(podIncarnationsMut, newInc)
					activePodIncByKey[pKey] = newInc
				}
			case "Update":
				if curInc := activePodIncByKey[pKey]; curInc != nil {
					uk := podUpdateKey{Namespace: pNS, PodName: pName, StartEpoch: curInc.StartEpoch}
					podUpdateHistory[uk] = append(podUpdateHistory[uk], podUpdateSample{Epoch: evEpoch, Payload: pl})
				} else {
					if _, exists := podNewEvents[pKey]; !exists {
						podNewEvents[pKey] = schema.InitialPodEvent{Epoch: evEpoch, Payload: pl}
					}
					newInc := &podIncarnationMut{
						Namespace:  pNS,
						PodName:    pName,
						StartEpoch: evEpoch,
						Payload:    pl,
						SchedEpoch: schedTS,
					}
					podIncarnationsMut = append(podIncarnationsMut, newInc)
					activePodIncByKey[pKey] = newInc
				}
			case "Deleted":
				effDel := evEpoch
				if delTS != nil {
					effDel = *delTS
				}
				if _, exists := podDeleteEpochs[pKey]; !exists {
					podDeleteEpochs[pKey] = effDel
				}
				if curInc := activePodIncByKey[pKey]; curInc != nil {
					delete(activePodIncByKey, pKey)
					epCopy := effDel
					curInc.DeleteEpoch = &epCopy
				}
			}
		}
	}

	if keepMKCRs || extPolicy.IsActive() {
		allowedACNames := map[string]bool{}
		maps.Copy(allowedACNames, multikueueACNames)
		maps.Copy(allowedACNames, preservedExtACNames)
		maps.Copy(allowedACNames, extPolicy.AttachedCheckNames())
		maps.Copy(allowedACNames, extPolicy.PreservedDefinedCheckNames())

		for _, cqDoc := range cqs.Values() {
			FilterCQAdmissionChecks(cqDoc, allowedACNames)
			if len(extPolicy.AttachRules) > 0 {
				AttachCQAdmissionChecks(cqDoc, extPolicy.AttachRules)
			}
		}
		for i := range scheduledInfraEvents {
			ie := &scheduledInfraEvents[i]
			if ie.ObjectKind == "ClusterQueue" && len(ie.Manifest) > 0 {
				FilterCQAdmissionChecks(ie.Manifest, allowedACNames)
				if len(extPolicy.AttachRules) > 0 {
					AttachCQAdmissionChecks(ie.Manifest, extPolicy.AttachRules)
				}
			}
		}
	}

	sort.SliceStable(scheduledInfraEvents, func(i, j int) bool {
		if scheduledInfraEvents[i].TargetWallOffsetSec != scheduledInfraEvents[j].TargetWallOffsetSec {
			return scheduledInfraEvents[i].TargetWallOffsetSec < scheduledInfraEvents[j].TargetWallOffsetSec
		}
		return scheduledInfraEvents[i].Seq < scheduledInfraEvents[j].Seq
	})

	podIncarnations := make([]schema.InitialPodEntry, 0, len(podIncarnationsMut))
	for _, inc := range podIncarnationsMut {
		podIncarnations = append(podIncarnations, schema.InitialPodEntry{
			Namespace:   inc.Namespace,
			PodName:     inc.PodName,
			EvEpoch:     inc.StartEpoch,
			Payload:     inc.Payload,
			DeleteEpoch: inc.DeleteEpoch,
		})
	}

	return &parsedInfra{
		Nodes:                    nodes,
		Namespaces:               namespaces,
		RuntimeClassesByName:     runtimeClassesByName,
		K8sPriorityClasses:       k8sPriorityClasses,
		Topologies:               topologies,
		FlavorsByName:            flavorsByName,
		CohortsByName:            cohortsByName,
		PriorityClassesByName:    priorityClassesByName,
		CQs:                      cqs,
		LQsByKey:                 lqsByKey,
		PostT0CQNames:            postT0CQNames,
		PostT0LQKeys:             postT0LQKeys,
		PodNewEvents:             podNewEvents,
		PodDeleteEpochs:          podDeleteEpochs,
		PodIncarnations:          podIncarnations,
		PodUpdateHistory:         podUpdateHistory,
		ScheduledInfraEvents:     scheduledInfraEvents,
		KueueConfiguration:       kueueCfg,
		AdmissionChecksByName:    admissionChecksByName,
		MultiKueueConfigsByName:  multiKueueConfigsByName,
		MultiKueueClustersByName: multiKueueClustersByName,
	}, nil
}

func upsertOrEnqueueOrderedDoc[K comparable](
	inInitialWindow bool,
	evType string,
	target *orderedMap[K, map[string]any],
	key K,
	buildDoc func() map[string]any,
	onPostT0 func(doc map[string]any),
) {
	if inInitialWindow {
		if evType == "Deleted" {
			target.Delete(key)
		} else {
			target.Set(key, buildDoc())
		}
		return
	}
	var doc map[string]any
	if evType != "Deleted" {
		doc = buildDoc()
	}
	onPostT0(doc)
}

func upsertOrEnqueueInfraDoc[K comparable](
	inInitialWindow bool,
	evType string,
	target map[K]map[string]any,
	key K,
	buildDoc func() map[string]any,
	onPostT0 func(doc map[string]any),
) {
	if inInitialWindow {
		if evType == "Deleted" {
			delete(target, key)
		} else {
			target[key] = buildDoc()
		}
		return
	}
	var doc map[string]any
	if evType != "Deleted" {
		doc = buildDoc()
	}
	onPostT0(doc)
}
