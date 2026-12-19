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

	corev1 "k8s.io/api/core/v1"
	nodev1 "k8s.io/api/node/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	k8sschema "k8s.io/apimachinery/pkg/runtime/schema"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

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
	Payload *schema.ScrapedPodPayload
}

type podIncarnationMut struct {
	Namespace   string
	PodName     string
	StartEpoch  float64
	Payload     *schema.ScrapedPodPayload
	DeleteEpoch *float64
	SchedEpoch  *float64
}

type parsedInfra struct {
	Nodes                    map[string]*corev1.Node
	Namespaces               map[string]*corev1.Namespace
	RuntimeClassesByName     map[string]*nodev1.RuntimeClass
	Topologies               map[string]*kueuev1beta2.Topology
	FlavorsByName            map[string]*kueuev1beta2.ResourceFlavor
	CohortsByName            map[string]*kueuev1beta2.Cohort
	PriorityClassesByName    map[string]*kueuev1beta2.WorkloadPriorityClass // WorkloadPriorityClass
	K8sPriorityClasses       map[string]*schedulingv1.PriorityClass         // scheduling.k8s.io/v1 PriorityClass
	CQs                      map[string]*kueuev1beta2.ClusterQueue
	LQsByKey                 map[schema.NamespaceNameKey]*kueuev1beta2.LocalQueue
	AdmissionChecksByName    map[string]*kueuev1beta2.AdmissionCheck
	MultiKueueConfigsByName  map[string]*kueuev1beta2.MultiKueueConfig
	MultiKueueClustersByName map[string]*kueuev1beta2.MultiKueueCluster
	PostT0CQNames            map[string]bool
	PostT0LQKeys             map[schema.NamespaceNameKey]bool
	PodNewEvents             map[schema.NamespaceNameKey]schema.ScrapedPodEvent
	PodDeleteEpochs          map[schema.NamespaceNameKey]float64
	PodIncarnations          []schema.ScrapedPodEntry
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

func aggregatedPodCount(pl *schema.ScrapedPodPayload) (int, bool) {
	if pl == nil || pl.AggregatedPodCount <= 0 {
		return 0, false
	}
	return int(pl.AggregatedPodCount), true
}

func isAggregatedUnmanagedPodPayload(pl *schema.ScrapedPodPayload) bool {
	_, ok := aggregatedPodCount(pl)
	return ok
}

func parseInfraResources(
	infraEvents []schema.InfraEvent,
	infraEventEpochs []float64,
	infFile string,
	opts parseInfraOptions,
) (*parsedInfra, error) {
	nodes := map[string]*corev1.Node{}
	nodeIdxByName := map[string]int{}
	var scheduledInfraEvents []ScheduledInfraEvent
	infraSeq := 0

	namespaces := map[string]*corev1.Namespace{}
	runtimeClassesByName := map[string]*nodev1.RuntimeClass{}
	k8sPriorityClasses := map[string]*schedulingv1.PriorityClass{}
	topologies := map[string]*kueuev1beta2.Topology{}
	flavorsByName := map[string]*kueuev1beta2.ResourceFlavor{}
	cohortsByName := map[string]*kueuev1beta2.Cohort{}
	priorityClassesByName := map[string]*kueuev1beta2.WorkloadPriorityClass{}
	cqs := map[string]*kueuev1beta2.ClusterQueue{}
	lqsByKey := map[schema.NamespaceNameKey]*kueuev1beta2.LocalQueue{}
	admissionChecksByName := map[string]*kueuev1beta2.AdmissionCheck{}
	multiKueueConfigsByName := map[string]*kueuev1beta2.MultiKueueConfig{}
	multiKueueClustersByName := map[string]*kueuev1beta2.MultiKueueCluster{}

	multikueueACNames := map[string]bool{}
	preservedExtACNames := map[string]bool{}
	var extPolicy chamber.ExtensionAdmissionCheckPolicy
	if opts.AdmissionCheckPolicy != nil {
		extPolicy = *opts.AdmissionCheckPolicy
	}

	postT0CQNames := map[string]bool{}
	postT0LQKeys := map[schema.NamespaceNameKey]bool{}
	podNewEvents := map[schema.NamespaceNameKey]schema.ScrapedPodEvent{}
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

	effSpeedup := max(1e-6, opts.Speedup)
	enqueuePostT0Infra := func(
		evEpoch float64,
		evTS, evType, objKind, objName, objNS string,
		doc *unstructured.Unstructured,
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
		evType := ev.EventType
		if !schema.ContractEventTypes[evType] {
			return nil, fmt.Errorf(
				"%s event #%d: disallowed infra eventType %q; allowed: %v.",
				infFile, idx, evType, schema.SortedKeys(schema.ContractEventTypes),
			)
		}
		evEpoch := infraEventEpochs[idx]
		evTSStr := ev.Timestamp
		inInitialWindow := evEpoch <= (windowAnchor + opts.InitialWindowSec + 1e-6)
		pl := ev.Payload
		if pl == nil || pl.Object == nil {
			return nil, fmt.Errorf("%s event #%d: missing or non-object 'payload'.", infFile, idx)
		}
		apiVer := pl.GetAPIVersion()
		kind := pl.GetKind()
		if !AllowedInfraGVKs[GVK{APIVersion: apiVer, Kind: kind}] {
			return nil, fmt.Errorf(
				"%s event #%d: disallowed infra (apiVersion, kind)=(%q, %q).",
				infFile, idx, apiVer, kind,
			)
		}

		enqueueClusterScoped := func(objKind string) func(string, *unstructured.Unstructured) {
			return func(name string, doc *unstructured.Unstructured) {
				enqueuePostT0Infra(evEpoch, evTSStr, evType, objKind, name, "", doc, "", false, false, false, true)
			}
		}

		switch kind {
		case "Node":
			nName, err := schema.ValidateDNSSubdomain(pl.GetName(), fmt.Sprintf("%s event #%d Node metadata.name", infFile, idx))
			if err != nil {
				return nil, err
			}
			nIdx, exists := nodeIdxByName[nName]
			if !exists {
				nIdx = len(nodeIdxByName)
				nodeIdxByName[nName] = nIdx
			}
			var rawNode *corev1.Node
			if evType != "Deleted" || !inInitialWindow {
				rawNode, err = decodeInfraObject[corev1.Node](pl, apiVer, "Node")
				if err != nil {
					return nil, fmt.Errorf("%s event #%d: decode Node: %w", infFile, idx, err)
				}
			}
			if inInitialWindow {
				if evType == "Deleted" {
					delete(nodes, nName)
				} else {
					prepNode := PrepareNodeManifest(rawNode, nIdx)
					if prepNode != nil {
						ensureTypeMeta(prepNode, apiVer, "Node")
					}
					nodes[nName] = prepNode
				}
			} else {
				readySt := ExtractNodeReadyStatus(rawNode)
				notReady, noExec := IsNodePayloadUnhealthy(rawNode)
				var prepNodeDoc *unstructured.Unstructured
				if evType != "Deleted" {
					prepNode := PrepareNodeManifest(rawNode, nIdx)
					if prepNode != nil {
						if evType != "New" && rawNode != nil {
							prepNode.Status.NodeInfo = rawNode.Status.NodeInfo
						}
						ensureTypeMeta(prepNode, apiVer, "Node")
						prepNodeDoc, err = schema.ObjectToUnstructuredForSSA(prepNode, true)
						if err != nil {
							return nil, fmt.Errorf("%s event #%d: encode Node: %w", infFile, idx, err)
						}
						if rawUnsched, hasUnsched, _ := unstructured.NestedBool(pl.Object, "spec", "unschedulable"); hasUnsched && !rawUnsched && prepNodeDoc != nil && prepNodeDoc.Object != nil {
							_ = unstructured.SetNestedField(prepNodeDoc.Object, false, "spec", "unschedulable")
						}
					}
				}
				explicitCap := evType != "Deleted" && (len(rawNode.Status.Allocatable) > 0 || len(rawNode.Status.Capacity) > 0)
				rawLabels, hasLabels, _ := unstructured.NestedMap(pl.Object, "metadata", "labels")
				explicitLabels := evType != "Deleted" && hasLabels && rawLabels != nil
				enqueuePostT0Infra(evEpoch, evTSStr, evType, "Node", nName, "", prepNodeDoc, readySt, notReady, noExec, explicitCap, explicitLabels)
			}

		case "Namespace":
			nsName, err := schema.ValidateDNSLabel(pl.GetName(), fmt.Sprintf("%s event #%d Namespace metadata.name", infFile, idx))
			if err != nil {
				return nil, err
			}
			if !schema.SystemNamespaces[nsName] {
				if err := upsertOrEnqueueInfraDoc(inInitialWindow, evType, namespaces, nsName,
					func() *unstructured.Unstructured { return prepareKueueOrNSDoc(pl, "", "", false, false, nil) },
					func(doc *unstructured.Unstructured) (*corev1.Namespace, error) {
						decoded, err := decodeInfraObject[corev1.Namespace](doc, apiVer, "Namespace")
						if err != nil {
							return nil, fmt.Errorf("%s event #%d: decode Namespace: %w", infFile, idx, err)
						}
						return decoded, nil
					},
					func(doc *unstructured.Unstructured) {
						enqueuePostT0Infra(evEpoch, evTSStr, evType, "Namespace", nsName, "", doc, "", false, false, false, true)
					},
				); err != nil {
					return nil, err
				}
			}

		case "PriorityClass":
			pcName, err := schema.ValidateDNSSubdomain(pl.GetName(), fmt.Sprintf("%s event #%d PriorityClass metadata.name", infFile, idx))
			if err != nil {
				return nil, err
			}
			if pcName != "system-cluster-critical" && pcName != "system-node-critical" {
				if err := upsertOrEnqueueInfraDoc(inInitialWindow, evType, k8sPriorityClasses, pcName,
					func() *unstructured.Unstructured { return prepareKueueOrNSDoc(pl, "", "", false, false, nil) },
					func(doc *unstructured.Unstructured) (*schedulingv1.PriorityClass, error) {
						decoded, err := decodeInfraObject[schedulingv1.PriorityClass](doc, apiVer, "PriorityClass")
						if err != nil {
							return nil, fmt.Errorf("%s event #%d: decode PriorityClass: %w", infFile, idx, err)
						}
						return decoded, nil
					},
					func(doc *unstructured.Unstructured) {
						enqueuePostT0Infra(evEpoch, evTSStr, evType, "PriorityClass", pcName, "", doc, "", false, false, false, true)
					},
				); err != nil {
					return nil, err
				}
			}

		case "Configuration":
			if inInitialWindow {
				if evType == "Deleted" {
					kueueCfg = nil
				} else {
					parsed, err := chamber.ParseKueueConfigurationPayload(pl.Object, fmt.Sprintf("%s event #%d Configuration", infFile, idx))
					if err != nil {
						return nil, err
					}
					kueueCfg = parsed
				}
			} else if evType != "Deleted" {
				parsedLate, err := chamber.ParseKueueConfigurationPayload(pl.Object, fmt.Sprintf("%s event #%d Configuration", infFile, idx))
				if err != nil {
					return nil, err
				}
				if kueueCfg == nil {
					kueueCfg = parsedLate
				}
			}

		case "Topology":
			if err := handleClusterScopedInfra(inInitialWindow, evType, infFile, idx, apiVer, "Topology", pl, topologies, false, enqueueClusterScoped("Topology")); err != nil {
				return nil, err
			}

		case "RuntimeClass":
			if err := handleClusterScopedInfra(inInitialWindow, evType, infFile, idx, apiVer, "RuntimeClass", pl, runtimeClassesByName, false, enqueueClusterScoped("RuntimeClass")); err != nil {
				return nil, err
			}

		case "ResourceFlavor":
			if err := handleClusterScopedInfra(inInitialWindow, evType, infFile, idx, apiVer, "ResourceFlavor", pl, flavorsByName, false, enqueueClusterScoped("ResourceFlavor")); err != nil {
				return nil, err
			}

		case "WorkloadPriorityClass":
			if err := handleClusterScopedInfra(inInitialWindow, evType, infFile, idx, apiVer, "WorkloadPriorityClass", pl, priorityClassesByName, false, enqueueClusterScoped("WorkloadPriorityClass")); err != nil {
				return nil, err
			}

		case "Cohort":
			objName, err := schema.ValidateDNSSubdomain(pl.GetName(), fmt.Sprintf("%s event #%d Cohort metadata.name", infFile, idx))
			if err != nil {
				return nil, err
			}
			if err := upsertOrEnqueueInfraDoc(inInitialWindow, evType, cohortsByName, objName,
				func() *unstructured.Unstructured { return prepareKueueOrNSDoc(pl, "", "", false, false, nil) },
				func(doc *unstructured.Unstructured) (*kueuev1beta2.Cohort, error) {
					decoded, err := decodeCohortObject(doc, apiVer)
					if err != nil {
						return nil, fmt.Errorf("%s event #%d: decode Cohort: %w", infFile, idx, err)
					}
					return decoded, nil
				},
				func(doc *unstructured.Unstructured) {
					enqueuePostT0Infra(evEpoch, evTSStr, evType, "Cohort", objName, "", doc, "", false, false, false, true)
				},
			); err != nil {
				return nil, err
			}

		case "ClusterQueue":
			cqName, err := schema.ValidateDNSSubdomain(pl.GetName(), fmt.Sprintf("%s event #%d ClusterQueue metadata.name", infFile, idx))
			if err != nil {
				return nil, err
			}
			if err := upsertOrEnqueueInfraDoc(inInitialWindow, evType, cqs, cqName,
				func() *unstructured.Unstructured {
					return prepareKueueOrNSDoc(pl, "", opts.OverrideQueueingStrategy, opts.OverrideCQFairSharingPreemption, preserveCQChecksPass1, nil)
				},
				func(doc *unstructured.Unstructured) (*kueuev1beta2.ClusterQueue, error) {
					decoded, err := decodeClusterQueueObject(doc, apiVer)
					if err != nil {
						return nil, fmt.Errorf("%s event #%d: decode ClusterQueue: %w", infFile, idx, err)
					}
					return decoded, nil
				},
				func(doc *unstructured.Unstructured) {
					postT0CQNames[cqName] = true
					enqueuePostT0Infra(evEpoch, evTSStr, evType, "ClusterQueue", cqName, "", doc, "", false, false, false, true)
				},
			); err != nil {
				return nil, err
			}

		case "LocalQueue":
			lqName, err := schema.ValidateDNSSubdomain(pl.GetName(), fmt.Sprintf("%s event #%d LocalQueue metadata.name", infFile, idx))
			if err != nil {
				return nil, err
			}
			rawLQNS := pl.GetNamespace()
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
			if err := upsertOrEnqueueInfraDoc(inInitialWindow, evType, lqsByKey, key,
				func() *unstructured.Unstructured {
					return prepareKueueOrNSDoc(pl, opts.OverrideWorkloadNamespace, "", false, false, nil)
				},
				func(doc *unstructured.Unstructured) (*kueuev1beta2.LocalQueue, error) {
					decoded, err := decodeInfraObject[kueuev1beta2.LocalQueue](doc, apiVer, "LocalQueue")
					if err != nil {
						return nil, fmt.Errorf("%s event #%d: decode LocalQueue: %w", infFile, idx, err)
					}
					return decoded, nil
				},
				func(doc *unstructured.Unstructured) {
					postT0LQKeys[key] = true
					enqueuePostT0Infra(evEpoch, evTSStr, evType, "LocalQueue", lqName, lqNS, doc, "", false, false, false, true)
				},
			); err != nil {
				return nil, err
			}

		case "AdmissionCheck":
			if keepMKCRs || extPolicy.IsActive() {
				acName, err := schema.ValidateDNSSubdomain(pl.GetName(), fmt.Sprintf("%s event #%d AdmissionCheck metadata.name", infFile, idx))
				if err != nil {
					return nil, err
				}
				rawCtrl, _, _ := unstructured.NestedString(pl.Object, "spec", "controllerName")
				ctrlName := strings.TrimSpace(rawCtrl)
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
				if err := upsertOrEnqueueInfraDoc(inInitialWindow, evType, admissionChecksByName, acName,
					func() *unstructured.Unstructured { return prepareKueueOrNSDoc(pl, "", "", false, true, nil) },
					func(doc *unstructured.Unstructured) (*kueuev1beta2.AdmissionCheck, error) {
						decoded, err := decodeInfraObject[kueuev1beta2.AdmissionCheck](doc, apiVer, "AdmissionCheck")
						if err != nil {
							return nil, fmt.Errorf("%s event #%d: decode AdmissionCheck: %w", infFile, idx, err)
						}
						return decoded, nil
					},
					func(doc *unstructured.Unstructured) {
						enqueuePostT0Infra(evEpoch, evTSStr, evType, "AdmissionCheck", acName, "", doc, "", false, false, false, true)
					},
				); err != nil {
					return nil, err
				}
			}

		case "MultiKueueConfig":
			if keepMKCRs {
				if err := handleClusterScopedInfra(inInitialWindow, evType, infFile, idx, apiVer, "MultiKueueConfig", pl, multiKueueConfigsByName, true, enqueueClusterScoped("MultiKueueConfig")); err != nil {
					return nil, err
				}
			}

		case "MultiKueueCluster":
			if keepMKCRs {
				if err := handleClusterScopedInfra(inInitialWindow, evType, infFile, idx, apiVer, "MultiKueueCluster", pl, multiKueueClustersByName, true, enqueueClusterScoped("MultiKueueCluster")); err != nil {
					return nil, err
				}
			}

		case "Pod":
			podPL, ok := ev.ScrapedPod()
			if !ok || podPL == nil {
				return nil, fmt.Errorf("%s event #%d: missing or non-object Pod 'payload'.", infFile, idx)
			}
			rawPName := podPL.Name
			if rawPName == "" && podPL.Metadata != nil {
				rawPName = podPL.Metadata.Name
			}
			if rawPName == "" {
				rawPName = pl.GetName()
			}
			pName, err := schema.ValidateDNSSubdomain(rawPName, fmt.Sprintf("%s event #%d Pod name", infFile, idx))
			if err != nil {
				return nil, err
			}
			rawPNS := podPL.Namespace
			if rawPNS == "" && podPL.Metadata != nil {
				rawPNS = podPL.Metadata.Namespace
			}
			if rawPNS == "" {
				rawPNS = pl.GetNamespace()
			}
			if rawPNS == "" {
				rawPNS = "default"
			}
			rawPNS, err = schema.ValidateDNSLabel(rawPNS, fmt.Sprintf("%s event #%d Pod namespace", infFile, idx))
			if err != nil {
				return nil, err
			}
			if podPL.Placement != "" {
				if _, err := schema.ValidateDNSSubdomain(podPL.Placement, fmt.Sprintf("%s event #%d Pod placement", infFile, idx)); err != nil {
					return nil, err
				}
			}
			schedTS, err := parseOptionalEventEpoch(podPL.SchedulingTime, infFile, idx, "Pod schedulingTime")
			if err != nil {
				return nil, err
			}
			if _, err := parseOptionalEventEpoch(podPL.FirstNoticeTime, infFile, idx, "Pod firstNoticeTime"); err != nil {
				return nil, err
			}
			delTS, err := parseOptionalEventEpoch(podPL.DeletionTime, infFile, idx, "Pod deletionTime")
			if err != nil {
				return nil, err
			}
			isAgg := isAggregatedUnmanagedPodPayload(podPL)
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
					podNewEvents[pKey] = schema.ScrapedPodEvent{Epoch: evEpoch, Payload: podPL}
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
						Payload:    podPL,
						SchedEpoch: schedTS,
					}
					podIncarnationsMut = append(podIncarnationsMut, newInc)
					activePodIncByKey[pKey] = newInc
				}
			case "Update":
				if curInc := activePodIncByKey[pKey]; curInc != nil {
					uk := podUpdateKey{Namespace: pNS, PodName: pName, StartEpoch: curInc.StartEpoch}
					podUpdateHistory[uk] = append(podUpdateHistory[uk], podUpdateSample{Epoch: evEpoch, Payload: podPL})
				} else {
					if _, exists := podNewEvents[pKey]; !exists {
						podNewEvents[pKey] = schema.ScrapedPodEvent{Epoch: evEpoch, Payload: podPL}
					}
					newInc := &podIncarnationMut{
						Namespace:  pNS,
						PodName:    pName,
						StartEpoch: evEpoch,
						Payload:    podPL,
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

		for _, cqDoc := range sortedMapValues(cqs) {
			FilterCQAdmissionChecks(cqDoc, allowedACNames)
			if len(extPolicy.AttachRules) > 0 {
				AttachCQAdmissionChecks(cqDoc, extPolicy.AttachRules)
			}
		}
		for i := range scheduledInfraEvents {
			ie := &scheduledInfraEvents[i]
			if ie.ObjectKind == "ClusterQueue" && ie.Manifest != nil && len(ie.Manifest.Object) > 0 {
				cqAPIVer := firstNonEmpty(ie.Manifest.GetAPIVersion(), kueuev1beta2.SchemeGroupVersion.String())
				cqDoc, err := decodeClusterQueueObject(ie.Manifest, cqAPIVer)
				if err != nil {
					return nil, fmt.Errorf("%s post-t0 ClusterQueue %q: decode: %w", infFile, ie.Name, err)
				}
				FilterCQAdmissionChecks(cqDoc, allowedACNames)
				if len(extPolicy.AttachRules) > 0 {
					AttachCQAdmissionChecks(cqDoc, extPolicy.AttachRules)
				}
				updated, err := schema.ObjectToUnstructuredForSSA(cqDoc, false)
				if err != nil {
					return nil, fmt.Errorf("%s post-t0 ClusterQueue %q: encode: %w", infFile, ie.Name, err)
				}
				ie.Manifest = updated
			}
		}
	}

	sort.SliceStable(scheduledInfraEvents, func(i, j int) bool {
		if scheduledInfraEvents[i].TargetWallOffsetSec != scheduledInfraEvents[j].TargetWallOffsetSec {
			return scheduledInfraEvents[i].TargetWallOffsetSec < scheduledInfraEvents[j].TargetWallOffsetSec
		}
		return scheduledInfraEvents[i].Seq < scheduledInfraEvents[j].Seq
	})

	podIncarnations := make([]schema.ScrapedPodEntry, 0, len(podIncarnationsMut))
	for _, inc := range podIncarnationsMut {
		podIncarnations = append(podIncarnations, schema.ScrapedPodEntry{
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

func ensureTypeMeta(obj runtime.Object, defaultAPIVersion, defaultKind string) {
	if obj == nil {
		return
	}
	acc := obj.GetObjectKind()
	gvk := acc.GroupVersionKind()
	if gvk.Version == "" && defaultAPIVersion != "" {
		if gv, err := k8sschema.ParseGroupVersion(defaultAPIVersion); err == nil {
			gvk.Group = gv.Group
			gvk.Version = gv.Version
		}
	}
	if gvk.Kind == "" {
		gvk.Kind = defaultKind
	}
	acc.SetGroupVersionKind(gvk)
}

func decodeInfraObject[T any, PT interface {
	*T
	runtime.Object
}](u *unstructured.Unstructured, defaultAPIVersion, defaultKind string) (PT, error) {
	obj, err := schema.FromUnstructured[T](u)
	if err != nil {
		return nil, err
	}
	if obj == nil {
		obj = new(T)
	}
	ensureTypeMeta(PT(obj), defaultAPIVersion, defaultKind)
	return PT(obj), nil
}

func decodeCohortObject(u *unstructured.Unstructured, apiVer string) (*kueuev1beta2.Cohort, error) {
	ch, err := decodeInfraObject[kueuev1beta2.Cohort](u, apiVer, "Cohort")
	if err != nil {
		return nil, err
	}
	if ch.Spec.ParentName == "" && u != nil && u.Object != nil {
		if legacy, ok, _ := unstructured.NestedString(u.Object, "spec", "parent"); ok && legacy != "" {
			ch.Spec.ParentName = kueuev1beta2.CohortReference(legacy)
		}
	}
	return ch, nil
}

func decodeClusterQueueObject(u *unstructured.Unstructured, apiVer string) (*kueuev1beta2.ClusterQueue, error) {
	cq, err := decodeInfraObject[kueuev1beta2.ClusterQueue](u, apiVer, "ClusterQueue")
	if err != nil {
		return nil, err
	}
	if u != nil && u.Object != nil {
		if cq.Spec.CohortName == "" {
			if legacy, ok, _ := unstructured.NestedString(u.Object, "spec", "cohort"); ok && legacy != "" {
				cq.Spec.CohortName = kueuev1beta2.CohortReference(legacy)
			}
		}
		if cq.Spec.NamespaceSelector == nil {
			if nsSel, ok, _ := unstructured.NestedMap(u.Object, "spec", "namespaceSelector"); ok && nsSel != nil {
				cq.Spec.NamespaceSelector = &metav1.LabelSelector{}
			}
		}
	}
	return cq, nil
}

func handleClusterScopedInfra[T any, PT interface {
	*T
	runtime.Object
}](
	inInitialWindow bool,
	evType, infFile string,
	idx int,
	apiVer, kind string,
	pl *unstructured.Unstructured,
	target map[string]PT,
	preserveMK bool,
	onPostT0 func(name string, doc *unstructured.Unstructured),
) error {
	objName, err := schema.ValidateDNSSubdomain(pl.GetName(), fmt.Sprintf("%s event #%d %s metadata.name", infFile, idx, kind))
	if err != nil {
		return err
	}
	return upsertOrEnqueueInfraDoc(inInitialWindow, evType, target, objName,
		func() *unstructured.Unstructured { return prepareKueueOrNSDoc(pl, "", "", false, preserveMK, nil) },
		func(doc *unstructured.Unstructured) (PT, error) {
			decoded, err := decodeInfraObject[T, PT](doc, apiVer, kind)
			if err != nil {
				return nil, fmt.Errorf("%s event #%d: decode %s: %w", infFile, idx, kind, err)
			}
			return decoded, nil
		},
		func(doc *unstructured.Unstructured) { onPostT0(objName, doc) },
	)
}

func upsertOrEnqueueInfraDoc[K comparable, V any](
	inInitialWindow bool,
	evType string,
	target map[K]V,
	key K,
	buildDoc func() *unstructured.Unstructured,
	decode func(*unstructured.Unstructured) (V, error),
	onPostT0 func(doc *unstructured.Unstructured),
) error {
	if inInitialWindow {
		if evType == "Deleted" {
			delete(target, key)
			return nil
		}
		val, err := decode(buildDoc())
		if err != nil {
			return err
		}
		target[key] = val
		return nil
	}
	var doc *unstructured.Unstructured
	if evType != "Deleted" {
		doc = buildDoc()
	}
	onPostT0(doc)
	return nil
}
