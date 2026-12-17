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
	"strings"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

type scheduleWorkflowsOptions struct {
	T0Epoch                       float64
	LocalT0Epoch                  *float64
	Speedup                       float64
	MinPodDurationSec             float64
	DefaultExecSec                float64
	PauseImageOverride            string
	OverrideWorkloadNamespace     string
	InterruptedDurationMultiplier *float64
	InterruptedDurationOverride   *schema.InterruptedDurationOverride
	ManageJobsWithoutQueueName    bool
	PreserveMultiKueue            bool
	IsMultiKueueWorker            bool
}

type scheduleWorkflowsResult struct {
	ScheduledWorkflows          []ScheduledWorkflow
	ScheduledUpdates            []ScheduledWorkflowUpdate
	ScheduledDeletions          []ScheduledWorkflowDeletion
	AdmittedCandidates          []*admittedInitialCandidate
	SkippedAdmitted             [][3]string
	SkippedChildCount           int
	SuppressedWorkerMKKeys      map[schema.NamespaceNameKey]bool
	SuppressedWorkerMKNamesByNS map[string]map[string]bool
}

func scheduleWorkflows(
	workflowEvents []map[string]any,
	workflowEventEpochs []float64,
	knownParents map[schema.OwnerKindNameKey]bool,
	execIndex *schema.ExecutionTimeIndex,
	opts scheduleWorkflowsOptions,
) (*scheduleWorkflowsResult, error) {
	localT0Anchor := opts.T0Epoch
	if opts.LocalT0Epoch != nil {
		localT0Anchor = *opts.LocalT0Epoch
	}
	incarnationsByKey := map[schema.OwnerKindNameKey][]*workflowIncarnation{}
	var incarnationKeyOrder []schema.OwnerKindNameKey
	activeIncByKey := map[schema.OwnerKindNameKey]*workflowIncarnation{}
	notAdmittedPGMembers := map[schema.NamespaceNameKey]map[string]bool{}
	podToPGName := map[schema.NamespaceNameKey]string{}
	skippedChildCount := 0
	seq := 0
	updSeq := 0

	mergeMKFields := func(inc *workflowIncarnation, assigned, origin, prebuilt, wlN, originUID string) {
		if assigned != "" && inc.AssignedClusterName == "" {
			inc.AssignedClusterName = assigned
		}
		if origin != "" && inc.MultiKueueOrigin == "" {
			inc.MultiKueueOrigin = origin
		}
		if prebuilt != "" && inc.PrebuiltWorkloadName == "" {
			inc.PrebuiltWorkloadName = prebuilt
		}
		if wlN != "" && inc.ScrapedWorkloadName == "" {
			inc.ScrapedWorkloadName = wlN
		}
		if originUID != "" && inc.MultiKueueOriginUID == "" {
			inc.MultiKueueOriginUID = originUID
		}
	}

	for idx, ev := range workflowEvents {
		evType := asString(ev["eventType"])
		evTSStr := asString(ev["timestamp"])
		evEpoch := workflowEventEpochs[idx]
		wlState := asString(ev["workloadState"])
		pl := asMap(ev["payload"])
		kind := asString(pl["objectKind"])
		name := asString(pl["name"])
		origNS := asString(pl["namespace"])
		if origNS == "" {
			origNS = "default"
		}
		ns := origNS
		if opts.OverrideWorkloadNamespace != "" {
			ns = opts.OverrideWorkloadNamespace
		}
		lqName := asString(pl["localQueueName"])
		rawObj := copyStringAnyMap(asMap(pl["object"]))
		rawMeta := copyStringAnyMap(asMap(rawObj["metadata"]))
		if asString(rawMeta["name"]) == "" {
			rawMeta["name"] = name
		}
		if asString(rawMeta["namespace"]) == "" {
			rawMeta["namespace"] = origNS
		}
		rawObj["metadata"] = rawMeta
		evAssigned, evMKOrigin, evPrebuilt, evScrapedWL, evMKOriginUID := extractMultiKueueWorkflowFields(pl, rawObj)

		rawCreation := asString(pl["creationTime"])
		if rawCreation == "" {
			rawCreation = asString(rawMeta["creationTimestamp"])
		}
		var evCreationEp *float64
		if strings.TrimSpace(rawCreation) != "" {
			if ep, ok, _ := schema.ParseRFC3339Epoch(rawCreation, false); ok {
				evCreationEp = &ep
			}
		}

		isChild, parentJS := schema.IsChildWorkflowOwnedByTrackedParent(rawObj, kind, ns, knownParents)
		if isChild {
			if evType == "New" {
				skippedChildCount++
			}
			continue
		}

		pgName := ""
		if kind == "Pod" {
			pgName = getPodMetaAnnotationOrLabel(rawMeta, "kueue.x-k8s.io/pod-group-name")
		}

		if evType == "Deleted" {
			if kind == "Pod" {
				pKey := schema.NamespaceNameKey{Namespace: ns, Name: name}
				if pgName == "" {
					pgName = podToPGName[pKey]
				}
				delete(podToPGName, pKey)
			}
			if pgName != "" {
				pgNSKey := schema.NamespaceNameKey{Namespace: ns, Name: pgName}
				if members, ok := notAdmittedPGMembers[pgNSKey]; ok {
					delete(members, name)
					if len(members) == 0 {
						delete(notAdmittedPGMembers, pgNSKey)
					}
				}
				pgKey := schema.OwnerKindNameKey{Namespace: ns, Kind: "PodGroup", Name: pgName}
				if curPG := activeIncByKey[pgKey]; curPG != nil {
					curPG.MemberObjs.Delete(name)
					if curPG.MemberObjs.Len() == 0 {
						epCopy := evEpoch
						curPG.DeletedEpoch = &epCopy
						curPG.DeletedTSStr = evTSStr
						delete(activeIncByKey, pgKey)
						continue
					}
				}
			}
			baseKeyDel := schema.OwnerKindNameKey{Namespace: ns, Kind: kind, Name: name}
			if curDel := activeIncByKey[baseKeyDel]; curDel != nil {
				mergeMKFields(curDel, evAssigned, evMKOrigin, evPrebuilt, evScrapedWL, evMKOriginUID)
				epCopy := evEpoch
				curDel.DeletedEpoch = &epCopy
				curDel.DeletedTSStr = evTSStr
				delete(activeIncByKey, baseKeyDel)
			}
			continue
		}

		if wlState == "" {
			if asBool(asMap(rawObj["spec"])["suspend"]) {
				wlState = "NotAdmitted"
			} else {
				wlState = "Admitted"
			}
		}

		if !schema.HasKueueQueueOrDomain(rawObj, lqName, false) && pgName == "" {
			infoChk := execIndex.Lookup(origNS, kind, name, &schema.LookupOptions{
				ParentJobSetName: parentJS,
				CreationEpoch:    evCreationEp,
			})
			if infoChk == nil && (schema.SystemNamespaces[origNS] || !opts.ManageJobsWithoutQueueName) {
				continue
			}
		}

		if pgName != "" {
			podToPGName[schema.NamespaceNameKey{Namespace: ns, Name: name}] = pgName
			pgNSKey := schema.NamespaceNameKey{Namespace: ns, Name: pgName}
			if wlState == "NotAdmitted" {
				if notAdmittedPGMembers[pgNSKey] == nil {
					notAdmittedPGMembers[pgNSKey] = map[string]bool{}
				}
				notAdmittedPGMembers[pgNSKey][name] = true
			}
			pgKey := schema.OwnerKindNameKey{Namespace: ns, Kind: "PodGroup", Name: pgName}
			curPG := activeIncByKey[pgKey]
			existingPodInc := activeIncByKey[schema.OwnerKindNameKey{Namespace: ns, Kind: kind, Name: name}]
			podAlreadyNotAdmitted := existingPodInc != nil && existingPodInc.FirstSeenState == "NotAdmitted"
			if (curPG != nil && curPG.FirstSeenState != "NotAdmitted") ||
				(curPG == nil && wlState != "NotAdmitted" && len(notAdmittedPGMembers[pgNSKey]) == 0 && !podAlreadyNotAdmitted) {
				if curPG == nil {
					if _, exists := incarnationsByKey[pgKey]; !exists {
						incarnationKeyOrder = append(incarnationKeyOrder, pgKey)
					}
					curPG = &workflowIncarnation{
						IncID:          len(incarnationsByKey[pgKey]),
						NS:             ns,
						OrigNS:         origNS,
						Kind:           "PodGroup",
						Name:           pgName,
						FirstSeenEpoch: evEpoch,
						FirstSeenState: wlState,
						CreationEpoch:  evCreationEp,
						RawObj:         rawObj,
						LQName:         lqName,
						MemberObjs:     newOrderedMap[string, map[string]any](),
					}
					incarnationsByKey[pgKey] = append(incarnationsByKey[pgKey], curPG)
					activeIncByKey[pgKey] = curPG
				}
				curPG.RawObj = rawObj
				if lqName != "" {
					curPG.LQName = lqName
				}
				mergeMKFields(curPG, evAssigned, evMKOrigin, evPrebuilt, evScrapedWL, evMKOriginUID)
				curPG.MemberObjs.Set(name, rawObj)
				if wlState == "NotAdmitted" && curPG.FirstSeenState != "NotAdmitted" {
					if curPG.NotAdmittedEpoch == nil || evEpoch < *curPG.NotAdmittedEpoch {
						epCopy := evEpoch
						curPG.NotAdmittedEpoch = &epCopy
					}
				}
				continue
			}
		}

		key := schema.OwnerKindNameKey{Namespace: ns, Kind: kind, Name: name}
		curInc := activeIncByKey[key]
		if curInc != nil && evType == "New" && curInc.CreationEpoch != nil && evCreationEp != nil && *evCreationEp > *curInc.CreationEpoch+0.5 {
			delete(activeIncByKey, key)
			curInc = nil
		}

		if curInc == nil {
			if _, exists := incarnationsByKey[key]; !exists {
				incarnationKeyOrder = append(incarnationKeyOrder, key)
			}
			var initRR *int
			if kind == "Deployment" && pl["readyReplicas"] != nil {
				if iv, ok := pyInt(pl["readyReplicas"]); ok {
					v := max(0, iv)
					initRR = &v
				}
			}
			curInc = &workflowIncarnation{
				IncID:                len(incarnationsByKey[key]),
				NS:                   ns,
				OrigNS:               origNS,
				Kind:                 kind,
				Name:                 name,
				ParentJS:             parentJS,
				FirstSeenEpoch:       evEpoch,
				FirstSeenState:       wlState,
				CreationEpoch:        evCreationEp,
				RawObj:               rawObj,
				LQName:               lqName,
				MemberObjs:           newOrderedMap[string, map[string]any](),
				ReadyReplicas:        initRR,
				AssignedClusterName:  evAssigned,
				MultiKueueOrigin:     evMKOrigin,
				MultiKueueOriginUID:  evMKOriginUID,
				PrebuiltWorkloadName: evPrebuilt,
				ScrapedWorkloadName:  evScrapedWL,
			}
			if kind == "Deployment" {
				initDepDoc := prepareDeploymentManifest(
					rawObj, curInc.LQName, opts.PauseImageOverride, opts.OverrideWorkloadNamespace,
					opts.Speedup, opts.MinPodDurationSec, opts.PreserveMultiKueue,
				)
				initDigest, err := deploymentSpecDigest(initDepDoc)
				if err != nil {
					return nil, err
				}
				curInc.LastPreparedManifest = initDepDoc
				curInc.LastSpecDigest = initDigest
			}
			incarnationsByKey[key] = append(incarnationsByKey[key], curInc)
			activeIncByKey[key] = curInc
		} else {
			if curInc.CreationEpoch == nil && evCreationEp != nil {
				curInc.CreationEpoch = evCreationEp
			}
			if lqName != "" {
				curInc.LQName = lqName
			}
			mergeMKFields(curInc, evAssigned, evMKOrigin, evPrebuilt, evScrapedWL, evMKOriginUID)
			if kind == "Deployment" {
				updDoc := prepareDeploymentManifest(
					rawObj, curInc.LQName, opts.PauseImageOverride, opts.OverrideWorkloadNamespace,
					opts.Speedup, opts.MinPodDurationSec, opts.PreserveMultiKueue,
				)
				updDigest, err := deploymentSpecDigest(updDoc)
				if err != nil {
					return nil, err
				}
				if evEpoch <= localT0Anchor+1e-6 && curInc.PendingNotAdmitted == nil {
					curInc.RawObj = rawObj
					curInc.LastPreparedManifest = updDoc
					curInc.LastSpecDigest = updDigest
					if pl["readyReplicas"] != nil {
						if iv, ok := pyInt(pl["readyReplicas"]); ok {
							v := max(0, iv)
							curInc.ReadyReplicas = &v
						}
					}
				} else if updDigest != curInc.LastSpecDigest {
					updTypes := classifyDeploymentSpecUpdate(curInc.LastPreparedManifest, updDoc, pl["updateTypes"])
					curInc.LastPreparedManifest = updDoc
					curInc.LastSpecDigest = updDigest
					updSpec := asMap(updDoc["spec"])
					updRep := 1
					if updSpec != nil && updSpec["replicas"] != nil {
						updRep = asInt(updSpec["replicas"], 1)
					}
					updPaused := asBool(updSpec["paused"])
					updTplHash := asString(pl["templateHash"])
					if updTplHash == "" {
						updTplHash = extractDeploymentTemplateHash(updDoc)
					}
					appliedUpdName := asString(asMap(updDoc["metadata"])["name"])
					if appliedUpdName == "" {
						appliedUpdName = name
					}
					rawUpdOff := max(0.0, evEpoch-opts.T0Epoch)
					curInc.Updates = append(curInc.Updates, ScheduledWorkflowUpdate{
						TargetWallOffsetSec: rawUpdOff / opts.Speedup,
						Seq:                 updSeq,
						RawOffsetSec:        rawUpdOff,
						RawOffsetFromT0Sec:  rawUpdOff,
						EventTimestamp:      evTSStr,
						ObjectKind:          kind,
						Name:                name,
						AppliedName:         appliedUpdName,
						Namespace:           ns,
						LocalQueueName:      curInc.LQName,
						IncarnationIndex:    curInc.IncID,
						Replicas:            updRep,
						Paused:              updPaused,
						TemplateHash:        updTplHash,
						UpdateTypes:         updTypes,
						Manifest:            updDoc,
					})
					updSeq++
				}
			} else {
				curInc.RawObj = rawObj
			}
		}

		if curInc.PendingNotAdmitted != nil {
			continue
		}
		if wlState == "NotAdmitted" {
			trig := "preempted_after_initial_admission"
			if curInc.FirstSeenState == "NotAdmitted" {
				trig = "initial_not_admitted"
			}
			curInc.PendingNotAdmitted = &pendingNotAdmitted{
				EvEpoch:       evEpoch,
				EvTSStr:       evTSStr,
				RawObj:        rawObj,
				LQName:        curInc.LQName,
				CreationEpoch: curInc.CreationEpoch,
				TriggerReason: trig,
				PGName:        pgName,
				Seq:           seq,
			}
			seq++
		}
	}

	return finalizeWorkflowIncarnations(
		incarnationsByKey,
		incarnationKeyOrder,
		execIndex,
		localT0Anchor,
		seq,
		skippedChildCount,
		opts,
	)
}
