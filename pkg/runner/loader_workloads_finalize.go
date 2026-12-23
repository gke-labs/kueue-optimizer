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
	"sort"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func finalizeWorkflowIncarnations(
	incarnationsByKey map[schema.OwnerKindNameKey][]*workflowIncarnation,
	incarnationKeyOrder []schema.OwnerKindNameKey,
	execIndex *schema.ExecutionTimeIndex,
	localT0Anchor float64,
	seq int,
	skippedChildCount int,
	opts scheduleWorkflowsOptions,
) (*scheduleWorkflowsResult, error) {
	var allScheduledItems []ScheduledWorkflow
	var scheduledUpdates []ScheduledWorkflowUpdate
	var scheduledDeletions []ScheduledWorkflowDeletion
	var admittedCandidates []*admittedInitialCandidate
	var skippedAdmitted [][3]string
	suppressedWorkerMKKeys := map[schema.NamespaceNameKey]bool{}
	suppressedWorkerMKNamesByNS := map[string]map[string]bool{}
	delSeq := 0

	addSuppressedMKName := func(ns, nm string) {
		if nm == "" {
			return
		}
		if suppressedWorkerMKNamesByNS[ns] == nil {
			suppressedWorkerMKNamesByNS[ns] = map[string]bool{}
		}
		suppressedWorkerMKNamesByNS[ns][nm] = true
	}

	for _, key := range incarnationKeyOrder {
		incs := incarnationsByKey[key]
		var priorDelEpoch *float64
		for _, inc := range incs {
			if inc.DeletedEpoch != nil && *inc.DeletedEpoch <= localT0Anchor+1e-6 {
				continue
			}
			incIdx := inc.IncID
			info := execIndex.Lookup(inc.OrigNS, inc.Kind, inc.Name, &schema.LookupOptions{
				ParentJobSetName: inc.ParentJS,
				CreationEpoch:    inc.CreationEpoch,
				IncarnationIndex: &incIdx,
			})

			orderedMembers := sortedMapValues(inc.MemberObjs)
			if orderedMembers == nil {
				orderedMembers = []*unstructured.Unstructured{}
			}

			if isWorkerMultiKueueCopy(inc.MultiKueueOrigin, inc.PrebuiltWorkloadName, inc.MultiKueueOriginUID, info, opts.IsMultiKueueWorker) {
				if inc.FirstSeenState != "NotAdmitted" {
					admittedCandidates = append(admittedCandidates, newAdmittedCandidateFromInc(inc, info, orderedMembers))
				} else {
					suppressedWorkerMKKeys[schema.NamespaceNameKey{Namespace: inc.NS, Name: inc.Name}] = true
					addSuppressedMKName(inc.NS, inc.Name)
					if inc.ScrapedWorkloadName != "" {
						suppressedWorkerMKKeys[schema.NamespaceNameKey{Namespace: inc.NS, Name: inc.ScrapedWorkloadName}] = true
					}
					if inc.PrebuiltWorkloadName != "" {
						suppressedWorkerMKKeys[schema.NamespaceNameKey{Namespace: inc.NS, Name: inc.PrebuiltWorkloadName}] = true
					}
					if inc.PendingNotAdmitted != nil && inc.PendingNotAdmitted.PGName != "" {
						suppressedWorkerMKKeys[schema.NamespaceNameKey{Namespace: inc.NS, Name: inc.PendingNotAdmitted.PGName}] = true
						addSuppressedMKName(inc.NS, inc.PendingNotAdmitted.PGName)
					}
					if info != nil {
						if info.WorkloadName != "" {
							suppressedWorkerMKKeys[schema.NamespaceNameKey{Namespace: inc.NS, Name: info.WorkloadName}] = true
						}
						if info.OwnerName != "" {
							suppressedWorkerMKKeys[schema.NamespaceNameKey{Namespace: inc.NS, Name: info.OwnerName}] = true
							addSuppressedMKName(inc.NS, info.OwnerName)
						}
					}
				}
				continue
			}

			if inc.PendingNotAdmitted != nil {
				pna := inc.PendingNotAdmitted
				rawDur, foundInIdx, hasExplicitPodAnn, err := resolveWorkflowExecDuration(
					pna.RawObj, execIndex, inc.OrigNS, inc.Kind, inc.Name,
					opts.DefaultExecSec, opts.InterruptedDurationMultiplier, opts.InterruptedDurationOverride,
					pna.CreationEpoch, inc.IncID, inc.ParentJS, pna.PGName,
				)
				if err != nil {
					return nil, err
				}
				rawOff := max(0.0, pna.EvEpoch-opts.T0Epoch)
				effCreationEp := pna.EvEpoch
				if pna.CreationEpoch != nil {
					effCreationEp = *pna.CreationEpoch
				}
				sw := buildScheduledWorkflowItem(buildScheduledWorkflowParams{
					RawObj:                       pna.RawObj,
					Kind:                         inc.Kind,
					Name:                         inc.Name,
					Namespace:                    inc.NS,
					LocalQueueName:               pna.LQName,
					WorkloadState:                "NotAdmitted",
					TriggerReason:                pna.TriggerReason,
					EventTimestamp:               pna.EvTSStr,
					RawOffsetSec:                 rawOff,
					RawOffsetFromT0Sec:           rawOff,
					Seq:                          pna.Seq,
					RawDurationSec:               rawDur,
					IndexedFromExecutionTime:     foundInIdx,
					CreationEpoch:                effCreationEp,
					IncarnationIndex:             inc.IncID,
					HasExplicitPodExecAnnotation: hasExplicitPodAnn,
					Speedup:                      opts.Speedup,
					MinPodDurationSec:            opts.MinPodDurationSec,
					PauseImageOverride:           opts.PauseImageOverride,
					OverrideWorkloadNamespace:    opts.OverrideWorkloadNamespace,
					PreserveMultiKueue:           opts.PreserveMultiKueue,
					ScaleByWaves:                 foundInIdx || !hasExplicitPodAnn,
				})
				inc.ScheduledItem = &sw
			}

			if len(inc.Updates) > 0 {
				scheduledUpdates = append(scheduledUpdates, inc.Updates...)
			}

			preemptFromExecIndex := false
			if inc.ScheduledItem == nil && inc.FirstSeenState != "NotAdmitted" && inc.Kind != "PodGroup" && inc.Kind != "Deployment" {
				var candIntEpochs []float64
				if info != nil {
					candIntEpochs = append(candIntEpochs, info.PreemptedEpochs...)
					candIntEpochs = append(candIntEpochs, info.RequeueableInterruptedEpochs...)
					sort.Float64s(candIntEpochs)
				}
				if info != nil && len(candIntEpochs) > 0 {
					preemptEpoch := candIntEpochs[0]
					preemptFromExecIndex = true
					rawObjMap := unstructuredObject(inc.RawObj)
					existingPodAnn, hasExplicitPodAnn := schema.ExtractExistingPodExecSeconds(rawObjMap)
					fallbackDur := opts.DefaultExecSec
					if hasExplicitPodAnn && existingPodAnn > 0 {
						fallbackDur = existingPodAnn
					}
					wfTrueDur, wfMult := schema.ExtractWorkflowTrueDurationAndMultiplier(rawObjMap)
					rawDur, err := info.ResolvedDurationSec(fallbackDur, &schema.ResolveDurationOptions{
						InterruptedDurationMultiplier: opts.InterruptedDurationMultiplier,
						InterruptedDurationOverride:   opts.InterruptedDurationOverride,
						WorkflowTrueDurationSec:       wfTrueDur,
						WorkflowMissingMultiplier:     wfMult,
					})
					if err != nil {
						return nil, err
					}
					rawOff := max(0.0, preemptEpoch-opts.T0Epoch)
					preemptISO := schema.FormatEpochISO(&preemptEpoch, true)
					effCreationEp := inc.FirstSeenEpoch
					if inc.CreationEpoch != nil {
						effCreationEp = *inc.CreationEpoch
					}
					sw := buildScheduledWorkflowItem(buildScheduledWorkflowParams{
						RawObj:                       inc.RawObj,
						Kind:                         inc.Kind,
						Name:                         inc.Name,
						Namespace:                    inc.NS,
						LocalQueueName:               inc.LQName,
						WorkloadState:                "NotAdmitted",
						TriggerReason:                "preempted_after_initial_admission",
						EventTimestamp:               preemptISO,
						RawOffsetSec:                 rawOff,
						RawOffsetFromT0Sec:           rawOff,
						Seq:                          seq,
						RawDurationSec:               rawDur,
						IndexedFromExecutionTime:     true,
						CreationEpoch:                effCreationEp,
						IncarnationIndex:             inc.IncID,
						HasExplicitPodExecAnnotation: hasExplicitPodAnn,
						Speedup:                      opts.Speedup,
						MinPodDurationSec:            opts.MinPodDurationSec,
						PauseImageOverride:           opts.PauseImageOverride,
						OverrideWorkloadNamespace:    opts.OverrideWorkloadNamespace,
						PreserveMultiKueue:           opts.PreserveMultiKueue,
						ScaleByWaves:                 true,
					})
					inc.ScheduledItem = &sw
					seq++
				}
			}

			var expandedLWS []ScheduledWorkflow
			if inc.ScheduledItem != nil {
				if inc.Kind == "LeaderWorkerSet" {
					lwsSrc := inc.RawObj
					if inc.PendingNotAdmitted != nil && inc.PendingNotAdmitted.RawObj != nil {
						lwsSrc = inc.PendingNotAdmitted.RawObj
					}
					var err error
					expandedLWS, err = expandLeaderWorkerSetScheduledItems(*inc.ScheduledItem, lwsSrc, &seq)
					if err != nil {
						return nil, err
					}
					allScheduledItems = append(allScheduledItems, expandedLWS...)
				} else {
					allScheduledItems = append(allScheduledItems, *inc.ScheduledItem)
				}
			} else {
				skippedAdmitted = append(skippedAdmitted, [3]string{key.Namespace, key.Kind, key.Name})
			}

			hasLaterIncarnation := (inc.IncID + 1) < len(incs)
			effDelEpoch := inc.DeletedEpoch
			effDelTSStr := inc.DeletedTSStr
			if effDelEpoch == nil && hasLaterIncarnation {
				nextEp := incs[inc.IncID+1].FirstSeenEpoch
				synth := max(localT0Anchor+0.01, nextEp-0.05)
				effDelEpoch = &synth
				effDelTSStr = schema.FormatEpochISO(&synth, true)
			}

			if inc.FirstSeenState != "NotAdmitted" {
				cand := newAdmittedCandidateFromInc(inc, info, orderedMembers)
				cand.PreemptItem = inc.ScheduledItem
				if len(expandedLWS) > 0 {
					cand.PreemptSeqs = make([]int, len(expandedLWS))
					for i, rep := range expandedLWS {
						cand.PreemptSeqs[i] = rep.Seq
					}
				}
				cand.PreemptItemFromExecIndex = preemptFromExecIndex
				cand.NotAdmittedEpoch = inc.NotAdmittedEpoch
				if cand.DeletedEpoch == nil && effDelEpoch != nil {
					cand.DeletedEpoch = effDelEpoch
					cand.DeletedTSStr = effDelTSStr
				}
				cand.PriorDeletedEpoch = priorDelEpoch
				admittedCandidates = append(admittedCandidates, cand)
			}
			priorDelEpoch = effDelEpoch

			if effDelEpoch != nil && *effDelEpoch > localT0Anchor+1e-6 {
				hasDeletedReason := false
				if info != nil {
					for _, r := range info.InterruptionReasons {
						if r == "Deleted" {
							hasDeletedReason = true
							break
						}
					}
				}
				completedCleanly := info != nil &&
					info.FullDurationSec != nil &&
					*info.FullDurationSec > 0 &&
					!hasDeletedReason &&
					(info.FullEndEpoch == nil || *info.FullEndEpoch <= *effDelEpoch+1.0)

				if !completedCleanly || hasLaterIncarnation {
					var mAPI, mKind, appliedName string
					if inc.ScheduledItem != nil {
						if inc.ScheduledItem.Manifest != nil {
							mAPI = inc.ScheduledItem.Manifest.GetAPIVersion()
							mKind = inc.ScheduledItem.Manifest.GetKind()
							appliedName = inc.ScheduledItem.Manifest.GetName()
						}
						if appliedName == "" {
							appliedName = inc.Name
						}
					} else {
						mAPI, mKind = defaultManifestGVKForKind(inc.Kind)
						appliedName = inc.Name
						if inc.RawObj != nil && len(inc.RawObj.Object) > 0 && inc.Kind != "PodGroup" {
							tmpDoc, _ := InjectPodExecutionTimeAndSanitizeWorkflow(inc.RawObj, SanitizeWorkflowOptions{
								ExecStr:                  "1",
								RawDurationSec:           1.0,
								CompressedDurationSec:    1.0,
								PauseImageOverride:       opts.PauseImageOverride,
								OverrideNamespace:        opts.OverrideWorkloadNamespace,
								Speedup:                  opts.Speedup,
								TranslateUnsupportedCRDs: true,
								PreserveMultiKueue:       opts.PreserveMultiKueue,
								LocalQueueName:           inc.LQName,
							})
							if tmpDoc != nil && len(tmpDoc.Object) > 0 {
								if v := tmpDoc.GetAPIVersion(); v != "" {
									mAPI = v
								}
								if v := tmpDoc.GetKind(); v != "" {
									mKind = v
								}
								if v := tmpDoc.GetName(); v != "" {
									appliedName = v
								}
							}
						}
					}
					rawDelOff := max(0.0, *effDelEpoch-opts.T0Epoch)
					delReason := "cancelled"
					if completedCleanly && hasLaterIncarnation {
						delReason = "before_recreate"
					}
					if len(expandedLWS) > 1 {
						for _, repSW := range expandedLWS {
							var repApplied string
							if repSW.Manifest != nil {
								repApplied = repSW.Manifest.GetName()
							}
							if repApplied == "" {
								repApplied = repSW.Name
							}
							scheduledDeletions = append(scheduledDeletions, ScheduledWorkflowDeletion{
								TargetWallOffsetSec: rawDelOff / opts.Speedup,
								Seq:                 delSeq,
								RawOffsetSec:        rawDelOff,
								RawOffsetFromT0Sec:  rawDelOff,
								EventTimestamp:      effDelTSStr,
								ObjectKind:          inc.Kind,
								ManifestKind:        mKind,
								ManifestAPIVersion:  mAPI,
								Name:                repSW.Name,
								CanonicalOwnerName:  inc.Name,
								AppliedName:         repApplied,
								Namespace:           inc.NS,
								DeleteReason:        delReason,
								IncarnationIndex:    inc.IncID,
								HasLaterIncarnation: hasLaterIncarnation,
							})
							delSeq++
						}
					} else {
						scheduledDeletions = append(scheduledDeletions, ScheduledWorkflowDeletion{
							TargetWallOffsetSec: rawDelOff / opts.Speedup,
							Seq:                 delSeq,
							RawOffsetSec:        rawDelOff,
							RawOffsetFromT0Sec:  rawDelOff,
							EventTimestamp:      effDelTSStr,
							ObjectKind:          inc.Kind,
							ManifestKind:        mKind,
							ManifestAPIVersion:  mAPI,
							Name:                inc.Name,
							AppliedName:         appliedName,
							Namespace:           inc.NS,
							DeleteReason:        delReason,
							IncarnationIndex:    inc.IncID,
							HasLaterIncarnation: hasLaterIncarnation,
						})
						delSeq++
					}
				}
			}
		}
	}

	sortScheduledWorkflows(allScheduledItems)
	sort.SliceStable(scheduledUpdates, func(i, j int) bool { return lessScheduledUpdate(scheduledUpdates[i], scheduledUpdates[j]) })
	sort.SliceStable(scheduledDeletions, func(i, j int) bool { return lessScheduledDeletion(scheduledDeletions[i], scheduledDeletions[j]) })

	return &scheduleWorkflowsResult{
		ScheduledWorkflows:          allScheduledItems,
		ScheduledUpdates:            scheduledUpdates,
		ScheduledDeletions:          scheduledDeletions,
		AdmittedCandidates:          admittedCandidates,
		SkippedAdmitted:             skippedAdmitted,
		SkippedChildCount:           skippedChildCount,
		SuppressedWorkerMKKeys:      suppressedWorkerMKKeys,
		SuppressedWorkerMKNamesByNS: suppressedWorkerMKNamesByNS,
	}, nil
}

func newAdmittedCandidateFromInc(inc *workflowIncarnation, info *schema.WorkloadExecutionInfo, orderedMembers []*unstructured.Unstructured) *admittedInitialCandidate {
	return &admittedInitialCandidate{
		Namespace:            inc.NS,
		OrigNamespace:        inc.OrigNS,
		Kind:                 inc.Kind,
		Name:                 inc.Name,
		LocalQueueName:       inc.LQName,
		RawObj:               inc.RawObj,
		ExecInfo:             info,
		FromWorkflowsJSON:    true,
		MemberObjs:           orderedMembers,
		FirstSeenEpoch:       inc.FirstSeenEpoch,
		CreationEpoch:        inc.CreationEpoch,
		DeletedEpoch:         inc.DeletedEpoch,
		DeletedTSStr:         inc.DeletedTSStr,
		IncarnationIndex:     inc.IncID,
		ReadyReplicas:        inc.ReadyReplicas,
		AssignedClusterName:  inc.AssignedClusterName,
		MultiKueueOrigin:     inc.MultiKueueOrigin,
		MultiKueueOriginUID:  inc.MultiKueueOriginUID,
		PrebuiltWorkloadName: inc.PrebuiltWorkloadName,
		ScrapedWorkloadName:  inc.ScrapedWorkloadName,
	}
}
