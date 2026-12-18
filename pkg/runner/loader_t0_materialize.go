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
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/utils/ptr"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func buildT0ResubmitItem(
	cand *admittedInitialCandidate,
	cIdx int,
	nextSeq *int,
	lqName, admitISO string,
	execIndex *schema.ExecutionTimeIndex,
	opts initialBuildOptions,
) (*ScheduledWorkflow, error) {
	if !(cand.FromWorkflowsJSON && t0HasObject(cand.RawObj) && cand.Kind != "PodGroup") {
		return nil, nil
	}
	rawDurFull, foundIdx, hasExplicit, err := resolveWorkflowExecDuration(
		cand.RawObj, execIndex, cand.OrigNamespace, cand.Kind, cand.Name,
		opts.DefaultExecSec, opts.InterruptedDurationMultiplier, opts.InterruptedDurationOverride,
		cand.CreationEpoch, cand.IncarnationIndex, "", "",
	)
	if err != nil {
		return nil, err
	}
	creEp := opts.T0Epoch
	if cand.CreationEpoch != nil {
		creEp = *cand.CreationEpoch
	}
	seq := 100000 + cIdx
	if nextSeq != nil {
		seq = *nextSeq
		*nextSeq++
	}
	sw := buildScheduledWorkflowItem(buildScheduledWorkflowParams{
		RawObj:                       cand.RawObj,
		Kind:                         cand.Kind,
		Name:                         cand.Name,
		Namespace:                    cand.Namespace,
		LocalQueueName:               lqName,
		WorkloadState:                "NotAdmitted",
		TriggerReason:                "preempted_after_initial_admission",
		EventTimestamp:               admitISO,
		RawOffsetSec:                 0.0,
		RawOffsetFromT0Sec:           0.0,
		Seq:                          seq,
		RawDurationSec:               rawDurFull,
		IndexedFromExecutionTime:     foundIdx,
		CreationEpoch:                creEp,
		IncarnationIndex:             cand.IncarnationIndex,
		HasExplicitPodExecAnnotation: hasExplicit,
		Speedup:                      opts.Speedup,
		MinPodDurationSec:            opts.MinPodDurationSec,
		PauseImageOverride:           opts.PauseImageOverride,
		OverrideWorkloadNamespace:    opts.OverrideWorkloadNamespace,
		PreserveMultiKueue:           opts.PreserveMultiKueue,
		ScaleByWaves:                 foundIdx || !hasExplicit,
		ExtraPodAnnotations:          map[string]string{"kueue-optimizer.gke.io/preempted-t0-resubmit": "true"},
	})
	return &sw, nil
}

type workloadChunkContext struct {
	WLK8sName      string
	LQName         string
	PCName         string
	TotalGroupPods int
	TotalGroups    int
	CQDoc          *kueuev1beta2.ClusterQueue
	ParsedInfra    *parsedInfra
	WFTrueDur      *float64
	WFMult         *float64
	Opts           initialBuildOptions
}

func buildPodSetSpecAndMembers(
	cand *admittedInitialCandidate,
	pts []schema.ScrapedPodEntry,
	roleHash, psHint string,
	groupIndex int,
	nsUsedPods map[string]bool,
	ctx workloadChunkContext,
) (kueuev1beta2.PodSet, kueuev1beta2.PodSetAssignment, []InitialPodSpec, bool, error) {
	ns := cand.Namespace
	opts := ctx.Opts
	repReqs := extractPodResourceRequests(pts[0].Payload)
	placements := make([]string, len(pts))
	firstPlacedNode := ""
	for i, pt := range pts {
		placements[i] = t0PodPlacement(pt.Payload)
		if firstPlacedNode == "" && placements[i] != "" {
			firstPlacedNode = placements[i]
		}
	}
	var scrapedPSAs []kueuev1beta2.PodSetAssignment
	if cand.ExecInfo != nil {
		scrapedPSAs = cand.ExecInfo.PodSetAssignments
	}
	psa, psaUsesTAS := resolvePodSetAssignmentForGroup(
		roleHash, len(pts), repReqs, placements, ctx.CQDoc, ctx.ParsedInfra,
		scrapedPSAs, psHint, groupIndex, ctx.TotalGroups,
	)

	wfExtraTols := tolerationsFromCandidate(cand)
	groupExtraTols := append([]corev1.Toleration(nil), wfExtraTols...)
	psMemberSpecs := make([]InitialPodSpec, 0, len(pts))

	for _, pt := range pts {
		effDelEp, err := resolveT0PodEndEpoch(cand, pt.DeleteEpoch, opts, ctx.WFTrueDur, ctx.WFMult, "min_duration", false)
		if err != nil {
			return kueuev1beta2.PodSet{}, kueuev1beta2.PodSetAssignment{}, nil, false, err
		}
		remCompressed, isInf, execStr := computeCompressedPodDuration(opts.EffectiveStartEpoch, effDelEp, opts)
		placement := t0PodPlacement(pt.Payload)
		if psaUsesTAS && placement == "" && firstPlacedNode != "" {
			placement = firstPlacedNode
		}
		k8sPodName := allocateK8sName(pt.PodName, nsUsedPods, "p", true)

		pLabels := map[string]string{
			"kueue-optimizer.gke.io/initial-pod": "true",
			"kueue-optimizer.gke.io/testrunner":  "true",
			"kueue.x-k8s.io/managed":             "true",
			"kueue.x-k8s.io/pod-group-name":      ctx.WLK8sName,
			"kueue.x-k8s.io/queue-name":          ctx.LQName,
		}
		if ctx.PCName != "" {
			pLabels["kueue.x-k8s.io/priority-class"] = ctx.PCName
		}

		pAnns := map[string]string{
			"kueue.x-k8s.io/pod-group-total-count":              strconv.Itoa(ctx.TotalGroupPods),
			"kueue.x-k8s.io/role-hash":                          roleHash,
			"kueue.x-k8s.io/retriable-in-group":                 "false",
			"kueue.x-k8s.io/workload":                           ctx.WLK8sName,
			"kueue-optimizer.gke.io/pod-execution-time-seconds": execStr,
			"kueue-optimizer.gke.io/original-name":              pt.PodName,
			"kueue-optimizer.gke.io/original-namespace":         pt.Namespace,
		}
		if psaUsesTAS {
			pAnns["kueue.x-k8s.io/podset-unconstrained-topology"] = "true"
		}
		if isInf {
			pAnns["kueue-optimizer.gke.io/infinite-duration"] = "true"
		}

		nodeTols := tolerationsFromNodeTaints(ctx.ParsedInfra.Nodes[placement])
		podExtraTols := make([]corev1.Toleration, 0, len(wfExtraTols)+len(nodeTols))
		podExtraTols = append(podExtraTols, wfExtraTols...)
		podExtraTols = append(podExtraTols, nodeTols...)
		groupExtraTols = append(groupExtraTols, nodeTols...)

		podManifest := buildKWOKPausePodManifest(
			k8sPodName, ns, pLabels, pAnns, opts.pauseImg(), repReqs, placement, podExtraTols,
		)
		psMemberSpecs = append(psMemberSpecs, InitialPodSpec{
			Name:                 k8sPodName,
			Namespace:            ns,
			Placement:            placement,
			ResourceRequest:      copyStringMap(repReqs),
			RemainingDurationSec: remCompressed,
			IsInfinite:           isInf,
			Manifest:             podManifest,
			AggregatedPodCount:   1,
		})
	}

	maxRem := psMemberSpecs[0].RemainingDurationSec
	allInf := true
	for _, p := range psMemberSpecs {
		if p.RemainingDurationSec > maxRem {
			maxRem = p.RemainingDurationSec
		}
		if !p.IsInfinite {
			allInf = false
		}
	}
	repExecStr := schema.FormatPodExecutionSeconds(maxRem, opts.MinPodDurationSec)

	tplLabels := map[string]string{
		"kueue.x-k8s.io/managed":        "true",
		"kueue.x-k8s.io/pod-group-name": ctx.WLK8sName,
		"kueue.x-k8s.io/queue-name":     ctx.LQName,
	}
	if ctx.PCName != "" {
		tplLabels["kueue.x-k8s.io/priority-class"] = ctx.PCName
	}
	tplAnns := map[string]string{
		"kueue.x-k8s.io/pod-group-total-count":              strconv.Itoa(ctx.TotalGroupPods),
		"kueue.x-k8s.io/role-hash":                          roleHash,
		"kueue.x-k8s.io/retriable-in-group":                 "false",
		"kueue-optimizer.gke.io/pod-execution-time-seconds": repExecStr,
	}
	if psaUsesTAS {
		tplAnns["kueue.x-k8s.io/podset-unconstrained-topology"] = "true"
	}
	if allInf {
		tplAnns["kueue-optimizer.gke.io/infinite-duration"] = "true"
	}

	psSpecEntry := kueuev1beta2.PodSet{
		Name:  kueuev1beta2.PodSetReference(roleHash),
		Count: int32(len(pts)),
		Template: corev1.PodTemplateSpec{
			ObjectMeta: metav1.ObjectMeta{
				Labels:      tplLabels,
				Annotations: tplAnns,
			},
			Spec: buildKWOKPausePodSpec(opts.pauseImg(), repReqs, "", groupExtraTols),
		},
	}
	if psaUsesTAS {
		psSpecEntry.TopologyRequest = &kueuev1beta2.PodSetTopologyRequest{
			Unconstrained: ptr.To(true),
		}
	}
	return psSpecEntry, psa, psMemberSpecs, psaUsesTAS, nil
}

// materializeInitialWorkloadsForCandidate splits T0-admitted multi-replica LeaderWorkerSets into
// independent per-replica InitialWorkloadPodGroups (each with its own single-replica ResubmitItem
// and RawParentManifest) to match upstream Kueue LWS per-replica admission/preemption semantics,
// delegating all other kinds directly to materializeInitialWorkloadChunks.
func materializeInitialWorkloadsForCandidate(
	cand *admittedInitialCandidate,
	candPods []schema.ScrapedPodEntry,
	cIdx int,
	nextResubSeq *int,
	lqName, cqName string,
	pi *parsedInfra,
	usedWLNamesByNS map[string]map[string]bool,
	usedPodNamesByNS map[string]map[string]bool,
	admitISO string,
	resubmitItem *ScheduledWorkflow,
	opts initialBuildOptions,
) ([]InitialWorkloadPodGroup, error) {
	if cand.Kind == "LeaderWorkerSet" && t0HasObject(cand.RawObj) {
		lwsSpec := schema.AsMap(cand.RawObj.Object["spec"])
		replicas := 1
		if lwsSpec != nil && lwsSpec["replicas"] != nil {
			var err error
			replicas, err = parseBoundedLWSReplicas(lwsSpec["replicas"], cand.Namespace, cand.Name, 1)
			if err != nil {
				return nil, err
			}
		}
		if replicas > 1 {
			var repResubs []ScheduledWorkflow
			if resubmitItem != nil {
				var err error
				repResubs, err = expandLeaderWorkerSetScheduledItems(*resubmitItem, cand.RawObj, nextResubSeq)
				if err != nil {
					return nil, err
				}
			}
			podsByReplica := make([][]schema.ScrapedPodEntry, replicas)
			var unassigned []schema.ScrapedPodEntry
			namePrefix := cand.Name + "-"
			for _, pt := range candPods {
				matched := false
				if pt.Payload != nil && len(pt.Payload.Labels) > 0 {
					if rawGI := strings.TrimSpace(pt.Payload.Labels["leaderworkerset.sigs.k8s.io/group-index"]); rawGI != "" {
						if gi, err := strconv.Atoi(rawGI); err == nil && gi >= 0 && gi < replicas {
							podsByReplica[gi] = append(podsByReplica[gi], pt)
							matched = true
						}
					}
				}
				if !matched && cand.Name != "" && strings.HasPrefix(pt.PodName, namePrefix) {
					rest := strings.TrimPrefix(pt.PodName, namePrefix)
					tok := rest
					if dash := strings.IndexByte(rest, '-'); dash >= 0 {
						tok = rest[:dash]
					}
					if gi, err := strconv.Atoi(tok); err == nil && gi >= 0 && gi < replicas {
						podsByReplica[gi] = append(podsByReplica[gi], pt)
						matched = true
					}
				}
				if !matched {
					unassigned = append(unassigned, pt)
				}
			}
			if len(unassigned) > 0 {
				// Balance unassigned/synthesized pods per PodSet across replicas while accounting
				// for pods already assigned to each replica on partial scrapes. If any pod lacks
				// podSetName (e.g., real scraped pods without podSetName mixed with synthesized
				// pods that carry podSetName), key every pod uniformly by canonical resource
				// profile so existing and unassigned pods share the same bucket space.
				podSetNameOf := func(pt schema.ScrapedPodEntry) string {
					if pt.Payload == nil {
						return ""
					}
					return strings.TrimSpace(pt.Payload.PodSetName)
				}
				allHavePodSetName := true
				for rIdx := 0; rIdx < replicas && allHavePodSetName; rIdx++ {
					for _, existing := range podsByReplica[rIdx] {
						if podSetNameOf(existing) == "" {
							allHavePodSetName = false
							break
						}
					}
				}
				if allHavePodSetName {
					for _, pt := range unassigned {
						if podSetNameOf(pt) == "" {
							allHavePodSetName = false
							break
						}
					}
				}
				podSetKey := func(pt schema.ScrapedPodEntry) string {
					if allHavePodSetName {
						return "ps:" + podSetNameOf(pt)
					}
					return "prof:" + canonicalResourceProfile(extractPodResourceRequests(pt.Payload))
				}
				countsByReplicaAndPS := make([]map[string]int, replicas)
				for rIdx := 0; rIdx < replicas; rIdx++ {
					countsByReplicaAndPS[rIdx] = map[string]int{}
					for _, existing := range podsByReplica[rIdx] {
						countsByReplicaAndPS[rIdx][podSetKey(existing)]++
					}
				}
				for _, pt := range unassigned {
					pk := podSetKey(pt)
					bestIdx := 0
					for rIdx := 1; rIdx < replicas; rIdx++ {
						cR := countsByReplicaAndPS[rIdx][pk]
						cB := countsByReplicaAndPS[bestIdx][pk]
						if cR < cB || (cR == cB && len(podsByReplica[rIdx]) < len(podsByReplica[bestIdx])) {
							bestIdx = rIdx
						}
					}
					podsByReplica[bestIdx] = append(podsByReplica[bestIdx], pt)
					countsByReplicaAndPS[bestIdx][pk]++
				}
			}

			var out []InitialWorkloadPodGroup
			for rIdx := 0; rIdx < replicas; rIdx++ {
				if len(podsByReplica[rIdx]) == 0 {
					continue
				}
				repSuffix := fmt.Sprintf("-r%d", rIdx)
				repCand := *cand
				repCand.Name = cand.Name + repSuffix
				repCand.SplitLWSOwnerName = cand.Name
				repCand.SplitLWSReplicaIndex = rIdx
				repCand.SplitLWSReplicaCount = replicas
				// Scope MultiKueue linking identifiers per replica so matchInitialLinks links each
				// replica 1-to-1 instead of cross-merging all replicas onto identical parent keys.
				if repCand.ScrapedWorkloadName != "" {
					repCand.ScrapedWorkloadName += repSuffix
				}
				if repCand.PrebuiltWorkloadName != "" {
					repCand.PrebuiltWorkloadName += repSuffix
				}
				if repCand.MultiKueueOriginUID != "" {
					repCand.MultiKueueOriginUID += repSuffix
				}
				if cand.ExecInfo != nil {
					repExec := *cand.ExecInfo
					if repExec.WorkloadName != "" {
						repExec.WorkloadName += repSuffix
					}
					if repExec.PrebuiltWorkloadName != "" {
						repExec.PrebuiltWorkloadName += repSuffix
					}
					if repExec.MultiKueueOriginUID != "" {
						repExec.MultiKueueOriginUID += repSuffix
					}
					repCand.ExecInfo = &repExec
				}
				repRaw := schema.CloneUnstructured(cand.RawObj)
				if rSpec := schema.EnsureMap(repRaw.Object, "spec"); rSpec != nil {
					rSpec["replicas"] = int64(1)
				}
				if rMeta := schema.EnsureMap(repRaw.Object, "metadata"); rMeta != nil {
					// Keep metadata.name as the original LWS owner name here; RawParentManifest
					// applies formatLWSReplicaName after sanitization so long names hash identically
					// to expandLeaderWorkerSetScheduledItems without prefix-truncation collisions.
					rMeta["name"] = cand.Name
					rLbls := schema.EnsureMap(rMeta, "labels")
					rLbls["leaderworkerset.sigs.k8s.io/name"] = formatLWSNameLabelValue(cand.Name)
					rLbls["leaderworkerset.sigs.k8s.io/group-index"] = strconv.Itoa(rIdx)
					for _, mkKey := range []string{"kueue.x-k8s.io/multikueue-origin-uid", "kueue.x-k8s.io/prebuilt-workload-name"} {
						if v := schema.FormatScalar(rLbls[mkKey]); v != "" {
							rLbls[mkKey] = v + repSuffix
						}
					}
					if rAnns := schema.AsMap(rMeta["annotations"]); rAnns != nil {
						for _, mkKey := range []string{"kueue.x-k8s.io/multikueue-origin-uid", "kueue.x-k8s.io/prebuilt-workload-name", "kueue.x-k8s.io/workload"} {
							if v := schema.FormatScalar(rAnns[mkKey]); v != "" {
								rAnns[mkKey] = v + repSuffix
							}
						}
						rMeta["annotations"] = rAnns
					}
				}
				repCand.RawObj = repRaw
				var repResubPtr *ScheduledWorkflow
				if rIdx < len(repResubs) {
					cp := repResubs[rIdx]
					repResubPtr = &cp
				}
				wls, err := materializeInitialWorkloadChunks(
					&repCand, podsByReplica[rIdx], cIdx*100+rIdx, lqName, cqName, pi,
					usedWLNamesByNS, usedPodNamesByNS, admitISO, repResubPtr, opts,
				)
				if err != nil {
					return nil, err
				}
				out = append(out, wls...)
			}
			if len(out) > 0 {
				return out, nil
			}
		}
	}
	return materializeInitialWorkloadChunks(
		cand, candPods, cIdx, lqName, cqName, pi,
		usedWLNamesByNS, usedPodNamesByNS, admitISO, resubmitItem, opts,
	)
}

func materializeInitialWorkloadChunks(
	cand *admittedInitialCandidate,
	candPods []schema.ScrapedPodEntry,
	cIdx int,
	lqName, cqName string,
	pi *parsedInfra,
	usedWLNamesByNS map[string]map[string]bool,
	usedPodNamesByNS map[string]map[string]bool,
	admitISO string,
	resubmitItem *ScheduledWorkflow,
	opts initialBuildOptions,
) ([]InitialWorkloadPodGroup, error) {
	ns := cand.Namespace
	cqDoc := pi.CQs[cqName]

	type groupKey struct {
		psHint  string
		profile string
	}
	type groupEntry struct {
		key groupKey
		pts []schema.ScrapedPodEntry
	}
	groupIdx := map[groupKey]int{}
	var groupEntries []groupEntry
	for _, pt := range candPods {
		reqsRaw := extractPodResourceRequests(pt.Payload)
		psHint := ""
		if pt.Payload != nil {
			psHint = pt.Payload.PodSetName
		}
		if psHint == "" {
			psHint = "main"
		}
		gk := groupKey{psHint: psHint, profile: canonicalResourceProfile(reqsRaw)}
		if idx, exists := groupIdx[gk]; exists {
			groupEntries[idx].pts = append(groupEntries[idx].pts, pt)
		} else {
			groupIdx[gk] = len(groupEntries)
			groupEntries = append(groupEntries, groupEntry{key: gk, pts: []schema.ScrapedPodEntry{pt}})
		}
	}

	// Chunk into <= 8 PodSets per Workload to satisfy Kueue's CRD MaxItems=8 limit.
	var chunks [][]groupEntry
	for i := 0; i < len(groupEntries); i += 8 {
		end := min(len(groupEntries), i+8)
		chunks = append(chunks, groupEntries[i:end])
	}

	rawLbls := unstructuredMetaStringMap(cand.RawObj, "labels")
	rawAnns := unstructuredMetaStringMap(cand.RawObj, "annotations")
	pcName, prioVal, err := resolveCandidatePriority(cand, pi, rawLbls, rawAnns)
	if err != nil {
		return nil, err
	}

	var baseWLRaw string
	switch {
	case cand.Kind == "PodGroup":
		if cand.ExecInfo != nil && cand.ExecInfo.WorkloadName != "" {
			baseWLRaw = cand.ExecInfo.WorkloadName
		} else if cand.Name != "" {
			baseWLRaw = cand.Name
		} else {
			baseWLRaw = fmt.Sprintf("pg-init-%d", cIdx)
		}
	case cand.FromWorkflowsJSON && t0HasObject(cand.RawObj):
		if cand.Name != "" {
			baseWLRaw = "t0pg-" + cand.Name
		} else {
			baseWLRaw = fmt.Sprintf("t0pg-init-%d", cIdx)
		}
	default:
		if cand.ExecInfo != nil && cand.ExecInfo.WorkloadName != "" {
			baseWLRaw = cand.ExecInfo.WorkloadName
		} else if cand.Name != "" {
			baseWLRaw = "pg-" + cand.Name
		} else {
			baseWLRaw = fmt.Sprintf("pg-init-%d", cIdx)
		}
	}

	var candWFTrue, candWFMult *float64
	if t0HasObject(cand.RawObj) {
		candWFTrue, candWFMult = schema.ExtractWorkflowTrueDurationAndMultiplier(cand.RawObj.Object)
	}
	origAgeSec := computeInitialAgeSec(cand, opts.EffectiveStartEpoch, opts.Speedup)
	var outWorkloads []InitialWorkloadPodGroup

	for chunkIdx, chunk := range chunks {
		candWLBase := baseWLRaw
		if len(chunks) > 1 {
			candWLBase = fmt.Sprintf("%s-%d", baseWLRaw, chunkIdx)
		}
		if usedWLNamesByNS[ns] == nil {
			usedWLNamesByNS[ns] = map[string]bool{}
		}
		wlK8sName := allocateK8sName(candWLBase, usedWLNamesByNS[ns], "pg", false)

		totalGroupPods := 0
		for _, ge := range chunk {
			totalGroupPods += len(ge.pts)
		}
		podSetsSpec := make([]kueuev1beta2.PodSet, 0, len(chunk))
		podSetAssignments := make([]kueuev1beta2.PodSetAssignment, 0, len(chunk))
		var groupPodSpecs []InitialPodSpec
		anyTAS := false
		if usedPodNamesByNS[ns] == nil {
			usedPodNamesByNS[ns] = map[string]bool{}
		}

		chunkCtx := workloadChunkContext{
			WLK8sName:      wlK8sName,
			LQName:         lqName,
			PCName:         pcName,
			TotalGroupPods: totalGroupPods,
			TotalGroups:    len(chunk),
			CQDoc:          cqDoc,
			ParsedInfra:    pi,
			WFTrueDur:      candWFTrue,
			WFMult:         candWFMult,
			Opts:           opts,
		}
		for gIdx, ge := range chunk {
			h := sha256.Sum256([]byte(fmt.Sprintf("%d:%s:%s", gIdx, ge.key.psHint, ge.key.profile)))
			roleHash := hex.EncodeToString(h[:])[:8]
			psSpecEntry, psa, psMembers, psaUsesTAS, err := buildPodSetSpecAndMembers(
				cand, ge.pts, roleHash, ge.key.psHint, gIdx, usedPodNamesByNS[ns], chunkCtx,
			)
			if err != nil {
				return nil, err
			}
			if psaUsesTAS {
				anyTAS = true
			}
			podSetsSpec = append(podSetsSpec, psSpecEntry)
			podSetAssignments = append(podSetAssignments, psa)
			groupPodSpecs = append(groupPodSpecs, psMembers...)
		}

		wlLabels := map[string]string{
			"kueue-optimizer.gke.io/initial-workload": "true",
			"kueue-optimizer.gke.io/testrunner":       "true",
		}
		if pcName != "" {
			wlLabels["kueue.x-k8s.io/priority-class"] = pcName
		}

		effPrio := int32(0)
		if prioVal != nil {
			effPrio = int32(*prioVal)
		}
		wlSpec := kueuev1beta2.WorkloadSpec{
			Active:    ptr.To(true),
			QueueName: kueuev1beta2.LocalQueueName(lqName),
			Priority:  ptr.To(effPrio),
			PodSets:   podSetsSpec,
		}
		if pcName != "" {
			wlSpec.PriorityClassRef = kueuev1beta2.NewWorkloadPriorityClassRef(pcName)
		}

		wlManifest := &kueuev1beta2.Workload{
			TypeMeta: metav1.TypeMeta{
				APIVersion: kueuev1beta2.SchemeGroupVersion.String(),
				Kind:       "Workload",
			},
			ObjectMeta: metav1.ObjectMeta{
				Name:      wlK8sName,
				Namespace: ns,
				Labels:    wlLabels,
				Annotations: map[string]string{
					"kueue.x-k8s.io/is-group-workload":           "true",
					"kueue-optimizer.gke.io/original-owner-kind": cand.Kind,
					"kueue-optimizer.gke.io/original-owner-name": cand.Name,
				},
			},
			Spec: wlSpec,
		}
		wlStatus := buildPreAdmittedWorkloadStatus(
			cqName, podSetAssignments, admitISO,
			"Pre-admitted initial running workload at scenario start",
			nil, "",
		)

		var rawParentDoc *unstructured.Unstructured
		if chunkIdx == 0 && opts.PreserveMultiKueue && cand.FromWorkflowsJSON && t0HasObject(cand.RawObj) && cand.Kind != "PodGroup" {
			repRemSec := opts.MinPodDurationSec
			allPodsInf := len(groupPodSpecs) > 0
			for _, p := range groupPodSpecs {
				if p.RemainingDurationSec > repRemSec {
					repRemSec = p.RemainingDurationSec
				}
				if !p.IsInfinite {
					allPodsInf = false
				}
			}
			if len(groupPodSpecs) == 0 && isWorkflowMarkedInfinite(cand.RawObj) {
				allPodsInf = true
			}
			repExecP := schema.FormatPodExecutionSeconds(repRemSec, opts.MinPodDurationSec)
			var extraAnns map[string]string
			if allPodsInf {
				extraAnns = map[string]string{"kueue-optimizer.gke.io/infinite-duration": "true"}
			}
			rawParentDoc, _ = InjectPodExecutionTimeAndSanitizeWorkflow(cand.RawObj, SanitizeWorkflowOptions{
				ExecStr:                  repExecP,
				RawDurationSec:           repRemSec * opts.Speedup,
				CompressedDurationSec:    repRemSec,
				PauseImageOverride:       opts.PauseImageOverride,
				OverrideNamespace:        opts.OverrideWorkloadNamespace,
				ExtraPodAnnotations:      extraAnns,
				Speedup:                  opts.Speedup,
				ScaleByWaves:             !allPodsInf,
				MinPodDurationSec:        opts.MinPodDurationSec,
				TranslateUnsupportedCRDs: true,
				PreserveMultiKueue:       true,
				LocalQueueName:           cand.LocalQueueName,
			})
			if t0HasObject(rawParentDoc) && cand.Kind == "LeaderWorkerSet" && cand.SplitLWSOwnerName != "" {
				pMeta := schema.EnsureMap(rawParentDoc.Object, "metadata")
				pAnn := schema.EnsureMap(pMeta, "annotations")
				pMeta["name"] = formatLWSReplicaName(cand.SplitLWSOwnerName, schema.FormatScalar(pMeta["name"]), cand.SplitLWSReplicaIndex, maxWorkflowNameLen(rawParentDoc, "JobSet"), pAnn)
			}
		}

		ei := cand.ExecInfo
		execInitialCluster := ""
		if ei != nil {
			execInitialCluster = ei.InitialAssignedClusterName()
		}
		assignedCluster := firstNonEmpty(execInitialCluster, cand.AssignedClusterName)
		mkOrigin := firstNonEmpty(
			func() string {
				if ei != nil {
					return ei.MultiKueueOrigin
				}
				return ""
			}(),
			cand.MultiKueueOrigin,
			rawLbls["kueue.x-k8s.io/multikueue-origin"],
			rawAnns["kueue.x-k8s.io/multikueue-origin"],
		)
		mkOriginUID := firstNonEmpty(
			func() string {
				if ei != nil {
					return ei.MultiKueueOriginUID
				}
				return ""
			}(),
			cand.MultiKueueOriginUID,
			rawLbls["kueue.x-k8s.io/multikueue-origin-uid"],
			rawAnns["kueue.x-k8s.io/multikueue-origin-uid"],
		)
		prebuiltWL := firstNonEmpty(
			func() string {
				if ei != nil {
					return ei.PrebuiltWorkloadName
				}
				return ""
			}(),
			cand.PrebuiltWorkloadName,
			rawLbls["kueue.x-k8s.io/prebuilt-workload-name"],
			rawAnns["kueue.x-k8s.io/prebuilt-workload-name"],
		)
		scrapedWL := firstNonEmpty(
			func() string {
				if ei != nil {
					return ei.WorkloadName
				}
				return ""
			}(),
			cand.ScrapedWorkloadName,
			rawAnns["kueue.x-k8s.io/workload"],
		)

		var chunkResub *ScheduledWorkflow
		if chunkIdx == 0 {
			chunkResub = resubmitItem
		}
		var scrapedPSAsCopy []kueuev1beta2.PodSetAssignment
		if ei != nil && len(ei.PodSetAssignments) > 0 {
			scrapedPSAsCopy = make([]kueuev1beta2.PodSetAssignment, len(ei.PodSetAssignments))
			for i := range ei.PodSetAssignments {
				scrapedPSAsCopy[i] = *ei.PodSetAssignments[i].DeepCopy()
			}
		}

		outWorkloads = append(outWorkloads, InitialWorkloadPodGroup{
			WorkloadName:             wlK8sName,
			Namespace:                ns,
			LocalQueueName:           lqName,
			ClusterQueueName:         cqName,
			OwnerKind:                cand.Kind,
			OwnerName:                cand.Name,
			PriorityClassName:        pcName,
			Priority:                 prioVal,
			IsTAS:                    anyTAS,
			Pods:                     groupPodSpecs,
			WorkloadManifest:         wlManifest,
			WorkloadStatus:           wlStatus,
			ResubmitItem:             chunkResub,
			OriginalAgeSec:           origAgeSec,
			AssignedClusterName:      assignedCluster,
			MultiKueueOrigin:         mkOrigin,
			MultiKueueOriginUID:      mkOriginUID,
			PrebuiltWorkloadName:     prebuiltWL,
			ScrapedWorkloadName:      scrapedWL,
			ChunkIndex:               chunkIdx,
			ChunkCount:               len(chunks),
			RawParentManifest:        rawParentDoc,
			ScrapedPodSetAssignments: scrapedPSAsCopy,
			CQDoc:                    cqDoc,
			SplitLWSOwnerName:        cand.SplitLWSOwnerName,
			SplitLWSReplicaIndex:     cand.SplitLWSReplicaIndex,
			SplitLWSReplicaCount:     cand.SplitLWSReplicaCount,
		})
	}
	return outWorkloads, nil
}
