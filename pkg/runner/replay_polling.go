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
	"container/heap"
	"context"
	"fmt"
	"io"
	"math"
	"sort"
	"time"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
)

type submittedBatchRecord struct {
	APIVersion        string
	Kind              string
	Namespace         string
	AppliedName       string
	SubmittedAt       time.Time
	PreExistingWLKeys map[[2]string]bool
	LastProbeAt       time.Time
	MemberPodNames    []string
}

type cancelledOwnerSpec struct {
	Namespace         string
	Kind              string
	Name              string
	PreExistingWLKeys map[[2]string]bool
}

type servingClass struct {
	IsServing      bool
	DeploymentName string
}

type liveServingEntry struct {
	DeploymentName string
	Doc            map[string]any
}

// singleClusterReplayState holds mutable state for one RunScenarioReplay execution.
type singleClusterReplayState struct {
	mgr     *chamber.ChamberManager
	client  *k8sclient.ChamberClient
	bundle  *ScenarioBundle
	speedup float64
	out     io.Writer

	liveNodeAlloc           map[string]map[string]float64
	nodeCapacityTimeline    []map[string]any
	retiredServingWorkloads map[[2]string]map[string]any

	evHeap               workflowHeap
	updHeap              updateHeap
	infHeap              infraHeap
	deferredQueueDeletes infraHeap
	delHeap              deletionHeap

	initialWLByKey     map[[2]string]InitialWorkloadPodGroup
	initialWLKeys      map[[2]string]bool
	initialDepIncKeys  map[OwnerKey]bool
	finiteInitialWLKey map[[2]string]bool

	resubmittedInitialWLs  map[[2]string]bool
	everSeenSchedWLKeys    map[[2]string]bool
	everFinishedSchedWLs   map[[2]string]bool
	everFinishedInitWLs    map[[2]string]bool
	cancelledSchedWLKeys   map[[2]string]bool
	cancelledOwnerSpecs    []cancelledOwnerSpec
	nodeFailedPodKeys      map[[2]string]bool
	vanishedAssumedFin     map[[2]string]bool
	absentPollCounts       map[[2]string]int
	submittedBatchRecords  map[OwnerKey]*submittedBatchRecord
	preExistingWLByInc     map[OwnerKey]map[[2]string]bool
	cancelledWorkflowCount int
	cancelledLogicalWLs    map[OwnerKey]bool
	cancelledUnsubmitted   map[OwnerKey]bool
	recreatedNames         map[[2]string]bool

	lqToCQ                map[[2]string]string
	cqToCohort            map[string]string
	cqToFlavors           map[string]map[string]bool
	submittedNonCancelled map[[2]string][3]string
	deferredInfraLogged   map[int]bool

	fifoGateWallSec      float64
	lastFIFOTierUnixSec  *int64
	fifoDeferredSeqs     map[int]bool
	pollIntervalSec      float64
	t0Start              time.Time
	hasPostT0PodGroups   bool
	pgLogicalByMemberInc map[OwnerKey]OwnerKey

	plannedLogicalWLs         map[OwnerKey]bool
	submittedLogicalWLs       map[OwnerKey]bool
	submittedFiniteLogicalWLs map[OwnerKey]bool
	resubmittedExtraWLs       int

	totalPlanned         int
	submittedCount       int
	finiteBatchSubmitted int
	finiteBatchCancelled int
	totalPodsSubmitted   int

	knownDeployNamesByNS        map[string]map[string]bool
	knownStandalonePodNamesByNS map[string]map[string]bool
	activeDeploymentReplicas    map[[2]string]int
	expectedCleanRetirements    map[[2]string]int
	retireEligibleWLs           map[[2]string]map[[2]string]bool
	upgradeActiveDeps           map[[2]string]bool
	deploymentPausedState       map[[2]string]bool
	deferredPausedUpgrade       map[[2]string]bool
	liveServingWLs              map[[2]string]liveServingEntry
	servingWLKeys               map[[2]string]bool
	nonServingWLKeys            map[[2]string]bool
	servingClassByWL            map[[2]string]servingClass
	ownerPodMissingWLs          map[[2]string]bool
	terminatedIncarnations      map[OwnerKey]bool
	scaleZeroDrainDeadline      *time.Time
}

func (s *singleClusterReplayState) recordNodeCapacitySnapshot(epoch float64) {
	totals := make(map[string]float64)
	for _, allocMap := range s.liveNodeAlloc {
		for rk, rv := range allocMap {
			if rv > 0 {
				totals[rk] += rv
			}
		}
	}
	capAny := make(map[string]any, len(totals))
	for rk, rv := range totals {
		capAny[rk] = rv
	}
	s.nodeCapacityTimeline = append(s.nodeCapacityTimeline, map[string]any{
		"epoch":    epoch,
		"capacity": capAny,
	})
}

func newSingleClusterReplayState(mgr *chamber.ChamberManager, bundle *ScenarioBundle, opts ReplayOptions) *singleClusterReplayState {
	s := &singleClusterReplayState{
		mgr:                         mgr,
		client:                      mgr.ChamberClient(),
		bundle:                      bundle,
		speedup:                     opts.Speedup,
		out:                         opts.Out,
		liveNodeAlloc:               make(map[string]map[string]float64),
		retiredServingWorkloads:     make(map[[2]string]map[string]any),
		initialWLByKey:              make(map[[2]string]InitialWorkloadPodGroup, len(bundle.InitialWorkloads)),
		initialWLKeys:               make(map[[2]string]bool, len(bundle.InitialWorkloads)),
		initialDepIncKeys:           make(map[OwnerKey]bool, len(bundle.InitialDeployments)),
		finiteInitialWLKey:          make(map[[2]string]bool),
		resubmittedInitialWLs:       make(map[[2]string]bool),
		everSeenSchedWLKeys:         make(map[[2]string]bool),
		everFinishedSchedWLs:        make(map[[2]string]bool),
		everFinishedInitWLs:         make(map[[2]string]bool),
		cancelledSchedWLKeys:        make(map[[2]string]bool),
		nodeFailedPodKeys:           make(map[[2]string]bool),
		vanishedAssumedFin:          make(map[[2]string]bool),
		absentPollCounts:            make(map[[2]string]int),
		submittedBatchRecords:       make(map[OwnerKey]*submittedBatchRecord),
		preExistingWLByInc:          make(map[OwnerKey]map[[2]string]bool),
		cancelledLogicalWLs:         make(map[OwnerKey]bool),
		cancelledUnsubmitted:        make(map[OwnerKey]bool),
		recreatedNames:              make(map[[2]string]bool),
		lqToCQ:                      make(map[[2]string]string),
		cqToCohort:                  make(map[string]string),
		cqToFlavors:                 make(map[string]map[string]bool),
		submittedNonCancelled:       make(map[[2]string][3]string),
		deferredInfraLogged:         make(map[int]bool),
		fifoDeferredSeqs:            make(map[int]bool),
		pgLogicalByMemberInc:        make(map[OwnerKey]OwnerKey),
		plannedLogicalWLs:           make(map[OwnerKey]bool),
		submittedLogicalWLs:         make(map[OwnerKey]bool),
		submittedFiniteLogicalWLs:   make(map[OwnerKey]bool),
		knownDeployNamesByNS:        make(map[string]map[string]bool),
		knownStandalonePodNamesByNS: make(map[string]map[string]bool),
		activeDeploymentReplicas:    make(map[[2]string]int),
		expectedCleanRetirements:    make(map[[2]string]int),
		retireEligibleWLs:           make(map[[2]string]map[[2]string]bool),
		upgradeActiveDeps:           make(map[[2]string]bool),
		deploymentPausedState:       make(map[[2]string]bool),
		deferredPausedUpgrade:       make(map[[2]string]bool),
		liveServingWLs:              make(map[[2]string]liveServingEntry),
		servingWLKeys:               make(map[[2]string]bool),
		nonServingWLKeys:            make(map[[2]string]bool),
		servingClassByWL:            make(map[[2]string]servingClass),
		ownerPodMissingWLs:          make(map[[2]string]bool),
		terminatedIncarnations:      make(map[OwnerKey]bool),
	}

	for _, nDoc := range bundle.Nodes {
		nName := asString(asMap(nDoc["metadata"])["name"])
		if nAlloc := ExtractNodeAlloc(nDoc); nName != "" && len(nAlloc) > 0 {
			s.liveNodeAlloc[nName] = nAlloc
		}
	}

	s.evHeap = append(workflowHeap(nil), bundle.ScheduledWorkflows...)
	heap.Init(&s.evHeap)
	s.updHeap = append(updateHeap(nil), bundle.ScheduledWorkflowUpdates...)
	heap.Init(&s.updHeap)
	s.infHeap = append(infraHeap(nil), bundle.ScheduledInfraEvents...)
	heap.Init(&s.infHeap)
	s.delHeap = append(deletionHeap(nil), bundle.ScheduledWorkflowDeletions...)
	heap.Init(&s.delHeap)

	for _, w := range bundle.InitialWorkloads {
		k := [2]string{w.Namespace, w.WorkloadName}
		s.initialWLByKey[k] = w
		s.initialWLKeys[k] = true
		allInf := true
		for _, p := range w.Pods {
			if !p.IsInfinite {
				allInf = false
				break
			}
		}
		if !allInf {
			s.finiteInitialWLKey[k] = true
		}
		if w.OwnerKind == "Pod" {
			addStringSet(s.knownStandalonePodNamesByNS, w.Namespace, w.OwnerName)
			for _, ps := range w.Pods {
				addStringSet(s.knownStandalonePodNamesByNS, w.Namespace, ps.Name)
				if ap := asString(asMap(ps.Manifest["metadata"])["name"]); ap != "" {
					addStringSet(s.knownStandalonePodNamesByNS, w.Namespace, ap)
				}
			}
		}
	}
	for _, idep := range bundle.InitialDeployments {
		s.initialDepIncKeys[OwnerKey{Namespace: idep.Namespace, Kind: "Deployment", Name: idep.Name, IncarnationIndex: idep.IncarnationIndex}] = true
		addStringSet(s.knownDeployNamesByNS, idep.Namespace, idep.AppliedName)
		depK := [2]string{idep.Namespace, idep.AppliedName}
		s.activeDeploymentReplicas[depK] = idep.DesiredReplicas
		s.deploymentPausedState[depK] = idep.Paused
		if idep.DesiredReplicas > 0 {
			s.submittedNonCancelled[depK] = [3]string{idep.Namespace, idep.LocalQueueName, idep.AppliedName}
		}
	}
	for _, d := range bundle.ScheduledWorkflowDeletions {
		if d.DeleteReason == "before_recreate" || d.HasLaterIncarnation {
			s.recreatedNames[[2]string{d.Namespace, d.AppliedName}] = true
		}
	}
	for _, qDoc := range bundle.PrereqAndQueueDocs {
		qKind := asString(qDoc["kind"])
		qMeta := asMap(qDoc["metadata"])
		qName := asString(qMeta["name"])
		if qKind == "LocalQueue" && qName != "" {
			qNS := asString(qMeta["namespace"])
			if qNS == "" {
				qNS = "default"
			}
			if cqRef := asString(asMap(qDoc["spec"])["clusterQueue"]); cqRef != "" {
				s.lqToCQ[[2]string{qNS, qName}] = cqRef
			}
		} else if qKind == "ClusterQueue" && qName != "" {
			cRef, flvs := ExtractCQFlavorsAndCohort(qDoc)
			s.cqToCohort[qName] = cRef
			s.cqToFlavors[qName] = flvs
		}
	}
	for _, ip := range bundle.InitialPods {
		addStringSet(s.knownStandalonePodNamesByNS, ip.Namespace, ip.Name)
		if ap := asString(asMap(ip.Manifest["metadata"])["name"]); ap != "" {
			addStringSet(s.knownStandalonePodNamesByNS, ip.Namespace, ap)
		}
	}
	for _, sw := range bundle.ScheduledWorkflows {
		apN := asString(asMap(sw.Manifest["metadata"])["name"])
		if apN == "" {
			apN = sw.Name
		}
		if sw.ObjectKind == "Deployment" {
			addStringSet(s.knownDeployNamesByNS, sw.Namespace, apN)
		} else if sw.ObjectKind == "Pod" {
			addStringSet(s.knownStandalonePodNamesByNS, sw.Namespace, sw.Name)
			addStringSet(s.knownStandalonePodNamesByNS, sw.Namespace, apN)
		}
		if pgN := itemPodGroupName(sw); pgN != "" {
			s.hasPostT0PodGroups = true
			lKey := OwnerKey{Namespace: sw.Namespace, Kind: "PodGroup", Name: pgN, IncarnationIndex: sw.IncarnationIndex}
			s.pgLogicalByMemberInc[OwnerKey{Namespace: sw.Namespace, Kind: sw.ObjectKind, Name: sw.Name, IncarnationIndex: sw.IncarnationIndex}] = lKey
			s.pgLogicalByMemberInc[OwnerKey{Namespace: sw.Namespace, Kind: sw.ObjectKind, Name: apN, IncarnationIndex: sw.IncarnationIndex}] = lKey
		}
		s.plannedLogicalWLs[logicalWLKey(sw)] = true
	}
	for _, su := range bundle.ScheduledWorkflowUpdates {
		if su.ObjectKind == "Deployment" {
			addStringSet(s.knownDeployNamesByNS, su.Namespace, su.AppliedName)
		}
	}

	s.totalPlanned = len(bundle.ScheduledWorkflows)
	extraDepPods := 0
	for _, d := range bundle.InitialDeployments {
		if d.DesiredReplicas > d.AdmittedReplicas {
			extraDepPods += d.DesiredReplicas - d.AdmittedReplicas
		}
	}
	s.totalPodsSubmitted = bundle.InitialWorkloadPodsCount() + extraDepPods + len(bundle.InitialPods)
	return s
}

func addStringSet(m map[string]map[string]bool, key, val string) {
	if val == "" {
		return
	}
	if m[key] == nil {
		m[key] = make(map[string]bool)
	}
	m[key][val] = true
}

func (s *singleClusterReplayState) isCancelledSchedWLKey(wk [2]string) bool {
	if s.cancelledSchedWLKeys[wk] {
		return true
	}
	for _, spec := range s.cancelledOwnerSpecs {
		if !spec.PreExistingWLKeys[wk] && wk[0] == spec.Namespace && WorkloadNameMatchesOwner(wk[1], spec.Kind, spec.Name) {
			s.cancelledSchedWLKeys[wk] = true
			return true
		}
	}
	return false
}

func (s *singleClusterReplayState) recordSchedWLProgress(snap chamber.ClusterStatusSnapshot, countAbsence bool) {
	presentMinusInit := make(map[[2]string]bool)
	for wk := range snap.PresentWorkloadKeys {
		if !s.initialWLKeys[wk] {
			presentMinusInit[wk] = true
		}
	}
	finishedMinusInit := make(map[[2]string]bool)
	for wk := range snap.FinishedWorkloadKeys {
		if !s.initialWLKeys[wk] {
			finishedMinusInit[wk] = true
		}
	}

	presentSched := make(map[[2]string]bool)
	for wk := range s.nonServingFinishedKeys(presentMinusInit) {
		if !s.isCancelledSchedWLKey(wk) {
			presentSched[wk] = true
			s.everSeenSchedWLKeys[wk] = true
		}
	}
	finishedSched := make(map[[2]string]bool)
	for wk := range s.nonServingFinishedKeys(finishedMinusInit) {
		if !s.isCancelledSchedWLKey(wk) {
			finishedSched[wk] = true
			s.everFinishedSchedWLs[wk] = true
		}
	}
	for wk := range s.cancelledSchedWLKeys {
		delete(s.everFinishedSchedWLs, wk)
	}
	for wk := range finishedSched {
		delete(s.vanishedAssumedFin, wk)
	}
	for wk := range s.vanishedAssumedFin {
		if presentSched[wk] && !finishedSched[wk] {
			delete(s.everFinishedSchedWLs, wk)
			delete(s.vanishedAssumedFin, wk)
		}
	}

	if countAbsence && snap.WorkloadsQueryOK {
		absentNow := make(map[[2]string]bool)
		for wk := range s.everSeenSchedWLKeys {
			if !snap.PresentWorkloadKeys[wk] && !s.everFinishedSchedWLs[wk] && !s.cancelledSchedWLKeys[wk] {
				absentNow[wk] = true
			}
		}
		for wkGone := range s.absentPollCounts {
			if !absentNow[wkGone] {
				delete(s.absentPollCounts, wkGone)
			}
		}
		for wkGone := range absentNow {
			s.absentPollCounts[wkGone]++
			if s.absentPollCounts[wkGone] >= 2 {
				s.everFinishedSchedWLs[wkGone] = true
				s.vanishedAssumedFin[wkGone] = true
				delete(s.absentPollCounts, wkGone)
			}
		}
	}
}

func (s *singleClusterReplayState) snapshotMatchingWLKeys(rNS, mKind, rName string) map[[2]string]bool {
	out := make(map[[2]string]bool)
	check := func(m map[[2]string]bool) {
		for wk := range m {
			if wk[0] == rNS && WorkloadNameMatchesOwner(wk[1], mKind, rName) {
				out[wk] = true
			}
		}
	}
	check(s.everSeenSchedWLKeys)
	check(s.everFinishedSchedWLs)
	check(s.cancelledSchedWLKeys)
	return out
}

func (s *singleClusterReplayState) clearCancelledOwnerSpecsFor(rNS, rKind, rName string) {
	if len(s.cancelledOwnerSpecs) == 0 {
		return
	}
	var remaining, matching []cancelledOwnerSpec
	for _, spec := range s.cancelledOwnerSpecs {
		if spec.Namespace == rNS && spec.Kind == rKind && spec.Name == rName {
			matching = append(matching, spec)
		} else {
			remaining = append(remaining, spec)
		}
	}
	if len(matching) == 0 {
		return
	}
	mark := func(m map[[2]string]bool) {
		for wk := range m {
			if wk[0] != rNS {
				continue
			}
			for _, spec := range matching {
				if !spec.PreExistingWLKeys[wk] && WorkloadNameMatchesOwner(wk[1], spec.Kind, spec.Name) {
					s.cancelledSchedWLKeys[wk] = true
					delete(s.everFinishedSchedWLs, wk)
					break
				}
			}
		}
	}
	mark(s.everSeenSchedWLKeys)
	mark(s.everFinishedSchedWLs)
	mark(s.cancelledSchedWLKeys)
	s.cancelledOwnerSpecs = remaining
}

func (s *singleClusterReplayState) reconcileVanishedUnseenWorkflows(ctx context.Context, snap chamber.ClusterStatusSnapshot, now time.Time) {
	if !snap.WorkloadsQueryOK || len(s.submittedBatchRecords) == 0 {
		return
	}
	accounted := 0
	seen := make(map[[2]string]bool)
	for wk := range s.everSeenSchedWLKeys {
		if !s.cancelledSchedWLKeys[wk] {
			seen[wk] = true
		}
	}
	for wk := range s.everFinishedSchedWLs {
		if !s.cancelledSchedWLKeys[wk] {
			seen[wk] = true
		}
	}
	accounted = len(seen)
	if accounted+s.finiteBatchCancelled >= s.finiteBatchSubmitted {
		return
	}
	graceSec := math.Max(2.0, s.pollIntervalSec*2.0)
	cooldownSec := math.Max(5.0, s.pollIntervalSec*4.0)
	const maxProbesPerPoll = 16

	knownByNS := make(map[string][]string)
	addKnown := func(m map[[2]string]bool) {
		for wk := range m {
			knownByNS[wk[0]] = append(knownByNS[wk[0]], wk[1])
		}
	}
	addKnown(s.everSeenSchedWLKeys)
	addKnown(s.everFinishedSchedWLs)
	addKnown(s.cancelledSchedWLKeys)

	type probeCand struct {
		lastProbe time.Time
		key       OwnerKey
		rec       *submittedBatchRecord
	}
	var cands []probeCand
	for recKey, rec := range s.submittedBatchRecords {
		matched := false
		for _, wN := range knownByNS[rec.Namespace] {
			if !rec.PreExistingWLKeys[[2]string{rec.Namespace, wN}] && WorkloadNameMatchesOwner(wN, rec.Kind, rec.AppliedName) {
				matched = true
				break
			}
		}
		if matched {
			delete(s.submittedBatchRecords, recKey)
			continue
		}
		if now.Sub(rec.SubmittedAt).Seconds() < graceSec {
			continue
		}
		if !rec.LastProbeAt.IsZero() && now.Sub(rec.LastProbeAt).Seconds() < cooldownSec {
			continue
		}
		cands = append(cands, probeCand{lastProbe: rec.LastProbeAt, key: recKey, rec: rec})
	}
	sort.Slice(cands, func(i, j int) bool {
		return cands[i].lastProbe.Before(cands[j].lastProbe)
	})
	limit := min(maxProbesPerPoll, len(cands))
	for _, c := range cands[:limit] {
		c.rec.LastProbeAt = now
		if c.rec.Kind == "PodGroup" && len(c.rec.MemberPodNames) > 0 {
			allGone := true
			for _, mpName := range c.rec.MemberPodNames {
				mpPath, err := deleteRESTPath("v1", "Pod", c.rec.Namespace, mpName)
				if err != nil {
					allGone = false
					break
				}
				stMP, _, _ := s.client.APIRequest(ctx, "GET", mpPath, nil, "", k8sclient.DefaultRequestOptions())
				if stMP != 404 {
					allGone = false
					break
				}
			}
			if allGone {
				vKey := [2]string{c.rec.Namespace, fmt.Sprintf("__vanished__/%s/%s#%d", c.rec.Kind, c.rec.AppliedName, c.key.IncarnationIndex)}
				s.everFinishedSchedWLs[vKey] = true
				delete(s.submittedBatchRecords, c.key)
			}
			continue
		}
		parentPath, err := deleteRESTPath(c.rec.APIVersion, c.rec.Kind, c.rec.Namespace, c.rec.AppliedName)
		if err != nil {
			continue
		}
		stParent, _, _ := s.client.APIRequest(ctx, "GET", parentPath, nil, "", k8sclient.DefaultRequestOptions())
		if stParent == 404 {
			vKey := [2]string{c.rec.Namespace, fmt.Sprintf("__vanished__/%s/%s#%d", c.rec.Kind, c.rec.AppliedName, c.key.IncarnationIndex)}
			s.everFinishedSchedWLs[vKey] = true
			delete(s.submittedBatchRecords, c.key)
		}
	}
}

func (s *singleClusterReplayState) checkAndResubmitEvictedInitialWorkloads(ctx context.Context, snap chamber.ClusterStatusSnapshot, wallElapsed float64) error {
	if len(s.initialWLKeys) == 0 {
		return nil
	}
	for wk := range snap.FinishedWorkloadKeys {
		if s.initialWLKeys[wk] {
			s.everFinishedInitWLs[wk] = true
		}
	}
	detectedEvicted := make(map[[2]string]bool)
	for wk := range snap.EvictedWorkloadKeys {
		if s.initialWLKeys[wk] && !s.everFinishedInitWLs[wk] {
			detectedEvicted[wk] = true
		}
	}
	if snap.WorkloadsQueryOK {
		for wk := range s.initialWLKeys {
			if !snap.PresentWorkloadKeys[wk] && !snap.FinishedWorkloadKeys[wk] && !s.everFinishedInitWLs[wk] {
				detectedEvicted[wk] = true
			}
		}
	}
	var newlyEvicted [][2]string
	for wk := range detectedEvicted {
		if !s.resubmittedInitialWLs[wk] && !s.everFinishedInitWLs[wk] {
			newlyEvicted = append(newlyEvicted, wk)
		}
	}
	sort.Slice(newlyEvicted, func(i, j int) bool {
		if newlyEvicted[i][0] != newlyEvicted[j][0] {
			return newlyEvicted[i][0] < newlyEvicted[j][0]
		}
		return newlyEvicted[i][1] < newlyEvicted[j][1]
	})

	for _, wlKey := range newlyEvicted {
		s.resubmittedInitialWLs[wlKey] = true
		iwl := s.initialWLByKey[wlKey]
		if iwl.ResubmitItem == nil {
			continue
		}
		it := *iwl.ResubmitItem
		if err := s.client.SSAApplyDoc(ctx, it.Manifest, ""); err != nil {
			return err
		}
		resubApplied := asString(asMap(it.Manifest["metadata"])["name"])
		if resubApplied == "" {
			resubApplied = it.Name
		}
		s.submittedNonCancelled[[2]string{it.Namespace, resubApplied}] = [3]string{it.Namespace, it.LocalQueueName, resubApplied}
		s.totalPlanned++
		s.submittedCount++
		s.resubmittedExtraWLs++
		resubLKey := logicalWLKey(it)
		s.submittedLogicalWLs[resubLKey] = true
		resubKind := asString(it.Manifest["kind"])
		if resubKind == "" {
			resubKind = it.ObjectKind
		}
		s.clearCancelledOwnerSpecsFor(it.Namespace, resubKind, resubApplied)
		if pgName := itemPodGroupName(it); pgName != "" {
			s.clearCancelledOwnerSpecsFor(it.Namespace, "PodGroup", pgName)
		}
		if it.ObjectKind != "Deployment" {
			s.submittedFiniteLogicalWLs[resubLKey] = true
			s.finiteBatchSubmitted++
			resubIncKey := OwnerKey{Namespace: it.Namespace, Kind: it.ObjectKind, Name: it.Name, IncarnationIndex: it.IncarnationIndex}
			resubPreExisting := s.snapshotMatchingWLKeys(it.Namespace, resubKind, resubApplied)
			s.preExistingWLByInc[resubIncKey] = resubPreExisting
			s.submittedBatchRecords[resubIncKey] = &submittedBatchRecord{
				APIVersion:        asString(it.Manifest["apiVersion"]),
				Kind:              resubKind,
				Namespace:         it.Namespace,
				AppliedName:       resubApplied,
				SubmittedAt:       time.Now(),
				PreExistingWLKeys: resubPreExisting,
			}
		}
		s.totalPodsSubmitted += it.PodCount
		if s.out != nil {
			lq := it.LocalQueueName
			if lq == "" {
				lq = "-"
			}
			fmt.Fprintf(
				s.out,
				"  ~ [t=%.2fs wall] Initial t0 PodGroup Workload '%s/%s' was preempted/evicted -> dynamically re-submitted %s '%s/%s' (queue=%s, pods=%d, pod_exec=%.2fs)\n",
				wallElapsed, iwl.Namespace, iwl.WorkloadName, it.ObjectKind, it.Namespace, it.Name, lq, it.PodCount, it.CompressedDurationSec,
			)
		}
	}
	return nil
}

func (s *singleClusterReplayState) scheduledDoneCount(snap chamber.ClusterStatusSnapshot) int {
	s.recordSchedWLProgress(snap, false)
	finNonCancel := 0
	for wk := range s.everFinishedSchedWLs {
		if !s.cancelledSchedWLKeys[wk] {
			finNonCancel++
		}
	}
	wlDone := finNonCancel + s.cancelledWorkflowCount
	if len(s.recreatedNames) > 0 || len(s.knownDeployNamesByNS) > 0 || s.cancelledWorkflowCount > 0 || s.hasPostT0PodGroups {
		return wlDone
	}
	jsDone := snap.JobSetsComplete + snap.JobSetsFailed
	if len(s.initialWLKeys) > 0 {
		return max(wlDone, jsDone)
	}
	if snap.WorkloadsQueryOK && (len(snap.PresentWorkloadKeys) > 0 || len(snap.EvictedWorkloadKeys) > 0 || len(snap.FinishedWorkloadKeys) > 0) {
		return max(wlDone, jsDone)
	}
	return max(wlDone, max(snap.WorkloadsFinished, jsDone))
}

func (s *singleClusterReplayState) finiteInitialWLsDone(snap chamber.ClusterStatusSnapshot) bool {
	for wlKey := range s.finiteInitialWLKey {
		if snap.FinishedWorkloadKeys[wlKey] ||
			s.everFinishedInitWLs[wlKey] ||
			s.resubmittedInitialWLs[wlKey] ||
			snap.EvictedWorkloadKeys[wlKey] ||
			(snap.WorkloadsQueryOK && !snap.PresentWorkloadKeys[wlKey]) {
			continue
		}
		return false
	}
	return true
}
