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
	"sync"
	"time"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/metrics"
)

type mkInfraEntry struct {
	TargetWallOffsetSec float64
	ClusterKey          string
	Seq                 int
	Event               ScheduledInfraEvent
}

type mkInfraHeap []mkInfraEntry

func (h mkInfraHeap) Len() int { return len(h) }
func (h mkInfraHeap) Less(i, j int) bool {
	if h[i].TargetWallOffsetSec != h[j].TargetWallOffsetSec {
		return h[i].TargetWallOffsetSec < h[j].TargetWallOffsetSec
	}
	if h[i].ClusterKey != h[j].ClusterKey {
		return h[i].ClusterKey < h[j].ClusterKey
	}
	return h[i].Seq < h[j].Seq
}
func (h mkInfraHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *mkInfraHeap) Push(x any)   { *h = append(*h, x.(mkInfraEntry)) }
func (h *mkInfraHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[:n-1]
	return item
}

type mkDeleteEntry struct {
	TargetWallOffsetSec float64
	ClusterKey          string
	Seq                 int
	Event               ScheduledWorkflowDeletion
}

type mkDeleteHeap []mkDeleteEntry

func (h mkDeleteHeap) Len() int { return len(h) }
func (h mkDeleteHeap) Less(i, j int) bool {
	if h[i].TargetWallOffsetSec != h[j].TargetWallOffsetSec {
		return h[i].TargetWallOffsetSec < h[j].TargetWallOffsetSec
	}
	if h[i].ClusterKey != h[j].ClusterKey {
		return h[i].ClusterKey < h[j].ClusterKey
	}
	return h[i].Seq < h[j].Seq
}
func (h mkDeleteHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *mkDeleteHeap) Push(x any)   { *h = append(*h, x.(mkDeleteEntry)) }
func (h *mkDeleteHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[:n-1]
	return item
}

type clusterQueueTrackers struct {
	LQToCQ      map[[2]string]string
	CQToCohort  map[string]string
	CQToFlavors map[string]map[string]bool
}

func buildQueueTrackers(bundle *ScenarioBundle) *clusterQueueTrackers {
	qt := &clusterQueueTrackers{
		LQToCQ:      make(map[[2]string]string),
		CQToCohort:  make(map[string]string),
		CQToFlavors: make(map[string]map[string]bool),
	}
	for _, doc := range bundle.PrereqAndQueueDocs {
		meta := asMap(doc["metadata"])
		name := asString(meta["name"])
		if name == "" {
			continue
		}
		switch asString(doc["kind"]) {
		case "LocalQueue":
			ns := asString(meta["namespace"])
			if ns == "" {
				ns = "default"
			}
			qt.LQToCQ[[2]string{ns, name}] = asString(asMap(doc["spec"])["clusterQueue"])
		case "ClusterQueue":
			qt.CQToCohort[name], qt.CQToFlavors[name] = ExtractCQFlavorsAndCohort(doc)
		}
	}
	return qt
}

// clusterProgress tracks workload completion for one MultiKueue chamber.
type clusterProgress struct {
	Namespaces              []string
	FiniteInit              map[[2]string]bool
	CancelledInit           map[[2]string]bool
	ResubmittedInit         map[[2]string]bool
	Submitted               []OwnerKey
	SubmittedDeployments    []OwnerKey
	Cancelled               map[OwnerKey]bool
	WorkloadOf              map[OwnerKey]string
	Finished                map[[2]string]bool
	Seen                    map[[2]string]bool
	AbsentSince             map[[2]string]time.Time
	VanishedAssumedFinished map[[2]string]bool
	SubmittedAt             map[OwnerKey]time.Time
	LastProbeAt             map[OwnerKey]time.Time
	OwnerAPIVersion         map[OwnerKey]string
}

func newClusterProgress(namespaces []string, finiteInit map[[2]string]bool) *clusterProgress {
	cp := &clusterProgress{
		Namespaces:              append([]string(nil), namespaces...),
		FiniteInit:              make(map[[2]string]bool, len(finiteInit)),
		CancelledInit:           make(map[[2]string]bool),
		ResubmittedInit:         make(map[[2]string]bool),
		Cancelled:               make(map[OwnerKey]bool),
		WorkloadOf:              make(map[OwnerKey]string),
		Finished:                make(map[[2]string]bool),
		Seen:                    make(map[[2]string]bool, len(finiteInit)),
		AbsentSince:             make(map[[2]string]time.Time),
		VanishedAssumedFinished: make(map[[2]string]bool),
		SubmittedAt:             make(map[OwnerKey]time.Time),
		LastProbeAt:             make(map[OwnerKey]time.Time),
		OwnerAPIVersion:         make(map[OwnerKey]string),
	}
	for k := range finiteInit {
		cp.FiniteInit[k] = true
		cp.Seen[k] = true
	}
	return cp
}

func (p *clusterProgress) Observe(
	finishedNow map[[2]string]bool,
	workloadByOwner map[[3]string]string,
	present map[[2]string]bool,
	now time.Time,
) {
	for k := range p.VanishedAssumedFinished {
		if present[k] && !finishedNow[k] {
			delete(p.Finished, k)
			delete(p.VanishedAssumedFinished, k)
		}
	}
	for k := range finishedNow {
		p.Finished[k] = true
		delete(p.VanishedAssumedFinished, k)
	}

	usedWLKeys := make(map[[2]string]bool)
	for o, wn := range p.WorkloadOf {
		if wn != "" {
			usedWLKeys[[2]string{o.Namespace, wn}] = true
		}
	}
	for k := range p.FiniteInit {
		if !p.CancelledInit[k] && !p.ResubmittedInit[k] {
			usedWLKeys[k] = true
		}
	}

	for _, owner := range p.Submitted {
		if _, bound := p.WorkloadOf[owner]; bound || p.Cancelled[owner] {
			continue
		}
		wlName := workloadByOwner[[3]string{owner.Namespace, owner.Kind, owner.Name}]
		if wlName != "" && usedWLKeys[[2]string{owner.Namespace, wlName}] {
			wlName = ""
		}
		if wlName == "" {
			for fk := range finishedNow {
				if !usedWLKeys[fk] && fk[0] == owner.Namespace && WorkloadNameMatchesOwner(fk[1], owner.Kind, owner.Name) {
					wlName = fk[1]
					break
				}
			}
		}
		if wlName != "" {
			p.WorkloadOf[owner] = wlName
			boundKey := [2]string{owner.Namespace, wlName}
			usedWLKeys[boundKey] = true
			if present[boundKey] && !finishedNow[boundKey] {
				delete(p.Finished, boundKey)
				delete(p.VanishedAssumedFinished, boundKey)
			}
		}
	}

	tracked := make(map[[2]string]bool)
	for k := range p.FiniteInit {
		if !p.CancelledInit[k] && !p.ResubmittedInit[k] {
			tracked[k] = true
		}
	}
	for owner, wn := range p.WorkloadOf {
		if !p.Cancelled[owner] && wn != "" {
			tracked[[2]string{owner.Namespace, wn}] = true
		}
	}
	for k := range tracked {
		if p.Finished[k] {
			continue
		}
		if present[k] {
			p.Seen[k] = true
			delete(p.AbsentSince, k)
		} else if p.Seen[k] {
			since, ok := p.AbsentSince[k]
			if !ok {
				p.AbsentSince[k] = now
			} else if now.Sub(since).Seconds() >= VanishedWorkloadGraceSec {
				p.Finished[k] = true
				p.VanishedAssumedFinished[k] = true
				delete(p.AbsentSince, k)
			}
		}
	}
}

func (p *clusterProgress) AllDone() bool {
	for k := range p.FiniteInit {
		if !p.CancelledInit[k] && !p.ResubmittedInit[k] && !p.Finished[k] {
			return false
		}
	}
	for _, owner := range p.Submitted {
		if p.Cancelled[owner] {
			continue
		}
		wn := p.WorkloadOf[owner]
		if wn == "" || !p.Finished[[2]string{owner.Namespace, wn}] {
			return false
		}
	}
	return true
}

type detailedWorkloadPoll struct {
	Finished        map[[2]string]bool
	WorkloadByOwner map[[3]string]string
	Present         map[[2]string]bool
	Evicted         map[[2]string]bool
	RawWorkloads    []map[string]any
}

func pollWorkloadsDetailed(ctx context.Context, mgr *chamber.ChamberManager, namespaces []string, fastFail bool, timeout time.Duration) (*detailedWorkloadPoll, error) {
	client := mgr.ChamberClient()
	if client == nil {
		return nil, fmt.Errorf("chamber client is nil")
	}
	path := kueueAPI + "/workloads"
	if len(namespaces) == 1 {
		path = fmt.Sprintf("%s/namespaces/%s/workloads", kueueAPI, namespaces[0])
	}
	reqOpts := k8sclient.DefaultRequestOptions()
	if fastFail {
		reqOpts = k8sclient.FastFailRequestOptions(timeout)
	}
	workloads, err := client.ListItems(ctx, path, reqOpts)
	if err != nil {
		return nil, err
	}

	nsFilter := make(map[string]bool, len(namespaces))
	for _, ns := range namespaces {
		nsFilter[ns] = true
	}
	res := &detailedWorkloadPoll{
		Finished:        make(map[[2]string]bool),
		WorkloadByOwner: make(map[[3]string]string),
		Present:         make(map[[2]string]bool),
		Evicted:         make(map[[2]string]bool),
		RawWorkloads:    workloads,
	}
	type ownerRank struct {
		notDeleting int
		cts         string
		name        string
	}
	ranked := make(map[[3]string]ownerRank)
	for _, wl := range workloads {
		meta := asMap(wl["metadata"])
		ns := asString(meta["namespace"])
		if ns == "" {
			ns = "default"
		}
		name := asString(meta["name"])
		if name == "" || (len(nsFilter) > 0 && !nsFilter[ns]) {
			continue
		}
		wk := [2]string{ns, name}
		res.Present[wk] = true

		finCond := findCondition(wl, "Finished")
		finTrue := finCond != nil && asString(finCond["status"]) == "True"
		finSucceeded := finTrue && asString(finCond["reason"]) == "Succeeded"
		specActive, hasActive := asMap(wl["spec"])["active"].(bool)
		isDeactivated := hasActive && !specActive && !hasConditionTrue(wl, "Admitted")
		isGroupWL := asString(asMap(meta["annotations"])["kueue.x-k8s.io/is-group-workload"]) == "true"
		isEvictedOrPreempted := hasConditionTrue(wl, "Evicted") || hasConditionTrue(wl, "Preempted")

		if isEvictedOrPreempted && !finSucceeded {
			res.Evicted[wk] = true
		}
		if isDeactivated || (finTrue && (finSucceeded || !(isGroupWL && isEvictedOrPreempted))) {
			res.Finished[wk] = true
		}

		notDeleting := 1
		if meta["deletionTimestamp"] != nil {
			notDeleting = 0
		}
		r := ownerRank{notDeleting: notDeleting, cts: asString(meta["creationTimestamp"]), name: name}
		for _, rawRef := range asSlice(meta["ownerReferences"]) {
			ref := asMap(rawRef)
			if ref == nil || asString(ref["name"]) == "" {
				continue
			}
			ok := [3]string{ns, asString(ref["kind"]), asString(ref["name"])}
			prev, exists := ranked[ok]
			if !exists || r.notDeleting > prev.notDeleting || (r.notDeleting == prev.notDeleting && (r.cts > prev.cts || (r.cts == prev.cts && r.name > prev.name))) {
				ranked[ok] = r
			}
		}
	}
	for ok, r := range ranked {
		res.WorkloadByOwner[ok] = r.name
	}
	return res, nil
}

func replayedInitialDeployments(key string, b *ScenarioBundle) []InitialDeploymentBootstrap {
	if key == ManagementClusterKey && len(b.Nodes) == 0 {
		return nil
	}
	return b.InitialDeployments
}

func countT0WorkloadsAndPods(mkBundle *MultiKueueScenarioBundle, t0State *FederationT0State) (int, int) {
	if t0State != nil && (t0State.T0WorkloadCount > 0 || t0State.T0PodCount > 0) {
		return t0State.T0WorkloadCount, t0State.T0PodCount
	}
	hasMgrNodes := len(mkBundle.Management.Nodes) > 0
	var mgrLocal []InitialWorkloadPodGroup
	if hasMgrNodes {
		mgrLocal = mkBundle.ManagementLocalInitialWorkloads
	}
	wlCnt := len(mkBundle.InitialLinks) + len(mgrLocal)
	podCnt := 0
	for _, lk := range mkBundle.InitialLinks {
		podCnt += len(lk.SourceIWL().Pods)
	}
	for _, w := range mgrLocal {
		podCnt += len(w.Pods)
	}
	if hasMgrNodes {
		wlCnt += len(mkBundle.Management.InitialDeployments)
		for _, d := range mkBundle.Management.InitialDeployments {
			podCnt += d.AdmittedReplicas
		}
		podCnt += len(mkBundle.Management.InitialPods)
	}
	for _, wb := range mkBundle.Workers {
		wlCnt += len(wb.LocalInitialWorkloads) + len(wb.Bundle.InitialDeployments)
		for _, w := range wb.LocalInitialWorkloads {
			podCnt += len(w.Pods)
		}
		for _, d := range wb.Bundle.InitialDeployments {
			podCnt += d.AdmittedReplicas
		}
		podCnt += len(wb.Bundle.InitialPods)
	}
	return wlCnt, podCnt
}

type multiKueueReplaySession struct {
	federation        *chamber.MultiKueueFederation
	mkBundle          *MultiKueueScenarioBundle
	maxRunSeconds     *float64
	statusIntervalSec float64
	waitForCompletion bool
	speedup           float64
	out               io.Writer
	errOut            io.Writer

	cachedSnapshots       map[string]map[string]any
	offlineWorkers        map[string]bool
	unreachableWorkers    map[string]bool
	workerOutageEpochs    map[string]float64
	workerOutageIntervals map[string][]metrics.OutageInterval
	nodeTimelines         map[string][]map[string]any

	t0HeldTemplateWorkers        map[string]bool
	t0HeldTemplateWLsByWorker    map[string]map[[2]string]bool
	mgrT0LiveWorkloadBySynthetic map[[2]string][2]string
	mgrT0ParentBySynthetic       map[[2]string][2]string

	bundles               map[string]*ScenarioBundle
	chambers              map[string]*chamber.ChamberManager
	allWorkloadNamespaces []string

	createHeaps  map[string]*workflowHeap
	infraHeap    mkInfraHeap
	deleteHeap   mkDeleteHeap
	queueTracker map[string]*clusterQueueTrackers
	progress     map[string]*clusterProgress
	anyFinite    bool

	initialWLByKey         map[string]map[[2]string]InitialWorkloadPodGroup
	initialWLSiblingsByKey map[string]map[[2]string][][2]string
	localResubmitWLByKey   map[string]map[[2]string]InitialWorkloadPodGroup
	activeInitialWLs       map[string][]InitialWorkloadPodGroup
	cancelledUnsubmitted   map[string]map[OwnerKey]bool
	submittedNonCancelled  map[string]map[[2]string][3]string
	deferredInfraLogged    map[[2]any]bool
	initialNodeAlloc       map[string]map[string]map[string]float64
	liveNodeAlloc          map[string]map[string]map[string]float64
	fifoGateByCluster      map[string]float64
	deferredOfflineDeletes map[string][]ScheduledWorkflowDeletion
	skippedOfflineKeys     map[string]map[OwnerKey]bool

	totalPlanned                int
	submittedCount              int
	skippedCount                int
	totalPodsSubmitted          int
	pollIntervalSec             float64
	hasServingDeployments       bool
	defaultServingSettleWallSec float64

	stopRequested bool
	receivedSig   int
	stopReason    string
	startEpoch    float64
	t0Start       time.Time

	lastPolledWorkloads map[string][]map[string]any
	lastPollAt          time.Time

	stateMu           sync.Mutex
	pendingDownCounts map[string]int
	workerOutageCh    map[string]chan struct{}
	outageWG          sync.WaitGroup
	inFlightOutages   int
	outageErrors      []error
	loopExited        bool
}

func newMultiKueueReplaySession(federation *chamber.MultiKueueFederation, mkBundle *MultiKueueScenarioBundle, opts MultiKueueReplayOptions) (*multiKueueReplaySession, error) {
	if math.IsNaN(opts.StatusIntervalSec) || math.IsInf(opts.StatusIntervalSec, 0) || opts.StatusIntervalSec <= 0 {
		return nil, fmt.Errorf("status_interval_sec must be finite and > 0 (got %v)", opts.StatusIntervalSec)
	}
	speedup := opts.Speedup
	if speedup <= 0 {
		speedup = 1.0
	}
	s := &multiKueueReplaySession{
		federation:                   federation,
		mkBundle:                     mkBundle,
		maxRunSeconds:                opts.MaxRunSeconds,
		statusIntervalSec:            opts.StatusIntervalSec,
		waitForCompletion:            opts.WaitForCompletion,
		speedup:                      speedup,
		out:                          opts.Out,
		errOut:                       opts.ErrOut,
		cachedSnapshots:              opts.CachedSnapshots,
		offlineWorkers:               opts.OfflineWorkers,
		unreachableWorkers:           opts.UnreachableWorkers,
		workerOutageEpochs:           opts.WorkerOutageEpochs,
		workerOutageIntervals:        opts.WorkerOutageIntervals,
		nodeTimelines:                make(map[string][]map[string]any),
		t0HeldTemplateWorkers:        make(map[string]bool),
		t0HeldTemplateWLsByWorker:    make(map[string]map[[2]string]bool),
		mgrT0LiveWorkloadBySynthetic: make(map[[2]string][2]string),
		mgrT0ParentBySynthetic:       make(map[[2]string][2]string),
		bundles:                      make(map[string]*ScenarioBundle),
		chambers:                     make(map[string]*chamber.ChamberManager),
		createHeaps:                  make(map[string]*workflowHeap),
		queueTracker:                 make(map[string]*clusterQueueTrackers),
		progress:                     make(map[string]*clusterProgress),
		initialWLByKey:               make(map[string]map[[2]string]InitialWorkloadPodGroup),
		initialWLSiblingsByKey:       make(map[string]map[[2]string][][2]string),
		localResubmitWLByKey:         make(map[string]map[[2]string]InitialWorkloadPodGroup),
		activeInitialWLs:             make(map[string][]InitialWorkloadPodGroup),
		cancelledUnsubmitted:         make(map[string]map[OwnerKey]bool),
		submittedNonCancelled:        make(map[string]map[[2]string][3]string),
		deferredInfraLogged:          make(map[[2]any]bool),
		initialNodeAlloc:             make(map[string]map[string]map[string]float64),
		liveNodeAlloc:                make(map[string]map[string]map[string]float64),
		fifoGateByCluster:            make(map[string]float64),
		deferredOfflineDeletes:       make(map[string][]ScheduledWorkflowDeletion),
		skippedOfflineKeys:           make(map[string]map[OwnerKey]bool),
		stopReason:                   "completed",
		lastPolledWorkloads:          make(map[string][]map[string]any),
		pendingDownCounts:            make(map[string]int),
		workerOutageCh:               make(map[string]chan struct{}),
	}
	if s.cachedSnapshots == nil {
		s.cachedSnapshots = make(map[string]map[string]any)
	}
	if s.offlineWorkers == nil {
		s.offlineWorkers = make(map[string]bool)
	}
	if s.unreachableWorkers == nil {
		s.unreachableWorkers = make(map[string]bool)
	}
	if s.workerOutageEpochs == nil {
		s.workerOutageEpochs = make(map[string]float64)
	}
	if s.workerOutageIntervals == nil {
		s.workerOutageIntervals = make(map[string][]metrics.OutageInterval)
	}
	if opts.T0State != nil {
		for w := range opts.T0State.T0HeldTemplateWorkers {
			s.t0HeldTemplateWorkers[w] = true
		}
		for w, keys := range opts.T0State.T0HeldTemplateWorkloadsByWorker {
			if len(keys) > 0 {
				cp := make(map[[2]string]bool, len(keys))
				for k := range keys {
					cp[k] = true
				}
				s.t0HeldTemplateWLsByWorker[w] = cp
				s.t0HeldTemplateWorkers[w] = true
			}
		}
		for k, v := range opts.T0State.MgrT0LiveWorkloadBySynthetic {
			s.mgrT0LiveWorkloadBySynthetic[k] = v
		}
		for k, v := range opts.T0State.MgrT0ParentBySynthetic {
			s.mgrT0ParentBySynthetic[k] = v
		}
	}

	s.chambers[ManagementClusterKey] = federation.Manager
	for w, wm := range federation.Workers {
		s.chambers[w] = wm
	}
	allNSSet := make(map[string]bool)
	for _, nb := range mkBundle.ClusterBundles() {
		key, b := nb.ClusterKey, nb.Bundle
		s.bundles[key] = b
		for _, ns := range b.WorkloadNamespaces {
			allNSSet[ns] = true
		}
		wh := append(workflowHeap(nil), b.ScheduledWorkflows...)
		heap.Init(&wh)
		s.createHeaps[key] = &wh
		s.totalPlanned += len(wh)
		for _, ie := range b.ScheduledInfraEvents {
			s.infraHeap = append(s.infraHeap, mkInfraEntry{TargetWallOffsetSec: ie.TargetWallOffsetSec, ClusterKey: key, Seq: ie.Seq, Event: ie})
		}
		for _, de := range b.ScheduledWorkflowDeletions {
			s.deleteHeap = append(s.deleteHeap, mkDeleteEntry{TargetWallOffsetSec: de.TargetWallOffsetSec, ClusterKey: key, Seq: de.Seq, Event: de})
		}
		s.queueTracker[key] = buildQueueTrackers(b)
		finInit := opts.FiniteInitialWorkloadKeys[key]
		s.progress[key] = newClusterProgress(b.WorkloadNamespaces, finInit)
		if len(finInit) > 0 {
			s.anyFinite = true
		}

		wlByKey := make(map[[2]string]InitialWorkloadPodGroup, len(b.InitialWorkloads))
		type cgKey struct{ ns, kind, name, scraped string }
		chunkGroups := make(map[cgKey][]InitialWorkloadPodGroup)
		for _, w := range b.InitialWorkloads {
			wlByKey[[2]string{w.Namespace, w.WorkloadName}] = w
			if w.ChunkCount > 1 {
				gk := cgKey{ns: w.Namespace, kind: w.OwnerKind, name: w.OwnerName, scraped: w.ScrapedWorkloadName}
				chunkGroups[gk] = append(chunkGroups[gk], w)
			}
		}
		s.initialWLByKey[key] = wlByKey
		sibs := make(map[[2]string][][2]string)
		for _, grp := range chunkGroups {
			sort.Slice(grp, func(i, j int) bool { return grp[i].ChunkIndex < grp[j].ChunkIndex })
			sibKeys := make([][2]string, len(grp))
			for i, c := range grp {
				sibKeys[i] = [2]string{c.Namespace, c.WorkloadName}
			}
			for _, sk := range sibKeys {
				sibs[sk] = sibKeys
			}
		}
		s.initialWLSiblingsByKey[key] = sibs

		if key == ManagementClusterKey {
			dropped := make(map[[2]string]bool)
			if len(b.Nodes) == 0 {
				for _, w := range mkBundle.ManagementLocalInitialWorkloads {
					dropped[[2]string{w.Namespace, w.WorkloadName}] = true
				}
			}
			for _, w := range b.InitialWorkloads {
				if !dropped[[2]string{w.Namespace, w.WorkloadName}] {
					s.activeInitialWLs[key] = append(s.activeInitialWLs[key], w)
				}
			}
			s.localResubmitWLByKey[key] = make(map[[2]string]InitialWorkloadPodGroup)
		} else {
			s.activeInitialWLs[key] = append([]InitialWorkloadPodGroup(nil), b.InitialWorkloads...)
			resub := make(map[[2]string]InitialWorkloadPodGroup)
			for _, w := range mkBundle.Workers[key].LocalInitialWorkloads {
				if w.ResubmitItem != nil {
					resub[[2]string{w.Namespace, w.WorkloadName}] = w
				}
			}
			s.localResubmitWLByKey[key] = resub
		}

		s.cancelledUnsubmitted[key] = make(map[OwnerKey]bool)
		s.skippedOfflineKeys[key] = make(map[OwnerKey]bool)
		s.submittedNonCancelled[key] = make(map[[2]string][3]string)
		for _, idep := range replayedInitialDeployments(key, b) {
			if idep.DesiredReplicas > 0 {
				s.submittedNonCancelled[key][[2]string{idep.Namespace, idep.AppliedName}] = [3]string{idep.Namespace, idep.LocalQueueName, idep.AppliedName}
				s.hasServingDeployments = true
			}
		}
		for _, sw := range b.ScheduledWorkflows {
			k := asString(sw.Manifest["kind"])
			if k == "" {
				k = sw.ObjectKind
			}
			if k == "Deployment" {
				s.hasServingDeployments = true
			}
		}

		initAlloc := make(map[string]map[string]float64)
		liveAlloc := make(map[string]map[string]float64)
		for _, nd := range b.Nodes {
			if nName := metaName(nd); nName != "" {
				if nAlloc := ExtractNodeAlloc(nd); len(nAlloc) > 0 {
					initAlloc[nName] = nAlloc
					cp := make(map[string]float64, len(nAlloc))
					for rk, rv := range nAlloc {
						cp[rk] = rv
					}
					liveAlloc[nName] = cp
				}
			}
		}
		s.initialNodeAlloc[key] = initAlloc
		s.liveNodeAlloc[key] = liveAlloc
	}
	heap.Init(&s.infraHeap)
	heap.Init(&s.deleteHeap)
	s.allWorkloadNamespaces = sortedMapKeys(allNSSet)
	_, t0Pods := countT0WorkloadsAndPods(mkBundle, opts.T0State)
	s.totalPodsSubmitted = t0Pods
	s.pollIntervalSec = 0.5
	if s.totalPlanned > 120 {
		s.pollIntervalSec = 1.5
	}
	rawSpan := math.Max(0, mkBundle.GlobalTEndEpoch-mkBundle.GlobalEffectiveStartEpoch)
	s.defaultServingSettleWallSec = math.Max(5.0, rawSpan/math.Max(1e-6, speedup)+5.0)
	return s, nil
}
