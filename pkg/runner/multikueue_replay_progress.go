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
	"context"
	"fmt"
	"io"
	"maps"
	"math"
	"sort"
	"sync"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/metrics"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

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

	var sortedFinished [][2]string
	for _, owner := range p.Submitted {
		if _, bound := p.WorkloadOf[owner]; bound || p.Cancelled[owner] {
			continue
		}
		wlName := workloadByOwner[[3]string{owner.Namespace, owner.Kind, owner.Name}]
		if wlName != "" && usedWLKeys[[2]string{owner.Namespace, wlName}] {
			wlName = ""
		}
		if wlName == "" && len(finishedNow) > 0 {
			if sortedFinished == nil {
				sortedFinished = make([][2]string, 0, len(finishedNow))
				for fk := range finishedNow {
					sortedFinished = append(sortedFinished, fk)
				}
				sort.Slice(sortedFinished, func(i, j int) bool {
					if sortedFinished[i][0] != sortedFinished[j][0] {
						return sortedFinished[i][0] < sortedFinished[j][0]
					}
					return sortedFinished[i][1] < sortedFinished[j][1]
				})
			}
			for _, fk := range sortedFinished {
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
	RawWorkloads    []*kueuev1beta2.Workload
}

func mkListWorkloadsNoRetry(ctx context.Context, client *k8sclient.ChamberClient, ns string) (*kueuev1beta2.WorkloadList, error) {
	if client == nil || client.Kueue() == nil {
		return nil, fmt.Errorf("chamber kueue client is nil")
	}
	kueueAPI := client.Kueue().KueueV1beta2()
	if rc := kueueAPI.RESTClient(); rc != nil {
		out := &kueuev1beta2.WorkloadList{}
		req := rc.Get()
		if ns != "" {
			req = req.Namespace(ns)
		}
		if err := req.Resource("workloads").VersionedParams(&metav1.ListOptions{}, metav1.ParameterCodec).MaxRetries(0).Do(ctx).Into(out); err != nil {
			return nil, err
		}
		return out, nil
	}
	return kueueAPI.Workloads(ns).List(ctx, metav1.ListOptions{})
}

func pollWorkloadsDetailed(ctx context.Context, mgr *chamber.ChamberManager, namespaces []string, fastFail bool, timeout time.Duration) (*detailedWorkloadPoll, error) {
	var (
		workloads []*kueuev1beta2.Workload
		err       error
	)
	if wc := mgr.WatchCache(); !fastFail && wc != nil && wc.IsHealthy() {
		singleNS := ""
		if len(namespaces) == 1 {
			singleNS = namespaces[0]
		}
		workloads, err = wc.ListWorkloads(singleNS)
		if err != nil {
			return nil, err
		}
	} else {
		client := mgr.ChamberClient()
		if client == nil || client.Kueue() == nil {
			return nil, fmt.Errorf("chamber client is nil")
		}
		listNS := metav1.NamespaceAll
		if len(namespaces) == 1 {
			listNS = namespaces[0]
		}
		reqCtx := ctx
		if reqCtx == nil {
			reqCtx = context.Background()
		}
		var (
			cancel context.CancelFunc = func() {}
			wlList *kueuev1beta2.WorkloadList
		)
		if fastFail {
			reqCtx, cancel = k8sclient.WithFastFailTimeout(reqCtx, timeout)
			wlList, err = mkListWorkloadsNoRetry(reqCtx, client, listNS)
		} else {
			if _, hasDeadline := reqCtx.Deadline(); !hasDeadline {
				reqCtx, cancel = context.WithTimeout(reqCtx, 30*time.Second)
			}
			wlList, err = client.Kueue().KueueV1beta2().Workloads(listNS).List(reqCtx, metav1.ListOptions{})
		}
		cancel()
		if err != nil {
			return nil, err
		}
		if wlList != nil {
			workloads = make([]*kueuev1beta2.Workload, len(wlList.Items))
			for i := range wlList.Items {
				workloads[i] = &wlList.Items[i]
			}
		}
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
		cts         time.Time
		name        string
	}
	ranked := make(map[[3]string]ownerRank)
	for _, wl := range workloads {
		if wl == nil {
			continue
		}
		ns := wl.Namespace
		if ns == "" {
			ns = "default"
		}
		name := wl.Name
		if name == "" || (len(nsFilter) > 0 && !nsFilter[ns]) {
			continue
		}
		wk := [2]string{ns, name}
		res.Present[wk] = true

		finCond := mkLastMetaCondition(wl.Status.Conditions, "Finished")
		finTrue := finCond != nil && finCond.Status == metav1.ConditionTrue
		finSucceeded := finTrue && finCond.Reason == "Succeeded"
		isDeactivated := schema.IsWorkloadDeactivated(wl)
		isGroupWL := wl.Annotations["kueue.x-k8s.io/is-group-workload"] == "true"
		isEvictedOrPreempted := schema.HasMetaConditionTrue(wl.Status.Conditions, "Evicted") || schema.HasMetaConditionTrue(wl.Status.Conditions, "Preempted")

		if isEvictedOrPreempted && !finSucceeded {
			res.Evicted[wk] = true
		}
		if isDeactivated || (finTrue && (finSucceeded || !(isGroupWL && isEvictedOrPreempted))) {
			res.Finished[wk] = true
		}

		notDeleting := 1
		if wl.DeletionTimestamp != nil {
			notDeleting = 0
		}
		r := ownerRank{notDeleting: notDeleting, cts: wl.CreationTimestamp.Time, name: name}
		for _, ref := range wl.OwnerReferences {
			if ref.Name == "" {
				continue
			}
			ok := [3]string{ns, ref.Kind, ref.Name}
			prev, exists := ranked[ok]
			if !exists || r.notDeleting > prev.notDeleting || (r.notDeleting == prev.notDeleting && (r.cts.After(prev.cts) || (r.cts.Equal(prev.cts) && r.name > prev.name))) {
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

type deferredInfraKey struct {
	cluster string
	seq     int
}

type multiKueueReplaySession struct {
	federation        *chamber.MultiKueueFederation
	mkBundle          *MultiKueueScenarioBundle
	maxRunSeconds     *float64
	statusIntervalSec float64
	waitForCompletion bool
	enableWatchCache  bool
	speedup           float64
	out               io.Writer
	errOut            io.Writer

	health        *workerHealth
	nodeTimelines map[string][]k8sclient.NodeCapacityPoint

	t0HeldTemplateWorkers        map[string]bool
	t0HeldTemplateWLsByWorker    map[string]map[[2]string]bool
	mgrT0LiveWorkloadBySynthetic map[[2]string][2]string
	mgrT0ParentBySynthetic       map[[2]string][2]string

	bundles               map[string]*ScenarioBundle
	chambers              map[string]*chamber.ChamberManager
	allWorkloadNamespaces []string

	createHeaps  map[string]*minHeap[ScheduledWorkflow]
	infraHeap    *minHeap[mkHeapEntry[ScheduledInfraEvent]]
	deleteHeap   *minHeap[mkHeapEntry[ScheduledWorkflowDeletion]]
	queueTracker map[string]*clusterQueueTrackers
	progress     map[string]*clusterProgress
	anyFinite    bool

	initialWLByKey         map[string]map[[2]string]InitialWorkloadPodGroup
	initialWLSiblingsByKey map[string]map[[2]string][][2]string
	localResubmitWLByKey   map[string]map[[2]string]InitialWorkloadPodGroup
	activeInitialWLs       map[string][]InitialWorkloadPodGroup
	cancelledUnsubmitted   map[string]map[OwnerKey]bool
	submittedNonCancelled  map[string]map[[2]string][3]string
	deferredInfraLogged    map[deferredInfraKey]bool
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
	stopReason    StopReason
	startEpoch    float64
	t0Start       time.Time

	lastPolledWorkloads map[string][]*kueuev1beta2.Workload
	lastPollAt          time.Time
	mgrPollFailures     int

	stateMu         sync.Mutex
	workerOutageCh  map[string]chan struct{}
	outageWG        sync.WaitGroup
	outageCtx       context.Context
	outageCancel    context.CancelFunc
	inFlightOutages int
	outageErrors    []error
	loopExited      bool
}

func buildLocalResubmitMap(iwls []InitialWorkloadPodGroup, finiteInit, dropped map[[2]string]bool) map[[2]string]InitialWorkloadPodGroup {
	resub := make(map[[2]string]InitialWorkloadPodGroup)
	for _, w := range iwls {
		k := [2]string{w.Namespace, w.WorkloadName}
		if w.WorkloadName == "" || dropped[k] {
			continue
		}
		if w.ResubmitItem != nil || finiteInit[k] || iwlIsFinite(w, nil) {
			resub[k] = w
		}
	}
	return resub
}

func newMultiKueueReplaySession(federation *chamber.MultiKueueFederation, mkBundle *MultiKueueScenarioBundle, opts MultiKueueReplayOptions) (*multiKueueReplaySession, error) {
	if math.IsNaN(opts.StatusIntervalSec) || math.IsInf(opts.StatusIntervalSec, 0) || opts.StatusIntervalSec <= 0 {
		return nil, fmt.Errorf("status_interval_sec must be finite and > 0 (got %v)", opts.StatusIntervalSec)
	}
	speedup := opts.Speedup
	if speedup <= 0 {
		speedup = 1.0
	}
	out, errOut := schema.NewSyncWriterPair(opts.Out, opts.ErrOut)
	s := &multiKueueReplaySession{
		federation:                   federation,
		mkBundle:                     mkBundle,
		maxRunSeconds:                opts.MaxRunSeconds,
		statusIntervalSec:            math.Max(0.01, opts.StatusIntervalSec),
		waitForCompletion:            opts.WaitForCompletion,
		enableWatchCache:             opts.EnableWatchCache,
		speedup:                      speedup,
		out:                          out,
		errOut:                       errOut,
		health:                       newWorkerHealth(),
		nodeTimelines:                make(map[string][]k8sclient.NodeCapacityPoint),
		t0HeldTemplateWorkers:        make(map[string]bool),
		t0HeldTemplateWLsByWorker:    make(map[string]map[[2]string]bool),
		mgrT0LiveWorkloadBySynthetic: make(map[[2]string][2]string),
		mgrT0ParentBySynthetic:       make(map[[2]string][2]string),
		bundles:                      make(map[string]*ScenarioBundle),
		chambers:                     make(map[string]*chamber.ChamberManager),
		createHeaps:                  make(map[string]*minHeap[ScheduledWorkflow]),
		queueTracker:                 make(map[string]*clusterQueueTrackers),
		progress:                     make(map[string]*clusterProgress),
		initialWLByKey:               make(map[string]map[[2]string]InitialWorkloadPodGroup),
		initialWLSiblingsByKey:       make(map[string]map[[2]string][][2]string),
		localResubmitWLByKey:         make(map[string]map[[2]string]InitialWorkloadPodGroup),
		activeInitialWLs:             make(map[string][]InitialWorkloadPodGroup),
		cancelledUnsubmitted:         make(map[string]map[OwnerKey]bool),
		submittedNonCancelled:        make(map[string]map[[2]string][3]string),
		deferredInfraLogged:          make(map[deferredInfraKey]bool),
		initialNodeAlloc:             make(map[string]map[string]map[string]float64),
		liveNodeAlloc:                make(map[string]map[string]map[string]float64),
		fifoGateByCluster:            make(map[string]float64),
		deferredOfflineDeletes:       make(map[string][]ScheduledWorkflowDeletion),
		skippedOfflineKeys:           make(map[string]map[OwnerKey]bool),
		stopReason:                   StopReasonCompleted,
		lastPolledWorkloads:          make(map[string][]*kueuev1beta2.Workload),
		workerOutageCh:               make(map[string]chan struct{}),
	}
	for k, v := range opts.CachedSnapshots {
		if v != nil {
			s.health.SetSnapshot(k, mkCloneClusterSnapshot(v))
		}
	}
	for k, v := range opts.OfflineWorkers {
		if v {
			s.health.offline[k] = true
		}
	}
	for k, v := range opts.UnreachableWorkers {
		if v {
			s.health.unreachable[k] = true
		}
	}
	for k, v := range opts.WorkerOutageEpochs {
		s.health.outageEpochs[k] = v
	}
	for k, ivs := range opts.WorkerOutageIntervals {
		s.health.outageIntervals[k] = append([]metrics.OutageInterval(nil), ivs...)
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
	var infraEntries []mkHeapEntry[ScheduledInfraEvent]
	var deleteEntries []mkHeapEntry[ScheduledWorkflowDeletion]
	for _, nb := range mkBundle.ClusterBundles() {
		key, b := nb.ClusterKey, nb.Bundle
		s.bundles[key] = b
		for _, ns := range b.WorkloadNamespaces {
			allNSSet[ns] = true
		}
		wh := newMinHeap(b.ScheduledWorkflows, lessScheduledWorkflow)
		s.createHeaps[key] = wh
		s.totalPlanned += wh.Len()
		for _, ie := range b.ScheduledInfraEvents {
			infraEntries = append(infraEntries, mkHeapEntry[ScheduledInfraEvent]{TargetWallOffsetSec: ie.TargetWallOffsetSec, ClusterKey: key, Seq: ie.Seq, Event: ie})
		}
		for _, de := range b.ScheduledWorkflowDeletions {
			deleteEntries = append(deleteEntries, mkHeapEntry[ScheduledWorkflowDeletion]{TargetWallOffsetSec: de.TargetWallOffsetSec, ClusterKey: key, Seq: de.Seq, Event: de})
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
			s.localResubmitWLByKey[key] = buildLocalResubmitMap(mkBundle.ManagementLocalInitialWorkloads, finInit, dropped)
		} else {
			s.activeInitialWLs[key] = append([]InitialWorkloadPodGroup(nil), mkBundle.Workers[key].LocalInitialWorkloads...)
			s.localResubmitWLByKey[key] = buildLocalResubmitMap(mkBundle.Workers[key].LocalInitialWorkloads, finInit, nil)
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
			k := ""
			if sw.Manifest != nil {
				k = sw.Manifest.GetKind()
			}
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
			if nd != nil && nd.Name != "" {
				if nAlloc := ExtractNodeAlloc(nd); len(nAlloc) > 0 {
					initAlloc[nd.Name] = nAlloc
					liveAlloc[nd.Name] = maps.Clone(nAlloc)
				}
			}
		}
		s.initialNodeAlloc[key] = initAlloc
		s.liveNodeAlloc[key] = liveAlloc
	}
	s.infraHeap = newMinHeap(infraEntries, lessMKEntry[ScheduledInfraEvent])
	s.deleteHeap = newMinHeap(deleteEntries, lessMKEntry[ScheduledWorkflowDeletion])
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
