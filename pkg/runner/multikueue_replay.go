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
	"math"
	"sort"
	"time"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// MultiKueueReplayOptions configures RunMultiKueueScenarioReplay.
type MultiKueueReplayOptions struct {
	MaxRunSeconds             *float64
	StatusIntervalSec         float64
	WaitForCompletion         bool
	FiniteInitialWorkloadKeys map[string]map[[2]string]bool
	T0State                   *FederationT0State
	Speedup                   float64
	EnableWatchCache          bool
	Out                       io.Writer
	ErrOut                    io.Writer
}

func (s *multiKueueReplaySession) hasWallCap() bool {
	return s.maxRunSeconds != nil && *s.maxRunSeconds > 0
}

func (s *multiKueueReplaySession) hasPendingCreates() bool {
	for _, h := range s.createHeaps {
		if h.Len() > 0 {
			return true
		}
	}
	return false
}

func (s *multiKueueReplaySession) hasActiveServingDeployments() bool {
	if !s.hasServingDeployments {
		return false
	}
	for key, b := range s.bundles {
		prog := s.progress[key]
		for _, idep := range replayedInitialDeployments(key, b) {
			if idep.DesiredReplicas > 0 {
				if _, ok := s.submittedNonCancelled[key][[2]string{idep.Namespace, idep.AppliedName}]; ok {
					return true
				}
			}
		}
		for _, owner := range prog.SubmittedDeployments {
			if !prog.Cancelled[owner] {
				return true
			}
		}
	}
	return false
}

type mkIncKey struct {
	cluster string
	owner   OwnerKey
}

func (s *multiKueueReplaySession) overdueCreateTSByKey(wallElapsed float64) map[mkIncKey]float64 {
	out := make(map[mkIncKey]float64)
	for key, h := range s.createHeaps {
		addOverdueCreates(out, h.Items(), wallElapsed+1e-9, s.cancelledUnsubmitted[key], func(ok OwnerKey) mkIncKey {
			return mkIncKey{cluster: key, owner: ok}
		})
	}
	return out
}

func deleteHeldBehindMKCreate(key string, delEv ScheduledWorkflowDeletion, overdue map[mkIncKey]float64) bool {
	if isInitialWorkloadDeletion(delEv) {
		return false
	}
	fullK := mkIncKey{
		cluster: key,
		owner:   OwnerKey{Namespace: delEv.Namespace, Kind: delEv.ObjectKind, Name: delEv.Name, IncarnationIndex: delEv.IncarnationIndex},
	}
	return isEventHeldBehindCreate(fullK, delEv.TargetWallOffsetSec, true, overdue)
}

// RunMultiKueueScenarioReplay executes synchronized MultiKueue arrivals, failures, and completion polling.
func RunMultiKueueScenarioReplay(ctx context.Context, federation *chamber.MultiKueueFederation, mkBundle *MultiKueueScenarioBundle, opts MultiKueueReplayOptions) (ReplayResult, map[string][]k8sclient.NodeCapacityPoint, error) {
	opts.Out, opts.ErrOut = schema.NewSyncWriterPair(opts.Out, opts.ErrOut)
	s, err := newMultiKueueReplaySession(federation, mkBundle, opts)
	if err != nil {
		return ReplayResult{}, nil, err
	}
	if opts.EnableWatchCache {
		for _, mgr := range federation.AllManagers() {
			if mgr == nil || mgr.WatchCache() != nil {
				continue
			}
			cc := mgr.ChamberClient()
			if cc == nil || cc.Clientset() == nil || cc.Dynamic() == nil {
				continue
			}
			wc, wcErr := k8sclient.NewClusterWatchCache(cc, true)
			if wcErr != nil {
				continue
			}
			if wc.Start(ctx, 5*time.Second) == nil {
				mgr.SetWatchCache(wc)
			} else {
				wc.Stop()
			}
		}
		defer func() {
			// Clear and stop every attached watch cache (including caches re-attached after worker outage recovery).
			for _, mgr := range federation.AllManagers() {
				if mgr != nil {
					mgr.SetWatchCache(nil)
				}
			}
		}()
	}

	s.outageCtx, s.outageCancel = context.WithCancel(ctx)
	outagesJoined := false
	joinOutages := func() {
		if outagesJoined {
			return
		}
		outagesJoined = true
		s.stateMu.Lock()
		s.loopExited = true
		s.stateMu.Unlock()
		s.outageCancel()
		s.outageWG.Wait()
	}
	defer joinOutages()

	finalizeOutageReport := func() *MultiKueueOutageReport {
		// Cancel and join all background outage goroutines BEFORE building immutable snapshots
		// so callers can read OutageReport with zero race risk.
		joinOutages()
		return s.health.Report()
	}
	failResult := func(err error) (ReplayResult, map[string][]k8sclient.NodeCapacityPoint, error) {
		return ReplayResult{
			StartEpoch:     s.startEpoch,
			EndEpoch:       float64(time.Now().UnixNano()) / 1e9,
			SubmittedCount: s.submittedCount,
			TotalPods:      s.totalPodsSubmitted,
			OutageReport:   finalizeOutageReport(),
		}, nil, err
	}

	sigGuard := newReplaySignalGuard(ctx, func(sigNum int, _ bool) {
		s.stateMu.Lock()
		s.stopRequested = true
		if sigNum > 0 && s.receivedSig == 0 {
			s.receivedSig = sigNum
		}
		s.stateMu.Unlock()
	}, replayInterruptSignals...)
	defer sigGuard.Stop()

	checkSig := func() bool {
		s.stateMu.Lock()
		stopped := s.stopRequested
		s.stateMu.Unlock()
		return stopped || sigGuard.Poll()
	}

	isGracefulInterrupt := func(err error) bool {
		if err == nil {
			return false
		}
		if checkSig() || (ctx != nil && ctx.Err() != nil) {
			s.stateMu.Lock()
			s.stopRequested = true
			s.stateMu.Unlock()
			return true
		}
		return false
	}

	s.startEpoch = float64(time.Now().UnixNano()) / 1e9
	s.t0Start = time.Now()
	for key := range s.bundles {
		s.recordNodeCapacitySnapshot(key, s.startEpoch)
	}
	nextPollAt := s.t0Start
	nextStatusAt := s.t0Start
	dispatchedSinceLastCheck := 0

	computeActiveWork := func() (hasOnlineDefDel, allSubmitted, hasActiveWork bool) {
		hasOnlineDefDel = s.hasOnlineDeferredDeletes()
		allSubmitted = !s.hasPendingCreates() && s.deleteHeap.Len() == 0 && !hasOnlineDefDel
		hasSubmittedAny := false
		for _, prog := range s.progress {
			if len(prog.Submitted) > 0 {
				hasSubmittedAny = true
				break
			}
		}
		hasActiveWork = allSubmitted || s.anyFinite || hasOnlineDefDel || hasSubmittedAny
		return hasOnlineDefDel, allSubmitted, hasActiveWork
	}

	runPeriodicObserve := func(now time.Time, allowCompletionExit bool) (bool, bool, error) {
		dispatchedSinceLastCheck = 0
		_, allSubmitted, hasActiveWork := computeActiveWork()
		dueStatus := !now.Before(nextStatusAt)
		duePoll := hasActiveWork && !now.Before(nextPollAt)
		if !dueStatus && !duePoll {
			return false, hasActiveWork, nil
		}
		pollStart := time.Now()
		if err := s.observeProgress(ctx); err != nil {
			return false, hasActiveWork, err
		}
		doneAt := time.Now()
		pollDur := doneAt.Sub(pollStart)
		if dueStatus {
			s.printStatus(ctx, "")
			statusStep := time.Duration(s.statusIntervalSec * float64(time.Second))
			nextStatusAt = advanceScheduleDeadline(nextStatusAt, doneAt, statusStep)
			if !allowCompletionExit {
				minNextStatus := doneAt.Add(max(statusStep, pollDur))
				if nextStatusAt.Before(minNextStatus) {
					nextStatusAt = minNextStatus
				}
			}
		}
		pollStep := time.Duration(s.pollIntervalSec * float64(time.Second))
		nextPollAt = advanceScheduleDeadline(nextPollAt, doneAt, pollStep)
		if !allowCompletionExit {
			minNextPoll := doneAt.Add(max(pollStep, pollDur))
			if nextPollAt.Before(minNextPoll) {
				nextPollAt = minNextPoll
			}
		}

		if allowCompletionExit && allSubmitted && !s.hasInFlightOutages() && !s.hasOnlineDeferredDeletes() &&
			(!s.waitForCompletion || (s.infraHeap.Len() == 0 && s.allWorkloadsFinished())) {
			if !s.waitForCompletion {
				if !dueStatus {
					s.printStatus(ctx, "")
				}
				if s.out != nil {
					fmt.Fprintln(s.out, "==> All MultiKueue scenario workflows submitted (--no-wait-for-completion).")
				}
				return true, hasActiveWork, nil
			}
			hasActiveSrv := s.hasActiveServingDeployments()
			if hasActiveSrv && !s.hasWallCap() {
				if now.Sub(s.t0Start).Seconds() >= s.defaultServingSettleWallSec {
					if !dueStatus {
						s.printStatus(ctx, "")
					}
					if s.out != nil {
						fmt.Fprintf(s.out, "==> All MultiKueue scheduled events replayed and serving Deployments settled (%.1fs window reached).\n", s.defaultServingSettleWallSec)
					}
					return true, hasActiveWork, nil
				}
			} else if !hasActiveSrv {
				if !dueStatus {
					s.printStatus(ctx, "")
				}
				if s.out != nil {
					finiteT0 := 0
					for _, prog := range s.progress {
						finiteT0 += len(prog.FiniteInit)
					}
					fmt.Fprintf(s.out, "==> All MultiKueue federation workloads completed (%d submitted, %d finite t0).\n", s.submittedCount, finiteT0)
				}
				return true, hasActiveWork, nil
			}
		}
		return false, hasActiveWork, nil
	}

replayLoop:
	for !checkSig() {
		if oErr := s.popOutageError(); oErr != nil {
			if isGracefulInterrupt(oErr) {
				break
			}
			return failResult(oErr)
		}
		wallElapsed := time.Since(s.t0Start).Seconds()
		if s.hasWallCap() && wallElapsed >= *s.maxRunSeconds {
			if err := s.observeProgress(ctx); err != nil {
				if isGracefulInterrupt(err) {
					break
				}
				return failResult(err)
			}
			s.printStatus(ctx, "run duration reached")
			s.stopReason = StopReasonDurationReached
			break
		}

		// Prevent sustained event backlogs from starving periodic status logs and observation polls.
		if dispatchedSinceLastCheck > 0 {
			nowChk := time.Now()
			_, _, hasActiveChk := computeActiveWork()
			if !nowChk.Before(nextStatusAt) || (hasActiveChk && !nowChk.Before(nextPollAt)) {
				if _, _, err := runPeriodicObserve(nowChk, false); err != nil {
					if isGracefulInterrupt(err) {
						break
					}
					return failResult(err)
				}
				continue
			}
		}

		drainedDef, err := s.drainDeferredOfflineDeletes(ctx, wallElapsed, "", nil)
		if err != nil {
			if isGracefulInterrupt(err) {
				break
			}
			return failResult(err)
		}
		if drainedDef {
			dispatchedSinceLastCheck++
			continue
		}

		var overdue map[mkIncKey]float64
		if s.deleteHeap.Len() > 0 && s.hasPendingCreates() {
			overdue = s.overdueCreateTSByKey(wallElapsed)
		}
		hasDueInfra := s.infraHeap.Len() > 0 && s.infraHeap.Peek().TargetWallOffsetSec <= wallElapsed+1e-9
		dueDelIdx := -1
		bestDelTS := 0.0
		bestDelSeq := 0
		for idx, ent := range s.deleteHeap.Items() {
			if ent.TargetWallOffsetSec > wallElapsed+1e-9 || deleteHeldBehindMKCreate(ent.ClusterKey, ent.Event, overdue) {
				continue
			}
			if dueDelIdx < 0 || ent.TargetWallOffsetSec < bestDelTS ||
				(ent.TargetWallOffsetSec == bestDelTS && ent.Seq < bestDelSeq) {
				dueDelIdx = idx
				bestDelTS = ent.TargetWallOffsetSec
				bestDelSeq = ent.Seq
			}
		}
		hasDueCreate := false
		bestCreateTS := 0.0
		for _, key := range schema.SortedKeys(s.createHeaps) {
			h := s.createHeaps[key]
			if h.Len() == 0 || wallElapsed < s.fifoGateByCluster[key] {
				continue
			}
			top := h.Peek().TargetWallOffsetSec
			if top <= wallElapsed+1e-9 && (!hasDueCreate || top < bestCreateTS) {
				hasDueCreate = true
				bestCreateTS = top
			}
		}

		type mkDueKind struct {
			ts   float64
			prio int
			kind string
		}
		var dueKinds []mkDueKind
		if hasDueInfra {
			dueKinds = append(dueKinds, mkDueKind{ts: roundTo(s.infraHeap.Peek().TargetWallOffsetSec, 6), prio: 0, kind: "infra"})
		}
		if dueDelIdx >= 0 {
			dueKinds = append(dueKinds, mkDueKind{ts: roundTo(bestDelTS, 6), prio: 1, kind: "delete"})
		}
		if hasDueCreate {
			dueKinds = append(dueKinds, mkDueKind{ts: roundTo(bestCreateTS, 6), prio: 2, kind: "create"})
		}

		if len(dueKinds) > 0 {
			sort.Slice(dueKinds, func(i, j int) bool {
				if dueKinds[i].ts != dueKinds[j].ts {
					return dueKinds[i].ts < dueKinds[j].ts
				}
				return dueKinds[i].prio < dueKinds[j].prio
			})
			switch dueKinds[0].kind {
			case "infra":
				infraTS := s.infraHeap.Peek().TargetWallOffsetSec
				infraCutoff := wallElapsed
				if len(dueKinds) > 1 {
					infraCutoff = math.Min(infraCutoff, dueKinds[1].ts)
				}
				infraCutoff = math.Max(infraCutoff, infraTS)
				var dueInfraEntries []mkHeapEntry[ScheduledInfraEvent]
				for s.infraHeap.Len() > 0 && s.infraHeap.Peek().TargetWallOffsetSec <= infraCutoff+1e-9 {
					dueInfraEntries = append(dueInfraEntries, s.infraHeap.PopItem())
				}
				deferredInfra, ranAny, err := s.executeInfraBatch(ctx, dueInfraEntries, wallElapsed, checkSig)
				for _, d := range deferredInfra {
					s.infraHeap.PushItem(d)
				}
				if err != nil {
					if isGracefulInterrupt(err) {
						break replayLoop
					}
					return failResult(err)
				}
				if ranAny {
					dispatchedSinceLastCheck++
					continue
				}
			case "delete":
				ent := s.deleteHeap.RemoveAt(dueDelIdx)
				if err := s.executeDelete(ctx, ent.ClusterKey, ent.Event, wallElapsed, nil); err != nil {
					if isGracefulInterrupt(err) {
						break replayLoop
					}
					return failResult(err)
				}
				dispatchedSinceLastCheck++
				continue
			case "create":
				earliestDelByCluster := make(map[string]float64)
				for _, de := range s.deleteHeap.Items() {
					if de.TargetWallOffsetSec <= wallElapsed+1e-9 && !deleteHeldBehindMKCreate(de.ClusterKey, de.Event, overdue) {
						if prev, ok := earliestDelByCluster[de.ClusterKey]; !ok || de.TargetWallOffsetSec < prev {
							earliestDelByCluster[de.ClusterKey] = de.TargetWallOffsetSec
						}
					}
				}
				earliestInfraByCluster := make(map[string]float64)
				for _, ie := range s.infraHeap.Items() {
					if ie.TargetWallOffsetSec <= wallElapsed+1e-9 {
						if prev, ok := earliestInfraByCluster[ie.ClusterKey]; !ok || ie.TargetWallOffsetSec < prev {
							earliestInfraByCluster[ie.ClusterKey] = ie.TargetWallOffsetSec
						}
					}
				}

				ranCreate := false
				interruptedCreate := false
				for _, key := range schema.SortedKeys(s.createHeaps) {
					h := s.createHeaps[key]
					if h.Len() == 0 || wallElapsed < s.fifoGateByCluster[key] {
						continue
					}
					if h.Peek().TargetWallOffsetSec > wallElapsed+1e-9 {
						continue
					}
					hasCutoff := false
					cutoff := wallElapsed
					if delCutoff, ok := earliestDelByCluster[key]; ok {
						hasCutoff = true
						cutoff = math.Min(cutoff, delCutoff)
					}
					if infCutoff, ok := earliestInfraByCluster[key]; ok {
						hasCutoff = true
						cutoff = math.Min(cutoff, infCutoff)
					}
					if key != ManagementClusterKey {
						if mgmtInfCutoff, ok := earliestInfraByCluster[ManagementClusterKey]; ok {
							hasCutoff = true
							cutoff = math.Min(cutoff, mgmtInfCutoff)
						}
					} else if hasDueInfra {
						hasCutoff = true
						cutoff = math.Min(cutoff, s.infraHeap.Peek().TargetWallOffsetSec)
					}
					cancelled := s.cancelledUnsubmitted[key]
					var batch []ScheduledWorkflow
					for h.Len() > 0 {
						top := h.Peek().TargetWallOffsetSec
						if top > wallElapsed+1e-9 {
							break
						}
						if hasCutoff && roundTo(top, 6) >= roundTo(cutoff, 6) {
							break
						}
						item := h.PopItem()
						if cancelled[OwnerKey{Namespace: item.Namespace, Kind: item.ObjectKind, Name: item.Name, IncarnationIndex: item.IncarnationIndex}] {
							continue
						}
						batch = append(batch, item)
					}
					if len(batch) > 0 {
						if checkSig() {
							break
						}
						if err := s.createBatch(ctx, key, batch, wallElapsed); err != nil {
							if isGracefulInterrupt(err) {
								interruptedCreate = true
								break
							}
							return failResult(err)
						}
						ranCreate = true
					}
				}
				if interruptedCreate {
					break replayLoop
				}
				if ranCreate {
					dispatchedSinceLastCheck++
					continue
				}
			}
		}

		now := time.Now()
		done, hasActiveWork, err := runPeriodicObserve(now, true)
		if err != nil {
			if isGracefulInterrupt(err) {
				break
			}
			return failResult(err)
		}
		if done {
			break
		}
		if s.hasOnlineDeferredDeletes() {
			continue
		}

		now = time.Now()
		wallElapsed = now.Sub(s.t0Start).Seconds()
		wake := nextStatusAt.Sub(now).Seconds()
		if hasActiveWork {
			wake = math.Min(wake, nextPollAt.Sub(now).Seconds())
		}
		for key, h := range s.createHeaps {
			if h.Len() > 0 {
				wake = math.Min(wake, math.Max(h.Peek().TargetWallOffsetSec, s.fifoGateByCluster[key])-wallElapsed)
			}
		}
		if s.infraHeap.Len() > 0 {
			wake = math.Min(wake, s.infraHeap.Peek().TargetWallOffsetSec-wallElapsed)
		}
		if s.deleteHeap.Len() > 0 {
			var overdue map[mkIncKey]float64
			if s.hasPendingCreates() {
				overdue = s.overdueCreateTSByKey(wallElapsed)
			}
			for _, de := range s.deleteHeap.Items() {
				if !deleteHeldBehindMKCreate(de.ClusterKey, de.Event, overdue) {
					wake = math.Min(wake, de.TargetWallOffsetSec-wallElapsed)
				}
			}
		}
		if s.hasWallCap() {
			wake = math.Min(wake, *s.maxRunSeconds-wallElapsed)
		} else if s.waitForCompletion && s.hasActiveServingDeployments() {
			if rem := s.defaultServingSettleWallSec - wallElapsed; rem > 0 {
				wake = math.Min(wake, rem)
			}
		}
		sleepDur := time.Duration(math.Min(math.Max(0.01, wake), 1.0) * float64(time.Second))
		sigGuard.Sleep(sleepDur)
	}

	report := finalizeOutageReport()

	timelinesCopy := make(map[string][]k8sclient.NodeCapacityPoint, len(s.nodeTimelines))
	for k, tl := range s.nodeTimelines {
		timelinesCopy[k] = append([]k8sclient.NodeCapacityPoint(nil), tl...)
	}

	if s.skippedCount > 0 && s.out != nil {
		fmt.Fprintf(s.out, "  ! %d workflow(s) were not created because their worker cluster was down.\n", s.skippedCount)
	}
	stopReason := s.stopReason
	sigNum := 0
	s.stateMu.Lock()
	stopped := s.stopRequested
	recSig := s.receivedSig
	s.stateMu.Unlock()
	if stopped {
		stopReason = StopReasonInterrupted
		sigNum = recSig
	}
	return ReplayResult{
		StartEpoch:     s.startEpoch,
		EndEpoch:       float64(time.Now().UnixNano()) / 1e9,
		SubmittedCount: s.submittedCount,
		TotalPods:      s.totalPodsSubmitted,
		StopReason:     stopReason,
		SignalNum:      sigNum,
		OutageReport:   report,
	}, timelinesCopy, nil
}
