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
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/metrics"
)

// MultiKueueReplayOptions configures RunMultiKueueScenarioReplay.
type MultiKueueReplayOptions struct {
	MaxRunSeconds             *float64
	StatusIntervalSec         float64
	WaitForCompletion         bool
	FiniteInitialWorkloadKeys map[string]map[[2]string]bool
	CachedSnapshots           map[string]map[string]any
	OfflineWorkers            map[string]bool
	T0State                   *FederationT0State
	WorkerOutageEpochs        map[string]float64
	WorkerOutageIntervals     map[string][]metrics.OutageInterval
	UnreachableWorkers        map[string]bool
	Speedup                   float64
	Out                       io.Writer
	ErrOut                    io.Writer
}

func (s *multiKueueReplaySession) hasWallCap() bool {
	return s.maxRunSeconds != nil && *s.maxRunSeconds > 0
}

func (s *multiKueueReplaySession) hasPendingCreates() bool {
	for _, h := range s.createHeaps {
		if len(*h) > 0 {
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
		cancelled := s.cancelledUnsubmitted[key]
		for _, item := range *h {
			if item.TargetWallOffsetSec > wallElapsed+1e-9 {
				continue
			}
			incK := OwnerKey{Namespace: item.Namespace, Kind: item.ObjectKind, Name: item.Name, IncarnationIndex: item.IncarnationIndex}
			if cancelled[incK] {
				continue
			}
			fullK := mkIncKey{cluster: key, owner: incK}
			if prev, ok := out[fullK]; !ok || item.TargetWallOffsetSec < prev {
				out[fullK] = item.TargetWallOffsetSec
			}
		}
	}
	return out
}

func deleteHeldBehindMKCreate(key string, delEv ScheduledWorkflowDeletion, overdue map[mkIncKey]float64) bool {
	if delEv.InitialWorkloadName != "" || len(overdue) == 0 {
		return false
	}
	fullK := mkIncKey{
		cluster: key,
		owner:   OwnerKey{Namespace: delEv.Namespace, Kind: delEv.ObjectKind, Name: delEv.Name, IncarnationIndex: delEv.IncarnationIndex},
	}
	createTS, ok := overdue[fullK]
	return ok && createTS < delEv.TargetWallOffsetSec-1e-9
}

// RunMultiKueueScenarioReplay executes synchronized MultiKueue arrivals, failures, and completion polling.
func RunMultiKueueScenarioReplay(ctx context.Context, federation *chamber.MultiKueueFederation, mkBundle *MultiKueueScenarioBundle, opts MultiKueueReplayOptions) (ReplayResult, map[string][]map[string]any, error) {
	s, err := newMultiKueueReplaySession(federation, mkBundle, opts)
	if err != nil {
		return ReplayResult{}, nil, err
	}

	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP)
	defer signal.Stop(sigCh)

	checkSig := func() bool {
		if s.stopRequested {
			return true
		}
		select {
		case sig := <-sigCh:
			s.stateMu.Lock()
			s.stopRequested = true
			if sn, ok := sig.(syscall.Signal); ok {
				s.receivedSig = int(sn)
			} else {
				s.receivedSig = int(syscall.SIGINT)
			}
			s.stateMu.Unlock()
			return true
		default:
		}
		if ctx != nil && ctx.Err() != nil {
			s.stateMu.Lock()
			s.stopRequested = true
			s.receivedSig = int(syscall.SIGINT)
			s.stateMu.Unlock()
			return true
		}
		return false
	}

	defer func() {
		s.stateMu.Lock()
		s.loopExited = true
		s.stateMu.Unlock()
		doneCh := make(chan struct{})
		go func() {
			s.outageWG.Wait()
			close(doneCh)
		}()
		select {
		case <-doneCh:
		case <-time.After(outageExitJoinTimeout):
			if s.errOut != nil {
				fmt.Fprintf(s.errOut, "  ! WARNING: worker outage transition(s) still running after %s at replay exit\n", outageExitJoinTimeout)
			}
		}
	}()

	s.startEpoch = float64(time.Now().UnixNano()) / 1e9
	s.t0Start = time.Now()
	for key := range s.bundles {
		s.recordNodeCapacitySnapshot(key, s.startEpoch)
	}
	nextPollAt := s.t0Start
	nextStatusAt := s.t0Start

	for !checkSig() {
		if oErr := s.popOutageError(); oErr != nil {
			return ReplayResult{}, s.nodeTimelines, oErr
		}
		wallElapsed := time.Since(s.t0Start).Seconds()
		if s.hasWallCap() && wallElapsed >= *s.maxRunSeconds {
			if err := s.observeProgress(ctx); err != nil {
				return ReplayResult{}, s.nodeTimelines, err
			}
			s.printStatus(ctx, "run duration reached")
			s.stopReason = "duration_reached"
			break
		}

		if len(s.infraHeap) > 0 && s.infraHeap[0].TargetWallOffsetSec <= wallElapsed {
			var deferredInfra []mkInfraEntry
			ranAny := false
			for !checkSig() && len(s.infraHeap) > 0 && s.infraHeap[0].TargetWallOffsetSec <= wallElapsed {
				ent := heap.Pop(&s.infraHeap).(mkInfraEntry)
				resched, err := s.executeInfraEvent(ctx, ent.ClusterKey, ent.Event, wallElapsed)
				if err != nil {
					return ReplayResult{}, s.nodeTimelines, err
				}
				if resched != nil {
					deferredInfra = append(deferredInfra, mkInfraEntry{TargetWallOffsetSec: resched.TargetWallOffsetSec, ClusterKey: ent.ClusterKey, Seq: ent.Seq, Event: *resched})
				} else {
					ranAny = true
				}
			}
			for _, d := range deferredInfra {
				heap.Push(&s.infraHeap, d)
			}
			if ranAny {
				continue
			}
		}

		drainedDef, err := s.drainDeferredOfflineDeletes(ctx, wallElapsed, "", nil)
		if err != nil {
			return ReplayResult{}, s.nodeTimelines, err
		}
		if drainedDef {
			continue
		}

		if len(s.deleteHeap) > 0 && s.deleteHeap[0].TargetWallOffsetSec <= wallElapsed+1e-9 {
			var overdue map[mkIncKey]float64
			if s.hasPendingCreates() {
				overdue = s.overdueCreateTSByKey(wallElapsed)
			}
			var heldDels []mkDeleteEntry
			ranDel := false
			for !checkSig() && len(s.deleteHeap) > 0 && s.deleteHeap[0].TargetWallOffsetSec <= wallElapsed+1e-9 {
				ent := heap.Pop(&s.deleteHeap).(mkDeleteEntry)
				if deleteHeldBehindMKCreate(ent.ClusterKey, ent.Event, overdue) {
					heldDels = append(heldDels, ent)
					continue
				}
				if err := s.executeDelete(ctx, ent.ClusterKey, ent.Event, wallElapsed, nil); err != nil {
					return ReplayResult{}, s.nodeTimelines, err
				}
				ranDel = true
				break
			}
			for _, hd := range heldDels {
				heap.Push(&s.deleteHeap, hd)
			}
			if ranDel {
				continue
			}
		}

		earliestDelByCluster := make(map[string]float64)
		for _, de := range s.deleteHeap {
			if de.TargetWallOffsetSec <= wallElapsed+1e-9 {
				if prev, ok := earliestDelByCluster[de.ClusterKey]; !ok || de.TargetWallOffsetSec < prev {
					earliestDelByCluster[de.ClusterKey] = de.TargetWallOffsetSec
				}
			}
		}

		ranCreate := false
		for _, key := range sortedMapKeys(s.createHeaps) {
			h := s.createHeaps[key]
			if len(*h) == 0 || wallElapsed < s.fifoGateByCluster[key] {
				continue
			}
			delCutoff, hasDelCutoff := earliestDelByCluster[key]
			cancelled := s.cancelledUnsubmitted[key]
			var batch []ScheduledWorkflow
			for len(*h) > 0 {
				top := (*h)[0].TargetWallOffsetSec
				if hasDelCutoff {
					if top >= delCutoff-1e-9 {
						break
					}
				} else if top > wallElapsed+1e-9 {
					break
				}
				item := heap.Pop(h).(ScheduledWorkflow)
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
					return ReplayResult{}, s.nodeTimelines, err
				}
				ranCreate = true
			}
		}
		if ranCreate {
			continue
		}

		now := time.Now()
		hasOnlineDefDel := s.hasOnlineDeferredDeletes()
		allSubmitted := !s.hasPendingCreates() && len(s.deleteHeap) == 0 && !hasOnlineDefDel
		hasSubmittedAny := false
		for _, prog := range s.progress {
			if len(prog.Submitted) > 0 {
				hasSubmittedAny = true
				break
			}
		}
		hasActiveWork := allSubmitted || s.anyFinite || hasOnlineDefDel || hasSubmittedAny
		dueStatus := !now.Before(nextStatusAt)
		duePoll := hasActiveWork && !now.Before(nextPollAt)
		if dueStatus || duePoll {
			if err := s.observeProgress(ctx); err != nil {
				return ReplayResult{}, s.nodeTimelines, err
			}
			if dueStatus {
				s.printStatus(ctx, "")
				stStep := time.Duration(s.statusIntervalSec * float64(time.Second))
				for !nextStatusAt.After(now) {
					nextStatusAt = nextStatusAt.Add(stStep)
				}
			}
			pStep := time.Duration(s.pollIntervalSec * float64(time.Second))
			for !nextPollAt.After(now) {
				nextPollAt = nextPollAt.Add(pStep)
			}

			if allSubmitted && !s.hasInFlightOutages() && !s.hasOnlineDeferredDeletes() &&
				(!s.waitForCompletion || (len(s.infraHeap) == 0 && s.allWorkloadsFinished())) {
				if !s.waitForCompletion {
					if !dueStatus {
						s.printStatus(ctx, "")
					}
					if s.out != nil {
						fmt.Fprintln(s.out, "==> All MultiKueue scenario workflows submitted (--no-wait-for-completion).")
					}
					break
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
						break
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
					break
				}
			}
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
			if len(*h) > 0 {
				wake = math.Min(wake, math.Max((*h)[0].TargetWallOffsetSec, s.fifoGateByCluster[key])-wallElapsed)
			}
		}
		if len(s.infraHeap) > 0 {
			wake = math.Min(wake, s.infraHeap[0].TargetWallOffsetSec-wallElapsed)
		}
		if len(s.deleteHeap) > 0 {
			var overdue map[mkIncKey]float64
			if s.hasPendingCreates() {
				overdue = s.overdueCreateTSByKey(wallElapsed)
			}
			for _, de := range s.deleteHeap {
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
		timer := time.NewTimer(sleepDur)
		select {
		case <-timer.C:
		case sig := <-sigCh:
			timer.Stop()
			s.stateMu.Lock()
			s.stopRequested = true
			if sn, ok := sig.(syscall.Signal); ok {
				s.receivedSig = int(sn)
			} else {
				s.receivedSig = int(syscall.SIGINT)
			}
			s.stateMu.Unlock()
		case <-ctx.Done():
			timer.Stop()
			s.stateMu.Lock()
			s.stopRequested = true
			s.receivedSig = int(syscall.SIGINT)
			s.stateMu.Unlock()
		}
	}

	if s.skippedCount > 0 && s.out != nil {
		fmt.Fprintf(s.out, "  ! %d workflow(s) were not created because their worker cluster was down.\n", s.skippedCount)
	}
	stopReason := s.stopReason
	sigNum := 0
	if s.stopRequested {
		stopReason = "interrupted"
		sigNum = s.receivedSig
	}
	return ReplayResult{
		StartEpoch:     s.startEpoch,
		EndEpoch:       float64(time.Now().UnixNano()) / 1e9,
		SubmittedCount: s.submittedCount,
		TotalPods:      s.totalPodsSubmitted,
		StopReason:     stopReason,
		SignalNum:      sigNum,
	}, s.nodeTimelines, nil
}
