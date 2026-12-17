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
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// ReplayOptions configures RunScenarioReplay.
type ReplayOptions struct {
	Speedup                 float64
	MaxRunSeconds           *float64
	StatusIntervalSec       float64
	WaitForCompletion       bool
	T0PodsStartedAt         time.Time
	HoldFiniteT0Pods        bool
	HoldState               *T0HoldState
	CheckControlPlaneHealth bool
	HealthCheckIntervalSec  float64
	Out                     io.Writer
}

func (s *singleClusterReplayState) effectiveFIFOGate() float64 {
	if s.lastFIFOTierUnixSec != nil && float64(time.Now().UnixNano())/1e9 >= float64(*s.lastFIFOTierUnixSec)+1.02 {
		return 0
	}
	return s.fifoGateWallSec
}

func (s *singleClusterReplayState) pollCluster(ctx context.Context, now time.Time) (chamber.ClusterStatusSnapshot, error) {
	wallElapsed := now.Sub(s.t0Start).Seconds()
	snap := chamber.QueryClusterStatus(ctx, s.mgr, chamber.QueryClusterStatusOptions{
		WorkloadNamespaces:    s.bundle.WorkloadNamespaces,
		IncludeKueueWorkloads: true,
	})
	var rawOv []map[string]any
	if canReuseSnapRawWorkloads(snap) {
		rawOv = snap.RawWorkloads
	}
	s.syncServingWorkloads(ctx, nil, rawOv, nil)
	s.recordSchedWLProgress(snap, true)
	for wk := range snap.FinishedWorkloadKeys {
		if s.initialWLKeys[wk] {
			s.everFinishedInitWLs[wk] = true
		}
	}
	if err := s.checkAndResubmitEvictedInitialWorkloads(ctx, snap, wallElapsed); err != nil {
		return snap, err
	}
	return snap, nil
}

func (s *singleClusterReplayState) printStatusLine(snap chamber.ClusterStatusSnapshot, now time.Time, note string) {
	if s.out == nil {
		return
	}
	wallElapsed := now.Sub(s.t0Start).Seconds()
	simElapsed := wallElapsed * s.speedup
	var nextCands []float64
	if len(s.evHeap) > 0 {
		effGate := s.effectiveFIFOGate()
		nextCands = append(nextCands, math.Max(0, math.Max(s.evHeap[0].TargetWallOffsetSec, effGate)-wallElapsed))
	}
	if len(s.updHeap) > 0 {
		nextCands = append(nextCands, math.Max(0, s.updHeap[0].TargetWallOffsetSec-wallElapsed))
	}
	if len(s.delHeap) > 0 {
		nextCands = append(nextCands, math.Max(0, s.delHeap[0].TargetWallOffsetSec-wallElapsed))
	}
	if len(s.infHeap) > 0 {
		nextCands = append(nextCands, math.Max(0, s.infHeap[0].TargetWallOffsetSec-wallElapsed))
	}
	nextStr := "next_in=none"
	if len(nextCands) > 0 {
		minNext := nextCands[0]
		for _, c := range nextCands[1:] {
			if c < minNext {
				minNext = c
			}
		}
		nextStr = fmt.Sprintf("next_in=%.2fs", minNext)
	}
	cqsStr := "none"
	if len(snap.CQSummary) > 0 {
		cqsStr = strings.Join(snap.CQSummary, " ")
	}
	noteStr := ""
	if note != "" {
		noteStr = " | " + note
	}
	doneCount := s.scheduledDoneCount(snap)
	doneDenom := s.totalPlanned
	if s.hasPostT0PodGroups {
		doneDenom = len(s.plannedLogicalWLs) + s.resubmittedExtraWLs
	}
	fmt.Fprintf(
		s.out,
		"[%s] wall=%s sim=%.1fs | submitted=%d/%d queued=%d (%s) | workloads[adm=%d,pend=%d,done=%d/%d] | pods[run=%d,pend=%d,succ=%d] | cqs: %s%s\n",
		time.Now().UTC().Format("15:04:05"),
		schema.FormatDurationHMS(wallElapsed),
		simElapsed,
		s.submittedCount, s.totalPlanned, len(s.evHeap), nextStr,
		snap.WorkloadsAdmitted, snap.WorkloadsPending, doneCount, doneDenom,
		snap.PodsRunning, snap.PodsPending, snap.PodsSucceeded,
		cqsStr, noteStr,
	)
}

// RunScenarioReplay runs timed workflow/infra/update/delete events in a single chamber and waits for completion.
func RunScenarioReplay(ctx context.Context, mgr *chamber.ChamberManager, bundle *ScenarioBundle, opts ReplayOptions) (ReplayResult, error) {
	if opts.Speedup <= 0 {
		opts.Speedup = 1.0
	}
	out := opts.Out
	if bundle.InitialJumpRawSec > 0 && out != nil {
		expiredMsg := ""
		if bundle.ExpiredInitialPodsCount > 0 {
			expiredMsg = fmt.Sprintf("; %d initial pod(s) from t0 already finished before jump", bundle.ExpiredInitialPodsCount)
		}
		fmt.Fprintf(
			out,
			"==> Immediately jumping to first workload timestamp %s (+%.2fs raw / +%.2fs wall from t0%s)...\n",
			bundle.EffectiveStartISO, bundle.InitialJumpRawSec, bundle.InitialJumpWallSec, expiredMsg,
		)
	}

	s := newSingleClusterReplayState(mgr, bundle, opts)
	defaultServingSettleWallSec := math.Max(5.0, (bundle.TEndEpoch-bundle.EffectiveStartEpoch)/math.Max(1e-6, opts.Speedup)+5.0)
	hasWallCap := opts.MaxRunSeconds != nil && *opts.MaxRunSeconds > 0

	effStatusInterval := opts.StatusIntervalSec
	if math.IsNaN(effStatusInterval) || math.IsInf(effStatusInterval, 0) || effStatusInterval <= 0 {
		effStatusInterval = 0.01
	} else {
		effStatusInterval = math.Max(0.01, effStatusInterval)
	}
	fastPollFloor := 0.5
	if s.totalPlanned+len(s.initialWLKeys) > 200 {
		fastPollFloor = 1.5
	}
	s.pollIntervalSec = math.Max(0.01, math.Min(effStatusInterval, fastPollFloor))

	effHealthInterval := opts.HealthCheckIntervalSec
	if effHealthInterval <= 0 {
		effHealthInterval = 15.0
	}
	effHealthInterval = math.Max(1.0, effHealthInterval)

	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigCh)

	stopRequested := false
	receivedSig := 0
	stopReason := "completed"
	var healthIssues []string
	var baselineHealth *chamber.HealthSnapshot
	bootstrapLagSec := 0.0
	compensatedT0Pods := 0

	checkSignals := func() bool {
		if stopRequested {
			return true
		}
		select {
		case sig := <-sigCh:
			stopRequested = true
			if sNum, ok := sig.(syscall.Signal); ok {
				receivedSig = int(sNum)
			} else {
				receivedSig = int(syscall.SIGINT)
			}
			stopReason = "interrupted"
			if out != nil {
				fmt.Fprintf(out, "\n==> Received signal %d; stopping testrunner gracefully...\n", receivedSig)
			}
			return true
		default:
		}
		if ctx != nil && ctx.Err() != nil {
			stopRequested = true
			receivedSig = int(syscall.SIGINT)
			stopReason = "interrupted"
			return true
		}
		return false
	}

	if opts.CheckControlPlaneHealth && !checkSignals() {
		okStart, startIssues, snapH := chamber.VerifyChamberControlPlaneHealth(ctx, mgr, nil, nil, 0, 0)
		baselineHealth = &snapH
		if !okStart && !checkSignals() {
			healthIssues = append([]string(nil), startIssues...)
			stopReason = "control_plane_unhealthy"
			if out != nil {
				fmt.Fprintf(out, "ERROR: Chamber control plane unhealthy before replay start: %s\n", strings.Join(startIssues, "; "))
			}
		}
	}

	if !checkSignals() && stopReason != "control_plane_unhealthy" {
		var finiteT0Pods []InitialPodSpec
		for _, w := range bundle.InitialWorkloads {
			for _, p := range w.Pods {
				if !p.IsInfinite {
					finiteT0Pods = append(finiteT0Pods, p)
				}
			}
		}
		for _, p := range bundle.InitialPods {
			if !p.IsInfinite {
				finiteT0Pods = append(finiteT0Pods, p)
			}
		}
		if !opts.T0PodsStartedAt.IsZero() {
			bootstrapLagSec = math.Max(0.0, time.Since(opts.T0PodsStartedAt).Seconds())
		}
		if len(finiteT0Pods) > 0 && (opts.HoldFiniteT0Pods || bootstrapLagSec >= 0.05) {
			var compErr error
			compensatedT0Pods, compErr = CompensateFiniteT0PodsForBootstrapLag(
				ctx, s.client, opts.HoldState, finiteT0Pods, bootstrapLagSec,
				opts.HoldFiniteT0Pods, 3, 200*time.Millisecond, out,
			)
			if compErr != nil {
				return ReplayResult{}, compErr
			}
		}
		released, relErr := ReleaseT0CompletionHold(ctx, s.client, opts.HoldState)
		if relErr != nil {
			return ReplayResult{}, relErr
		}
		if released > 0 && out != nil {
			fmt.Fprintf(out, "==> Released the completion hold of %d finite t0 Pod(s) at replay start.\n", released)
		}
	}

	startEpoch := float64(time.Now().UnixNano()) / 1e9
	s.t0Start = time.Now()
	if !checkSignals() && stopReason != "control_plane_unhealthy" {
		s.recordNodeCapacitySnapshot(startEpoch)
	}
	nextStatusAt := s.t0Start
	nextPollAt := s.t0Start
	nextHealthAt := s.t0Start.Add(time.Duration(effHealthInterval * float64(time.Second)))

	for !checkSignals() && stopReason != "control_plane_unhealthy" {
		now := time.Now()
		wallElapsed := now.Sub(s.t0Start).Seconds()

		if hasWallCap && wallElapsed >= *opts.MaxRunSeconds {
			snap, err := s.pollCluster(ctx, now)
			if err != nil {
				return ReplayResult{}, err
			}
			s.printStatusLine(snap, now, "run duration reached")
			if out != nil {
				fmt.Fprintf(out, "==> Configured test run duration (%.1fs) reached after submitting %d/%d workflows.\n", *opts.MaxRunSeconds, s.submittedCount, s.totalPlanned)
			}
			if !stopRequested {
				stopReason = "duration_reached"
			}
			break
		}

		ranInfra, err := s.drainDueInfraEvents(ctx, time.Since(s.t0Start).Seconds(), true, false, &stopRequested)
		if err != nil {
			return ReplayResult{}, err
		}
		if ranInfra {
			continue
		}

		nowElEv := time.Since(s.t0Start).Seconds()
		var overdueCreates map[OwnerKey]float64
		if (len(s.updHeap) > 0 || len(s.delHeap) > 0) && len(s.evHeap) > 0 {
			overdueCreates = overdueCreateTSByKey(s.evHeap, nowElEv, s.cancelledUnsubmitted)
		}
		dueDelIdx := firstRunnableDeletion(s.delHeap, nowElEv, overdueCreates)
		dueUpdIdx := firstRunnableUpdate(s.updHeap, nowElEv, overdueCreates)
		fifoGateOpen := nowElEv >= s.effectiveFIFOGate()
		hasDueCreate := fifoGateOpen && len(s.evHeap) > 0 && s.evHeap[0].TargetWallOffsetSec <= nowElEv

		type dueKind struct {
			ts   float64
			prio int
			kind string
		}
		var dueKinds []dueKind
		if dueDelIdx >= 0 {
			dueKinds = append(dueKinds, dueKind{ts: roundTo(s.delHeap[dueDelIdx].TargetWallOffsetSec, 6), prio: 0, kind: "delete"})
		}
		if hasDueCreate {
			dueKinds = append(dueKinds, dueKind{ts: roundTo(s.evHeap[0].TargetWallOffsetSec, 6), prio: 1, kind: "create"})
		}
		if dueUpdIdx >= 0 {
			dueKinds = append(dueKinds, dueKind{ts: roundTo(s.updHeap[dueUpdIdx].TargetWallOffsetSec, 6), prio: 2, kind: "update"})
		}

		var dueBatch []ScheduledWorkflow
		if len(dueKinds) > 0 {
			sort.Slice(dueKinds, func(i, j int) bool {
				if dueKinds[i].ts != dueKinds[j].ts {
					return dueKinds[i].ts < dueKinds[j].ts
				}
				return dueKinds[i].prio < dueKinds[j].prio
			})
			switch dueKinds[0].kind {
			case "delete":
				delEv := heap.Remove(&s.delHeap, dueDelIdx).(ScheduledWorkflowDeletion)
				if err := s.executeWorkflowDeletion(ctx, delEv, time.Since(s.t0Start).Seconds()); err != nil {
					return ReplayResult{}, err
				}
				continue
			case "update":
				updEv := heap.Remove(&s.updHeap, dueUpdIdx).(ScheduledWorkflowUpdate)
				if err := s.executeWorkflowUpdate(ctx, updEv, time.Since(s.t0Start).Seconds()); err != nil {
					return ReplayResult{}, err
				}
				continue
			case "create":
				nextSubTS := s.evHeap[0].TargetWallOffsetSec
				batchCutoff := nowElEv
				if len(s.delHeap) > 0 && s.delHeap[0].TargetWallOffsetSec <= batchCutoff {
					batchCutoff = math.Min(batchCutoff, s.delHeap[0].TargetWallOffsetSec-1e-6)
				}
				if len(s.updHeap) > 0 && s.updHeap[0].TargetWallOffsetSec < batchCutoff {
					batchCutoff = math.Min(batchCutoff, s.updHeap[0].TargetWallOffsetSec)
				}
				batchCutoff = math.Max(batchCutoff, nextSubTS)
				poppedCancelled := false
				for len(s.evHeap) > 0 && s.evHeap[0].TargetWallOffsetSec <= batchCutoff+1e-9 {
					cand := heap.Pop(&s.evHeap).(ScheduledWorkflow)
					cKey := OwnerKey{Namespace: cand.Namespace, Kind: cand.ObjectKind, Name: cand.Name, IncarnationIndex: cand.IncarnationIndex}
					if s.cancelledUnsubmitted[cKey] {
						delete(s.cancelledUnsubmitted, cKey)
						delete(s.fifoDeferredSeqs, cand.Seq)
						poppedCancelled = true
						continue
					}
					dueBatch = append(dueBatch, cand)
					if len(dueBatch) >= 200 {
						break
					}
				}
				if len(dueBatch) == 0 && poppedCancelled {
					continue
				}
			}
		}

		if len(dueBatch) > 0 {
			if err := s.submitDueCreateBatch(ctx, dueBatch, nowElEv, opts.MaxRunSeconds); err != nil {
				return ReplayResult{}, err
			}
			continue
		}

		now = time.Now()
		if opts.CheckControlPlaneHealth && !checkSignals() && !now.Before(nextHealthAt) {
			okMid, midIssues, _ := chamber.VerifyChamberControlPlaneHealth(ctx, mgr, baselineHealth, nil, 0, 0)
			nextHealthAt = time.Now().Add(time.Duration(effHealthInterval * float64(time.Second)))
			if !okMid && !checkSignals() {
				healthIssues = append([]string(nil), midIssues...)
				stopReason = "control_plane_unhealthy"
				if out != nil {
					fmt.Fprintf(out, "ERROR: Chamber control plane became unhealthy during replay: %s\n", strings.Join(midIssues, "; "))
				}
				break
			}
		}

		dueStatus := !now.Before(nextStatusAt)
		needFastPoll := (len(s.evHeap) == 0 && len(s.updHeap) == 0 && len(s.delHeap) == 0) || len(s.initialWLKeys) > 0 || len(s.knownDeployNamesByNS) > 0
		duePoll := needFastPoll && !now.Before(nextPollAt)
		if dueStatus || duePoll {
			snap, err := s.pollCluster(ctx, now)
			if err != nil {
				return ReplayResult{}, err
			}
			statusPrinted := false
			if dueStatus {
				s.printStatusLine(snap, now, "")
				statusPrinted = true
				step := time.Duration(effStatusInterval * float64(time.Second))
				for !nextStatusAt.After(now) {
					nextStatusAt = nextStatusAt.Add(step)
				}
			}
			pollStep := time.Duration(s.pollIntervalSec * float64(time.Second))
			for !nextPollAt.After(now) {
				nextPollAt = nextPollAt.Add(pollStep)
			}

			if len(s.evHeap) == 0 && len(s.updHeap) == 0 && len(s.delHeap) == 0 {
				if !opts.WaitForCompletion {
					if !statusPrinted {
						s.printStatusLine(snap, now, "")
					}
					if out != nil {
						fmt.Fprintln(out, "==> All scenario workflows submitted (--no-wait-for-completion).")
					}
					if !stopRequested {
						stopReason = "completed"
					}
					break
				}
				s.reconcileVanishedUnseenWorkflows(ctx, snap, now)
				doneCount := s.scheduledDoneCount(snap)
				finNonCancel := 0
				for wk := range s.everFinishedSchedWLs {
					if !s.cancelledSchedWLKeys[wk] {
						finNonCancel++
					}
				}
				finiteBatchDone := finNonCancel + s.finiteBatchCancelled
				expectedSubmittedWLs := s.submittedCount
				if s.hasPostT0PodGroups {
					expectedSubmittedWLs = len(s.submittedLogicalWLs)
				}
				initDone := s.finiteInitialWLsDone(snap)
				activeHasServing := false
				for _, r := range s.activeDeploymentReplicas {
					if r > 0 {
						activeHasServing = true
						break
					}
				}
				if activeHasServing {
					s.scaleZeroDrainDeadline = nil
				} else if len(s.liveServingWLs) > 0 && s.scaleZeroDrainDeadline == nil {
					dl := now.Add(4 * time.Second)
					s.scaleZeroDrainDeadline = &dl
				}
				servingDrained := len(s.liveServingWLs) == 0 || s.scaleZeroDrainDeadline == nil || !now.Before(*s.scaleZeroDrainDeadline)
				if !activeHasServing && servingDrained {
					allBatchDone := doneCount >= expectedSubmittedWLs
					if len(s.knownDeployNamesByNS) > 0 {
						allBatchDone = finiteBatchDone >= s.finiteBatchSubmitted
					}
					if s.submittedCount > 0 && allBatchDone && initDone {
						if _, err := s.drainDueInfraEvents(ctx, time.Since(s.t0Start).Seconds(), true, true, &stopRequested); err != nil {
							return ReplayResult{}, err
						}
						if !statusPrinted {
							s.printStatusLine(snap, now, "")
						}
						if out != nil {
							fmt.Fprintf(out, "==> All %d submitted scenario workflows completed!\n", s.submittedCount)
						}
						if !stopRequested {
							stopReason = "completed"
						}
						break
					}
					if s.submittedCount == 0 && initDone && (len(s.finiteInitialWLKey) > 0 || (len(s.infHeap) == 0 && snap.Reachable && snap.PodsRunning == 0 && snap.WorkloadsAdmitted == 0)) {
						if _, err := s.drainDueInfraEvents(ctx, time.Since(s.t0Start).Seconds(), true, true, &stopRequested); err != nil {
							return ReplayResult{}, err
						}
						if !statusPrinted {
							s.printStatusLine(snap, now, "")
						}
						if out != nil {
							fmt.Fprintln(out, "==> No pending workflows or running finite initial workloads remaining.")
						}
						if !stopRequested {
							stopReason = "completed"
						}
						break
					}
				} else if !hasWallCap && len(s.infHeap) == 0 && finiteBatchDone >= s.finiteBatchSubmitted && initDone && now.Sub(s.t0Start).Seconds() >= defaultServingSettleWallSec {
					if _, err := s.drainDueInfraEvents(ctx, time.Since(s.t0Start).Seconds(), true, true, &stopRequested); err != nil {
						return ReplayResult{}, err
					}
					if !statusPrinted {
						s.printStatusLine(snap, now, "")
					}
					if out != nil {
						fmt.Fprintf(out, "==> All scheduled events replayed and serving Deployments settled (%.1fs window reached).\n", defaultServingSettleWallSec)
					}
					if !stopRequested {
						stopReason = "completed"
					}
					break
				}
			}
		}

		sleepDur := s.computeNextWake(time.Now(), nextStatusAt, nextPollAt, nextHealthAt, opts.CheckControlPlaneHealth, opts.MaxRunSeconds)
		timer := time.NewTimer(sleepDur)
		select {
		case <-timer.C:
		case sig := <-sigCh:
			timer.Stop()
			stopRequested = true
			if sNum, ok := sig.(syscall.Signal); ok {
				receivedSig = int(sNum)
			} else {
				receivedSig = int(syscall.SIGINT)
			}
			stopReason = "interrupted"
			if out != nil {
				fmt.Fprintf(out, "\n==> Received signal %d; stopping testrunner gracefully...\n", receivedSig)
			}
		case <-ctx.Done():
			timer.Stop()
			stopRequested = true
			receivedSig = int(syscall.SIGINT)
			stopReason = "interrupted"
		}
	}

	if opts.CheckControlPlaneHealth && baselineHealth != nil && !stopRequested && stopReason != "control_plane_unhealthy" {
		okEnd, endIssues, _ := chamber.VerifyChamberControlPlaneHealth(ctx, mgr, baselineHealth, nil, 0, 0)
		if !okEnd && !checkSignals() {
			healthIssues = append([]string(nil), endIssues...)
			stopReason = "control_plane_unhealthy"
			if out != nil {
				fmt.Fprintf(out, "ERROR: Chamber control plane unhealthy at replay end: %s\n", strings.Join(endIssues, "; "))
			}
		}
	}

	if !stopRequested && stopReason != "control_plane_unhealthy" {
		s.syncServingWorkloads(ctx, nil, nil, nil)
	}

	retiredList := make([]map[string]any, 0, len(s.retiredServingWorkloads))
	for _, doc := range s.retiredServingWorkloads {
		retiredList = append(retiredList, doc)
	}

	finalReason := stopReason
	finalSig := 0
	if stopRequested {
		finalReason = "interrupted"
		finalSig = receivedSig
	}
	return ReplayResult{
		StartEpoch:              startEpoch,
		EndEpoch:                float64(time.Now().UnixNano()) / 1e9,
		SubmittedCount:          s.submittedCount,
		TotalPods:               s.totalPodsSubmitted,
		StopReason:              finalReason,
		SignalNum:               finalSig,
		BootstrapLagSec:         bootstrapLagSec,
		HealthIssues:            healthIssues,
		CompensatedT0Pods:       compensatedT0Pods,
		RetiredServingWorkloads: retiredList,
		NodeCapacityTimeline:    s.nodeCapacityTimeline,
	}, nil
}

func (s *singleClusterReplayState) computeNextWake(
	now, nextStatusAt, nextPollAt, nextHealthAt time.Time,
	effHealthCheck bool,
	maxRunSeconds *float64,
) time.Duration {
	wallElapsed := now.Sub(s.t0Start).Seconds()
	wake := nextStatusAt.Sub(now).Seconds()
	if (len(s.evHeap) == 0 && len(s.updHeap) == 0 && len(s.delHeap) == 0) || len(s.initialWLKeys) > 0 || len(s.knownDeployNamesByNS) > 0 {
		wake = math.Min(wake, nextPollAt.Sub(now).Seconds())
	}
	if effHealthCheck {
		wake = math.Min(wake, nextHealthAt.Sub(now).Seconds())
	}
	if len(s.evHeap) > 0 {
		wake = math.Min(wake, math.Max(s.evHeap[0].TargetWallOffsetSec, s.effectiveFIFOGate())-wallElapsed)
	}
	var overdue map[OwnerKey]float64
	if (len(s.updHeap) > 0 || len(s.delHeap) > 0) && len(s.evHeap) > 0 {
		overdue = overdueCreateTSByKey(s.evHeap, wallElapsed, s.cancelledUnsubmitted)
	}
	for _, ev := range s.updHeap {
		if !isUpdateHeldBehindCreate(ev, overdue) {
			wake = math.Min(wake, ev.TargetWallOffsetSec-wallElapsed)
		}
	}
	for _, ev := range s.delHeap {
		if !isDeletionHeldBehindCreate(ev, overdue) {
			wake = math.Min(wake, ev.TargetWallOffsetSec-wallElapsed)
		}
	}
	if len(s.infHeap) > 0 {
		wake = math.Min(wake, s.infHeap[0].TargetWallOffsetSec-wallElapsed)
	}
	if len(s.deferredQueueDeletes) > 0 {
		wake = math.Min(wake, s.deferredQueueDeletes[0].TargetWallOffsetSec-wallElapsed)
	}
	if maxRunSeconds != nil && *maxRunSeconds > 0 {
		wake = math.Min(wake, *maxRunSeconds-wallElapsed)
	}
	sleepSec := math.Min(math.Max(0.01, wake), 1.0)
	return time.Duration(sleepSec * float64(time.Second))
}
