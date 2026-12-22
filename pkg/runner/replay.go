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
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"sort"
	"strings"
	"time"

	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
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
	EnableWatchCache        bool
	Out                     io.Writer
}

func (s *singleClusterReplayState) popDueDeletionBurst(
	firstIdx int,
	nowElEv float64,
	fifoGateOpen bool,
	dueUpdIdx int,
	overdueCreates map[OwnerKey]float64,
) []ScheduledWorkflowDeletion {
	const maxDeletionBurst = 64
	first := s.delHeap.RemoveAt(firstIdx)
	batch := []ScheduledWorkflowDeletion{first}
	if first.DeleteReason == "before_recreate" {
		return batch
	}

	deleteCutoff := nowElEv
	if s.infHeap.Len() > 0 && s.infHeap.Peek().TargetWallOffsetSec <= deleteCutoff {
		deleteCutoff = math.Min(deleteCutoff, s.infHeap.Peek().TargetWallOffsetSec-1e-6)
	}
	if s.deferredQueueDeletes.Len() > 0 && s.deferredQueueDeletes.Peek().TargetWallOffsetSec <= deleteCutoff {
		deleteCutoff = math.Min(deleteCutoff, s.deferredQueueDeletes.Peek().TargetWallOffsetSec-1e-6)
	}
	if fifoGateOpen && s.evHeap.Len() > 0 {
		deleteCutoff = math.Min(deleteCutoff, s.evHeap.Peek().TargetWallOffsetSec)
	}
	if dueUpdIdx >= 0 {
		deleteCutoff = math.Min(deleteCutoff, s.updHeap.Items()[dueUpdIdx].TargetWallOffsetSec)
	}
	deleteCutoff = math.Max(deleteCutoff, first.TargetWallOffsetSec)

	seenApplied := make(map[[2]string]bool)
	seenInc := make(map[OwnerKey]bool)
	seenWholeLogical := make(map[OwnerKey]bool)
	seenAnyLogical := make(map[OwnerKey]bool)
	seenInitWL := make(map[[2]string]bool)
	resolveLogical := func(d ScheduledWorkflowDeletion) (OwnerKey, bool) {
		inc := OwnerKey{Namespace: d.Namespace, Kind: d.ObjectKind, Name: d.Name, IncarnationIndex: d.IncarnationIndex}
		logical := inc
		if lk, ok := s.pgLogicalByMemberInc[inc]; ok {
			logical = lk
		} else if lk, ok := s.pgLogicalByMemberInc[OwnerKey{Namespace: d.Namespace, Kind: d.ObjectKind, Name: d.AppliedName, IncarnationIndex: d.IncarnationIndex}]; ok {
			logical = lk
		}
		return logical, logical != inc
	}
	recordKeys := func(d ScheduledWorkflowDeletion) {
		if d.AppliedName != "" {
			seenApplied[[2]string{d.Namespace, d.AppliedName}] = true
		}
		if d.Name != "" || d.AppliedName != "" {
			inc := OwnerKey{Namespace: d.Namespace, Kind: d.ObjectKind, Name: d.Name, IncarnationIndex: d.IncarnationIndex}
			seenInc[inc] = true
			logical, isPGMemberDel := resolveLogical(d)
			seenAnyLogical[logical] = true
			if !isPGMemberDel {
				seenWholeLogical[logical] = true
			}
		}
		for _, n := range d.InitialWorkloadNames {
			seenInitWL[[2]string{d.Namespace, n}] = true
		}
		if d.InitialWorkloadName != "" {
			seenInitWL[[2]string{d.Namespace, d.InitialWorkloadName}] = true
		}
	}
	conflicts := func(d ScheduledWorkflowDeletion) bool {
		if d.AppliedName != "" && seenApplied[[2]string{d.Namespace, d.AppliedName}] {
			return true
		}
		if d.Name != "" || d.AppliedName != "" {
			inc := OwnerKey{Namespace: d.Namespace, Kind: d.ObjectKind, Name: d.Name, IncarnationIndex: d.IncarnationIndex}
			if seenInc[inc] {
				return true
			}
			logical, isPGMemberDel := resolveLogical(d)
			if isPGMemberDel {
				if seenWholeLogical[logical] {
					return true
				}
			} else if seenAnyLogical[logical] || seenWholeLogical[inc] {
				return true
			}
		}
		for _, n := range d.InitialWorkloadNames {
			if seenInitWL[[2]string{d.Namespace, n}] {
				return true
			}
		}
		if d.InitialWorkloadName != "" && seenInitWL[[2]string{d.Namespace, d.InitialWorkloadName}] {
			return true
		}
		return false
	}

	recordKeys(first)
	for len(batch) < maxDeletionBurst && s.delHeap.Len() > 0 {
		idx := firstRunnableIndex(
			s.delHeap, deleteCutoff+1e-9,
			func(e ScheduledWorkflowDeletion) float64 { return e.TargetWallOffsetSec },
			func(e ScheduledWorkflowDeletion) bool {
				return e.DeleteReason == "before_recreate" || isDeletionHeldBehindCreate(e, overdueCreates) || conflicts(e)
			},
		)
		if idx < 0 {
			break
		}
		cand := s.delHeap.RemoveAt(idx)
		recordKeys(cand)
		batch = append(batch, cand)
	}
	return batch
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
	var rawOv []*kueuev1beta2.Workload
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
	if s.evHeap.Len() > 0 {
		effGate := s.effectiveFIFOGate()
		nextCands = append(nextCands, math.Max(0, math.Max(s.evHeap.Peek().TargetWallOffsetSec, effGate)-wallElapsed))
	}
	if s.updHeap.Len() > 0 {
		nextCands = append(nextCands, math.Max(0, s.updHeap.Peek().TargetWallOffsetSec-wallElapsed))
	}
	if s.delHeap.Len() > 0 {
		nextCands = append(nextCands, math.Max(0, s.delHeap.Peek().TargetWallOffsetSec-wallElapsed))
	}
	if s.infHeap.Len() > 0 {
		nextCands = append(nextCands, math.Max(0, s.infHeap.Peek().TargetWallOffsetSec-wallElapsed))
	}
	nextStr := "next_in=none"
	if len(nextCands) > 0 {
		nextStr = fmt.Sprintf("next_in=%.2fs", slices.Min(nextCands))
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
		s.submittedCount, s.totalPlanned, s.evHeap.Len(), nextStr,
		snap.WorkloadsAdmitted, snap.WorkloadsPending, doneCount, doneDenom,
		snap.PodsRunning, snap.PodsPending, snap.PodsSucceeded,
		cqsStr, noteStr,
	)
}

// RunScenarioReplay runs timed workflow/infra/update/delete events in a single chamber and waits for completion.
func RunScenarioReplay(ctx context.Context, mgr *chamber.ChamberManager, bundle *ScenarioBundle, opts ReplayOptions) (ReplayResult, error) {
	if mgr == nil {
		return ReplayResult{}, errors.New("chamber manager must not be nil")
	}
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
	if opts.EnableWatchCache && mgr.WatchCache() == nil {
		if cc := mgr.ChamberClient(); cc != nil && cc.Clientset() != nil && cc.Kueue() != nil && cc.Dynamic() != nil {
			if wc, wcErr := k8sclient.NewClusterWatchCache(cc, true); wcErr == nil {
				if wc.Start(ctx, 5*time.Second) == nil {
					mgr.SetWatchCache(wc)
					defer func() {
						mgr.SetWatchCache(nil)
						wc.Stop()
					}()
				} else {
					wc.Stop()
				}
			}
		}
	}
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

	stopRequested := false
	receivedSig := 0
	stopReason := StopReasonCompleted
	var healthIssues []string
	var baselineHealth *chamber.HealthSnapshot
	bootstrapLagSec := 0.0
	compensatedT0Pods := 0

	sigGuard := newReplaySignalGuard(ctx, func(sigNum int, fromSignal bool) {
		stopRequested = true
		if sigNum > 0 && receivedSig == 0 {
			receivedSig = sigNum
		}
		stopReason = StopReasonInterrupted
		if fromSignal && out != nil {
			fmt.Fprintf(out, "\n==> Received signal %d; stopping testrunner gracefully...\n", receivedSig)
		}
	}, replayInterruptSignals...)
	defer sigGuard.Stop()

	checkSignals := func() bool {
		return stopRequested || sigGuard.Poll()
	}

	isGracefulInterrupt := func(err error) bool {
		if err == nil {
			return false
		}
		if checkSignals() || (ctx != nil && ctx.Err() != nil) {
			stopRequested = true
			stopReason = StopReasonInterrupted
			return true
		}
		return false
	}

	if opts.CheckControlPlaneHealth && !checkSignals() {
		okStart, startIssues, snapH := chamber.VerifyChamberControlPlaneHealth(ctx, mgr, nil, nil, 0, 0)
		baselineHealth = &snapH
		if !okStart && !checkSignals() {
			healthIssues = append([]string(nil), startIssues...)
			stopReason = StopReasonControlPlaneUnhealthy
			if out != nil {
				fmt.Fprintf(out, "ERROR: Chamber control plane unhealthy before replay start: %s\n", strings.Join(startIssues, "; "))
			}
		}
	}

	if !checkSignals() && stopReason != StopReasonControlPlaneUnhealthy {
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
			if compErr != nil && !isGracefulInterrupt(compErr) {
				return ReplayResult{}, compErr
			}
		}
		if !checkSignals() {
			released, relErr := ReleaseT0CompletionHold(ctx, s.client, opts.HoldState)
			if relErr != nil && !isGracefulInterrupt(relErr) {
				return ReplayResult{}, relErr
			}
			if released > 0 && out != nil {
				fmt.Fprintf(out, "==> Released the completion hold of %d finite t0 Pod(s) at replay start.\n", released)
			}
		}
	}

	startEpoch := float64(time.Now().UnixNano()) / 1e9
	s.t0Start = time.Now()
	if !checkSignals() && stopReason != StopReasonControlPlaneUnhealthy {
		s.recordNodeCapacitySnapshot(startEpoch)
	}
	nextStatusAt := s.t0Start
	nextPollAt := s.t0Start
	nextHealthAt := s.t0Start.Add(time.Duration(effHealthInterval * float64(time.Second)))
	dispatchedSinceLastCheck := 0

	periodicDue := func(now time.Time) bool {
		if opts.CheckControlPlaneHealth && !now.Before(nextHealthAt) {
			return true
		}
		if !now.Before(nextStatusAt) {
			return true
		}
		needFastPoll := (s.evHeap.Len() == 0 && s.updHeap.Len() == 0 && s.delHeap.Len() == 0) || len(s.initialWLKeys) > 0 || len(s.knownDeployNamesByNS) > 0
		return needFastPoll && !now.Before(nextPollAt)
	}

	runPeriodicMaintenance := func(now time.Time, allowCompletionExit bool) (bool, error) {
		dispatchedSinceLastCheck = 0
		if opts.CheckControlPlaneHealth && !checkSignals() && !now.Before(nextHealthAt) {
			okMid, midIssues, _ := chamber.VerifyChamberControlPlaneHealth(ctx, mgr, baselineHealth, nil, 0, 0)
			nextHealthAt = time.Now().Add(time.Duration(effHealthInterval * float64(time.Second)))
			if !okMid && !checkSignals() {
				healthIssues = append([]string(nil), midIssues...)
				stopReason = StopReasonControlPlaneUnhealthy
				if out != nil {
					fmt.Fprintf(out, "ERROR: Chamber control plane became unhealthy during replay: %s\n", strings.Join(midIssues, "; "))
				}
				return true, nil
			}
		}

		dueStatus := !now.Before(nextStatusAt)
		needFastPoll := (s.evHeap.Len() == 0 && s.updHeap.Len() == 0 && s.delHeap.Len() == 0) || len(s.initialWLKeys) > 0 || len(s.knownDeployNamesByNS) > 0
		duePoll := needFastPoll && !now.Before(nextPollAt)
		if !dueStatus && !duePoll {
			return false, nil
		}
		pollStart := time.Now()
		snap, err := s.pollCluster(ctx, now)
		if err != nil {
			return false, err
		}
		doneAt := time.Now()
		pollDur := doneAt.Sub(pollStart)
		statusPrinted := false
		if dueStatus {
			s.printStatusLine(snap, doneAt, "")
			statusPrinted = true
			statusStep := time.Duration(effStatusInterval * float64(time.Second))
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

		if !allowCompletionExit || s.evHeap.Len() != 0 || s.updHeap.Len() != 0 || s.delHeap.Len() != 0 {
			return false, nil
		}
		if !opts.WaitForCompletion {
			if !statusPrinted {
				s.printStatusLine(snap, now, "")
			}
			if out != nil {
				fmt.Fprintln(out, "==> All scenario workflows submitted (--no-wait-for-completion).")
			}
			if !stopRequested {
				stopReason = StopReasonCompleted
			}
			return true, nil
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
					return false, err
				}
				if !statusPrinted {
					s.printStatusLine(snap, now, "")
				}
				if out != nil {
					fmt.Fprintf(out, "==> All %d submitted scenario workflows completed!\n", s.submittedCount)
				}
				if !stopRequested {
					stopReason = StopReasonCompleted
				}
				return true, nil
			}
			if s.submittedCount == 0 && initDone && (len(s.finiteInitialWLKey) > 0 || (s.infHeap.Len() == 0 && snap.Reachable && snap.PodsRunning == 0 && snap.WorkloadsAdmitted == 0)) {
				if _, err := s.drainDueInfraEvents(ctx, time.Since(s.t0Start).Seconds(), true, true, &stopRequested); err != nil {
					return false, err
				}
				if !statusPrinted {
					s.printStatusLine(snap, now, "")
				}
				if out != nil {
					fmt.Fprintln(out, "==> No pending workflows or running finite initial workloads remaining.")
				}
				if !stopRequested {
					stopReason = StopReasonCompleted
				}
				return true, nil
			}
		} else if !hasWallCap && s.infHeap.Len() == 0 && finiteBatchDone >= s.finiteBatchSubmitted && initDone && now.Sub(s.t0Start).Seconds() >= defaultServingSettleWallSec {
			if _, err := s.drainDueInfraEvents(ctx, time.Since(s.t0Start).Seconds(), true, true, &stopRequested); err != nil {
				return false, err
			}
			if !statusPrinted {
				s.printStatusLine(snap, now, "")
			}
			if out != nil {
				fmt.Fprintf(out, "==> All scheduled events replayed and serving Deployments settled (%.1fs window reached).\n", defaultServingSettleWallSec)
			}
			if !stopRequested {
				stopReason = StopReasonCompleted
			}
			return true, nil
		}
		return false, nil
	}

replayLoop:
	for !checkSignals() && stopReason != StopReasonControlPlaneUnhealthy {
		now := time.Now()
		wallElapsed := now.Sub(s.t0Start).Seconds()

		if hasWallCap && wallElapsed >= *opts.MaxRunSeconds {
			snap, err := s.pollCluster(ctx, now)
			if err != nil {
				if isGracefulInterrupt(err) {
					break
				}
				return ReplayResult{}, err
			}
			s.printStatusLine(snap, now, "run duration reached")
			if out != nil {
				fmt.Fprintf(out, "==> Configured test run duration (%.1fs) reached after submitting %d/%d workflows.\n", *opts.MaxRunSeconds, s.submittedCount, s.totalPlanned)
			}
			if !stopRequested {
				stopReason = StopReasonDurationReached
			}
			break
		}

		// Prevent sustained event backlogs from starving health checks, status logs, and polls.
		if dispatchedSinceLastCheck > 0 && periodicDue(now) {
			done, err := runPeriodicMaintenance(now, false)
			if err != nil {
				if isGracefulInterrupt(err) {
					break
				}
				return ReplayResult{}, err
			}
			if done {
				break
			}
			continue
		}

		nowElEv := time.Since(s.t0Start).Seconds()
		var overdueCreates map[OwnerKey]float64
		if (s.updHeap.Len() > 0 || s.delHeap.Len() > 0) && s.evHeap.Len() > 0 {
			overdueCreates = overdueCreateTSByKey(s.evHeap, nowElEv, s.cancelledUnsubmitted)
		}
		infraTS, hasDueInfra := s.nextDueInfraTS(nowElEv)
		dueDelIdx := firstRunnableIndex(
			s.delHeap, nowElEv,
			func(e ScheduledWorkflowDeletion) float64 { return e.TargetWallOffsetSec },
			func(e ScheduledWorkflowDeletion) bool { return isDeletionHeldBehindCreate(e, overdueCreates) },
		)
		dueUpdIdx := firstRunnableIndex(
			s.updHeap, nowElEv,
			func(e ScheduledWorkflowUpdate) float64 { return e.TargetWallOffsetSec },
			func(e ScheduledWorkflowUpdate) bool { return isUpdateHeldBehindCreate(e, overdueCreates) },
		)
		fifoGateOpen := nowElEv >= s.effectiveFIFOGate()
		hasDueCreate := fifoGateOpen && s.evHeap.Len() > 0 && s.evHeap.Peek().TargetWallOffsetSec <= nowElEv

		type dueKind struct {
			ts   float64
			prio int
			kind string
		}
		var dueKinds []dueKind
		if hasDueInfra {
			dueKinds = append(dueKinds, dueKind{ts: roundTo(infraTS, 6), prio: 0, kind: "infra"})
		}
		if dueDelIdx >= 0 {
			dueKinds = append(dueKinds, dueKind{ts: roundTo(s.delHeap.Items()[dueDelIdx].TargetWallOffsetSec, 6), prio: 1, kind: "delete"})
		}
		if hasDueCreate {
			dueKinds = append(dueKinds, dueKind{ts: roundTo(s.evHeap.Peek().TargetWallOffsetSec, 6), prio: 2, kind: "create"})
		}
		if dueUpdIdx >= 0 {
			dueKinds = append(dueKinds, dueKind{ts: roundTo(s.updHeap.Items()[dueUpdIdx].TargetWallOffsetSec, 6), prio: 3, kind: "update"})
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
			case "infra":
				infraCutoff := nowElEv
				if len(dueKinds) > 1 {
					infraCutoff = math.Min(infraCutoff, dueKinds[1].ts)
				}
				infraCutoff = math.Max(infraCutoff, infraTS)
				ranInfra, err := s.drainDueInfraEvents(ctx, infraCutoff+1e-9, true, false, &stopRequested)
				if err != nil {
					if isGracefulInterrupt(err) {
						break replayLoop
					}
					return ReplayResult{}, err
				}
				if ranInfra {
					dispatchedSinceLastCheck++
					continue
				}
			case "delete":
				delBatch := s.popDueDeletionBurst(dueDelIdx, nowElEv, fifoGateOpen, dueUpdIdx, overdueCreates)
				if err := s.executeWorkflowDeletionBatch(ctx, delBatch, time.Since(s.t0Start).Seconds()); err != nil {
					if isGracefulInterrupt(err) {
						break replayLoop
					}
					return ReplayResult{}, err
				}
				dispatchedSinceLastCheck++
				continue
			case "update":
				updEv := s.updHeap.RemoveAt(dueUpdIdx)
				if err := s.executeWorkflowUpdate(ctx, updEv, time.Since(s.t0Start).Seconds()); err != nil {
					if isGracefulInterrupt(err) {
						break replayLoop
					}
					return ReplayResult{}, err
				}
				dispatchedSinceLastCheck++
				continue
			case "create":
				nextSubTS := s.evHeap.Peek().TargetWallOffsetSec
				batchCutoff := nowElEv
				if s.infHeap.Len() > 0 && s.infHeap.Peek().TargetWallOffsetSec <= batchCutoff {
					batchCutoff = math.Min(batchCutoff, s.infHeap.Peek().TargetWallOffsetSec-1e-6)
				}
				if s.deferredQueueDeletes.Len() > 0 && s.deferredQueueDeletes.Peek().TargetWallOffsetSec <= batchCutoff {
					batchCutoff = math.Min(batchCutoff, s.deferredQueueDeletes.Peek().TargetWallOffsetSec-1e-6)
				}
				if s.delHeap.Len() > 0 && s.delHeap.Peek().TargetWallOffsetSec <= batchCutoff {
					batchCutoff = math.Min(batchCutoff, s.delHeap.Peek().TargetWallOffsetSec-1e-6)
				}
				if s.updHeap.Len() > 0 && s.updHeap.Peek().TargetWallOffsetSec < batchCutoff {
					batchCutoff = math.Min(batchCutoff, s.updHeap.Peek().TargetWallOffsetSec)
				}
				batchCutoff = math.Max(batchCutoff, nextSubTS)
				poppedCancelled := false
				for s.evHeap.Len() > 0 && s.evHeap.Peek().TargetWallOffsetSec <= batchCutoff+1e-9 {
					cand := s.evHeap.PopItem()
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
					dispatchedSinceLastCheck++
					continue
				}
			}
			if stopRequested {
				break
			}
		}

		if len(dueBatch) > 0 {
			if err := s.submitDueCreateBatch(ctx, dueBatch, nowElEv, opts.MaxRunSeconds); err != nil {
				if isGracefulInterrupt(err) {
					break
				}
				return ReplayResult{}, err
			}
			dispatchedSinceLastCheck++
			continue
		}

		done, err := runPeriodicMaintenance(time.Now(), true)
		if err != nil {
			if isGracefulInterrupt(err) {
				break
			}
			return ReplayResult{}, err
		}
		if done {
			break
		}

		sleepDur := s.computeNextWake(time.Now(), nextStatusAt, nextPollAt, nextHealthAt, opts.CheckControlPlaneHealth, opts.MaxRunSeconds)
		sigGuard.Sleep(sleepDur)
	}

	if opts.CheckControlPlaneHealth && baselineHealth != nil && !stopRequested && stopReason != StopReasonControlPlaneUnhealthy {
		okEnd, endIssues, _ := chamber.VerifyChamberControlPlaneHealth(ctx, mgr, baselineHealth, nil, 0, 0)
		if !okEnd && !checkSignals() {
			healthIssues = append([]string(nil), endIssues...)
			stopReason = StopReasonControlPlaneUnhealthy
			if out != nil {
				fmt.Fprintf(out, "ERROR: Chamber control plane unhealthy at replay end: %s\n", strings.Join(endIssues, "; "))
			}
		}
	}

	if !stopRequested && stopReason != StopReasonControlPlaneUnhealthy {
		s.syncServingWorkloads(ctx, nil, nil, nil)
	}

	retiredList := make([]kueuev1beta2.Workload, 0, len(s.retiredServingWorkloads))
	for _, doc := range s.retiredServingWorkloads {
		retiredList = append(retiredList, doc)
	}

	finalReason := stopReason
	finalSig := 0
	if stopRequested {
		finalReason = StopReasonInterrupted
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
	if (s.evHeap.Len() == 0 && s.updHeap.Len() == 0 && s.delHeap.Len() == 0) || len(s.initialWLKeys) > 0 || len(s.knownDeployNamesByNS) > 0 {
		wake = math.Min(wake, nextPollAt.Sub(now).Seconds())
	}
	if effHealthCheck {
		wake = math.Min(wake, nextHealthAt.Sub(now).Seconds())
	}
	if s.evHeap.Len() > 0 {
		wake = math.Min(wake, math.Max(s.evHeap.Peek().TargetWallOffsetSec, s.effectiveFIFOGate())-wallElapsed)
	}
	var overdue map[OwnerKey]float64
	if (s.updHeap.Len() > 0 || s.delHeap.Len() > 0) && s.evHeap.Len() > 0 {
		overdue = overdueCreateTSByKey(s.evHeap, wallElapsed, s.cancelledUnsubmitted)
	}
	for _, ev := range s.updHeap.Items() {
		if !isUpdateHeldBehindCreate(ev, overdue) {
			wake = math.Min(wake, ev.TargetWallOffsetSec-wallElapsed)
		}
	}
	for _, ev := range s.delHeap.Items() {
		if !isDeletionHeldBehindCreate(ev, overdue) {
			wake = math.Min(wake, ev.TargetWallOffsetSec-wallElapsed)
		}
	}
	if s.infHeap.Len() > 0 {
		wake = math.Min(wake, s.infHeap.Peek().TargetWallOffsetSec-wallElapsed)
	}
	if s.deferredQueueDeletes.Len() > 0 {
		wake = math.Min(wake, s.deferredQueueDeletes.Peek().TargetWallOffsetSec-wallElapsed)
	}
	if maxRunSeconds != nil && *maxRunSeconds > 0 {
		wake = math.Min(wake, *maxRunSeconds-wallElapsed)
	}
	sleepSec := math.Min(math.Max(0.01, wake), 1.0)
	return time.Duration(sleepSec * float64(time.Second))
}
