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
	"maps"
	"slices"
	"sort"
	"time"

	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func (s *multiKueueReplaySession) hasOnlineDeferredDeletes() bool {
	downNow := s.downSnapshot()
	for key, dels := range s.deferredOfflineDeletes {
		if len(dels) > 0 && !downNow[key] {
			return true
		}
	}
	return false
}

func (s *multiKueueReplaySession) drainDeferredOfflineDeletes(ctx context.Context, wallElapsed float64, onlyKey string, pendingCreateNames map[string]bool) (bool, error) {
	var keys []string
	if onlyKey != "" {
		keys = []string{onlyKey}
	} else {
		keys = schema.SortedKeys(s.deferredOfflineDeletes)
	}
	drainedAny := false
	for _, key := range keys {
		if s.downSnapshot()[key] {
			continue
		}
		pending := s.deferredOfflineDeletes[key]
		if len(pending) == 0 {
			continue
		}
		s.deferredOfflineDeletes[key] = nil
		for idx, dEv := range pending {
			if s.downSnapshot()[key] {
				s.deferredOfflineDeletes[key] = append(s.deferredOfflineDeletes[key], pending[idx:]...)
				break
			}
			if err := s.executeDelete(ctx, key, dEv, wallElapsed, pendingCreateNames); err != nil {
				return drainedAny, err
			}
			if !s.downSnapshot()[key] {
				drainedAny = true
			}
		}
	}
	return drainedAny, nil
}

func (s *multiKueueReplaySession) resubmitEvictedLocalT0(ctx context.Context, key string, present, finished, evicted map[[2]string]bool, wallElapsed float64) error {
	resubMap := s.localResubmitWLByKey[key]
	if len(resubMap) == 0 {
		return nil
	}
	prog := s.progress[key]
	detected := collectSortedEvictedT0Keys(
		slices.Collect(maps.Keys(resubMap)),
		present, finished, evicted, true,
		func(wk [2]string) bool {
			if prog.CancelledInit[wk] || prog.ResubmittedInit[wk] {
				return true
			}
			iwl := resubMap[wk]
			if prog.Finished[wk] && (iwl.ResubmitItem == nil || !prog.VanishedAssumedFinished[wk]) {
				return true
			}
			// Wait for VanishedWorkloadGraceSec (via VanishedAssumedFinished) before treating a
			// temporarily absent finite local t0 workload as evicted/resubmitted on a single poll.
			if !present[wk] && !evicted[wk] && prog.FiniteInit[wk] && !prog.VanishedAssumedFinished[wk] {
				return true
			}
			return false
		},
	)
	client := s.chambers[key].ChamberClient()
	for _, wlKey := range detected {
		iwl := resubMap[wlKey]
		if iwl.ResubmitItem == nil {
			prog.ResubmittedInit[wlKey] = true
			continue
		}
		it := *iwl.ResubmitItem
		if err := client.SSAApply(ctx, it.Manifest, ""); err != nil {
			return err
		}
		prog.ResubmittedInit[wlKey] = true
		appliedName, appliedKind := appliedNameAndKind(it.Manifest, it.Name, it.ObjectKind)
		s.submittedNonCancelled[key][[2]string{it.Namespace, appliedName}] = [3]string{it.Namespace, it.LocalQueueName, appliedName}
		s.totalPlanned++
		s.submittedCount++
		s.totalPodsSubmitted += it.PodCount
		ok := OwnerKey{Namespace: it.Namespace, Kind: appliedKind, Name: appliedName, IncarnationIndex: it.IncarnationIndex}
		if appliedKind == "Deployment" {
			prog.SubmittedDeployments = append(prog.SubmittedDeployments, ok)
		} else {
			prog.Submitted = append(prog.Submitted, ok)
			prog.SubmittedAt[ok] = time.Now()
			if it.Manifest != nil {
				prog.OwnerAPIVersion[ok] = it.Manifest.GetAPIVersion()
			}
		}
		if s.out != nil {
			lq := it.LocalQueueName
			if lq == "" {
				lq = "-"
			}
			scope := "worker-local"
			if key == ManagementClusterKey {
				scope = "management-local"
			}
			fmt.Fprintf(
				s.out,
				"  ~ [t=%.2fs wall / %s] Initial %s t0 PodGroup '%s/%s' evicted -> dynamically re-submitted %s '%s/%s' (queue=%s, pods=%d, pod_exec=%.2fs)\n",
				wallElapsed, key, scope, iwl.Namespace, iwl.WorkloadName, it.ObjectKind, it.Namespace, it.Name, lq, it.PodCount, it.CompressedDurationSec,
			)
		}
	}
	return nil
}

func (s *multiKueueReplaySession) probeVanishedUnseenWorkflows(ctx context.Context, key string, prog *clusterProgress, now time.Time, isWorker bool) {
	graceSec, cooldownSec := vanishProbeThresholds(s.pollIntervalSec)
	type cand struct {
		last  time.Time
		owner OwnerKey
	}
	var cands []cand
	for _, owner := range prog.Submitted {
		if _, bound := prog.WorkloadOf[owner]; bound || prog.Cancelled[owner] {
			continue
		}
		subT, ok := prog.SubmittedAt[owner]
		if !ok {
			subT = now
			prog.SubmittedAt[owner] = now
		}
		if now.Sub(subT).Seconds() < graceSec {
			continue
		}
		lastP := prog.LastProbeAt[owner]
		if !lastP.IsZero() && now.Sub(lastP).Seconds() < cooldownSec {
			continue
		}
		cands = append(cands, cand{last: lastP, owner: owner})
	}
	if len(cands) == 0 {
		return
	}
	sort.Slice(cands, func(i, j int) bool { return cands[i].last.Before(cands[j].last) })
	client := s.chambers[key].ChamberClient()
	limit := min(16, len(cands))
	for _, c := range cands[:limit] {
		prog.LastProbeAt[c.owner] = now
		if probeParentVanished(ctx, client, isWorker, 5*time.Second, prog.OwnerAPIVersion[c.owner], c.owner.Kind, c.owner.Namespace, c.owner.Name, nil) {
			vWL := vanishedSyntheticWLName(c.owner.Kind, c.owner.Name, c.owner.IncarnationIndex)
			prog.WorkloadOf[c.owner] = vWL
			prog.Finished[[2]string{c.owner.Namespace, vWL}] = true
			nameKey := [2]string{c.owner.Namespace, c.owner.Name}
			stillLive := false
			checkLive := func(list []OwnerKey) {
				for _, other := range list {
					if other != c.owner && other.Namespace == nameKey[0] && other.Name == nameKey[1] && !prog.Cancelled[other] {
						if wn, bound := prog.WorkloadOf[other]; !bound || !prog.Finished[[2]string{other.Namespace, wn}] {
							stillLive = true
							return
						}
					}
				}
			}
			checkLive(prog.Submitted)
			if !stillLive {
				checkLive(prog.SubmittedDeployments)
			}
			if !stillLive {
				delete(s.submittedNonCancelled[key], nameKey)
			}
		}
	}
}

const maxConsecutiveMgrPollFailures = 10

func (s *multiKueueReplaySession) observeProgress(ctx context.Context) error {
	now := time.Now()
	wallElapsed := now.Sub(s.t0Start).Seconds()
	offlineNow := s.offlineSnapshot()
	type target struct {
		key      string
		prog     *clusterProgress
		isWorker bool
	}
	var targets []target
	for _, key := range schema.SortedKeys(s.progress) {
		prog := s.progress[key]
		isWorker := key != ManagementClusterKey
		if offlineNow[key] {
			continue
		}
		if isWorker && len(prog.Submitted) == 0 && len(prog.FiniteInit) == 0 && len(s.localResubmitWLByKey[key]) == 0 && len(s.deferredOfflineDeletes[key]) == 0 {
			continue
		}
		targets = append(targets, target{key: key, prog: prog, isWorker: isWorker})
	}

	type pollRes struct {
		obs *detailedWorkloadPoll
		err error
	}
	results := make([]pollRes, len(targets))
	if runErr := runParallel(ctx, len(targets), max(1, len(targets)), func(c context.Context, i int) {
		t := targets[i]
		obs, err := pollWorkloadsDetailed(c, s.chambers[t.key], t.prog.Namespaces, t.isWorker, 5*time.Second)
		results[i] = pollRes{obs: obs, err: err}
	}); runErr != nil {
		return runErr
	}

	polledRaw := make(map[string][]*kueuev1beta2.Workload)
	for i, t := range targets {
		r := results[i]
		if r.err != nil {
			if ctx != nil && ctx.Err() != nil {
				return ctx.Err()
			}
			if !t.isWorker {
				s.mgrPollFailures++
				if s.mgrPollFailures < maxConsecutiveMgrPollFailures {
					if s.mgrPollFailures == 1 && s.errOut != nil {
						fmt.Fprintf(s.errOut, "  ! WARNING: management Workload poll error (will retry): %v\n", r.err)
					}
					continue
				}
				return fmt.Errorf("management Workload poll failed %d consecutive times: %w", s.mgrPollFailures, r.err)
			}
			firstUnreach := s.health.MarkUnreachable(t.key)
			if firstUnreach && s.out != nil {
				fmt.Fprintf(s.out, "  ! Worker '%s' is unreachable for progress polling: %v\n", t.key, r.err)
			}
			continue
		}
		if r.obs == nil {
			if ctx != nil && ctx.Err() != nil {
				return ctx.Err()
			}
			continue
		}
		if !t.isWorker {
			s.mgrPollFailures = 0
		} else {
			s.health.ClearUnreachable(t.key)
		}
		polledRaw[t.key] = r.obs.RawWorkloads
		t.prog.Observe(r.obs.Finished, r.obs.WorkloadByOwner, r.obs.Present, now)
		s.probeVanishedUnseenWorkflows(ctx, t.key, t.prog, now, t.isWorker)
		if len(s.localResubmitWLByKey[t.key]) > 0 {
			if err := s.resubmitEvictedLocalT0(ctx, t.key, r.obs.Present, r.obs.Finished, r.obs.Evicted, wallElapsed); err != nil {
				return err
			}
		}
		if _, err := s.drainDeferredOfflineDeletes(ctx, wallElapsed, t.key, nil); err != nil {
			return err
		}
	}
	s.lastPolledWorkloads = polledRaw
	s.lastPollAt = now

	// Strip t0-completion-hold from any post-t0 replacement/next-wave Pod spawned by finite t0 templates.
	downNow := s.downSnapshot()
	mgrProg := s.progress[ManagementClusterKey]
	var activeTplWorkers []string
	for _, w := range schema.SortedKeys(s.t0HeldTemplateWorkers) {
		if downNow[w] {
			continue
		}
		wProg, ok := s.progress[w]
		if !ok {
			continue
		}
		localActive := false
		for k := range wProg.FiniteInit {
			if !wProg.CancelledInit[k] && !wProg.ResubmittedInit[k] && !wProg.Finished[k] {
				localActive = true
				break
			}
		}
		pairedActive := false
		if pairedKeys := s.t0HeldTemplateWLsByWorker[w]; len(pairedKeys) > 0 {
			for k := range pairedKeys {
				if !mgrProg.Finished[k] && !mgrProg.CancelledInit[k] && !mgrProg.ResubmittedInit[k] {
					pairedActive = true
					break
				}
			}
		} else if !localActive {
			for k := range mgrProg.FiniteInit {
				if !mgrProg.CancelledInit[k] && !mgrProg.ResubmittedInit[k] && !mgrProg.Finished[k] {
					pairedActive = true
					break
				}
			}
		}
		if localActive || pairedActive {
			activeTplWorkers = append(activeTplWorkers, w)
		}
	}
	if len(activeTplWorkers) > 0 {
		if err := runParallel(ctx, len(activeTplWorkers), len(activeTplWorkers), func(c context.Context, i int) {
			w := activeTplWorkers[i]
			stripPostT0TemplateHoldsOnWorker(c, s.chambers[w], s.progress[w].Namespaces, 5*time.Second)
		}); err != nil {
			return err
		}
	}
	return nil
}

func (s *multiKueueReplaySession) allWorkloadsFinished() bool {
	if s.hasOnlineDeferredDeletes() {
		return false
	}
	downSet := s.downSnapshot()
	for key, prog := range s.progress {
		if !downSet[key] && !prog.AllDone() {
			return false
		}
	}
	return true
}
