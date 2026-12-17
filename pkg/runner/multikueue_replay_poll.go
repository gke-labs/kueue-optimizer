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
	"math"
	"sort"
	"time"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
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
		keys = sortedMapKeys(s.deferredOfflineDeletes)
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
	var detected [][2]string
	for wlKey := range resubMap {
		if prog.Finished[wlKey] || prog.CancelledInit[wlKey] || prog.ResubmittedInit[wlKey] {
			continue
		}
		if evicted[wlKey] || (!present[wlKey] && !finished[wlKey]) {
			detected = append(detected, wlKey)
		}
	}
	sort.Slice(detected, func(i, j int) bool {
		if detected[i][0] != detected[j][0] {
			return detected[i][0] < detected[j][0]
		}
		return detected[i][1] < detected[j][1]
	})
	client := s.chambers[key].ChamberClient()
	for _, wlKey := range detected {
		iwl := resubMap[wlKey]
		if iwl.ResubmitItem == nil {
			prog.ResubmittedInit[wlKey] = true
			continue
		}
		it := *iwl.ResubmitItem
		if err := client.SSAApplyDoc(ctx, it.Manifest, ""); err != nil {
			return err
		}
		prog.ResubmittedInit[wlKey] = true
		appliedName := metaName(it.Manifest)
		if appliedName == "" {
			appliedName = it.Name
		}
		appliedKind := asString(it.Manifest["kind"])
		if appliedKind == "" {
			appliedKind = it.ObjectKind
		}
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
			prog.OwnerAPIVersion[ok] = asString(it.Manifest["apiVersion"])
		}
		if s.out != nil {
			lq := it.LocalQueueName
			if lq == "" {
				lq = "-"
			}
			fmt.Fprintf(
				s.out,
				"  ~ [t=%.2fs wall / %s] Initial worker-local t0 PodGroup '%s/%s' evicted -> dynamically re-submitted %s '%s/%s' (queue=%s, pods=%d, pod_exec=%.2fs)\n",
				wallElapsed, key, iwl.Namespace, iwl.WorkloadName, it.ObjectKind, it.Namespace, it.Name, lq, it.PodCount, it.CompressedDurationSec,
			)
		}
	}
	return nil
}

func (s *multiKueueReplaySession) probeVanishedUnseenWorkflows(ctx context.Context, key string, prog *clusterProgress, now time.Time, isWorker bool) {
	graceSec := math.Max(2.0, s.pollIntervalSec*2.0)
	cooldownSec := math.Max(5.0, s.pollIntervalSec*4.0)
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
	reqOpts := k8sclient.FastFailRequestOptions(5 * time.Second)
	reqOpts.AllowReconnect = !isWorker
	limit := min(16, len(cands))
	for _, c := range cands[:limit] {
		prog.LastProbeAt[c.owner] = now
		pPath, err := deleteRESTPath(prog.OwnerAPIVersion[c.owner], c.owner.Kind, c.owner.Namespace, c.owner.Name)
		if err != nil {
			continue
		}
		st, _, err := client.APIRequest(ctx, "GET", pPath, nil, "", reqOpts)
		if err != nil && st == 0 {
			continue
		}
		if st == 404 {
			vWL := fmt.Sprintf("__vanished__/%s/%s#%d", c.owner.Kind, c.owner.Name, c.owner.IncarnationIndex)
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
	for _, key := range sortedMapKeys(s.progress) {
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
	runParallel(len(targets), max(1, len(targets)), func(i int) {
		t := targets[i]
		obs, err := pollWorkloadsDetailed(ctx, s.chambers[t.key], t.prog.Namespaces, t.isWorker, 5*time.Second)
		results[i] = pollRes{obs: obs, err: err}
	})

	polledRaw := make(map[string][]map[string]any)
	for i, t := range targets {
		r := results[i]
		if r.err != nil {
			if !t.isWorker {
				return r.err
			}
			s.stateMu.Lock()
			firstUnreach := !s.unreachableWorkers[t.key]
			s.unreachableWorkers[t.key] = true
			s.stateMu.Unlock()
			if firstUnreach && s.out != nil {
				fmt.Fprintf(s.out, "  ! Worker '%s' is unreachable for progress polling: %v\n", t.key, r.err)
			}
			continue
		}
		s.stateMu.Lock()
		delete(s.unreachableWorkers, t.key)
		s.stateMu.Unlock()
		polledRaw[t.key] = r.obs.RawWorkloads
		t.prog.Observe(r.obs.Finished, r.obs.WorkloadByOwner, r.obs.Present, now)
		s.probeVanishedUnseenWorkflows(ctx, t.key, t.prog, now, t.isWorker)
		if t.isWorker {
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
	for _, w := range sortedMapKeys(s.t0HeldTemplateWorkers) {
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
		runParallel(len(activeTplWorkers), len(activeTplWorkers), func(i int) {
			w := activeTplWorkers[i]
			stripPostT0TemplateHoldsOnWorker(ctx, s.chambers[w], s.progress[w].Namespaces, 5*time.Second)
		})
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
