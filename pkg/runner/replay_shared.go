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
	"math"
	"os"
	"os/signal"
	"sort"
	"time"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// replaySignalGuard installs OS signal handlers and provides non-blocking checks and interruptible sleeps.
type replaySignalGuard struct {
	ctx    context.Context
	sigCh  chan os.Signal
	onStop func(sigNum int, fromSignal bool)
}

func newReplaySignalGuard(ctx context.Context, onStop func(sigNum int, fromSignal bool), signals ...os.Signal) *replaySignalGuard {
	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, signals...)
	return &replaySignalGuard{ctx: ctx, sigCh: sigCh, onStop: onStop}
}

func (g *replaySignalGuard) Stop() {
	signal.Stop(g.sigCh)
}

func (g *replaySignalGuard) recordSignal(sig os.Signal) {
	g.onStop(signalToInt(sig), true)
}

func (g *replaySignalGuard) Poll() bool {
	select {
	case sig := <-g.sigCh:
		g.recordSignal(sig)
		return true
	default:
	}
	if g.ctx != nil && g.ctx.Err() != nil {
		// Check once more in case a real OS signal raced with ctx cancellation.
		select {
		case sig := <-g.sigCh:
			g.recordSignal(sig)
		default:
			g.onStop(0, false)
		}
		return true
	}
	return false
}

func (g *replaySignalGuard) Sleep(d time.Duration) {
	timer := time.NewTimer(d)
	var doneCh <-chan struct{}
	if g.ctx != nil {
		doneCh = g.ctx.Done()
	}
	select {
	case <-timer.C:
	case sig := <-g.sigCh:
		timer.Stop()
		g.recordSignal(sig)
	case <-doneCh:
		timer.Stop()
		select {
		case sig := <-g.sigCh:
			g.recordSignal(sig)
		default:
			g.onStop(0, false)
		}
	}
}

// advanceScheduleDeadline advances next past now in multiples of step without looping.
func advanceScheduleDeadline(next, now time.Time, step time.Duration) time.Time {
	if step < 10*time.Millisecond {
		step = 10 * time.Millisecond
	}
	if !next.After(now) {
		n := now.Sub(next)/step + 1
		next = next.Add(n * step)
	}
	return next
}

type clusterQueueTrackers struct {
	LQToCQ       map[[2]string]string
	CQToCohort   map[string]string
	CohortParent map[string]string
	CQToFlavors  map[string]map[string]bool
}

func buildQueueTrackers(bundle *ScenarioBundle) *clusterQueueTrackers {
	qt := &clusterQueueTrackers{
		LQToCQ:       make(map[[2]string]string),
		CQToCohort:   make(map[string]string),
		CohortParent: make(map[string]string),
		CQToFlavors:  make(map[string]map[string]bool),
	}
	if bundle == nil {
		return qt
	}
	for _, doc := range bundle.PrereqAndQueueDocs {
		name := schema.MetaName(doc)
		if name == "" {
			continue
		}
		switch asString(doc["kind"]) {
		case "LocalQueue":
			ns := schema.MetaNamespace(doc)
			if ns == "" {
				ns = "default"
			}
			if cqRef := asString(asMap(doc["spec"])["clusterQueue"]); cqRef != "" {
				qt.LQToCQ[[2]string{ns, name}] = cqRef
			}
		case "ClusterQueue":
			qt.CQToCohort[name], qt.CQToFlavors[name] = ExtractCQFlavorsAndCohort(doc)
		case "Cohort":
			if parent := ExtractCohortParent(doc); parent != "" {
				qt.CohortParent[name] = parent
			}
		}
	}
	return qt
}

func buildNodeCapacitySnapshot(liveAlloc map[string]map[string]float64, epoch float64) map[string]any {
	totals := make(map[string]float64)
	for _, allocMap := range liveAlloc {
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
	return map[string]any{"epoch": epoch, "capacity": capAny}
}

// applyNodeInfraCapacityUpdate updates liveAlloc after an executed Node infra event and returns
// true when aggregate cluster capacity changed and a timeline snapshot should be recorded.
func applyNodeInfraCapacityUpdate(
	liveAlloc, initialAlloc map[string]map[string]float64,
	ie ScheduledInfraEvent,
	reason string,
	requireExistingOnUpdate bool,
) bool {
	if ie.ObjectKind != "Node" || ie.Name == "" {
		return false
	}
	if reason == "not_found" {
		delete(liveAlloc, ie.Name)
		return false
	}
	switch ie.EventType {
	case "Deleted":
		if _, existed := liveAlloc[ie.Name]; existed {
			delete(liveAlloc, ie.Name)
			return true
		}
	case "New":
		if ie.Manifest != nil {
			if newAlloc := ExtractNodeAlloc(ie.Manifest); len(newAlloc) > 0 && !maps.Equal(newAlloc, liveAlloc[ie.Name]) {
				liveAlloc[ie.Name] = newAlloc
				return true
			}
		}
	case "Update":
		_, exists := liveAlloc[ie.Name]
		if ie.HasExplicitCapacity && ie.Manifest != nil {
			if !requireExistingOnUpdate || exists {
				if newAlloc := ExtractNodeAlloc(ie.Manifest); len(newAlloc) > 0 && !maps.Equal(newAlloc, liveAlloc[ie.Name]) {
					liveAlloc[ie.Name] = newAlloc
					return true
				}
			}
		} else if !requireExistingOnUpdate && !exists && initialAlloc != nil {
			if orig, ok := initialAlloc[ie.Name]; ok {
				liveAlloc[ie.Name] = maps.Clone(orig)
				return true
			}
		}
	}
	return false
}

func vanishProbeThresholds(pollIntervalSec float64) (graceSec, cooldownSec float64) {
	return math.Max(2.0, pollIntervalSec*2.0), math.Max(5.0, pollIntervalSec*4.0)
}

func vanishedSyntheticWLName(kind, name string, inc int) string {
	return fmt.Sprintf("__vanished__/%s/%s#%d", kind, name, inc)
}

func probeParentVanished(
	ctx context.Context,
	client *k8sclient.ChamberClient,
	reqOpts k8sclient.RequestOptions,
	apiVersion, kind, namespace, appliedName string,
	memberPodNames []string,
) bool {
	if kind == "PodGroup" && len(memberPodNames) > 0 {
		for _, mpName := range memberPodNames {
			mpPath, err := deleteRESTPath("v1", "Pod", namespace, mpName)
			if err != nil {
				return false
			}
			stMP, _, _ := client.APIRequest(ctx, "GET", mpPath, nil, "", reqOpts)
			if stMP != 404 {
				return false
			}
		}
		return true
	}
	parentPath, err := deleteRESTPath(apiVersion, kind, namespace, appliedName)
	if err != nil {
		return false
	}
	stParent, _, err := client.APIRequest(ctx, "GET", parentPath, nil, "", reqOpts)
	if err != nil && stParent == 0 {
		return false
	}
	return stParent == 404
}

func collectSortedEvictedT0Keys(
	candidates [][2]string,
	present, finished, evicted map[[2]string]bool,
	queryOK bool,
	skip func([2]string) bool,
) [][2]string {
	var detected [][2]string
	for _, wk := range candidates {
		if skip != nil && skip(wk) {
			continue
		}
		if evicted[wk] || (queryOK && !present[wk] && !finished[wk]) {
			detected = append(detected, wk)
		}
	}
	sort.Slice(detected, func(i, j int) bool {
		if detected[i][0] != detected[j][0] {
			return detected[i][0] < detected[j][0]
		}
		return detected[i][1] < detected[j][1]
	})
	return detected
}

func appliedNameAndKind(manifest map[string]any, fallbackName, fallbackKind string) (string, string) {
	name := schema.MetaName(manifest)
	if name == "" {
		name = fallbackName
	}
	kind := asString(manifest["kind"])
	if kind == "" {
		kind = fallbackKind
	}
	return name, kind
}

func deleteT0WorkloadPods(ctx context.Context, client *k8sclient.ChamberClient, ns string, pods []InitialPodSpec) error {
	for _, pSpec := range pods {
		pmName := schema.MetaName(pSpec.Manifest)
		if pmName == "" {
			pmName = pSpec.Name
		}
		if _, _, err := CheckedAPIRequest(
			ctx, client, "DELETE",
			fmt.Sprintf("/api/v1/namespaces/%s/pods/%s?gracePeriodSeconds=0", ns, pmName),
			nil, "", true, fmt.Sprintf("Delete t0 Pod '%s/%s'", ns, pmName),
		); err != nil {
			return err
		}
	}
	return nil
}

func hasFutureSameNameCreate(items []ScheduledWorkflow, ns, appliedName string) bool {
	for _, item := range items {
		n, _ := appliedNameAndKind(item.Manifest, item.Name, item.ObjectKind)
		if item.Namespace == ns && n == appliedName {
			return true
		}
	}
	return false
}

func canSpaceFIFOTiers(numTiers, batchLen int, maxRunSeconds *float64, elapsedWallSec float64) bool {
	if numTiers > 12 || batchLen > 24 {
		return false
	}
	if maxRunSeconds != nil && *maxRunSeconds > 0 {
		rem := math.Max(0.0, *maxRunSeconds-math.Max(0.0, elapsedWallSec))
		return rem >= float64(numTiers)*2.5
	}
	return true
}

func applyWorkflowsInChunks(
	ctx context.Context,
	client *k8sclient.ChamberClient,
	items []ScheduledWorkflow,
	maxWorkers, chunkSize int,
	stopCheck func() bool,
) ([]ScheduledWorkflow, error) {
	if len(items) == 0 {
		return nil, nil
	}
	if chunkSize <= 0 {
		chunkSize = len(items)
	}
	var applied []ScheduledWorkflow
	for idx := 0; idx < len(items); idx += chunkSize {
		if stopCheck != nil && stopCheck() {
			break
		}
		chunk := items[idx:min(len(items), idx+chunkSize)]
		docs := make([]map[string]any, len(chunk))
		for i, x := range chunk {
			docs[i] = x.Manifest
		}
		if err := client.ApplyManifestsParallel(ctx, docs, maxWorkers, ""); err != nil {
			return applied, err
		}
		applied = append(applied, chunk...)
	}
	return applied, nil
}
