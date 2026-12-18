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
	"reflect"
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	nodev1 "k8s.io/api/node/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/ptr"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

const (
	defaultRunnerClientTimeout = 30 * time.Second
	defaultFastFailProbeTime   = 5 * time.Second
)

func withDefaultClientTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	if _, hasDeadline := ctx.Deadline(); hasDeadline {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, defaultRunnerClientTimeout)
}

func isNilRuntimeObject(obj runtime.Object) bool {
	if obj == nil {
		return true
	}
	rv := reflect.ValueOf(obj)
	return rv.Kind() == reflect.Pointer && rv.IsNil()
}

func runtimeObjectKind(doc runtime.Object) string {
	if isNilRuntimeObject(doc) {
		return ""
	}
	if u, ok := doc.(*unstructured.Unstructured); ok {
		return u.GetKind()
	}
	if k := doc.GetObjectKind().GroupVersionKind().Kind; k != "" {
		return k
	}
	switch doc.(type) {
	case *corev1.Namespace:
		return "Namespace"
	case *corev1.Node:
		return "Node"
	case *corev1.Pod:
		return "Pod"
	case *corev1.Secret:
		return "Secret"
	case *nodev1.RuntimeClass:
		return "RuntimeClass"
	case *schedulingv1.PriorityClass:
		return "PriorityClass"
	case *kueuev1beta2.Topology:
		return "Topology"
	case *kueuev1beta2.ResourceFlavor:
		return "ResourceFlavor"
	case *kueuev1beta2.Cohort:
		return "Cohort"
	case *kueuev1beta2.WorkloadPriorityClass:
		return "WorkloadPriorityClass"
	case *kueuev1beta2.MultiKueueCluster:
		return "MultiKueueCluster"
	case *kueuev1beta2.MultiKueueConfig:
		return "MultiKueueConfig"
	case *kueuev1beta2.AdmissionCheck:
		return "AdmissionCheck"
	case *kueuev1beta2.ClusterQueue:
		return "ClusterQueue"
	case *kueuev1beta2.LocalQueue:
		return "LocalQueue"
	case *kueuev1beta2.Workload:
		return "Workload"
	}
	return ""
}

func hasOwnerRef(refs []metav1.OwnerReference, kind, name string) bool {
	if name == "" {
		return false
	}
	for i := range refs {
		if kind != "" && refs[i].Kind != kind {
			continue
		}
		if refs[i].Name == name {
			return true
		}
	}
	return false
}

func extractNodeAllocFromUnstructured(u *unstructured.Unstructured) map[string]float64 {
	node, err := schema.FromUnstructured[corev1.Node](u)
	if err != nil || node == nil {
		return nil
	}
	return ExtractNodeAlloc(node)
}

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
		if isNilRuntimeObject(doc) {
			continue
		}
		switch d := doc.(type) {
		case *kueuev1beta2.LocalQueue:
			if d.Name == "" {
				continue
			}
			ns := d.Namespace
			if ns == "" {
				ns = schema.DefaultNamespace
			}
			if cqRef := string(d.Spec.ClusterQueue); cqRef != "" {
				qt.LQToCQ[[2]string{ns, d.Name}] = cqRef
			}
		case *kueuev1beta2.ClusterQueue:
			if d.Name == "" {
				continue
			}
			qt.CQToCohort[d.Name], qt.CQToFlavors[d.Name] = ExtractCQFlavorsAndCohort(d)
		case *kueuev1beta2.Cohort:
			if d.Name == "" {
				continue
			}
			if parent := ExtractCohortParent(d); parent != "" {
				qt.CohortParent[d.Name] = parent
			}
		case *unstructured.Unstructured:
			name := d.GetName()
			if name == "" {
				continue
			}
			switch d.GetKind() {
			case "LocalQueue":
				ns := d.GetNamespace()
				if ns == "" {
					ns = schema.DefaultNamespace
				}
				if cqRef, _, _ := unstructured.NestedString(d.Object, "spec", "clusterQueue"); cqRef != "" {
					qt.LQToCQ[[2]string{ns, name}] = cqRef
				}
			case "ClusterQueue":
				if cq, err := schema.FromUnstructured[kueuev1beta2.ClusterQueue](d); err == nil && cq != nil {
					qt.CQToCohort[name], qt.CQToFlavors[name] = ExtractCQFlavorsAndCohort(cq)
				}
			case "Cohort":
				if cohort, err := schema.FromUnstructured[kueuev1beta2.Cohort](d); err == nil && cohort != nil {
					if parent := ExtractCohortParent(cohort); parent != "" {
						qt.CohortParent[name] = parent
					}
				}
			}
		}
	}
	return qt
}

func buildNodeCapacitySnapshot(liveAlloc map[string]map[string]float64, epoch float64) k8sclient.NodeCapacityPoint {
	totals := make(map[string]float64)
	for _, allocMap := range liveAlloc {
		for rk, rv := range allocMap {
			if rv > 0 {
				totals[rk] += rv
			}
		}
	}
	return k8sclient.NodeCapacityPoint{
		Epoch:    epoch,
		Capacity: totals,
	}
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
			if newAlloc := extractNodeAllocFromUnstructured(ie.Manifest); len(newAlloc) > 0 && !maps.Equal(newAlloc, liveAlloc[ie.Name]) {
				liveAlloc[ie.Name] = newAlloc
				return true
			}
		}
	case "Update":
		_, exists := liveAlloc[ie.Name]
		if ie.HasExplicitCapacity && ie.Manifest != nil {
			if !requireExistingOnUpdate || exists {
				if newAlloc := extractNodeAllocFromUnstructured(ie.Manifest); len(newAlloc) > 0 && !maps.Equal(newAlloc, liveAlloc[ie.Name]) {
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
	fastFail bool,
	timeout time.Duration,
	apiVersion, kind, namespace, appliedName string,
	memberPodNames []string,
) bool {
	if client == nil {
		return false
	}
	makeCtx := func() (context.Context, context.CancelFunc) {
		if fastFail {
			to := timeout
			if to <= 0 {
				to = defaultFastFailProbeTime
			}
			return k8sclient.WithFastFailTimeout(ctx, to)
		}
		if timeout > 0 {
			base := ctx
			if base == nil {
				base = context.Background()
			}
			return context.WithTimeout(base, timeout)
		}
		return withDefaultClientTimeout(ctx)
	}
	if kind == "PodGroup" && len(memberPodNames) > 0 {
		if client.Clientset() == nil {
			return false
		}
		for _, mpName := range memberPodNames {
			cleanName := strings.TrimSpace(mpName)
			if cleanName == "" {
				return false
			}
			reqCtx, cancel := makeCtx()
			_, err := client.Clientset().CoreV1().Pods(namespace).Get(reqCtx, cleanName, metav1.GetOptions{})
			cancel()
			if !k8sclient.IsStatusNotFound(err) {
				return false
			}
		}
		return true
	}
	if strings.TrimSpace(appliedName) == "" {
		return false
	}
	reqCtx, cancel := makeCtx()
	_, err := client.GetUnstructured(reqCtx, apiVersion, kind, namespace, appliedName)
	cancel()
	return k8sclient.IsStatusNotFound(err)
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

func appliedNameAndKind(manifest *unstructured.Unstructured, fallbackName, fallbackKind string) (string, string) {
	var name, kind string
	if manifest != nil {
		name = manifest.GetName()
		kind = manifest.GetKind()
	}
	if name == "" {
		name = fallbackName
	}
	if kind == "" {
		kind = fallbackKind
	}
	return name, kind
}

func deleteT0WorkloadPods(ctx context.Context, client *k8sclient.ChamberClient, ns string, pods []InitialPodSpec) error {
	if len(pods) == 0 {
		return nil
	}
	if client == nil || client.Clientset() == nil {
		return fmt.Errorf("Delete t0 Pod in '%s': chamber client is nil", ns)
	}
	delOpts := metav1.DeleteOptions{GracePeriodSeconds: ptr.To[int64](0)}
	for _, pSpec := range pods {
		pmName := ""
		if pSpec.Manifest != nil {
			pmName = pSpec.Manifest.Name
		}
		if pmName == "" {
			pmName = pSpec.Name
		}
		reqCtx, cancel := withDefaultClientTimeout(ctx)
		err := client.Clientset().CoreV1().Pods(ns).Delete(reqCtx, pmName, delOpts)
		cancel()
		if err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("Delete t0 Pod '%s/%s': %w", ns, pmName, err)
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
		docs := make([]*unstructured.Unstructured, len(chunk))
		for i, x := range chunk {
			docs[i] = x.Manifest
		}
		if err := k8sclient.ApplySliceParallel(ctx, client, docs, maxWorkers, ""); err != nil {
			return applied, err
		}
		applied = append(applied, chunk...)
	}
	return applied, nil
}
