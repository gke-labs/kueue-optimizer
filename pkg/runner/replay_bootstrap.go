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
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

const (
	// T0CompletionHoldAnnotation pauses KWOK Stage/pod-complete on finite t0 Pods until replay start.
	T0CompletionHoldAnnotation = "kueue-optimizer.gke.io/t0-completion-hold"
	// FiniteT0HoldAnnotation is an additional completion hold set when --hold-finite-t0-pods is active.
	FiniteT0HoldAnnotation = "kueue-optimizer.gke.io/hold-pod-completion"
)

// T0HoldState tracks finite t0 Pods currently held against premature KWOK pod completion.
type T0HoldState struct {
	mu                    sync.Mutex
	HeldPods              [][2]string
	HoldPodCompletionHeld bool
}

// Reset clears held pod tracking before a fresh chamber bootstrap.
func (h *T0HoldState) Reset() {
	if h == nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.HeldPods = nil
	h.HoldPodCompletionHeld = false
}

// Set replaces held pod keys and hold-pod-completion flag.
func (h *T0HoldState) Set(pods [][2]string, holdPodCompletion bool) {
	if h == nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.HeldPods = append([][2]string(nil), pods...)
	h.HoldPodCompletionHeld = holdPodCompletion
}

// CQApplicableAdmissionChecks returns ordered AdmissionCheck names applicable to a Workload given its CQ and flavors.
func CQApplicableAdmissionChecks(cq *kueuev1beta2.ClusterQueue, assignedFlavors map[string]bool) []string {
	if cq == nil || cq.Spec.AdmissionChecksStrategy == nil {
		return nil
	}
	var names []string
	seen := make(map[string]bool)
	for _, entry := range cq.Spec.AdmissionChecksStrategy.AdmissionChecks {
		acName := strings.TrimSpace(string(entry.Name))
		if acName == "" || seen[acName] {
			continue
		}
		var onFlavors []string
		for _, rawF := range entry.OnFlavors {
			if fs := strings.TrimSpace(string(rawF)); fs != "" {
				onFlavors = append(onFlavors, fs)
			}
		}
		if len(onFlavors) > 0 && assignedFlavors != nil {
			matched := false
			for _, f := range onFlavors {
				if assignedFlavors[f] {
					matched = true
					break
				}
			}
			if !matched {
				continue
			}
		}
		seen[acName] = true
		names = append(names, acName)
	}
	return names
}

// StampInitialWorkloadsForBootstrap stamps back-dated admission seniority, PodsReady=True, and Ready AdmissionChecks.
func StampInitialWorkloadsForBootstrap(initialWorkloads []InitialWorkloadPodGroup, nowTime time.Time) []k8sclient.PreAdmittedWorkload {
	if nowTime.IsZero() {
		nowTime = time.Now().UTC()
	}
	rawAges := make([]float64, len(initialWorkloads))
	for i, w := range initialWorkloads {
		rawAges[i] = w.OriginalAgeSec
	}
	ageOffsets := ComputeT0AdmissionAgeOffsets(rawAges)
	stamped := make([]k8sclient.PreAdmittedWorkload, 0, len(initialWorkloads))
	for i, w := range initialWorkloads {
		wlTime := metav1.NewTime(nowTime.Add(-time.Duration(ageOffsets[i] * float64(time.Second))).UTC().Truncate(time.Second))
		stCopy := *w.WorkloadStatus.DeepCopy()
		hasPodsReady := false
		for ci := range stCopy.Conditions {
			c := &stCopy.Conditions[ci]
			c.LastTransitionTime = wlTime
			if c.Type == kueuev1beta2.WorkloadPodsReady {
				hasPodsReady = true
				c.Status = metav1.ConditionTrue
				if c.Reason == "" {
					c.Reason = "Started"
				}
			}
		}
		if !hasPodsReady {
			stCopy.Conditions = append(stCopy.Conditions, metav1.Condition{
				Type:               kueuev1beta2.WorkloadPodsReady,
				Status:             metav1.ConditionTrue,
				Reason:             "Started",
				Message:            "All pods reached readiness and the workload is running",
				LastTransitionTime: wlTime,
				ObservedGeneration: 1,
			})
		}

		assignedFlavors := make(map[string]bool)
		if stCopy.Admission != nil {
			for _, psa := range stCopy.Admission.PodSetAssignments {
				for _, rawFN := range psa.Flavors {
					if fn := string(rawFN); fn != "" {
						assignedFlavors[fn] = true
					}
				}
			}
		}
		applicableChecks := CQApplicableAdmissionChecks(w.CQDoc, assignedFlavors)
		if len(applicableChecks) > 0 {
			existingAC := make(map[string]kueuev1beta2.AdmissionCheckState, len(stCopy.AdmissionChecks))
			for _, entry := range stCopy.AdmissionChecks {
				if name := string(entry.Name); name != "" {
					existingAC[name] = entry
				}
			}
			acStates := make([]kueuev1beta2.AdmissionCheckState, 0, len(applicableChecks))
			for _, acName := range applicableChecks {
				if prev, ok := existingAC[acName]; ok && prev.State == kueuev1beta2.CheckStateReady {
					ec := *prev.DeepCopy()
					ec.LastTransitionTime = wlTime
					acStates = append(acStates, ec)
				} else {
					acStates = append(acStates, kueuev1beta2.AdmissionCheckState{
						Name:               kueuev1beta2.AdmissionCheckReference(acName),
						State:              kueuev1beta2.CheckStateReady,
						LastTransitionTime: wlTime,
						Message:            "Pre-admitted at t0",
					})
				}
			}
			stCopy.AdmissionChecks = acStates
		}
		stamped = append(stamped, k8sclient.PreAdmittedWorkload{
			Workload: w.WorkloadManifest,
			Status:   stCopy,
		})
	}
	return stamped
}

// HoldFiniteT0PodCompletion returns copied Pod manifests with T0CompletionHoldAnnotation set on finite pods and their keys.
func HoldFiniteT0PodCompletion(pods []InitialPodSpec) ([]*corev1.Pod, [][2]string) {
	manifests := make([]*corev1.Pod, 0, len(pods))
	var held [][2]string
	for _, p := range pods {
		if p.IsInfinite {
			manifests = append(manifests, p.Manifest)
			continue
		}
		var doc *corev1.Pod
		if p.Manifest != nil {
			doc = p.Manifest.DeepCopy()
		} else {
			doc = &corev1.Pod{}
		}
		name := doc.Name
		if name == "" {
			name = p.Name
		}
		if name != "" {
			if doc.Annotations == nil {
				doc.Annotations = make(map[string]string)
			}
			doc.Annotations[T0CompletionHoldAnnotation] = "true"
			held = append(held, [2]string{p.Namespace, name})
		}
		manifests = append(manifests, doc)
	}
	return manifests, held
}

type metadataAnnotationsPatchBody struct {
	Annotations map[string]*string `json:"annotations"`
}

type metadataAnnotationsPatch struct {
	Metadata metadataAnnotationsPatchBody `json:"metadata"`
}

type podHoldTarget struct {
	client  *k8sclient.ChamberClient
	cluster string
	ns      string
	podName string
}

func releasePodCompletionHolds(
	ctx context.Context,
	targets []podHoldTarget,
	clearFiniteHold bool,
	maxWorkers int,
) (map[[3]string]bool, int, error) {
	if len(targets) == 0 {
		return nil, 0, nil
	}
	clearAnns := map[string]*string{T0CompletionHoldAnnotation: nil}
	if clearFiniteHold {
		clearAnns[FiniteT0HoldAnnotation] = nil
	}
	payload, err := json.Marshal(metadataAnnotationsPatch{
		Metadata: metadataAnnotationsPatchBody{Annotations: clearAnns},
	})
	if err != nil {
		return nil, 0, fmt.Errorf("marshal pod completion hold release patch: %w", err)
	}

	var mu sync.Mutex
	released := make(map[[3]string]bool, len(targets))
	existingCount := 0
	var firstErr error

	if err := runParallel(ctx, len(targets), min(maxWorkers, len(targets)), func(c context.Context, i int) {
		t := targets[i]
		var patchErr error
		if t.client == nil || t.client.Clientset() == nil {
			patchErr = fmt.Errorf("Release t0 completion hold on Pod '%s/%s': chamber client is nil", t.ns, t.podName)
		} else {
			_, patchErr = t.client.Clientset().CoreV1().Pods(t.ns).Patch(c, t.podName, types.MergePatchType, payload, metav1.PatchOptions{})
		}
		notFound := k8sclient.IsStatusNotFound(patchErr)
		mu.Lock()
		defer mu.Unlock()
		if patchErr != nil && !notFound {
			if firstErr == nil {
				firstErr = fmt.Errorf("Release t0 completion hold on Pod '%s/%s': %w", t.ns, t.podName, patchErr)
			}
			return
		}
		released[[3]string{t.cluster, t.ns, t.podName}] = true
		if !notFound {
			existingCount++
		}
	}); err != nil && firstErr == nil {
		firstErr = err
	}
	return released, existingCount, firstErr
}

// ReleaseT0CompletionHold clears the completion hold on every tracked finite t0 Pod and returns how many existed.
func ReleaseT0CompletionHold(ctx context.Context, client *k8sclient.ChamberClient, hold *T0HoldState) (int, error) {
	if hold == nil {
		return 0, nil
	}
	hold.mu.Lock()
	held := append([][2]string(nil), hold.HeldPods...)
	clearHoldPodCompletion := hold.HoldPodCompletionHeld
	hold.mu.Unlock()
	if len(held) == 0 {
		return 0, nil
	}

	targets := make([]podHoldTarget, len(held))
	for i, k := range held {
		targets[i] = podHoldTarget{client: client, ns: k[0], podName: k[1]}
	}
	released, releasedCount, firstErr := releasePodCompletionHolds(ctx, targets, clearHoldPodCompletion, 32)

	hold.mu.Lock()
	var stillHeld [][2]string
	for _, k := range held {
		if !released[[3]string{"", k[0], k[1]}] {
			stillHeld = append(stillHeld, k)
		}
	}
	hold.HeldPods = stillHeld
	if len(stillHeld) == 0 {
		hold.HoldPodCompletionHeld = false
	}
	hold.mu.Unlock()
	return releasedCount, firstErr
}

// CompensateFiniteT0PodsForBootstrapLag releases held finite t0 pods (or resets active non-held finite t0 pods) to exact remaining duration.
func CompensateFiniteT0PodsForBootstrapLag(
	ctx context.Context,
	client *k8sclient.ChamberClient,
	hold *T0HoldState,
	finitePods []InitialPodSpec,
	bootstrapLagSec float64,
	held bool,
	retryAttempts int,
	retryDelay time.Duration,
	out io.Writer,
) (int, error) {
	if len(finitePods) == 0 {
		return 0, nil
	}
	if !held && bootstrapLagSec < 0.05 {
		return 0, nil
	}
	expiredRisk := 0
	for _, p := range finitePods {
		if p.RemainingDurationSec <= bootstrapLagSec {
			expiredRisk++
		}
	}
	effAttempts := 1
	if held {
		effAttempts = max(1, retryAttempts)
	}

	type outcome struct {
		status string // "patched" | "expired" | "skipped" | "failed"
		detail string
		key    [2]string
		hasKey bool
	}
	outcomes := make([]outcome, len(finitePods))
	runErr := runParallel(ctx, len(finitePods), min(16, len(finitePods)), func(c context.Context, i int) {
		podSpec := finitePods[i]
		podName := ""
		if podSpec.Manifest != nil {
			podName = podSpec.Manifest.Name
		}
		if podName == "" {
			podName = podSpec.Name
		}
		if podName == "" {
			outcomes[i] = outcome{status: "skipped"}
			return
		}
		podKey := [2]string{podSpec.Namespace, podName}
		podRef := podSpec.Namespace + "/" + podName
		if client == nil || client.Clientset() == nil {
			outcomes[i] = outcome{status: "failed", detail: fmt.Sprintf("%s (chamber client is nil)", podRef), key: podKey, hasKey: true}
			return
		}

		if !held {
			podObj, err := client.Clientset().CoreV1().Pods(podSpec.Namespace).Get(c, podName, metav1.GetOptions{})
			if k8sclient.IsStatusNotFound(err) {
				outcomes[i] = outcome{status: "expired", detail: podRef, key: podKey, hasKey: true}
				return
			}
			if err != nil {
				var apiStatus apierrors.APIStatus
				if errors.As(err, &apiStatus) && apiStatus.Status().Code > 0 {
					outcomes[i] = outcome{status: "failed", detail: fmt.Sprintf("%s (GET HTTP %d)", podRef, apiStatus.Status().Code), key: podKey, hasKey: true}
				} else {
					outcomes[i] = outcome{status: "failed", detail: fmt.Sprintf("%s (GET err: %v)", podRef, err), key: podKey, hasKey: true}
				}
				return
			}
			phase := podObj.Status.Phase
			if phase == corev1.PodSucceeded || phase == corev1.PodFailed {
				outcomes[i] = outcome{status: "expired", detail: podRef, key: podKey, hasKey: true}
				return
			}
			if phase != corev1.PodRunning {
				outcomes[i] = outcome{status: "skipped", detail: podRef, key: podKey, hasKey: true}
				return
			}
		}

		execStr := schema.FormatPodExecutionSeconds(math.Max(0.05, podSpec.RemainingDurationSec), 0.05)
		lagStr := fmt.Sprintf("%.3f", bootstrapLagSec)
		patchAnns := map[string]*string{
			"kueue-optimizer.gke.io/pod-execution-time-seconds":     &execStr,
			"kueue-optimizer.gke.io/bootstrap-lag-compensation-sec": &lagStr,
		}
		if held {
			patchAnns[FiniteT0HoldAnnotation] = nil
			patchAnns[T0CompletionHoldAnnotation] = nil
		}
		payload, mErr := json.Marshal(metadataAnnotationsPatch{
			Metadata: metadataAnnotationsPatchBody{Annotations: patchAnns},
		})
		if mErr != nil {
			outcomes[i] = outcome{status: "failed", detail: fmt.Sprintf("%s (marshal PATCH: %v)", podRef, mErr), key: podKey, hasKey: true}
			return
		}

		var lastErr error
		for attempt := 0; attempt < effAttempts; attempt++ {
			patchedPod, pErr := client.Clientset().CoreV1().Pods(podSpec.Namespace).Patch(c, podName, types.MergePatchType, payload, metav1.PatchOptions{})
			lastErr = pErr
			if k8sclient.IsStatusNotFound(pErr) {
				outcomes[i] = outcome{status: "expired", detail: podRef, key: podKey, hasKey: true}
				return
			}
			if pErr == nil {
				if patchedPod != nil && (patchedPod.Status.Phase == corev1.PodSucceeded || patchedPod.Status.Phase == corev1.PodFailed) {
					outcomes[i] = outcome{status: "expired", detail: podRef, key: podKey, hasKey: true}
					return
				}
				outcomes[i] = outcome{status: "patched", detail: podRef, key: podKey, hasKey: true}
				return
			}
			if attempt+1 < effAttempts && retryDelay > 0 {
				if schema.SleepContext(c, retryDelay*time.Duration(attempt+1)) != nil {
					break
				}
			}
		}
		var apiStatus apierrors.APIStatus
		if errors.As(lastErr, &apiStatus) && apiStatus.Status().Code > 0 {
			outcomes[i] = outcome{status: "failed", detail: fmt.Sprintf("%s (PATCH HTTP %d)", podRef, apiStatus.Status().Code), key: podKey, hasKey: true}
		} else {
			outcomes[i] = outcome{status: "failed", detail: fmt.Sprintf("%s (PATCH err: %v)", podRef, lastErr), key: podKey, hasKey: true}
		}
	})

	if held && hold != nil {
		releasedKeys := make(map[[2]string]bool)
		for _, o := range outcomes {
			if o.hasKey && (o.status == "patched" || o.status == "expired") {
				releasedKeys[o.key] = true
			}
		}
		hold.mu.Lock()
		if len(hold.HeldPods) > 0 {
			var next [][2]string
			for _, k := range hold.HeldPods {
				if !releasedKeys[k] {
					next = append(next, k)
				}
			}
			hold.HeldPods = next
			if len(next) == 0 {
				hold.HoldPodCompletionHeld = false
			}
		}
		hold.mu.Unlock()
	}

	patched := 0
	expired := 0
	var failedDetails []string
	for _, o := range outcomes {
		switch o.status {
		case "patched":
			patched++
		case "expired":
			expired++
		case "failed":
			failedDetails = append(failedDetails, o.detail)
		}
	}
	if runErr != nil {
		return patched, runErr
	}

	if expired > 0 && out != nil {
		fmt.Fprintf(out, "WARN: %d/%d finite t0 pod(s) already finished before replay started (bootstrap setup lag %.2fs).\n", expired, len(finitePods), bootstrapLagSec)
	} else if !held && expiredRisk > 0 && out != nil {
		fmt.Fprintf(out, "WARN: Bootstrap setup lag (%.2fs) met or exceeded remaining duration of %d/%d finite t0 pod(s) before replay started.\n", bootstrapLagSec, expiredRisk, len(finitePods))
	}
	if len(failedDetails) > 0 {
		if held {
			previewCount := min(5, len(failedDetails))
			more := ""
			if len(failedDetails) > 5 {
				more = ", ..."
			}
			return patched, fmt.Errorf(
				"failed to release %d/%d held finite t0 pod(s) before replay start (%s%s); refusing to continue with completion held",
				len(failedDetails), len(finitePods), strings.Join(failedDetails[:previewCount], ", "), more,
			)
		}
		if out != nil {
			fmt.Fprintf(out, "WARN: Failed to update %d/%d finite t0 pod(s) before replay started.\n", len(failedDetails), len(finitePods))
		}
	}
	if patched > 0 && out != nil {
		if held {
			fmt.Fprintf(out, "==> Released %d/%d held finite t0 pod(s) to exact remaining duration (after %.2fs bootstrap setup lag).\n", patched, len(finitePods), bootstrapLagSec)
		} else {
			fmt.Fprintf(out, "==> Compensated %d/%d finite t0 pod(s) for %.2fs bootstrap setup lag before replay start.\n", patched, len(finitePods), bootstrapLagSec)
		}
	}
	return patched, nil
}

type preparedT0BootstrapPods struct {
	Manifests      []*corev1.Pod
	HeldPodKeys    [][2]string
	WLPodKeys      [][2]string
	InfraPodKeys   [][2]string
	ManagedPodKeys [][2]string
	HasFinite      bool
}

// prepareT0BootstrapPods copies t0 Pod manifests, applies completion-hold annotations to finite pods,
// and strips kueue.x-k8s.io/managed from t0 Workload member Pods so Kueue ignores them until their
// pre-admitted Workloads are applied after the Pods reach Running and Ready.
func prepareT0BootstrapPods(
	initialWorkloads []InitialWorkloadPodGroup,
	initialPods []InitialPodSpec,
	holdFiniteT0Pods bool,
) preparedT0BootstrapPods {
	wlPodCount := 0
	for _, w := range initialWorkloads {
		wlPodCount += len(w.Pods)
	}
	allPods := make([]InitialPodSpec, 0, wlPodCount+len(initialPods))
	for _, w := range initialWorkloads {
		allPods = append(allPods, w.Pods...)
	}
	allPods = append(allPods, initialPods...)

	manifests, heldPodKeys := HoldFiniteT0PodCompletion(allPods)
	out := preparedT0BootstrapPods{
		Manifests:   manifests,
		HeldPodKeys: heldPodKeys,
	}
	for i, p := range allPods {
		doc := manifests[i]
		if !p.IsInfinite {
			out.HasFinite = true
			if holdFiniteT0Pods && doc != nil {
				if doc.Annotations == nil {
					doc.Annotations = make(map[string]string)
				}
				doc.Annotations[FiniteT0HoldAnnotation] = "true"
			}
		}
		podName := ""
		if doc != nil {
			podName = doc.Name
		}
		if podName == "" {
			podName = p.Name
		}
		ns := ""
		if doc != nil {
			ns = doc.Namespace
		}
		if ns == "" {
			ns = p.Namespace
		}
		if ns == "" {
			ns = schema.DefaultNamespace
		}
		key := [2]string{ns, podName}
		if i < wlPodCount {
			out.WLPodKeys = append(out.WLPodKeys, key)
			if doc != nil && doc.Labels["kueue.x-k8s.io/managed"] == "true" {
				// HoldFiniteT0PodCompletion returns the caller's pointer for infinite pods; copy before mutating.
				copied := doc.DeepCopy()
				delete(copied.Labels, "kueue.x-k8s.io/managed")
				manifests[i] = copied
				out.ManagedPodKeys = append(out.ManagedPodKeys, key)
			}
		} else {
			out.InfraPodKeys = append(out.InfraPodKeys, key)
		}
	}
	return out
}

// enableKueueManagedLabelOnPods merge-patches kueue.x-k8s.io/managed=true onto t0 Workload member
// Pods once they are Running/Ready and their pre-admitted Workloads exist.
func enableKueueManagedLabelOnPods(
	ctx context.Context,
	client *k8sclient.ChamberClient,
	podKeys [][2]string,
	maxWorkers int,
) error {
	if len(podKeys) == 0 {
		return nil
	}
	if client == nil || client.Clientset() == nil {
		return errors.New("chamber client is nil while enabling kueue.x-k8s.io/managed label on t0 pods")
	}
	limit := maxWorkers
	if limit <= 0 {
		limit = 16
	}
	payload := []byte(`{"metadata":{"labels":{"kueue.x-k8s.io/managed":"true"}}}`)
	return schema.RunBounded(ctx, podKeys, limit, func(c context.Context, key [2]string) error {
		_, err := client.Clientset().CoreV1().Pods(key[0]).Patch(
			ensureContext(c), key[1], types.MergePatchType, payload, metav1.PatchOptions{},
		)
		if err != nil {
			return fmt.Errorf("patch kueue.x-k8s.io/managed on t0 Pod '%s/%s': %w", key[0], key[1], err)
		}
		return nil
	})
}
