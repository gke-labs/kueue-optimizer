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
	"fmt"
	"io"
	"math"
	"strings"
	"sync"
	"time"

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
func CQApplicableAdmissionChecks(cqDoc map[string]any, assignedFlavors map[string]bool) []string {
	if cqDoc == nil {
		return nil
	}
	cqSpec := asMap(cqDoc["spec"])
	if cqSpec == nil {
		return nil
	}
	var names []string
	seen := make(map[string]bool)
	for _, rawItem := range asSlice(cqSpec["admissionChecks"]) {
		acName := strings.TrimSpace(asString(rawItem))
		if acName != "" && !seen[acName] {
			seen[acName] = true
			names = append(names, acName)
		}
	}
	for _, acsKey := range []string{"admissionChecksStrategy", "admissionCheckStrategy"} {
		rawACS := asMap(cqSpec[acsKey])
		if rawACS == nil {
			continue
		}
		for _, rawEntry := range asSlice(rawACS["admissionChecks"]) {
			entry := asMap(rawEntry)
			if entry == nil {
				continue
			}
			acName := strings.TrimSpace(asString(entry["name"]))
			if acName == "" || seen[acName] {
				continue
			}
			var onFlavors []string
			for _, rawF := range asSlice(entry["onFlavors"]) {
				if fs := strings.TrimSpace(asString(rawF)); fs != "" {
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
		wlTS := nowTime.Add(-time.Duration(ageOffsets[i] * float64(time.Second))).UTC().Format(time.RFC3339)
		stCopy := deepCopyMap(w.WorkloadStatus)
		if stCopy == nil {
			stCopy = make(map[string]any)
		}
		conds := asSlice(stCopy["conditions"])
		hasPodsReady := false
		for _, rawC := range conds {
			c := asMap(rawC)
			if c == nil {
				continue
			}
			c["lastTransitionTime"] = wlTS
			if asString(c["type"]) == "PodsReady" {
				hasPodsReady = true
				c["status"] = "True"
				if asString(c["reason"]) == "" {
					c["reason"] = "Started"
				}
			}
		}
		if !hasPodsReady {
			conds = append(conds, map[string]any{
				"type":               "PodsReady",
				"status":             "True",
				"reason":             "Started",
				"message":            "All pods reached readiness and the workload is running",
				"lastTransitionTime": wlTS,
				"observedGeneration": 1,
			})
		}
		stCopy["conditions"] = conds

		assignedFlavors := make(map[string]bool)
		if adm := asMap(stCopy["admission"]); adm != nil {
			for _, rawPSA := range asSlice(adm["podSetAssignments"]) {
				if psa := asMap(rawPSA); psa != nil {
					for _, rawFN := range asMap(psa["flavors"]) {
						if fn := asString(rawFN); fn != "" {
							assignedFlavors[fn] = true
						}
					}
				}
			}
		}
		applicableChecks := CQApplicableAdmissionChecks(w.CQDoc, assignedFlavors)
		if len(applicableChecks) > 0 {
			existingAC := make(map[string]map[string]any)
			for _, rawEntry := range asSlice(stCopy["admissionChecks"]) {
				if entry := asMap(rawEntry); entry != nil {
					if name := asString(entry["name"]); name != "" {
						existingAC[name] = entry
					}
				}
			}
			acStates := make([]any, 0, len(applicableChecks))
			for _, acName := range applicableChecks {
				if prev := existingAC[acName]; prev != nil && asString(prev["state"]) == "Ready" {
					ec := copyStringAnyMap(prev)
					ec["lastTransitionTime"] = wlTS
					acStates = append(acStates, ec)
				} else {
					acStates = append(acStates, map[string]any{
						"name":               acName,
						"state":              "Ready",
						"lastTransitionTime": wlTS,
						"message":            "Pre-admitted at t0",
					})
				}
			}
			stCopy["admissionChecks"] = acStates
		}
		stamped = append(stamped, k8sclient.PreAdmittedWorkload{
			Workload: w.WorkloadManifest,
			Status:   stCopy,
		})
	}
	return stamped
}

// HoldFiniteT0PodCompletion returns copied manifests with T0CompletionHoldAnnotation set on finite pods and their keys.
func HoldFiniteT0PodCompletion(pods []InitialPodSpec) ([]map[string]any, [][2]string) {
	manifests := make([]map[string]any, 0, len(pods))
	var held [][2]string
	for _, p := range pods {
		if p.IsInfinite {
			manifests = append(manifests, p.Manifest)
			continue
		}
		doc := deepCopyMap(p.Manifest)
		meta := ensureMap(doc, "metadata")
		name := asString(meta["name"])
		if name == "" {
			name = p.Name
		}
		if name != "" {
			ensureMap(meta, "annotations")[T0CompletionHoldAnnotation] = "true"
			held = append(held, [2]string{p.Namespace, name})
		}
		manifests = append(manifests, doc)
	}
	return manifests, held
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
	clearAnns := map[string]any{T0CompletionHoldAnnotation: nil}
	if clearFiniteHold {
		clearAnns[FiniteT0HoldAnnotation] = nil
	}
	patchBody := map[string]any{"metadata": map[string]any{"annotations": clearAnns}}

	var mu sync.Mutex
	released := make(map[[3]string]bool, len(targets))
	existingCount := 0
	var firstErr error

	if err := runParallel(ctx, len(targets), min(maxWorkers, len(targets)), func(c context.Context, i int) {
		t := targets[i]
		stCode, _, err := CheckedAPIRequest(
			c, t.client, "PATCH",
			fmt.Sprintf("/api/v1/namespaces/%s/pods/%s", t.ns, t.podName),
			patchBody, "application/merge-patch+json", true,
			fmt.Sprintf("Release t0 completion hold on Pod '%s/%s'", t.ns, t.podName),
		)
		mu.Lock()
		defer mu.Unlock()
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			return
		}
		released[[3]string{t.cluster, t.ns, t.podName}] = true
		if stCode != 404 {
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
		podName := asString(asMap(podSpec.Manifest["metadata"])["name"])
		if podName == "" {
			podName = podSpec.Name
		}
		if podName == "" {
			outcomes[i] = outcome{status: "skipped"}
			return
		}
		podKey := [2]string{podSpec.Namespace, podName}
		podRef := podSpec.Namespace + "/" + podName
		podPath := fmt.Sprintf("/api/v1/namespaces/%s/pods/%s", podSpec.Namespace, podName)

		if !held {
			stGet, rawGet, err := client.APIRequest(c, "GET", podPath, nil, "", k8sclient.DefaultRequestOptions())
			if err != nil && stGet == 0 {
				outcomes[i] = outcome{status: "failed", detail: fmt.Sprintf("%s (GET err: %v)", podRef, err), key: podKey, hasKey: true}
				return
			}
			if stGet == 404 {
				outcomes[i] = outcome{status: "expired", detail: podRef, key: podKey, hasKey: true}
				return
			}
			if stGet < 200 || stGet >= 300 {
				outcomes[i] = outcome{status: "failed", detail: fmt.Sprintf("%s (GET HTTP %d)", podRef, stGet), key: podKey, hasKey: true}
				return
			}
			var podObj map[string]any
			if len(rawGet) > 0 {
				if err := json.Unmarshal(rawGet, &podObj); err != nil {
					outcomes[i] = outcome{status: "failed", detail: fmt.Sprintf("%s (invalid GET JSON)", podRef), key: podKey, hasKey: true}
					return
				}
			}
			phase := asString(asMap(podObj["status"])["phase"])
			if phase == "Succeeded" || phase == "Failed" {
				outcomes[i] = outcome{status: "expired", detail: podRef, key: podKey, hasKey: true}
				return
			}
			if phase != "Running" {
				outcomes[i] = outcome{status: "skipped", detail: podRef, key: podKey, hasKey: true}
				return
			}
		}

		execStr := schema.FormatPodExecutionSeconds(math.Max(0.05, podSpec.RemainingDurationSec), 0.05)
		patchAnns := map[string]any{
			"kueue-optimizer.gke.io/pod-execution-time-seconds":     execStr,
			"kueue-optimizer.gke.io/bootstrap-lag-compensation-sec": fmt.Sprintf("%.3f", bootstrapLagSec),
		}
		if held {
			patchAnns[FiniteT0HoldAnnotation] = nil
			patchAnns[T0CompletionHoldAnnotation] = nil
		}
		patchBody := map[string]any{"metadata": map[string]any{"annotations": patchAnns}}

		lastStatus := 0
		for attempt := 0; attempt < effAttempts; attempt++ {
			stCode, rawResp, _ := client.APIRequest(c, "PATCH", podPath, patchBody, "application/merge-patch+json", k8sclient.DefaultRequestOptions())
			lastStatus = stCode
			if stCode == 404 {
				outcomes[i] = outcome{status: "expired", detail: podRef, key: podKey, hasKey: true}
				return
			}
			if stCode >= 200 && stCode < 300 {
				if len(rawResp) > 0 {
					var patchedObj map[string]any
					if json.Unmarshal(rawResp, &patchedObj) == nil {
						phase := asString(asMap(patchedObj["status"])["phase"])
						if phase == "Succeeded" || phase == "Failed" {
							outcomes[i] = outcome{status: "expired", detail: podRef, key: podKey, hasKey: true}
							return
						}
					}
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
		outcomes[i] = outcome{status: "failed", detail: fmt.Sprintf("%s (PATCH HTTP %d)", podRef, lastStatus), key: podKey, hasKey: true}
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
