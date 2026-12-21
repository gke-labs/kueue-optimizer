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

package chamber

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

var (
	unrecognizedFGRe = regexp.MustCompile(`unrecognized feature gate:\s*([A-Za-z0-9_]+)`)
	cannotSetFGRe    = regexp.MustCompile(`cannot set feature gate\s+([A-Za-z0-9_]+)`)
)

func (m *ChamberManager) checkCancelled(ctx context.Context, stage string) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("%w: chamber deployment in %q cancelled %s: %v", ErrDeployCancelled, m.ChamberNamespace, stage, err)
	}
	return nil
}

func (m *ChamberManager) effectivePollInterval(fallback time.Duration) time.Duration {
	if m.pollInterval > 0 {
		return m.pollInterval
	}
	return fallback
}

func (m *ChamberManager) kueueTargetDeploymentAndSelector() (depName, podLabelSelector string) {
	if m.SinglePod {
		return schema.SinglePodChamberDeploymentName, "app.kubernetes.io/component=chamber"
	}
	return "kueue-controller-manager", "app.kubernetes.io/component=kueue-controller-manager"
}

func (m *ChamberManager) maybeRecoverKueueFeatureGates(ctx context.Context, baseDst string, fgState map[string]bool) error {
	host, err := m.EnsureHostClient()
	if err != nil {
		return fmt.Errorf("ensure host client for feature-gate recovery: %w", err)
	}
	kueueDep, kueueSelector := m.kueueTargetDeploymentAndSelector()
	// If a previous recovery patched ConfigMap/kueue-manager-config but RestartDeployment failed
	// transiently, retry the restart immediately (controller_manager_config.yaml uses a subPath
	// mount so kubelet does not live-reload it into the crashing pod).
	m.mu.Lock()
	retryRestart := m.pendingKueueRestart
	m.mu.Unlock()
	if retryRestart {
		if _, restartErr := host.RestartDeployment(ctx, m.ChamberNamespace, kueueDep); restartErr != nil {
			return fmt.Errorf("retry restart deployment/%s after ConfigMap patch: %w", kueueDep, restartErr)
		}
		m.mu.Lock()
		m.pendingKueueRestart = false
		m.mu.Unlock()
		return nil
	}

	if len(fgState) == 0 {
		return nil
	}
	podList, err := host.ListPods(ctx, m.ChamberNamespace, kueueSelector)
	if err != nil {
		return fmt.Errorf("list %s pods for feature-gate recovery: %w", kueueDep, err)
	}
	if podList == nil {
		return nil
	}

	fgAncestors := make(map[string]bool)
	for gate, enabled := range fgState {
		if !enabled {
			continue
		}
		for _, anc := range allFeatureGateAncestors(gate) {
			fgAncestors[anc] = true
		}
	}

	rejected := map[string]bool{}
	var lastLogErr error
	for _, pod := range podList.Items {
		if pod.Name == "" || pod.DeletionTimestamp != nil {
			continue
		}
		crashed := false
		usePrev := false
		for _, cs := range pod.Status.ContainerStatuses {
			if cs.Name != "" && cs.Name != "manager" {
				continue
			}
			if cs.State.Terminated != nil && cs.State.Terminated.ExitCode != 0 {
				crashed = true
			} else if cs.State.Waiting != nil &&
				(cs.State.Waiting.Reason == "CrashLoopBackOff" || cs.State.Waiting.Reason == "Error") &&
				cs.LastTerminationState.Terminated != nil {
				crashed = true
				usePrev = true
			}
		}
		if !crashed {
			continue
		}
		logTxt, logErr := host.GetPodLogs(ctx, m.ChamberNamespace, pod.Name, "manager", 80, usePrev)
		if logErr != nil && logTxt == "" {
			lastLogErr = logErr
			continue
		}
		for _, match := range unrecognizedFGRe.FindAllStringSubmatch(logTxt, -1) {
			if _, ok := fgState[match[1]]; ok || fgAncestors[match[1]] {
				rejected[match[1]] = true
			}
		}
		for _, match := range cannotSetFGRe.FindAllStringSubmatch(logTxt, -1) {
			if _, ok := fgState[match[1]]; ok || fgAncestors[match[1]] {
				rejected[match[1]] = true
			}
		}
	}

	if len(rejected) == 0 {
		return lastLogErr
	}
	// Transitively drop any enabled child gate whose ancestor was rejected; otherwise
	// SanitizeKueueFeatureGates would silently re-add the rejected parent gate on re-render.
	for gate, enabled := range fgState {
		if !enabled || rejected[gate] {
			continue
		}
		for _, anc := range allFeatureGateAncestors(gate) {
			if rejected[anc] {
				rejected[gate] = true
				break
			}
		}
	}
	dropped := schema.SortedKeys(rejected)
	if m.StrictFeatureGates {
		return fmt.Errorf(
			"%w: chamber Kueue image in %q rejected featureGate(s) [%s] at startup (re-run without --strict-feature-gates to strip automatically)",
			ErrStrictFeatureGateRejected, m.ChamberNamespace, strings.Join(dropped, ", "),
		)
	}
	nextFG := maps.Clone(fgState)
	for _, g := range dropped {
		delete(nextFG, g)
	}
	m.printf(
		"WARN: Chamber Kueue image rejected featureGate(s) [%s]; stripping from kueue-manager-config and restarting %s...\n",
		strings.Join(dropped, ", "), kueueDep,
	)

	allowUnknown := m.effectiveKueueImage() != "" && m.KueueBuildDir == ""
	// Render without mutating disk first so a failed PatchConfigMap leaves staged files intact.
	updatedCfg, sanitizedFG, _, renderErr := RenderKueueControllerConfig(baseDst, RenderKueueControllerConfigOptions{
		SetFeatureGates:          true,
		FeatureGates:             nextFG,
		KueueBuildDir:            m.KueueBuildDir,
		AllowUnknownFeatureGates: allowUnknown,
		EmitFeatureGateWarnings:  false,
		DryRun:                   true,
	})
	if renderErr != nil {
		return fmt.Errorf("render kueue-manager-config without featureGate(s) [%s]: %w", strings.Join(dropped, ", "), renderErr)
	}
	if strings.TrimSpace(updatedCfg) == "" {
		return fmt.Errorf("render kueue-manager-config without featureGate(s) [%s] produced empty config", strings.Join(dropped, ", "))
	}
	patchBytes, mErr := json.Marshal(struct {
		Data map[string]string `json:"data"`
	}{
		Data: map[string]string{
			"controller_manager_config.yaml": updatedCfg,
		},
	})
	if mErr != nil {
		return fmt.Errorf("marshal ConfigMap/kueue-manager-config patch: %w", mErr)
	}
	if _, patchErr := host.PatchConfigMap(ctx, m.ChamberNamespace, "kueue-manager-config", types.MergePatchType, patchBytes); patchErr != nil {
		return fmt.Errorf("patch ConfigMap/kueue-manager-config to drop featureGate(s) [%s]: %w", strings.Join(dropped, ", "), patchErr)
	}

	// PatchConfigMap succeeded: persist staged config, sync fgState and effectiveFeatureGates
	// to the actual sanitized map, and track pendingKueueRestart until RestartDeployment succeeds.
	_ = os.WriteFile(filepath.Join(baseDst, "config", "controller_manager_config.yaml"), []byte(updatedCfg), 0o644)
	m.mu.Lock()
	m.renderedControllerManagerConfigYAML = updatedCfg
	m.effectiveFeatureGates = maps.Clone(sanitizedFG)
	for _, g := range dropped {
		entry := fmt.Sprintf("%s (rejected by Kueue image at startup)", g)
		if !slices.Contains(m.strippedFeatureGates, entry) {
			m.strippedFeatureGates = append(m.strippedFeatureGates, entry)
		}
	}
	m.pendingKueueRestart = true
	m.mu.Unlock()
	clear(fgState)
	maps.Copy(fgState, sanitizedFG)

	if _, restartErr := host.RestartDeployment(ctx, m.ChamberNamespace, kueueDep); restartErr != nil {
		return fmt.Errorf("restart deployment/%s after dropping featureGate(s) [%s]: %w", kueueDep, strings.Join(dropped, ", "), restartErr)
	}
	m.mu.Lock()
	m.pendingKueueRestart = false
	m.mu.Unlock()
	return nil
}

func isDeadlineOrRateLimitTimeout(err error) bool {
	if err == nil {
		return false
	}
	// client-go's flowcontrol.Wait wraps golang.org/x/time/rate's deadline error without
	// wrapping context.DeadlineExceeded; avoid letting a tail-of-window limiter timeout
	// overwrite an earlier actionable recovery/list error.
	return errors.Is(err, context.DeadlineExceeded) || strings.Contains(err.Error(), "would exceed context deadline")
}

func (m *ChamberManager) waitForAllChamberDeployments(
	ctx context.Context,
	baseDst string,
	activeFG map[string]bool,
	timeout time.Duration,
) error {
	host, err := m.EnsureHostClient()
	if err != nil {
		return err
	}
	baseDeps := schema.ChamberDeployments
	if m.SinglePod {
		baseDeps = schema.SinglePodChamberDeployments
	}
	expected := make([]string, 0, len(baseDeps)+len(m.Extensions)+1)
	for _, dep := range baseDeps {
		if _, name, ok := strings.Cut(dep, "/"); ok {
			expected = append(expected, name)
		} else {
			expected = append(expected, dep)
		}
	}
	m.mu.Lock()
	hasStandaloneReg := m.standaloneRegistryStaged
	m.mu.Unlock()
	if m.SinglePod && hasStandaloneReg {
		expected = append(expected, "kwok-registry")
	}
	expected = append(expected, m.ExtensionDeploymentNames()...)
	kueueDep, _ := m.kueueTargetDeploymentAndSelector()

	fgState := maps.Clone(activeFG)
	if fgState == nil {
		fgState = map[string]bool{}
	}
	m.mu.Lock()
	m.pendingKueueRestart = false
	m.mu.Unlock()
	if timeout <= 0 {
		timeout = 300 * time.Second
	}
	deadline := time.Now().Add(timeout)
	step := m.effectivePollInterval(2 * time.Second)
	unready := slices.Clone(expected)
	var (
		lastDiag        map[string]string
		lastListErr     error
		lastRecoveryErr error
	)

	for attempt := 0; ; attempt++ {
		if err := m.checkCancelled(ctx, "while waiting for Deployments"); err != nil {
			return err
		}
		rem := time.Until(deadline)
		if attempt > 0 && rem <= 0 {
			break
		}
		reqTimeout := 15 * time.Second
		if rem > 0 && rem < reqTimeout {
			reqTimeout = rem
		}
		listCtx, listCancel := context.WithTimeout(ctx, reqTimeout)
		depList, listErr := host.ListDeployments(listCtx, m.ChamberNamespace)
		listCancel()
		if listErr == nil && depList != nil {
			lastListErr = nil
			byName := make(map[string]*appsv1.Deployment, len(depList.Items))
			for i := range depList.Items {
				d := &depList.Items[i]
				byName[d.Name] = d
			}
			unready = unready[:0]
			lastDiag = make(map[string]string)
			for _, name := range expected {
				dep := byName[name]
				if !IsDeploymentReady(dep) {
					unready = append(unready, name)
					lastDiag[name] = formatDeploymentRolloutDiag(dep)
				}
			}
			if len(unready) == 0 {
				return nil
			}
			m.mu.Lock()
			needKueueRestart := m.pendingKueueRestart
			m.mu.Unlock()
			if slices.Contains(unready, kueueDep) && (len(fgState) > 0 || needKueueRestart) {
				if err := m.checkCancelled(ctx, "during Kueue rollout wait"); err != nil {
					return err
				}
				recRem := time.Until(deadline)
				if recRem > 0 {
					recCtx, recCancel := context.WithTimeout(ctx, min(30*time.Second, recRem))
					recErr := m.maybeRecoverKueueFeatureGates(recCtx, baseDst, fgState)
					recCancel()
					if errors.Is(recErr, ErrStrictFeatureGateRejected) {
						return recErr
					}
					if recErr != nil && (lastRecoveryErr == nil || !isDeadlineOrRateLimitTimeout(recErr)) {
						lastRecoveryErr = recErr
					}
				}
			}
		} else if listErr != nil {
			if lastListErr == nil || !isDeadlineOrRateLimitTimeout(listErr) {
				lastListErr = listErr
			}
		}

		rem = time.Until(deadline)
		if rem <= 0 {
			break
		}
		if err := schema.SleepContext(ctx, min(step, rem)); err != nil {
			return m.checkCancelled(ctx, "while waiting for Deployments")
		}
	}

	parts := make([]string, 0, len(unready))
	for _, name := range unready {
		diag := lastDiag[name]
		if diag == "" {
			diag = "not ready"
		}
		parts = append(parts, fmt.Sprintf("deployment/%s (%s)", name, diag))
	}
	var extra []string
	if lastListErr != nil {
		extra = append(extra, fmt.Sprintf("last list error: %v", lastListErr))
	}
	if lastRecoveryErr != nil {
		extra = append(extra, fmt.Sprintf("last feature-gate recovery error: %v", lastRecoveryErr))
	}
	if len(extra) > 0 {
		return fmt.Errorf(
			"timed out waiting for chamber Deployments in %q to become ready: %s (%s)",
			m.ChamberNamespace, strings.Join(parts, "; "), strings.Join(extra, "; "),
		)
	}
	return fmt.Errorf("timed out waiting for chamber Deployments in %q to become ready: %s", m.ChamberNamespace, strings.Join(parts, "; "))
}

func (m *ChamberManager) waitForDeploymentReady(ctx context.Context, depName string, timeout time.Duration) error {
	host, err := m.EnsureHostClient()
	if err != nil {
		return err
	}
	if timeout <= 0 {
		timeout = 180 * time.Second
	}
	deadline := time.Now().Add(timeout)
	step := m.effectivePollInterval(2 * time.Second)
	var lastDiag string
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		rem := time.Until(deadline)
		if attempt > 0 && rem <= 0 {
			break
		}
		reqTimeout := 15 * time.Second
		if rem > 0 && rem < reqTimeout {
			reqTimeout = rem
		}
		getCtx, getCancel := context.WithTimeout(ctx, reqTimeout)
		dep, gErr := host.GetDeployment(getCtx, m.ChamberNamespace, depName)
		getCancel()
		if gErr == nil && IsDeploymentReady(dep) {
			return nil
		}
		if gErr != nil {
			lastDiag = gErr.Error()
		} else {
			lastDiag = formatDeploymentRolloutDiag(dep)
		}
		rem = time.Until(deadline)
		if rem <= 0 {
			break
		}
		if err := schema.SleepContext(ctx, min(step, rem)); err != nil {
			return err
		}
	}
	return fmt.Errorf("timed out waiting for deployment/%s in %q to become ready (%s)", depName, m.ChamberNamespace, lastDiag)
}

func formatDeploymentRolloutDiag(dep *appsv1.Deployment) string {
	if dep == nil {
		return "missing"
	}
	specReps := int32(1)
	if dep.Spec.Replicas != nil {
		specReps = *dep.Spec.Replicas
	}
	return fmt.Sprintf("gen=%d/%d, updated=%d/%d, ready=%d, available=%d, total=%d",
		dep.Status.ObservedGeneration, dep.Generation,
		dep.Status.UpdatedReplicas, specReps,
		dep.Status.ReadyReplicas, dep.Status.AvailableReplicas, dep.Status.Replicas,
	)
}
