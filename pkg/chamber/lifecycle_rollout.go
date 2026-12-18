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

func (m *ChamberManager) maybeRecoverKueueFeatureGates(ctx context.Context, baseDst string, fgState map[string]bool) error {
	if len(fgState) == 0 {
		return nil
	}
	host, err := m.EnsureHostClient()
	if err != nil {
		return fmt.Errorf("ensure host client for feature-gate recovery: %w", err)
	}
	podList, err := host.ListPods(ctx, m.ChamberNamespace, "app.kubernetes.io/component=kueue-controller-manager")
	if err != nil {
		return fmt.Errorf("list kueue-controller-manager pods for feature-gate recovery: %w", err)
	}
	if podList == nil {
		return nil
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
			if _, ok := fgState[match[1]]; ok {
				rejected[match[1]] = true
			}
		}
		for _, match := range cannotSetFGRe.FindAllStringSubmatch(logTxt, -1) {
			if _, ok := fgState[match[1]]; ok {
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
	nextFG := maps.Clone(fgState)
	for _, g := range dropped {
		delete(nextFG, g)
	}
	m.printf(
		"WARN: Chamber Kueue image rejected featureGate(s) [%s]; stripping from kueue-manager-config and restarting kueue-controller-manager...\n",
		strings.Join(dropped, ", "),
	)

	allowUnknown := m.effectiveKueueImage() != "" && m.KueueBuildDir == ""
	updatedCfg, _, _, renderErr := RenderKueueControllerConfig(baseDst, RenderKueueControllerConfigOptions{
		SetFeatureGates:          true,
		FeatureGates:             nextFG,
		KueueBuildDir:            m.KueueBuildDir,
		AllowUnknownFeatureGates: allowUnknown,
		EmitFeatureGateWarnings:  false,
	})
	if renderErr != nil {
		return fmt.Errorf("render kueue-manager-config without featureGate(s) [%s]: %w", strings.Join(dropped, ", "), renderErr)
	}
	if strings.TrimSpace(updatedCfg) == "" {
		return fmt.Errorf("render kueue-manager-config without featureGate(s) [%s] produced empty config", strings.Join(dropped, ", "))
	}
	patchBytes, mErr := json.Marshal(map[string]any{
		"data": map[string]any{
			"controller_manager_config.yaml": updatedCfg,
		},
	})
	if mErr != nil {
		return fmt.Errorf("marshal ConfigMap/kueue-manager-config patch: %w", mErr)
	}
	if _, patchErr := host.PatchConfigMap(ctx, m.ChamberNamespace, "kueue-manager-config", types.MergePatchType, patchBytes); patchErr != nil {
		return fmt.Errorf("patch ConfigMap/kueue-manager-config to drop featureGate(s) [%s]: %w", strings.Join(dropped, ", "), patchErr)
	}

	// Mutate fgState, update in-memory config and effectiveFeatureGates, and trigger restart ONLY after PatchConfigMap succeeds.
	m.mu.Lock()
	m.renderedControllerManagerConfigYAML = updatedCfg
	if m.effectiveFeatureGates != nil {
		for _, g := range dropped {
			delete(m.effectiveFeatureGates, g)
		}
	}
	m.mu.Unlock()
	for _, g := range dropped {
		delete(fgState, g)
	}
	if _, restartErr := host.RestartDeployment(ctx, m.ChamberNamespace, "kueue-controller-manager"); restartErr != nil {
		return fmt.Errorf("restart deployment/kueue-controller-manager after dropping featureGate(s) [%s]: %w", strings.Join(dropped, ", "), restartErr)
	}
	return nil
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
	expected := make([]string, 0, len(schema.ChamberDeployments)+len(m.Extensions))
	for _, dep := range schema.ChamberDeployments {
		if _, name, ok := strings.Cut(dep, "/"); ok {
			expected = append(expected, name)
		} else {
			expected = append(expected, dep)
		}
	}
	expected = append(expected, m.ExtensionDeploymentNames()...)

	fgState := maps.Clone(activeFG)
	if fgState == nil {
		fgState = map[string]bool{}
	}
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
			if slices.Contains(unready, "kueue-controller-manager") && len(fgState) > 0 {
				if err := m.checkCancelled(ctx, "during Kueue rollout wait"); err != nil {
					return err
				}
				recRem := time.Until(deadline)
				if recRem > 0 {
					recCtx, recCancel := context.WithTimeout(ctx, min(30*time.Second, recRem))
					recErr := m.maybeRecoverKueueFeatureGates(recCtx, baseDst, fgState)
					recCancel()
					if recErr != nil && (lastRecoveryErr == nil || !errors.Is(recErr, context.DeadlineExceeded)) {
						lastRecoveryErr = recErr
					}
				}
			}
		} else if listErr != nil {
			if lastListErr == nil || !errors.Is(listErr, context.DeadlineExceeded) {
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
