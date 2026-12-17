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
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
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

func (m *ChamberManager) maybeRecoverKueueFeatureGates(ctx context.Context, baseDst string, fgState map[string]bool) {
	if len(fgState) == 0 {
		return
	}
	host, err := m.EnsureHostClient()
	if err != nil {
		return
	}
	podList, err := host.ListPods(ctx, m.ChamberNamespace, "app.kubernetes.io/component=kueue-controller-manager")
	if err != nil || podList == nil {
		return
	}

	rejected := map[string]bool{}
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
		return
	}
	dropped := make([]string, 0, len(rejected))
	for g := range rejected {
		dropped = append(dropped, g)
		delete(fgState, g)
	}
	sort.Strings(dropped)
	fmt.Printf(
		"WARN: Chamber Kueue image rejected featureGate(s) [%s]; stripping from kueue-manager-config and restarting kueue-controller-manager...\n",
		strings.Join(dropped, ", "),
	)

	allowUnknown := m.KueueImage != "" && m.KueueBuildDir == ""
	_, _ = PatchKueueFeatureGatesConfig(baseDst, fgState, m.KueueBuildDir, allowUnknown, false)

	cfgFile := filepath.Join(baseDst, "config", "controller_manager_config.yaml")
	if updatedBytes, rErr := os.ReadFile(cfgFile); rErr == nil {
		updatedCfg := string(updatedBytes)
		m.mu.Lock()
		m.renderedControllerManagerConfigYAML = updatedCfg
		m.mu.Unlock()
		patchBytes, mErr := json.Marshal(map[string]any{
			"data": map[string]any{
				"controller_manager_config.yaml": updatedCfg,
			},
		})
		if mErr == nil {
			_, _ = host.PatchConfigMap(ctx, m.ChamberNamespace, "kueue-manager-config", types.MergePatchType, patchBytes)
		}
	}
	_, _ = host.RestartDeployment(ctx, m.ChamberNamespace, "kueue-controller-manager")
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
	var lastDiag map[string]string

	for {
		if err := m.checkCancelled(ctx, "while waiting for Deployments"); err != nil {
			return err
		}
		depList, listErr := host.ListDeployments(ctx, m.ChamberNamespace)
		if listErr == nil && depList != nil {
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
				m.maybeRecoverKueueFeatureGates(ctx, baseDst, fgState)
			}
		}

		if time.Now().After(deadline) {
			break
		}
		timer := time.NewTimer(step)
		select {
		case <-ctx.Done():
			timer.Stop()
			return m.checkCancelled(ctx, "while waiting for Deployments")
		case <-timer.C:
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
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		dep, gErr := host.GetDeployment(ctx, m.ChamberNamespace, depName)
		if gErr == nil && IsDeploymentReady(dep) {
			return nil
		}
		if gErr != nil {
			lastDiag = gErr.Error()
		} else {
			lastDiag = formatDeploymentRolloutDiag(dep)
		}
		if time.Now().After(deadline) {
			break
		}
		timer := time.NewTimer(step)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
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
