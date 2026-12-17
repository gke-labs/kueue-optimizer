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
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
)

// ComponentHealthStatus summarizes readiness, restarts, and pod UIDs for one control-plane deployment.
type ComponentHealthStatus struct {
	Deployment   string
	ReadyPods    int
	TotalPods    int
	RestartCount int
	PodUIDs      []string
}

// HealthSnapshot is a point-in-time health snapshot of core + extension chamber control-plane deployments.
type HealthSnapshot struct {
	Components map[string]ComponentHealthStatus
	QueryOK    bool
	Error      string
}

// IsDeploymentReady reports whether a Kubernetes Deployment has fully rolled out with zero old surge pods.
func IsDeploymentReady(dep *appsv1.Deployment) bool {
	if dep == nil {
		return false
	}
	specReps := int32(1)
	if dep.Spec.Replicas != nil {
		specReps = *dep.Spec.Replicas
	}
	metaGen := dep.Generation
	if metaGen == 0 {
		metaGen = 1
	}
	obsGen := dep.Status.ObservedGeneration
	totalReps := dep.Status.Replicas
	updReps := dep.Status.UpdatedReplicas
	availReps := dep.Status.AvailableReplicas
	readyReps := dep.Status.ReadyReplicas
	minAvail := specReps
	if updReps > minAvail {
		minAvail = updReps
	}
	return obsGen >= metaGen &&
		updReps >= specReps &&
		totalReps <= updReps &&
		availReps >= minAvail &&
		readyReps >= specReps
}

// ReadLiveKueueConfigYAML reads ConfigMap/kueue-manager-config controller_manager_config.yaml from the host cluster.
func ReadLiveKueueConfigYAML(ctx context.Context, host *k8sclient.HostClient, chamberNamespace string) (string, error) {
	if host == nil {
		return "", fmt.Errorf("host client must not be nil")
	}
	cm, err := host.Clientset().CoreV1().ConfigMaps(chamberNamespace).Get(ctx, "kueue-manager-config", metav1.GetOptions{})
	if err != nil {
		return "", err
	}
	cfgYAML := strings.TrimSpace(cm.Data["controller_manager_config.yaml"])
	if cfgYAML == "" {
		return "", nil
	}
	return cm.Data["controller_manager_config.yaml"], nil
}

// ReadLiveKueueConfigYAML reads ConfigMap/kueue-manager-config for this chamber.
func (m *ChamberManager) ReadLiveKueueConfigYAML(ctx context.Context) (string, error) {
	host, err := m.EnsureHostClient()
	if err != nil {
		return "", err
	}
	return ReadLiveKueueConfigYAML(ctx, host, m.ChamberNamespace)
}

// ReadLiveKueueFairSharing detects whether fairSharing is enabled in a live chamber's kueue-manager-config.
func ReadLiveKueueFairSharing(ctx context.Context, host *k8sclient.HostClient, chamberNamespace string) (*bool, error) {
	cfgYAML, err := ReadLiveKueueConfigYAML(ctx, host, chamberNamespace)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(cfgYAML) == "" {
		return nil, nil
	}
	docs, err := parseYAMLDocsStrict(cfgYAML)
	if err != nil || len(docs) == 0 {
		return nil, err
	}
	fsRaw, exists := docs[0]["fairSharing"]
	if !exists || fsRaw == nil {
		f := false
		return &f, nil
	}
	fsMap := mapVal(fsRaw)
	if fsMap == nil {
		f := false
		return &f, nil
	}
	if enVal, hasEn := fsMap["enable"]; hasEn {
		if b, ok := boolVal(enVal); ok && !b {
			f := false
			return &f, nil
		}
	}
	t := true
	return &t, nil
}

// ReadLiveKueueFairSharing detects whether fairSharing is active in this chamber's live kueue-manager-config.
func (m *ChamberManager) ReadLiveKueueFairSharing(ctx context.Context) (*bool, error) {
	host, err := m.EnsureHostClient()
	if err != nil {
		return nil, err
	}
	return ReadLiveKueueFairSharing(ctx, host, m.ChamberNamespace)
}

// CheckChamberHealthSnapshot queries host-cluster Pods in mgr.ChamberNamespace and attributes
// pods to Deployments by kueue-optimizer.gke.io/deployment > app.kubernetes.io/component > longest-prefix match.
func CheckChamberHealthSnapshot(ctx context.Context, mgr *ChamberManager, components map[string]string) HealthSnapshot {
	targetComponents := components
	if targetComponents == nil {
		targetComponents = mgr.HealthComponents()
	}
	host, err := mgr.EnsureHostClient()
	if err != nil {
		return HealthSnapshot{QueryOK: false, Error: truncateErr(err.Error(), 300)}
	}
	listCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	podList, err := host.ListPods(listCtx, mgr.ChamberNamespace, "")
	cancel()
	if err != nil {
		return HealthSnapshot{QueryOK: false, Error: truncateErr(err.Error(), 300)}
	}

	type acc struct {
		ready    int
		total    int
		restarts int
		uids     []string
	}
	counts := make(map[string]*acc)
	monitored := make(map[string]bool)
	for _, depName := range targetComponents {
		if _, ok := counts[depName]; !ok {
			counts[depName] = &acc{}
			monitored[depName] = true
		}
	}

	depsByLen := make([]string, 0, len(monitored))
	for depName := range monitored {
		depsByLen = append(depsByLen, depName)
	}
	sort.Slice(depsByLen, func(i, j int) bool {
		if len(depsByLen[i]) != len(depsByLen[j]) {
			return len(depsByLen[i]) > len(depsByLen[j])
		}
		return depsByLen[i] < depsByLen[j]
	})

	for i := range podList.Items {
		pod := &podList.Items[i]
		if pod.DeletionTimestamp != nil {
			continue
		}
		if pod.Status.Phase == corev1.PodFailed || pod.Status.Phase == corev1.PodSucceeded {
			continue
		}
		depName := ""
		if extDep := pod.Labels["kueue-optimizer.gke.io/deployment"]; extDep != "" && monitored[extDep] {
			depName = extDep
		}
		if depName == "" {
			if comp := pod.Labels["app.kubernetes.io/component"]; comp != "" {
				depName = targetComponents[comp]
			}
		}
		if depName == "" {
			for _, cand := range depsByLen {
				if strings.HasPrefix(pod.Name, cand+"-") {
					depName = cand
					break
				}
			}
		}
		if depName == "" {
			continue
		}

		entry := counts[depName]
		entry.total++
		uid := string(pod.UID)
		if uid == "" {
			uid = pod.Name
		}
		if uid != "" {
			entry.uids = append(entry.uids, uid)
		}
		if pod.Status.Phase == corev1.PodRunning {
			for _, cond := range pod.Status.Conditions {
				if cond.Type == corev1.PodReady && cond.Status == corev1.ConditionTrue {
					entry.ready++
					break
				}
			}
		}
		for _, cs := range pod.Status.ContainerStatuses {
			if cs.RestartCount > 0 {
				entry.restarts += int(cs.RestartCount)
			}
		}
		for _, cs := range pod.Status.InitContainerStatuses {
			if cs.RestartCount > 0 {
				entry.restarts += int(cs.RestartCount)
			}
		}
	}

	compStatuses := make(map[string]ComponentHealthStatus, len(counts))
	for depName, info := range counts {
		sort.Strings(info.uids)
		compStatuses[depName] = ComponentHealthStatus{
			Deployment:   depName,
			ReadyPods:    info.ready,
			TotalPods:    info.total,
			RestartCount: info.restarts,
			PodUIDs:      info.uids,
		}
	}
	return HealthSnapshot{
		Components: compStatuses,
		QueryOK:    true,
	}
}

// VerifyChamberControlPlaneHealth checks all monitored Deployments are Ready with no restarts
// or pod UID replacements since baseline.
func VerifyChamberControlPlaneHealth(
	ctx context.Context,
	mgr *ChamberManager,
	baseline *HealthSnapshot,
	components map[string]string,
	retries int,
	retryDelay time.Duration,
) (bool, []string, HealthSnapshot) {
	if retries < 0 {
		retries = 0
	}
	attempts := 1 + retries
	snap := HealthSnapshot{QueryOK: false, Error: "not queried"}
	for attempt := 0; attempt < attempts; attempt++ {
		snap = CheckChamberHealthSnapshot(ctx, mgr, components)
		if snap.QueryOK {
			break
		}
		if attempt+1 < attempts {
			if ctx.Err() != nil {
				break
			}
			if retryDelay > 0 {
				timer := time.NewTimer(retryDelay)
				select {
				case <-ctx.Done():
					timer.Stop()
					break
				case <-timer.C:
				}
			}
		}
	}
	if !snap.QueryOK {
		errTxt := snap.Error
		if errTxt == "" {
			errTxt = "unknown error"
		}
		return false, []string{"failed to query chamber control-plane pods: " + errTxt}, snap
	}

	depNames := make([]string, 0, len(snap.Components))
	for depName := range snap.Components {
		depNames = append(depNames, depName)
	}
	sort.Strings(depNames)

	var issues []string
	for _, depName := range depNames {
		cur := snap.Components[depName]
		if cur.TotalPods <= 0 || cur.ReadyPods <= 0 || cur.ReadyPods < cur.TotalPods {
			issues = append(issues, fmt.Sprintf("%s unready (%d/%d pods ready)", depName, cur.ReadyPods, cur.TotalPods))
		}
		if baseline != nil && baseline.QueryOK {
			if baseSt, ok := baseline.Components[depName]; ok {
				if cur.RestartCount > baseSt.RestartCount {
					issues = append(issues, fmt.Sprintf("%s restarted during replay (restartCount %d -> %d)", depName, baseSt.RestartCount, cur.RestartCount))
				}
				if len(baseSt.PodUIDs) > 0 && len(cur.PodUIDs) > 0 && !slices.Equal(baseSt.PodUIDs, cur.PodUIDs) {
					issues = append(issues, fmt.Sprintf("%s pod replaced during replay", depName))
				}
			}
		}
	}
	return len(issues) == 0, issues, snap
}

func truncateErr(s string, maxLen int) string {
	if len(s) <= maxLen {
		return s
	}
	return s[:maxLen]
}
