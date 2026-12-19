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
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// ChamberPlacementReport summarizes host-cluster node placement for key chamber control-plane
// pods and flags co-location conditions that can skew Kueue CPU/GC timings in benchmarks.
type ChamberPlacementReport struct {
	ChamberNamespace      string   `json:"chamberNamespace"`
	KueueNode             string   `json:"kueueNode,omitempty"`
	APIServerNode         string   `json:"apiServerNode,omitempty"`
	EtcdNode              string   `json:"etcdNode,omitempty"`
	ControllerManagerNode string   `json:"controllerManagerNode,omitempty"`
	SchedulerNode         string   `json:"schedulerNode,omitempty"`
	CoLocatedWithAPI      bool     `json:"coLocatedWithAPIServer,omitempty"`
	CoLocatedWithEtcd     bool     `json:"coLocatedWithEtcd,omitempty"`
	CoLocatedOtherChamber []string `json:"coLocatedOtherChambers,omitempty"`
	Warnings              []string `json:"warnings,omitempty"`
}

func activePodNodeByComponent(pods []corev1.Pod) map[string]string {
	out := make(map[string]string)
	for i := range pods {
		p := &pods[i]
		if p.DeletionTimestamp != nil || p.Spec.NodeName == "" {
			continue
		}
		if p.Status.Phase == corev1.PodFailed || p.Status.Phase == corev1.PodSucceeded {
			continue
		}
		comp := strings.TrimSpace(p.Labels["app.kubernetes.io/component"])
		if comp == "" {
			continue
		}
		// Prefer Ready/Running pods when a rollout leaves a second pod briefly visible.
		if prev, exists := out[comp]; exists && prev != "" {
			if p.Status.Phase != corev1.PodRunning || !schema.HasPodConditionTrue(p.Status.Conditions, corev1.PodReady) {
				continue
			}
		}
		out[comp] = p.Spec.NodeName
	}
	return out
}

// CheckChamberPodPlacement inspects host-cluster Pod placement for chamberNamespace and
// best-effort checks across all chamber namespaces for co-located kueue-controller-manager pods.
func CheckChamberPodPlacement(ctx context.Context, host *k8sclient.HostClient, chamberNamespace string) (*ChamberPlacementReport, error) {
	if host == nil {
		return nil, fmt.Errorf("host client must not be nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	ns := strings.TrimSpace(chamberNamespace)
	if ns == "" {
		return nil, fmt.Errorf("chamber namespace must not be empty")
	}

	reqCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	podList, err := host.ListPods(reqCtx, ns, "")
	if err != nil {
		return nil, err
	}
	nodesByComp := activePodNodeByComponent(podList.Items)
	rep := &ChamberPlacementReport{
		ChamberNamespace:      ns,
		KueueNode:             nodesByComp["kueue-controller-manager"],
		APIServerNode:         nodesByComp["kube-apiserver"],
		EtcdNode:              nodesByComp["etcd"],
		ControllerManagerNode: nodesByComp["kube-controller-manager"],
		SchedulerNode:         nodesByComp["kube-scheduler"],
	}

	if rep.KueueNode != "" {
		if rep.APIServerNode != "" && rep.KueueNode == rep.APIServerNode {
			rep.CoLocatedWithAPI = true
			rep.Warnings = append(rep.Warnings, fmt.Sprintf(
				"Host-node co-location in chamber '%s': kueue-controller-manager and kwok-kube-apiserver share node %q (may skew GC pauses and replay CPU).",
				ns, rep.KueueNode,
			))
		}
		if rep.EtcdNode != "" && rep.KueueNode == rep.EtcdNode {
			rep.CoLocatedWithEtcd = true
			rep.Warnings = append(rep.Warnings, fmt.Sprintf(
				"Host-node co-location in chamber '%s': kueue-controller-manager and kwok-etcd share node %q (may skew GC pauses and replay CPU).",
				ns, rep.KueueNode,
			))
		}

		// Best-effort cluster-wide check for parallel chambers sharing the same host node.
		// Gracefully ignored if running with namespace-scoped RBAC (e.g. in-cluster worker).
		allCtx, allCancel := context.WithTimeout(ctx, 10*time.Second)
		allKueuePods, allErr := host.ListPods(allCtx, metav1.NamespaceAll, "app.kubernetes.io/component=kueue-controller-manager,app.kubernetes.io/part-of=kueue-optimizer")
		allCancel()
		if allErr == nil && allKueuePods != nil {
			otherSet := make(map[string]bool)
			for i := range allKueuePods.Items {
				p := &allKueuePods.Items[i]
				if p.Namespace == "" || p.Namespace == ns || p.DeletionTimestamp != nil {
					continue
				}
				if p.Status.Phase == corev1.PodFailed || p.Status.Phase == corev1.PodSucceeded {
					continue
				}
				if p.Spec.NodeName == rep.KueueNode {
					otherSet[p.Namespace] = true
				}
			}
			if len(otherSet) > 0 {
				rep.CoLocatedOtherChamber = schema.SortedKeys(otherSet)
				slices.Sort(rep.CoLocatedOtherChamber)
				rep.Warnings = append(rep.Warnings, fmt.Sprintf(
					"Host-node co-location across chambers: kueue-controller-manager in '%s' shares node %q with chamber(s) [%s] (may skew parallel A/B benchmark timings).",
					ns, rep.KueueNode, strings.Join(rep.CoLocatedOtherChamber, ", "),
				))
			}
		}
	}
	return rep, nil
}

// CheckPodPlacement runs CheckChamberPodPlacement for this ChamberManager.
func (m *ChamberManager) CheckPodPlacement(ctx context.Context) (*ChamberPlacementReport, error) {
	host, err := m.EnsureHostClient()
	if err != nil {
		return nil, err
	}
	return CheckChamberPodPlacement(ctx, host, m.ChamberNamespace)
}
