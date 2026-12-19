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
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
)

func TestCheckChamberPodPlacementDetectsCoLocation(t *testing.T) {
	makePod := func(ns, name, comp, node string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: ns,
				Labels: map[string]string{
					"app.kubernetes.io/component": comp,
					"app.kubernetes.io/part-of":   "kueue-optimizer",
				},
			},
			Spec: corev1.PodSpec{NodeName: node},
			Status: corev1.PodStatus{
				Phase: corev1.PodRunning,
				Conditions: []corev1.PodCondition{
					{Type: corev1.PodReady, Status: corev1.ConditionTrue},
				},
			},
		}
	}

	// Case 1: Co-located kueue + apiserver + etcd + another chamber's kueue on node-a.
	cs := fake.NewSimpleClientset(
		makePod("chamber-a", "kueue-1", "kueue-controller-manager", "node-a"),
		makePod("chamber-a", "api-1", "kube-apiserver", "node-a"),
		makePod("chamber-a", "etcd-1", "etcd", "node-a"),
		makePod("chamber-b", "kueue-2", "kueue-controller-manager", "node-a"),
	)
	host := k8sclient.NewHostClientFromClients(nil, cs, nil)
	rep, err := CheckChamberPodPlacement(context.Background(), host, "chamber-a")
	if err != nil {
		t.Fatalf("CheckChamberPodPlacement: %v", err)
	}
	if !rep.CoLocatedWithAPI || !rep.CoLocatedWithEtcd {
		t.Errorf("expected CoLocatedWithAPI and CoLocatedWithEtcd true, got %+v", rep)
	}
	if len(rep.CoLocatedOtherChamber) != 1 || rep.CoLocatedOtherChamber[0] != "chamber-b" {
		t.Errorf("expected CoLocatedOtherChamber=[chamber-b], got %v", rep.CoLocatedOtherChamber)
	}
	if len(rep.Warnings) != 3 {
		t.Errorf("expected 3 warnings, got %d: %v", len(rep.Warnings), rep.Warnings)
	}

	// Case 2: Fully spread across separate host nodes -> zero warnings.
	csClean := fake.NewSimpleClientset(
		makePod("chamber-a", "kueue-1", "kueue-controller-manager", "node-a"),
		makePod("chamber-a", "api-1", "kube-apiserver", "node-b"),
		makePod("chamber-a", "etcd-1", "etcd", "node-c"),
		makePod("chamber-b", "kueue-2", "kueue-controller-manager", "node-d"),
	)
	hostClean := k8sclient.NewHostClientFromClients(nil, csClean, nil)
	repClean, err := CheckChamberPodPlacement(context.Background(), hostClean, "chamber-a")
	if err != nil {
		t.Fatalf("CheckChamberPodPlacement(clean): %v", err)
	}
	if repClean.CoLocatedWithAPI || repClean.CoLocatedWithEtcd || len(repClean.CoLocatedOtherChamber) != 0 || len(repClean.Warnings) != 0 {
		t.Errorf("expected zero co-location warnings on spread nodes, got %+v", repClean)
	}
	if !strings.EqualFold(repClean.KueueNode, "node-a") || !strings.EqualFold(repClean.APIServerNode, "node-b") || !strings.EqualFold(repClean.EtcdNode, "node-c") {
		t.Errorf("unexpected node map: %+v", repClean)
	}

	// Case 3: Single-pod chamber on its own node -> zero intra-chamber warnings.
	csSPClean := fake.NewSimpleClientset(
		makePod("chamber-sp-a", "kwok-chamber-1", "chamber", "node-a"),
		makePod("chamber-sp-b", "kwok-chamber-2", "chamber", "node-b"),
	)
	repSPClean, err := CheckChamberPodPlacement(context.Background(), k8sclient.NewHostClientFromClients(nil, csSPClean, nil), "chamber-sp-a")
	if err != nil {
		t.Fatalf("CheckChamberPodPlacement(single-pod clean): %v", err)
	}
	if !repSPClean.SinglePod || repSPClean.CoLocatedWithAPI || repSPClean.CoLocatedWithEtcd || len(repSPClean.Warnings) != 0 {
		t.Errorf("expected SinglePod=true with 0 warnings, got %+v", repSPClean)
	}
	if repSPClean.KueueNode != "node-a" || repSPClean.APIServerNode != "node-a" || repSPClean.EtcdNode != "node-a" {
		t.Errorf("unexpected single-pod node fields: %+v", repSPClean)
	}

	// Case 4: Two single-pod chambers sharing the same host node -> cross-chamber warning only.
	csSPShared := fake.NewSimpleClientset(
		makePod("chamber-sp-a", "kwok-chamber-1", "chamber", "node-a"),
		makePod("chamber-sp-b", "kwok-chamber-2", "chamber", "node-a"),
	)
	repSPShared, err := CheckChamberPodPlacement(context.Background(), k8sclient.NewHostClientFromClients(nil, csSPShared, nil), "chamber-sp-a")
	if err != nil {
		t.Fatalf("CheckChamberPodPlacement(single-pod shared): %v", err)
	}
	if !repSPShared.SinglePod || len(repSPShared.CoLocatedOtherChamber) != 1 || repSPShared.CoLocatedOtherChamber[0] != "chamber-sp-b" || len(repSPShared.Warnings) != 1 {
		t.Errorf("expected 1 cross-chamber warning for shared single-pod node, got %+v", repSPShared)
	}
}
