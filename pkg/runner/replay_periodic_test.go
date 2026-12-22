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
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func makeJobScheduledWorkflow(seq int, name string, targetWallOffsetSec float64) ScheduledWorkflow {
	manifest := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "Job",
		"metadata": map[string]any{
			"name":      name,
			"namespace": "default",
		},
	}}
	return ScheduledWorkflow{
		Seq:                 seq,
		Namespace:           "default",
		ObjectKind:          "Job",
		Name:                name,
		LocalQueueName:      "lq-a",
		TargetWallOffsetSec: targetWallOffsetSec,
		RawOffsetSec:        targetWallOffsetSec,
		PodCount:            1,
		Manifest:            manifest,
	}
}

func makeJobScheduledDeletion(seq int, name string, targetWallOffsetSec float64) ScheduledWorkflowDeletion {
	return ScheduledWorkflowDeletion{
		Seq:                 seq,
		Namespace:           "default",
		ObjectKind:          "Job",
		ManifestKind:        "Job",
		ManifestAPIVersion:  "batch/v1",
		Name:                name,
		AppliedName:         name,
		TargetWallOffsetSec: targetWallOffsetSec,
		RawOffsetSec:        targetWallOffsetSec,
		DeleteReason:        "cancelled",
	}
}

func makeHealthyChamberPods(ns string) []runtime.Object {
	var objs []runtime.Object
	for comp, deploy := range schema.ChamberCoreHealthComponents {
		objs = append(objs, &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      deploy + "-abc",
				Namespace: ns,
				UID:       types.UID("uid-" + comp),
				Labels:    map[string]string{"app.kubernetes.io/component": comp},
			},
			Status: corev1.PodStatus{
				Phase: corev1.PodRunning,
				Conditions: []corev1.PodCondition{
					{Type: corev1.PodReady, Status: corev1.ConditionTrue},
				},
				ContainerStatuses: []corev1.ContainerStatus{{Name: "c", Ready: true, RestartCount: 0}},
			},
		})
	}
	return objs
}

func TestReplayPeriodicHealthCheckRunsDuringSustainedBacklog(t *testing.T) {
	const ns = "chamber-periodic-health"
	cs := fake.NewClientset(makeHealthyChamberPods(ns)...)
	host := k8sclient.NewHostClientFromClients(nil, cs, nil)

	var deleted atomic.Int32
	client, _ := newMockChamberClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/jobs/"):
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"kind":"Status","status":"Failure","reason":"NotFound","code":404}`))
		case r.Method == http.MethodDelete && strings.Contains(r.URL.Path, "/jobs/"):
			n := deleted.Add(1)
			if n == 2 {
				etcdPod, err := cs.CoreV1().Pods(ns).Get(context.Background(), "kwok-etcd-abc", metav1.GetOptions{})
				if err == nil {
					etcdPod.UID = types.UID("uid-etcd-replaced")
					_, _ = cs.CoreV1().Pods(ns).Update(context.Background(), etcdPod, metav1.UpdateOptions{})
				}
			}
			// Keep each deletion slow enough so the replay loop remains backlogged past the 1s health interval.
			time.Sleep(200 * time.Millisecond)
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Success"}`))
		default:
			_, _ = w.Write([]byte(`{"items":[]}`))
		}
	})

	mgr, err := chamber.NewChamberManager(chamber.ChamberOptions{
		ChamberNamespace: ns,
		HostClient:       host,
		ChamberClient:    client,
	})
	if err != nil {
		t.Fatalf("NewChamberManager: %v", err)
	}
	defer mgr.Close()

	// Deletions execute one per loop iteration (before_recreate prevents burst batching), sustaining a backlog across early continues.
	const totalDels = 12
	dels := make([]ScheduledWorkflowDeletion, 0, totalDels)
	for i := range totalDels {
		d := makeJobScheduledDeletion(i+1, fmt.Sprintf("job-%d", i), -float64(totalDels-i))
		d.DeleteReason = "before_recreate"
		dels = append(dels, d)
	}

	res, err := RunScenarioReplay(context.Background(), mgr, &ScenarioBundle{
		WorkloadNamespaces:         []string{"default"},
		ScheduledWorkflowDeletions: dels,
	}, ReplayOptions{
		Speedup:                 1,
		CheckControlPlaneHealth: true,
		HealthCheckIntervalSec:  1.0,
		StatusIntervalSec:       60.0,
		WaitForCompletion:       false,
	})
	if err != nil {
		t.Fatalf("RunScenarioReplay: %v", err)
	}
	if res.StopReason != StopReasonControlPlaneUnhealthy {
		t.Fatalf("StopReason = %q, want %q (deleted=%d/%d)", res.StopReason, StopReasonControlPlaneUnhealthy, deleted.Load(), totalDels)
	}
	if got := deleted.Load(); got >= totalDels {
		t.Fatalf("expected health check to stop replay mid-backlog before all %d deletions ran, got %d", totalDels, got)
	}
}

func TestReplayPeriodicStatusAndT0ResubmitRunDuringBacklog(t *testing.T) {
	var deletedJobs atomic.Int32
	var resubmittedAt atomic.Int32
	resubmittedAt.Store(-1)

	client, _ := newMockChamberClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPatch && strings.Contains(r.URL.Path, "/jobs/resub-t0"):
			resubmittedAt.Store(deletedJobs.Load())
			_, _ = w.Write([]byte(`{"apiVersion":"batch/v1","kind":"Job"}`))
		case r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/jobs/"):
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"kind":"Status","status":"Failure","reason":"NotFound","code":404}`))
		case r.Method == http.MethodDelete && strings.Contains(r.URL.Path, "/jobs/"):
			deletedJobs.Add(1)
			time.Sleep(40 * time.Millisecond)
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Success"}`))
		case r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/workloads"):
			_ = json.NewEncoder(w).Encode(&kueuev1beta2.WorkloadList{
				Items: []kueuev1beta2.Workload{{
					ObjectMeta: metav1.ObjectMeta{Name: "t0-wl", Namespace: "default"},
					Status: kueuev1beta2.WorkloadStatus{
						Conditions: []metav1.Condition{{
							Type:   kueuev1beta2.WorkloadEvicted,
							Status: metav1.ConditionTrue,
						}},
					},
				}},
			})
		default:
			_, _ = w.Write([]byte(`{"items":[]}`))
		}
	})

	mgr, err := chamber.NewChamberManager(chamber.ChamberOptions{
		ChamberNamespace: "chamber-periodic-status",
		ChamberClient:    client,
	})
	if err != nil {
		t.Fatalf("NewChamberManager: %v", err)
	}
	defer mgr.Close()

	const totalDels = 10
	dels := make([]ScheduledWorkflowDeletion, 0, totalDels)
	for i := range totalDels {
		d := makeJobScheduledDeletion(i+1, fmt.Sprintf("job-%d", i), -float64(totalDels-i))
		d.DeleteReason = "before_recreate"
		dels = append(dels, d)
	}
	resubItem := makeJobScheduledWorkflow(999, "resub-t0", 0)
	var outBuf bytes.Buffer

	_, err = RunScenarioReplay(context.Background(), mgr, &ScenarioBundle{
		WorkloadNamespaces:         []string{"default"},
		ScheduledWorkflowDeletions: dels,
		InitialWorkloads: []InitialWorkloadPodGroup{{
			Namespace:    "default",
			WorkloadName: "t0-wl",
			ResubmitItem: &resubItem,
		}},
	}, ReplayOptions{
		Speedup:           1,
		StatusIntervalSec: 0.08,
		WaitForCompletion: false,
		Out:               &outBuf,
	})
	if err != nil {
		t.Fatalf("RunScenarioReplay: %v", err)
	}
	if rAt := resubmittedAt.Load(); rAt < 0 || rAt >= totalDels {
		t.Fatalf("expected evicted t0 workload resubmitted during backlog (0..%d), got at delete count %d", totalDels-1, rAt)
	}
	if lines := strings.Count(outBuf.String(), "| submitted="); lines < 2 {
		t.Fatalf("expected multiple status lines printed during backlog, got %d:\n%s", lines, outBuf.String())
	}
}

func TestMultiKueuePeriodicObserveRunsDuringBacklog(t *testing.T) {
	var deleted atomic.Int32
	client, _ := newMockChamberClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodDelete && strings.Contains(r.URL.Path, "/jobs/"):
			deleted.Add(1)
			time.Sleep(45 * time.Millisecond)
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Success"}`))
		default:
			_, _ = w.Write([]byte(`{"items":[]}`))
		}
	})

	mgrCM, err := chamber.NewChamberManager(chamber.ChamberOptions{
		ChamberNamespace: "mk-mgr-periodic",
		ChamberClient:    client,
	})
	if err != nil {
		t.Fatalf("NewChamberManager: %v", err)
	}
	defer mgrCM.Close()

	fed := &chamber.MultiKueueFederation{
		Topology: &chamber.MultiKueueTopology{
			WorkloadNamespace: "default",
		},
		Manager: mgrCM,
		Workers: map[string]*chamber.ChamberManager{},
	}

	const totalDels = 8
	dels := make([]ScheduledWorkflowDeletion, 0, totalDels)
	for i := range totalDels {
		dels = append(dels, makeJobScheduledDeletion(i+1, fmt.Sprintf("mk-job-%d", i), -float64(totalDels-i)))
	}
	var mu sync.Mutex
	var outBuf bytes.Buffer
	syncOut := &lockedBuffer{mu: &mu, buf: &outBuf}

	_, _, err = RunMultiKueueScenarioReplay(context.Background(), fed, &MultiKueueScenarioBundle{
		Management: &ScenarioBundle{
			WorkloadNamespaces:         []string{"default"},
			ScheduledWorkflowDeletions: dels,
		},
	}, MultiKueueReplayOptions{
		Speedup:           1,
		StatusIntervalSec: 0.08,
		WaitForCompletion: false,
		Out:               syncOut,
		ErrOut:            syncOut,
	})
	if err != nil {
		t.Fatalf("RunMultiKueueScenarioReplay: %v", err)
	}
	if got := deleted.Load(); got != totalDels {
		t.Fatalf("deleted = %d, want %d", got, totalDels)
	}
	mu.Lock()
	outStr := outBuf.String()
	mu.Unlock()
	if got := strings.Count(outStr, "| Mgr adm="); got < 2 {
		t.Fatalf("expected periodic status lines during MultiKueue backlog, got %d:\n%s", got, outStr)
	}
}

func TestReplaySlowPollDoesNotStarveBacklogDispatch(t *testing.T) {
	var deletedWorkloads atomic.Int32
	var workloadListCount atomic.Int32

	client, _ := newMockChamberClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPatch && strings.Contains(r.URL.Path, "/jobs/"):
			_, _ = w.Write([]byte(`{"apiVersion":"batch/v1","kind":"Job"}`))
		case r.Method == http.MethodDelete && strings.Contains(r.URL.Path, "/workloads/"):
			deletedWorkloads.Add(1)
			time.Sleep(15 * time.Millisecond)
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Success"}`))
		case r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/workloads"):
			workloadListCount.Add(1)
			// Poll slower than StatusIntervalSec (50ms) to ensure backlog dispatch is not starved.
			time.Sleep(120 * time.Millisecond)
			_ = json.NewEncoder(w).Encode(&kueuev1beta2.WorkloadList{
				Items: []kueuev1beta2.Workload{{
					ObjectMeta: metav1.ObjectMeta{Name: "t0-wl", Namespace: "default"},
					Status: kueuev1beta2.WorkloadStatus{
						Conditions: []metav1.Condition{{
							Type:   kueuev1beta2.WorkloadAdmitted,
							Status: metav1.ConditionTrue,
						}},
					},
				}},
			})
		default:
			_, _ = w.Write([]byte(`{"items":[]}`))
		}
	})

	mgr, err := chamber.NewChamberManager(chamber.ChamberOptions{
		ChamberNamespace: "chamber-slow-poll",
		ChamberClient:    client,
	})
	if err != nil {
		t.Fatalf("NewChamberManager: %v", err)
	}
	defer mgr.Close()

	const totalDels = 16
	dels := make([]ScheduledWorkflowDeletion, 0, totalDels)
	for i := range totalDels {
		d := makeJobScheduledDeletion(i+1, fmt.Sprintf("slow-wl-%d", i), -float64(totalDels-i))
		d.InitialWorkloadName = fmt.Sprintf("init-wl-%d", i)
		d.DeleteReason = "before_recreate"
		dels = append(dels, d)
	}
	resubItem := makeJobScheduledWorkflow(999, "resub-t0", 0)
	var outBuf bytes.Buffer

	_, err = RunScenarioReplay(context.Background(), mgr, &ScenarioBundle{
		WorkloadNamespaces:         []string{"default"},
		ScheduledWorkflowDeletions: dels,
		InitialWorkloads: []InitialWorkloadPodGroup{{
			Namespace:    "default",
			WorkloadName: "t0-wl",
			ResubmitItem: &resubItem,
		}},
	}, ReplayOptions{
		Speedup:           1,
		StatusIntervalSec: 0.05,
		WaitForCompletion: false,
		Out:               &outBuf,
	})
	if err != nil {
		t.Fatalf("RunScenarioReplay: %v", err)
	}
	if got := deletedWorkloads.Load(); got != totalDels {
		t.Fatalf("deletedWorkloads = %d, want %d", got, totalDels)
	}
	if got := workloadListCount.Load(); got < 2 || got >= 8 {
		t.Fatalf("expected slow poll cooldown to run during backlog without polling every iteration (workloadListCount=%d, want 2..7)", got)
	}
}

type lockedBuffer struct {
	mu  *sync.Mutex
	buf *bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}
