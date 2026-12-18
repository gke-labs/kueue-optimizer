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
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/rest"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func TestScrapeIntervalAndNoCleanupExplicitFlags(t *testing.T) {
	// 1. PROMETHEUS_SCRAPE_INTERVAL env must be respected when environ == nil.
	t.Setenv(ScrapeIntervalEnv, "15s")
	if !ScrapeIntervalExplicitlySet(nil, nil) {
		t.Fatalf("ScrapeIntervalExplicitlySet(nil, nil) = false when %s=15s", ScrapeIntervalEnv)
	}
	t.Setenv(ScrapeIntervalEnv, "")

	// 2. opts.ScrapeIntervalExplicit must suppress auto-shortening even when RawArgv is empty.
	opts := DefaultTestrunnerOptions()
	opts.ScrapeInterval = "10s"
	opts.ScrapeIntervalExplicit = true
	chosen, autoPlanned := resolveAutoScrapeInterval(opts, func() float64 { return 30.0 })
	if chosen != "10s" || autoPlanned != nil {
		t.Fatalf("resolveAutoScrapeInterval with ScrapeIntervalExplicit=true got (%q, %v), want (10s, nil)", chosen, autoPlanned)
	}

	// 3. opts.NoCleanupExplicit + CleanupAfter must fail even when RawArgv is empty.
	valOpts := DefaultTestrunnerOptions()
	valOpts.CleanupAfter = true
	valOpts.NoCleanupExplicit = true
	valOpts.NoCleanup = false
	if err := ValidateTestrunnerFlags(valOpts, false); err == nil {
		t.Fatalf("expected error when CleanupAfter=true and NoCleanupExplicit=true")
	}

	// 4. --metrics-json-out is allowed on single-cluster scenarios.
	jsonOpts := DefaultTestrunnerOptions()
	jsonOpts.MetricsJSONOut = "/tmp/single-metrics.json"
	if err := ValidateTestrunnerFlags(jsonOpts, false); err != nil {
		t.Fatalf("expected --metrics-json-out accepted for single-cluster scenarios, got: %v", err)
	}
}

func TestLeaderWorkerSetMultiReplicaExpansionAndNeutralPrioritySynthesis(t *testing.T) {
	dir := t.TempDir()
	writeJSONLFile(t, filepath.Join(dir, "infra.json"), []any{
		map[string]any{
			"timestamp": "2026-01-01T00:00:00Z", "eventType": "New",
			"payload": map[string]any{
				"apiVersion": "v1", "kind": "Node",
				"metadata": map[string]any{"name": "n0"},
				"status":   map[string]any{"allocatable": map[string]any{"cpu": "64", "memory": "128Gi", "pods": "110"}},
			},
		},
		map[string]any{
			"timestamp": "2026-01-01T00:00:00Z", "eventType": "New",
			"payload": map[string]any{
				"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "ClusterQueue",
				"metadata": map[string]any{"name": "cq"},
				"spec":     map[string]any{"queueingStrategy": "StrictFIFO"},
			},
		},
		map[string]any{
			"timestamp": "2026-01-01T00:00:00Z", "eventType": "New",
			"payload": map[string]any{
				"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "LocalQueue",
				"metadata": map[string]any{"name": "lq", "namespace": "default"},
				"spec":     map[string]any{"clusterQueue": "cq"},
			},
		},
	})
	writeJSONLFile(t, filepath.Join(dir, "workflows.json"), []any{
		map[string]any{
			"timestamp": "2026-01-01T00:00:05Z", "eventType": "New", "workloadState": "NotAdmitted",
			"payload": map[string]any{
				"name":       "serve-lws",
				"namespace":  "default",
				"objectKind": "LeaderWorkerSet",
				"object": map[string]any{
					"apiVersion": "leaderworkerset.x-k8s.io/v1",
					"kind":       "LeaderWorkerSet",
					"metadata": map[string]any{
						"name": "serve-lws", "namespace": "default",
						"labels": map[string]any{
							"kueue.x-k8s.io/queue-name":     "lq",
							"kueue.x-k8s.io/priority-class": "undeclared-prio-a",
						},
					},
					"spec": map[string]any{
						"replicas": 3,
						"leaderWorkerTemplate": map[string]any{
							"size": 2,
							"leaderTemplate": map[string]any{
								"spec": map[string]any{"containers": []any{map[string]any{"name": "l", "resources": map[string]any{"requests": map[string]any{"cpu": "1"}}}}},
							},
							"workerTemplate": map[string]any{
								"spec": map[string]any{"containers": []any{map[string]any{"name": "w", "resources": map[string]any{"requests": map[string]any{"cpu": "1"}}}}},
							},
						},
					},
				},
			},
		},
		// Follow-up Jobs at seq #1 and #2: LWS expansion MUST NOT collide with their Seq values,
		// and omitted Job parallelism with completions=10 must default to parallelism=1 (10 waves).
		map[string]any{
			"timestamp": "2026-01-01T00:00:06Z", "eventType": "New", "workloadState": "NotAdmitted",
			"payload": map[string]any{
				"name":       "seq-job-1",
				"namespace":  "default",
				"objectKind": "Job",
				"object": map[string]any{
					"apiVersion": "batch/v1",
					"kind":       "Job",
					"metadata": map[string]any{
						"name": "seq-job-1", "namespace": "default",
						"labels": map[string]any{"kueue.x-k8s.io/queue-name": "lq"},
					},
					"spec": map[string]any{
						"completions": 10,
						"template": map[string]any{
							"spec": map[string]any{
								"priorityClassName": "undeclared-k8s-pc",
								"containers":        []any{map[string]any{"name": "c", "resources": map[string]any{"requests": map[string]any{"cpu": "1"}}}},
							},
						},
					},
				},
			},
		},
		map[string]any{
			"timestamp": "2026-01-01T00:00:07Z", "eventType": "New", "workloadState": "NotAdmitted",
			"payload": map[string]any{
				"name":       "seq-job-2",
				"namespace":  "default",
				"objectKind": "Job",
				"object": map[string]any{
					"apiVersion": "batch/v1",
					"kind":       "Job",
					"metadata": map[string]any{
						"name": "seq-job-2", "namespace": "default",
						"labels": map[string]any{"kueue.x-k8s.io/queue-name": "lq"},
					},
					"spec": map[string]any{
						"parallelism": 1,
						"completions": 1,
						"template": map[string]any{
							"spec": map[string]any{"containers": []any{map[string]any{"name": "c", "resources": map[string]any{"requests": map[string]any{"cpu": "1"}}}}},
						},
					},
				},
			},
		},
		map[string]any{
			"timestamp": "2026-01-01T00:00:30Z", "eventType": "Deleted",
			"payload": map[string]any{
				"name":       "serve-lws",
				"namespace":  "default",
				"objectKind": "LeaderWorkerSet",
				"object": map[string]any{
					"apiVersion": "leaderworkerset.x-k8s.io/v1",
					"kind":       "LeaderWorkerSet",
					"metadata":   map[string]any{"name": "serve-lws", "namespace": "default"},
				},
			},
		},
	})
	writeJSONLFile(t, filepath.Join(dir, "execution-time.json"), nil)

	bundle, err := LoadScenarioBundle(LoadScenarioOptions{ScenarioDir: dir, Speedup: 1.0, DefaultExecSec: 100.0})
	if err != nil {
		t.Fatalf("LoadScenarioBundle: %v", err)
	}
	// 3 independent per-replica JobSets for LWS + 2 follow-up Jobs = 5 total with unique Seqs.
	if len(bundle.ScheduledWorkflows) != 5 {
		t.Fatalf("expected 5 scheduled workflows (3 LWS replicas + 2 Jobs), got %d", len(bundle.ScheduledWorkflows))
	}
	seenSeq := map[int]string{}
	lwsCount := 0
	foundWaveJob := false
	for _, sw := range bundle.ScheduledWorkflows {
		if prev, dup := seenSeq[sw.Seq]; dup {
			t.Fatalf("Seq collision %d between %q and %q", sw.Seq, prev, sw.Name)
		}
		seenSeq[sw.Seq] = sw.Name
		if sw.ObjectKind == "LeaderWorkerSet" {
			lwsCount++
			if sw.OwnerName() != "serve-lws" {
				t.Errorf("LWS replica %q OwnerName() = %q, want serve-lws", sw.Name, sw.OwnerName())
			}
			if sw.PodCount != 2 {
				t.Errorf("replica %q PodCount = %d, want 2", sw.Name, sw.PodCount)
			}
			for _, rawRJ := range schema.AsSlice(schema.AsMap(sw.Manifest.Object["spec"])["replicatedJobs"]) {
				if rep := schema.ParseIntOr(schema.AsMap(rawRJ)["replicas"], -1); rep != 1 {
					t.Errorf("replica %q replicatedJob replicas = %d, want 1", sw.Name, rep)
				}
			}
		}
		if sw.Name == "seq-job-1" {
			foundWaveJob = true
			if sw.PodCount != 1 {
				t.Errorf("omitted-parallelism Job PodCount = %d, want 1 (not completions=10)", sw.PodCount)
			}
			mAnn := sw.Manifest.GetAnnotations()
			if gotWaves := mAnn["kueue-optimizer.gke.io/pod-waves"]; gotWaves != "10" {
				t.Errorf("omitted-parallelism Job pod-waves = %q, want 10", gotWaves)
			}
			if gotExec := mAnn["kueue-optimizer.gke.io/pod-execution-time-seconds"]; gotExec != "10" {
				t.Errorf("omitted-parallelism Job per-wave pod-execution-time-seconds = %q, want 10 (100s / 10 waves)", gotExec)
			}
		}
	}
	if lwsCount != 3 || !foundWaveJob {
		t.Fatalf("expected 3 LWS replicas and seq-job-1, got lws=%d foundWaveJob=%v", lwsCount, foundWaveJob)
	}
	if len(bundle.ScheduledWorkflowDeletions) != 3 {
		t.Fatalf("expected 3 matching deletions for LWS replicas=3, got %d", len(bundle.ScheduledWorkflowDeletions))
	}

	// Both undeclared WorkloadPriorityClass and K8s PriorityClass must be synthesized at neutral priority 0.
	foundWPC := false
	foundK8sPC := false
	for _, doc := range bundle.PrereqAndQueueDocs {
		switch typed := doc.(type) {
		case *kueuev1beta2.WorkloadPriorityClass:
			if typed.Name == "undeclared-prio-a" {
				foundWPC = true
				if typed.Value != 0 {
					t.Fatalf("synthesized WorkloadPriorityClass value = %d, want neutral 0", typed.Value)
				}
			}
		case *schedulingv1.PriorityClass:
			if typed.Name == "undeclared-k8s-pc" {
				foundK8sPC = true
				if typed.Value != 0 {
					t.Fatalf("synthesized PriorityClass value = %d, want neutral 0", typed.Value)
				}
			}
		}
	}
	if !foundWPC || !foundK8sPC {
		t.Fatalf("expected synthesized WorkloadPriorityClass (%v) and PriorityClass (%v)", foundWPC, foundK8sPC)
	}
}

func TestServingWorkloadDisappearanceRecordedAsGarbageCollectedNotPreempted(t *testing.T) {
	mgr, err := chamber.NewChamberManager(chamber.ChamberOptions{ChamberNamespace: "serving-gc-test"})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	bundle := &ScenarioBundle{
		WorkloadNamespaces:       []string{"default"},
		PrimaryWorkloadNamespace: "default",
		ScheduledWorkflows: []ScheduledWorkflow{
			{Namespace: "default", ObjectKind: "Deployment", Name: "web", Manifest: &unstructured.Unstructured{Object: map[string]any{"kind": "Deployment", "metadata": map[string]any{"name": "web", "namespace": "default"}}}},
		},
	}
	s := newSingleClusterReplayState(mgr, bundle, ReplayOptions{Speedup: 1.0})
	wk := [2]string{"default", "deployment-web-abc"}
	s.liveServingWLs[wk] = liveServingEntry{
		DeploymentName: "web",
		Doc: &kueuev1beta2.Workload{
			TypeMeta:   metav1.TypeMeta{APIVersion: "kueue.x-k8s.io/v1beta2", Kind: "Workload"},
			ObjectMeta: metav1.ObjectMeta{Name: wk[1], Namespace: wk[0]},
			Status: kueuev1beta2.WorkloadStatus{
				Conditions: []metav1.Condition{
					{Type: "Admitted", Status: metav1.ConditionTrue, Reason: "Admitted"},
				},
			},
		},
	}

	// Sync with empty live workload list (workload vanished unexpectedly without clean scale-down or node failure).
	s.syncServingWorkloads(context.Background(), nil, []*kueuev1beta2.Workload{}, nil)

	retDoc, ok := s.retiredServingWorkloads[wk]
	if !ok {
		t.Fatalf("expected disappeared serving workload recorded in retiredServingWorkloads")
	}
	if schema.HasMetaConditionTrue(retDoc.Status.Conditions, "Evicted") {
		t.Fatalf("disappeared serving workload must NOT fabricate Evicted=True/Preempted: %+v", retDoc)
	}
	fin := apimeta.FindStatusCondition(retDoc.Status.Conditions, "Finished")
	if fin == nil || fin.Status != metav1.ConditionTrue || fin.Reason != "GarbageCollected" {
		t.Fatalf("expected Finished=True reason=GarbageCollected, got %+v", fin)
	}
	adm := apimeta.FindStatusCondition(retDoc.Status.Conditions, "Admitted")
	if adm == nil || adm.Reason == "Unsuspended" {
		t.Fatalf("GarbageCollected must not rewrite Admitted condition to bogus Unsuspended reason: %+v", adm)
	}
}

func TestDeleteWorkflowAndChildrenUsesValidV1DeleteOptions(t *testing.T) {
	var seenDeleteAPIVer string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodDelete && strings.Contains(r.URL.Path, "/jobs/j1") {
			body, _ := io.ReadAll(r.Body)
			var obj map[string]any
			_ = json.Unmarshal(body, &obj)
			seenDeleteAPIVer = schema.AsString(obj["apiVersion"])
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Success"}`))
			return
		}
		if r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/pods") {
			_, _ = w.Write([]byte(`{"items":[]}`))
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	cc, err := k8sclient.NewChamberClientFromConfig(&rest.Config{
		Host:          srv.URL,
		ContentConfig: rest.ContentConfig{ContentType: "application/json"},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer cc.Close()

	err = DeleteWorkflowAndChildren(context.Background(), cc, ScheduledWorkflowDeletion{
		Namespace:          "default",
		Name:               "j1",
		AppliedName:        "j1",
		ObjectKind:         "Job",
		ManifestKind:       "Job",
		ManifestAPIVersion: "batch/v1",
	}, false)
	if err != nil {
		t.Fatalf("DeleteWorkflowAndChildren: %v", err)
	}
	if seenDeleteAPIVer != "v1" {
		t.Fatalf("DeleteOptions apiVersion = %q, want %q", seenDeleteAPIVer, "v1")
	}
}

func TestPass3LWSLongNameCollisionPostT0FastDeletionAndJobParallelism(t *testing.T) {
	// 1. Long multi-replica LWS name (> 45 chars) must produce distinct metadata.name per replica.
	longName := "super-long-production-leaderworkerset-inference-deployment-name-alpha"
	rawLWS := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "leaderworkerset.x-k8s.io/v1",
		"kind":       "LeaderWorkerSet",
		"metadata": map[string]any{
			"name":      longName,
			"namespace": "default",
			"labels":    map[string]any{"kueue.x-k8s.io/queue-name": "lq-a"},
		},
		"spec": map[string]any{
			"replicas": int64(3),
			"leaderWorkerTemplate": map[string]any{
				"size": int64(2),
				"workerTemplate": map[string]any{
					"spec": map[string]any{
						"containers": []any{map[string]any{"name": "w", "image": "pause"}},
					},
				},
			},
		},
	}}
	sanitized, _ := InjectPodExecutionTimeAndSanitizeWorkflow(rawLWS, SanitizeWorkflowOptions{
		ExecStr:                  "10",
		RawDurationSec:           10,
		CompressedDurationSec:    10,
		Speedup:                  1.0,
		TranslateUnsupportedCRDs: true,
		LocalQueueName:           "lq-a",
	})
	sw := ScheduledWorkflow{
		ObjectKind: "LeaderWorkerSet",
		Name:       longName,
		Namespace:  "default",
		Seq:        1,
		PodCount:   6,
		Manifest:   sanitized,
	}
	nextSeq := 2
	expanded, err := expandLeaderWorkerSetScheduledItems(sw, rawLWS, &nextSeq)
	if err != nil {
		t.Fatalf("expandLeaderWorkerSetScheduledItems: %v", err)
	}
	if len(expanded) != 3 {
		t.Fatalf("expected 3 expanded replicas, got %d", len(expanded))
	}
	seenMetaNames := map[string]bool{}
	for i, rep := range expanded {
		mName := rep.Manifest.GetName()
		maxLen := maxWorkflowNameLen(rep.Manifest, "JobSet")
		if len(mName) > maxLen || !strings.HasSuffix(mName, fmt.Sprintf("-r%d", i)) {
			t.Errorf("replica %d metadata.name = %q (len=%d, max=%d), expected suffix -r%d within maxLen", i, mName, len(mName), maxLen, i)
		}
		if seenMetaNames[mName] {
			t.Errorf("replica %d collided on metadata.name %q", i, mName)
		}
		seenMetaNames[mName] = true
	}

	// 2. post_t0_fast_admitted multi-replica LWS deletion MUST survive pruning and expand to all 3 replicas.
	scDir := t.TempDir()
	infra := []any{
		map[string]any{"timestamp": "2026-01-01T00:00:00Z", "eventType": "New", "payload": map[string]any{
			"apiVersion": "v1", "kind": "Node", "metadata": map[string]any{"name": "n1"},
			"status": map[string]any{"allocatable": map[string]any{"cpu": "64", "memory": "64Gi", "pods": "110"}},
		}},
		map[string]any{"timestamp": "2026-01-01T00:00:00Z", "eventType": "New", "payload": map[string]any{
			"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "ResourceFlavor", "metadata": map[string]any{"name": "rf"},
		}},
		map[string]any{"timestamp": "2026-01-01T00:00:00Z", "eventType": "New", "payload": map[string]any{
			"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "ClusterQueue", "metadata": map[string]any{"name": "cq"},
			"spec": map[string]any{"resourceGroups": []any{map[string]any{"coveredResources": []any{"cpu"}, "flavors": []any{map[string]any{"name": "rf", "resources": []any{map[string]any{"name": "cpu", "nominalQuota": "64"}}}}}}},
		}},
		map[string]any{"timestamp": "2026-01-01T00:00:00Z", "eventType": "New", "payload": map[string]any{
			"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "LocalQueue", "metadata": map[string]any{"name": "lq-a", "namespace": "default"},
			"spec": map[string]any{"clusterQueue": "cq"},
		}},
	}
	wfs := []any{
		map[string]any{
			"timestamp":     "2026-01-01T00:00:30Z",
			"eventType":     "New",
			"workloadState": "Admitted",
			"payload": map[string]any{
				"objectKind": "LeaderWorkerSet",
				"name":       "fast-lws",
				"namespace":  "default",
				"object": map[string]any{
					"apiVersion": "leaderworkerset.x-k8s.io/v1",
					"kind":       "LeaderWorkerSet",
					"metadata":   map[string]any{"name": "fast-lws", "namespace": "default", "creationTimestamp": "2026-01-01T00:00:25Z", "labels": map[string]any{"kueue.x-k8s.io/queue-name": "lq-a"}},
					"spec": map[string]any{
						"replicas": 3,
						"leaderWorkerTemplate": map[string]any{
							"size":           1,
							"workerTemplate": map[string]any{"spec": map[string]any{"containers": []any{map[string]any{"name": "w", "image": "pause", "resources": map[string]any{"requests": map[string]any{"cpu": "1"}}}}}},
						},
					},
				},
			},
		},
		map[string]any{
			"timestamp": "2026-01-01T00:02:00Z",
			"eventType": "Deleted",
			"payload": map[string]any{
				"objectKind": "LeaderWorkerSet",
				"name":       "fast-lws",
				"namespace":  "default",
			},
		},
	}
	execData := []any{
		map[string]any{
			"timestamp": "2026-01-01T00:02:00Z",
			"eventType": "FullExecution",
			"payload": map[string]any{
				"namespace":       "default",
				"ownerKind":       "LeaderWorkerSet",
				"ownerName":       "fast-lws",
				"workloadName":    "lws-fast-lws",
				"localQueueName":  "lq-a",
				"durationSeconds": 100.0,
			},
		},
	}
	writeJSONLFile(t, filepath.Join(scDir, "infra.json"), infra)
	writeJSONLFile(t, filepath.Join(scDir, "workflows.json"), wfs)
	writeJSONLFile(t, filepath.Join(scDir, "execution-time.json"), execData)

	skipOff := false
	bundle, err := LoadScenarioBundle(LoadScenarioOptions{ScenarioDir: scDir, Speedup: 1.0, SkipInitialOffset: &skipOff})
	if err != nil {
		t.Fatalf("LoadScenarioBundle(fast-lws): %v", err)
	}
	if len(bundle.ScheduledWorkflows) != 3 {
		t.Fatalf("expected 3 expanded post_t0_fast_admitted LWS replicas, got %d", len(bundle.ScheduledWorkflows))
	}
	if len(bundle.ScheduledWorkflowDeletions) != 3 {
		t.Fatalf("post_t0_fast_admitted LWS deletions dropped! got %d, want 3: %+v", len(bundle.ScheduledWorkflowDeletions), bundle.ScheduledWorkflowDeletions)
	}

	// 3. jobParallelismAndWaves: parallelism > completions caps at min(parallelism, completions),
	// and parallelism=0 returns totalPods=0 (never forced back to 1).
	par, comp, waves := jobParallelismAndWaves(map[string]any{"parallelism": 8, "completions": 3})
	if par != 3 || comp != 3 || waves != 1 {
		t.Errorf("jobParallelismAndWaves(p=8,c=3) = (%d,%d,%d), want (3,3,1)", par, comp, waves)
	}
	_, zeroPods := InjectPodExecutionTimeAndSanitizeWorkflow(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "Job",
		"metadata":   map[string]any{"name": "zero-job", "namespace": "default"},
		"spec": map[string]any{
			"parallelism": int64(0),
			"template":    map[string]any{"spec": map[string]any{"containers": []any{map[string]any{"name": "c", "image": "pause"}}}},
		},
	}}, SanitizeWorkflowOptions{ExecStr: "10", RawDurationSec: 10, CompressedDurationSec: 10, Speedup: 1.0})
	if zeroPods != 0 {
		t.Errorf("Job with parallelism=0 returned totalPods=%d, want 0", zeroPods)
	}

	// 4. T0-admitted multi-replica LWS splits into per-replica InitialWorkloadPodGroups with
	// single-replica ResubmitItems AND preserves its post-T0 deletion targeting all replica workloads.
	scT0 := t.TempDir()
	infraT0 := []any{
		map[string]any{"timestamp": "2026-01-01T00:00:00Z", "eventType": "New", "payload": map[string]any{
			"apiVersion": "v1", "kind": "Node", "metadata": map[string]any{"name": "n1"},
			"status": map[string]any{"allocatable": map[string]any{"cpu": "64", "memory": "64Gi", "pods": "110"}},
		}},
		map[string]any{"timestamp": "2026-01-01T00:00:00Z", "eventType": "New", "payload": map[string]any{
			"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "ResourceFlavor", "metadata": map[string]any{"name": "rf"},
		}},
		map[string]any{"timestamp": "2026-01-01T00:00:00Z", "eventType": "New", "payload": map[string]any{
			"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "ClusterQueue", "metadata": map[string]any{"name": "cq"},
			"spec": map[string]any{"resourceGroups": []any{map[string]any{"coveredResources": []any{"cpu"}, "flavors": []any{map[string]any{"name": "rf", "resources": []any{map[string]any{"name": "cpu", "nominalQuota": "64"}}}}}}},
		}},
		map[string]any{"timestamp": "2026-01-01T00:00:00Z", "eventType": "New", "payload": map[string]any{
			"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "LocalQueue", "metadata": map[string]any{"name": "lq-a", "namespace": "default"},
			"spec": map[string]any{"clusterQueue": "cq"},
		}},
		map[string]any{"timestamp": "2026-01-01T00:00:00Z", "eventType": "New", "payload": map[string]any{
			"apiVersion": "v1", "kind": "Pod", "name": "t0-lws-0", "namespace": "default", "placement": "n1",
			"labels":          map[string]any{"leaderworkerset.sigs.k8s.io/name": "t0-lws", "leaderworkerset.sigs.k8s.io/group-index": "0"},
			"resourceRequest": map[string]any{"cpu": "1"},
		}},
		map[string]any{"timestamp": "2026-01-01T00:00:00Z", "eventType": "New", "payload": map[string]any{
			"apiVersion": "v1", "kind": "Pod", "name": "t0-lws-1", "namespace": "default", "placement": "n1",
			"labels":          map[string]any{"leaderworkerset.sigs.k8s.io/name": "t0-lws", "leaderworkerset.sigs.k8s.io/group-index": "1"},
			"resourceRequest": map[string]any{"cpu": "1"},
		}},
	}
	wfsT0 := []any{
		map[string]any{
			"timestamp":     "2026-01-01T00:00:00Z",
			"eventType":     "New",
			"workloadState": "Admitted",
			"payload": map[string]any{
				"objectKind": "LeaderWorkerSet",
				"name":       "t0-lws",
				"namespace":  "default",
				"object": map[string]any{
					"apiVersion": "leaderworkerset.x-k8s.io/v1",
					"kind":       "LeaderWorkerSet",
					"metadata":   map[string]any{"name": "t0-lws", "namespace": "default", "creationTimestamp": "2025-12-31T23:59:00Z", "labels": map[string]any{"kueue.x-k8s.io/queue-name": "lq-a"}},
					"spec": map[string]any{
						"replicas": 2,
						"leaderWorkerTemplate": map[string]any{
							"size":           1,
							"workerTemplate": map[string]any{"spec": map[string]any{"containers": []any{map[string]any{"name": "w", "image": "pause", "resources": map[string]any{"requests": map[string]any{"cpu": "1"}}}}}},
						},
					},
				},
			},
		},
		map[string]any{
			"timestamp":     "2026-01-01T00:00:30Z",
			"eventType":     "Update",
			"workloadState": "NotAdmitted",
			"payload": map[string]any{
				"objectKind": "LeaderWorkerSet",
				"name":       "t0-lws",
				"namespace":  "default",
				"object": map[string]any{
					"apiVersion": "leaderworkerset.x-k8s.io/v1",
					"kind":       "LeaderWorkerSet",
					"metadata":   map[string]any{"name": "t0-lws", "namespace": "default", "labels": map[string]any{"kueue.x-k8s.io/queue-name": "lq-a"}},
					"spec": map[string]any{
						"replicas": 2,
						"leaderWorkerTemplate": map[string]any{
							"size":           1,
							"workerTemplate": map[string]any{"spec": map[string]any{"containers": []any{map[string]any{"name": "w", "image": "pause", "resources": map[string]any{"requests": map[string]any{"cpu": "1"}}}}}},
						},
					},
				},
			},
		},
		map[string]any{
			"timestamp": "2026-01-01T00:01:00Z",
			"eventType": "Deleted",
			"payload": map[string]any{
				"objectKind": "LeaderWorkerSet",
				"name":       "t0-lws",
				"namespace":  "default",
			},
		},
	}
	writeJSONLFile(t, filepath.Join(scT0, "infra.json"), infraT0)
	writeJSONLFile(t, filepath.Join(scT0, "workflows.json"), wfsT0)
	writeJSONLFile(t, filepath.Join(scT0, "execution-time.json"), nil)

	bundleT0, err := LoadScenarioBundle(LoadScenarioOptions{ScenarioDir: scT0, Speedup: 1.0, SkipInitialOffset: &skipOff})
	if err != nil {
		t.Fatalf("LoadScenarioBundle(t0-lws): %v", err)
	}
	if len(bundleT0.InitialWorkloads) != 2 {
		t.Fatalf("expected 2 per-replica T0 InitialWorkloads for replicas=2 LWS, got %d", len(bundleT0.InitialWorkloads))
	}
	for i, iwl := range bundleT0.InitialWorkloads {
		if iwl.ResubmitItem == nil {
			t.Fatalf("T0 LWS replica %d missing ResubmitItem", i)
		}
		if rjs := schema.AsSlice(schema.AsMap(iwl.ResubmitItem.Manifest.Object["spec"])["replicatedJobs"]); len(rjs) == 0 || schema.ParseIntOr(schema.AsMap(rjs[0])["replicas"], 0) != 1 {
			t.Errorf("T0 LWS replica %d ResubmitItem not single-replica: %+v", i, rjs)
		}
	}
	if len(bundleT0.ScheduledWorkflowDeletions) != 1 || len(bundleT0.ScheduledWorkflowDeletions[0].InitialWorkloadNames) != 2 {
		t.Fatalf("expected 1 T0 deletion targeting both replica InitialWorkloadNames, got %+v", bundleT0.ScheduledWorkflowDeletions)
	}
}

func TestPass4LWSSplitPodBalanceLongRawParentMultiKueueLinkDeleteDurationAndOutage(t *testing.T) {
	ctx := context.Background()
	skipOff := false

	// 1. (4c, 4d, 9-nextResubSeq, 9-validation_translate) Two long 2-replica T0 LWSs sharing a 45-char
	// prefix, each with distinct leader (1 CPU) + worker (2 CPU, size=2) templates and NO scraped pods
	// (so synthesizeMissingT0Pods runs):
	//   - Synthesized pods must be balanced per podSetName (1 leader + 1 worker per replica).
	//   - RawParentManifest.metadata.name must match ResubmitItem.Manifest.metadata.name and be
	//     collision-free across both replicas AND both long LWS owners.
	//   - All 4 ResubmitItem.Seq values must be strictly unique.
	lwsLongA := "very-long-shared-lws-prefix-for-collision-test-alpha"
	lwsLongB := "very-long-shared-lws-prefix-for-collision-test-beta"
	makeLWSObj := func(name, wlName, uid string) map[string]any {
		return map[string]any{
			"apiVersion": "leaderworkerset.x-k8s.io/v1",
			"kind":       "LeaderWorkerSet",
			"metadata": map[string]any{
				"name":              name,
				"namespace":         "default",
				"creationTimestamp": "2026-01-01T00:00:00Z",
				"labels": map[string]any{
					"kueue.x-k8s.io/queue-name":            "lq1",
					"kueue.x-k8s.io/multikueue-origin-uid": uid,
				},
				"annotations": map[string]any{
					"kueue.x-k8s.io/workload": wlName,
				},
			},
			"spec": map[string]any{
				"replicas": 2,
				"leaderWorkerTemplate": map[string]any{
					"size": 2,
					"leaderTemplate": map[string]any{
						"spec": map[string]any{
							"containers": []any{map[string]any{
								"name": "leader", "image": "pause",
								"resources": map[string]any{"requests": map[string]any{"cpu": "1"}},
							}},
						},
					},
					"workerTemplate": map[string]any{
						"spec": map[string]any{
							"containers": []any{map[string]any{
								"name": "worker", "image": "pause",
								"resources": map[string]any{"requests": map[string]any{"cpu": "2"}},
							}},
						},
					},
				},
			},
		}
	}

	scDir := t.TempDir()
	infraLines := []any{
		map[string]any{"timestamp": "2026-01-01T00:00:00Z", "eventType": "New", "payload": map[string]any{
			"apiVersion": "v1", "kind": "Node", "metadata": map[string]any{"name": "n1"},
			"status": map[string]any{"allocatable": map[string]any{"cpu": "64", "memory": "128Gi", "pods": "110"}},
		}},
		map[string]any{"timestamp": "2026-01-01T00:00:00Z", "eventType": "New", "payload": map[string]any{
			"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "ResourceFlavor", "metadata": map[string]any{"name": "rf1"},
		}},
		map[string]any{"timestamp": "2026-01-01T00:00:00Z", "eventType": "New", "payload": map[string]any{
			"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "ClusterQueue", "metadata": map[string]any{"name": "cq1"},
			"spec": map[string]any{"resourceGroups": []any{map[string]any{
				"coveredResources": []any{"cpu", "memory", "pods"},
				"flavors": []any{map[string]any{"name": "rf1", "resources": []any{
					map[string]any{"name": "cpu", "nominalQuota": "64"},
					map[string]any{"name": "memory", "nominalQuota": "128Gi"},
					map[string]any{"name": "pods", "nominalQuota": "110"},
				}}},
			}}},
		}},
		map[string]any{"timestamp": "2026-01-01T00:00:00Z", "eventType": "New", "payload": map[string]any{
			"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "LocalQueue",
			"metadata": map[string]any{"name": "lq1", "namespace": "default"},
			"spec":     map[string]any{"clusterQueue": "cq1"},
		}},
	}
	wfLines := []any{
		map[string]any{"timestamp": "2026-01-01T00:00:00Z", "eventType": "New", "workloadState": "Admitted", "payload": map[string]any{
			"objectKind": "LeaderWorkerSet", "name": lwsLongA, "namespace": "default",
			"object": makeLWSObj(lwsLongA, "wl-alpha", "uid-alpha"),
		}},
		map[string]any{"timestamp": "2026-01-01T00:00:00Z", "eventType": "New", "workloadState": "Admitted", "payload": map[string]any{
			"objectKind": "LeaderWorkerSet", "name": lwsLongB, "namespace": "default",
			"object": makeLWSObj(lwsLongB, "wl-beta", "uid-beta"),
		}},
	}
	writeJSONLFile(t, filepath.Join(scDir, "infra.json"), infraLines)
	writeJSONLFile(t, filepath.Join(scDir, "workflows.json"), wfLines)
	writeJSONLFile(t, filepath.Join(scDir, "execution-time.json"), nil)

	bundle, err := LoadScenarioBundle(LoadScenarioOptions{
		ScenarioDir:        scDir,
		Speedup:            1.0,
		SkipInitialOffset:  &skipOff,
		PreserveMultiKueue: true,
	})
	if err != nil {
		t.Fatalf("LoadScenarioBundle(pass4-lws): %v", err)
	}
	if len(bundle.InitialWorkloads) != 4 {
		t.Fatalf("expected 4 per-replica InitialWorkloads (2 LWS x 2 replicas), got %d", len(bundle.InitialWorkloads))
	}
	seenParentNames := map[string]bool{}
	seenResubSeqs := map[int]bool{}
	for _, iwl := range bundle.InitialWorkloads {
		// Each replica must have 1 leader (cpu=1) + 1 worker (cpu=2), total 2 pods.
		if len(iwl.Pods) != 2 {
			t.Fatalf("replica %q got %d pods, want 2 (1 leader + 1 worker)", iwl.OwnerName, len(iwl.Pods))
		}
		cpus := map[string]int{}
		for _, p := range iwl.Pods {
			cpus[p.ResourceRequest["cpu"]]++
		}
		if cpus["1"] != 1 || cpus["2"] != 1 {
			t.Errorf("replica %q imbalanced leader/worker pods: cpu distribution=%v, want {1:1, 2:1}", iwl.OwnerName, cpus)
		}
		if iwl.RawParentManifest == nil || iwl.ResubmitItem == nil {
			t.Fatalf("replica %q missing RawParentManifest or ResubmitItem", iwl.OwnerName)
		}
		rawName := iwl.RawParentManifest.GetName()
		resubName := iwl.ResubmitItem.Manifest.GetName()
		if rawName == "" || rawName != resubName {
			t.Errorf("replica %q RawParentManifest.name (%q) != ResubmitItem.Manifest.name (%q)", iwl.OwnerName, rawName, resubName)
		}
		if seenParentNames[rawName] {
			t.Errorf("duplicate RawParentManifest metadata.name collision: %q", rawName)
		}
		seenParentNames[rawName] = true
		if seenResubSeqs[iwl.ResubmitItem.Seq] {
			t.Errorf("duplicate ResubmitItem.Seq collision: %d", iwl.ResubmitItem.Seq)
		}
		seenResubSeqs[iwl.ResubmitItem.Seq] = true
	}

	// 2. (4a) MultiKueue linking for split T0 LWS:
	//   (a) When BOTH management and worker split into r0/r1, each replica links 1-to-1 (no cross-replica merge).
	//   (b) When worker stayed unsplit (lacked RawObj), each manager replica slices ONLY its own replica's pods!
	mgmtSplit := &ScenarioBundle{InitialWorkloads: bundle.InitialWorkloads[:2]}
	workerSplit := &ScenarioBundle{InitialWorkloads: bundle.InitialWorkloads[:2]}
	linksSplit, _, _ := matchInitialLinks(mgmtSplit, map[string]*ScenarioBundle{"w1": workerSplit}, []string{"w1"}, "mk", nil)
	if len(linksSplit) != 2 {
		t.Fatalf("expected 2 split MultiKueue links, got %d", len(linksSplit))
	}
	for _, lk := range linksSplit {
		if lk.WorkerIWL == nil || lk.WorkerIWL.OwnerName != lk.ManagerIWL.OwnerName || len(lk.WorkerIWL.Pods) != 2 {
			t.Errorf("split LWS link cross-merged replicas: mgr=%q worker=%+v", lk.ManagerIWL.OwnerName, lk.WorkerIWL)
		}
	}

	unsplitWorkerIWL := InitialWorkloadPodGroup{
		WorkloadName:        "wl-alpha",
		Namespace:           "default",
		OwnerKind:           "LeaderWorkerSet",
		OwnerName:           lwsLongA,
		ScrapedWorkloadName: "wl-alpha",
		MultiKueueOriginUID: "uid-alpha",
		Pods: []InitialPodSpec{
			{Name: "p0a", ResourceRequest: map[string]string{"cpu": "1"}, Manifest: &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{"kueue-optimizer.gke.io/original-name": lwsLongA + "-0"}}}},
			{Name: "p0b", ResourceRequest: map[string]string{"cpu": "2"}, Manifest: &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{"kueue-optimizer.gke.io/original-name": lwsLongA + "-0-1"}}}},
			{Name: "p1a", ResourceRequest: map[string]string{"cpu": "1"}, Manifest: &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{"kueue-optimizer.gke.io/original-name": lwsLongA + "-1"}}}},
			{Name: "p1b", ResourceRequest: map[string]string{"cpu": "2"}, Manifest: &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{"kueue-optimizer.gke.io/original-name": lwsLongA + "-1-1"}}}},
		},
	}
	linksUnsplit, linkedKeysUnsplit, _ := matchInitialLinks(mgmtSplit, map[string]*ScenarioBundle{"w1": {InitialWorkloads: []InitialWorkloadPodGroup{unsplitWorkerIWL}}}, []string{"w1"}, "mk", nil)
	if len(linksUnsplit) != 2 {
		t.Fatalf("expected 2 unsplit-worker MultiKueue links, got %d", len(linksUnsplit))
	}
	for _, lk := range linksUnsplit {
		if lk.WorkerIWL == nil || len(lk.WorkerIWL.Pods) != 2 {
			t.Errorf("unsplit-worker LWS link failed to partition replica pods for %q: got %+v", lk.ManagerIWL.OwnerName, lk.WorkerIWL)
		}
	}
	if !linkedKeysUnsplit["w1"][[2]string{"default", "wl-alpha"}] {
		t.Errorf("unsplit worker IWL must be recorded in linkedKeys to prevent duplicate local bootstrap")
	}

	// 3. (4b) MultiKueue executeDeletion deletes ALL replicas listed in InitialWorkloadNames (both
	// parent JobSets and both live Workloads), not just replica 0.
	var deletedPaths []string
	var delMu sync.Mutex
	delSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodDelete {
			delMu.Lock()
			deletedPaths = append(deletedPaths, r.URL.Path)
			delMu.Unlock()
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Success"}`))
	}))
	defer delSrv.Close()
	delCC, err := k8sclient.NewChamberClientFromConfig(&rest.Config{
		Host:          delSrv.URL,
		ContentConfig: rest.ContentConfig{ContentType: "application/json"},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer delCC.Close()
	delMgr, err := chamber.NewChamberManager(chamber.ChamberOptions{
		ChamberNamespace: "chamber-mk-del",
		ChamberClient:    delCC,
		Out:              &bytes.Buffer{},
		ErrOut:           &bytes.Buffer{},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer delMgr.Close()

	sk0 := [2]string{"default", "t0pg-lws-r0"}
	sk1 := [2]string{"default", "t0pg-lws-r1"}
	sess := &multiKueueReplaySession{
		chambers:               map[string]*chamber.ChamberManager{ManagementClusterKey: delMgr},
		createHeaps:            map[string]*minHeap[ScheduledWorkflow]{ManagementClusterKey: newMinHeap[ScheduledWorkflow](nil, func(a, b ScheduledWorkflow) bool { return a.Seq < b.Seq })},
		progress:               map[string]*clusterProgress{ManagementClusterKey: newClusterProgress([]string{"default"}, nil)},
		initialWLSiblingsByKey: map[string]map[[2]string][][2]string{ManagementClusterKey: {}},
		initialWLByKey: map[string]map[[2]string]InitialWorkloadPodGroup{
			ManagementClusterKey: {
				sk0: {Namespace: "default", WorkloadName: "t0pg-lws-r0", RawParentManifest: &unstructured.Unstructured{Object: map[string]any{"apiVersion": "jobset.x-k8s.io/v1alpha2"}}},
				sk1: {Namespace: "default", WorkloadName: "t0pg-lws-r1", RawParentManifest: &unstructured.Unstructured{Object: map[string]any{"apiVersion": "jobset.x-k8s.io/v1alpha2"}}},
			},
		},
		mgrT0ParentBySynthetic: map[[2]string][2]string{
			sk0: {"JobSet", "lws-parent-r0"},
			sk1: {"JobSet", "lws-parent-r1"},
		},
		mgrT0LiveWorkloadBySynthetic: map[[2]string][2]string{
			sk0: {"default", "live-wl-r0"},
			sk1: {"default", "live-wl-r1"},
		},
		activeInitialWLs: map[string][]InitialWorkloadPodGroup{
			ManagementClusterKey: {
				{Namespace: "default", WorkloadName: "t0pg-lws-r0"},
				{Namespace: "default", WorkloadName: "t0pg-lws-r1"},
			},
		},
		health: newWorkerHealth(),
	}
	delEv := ScheduledWorkflowDeletion{
		Namespace:            "default",
		ObjectKind:           "LeaderWorkerSet",
		Name:                 "lws-parent",
		InitialWorkloadName:  "t0pg-lws-r0",
		InitialWorkloadNames: []string{"t0pg-lws-r0", "t0pg-lws-r1"},
	}
	if err := sess.executeDelete(ctx, ManagementClusterKey, delEv, 1.0, nil); err != nil {
		t.Fatalf("executeDelete(multi-replica LWS): %v", err)
	}
	joinedDel := strings.Join(deletedPaths, "\n")
	for _, want := range []string{"/jobsets/lws-parent-r0", "/jobsets/lws-parent-r1", "/workloads/live-wl-r0", "/workloads/live-wl-r1"} {
		if !strings.Contains(joinedDel, want) {
			t.Errorf("MultiKueue T0 LWS deletion missed %q; deleted paths:\n%s", want, joinedDel)
		}
	}
	if len(sess.activeInitialWLs[ManagementClusterKey]) != 0 {
		t.Errorf("expected all T0 LWS replicas removed from activeInitialWLs, left: %+v", sess.activeInitialWLs[ManagementClusterKey])
	}

	// 4. (9-loader_duration) Expanded LWS with 2 distinct incarnations keeps incarnation 1 in median imputation.
	sws := []ScheduledWorkflow{
		{Namespace: "default", ObjectKind: "LeaderWorkerSet", Name: "lws-a-r0", CanonicalOwnerName: "lws-a", IncarnationIndex: 0, LocalQueueName: "lq1", PodCount: 2, IndexedFromExecutionTime: true, ExecutionDurationSec: 60, Manifest: &unstructured.Unstructured{Object: map[string]any{"kind": "JobSet"}}},
		{Namespace: "default", ObjectKind: "LeaderWorkerSet", Name: "lws-a-r1", CanonicalOwnerName: "lws-a", IncarnationIndex: 0, LocalQueueName: "lq1", PodCount: 2, IndexedFromExecutionTime: true, ExecutionDurationSec: 60, Manifest: &unstructured.Unstructured{Object: map[string]any{"kind": "JobSet"}}},
		{Namespace: "default", ObjectKind: "LeaderWorkerSet", Name: "lws-a-r0", CanonicalOwnerName: "lws-a", IncarnationIndex: 1, LocalQueueName: "lq1", PodCount: 2, IndexedFromExecutionTime: true, ExecutionDurationSec: 300, Manifest: &unstructured.Unstructured{Object: map[string]any{"kind": "JobSet"}}},
		{Namespace: "default", ObjectKind: "LeaderWorkerSet", Name: "lws-a-r1", CanonicalOwnerName: "lws-a", IncarnationIndex: 1, LocalQueueName: "lq1", PodCount: 2, IndexedFromExecutionTime: true, ExecutionDurationSec: 300, Manifest: &unstructured.Unstructured{Object: map[string]any{"kind": "JobSet"}}},
		{Namespace: "default", ObjectKind: "LeaderWorkerSet", Name: "lws-missing", LocalQueueName: "lq1", PodCount: 2, IndexedFromExecutionTime: false, ExecutionDurationSec: 10, Manifest: &unstructured.Unstructured{Object: map[string]any{"kind": "JobSet", "metadata": map[string]any{}}}},
	}
	_, imputed, err := applyMissingDurationPolicy(sws, nil, "impute", 10, 1.0, 0.1, nil, nil, "")
	if err != nil || imputed != 1 {
		t.Fatalf("applyMissingDurationPolicy = (%d, %v), want imputed=1", imputed, err)
	}
	// Median of [60, 300] = 180 (if incarnation 1 had been wrongly skipped, median would be 60!).
	if sws[4].ExecutionDurationSec != 180 {
		t.Errorf("imputed duration = %v, want 180 (median of both LWS incarnations 60 and 300)", sws[4].ExecutionDurationSec)
	}

	// 5. (9-multikueue_outage) Failed ScaleDeployment(0) when reconnection also fails MUST keep
	// worker marked offline (never rolling back to online with a nil ChamberClient!).
	scaleFailSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"kind":"Status","status":"Failure","code":500,"message":"scale failed"}`))
	}))
	defer scaleFailSrv.Close()
	hostFail, err := k8sclient.NewHostClientFromConfig(&rest.Config{Host: scaleFailSrv.URL})
	if err != nil {
		t.Fatal(err)
	}
	wMgrFail, err := chamber.NewChamberManager(chamber.ChamberOptions{
		ChamberNamespace: "chamber-outage-fail",
		HostClient:       hostFail,
		Out:              &bytes.Buffer{},
		ErrOut:           &bytes.Buffer{},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer wMgrFail.Close()
	health := newWorkerHealth()
	shortOutageCtx, cancelOutage := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancelOutage()
	fedFail := &chamber.MultiKueueFederation{
		Workers: map[string]*chamber.ChamberManager{"w1": wMgrFail},
	}
	outageErr := simulateWorkerClusterOutage(shortOutageCtx, fedFail, "w1", true, 5.0, &outageState{
		health: health,
		out:    &bytes.Buffer{},
		errOut: &bytes.Buffer{},
	})
	if outageErr == nil {
		t.Fatalf("expected ScaleDeployment(0) error")
	}
	if !health.OfflineSnapshot()["w1"] {
		t.Errorf("worker w1 was rolled back to online despite failed reconnect leaving ChamberClient==nil")
	}
}

func TestPass5RunnerFixes(t *testing.T) {
	// 1. (Item 4a) >63-char LWS name must produce a valid <=63-char leaderworkerset.sigs.k8s.io/name
	// label on BOTH expandLeaderWorkerSetScheduledItems and T0 RawParentManifest, while preserving
	// exact formatLWSReplicaName consistency without relying on the label text.
	lwsLong := strings.Repeat("a", 70)
	lwsLongRaw := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "leaderworkerset.x-k8s.io/v1",
		"kind":       "LeaderWorkerSet",
		"metadata": map[string]any{
			"name":      lwsLong,
			"namespace": "default",
			"labels":    map[string]any{"kueue.x-k8s.io/queue-name": "lq1"},
		},
		"spec": map[string]any{
			"replicas": int64(2),
			"leaderWorkerTemplate": map[string]any{
				"size": int64(2),
				"leaderTemplate": map[string]any{
					"spec": map[string]any{"containers": []any{map[string]any{"name": "c", "image": "pause", "resources": map[string]any{"requests": map[string]any{"cpu": "1"}}}}},
				},
				"workerTemplate": map[string]any{
					"spec": map[string]any{"containers": []any{map[string]any{"name": "c", "image": "pause", "resources": map[string]any{"requests": map[string]any{"cpu": "2"}}}}},
				},
			},
		},
	}}
	translatedJS, _ := InjectPodExecutionTimeAndSanitizeWorkflow(lwsLongRaw, SanitizeWorkflowOptions{
		ExecStr:                  "10",
		RawDurationSec:           10,
		CompressedDurationSec:    10,
		Speedup:                  1.0,
		MinPodDurationSec:        0.1,
		TranslateUnsupportedCRDs: true,
		PreserveMultiKueue:       true,
		LocalQueueName:           "lq1",
	})
	sw := ScheduledWorkflow{
		Seq:        1,
		ObjectKind: "LeaderWorkerSet",
		Name:       lwsLong,
		Namespace:  "default",
		PodCount:   4,
		Manifest:   translatedJS,
	}
	nextSeq := 2
	expanded, err := expandLeaderWorkerSetScheduledItems(sw, lwsLongRaw, &nextSeq)
	if err != nil {
		t.Fatalf("expandLeaderWorkerSetScheduledItems: %v", err)
	}
	if len(expanded) != 2 {
		t.Fatalf("expected 2 expanded LWS replicas, got %d", len(expanded))
	}
	for i, rep := range expanded {
		lbl := rep.Manifest.GetLabels()["leaderworkerset.sigs.k8s.io/name"]
		if lbl == "" || len(lbl) > 63 || !isValidK8sLabelValue(lbl) {
			t.Errorf("replica %d invalid leaderworkerset.sigs.k8s.io/name label %q (len=%d)", i, lbl, len(lbl))
		}
	}

	// 2. (Item 4b) Partial-scrape T0 LWS where scraped r0 leader and r1 worker pods lack podSetName while synthesized
	// unassigned pods set podSetName MUST balance uniformly by resource profile (1 leader + 1 worker per replica).
	t0 := 1000.0
	pi := &parsedInfra{
		LQsByKey: map[schema.NamespaceNameKey]*kueuev1beta2.LocalQueue{
			{Namespace: "default", Name: "lq1"}: {Spec: kueuev1beta2.LocalQueueSpec{ClusterQueue: "cq1"}},
		},
		CQs: map[string]*kueuev1beta2.ClusterQueue{
			"cq1": {ObjectMeta: metav1.ObjectMeta{Name: "cq1"}},
		},
	}
	candPartial := &admittedInitialCandidate{
		Namespace:         "default",
		OrigNamespace:     "default",
		Kind:              "LeaderWorkerSet",
		Name:              lwsLong,
		LocalQueueName:    "lq1",
		RawObj:            lwsLongRaw,
		FromWorkflowsJSON: true,
		FirstSeenEpoch:    t0,
	}
	// r0 has a scraped leader(cpu=1) and r1 has a scraped worker(cpu=2), both WITHOUT podSetName;
	// unassigned synthesized pods HAVE podSetName="leader"/"worker" and use "resourceRequest"
	// (the field read by extractPodResourceRequests). Without profile matching, synth-leader
	// would land on r0 (giving r0 two cpu=1 pods and r1 two cpu=2 pods).
	candPods := []schema.ScrapedPodEntry{
		{Namespace: "default", PodName: lwsLong + "-0", Payload: &schema.ScrapedPodPayload{Labels: schema.FlexStringMap{"leaderworkerset.sigs.k8s.io/group-index": "0"}, ResourceRequest: schema.FlexStringMap{"cpu": "1"}}},
		{Namespace: "default", PodName: lwsLong + "-1-1", Payload: &schema.ScrapedPodPayload{Labels: schema.FlexStringMap{"leaderworkerset.sigs.k8s.io/group-index": "1"}, ResourceRequest: schema.FlexStringMap{"cpu": "2"}}},
		{Namespace: "default", PodName: "synth-leader", Payload: &schema.ScrapedPodPayload{PodSetName: "leader", ResourceRequest: schema.FlexStringMap{"cpu": "1"}}},
		{Namespace: "default", PodName: "synth-worker", Payload: &schema.ScrapedPodPayload{PodSetName: "worker", ResourceRequest: schema.FlexStringMap{"cpu": "2"}}},
	}
	nextResub := 10
	iwls, err := materializeInitialWorkloadsForCandidate(
		candPartial, candPods, 0, &nextResub, "lq1", "cq1", pi,
		map[string]map[string]bool{}, map[string]map[string]bool{},
		"2026-01-01T00:00:00Z", nil, initialBuildOptions{
			T0Epoch:            t0,
			Speedup:            1.0,
			MinPodDurationSec:  0.1,
			DefaultExecSec:     10,
			PreserveMultiKueue: true,
		},
	)
	if err != nil {
		t.Fatalf("materializeInitialWorkloadsForCandidate: %v", err)
	}
	if len(iwls) != 2 {
		t.Fatalf("expected 2 materialized LWS replicas, got %d", len(iwls))
	}
	for i, iwl := range iwls {
		if iwl.SplitLWSOwnerName != lwsLong || iwl.SplitLWSReplicaIndex != i || iwl.SplitLWSReplicaCount != 2 {
			t.Errorf("replica %d unexpected split provenance: owner=%q idx=%d count=%d", i, iwl.SplitLWSOwnerName, iwl.SplitLWSReplicaIndex, iwl.SplitLWSReplicaCount)
		}
		if len(iwl.Pods) != 2 {
			t.Errorf("replica %d got %d pods (imbalanced partial-scrape podSetName/profile mismatch), want 2", i, len(iwl.Pods))
		}
		cpuCounts := map[string]int{}
		for _, p := range iwl.Pods {
			cpuCounts[p.ResourceRequest["cpu"]]++
		}
		if cpuCounts["1"] != 1 || cpuCounts["2"] != 1 {
			t.Errorf("replica %d resource profile counts = %v, want 1x cpu=1 and 1x cpu=2", i, cpuCounts)
		}
		if iwl.RawParentManifest == nil {
			t.Fatalf("replica %d missing RawParentManifest", i)
		}
		pLbl := iwl.RawParentManifest.GetLabels()["leaderworkerset.sigs.k8s.io/name"]
		if len(pLbl) > 63 || !isValidK8sLabelValue(pLbl) {
			t.Errorf("replica %d RawParentManifest label invalid: %q (len=%d)", i, pLbl, len(pLbl))
		}
		wantName := expanded[i].Manifest.GetName()
		if gotName := iwl.RawParentManifest.GetName(); gotName != wantName {
			t.Errorf("replica %d RawParentManifest name %q != expanded JobSet name %q", i, gotName, wantName)
		}
	}

	// 3. (Item 5) MultiKueue linking:
	//   (a) Legitimate unsplit replicas=1 LWS named "foo-r0" (SplitLWSOwnerName == "") MUST NOT
	//       hijack an unrelated worker LWS named "foo".
	//   (b) Multi-worker findUnsplitLWSChunks MUST honor requireMKMarker on byWorkload/byOriginUID
	//       (rejecting worker-local non-MK workloads) and reject unrelated OwnerKind.
	//   (c) When unsplit worker only has pods for r0 (zero pods for r1), r1 MUST NOT duplicate r0's pods!
	unsplitNamedR0 := InitialWorkloadPodGroup{
		WorkloadName:        "wl-foo-r0",
		Namespace:           "default",
		OwnerKind:           "LeaderWorkerSet",
		OwnerName:           "foo-r0",
		ScrapedWorkloadName: "wl-foo-r0",
		MultiKueueOrigin:    "mk",
		// SplitLWSOwnerName intentionally empty: this is a real replicas=1 LWS named "foo-r0".
	}
	unrelatedWorkerFoo := InitialWorkloadPodGroup{
		WorkloadName:        "wl-foo",
		Namespace:           "default",
		OwnerKind:           "LeaderWorkerSet",
		OwnerName:           "foo",
		ScrapedWorkloadName: "wl-foo",
		MultiKueueOrigin:    "mk",
		Pods:                []InitialPodSpec{{Name: "foo-0", ResourceRequest: map[string]string{"cpu": "1"}}},
	}
	linksNoHijack, linkedNoHijack, _ := matchInitialLinks(
		&ScenarioBundle{InitialWorkloads: []InitialWorkloadPodGroup{unsplitNamedR0}},
		map[string]*ScenarioBundle{"w1": {InitialWorkloads: []InitialWorkloadPodGroup{unrelatedWorkerFoo}}},
		[]string{"w1"}, "mk", nil,
	)
	if len(linksNoHijack) != 1 || linksNoHijack[0].WorkerIWL != nil {
		t.Errorf("unsplit LWS named foo-r0 hijacked unrelated worker LWS foo: %+v", linksNoHijack)
	}
	if linkedNoHijack["w1"][[2]string{"default", "wl-foo"}] {
		t.Errorf("unrelated worker LWS foo should not have been marked linked")
	}

	// Multi-worker requireMKMarker + OwnerKind filtering + zero-pod replica slice:
	splitR0 := InitialWorkloadPodGroup{
		WorkloadName: "wl-bar-r0", Namespace: "default", OwnerKind: "LeaderWorkerSet", OwnerName: "bar-r0",
		ScrapedWorkloadName: "wl-bar-r0", MultiKueueOrigin: "mk",
		SplitLWSOwnerName: "bar", SplitLWSReplicaIndex: 0, SplitLWSReplicaCount: 2,
	}
	splitR1 := InitialWorkloadPodGroup{
		WorkloadName: "wl-bar-r1", Namespace: "default", OwnerKind: "LeaderWorkerSet", OwnerName: "bar-r1",
		ScrapedWorkloadName: "wl-bar-r1", MultiKueueOrigin: "mk",
		SplitLWSOwnerName: "bar", SplitLWSReplicaIndex: 1, SplitLWSReplicaCount: 2,
	}
	localNonMKJobOnW1 := InitialWorkloadPodGroup{
		WorkloadName: "wl-bar", Namespace: "default", OwnerKind: "Job", OwnerName: "bar",
		ScrapedWorkloadName: "wl-bar", // No MultiKueue markers!
		Pods:                []InitialPodSpec{{Name: "local-job-pod"}},
	}
	unsplitMKWorkerR0OnlyOnW2 := InitialWorkloadPodGroup{
		WorkloadName: "wl-bar", Namespace: "default", OwnerKind: "LeaderWorkerSet", OwnerName: "bar",
		ScrapedWorkloadName: "wl-bar", MultiKueueOrigin: "mk",
		Pods: []InitialPodSpec{
			{Name: "bar-0", ResourceRequest: map[string]string{"cpu": "1"}, Manifest: &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"leaderworkerset.sigs.k8s.io/group-index": "0"}}}},
			{Name: "bar-0-1", ResourceRequest: map[string]string{"cpu": "2"}, Manifest: &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"leaderworkerset.sigs.k8s.io/group-index": "0"}}}},
		},
	}
	linksPart, _, _ := matchInitialLinks(
		&ScenarioBundle{InitialWorkloads: []InitialWorkloadPodGroup{splitR0, splitR1}},
		map[string]*ScenarioBundle{
			"w1": {InitialWorkloads: []InitialWorkloadPodGroup{localNonMKJobOnW1}},
			"w2": {InitialWorkloads: []InitialWorkloadPodGroup{unsplitMKWorkerR0OnlyOnW2}},
		},
		[]string{"w1", "w2"}, "mk", nil,
	)
	if len(linksPart) != 2 {
		t.Fatalf("expected 2 links, got %d", len(linksPart))
	}
	if linksPart[0].WorkerClusterName != "w2" || linksPart[0].WorkerIWL == nil || len(linksPart[0].WorkerIWL.Pods) != 2 {
		t.Errorf("replica 0 should match MK unsplit worker on w2 (not local Job on w1): got %+v", linksPart[0])
	}
	if linksPart[1].WorkerClusterName != "w2" || linksPart[1].WorkerIWL != nil {
		t.Errorf("replica 1 had zero pods on w2 so WorkerIWL must be nil (never duplicate r0 pods): got %+v", linksPart[1])
	}

	// 4. (Item 6) Synthetic before_recreate deletion for a T0 admitted incarnation without an explicit
	// Deleted event MUST survive pruning with InitialWorkloadName stamped!
	dir := t.TempDir()
	infraLines := []string{
		`{"timestamp":"2026-01-01T00:00:00Z","eventType":"New","payload":{"apiVersion":"v1","kind":"Node","metadata":{"name":"n1"},"status":{"allocatable":{"cpu":"16","memory":"32Gi","pods":"110"}}}}`,
		`{"timestamp":"2026-01-01T00:00:00Z","eventType":"New","payload":{"apiVersion":"kueue.x-k8s.io/v1beta2","kind":"ResourceFlavor","metadata":{"name":"f1"}}}`,
		`{"timestamp":"2026-01-01T00:00:00Z","eventType":"New","payload":{"apiVersion":"kueue.x-k8s.io/v1beta2","kind":"ClusterQueue","metadata":{"name":"cq1"},"spec":{"resourceGroups":[{"coveredResources":["cpu","memory"],"flavors":[{"name":"f1","resources":[{"name":"cpu","nominalQuota":"16"},{"name":"memory","nominalQuota":"32Gi"}]}]}]}}}`,
		`{"timestamp":"2026-01-01T00:00:00Z","eventType":"New","payload":{"apiVersion":"kueue.x-k8s.io/v1beta2","kind":"LocalQueue","metadata":{"name":"lq1","namespace":"default"},"spec":{"clusterQueue":"cq1"}}}`,
		`{"timestamp":"2026-01-01T00:00:00Z","eventType":"New","payload":{"apiVersion":"v1","kind":"Pod","metadata":{"name":"recreate-job-pod-0","namespace":"default","labels":{"kueue.x-k8s.io/queue-name":"lq1"},"ownerReferences":[{"apiVersion":"batch/v1","kind":"Job","name":"recreate-job","controller":true}]},"spec":{"nodeName":"n1","containers":[{"name":"c","image":"pause","resources":{"requests":{"cpu":"1","memory":"1Gi"}}}]},"status":{"phase":"Running"}}}`,
	}
	wfLines := []string{
		`{"timestamp":"2026-01-01T00:00:00Z","eventType":"New","workloadState":"Admitted","payload":{"objectKind":"Job","namespace":"default","name":"recreate-job","localQueueName":"lq1","object":{"apiVersion":"batch/v1","kind":"Job","metadata":{"name":"recreate-job","namespace":"default","creationTimestamp":"2025-12-31T23:59:50Z","labels":{"kueue.x-k8s.io/queue-name":"lq1"}},"spec":{"template":{"spec":{"restartPolicy":"Never","containers":[{"name":"c","image":"pause","resources":{"requests":{"cpu":"1","memory":"1Gi"}}}]}}}}}}`,
		// No explicit Deleted event for inc 0; inc 1 appears at +10s with a newer creationTimestamp!
		`{"timestamp":"2026-01-01T00:00:10Z","eventType":"New","workloadState":"NotAdmitted","payload":{"objectKind":"Job","namespace":"default","name":"recreate-job","localQueueName":"lq1","object":{"apiVersion":"batch/v1","kind":"Job","metadata":{"name":"recreate-job","namespace":"default","creationTimestamp":"2026-01-01T00:00:10Z","labels":{"kueue.x-k8s.io/queue-name":"lq1"}},"spec":{"template":{"spec":{"restartPolicy":"Never","containers":[{"name":"c","image":"pause","resources":{"requests":{"cpu":"1","memory":"1Gi"}}}]}}}}}}`,
	}
	if err := os.WriteFile(filepath.Join(dir, "infra.json"), []byte(strings.Join(infraLines, "\n")+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "workflows.json"), []byte(strings.Join(wfLines, "\n")+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "execution-time.json"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	initWin := 1.0
	noSkip := false
	recreateBundle, err := LoadScenarioBundle(LoadScenarioOptions{
		ScenarioDir:       dir,
		Speedup:           1.0,
		DefaultExecSec:    60,
		MinPodDurationSec: 0.1,
		InitialWindowSec:  &initWin,
		SkipInitialOffset: &noSkip,
	})
	if err != nil {
		t.Fatalf("LoadScenarioBundle(before_recreate): %v", err)
	}
	if len(recreateBundle.InitialWorkloads) != 1 {
		t.Fatalf("expected 1 T0 InitialWorkload for inc 0, got %d", len(recreateBundle.InitialWorkloads))
	}
	foundSynthDel := false
	for _, d := range recreateBundle.ScheduledWorkflowDeletions {
		if d.Name == "recreate-job" && d.IncarnationIndex == 0 && d.InitialWorkloadName == recreateBundle.InitialWorkloads[0].WorkloadName {
			foundSynthDel = true
		}
	}
	if !foundSynthDel {
		t.Errorf("synthetic before_recreate deletion for T0 Job was pruned or missing InitialWorkloadName: dels=%+v initWL=%q", recreateBundle.ScheduledWorkflowDeletions, recreateBundle.InitialWorkloads[0].WorkloadName)
	}

	// 5. (Item 13-duration) Distinct incarnation present only in execIndex.AllWorkloads (different CreationEpoch)
	// must NOT be skipped when another incarnation with the same (NS, Kind, Name) is in scheduledWorkflows.
	ce0 := 1000.0
	ce1 := 1500.0
	dur0 := 10.0
	dur1 := 50.0
	execIdx := &schema.ExecutionTimeIndex{
		AllWorkloads: []*schema.WorkloadExecutionInfo{
			{Namespace: "default", OwnerKind: "Job", OwnerName: "repeat-job", LocalQueueName: "lq-other", CreationEpoch: &ce0, FullDurationSec: &dur0},
			{Namespace: "default", OwnerKind: "Job", OwnerName: "repeat-job", LocalQueueName: "lq-main", CreationEpoch: &ce1, FullDurationSec: &dur1},
		},
	}
	swInc := []ScheduledWorkflow{
		{Namespace: "default", ObjectKind: "Job", Name: "repeat-job", LocalQueueName: "lq-main", CreationEpoch: ce1, PodCount: 1, IndexedFromExecutionTime: true, ExecutionDurationSec: 50, Manifest: &unstructured.Unstructured{Object: map[string]any{"kind": "Job"}}},
		{Namespace: "default", ObjectKind: "Job", Name: "missing-job", LocalQueueName: "lq-other", CreationEpoch: 1600, PodCount: 1, IndexedFromExecutionTime: false, ExecutionDurationSec: 5, Manifest: &unstructured.Unstructured{Object: map[string]any{"kind": "Job", "metadata": map[string]any{}}}},
	}
	_, impCnt, err := applyMissingDurationPolicy(swInc, execIdx, "impute", 5, 1.0, 0.1, nil, nil, "")
	if err != nil || impCnt != 1 {
		t.Fatalf("applyMissingDurationPolicy(multi-incarnation execIndex) = (%d, %v)", impCnt, err)
	}
	if swInc[1].ExecutionDurationSec != 10.0 {
		t.Errorf("expected missing-job on lq-other to impute 10.0 from distinct inc0 in execIndex, got %v", swInc[1].ExecutionDurationSec)
	}

	// 6. (Item 13-outage) If shutdown/cancel is active when ScaleDeployment(0) fails, abort phantom outage
	// immediately so reports do not retain an open OutageInterval.
	stopSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer stopSrv.Close()
	hostStop, err := k8sclient.NewHostClientFromConfig(&rest.Config{Host: stopSrv.URL})
	if err != nil {
		t.Fatal(err)
	}
	wMgrStop, err := chamber.NewChamberManager(chamber.ChamberOptions{
		ChamberNamespace: "chamber-outage-stop",
		HostClient:       hostStop,
		Out:              &bytes.Buffer{},
		ErrOut:           &bytes.Buffer{},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer wMgrStop.Close()
	stopHealth := newWorkerHealth()
	canceledCtx, cancelStop := context.WithCancel(context.Background())
	cancelStop()
	errStop := simulateWorkerClusterOutage(canceledCtx, &chamber.MultiKueueFederation{
		Workers: map[string]*chamber.ChamberManager{"w1": wMgrStop},
	}, "w1", true, 5.0, &outageState{
		health: stopHealth,
		out:    &bytes.Buffer{},
		errOut: &bytes.Buffer{},
	})
	if errStop == nil {
		t.Fatalf("expected ScaleDeployment error on canceled context")
	}
	if stopHealth.OfflineSnapshot()["w1"] {
		t.Errorf("canceled ScaleDeployment(0) left phantom offline state on w1")
	}
	if intervals := stopHealth.Report().WorkerOutageIntervals["w1"]; len(intervals) != 0 {
		t.Errorf("canceled ScaleDeployment(0) left phantom OutageInterval: %+v", intervals)
	}
}

func TestPass6RunnerFixes(t *testing.T) {
	// 1. (Item #5) resolveCandidatePriority:
	//   (a) Missing WPC label must NOT fall through to PodSpec K8s priorityClassName.
	//   (b) Workload with neither WPC nor PodSpec priorityClassName uses lowest-value globalDefault K8s PC.
	pi := &parsedInfra{
		PriorityClassesByName: map[string]*kueuev1beta2.WorkloadPriorityClass{},
		K8sPriorityClasses: map[string]*schedulingv1.PriorityClass{
			"k8s-high":     {Value: 900},
			"def-higher":   {Value: 50, GlobalDefault: true},
			"def-lowest-b": {Value: 10, GlobalDefault: true},
			"def-lowest-a": {Value: 10, GlobalDefault: true},
		},
	}
	candMissingWPC := &admittedInitialCandidate{
		Kind: "Job",
		RawObj: &unstructured.Unstructured{Object: map[string]any{
			"metadata": map[string]any{
				"labels": map[string]any{"kueue.x-k8s.io/priority-class": "missing-wpc"},
			},
			"spec": map[string]any{
				"template": map[string]any{
					"spec": map[string]any{"priorityClassName": "k8s-high"},
				},
			},
		}},
	}
	pcName, prioVal, err := resolveCandidatePriority(candMissingWPC, pi, map[string]string{"kueue.x-k8s.io/priority-class": "missing-wpc"}, nil)
	if err != nil {
		t.Fatalf("resolveCandidatePriority(missing-wpc): %v", err)
	}
	if pcName != "missing-wpc" || prioVal != nil {
		t.Errorf("missing WPC leaked K8s PriorityClass value: pcName=%q prioVal=%v (want missing-wpc, nil)", pcName, prioVal)
	}

	candGlobalDef := &admittedInitialCandidate{
		Kind: "Job",
		RawObj: &unstructured.Unstructured{Object: map[string]any{
			"metadata": map[string]any{},
			"spec": map[string]any{
				"template": map[string]any{
					"spec": map[string]any{},
				},
			},
		}},
	}
	_, defVal, err := resolveCandidatePriority(candGlobalDef, pi, nil, nil)
	if err != nil {
		t.Fatalf("resolveCandidatePriority(globalDefault): %v", err)
	}
	if defVal == nil || *defVal != 10 {
		t.Errorf("expected lowest-value globalDefault priority 10, got %v", defVal)
	}

	// 2. (Item #13) Context canceled DURING EnsureKWOKConnection rollback (after ScaleDeployment(0) failed
	// while ctx was still live) must still abort the phantom OutageInterval.
	ctxRoll, cancelRoll := context.WithCancel(context.Background())
	var hitCount atomic.Int32
	rollSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		n := hitCount.Add(1)
		if n >= 2 {
			// Cancel ctx during rollback reconnect after ScaleDeployment(0) already failed.
			cancelRoll()
		}
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer rollSrv.Close()
	hostRoll, err := k8sclient.NewHostClientFromConfig(&rest.Config{Host: rollSrv.URL})
	if err != nil {
		t.Fatal(err)
	}
	wMgrRoll, err := chamber.NewChamberManager(chamber.ChamberOptions{
		ChamberNamespace: "chamber-outage-rollback-cancel",
		HostClient:       hostRoll,
		Out:              &bytes.Buffer{},
		ErrOut:           &bytes.Buffer{},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer wMgrRoll.Close()
	rollHealth := newWorkerHealth()
	errRoll := simulateWorkerClusterOutage(ctxRoll, &chamber.MultiKueueFederation{
		Workers: map[string]*chamber.ChamberManager{"w1": wMgrRoll},
	}, "w1", true, 5.0, &outageState{
		health: rollHealth,
		out:    &bytes.Buffer{},
		errOut: &bytes.Buffer{},
	})
	if errRoll == nil {
		t.Fatalf("expected ScaleDeployment error")
	}
	if rollHealth.OfflineSnapshot()["w1"] {
		t.Errorf("ctx canceled during EnsureKWOKConnection rollback left phantom offline state on w1")
	}
	if intervals := rollHealth.Report().WorkerOutageIntervals["w1"]; len(intervals) != 0 {
		t.Errorf("ctx canceled during rollback left phantom OutageInterval: %+v", intervals)
	}

	// 3. (Item #14) applyMissingDurationPolicy matches CreationEpoch within 2.0s (aligned with SelectIncarnation)
	// so a 1.2s timestamp drift does NOT double-count an already-indexed incarnation in imputation.
	ceWF := 1000.0
	ceExec := 1001.2 // 1.2s drift > 0.5s, <= 2.0s
	durDup := 999.0
	durOther := 20.0
	execIdxDrift := &schema.ExecutionTimeIndex{
		AllWorkloads: []*schema.WorkloadExecutionInfo{
			{Namespace: "default", OwnerKind: "Job", OwnerName: "drift-job", LocalQueueName: "lq-main", CreationEpoch: &ceExec, FullDurationSec: &durDup},
			{Namespace: "default", OwnerKind: "Job", OwnerName: "other-job", LocalQueueName: "lq-other", CreationEpoch: &ceWF, FullDurationSec: &durOther},
		},
	}
	swDrift := []ScheduledWorkflow{
		{Namespace: "default", ObjectKind: "Job", Name: "drift-job", LocalQueueName: "lq-main", CreationEpoch: ceWF, PodCount: 1, IndexedFromExecutionTime: true, ExecutionDurationSec: 50, Manifest: &unstructured.Unstructured{Object: map[string]any{"kind": "Job"}}},
		// Use an unindexed queue so missing-job falls through to globalDurs (where durDup=999.0 would leak if 2.0s tolerance regressed to 0.5s).
		{Namespace: "default", ObjectKind: "Job", Name: "missing-job", LocalQueueName: "lq-unseen", CreationEpoch: 1500, PodCount: 1, IndexedFromExecutionTime: false, ExecutionDurationSec: 5, Manifest: &unstructured.Unstructured{Object: map[string]any{"kind": "Job", "metadata": map[string]any{}}}},
	}
	_, impCnt, err := applyMissingDurationPolicy(swDrift, execIdxDrift, "impute", 5, 1.0, 0.1, nil, nil, "")
	if err != nil || impCnt != 1 {
		t.Fatalf("applyMissingDurationPolicy(2s drift) = (%d, %v)", impCnt, err)
	}
	// With durDup deduplicated, globalDurs is [50, 20] -> median 35.0 (if leaked, [20, 50, 999] -> 50.0).
	if swDrift[1].ExecutionDurationSec != 35.0 {
		t.Errorf("1.2s CreationEpoch drift double-counted execIndex entry into imputation: got %v, want 35.0", swDrift[1].ExecutionDurationSec)
	}

	// 4. (Item #16) matchInitialPodsToCandidates under --workload-namespace looks up execIndex.ByWorkloadName
	// using the pod payload's original namespace and preserves OrigNamespace on synthetic candidates.
	durSynth := 77.0
	execIdxNS := &schema.ExecutionTimeIndex{
		ByWorkloadName: map[schema.NamespaceNameKey]*schema.WorkloadExecutionInfo{
			{Namespace: "orig-team", Name: "wl-synth"}: {
				Namespace:       "orig-team",
				WorkloadName:    "wl-synth",
				LocalQueueName:  "lq-orig",
				FullDurationSec: &durSynth,
			},
		},
	}
	cands, _, _ := matchInitialPodsToCandidates(
		nil,
		[]schema.ScrapedPodEntry{
			{
				Namespace: "override-ns",
				PodName:   "synth-pod-0",
				Payload: &schema.ScrapedPodPayload{
					Namespace:    "orig-team",
					WorkloadName: "wl-synth",
					OwnerKind:    "PodGroup",
					OwnerName:    "pg-synth",
				},
			},
		},
		&parsedInfra{},
		execIdxNS,
		map[schema.NamespaceNameKey]bool{},
		initialBuildOptions{},
	)
	if len(cands) != 1 || cands[0].OrigNamespace != "orig-team" || cands[0].ExecInfo == nil || cands[0].LocalQueueName != "lq-orig" {
		t.Errorf("synthetic pod candidate under --workload-namespace lost orig namespace/execInfo: %+v", cands)
	}

	// 5. (Item #17 & #19) --duration 0 rejected; --no-cleanup --no-cleanup=false --cleanup-after accepted;
	// --cleanup-after + --no-wait-for-completion / --no-watch rejected.
	for _, badDur := range []string{"0", "0s", "-5s"} {
		o := DefaultTestrunnerOptions()
		o.Duration = badDur
		if _, err := parseCommonRunFlags(o); err == nil {
			t.Errorf("parseCommonRunFlags accepted invalid --duration %q", badDur)
		}
	}
	oReenable := DefaultTestrunnerOptions()
	oReenable.CleanupAfter = true
	oReenable.NoCleanup = false
	oReenable.NoCleanupExplicit = false
	oReenable.RawArgv = []string{"--no-cleanup", "--no-cleanup=false", "--cleanup-after"}
	if err := ValidateTestrunnerFlags(oReenable, false); err != nil {
		t.Errorf("ValidateTestrunnerFlags falsely rejected --no-cleanup --no-cleanup=false --cleanup-after: %v", err)
	}
	oConflictWait := DefaultTestrunnerOptions()
	oConflictWait.CleanupAfter = true
	oConflictWait.WaitForCompletion = false
	oConflictWait.WaitForCompletionExplicitFalse = true
	if err := ValidateTestrunnerFlags(oConflictWait, false); err == nil {
		t.Errorf("ValidateTestrunnerFlags accepted --cleanup-after + --no-wait-for-completion")
	}
	oConflictWaitArgv := DefaultTestrunnerOptions()
	oConflictWaitArgv.CleanupAfter = true
	oConflictWaitArgv.RawArgv = []string{"--cleanup-after", "--no-watch"}
	if err := ValidateTestrunnerFlags(oConflictWaitArgv, false); err == nil {
		t.Errorf("ValidateTestrunnerFlags accepted --cleanup-after + --no-watch via RawArgv")
	}
}

func TestMultiKueueReplayErrorPreservesOutageReportForRestore(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var (
		scaleMu       sync.Mutex
		scaleHistory  []int32
		scaledDownCh  = make(chan struct{})
		scaledDownPin sync.Once
	)
	hostSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodPatch && strings.HasSuffix(r.URL.Path, "/deployments/kwok-kube-apiserver") {
			body, _ := io.ReadAll(r.Body)
			var patch struct {
				Spec struct {
					Replicas int32 `json:"replicas"`
				} `json:"spec"`
			}
			_ = json.Unmarshal(body, &patch)
			scaleMu.Lock()
			scaleHistory = append(scaleHistory, patch.Spec.Replicas)
			scaleMu.Unlock()
			if patch.Spec.Replicas == 0 {
				scaledDownPin.Do(func() { close(scaledDownCh) })
			}
			_, _ = fmt.Fprintf(w, `{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":"kwok-kube-apiserver"},"spec":{"replicas":%d}}`, patch.Spec.Replicas)
			return
		}
		if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/pods") {
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"PodList","items":[]}`))
			return
		}
		_, _ = w.Write([]byte(`{}`))
	}))
	defer hostSrv.Close()

	mgrSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/clusterqueues") {
			// Wait until worker w1 has been scaled down to 0 before failing the next infra event.
			select {
			case <-scaledDownCh:
			case <-ctx.Done():
			}
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"kind":"Status","status":"Failure","code":403,"message":"simulated replay failure"}`))
			return
		}
		if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/clusterqueues/cq-fail") {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"kind":"Status","status":"Failure","code":404,"reason":"NotFound"}`))
			return
		}
		if r.Method == http.MethodGet {
			_, _ = w.Write([]byte(`{"items":[]}`))
			return
		}
		_, _ = w.Write([]byte(`{}`))
	}))
	defer mgrSrv.Close()

	hostClient, err := k8sclient.NewHostClientFromConfig(&rest.Config{
		Host:          hostSrv.URL,
		ContentConfig: rest.ContentConfig{ContentType: "application/json"},
	})
	if err != nil {
		t.Fatal(err)
	}
	mgrCC, err := k8sclient.NewChamberClientFromConfig(&rest.Config{
		Host:          mgrSrv.URL,
		ContentConfig: rest.ContentConfig{ContentType: "application/json"},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgrCC.Close()

	mgrCM, err := chamber.NewChamberManager(chamber.ChamberOptions{
		ChamberNamespace: "chamber-mk-mgr-err",
		ChamberClient:    mgrCC,
		Out:              &bytes.Buffer{},
		ErrOut:           &bytes.Buffer{},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgrCM.Close()

	w1CM, err := chamber.NewChamberManager(chamber.ChamberOptions{
		ChamberNamespace: "chamber-mk-w1-err",
		HostClient:       hostClient,
		Out:              &bytes.Buffer{},
		ErrOut:           &bytes.Buffer{},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer w1CM.Close()

	fed := &chamber.MultiKueueFederation{
		Manager: mgrCM,
		Workers: map[string]*chamber.ChamberManager{"w1": w1CM},
		Topology: &chamber.MultiKueueTopology{
			ManagerNamespace: "chamber-mk-mgr-err",
			Workers:          []chamber.WorkerChamberSpec{{ClusterName: "w1", ChamberNamespace: "chamber-mk-w1-err"}},
		},
	}
	mkBundle := &MultiKueueScenarioBundle{
		Management: &ScenarioBundle{
			WorkloadNamespaces: []string{"default"},
			ScheduledInfraEvents: []ScheduledInfraEvent{
				{
					TargetWallOffsetSec: 0.0,
					Seq:                 1,
					EventType:           "Update",
					ObjectKind:          "MultiKueueCluster",
					Name:                "w1",
					Manifest: &unstructured.Unstructured{Object: map[string]any{
						"apiVersion": "kueue.x-k8s.io/v1beta2",
						"kind":       "MultiKueueCluster",
						"metadata": map[string]any{
							"name":        "w1",
							"annotations": map[string]any{ClusterOutageAnnotation: "true"},
						},
					}},
				},
				{
					TargetWallOffsetSec: 0.02,
					Seq:                 2,
					EventType:           "New",
					ObjectKind:          "ClusterQueue",
					Name:                "cq-fail",
					Manifest: &unstructured.Unstructured{Object: map[string]any{
						"apiVersion": "kueue.x-k8s.io/v1beta2",
						"kind":       "ClusterQueue",
						"metadata":   map[string]any{"name": "cq-fail"},
					}},
				},
			},
		},
		Workers: map[string]*MultiKueueWorkerBundle{
			"w1": {ClusterName: "w1", Bundle: &ScenarioBundle{WorkloadNamespaces: []string{"default"}}},
		},
		WorkerOrder: []string{"w1"},
		Topology:    fed.Topology,
	}

	mirroredOffline := map[string]bool{}
	res, _, replayErr := RunMultiKueueScenarioReplay(ctx, fed, mkBundle, MultiKueueReplayOptions{
		StatusIntervalSec: 5.0,
		WaitForCompletion: true,
		OfflineWorkers:    mirroredOffline,
		Speedup:           1.0,
		EnableWatchCache:  false,
		Out:               &bytes.Buffer{},
		ErrOut:            &bytes.Buffer{},
	})
	if replayErr == nil {
		t.Fatalf("expected replay error from simulated 403 ClusterQueue create")
	}
	if res.OutageReport == nil || !res.OutageReport.OfflineWorkers["w1"] {
		t.Fatalf("expected partial OutageReport to retain offline worker w1 on replay error, got %+v", res.OutageReport)
	}
	if !mirroredOffline["w1"] {
		t.Errorf("expected opts.OfflineWorkers to be mirrored with w1 on replay error, got %+v", mirroredOffline)
	}

	restoreSimulatedOutageWorkers(ctx, fed, res.OutageReport.OfflineWorkers, &bytes.Buffer{}, &bytes.Buffer{})
	scaleMu.Lock()
	gotScales := append([]int32(nil), scaleHistory...)
	scaleMu.Unlock()
	if len(gotScales) != 2 || gotScales[0] != 0 || gotScales[1] != 1 {
		t.Fatalf("expected w1 kwok-kube-apiserver scale sequence [0, 1], got %v", gotScales)
	}
}

func TestLeaderWorkerSetReplicaBoundRejectsOversized(t *testing.T) {
	if got, err := parseBoundedLWSReplicas(json.Number("2"), "default", "ok-lws", 1); err != nil || got != 2 {
		t.Fatalf("parseBoundedLWSReplicas(json.Number(2)) = (%d, %v), want (2, nil)", got, err)
	}
	badReplicas := []any{
		MaxLeaderWorkerSetReplicas + 1,
		1_000_000_000,
		float64(1e20),
		json.Number("1e309"),
		math.Inf(1),
		math.Inf(-1),
		math.NaN(),
		float32(math.Inf(1)),
		"999999999999999999999",
		"1e309",
	}
	for _, rawRep := range badReplicas {
		if _, err := parseBoundedLWSReplicas(rawRep, "default", "huge-lws", 1); err == nil {
			t.Errorf("parseBoundedLWSReplicas accepted invalid/oversized replicas=%#v", rawRep)
		}
		rawLWS := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "leaderworkerset.x-k8s.io/v1",
			"kind":       "LeaderWorkerSet",
			"metadata":   map[string]any{"name": "huge-lws", "namespace": "default"},
			"spec": map[string]any{
				"replicas": rawRep,
				"leaderWorkerTemplate": map[string]any{
					"size":           int64(1),
					"workerTemplate": map[string]any{"spec": map[string]any{"containers": []any{map[string]any{"name": "w", "image": "pause"}}}},
				},
			},
		}}
		sw := ScheduledWorkflow{
			Seq:        1,
			ObjectKind: "LeaderWorkerSet",
			Name:       "huge-lws",
			Namespace:  "default",
			Manifest: &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "jobset.x-k8s.io/v1alpha2",
				"kind":       "JobSet",
				"metadata":   map[string]any{"name": "huge-lws", "namespace": "default"},
				"spec":       map[string]any{"replicatedJobs": []any{map[string]any{"name": "worker", "replicas": int64(1)}}},
			}},
		}
		nextSeq := 2
		if _, err := expandLeaderWorkerSetScheduledItems(sw, rawLWS, &nextSeq); err == nil {
			t.Errorf("expandLeaderWorkerSetScheduledItems accepted oversized replicas=%#v", rawRep)
		}
		if _, err := materializeInitialWorkloadsForCandidate(
			&admittedInitialCandidate{Namespace: "default", Kind: "LeaderWorkerSet", Name: "huge-lws", RawObj: rawLWS},
			nil, 0, &nextSeq, "lq-a", "cq-a", &parsedInfra{},
			map[string]map[string]bool{}, map[string]map[string]bool{},
			"2026-01-01T00:00:00Z", nil, initialBuildOptions{},
		); err == nil {
			t.Errorf("materializeInitialWorkloadsForCandidate accepted oversized replicas=%#v", rawRep)
		}
	}

	// Direct synthesis and deployment bootstrap bounds checks (including overflowing replicas*size).
	piBound := &parsedInfra{
		CQs: map[string]*kueuev1beta2.ClusterQueue{"cq-a": {ObjectMeta: metav1.ObjectMeta{Name: "cq-a"}}},
	}
	synthCases := []struct {
		name string
		cand *admittedInitialCandidate
	}{
		{
			name: "LWS-replicas-times-size",
			cand: &admittedInitialCandidate{
				Namespace: "default", Kind: "LeaderWorkerSet", Name: "huge-lws-size", FromWorkflowsJSON: true,
				RawObj: &unstructured.Unstructured{Object: map[string]any{"spec": map[string]any{"replicas": int64(1000), "leaderWorkerTemplate": map[string]any{"size": int64(200)}}}},
			},
		},
		{
			name: "LWS-mul-overflow",
			cand: &admittedInitialCandidate{
				Namespace: "default", Kind: "LeaderWorkerSet", Name: "huge-lws-ovf", FromWorkflowsJSON: true,
				RawObj: &unstructured.Unstructured{Object: map[string]any{"spec": map[string]any{"replicas": int64(math.MaxInt/2 + 2), "leaderWorkerTemplate": map[string]any{"size": int64(4)}}}},
			},
		},
		{
			name: "Job-parallelism",
			cand: &admittedInitialCandidate{
				Namespace: "default", Kind: "Job", Name: "huge-job", FromWorkflowsJSON: true,
				RawObj: &unstructured.Unstructured{Object: map[string]any{"spec": map[string]any{"parallelism": int64(1_000_000_000)}}},
			},
		},
		{
			name: "PodGroup-total-count",
			cand: &admittedInitialCandidate{
				Namespace: "default", Kind: "PodGroup", Name: "huge-pg", FromWorkflowsJSON: true,
				MemberObjs: []*unstructured.Unstructured{{Object: map[string]any{
					"metadata": map[string]any{"name": "p0", "annotations": map[string]any{"kueue.x-k8s.io/pod-group-total-count": "1000000000"}},
					"spec":     map[string]any{"containers": []any{map[string]any{"name": "c", "resources": map[string]any{"requests": map[string]any{"cpu": "1"}}}}},
				}}},
			},
		},
		{
			name: "PodGroup-total-count-overflow",
			cand: &admittedInitialCandidate{
				Namespace: "default", Kind: "PodGroup", Name: "huge-pg-ovf", FromWorkflowsJSON: true,
				MemberObjs: []*unstructured.Unstructured{{Object: map[string]any{
					"metadata": map[string]any{"name": "p0", "annotations": map[string]any{"kueue.x-k8s.io/pod-group-total-count": "999999999999999999999"}},
					"spec":     map[string]any{"containers": []any{map[string]any{"name": "c", "resources": map[string]any{"requests": map[string]any{"cpu": "1"}}}}},
				}}},
			},
		},
	}
	for _, tc := range synthCases {
		if _, err := synthesizeMissingT0Pods(tc.cand, nil, "lq-a", "cq-a", piBound, map[string]map[string]float64{}, initialBuildOptions{Speedup: 1, DefaultExecSec: 10}); err == nil {
			t.Errorf("synthesizeMissingT0Pods accepted oversized %s", tc.name)
		}
	}
	hugeDepCand := &admittedInitialCandidate{
		Namespace: "default", Kind: "Deployment", Name: "huge-dep", FromWorkflowsJSON: true,
		RawObj: &unstructured.Unstructured{Object: map[string]any{"metadata": map[string]any{"name": "huge-dep", "namespace": "default"}, "spec": map[string]any{"replicas": int64(1_000_000_000)}}},
	}
	if _, err := bootstrapInitialDeployment(hugeDepCand, nil, "lq-a", "cq-a", piBound, map[string]map[string]float64{}, initialBuildOptions{Speedup: 1}); err == nil {
		t.Errorf("bootstrapInitialDeployment accepted Deployment with replicas=1_000_000_000")
	}

	// End-to-end LoadScenarioBundle (used by --dry-run) must reject oversized LWS/Job/Deployment specs without panicking.
	infraDocs := []any{
		map[string]any{"timestamp": "2026-01-01T00:00:00Z", "eventType": "New", "payload": map[string]any{
			"apiVersion": "v1", "kind": "Node", "metadata": map[string]any{"name": "n1"},
			"status": map[string]any{"capacity": map[string]any{"cpu": "4", "memory": "8Gi"}, "allocatable": map[string]any{"cpu": "4", "memory": "8Gi"}},
		}},
		map[string]any{"timestamp": "2026-01-01T00:00:00Z", "eventType": "New", "payload": map[string]any{
			"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "ResourceFlavor", "metadata": map[string]any{"name": "default-flavor"},
		}},
		map[string]any{"timestamp": "2026-01-01T00:00:00Z", "eventType": "New", "payload": map[string]any{
			"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "ClusterQueue", "metadata": map[string]any{"name": "cq-a"},
			"spec": map[string]any{"resourceGroups": []any{map[string]any{"coveredResources": []any{"cpu"}, "flavors": []any{map[string]any{"name": "default-flavor", "resources": []any{map[string]any{"name": "cpu", "nominalQuota": "4"}}}}}}},
		}},
		map[string]any{"timestamp": "2026-01-01T00:00:00Z", "eventType": "New", "payload": map[string]any{
			"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "LocalQueue", "metadata": map[string]any{"name": "lq-a", "namespace": "default"},
			"spec": map[string]any{"clusterQueue": "cq-a"},
		}},
	}
	e2eCases := []struct {
		name  string
		event map[string]any
	}{
		{
			name: "NotAdmitted-LWS",
			event: map[string]any{
				"timestamp": "2026-01-01T00:00:10Z", "eventType": "New", "workloadState": "NotAdmitted",
				"payload": map[string]any{
					"objectKind": "LeaderWorkerSet", "name": "huge-lws", "namespace": "default",
					"object": map[string]any{
						"apiVersion": "leaderworkerset.x-k8s.io/v1", "kind": "LeaderWorkerSet",
						"metadata": map[string]any{"name": "huge-lws", "namespace": "default", "labels": map[string]any{"kueue.x-k8s.io/queue-name": "lq-a"}},
						"spec": map[string]any{
							"replicas": 1_000_000_000,
							"leaderWorkerTemplate": map[string]any{
								"size":           1,
								"workerTemplate": map[string]any{"spec": map[string]any{"containers": []any{map[string]any{"name": "w", "image": "pause", "resources": map[string]any{"requests": map[string]any{"cpu": "1"}}}}}},
							},
						},
					},
				},
			},
		},
		{
			name: "T0-Admitted-LWS",
			event: map[string]any{
				"timestamp": "2026-01-01T00:00:00Z", "eventType": "New", "workloadState": "Admitted",
				"payload": map[string]any{
					"objectKind": "LeaderWorkerSet", "name": "huge-lws-t0", "namespace": "default",
					"object": map[string]any{
						"apiVersion": "leaderworkerset.x-k8s.io/v1", "kind": "LeaderWorkerSet",
						"metadata": map[string]any{"name": "huge-lws-t0", "namespace": "default", "labels": map[string]any{"kueue.x-k8s.io/queue-name": "lq-a"}},
						"spec": map[string]any{
							"replicas": 1_000_000_000,
							"leaderWorkerTemplate": map[string]any{
								"size":           1,
								"workerTemplate": map[string]any{"spec": map[string]any{"containers": []any{map[string]any{"name": "w", "image": "pause", "resources": map[string]any{"requests": map[string]any{"cpu": "1"}}}}}},
							},
						},
					},
				},
			},
		},
		{
			name: "T0-Admitted-Job",
			event: map[string]any{
				"timestamp": "2026-01-01T00:00:00Z", "eventType": "New", "workloadState": "Admitted",
				"payload": map[string]any{
					"objectKind": "Job", "name": "huge-job-t0", "namespace": "default",
					"object": map[string]any{
						"apiVersion": "batch/v1", "kind": "Job",
						"metadata": map[string]any{"name": "huge-job-t0", "namespace": "default", "labels": map[string]any{"kueue.x-k8s.io/queue-name": "lq-a"}},
						"spec": map[string]any{
							"parallelism": 1_000_000_000,
							"template":    map[string]any{"spec": map[string]any{"containers": []any{map[string]any{"name": "c", "image": "pause", "resources": map[string]any{"requests": map[string]any{"cpu": "1"}}}}}},
						},
					},
				},
			},
		},
		{
			name: "T0-Admitted-Deployment",
			event: map[string]any{
				"timestamp": "2026-01-01T00:00:00Z", "eventType": "New", "workloadState": "Admitted",
				"payload": map[string]any{
					"objectKind": "Deployment", "name": "huge-dep-t0", "namespace": "default",
					"object": map[string]any{
						"apiVersion": "apps/v1", "kind": "Deployment",
						"metadata": map[string]any{"name": "huge-dep-t0", "namespace": "default", "labels": map[string]any{"kueue.x-k8s.io/queue-name": "lq-a"}},
						"spec": map[string]any{
							"replicas": 1_000_000_000,
							"template": map[string]any{"spec": map[string]any{"containers": []any{map[string]any{"name": "c", "image": "pause", "resources": map[string]any{"requests": map[string]any{"cpu": "1"}}}}}},
						},
					},
				},
			},
		},
	}
	for _, tc := range e2eCases {
		scDir := t.TempDir()
		writeJSONLFile(t, filepath.Join(scDir, "infra.json"), infraDocs)
		writeJSONLFile(t, filepath.Join(scDir, "workflows.json"), []any{tc.event})
		if _, err := LoadScenarioBundle(LoadScenarioOptions{ScenarioDir: scDir, Speedup: 1.0, MissingDurationPolicy: "fallback", DefaultExecSec: 10}); err == nil {
			t.Errorf("LoadScenarioBundle accepted oversized %s", tc.name)
		}
	}
}
