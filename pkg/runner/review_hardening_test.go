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
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"k8s.io/client-go/rest"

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
			for _, rawRJ := range asSlice(asMap(sw.Manifest["spec"])["replicatedJobs"]) {
				if rep := asInt(asMap(rawRJ)["replicas"], -1); rep != 1 {
					t.Errorf("replica %q replicatedJob replicas = %d, want 1", sw.Name, rep)
				}
			}
		}
		if sw.Name == "seq-job-1" {
			foundWaveJob = true
			if sw.PodCount != 1 {
				t.Errorf("omitted-parallelism Job PodCount = %d, want 1 (not completions=10)", sw.PodCount)
			}
			mAnn := asMap(asMap(sw.Manifest["metadata"])["annotations"])
			if gotWaves := asString(mAnn["kueue-optimizer.gke.io/pod-waves"]); gotWaves != "10" {
				t.Errorf("omitted-parallelism Job pod-waves = %q, want 10", gotWaves)
			}
			if gotExec := asString(mAnn["kueue-optimizer.gke.io/pod-execution-time-seconds"]); gotExec != "10" {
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
		if asString(doc["kind"]) == "WorkloadPriorityClass" && schema.MetaName(doc) == "undeclared-prio-a" {
			foundWPC = true
			if val := asInt(doc["value"], -999); val != 0 {
				t.Fatalf("synthesized WorkloadPriorityClass value = %d, want neutral 0", val)
			}
		}
		if asString(doc["kind"]) == "PriorityClass" && schema.MetaName(doc) == "undeclared-k8s-pc" {
			foundK8sPC = true
			if val := asInt(doc["value"], -999); val != 0 {
				t.Fatalf("synthesized PriorityClass value = %d, want neutral 0", val)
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
			{Namespace: "default", ObjectKind: "Deployment", Name: "web", Manifest: map[string]any{"kind": "Deployment", "metadata": map[string]any{"name": "web", "namespace": "default"}}},
		},
	}
	s := newSingleClusterReplayState(mgr, bundle, ReplayOptions{Speedup: 1.0})
	wk := [2]string{"default", "deployment-web-abc"}
	s.liveServingWLs[wk] = liveServingEntry{
		DeploymentName: "web",
		Doc: map[string]any{
			"apiVersion": "kueue.x-k8s.io/v1beta2",
			"kind":       "Workload",
			"metadata":   map[string]any{"name": wk[1], "namespace": wk[0]},
			"status": map[string]any{
				"conditions": []any{
					map[string]any{"type": "Admitted", "status": "True", "reason": "Admitted"},
				},
			},
		},
	}

	// Sync with empty live workload list (workload vanished unexpectedly without clean scale-down or node failure).
	s.syncServingWorkloads(context.Background(), nil, []map[string]any{}, nil)

	retDoc, ok := s.retiredServingWorkloads[wk]
	if !ok {
		t.Fatalf("expected disappeared serving workload recorded in retiredServingWorkloads")
	}
	if schema.HasConditionTrue(retDoc, "Evicted") {
		t.Fatalf("disappeared serving workload must NOT fabricate Evicted=True/Preempted: %+v", retDoc)
	}
	fin := schema.GetCondition(retDoc, "Finished")
	if fin == nil || asString(fin["status"]) != "True" || asString(fin["reason"]) != "GarbageCollected" {
		t.Fatalf("expected Finished=True reason=GarbageCollected, got %+v", fin)
	}
	adm := schema.GetCondition(retDoc, "Admitted")
	if adm == nil || asString(adm["reason"]) == "Unsuspended" {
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
			seenDeleteAPIVer = asString(obj["apiVersion"])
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

	cc, err := k8sclient.NewChamberClientFromConfig(&rest.Config{Host: srv.URL}, nil)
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
