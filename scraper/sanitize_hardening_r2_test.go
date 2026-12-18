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

package main

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/utils/ptr"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
)

func TestNodeAndTopologyAnonymizationAcrossModes(t *testing.T) {
	salt := bytes.Repeat([]byte{0x53}, 32)
	const (
		rawNode      = testSecretNamePrefix + "node-0"
		rawNodeAlt   = testSecretNamePrefix + "node-1"
		rawTopology  = testSecretNamePrefix + "topo-7level"
		rawNodePool  = testSecretNamePrefix + "pool-tpu"
		rawResv      = testSecretNamePrefix + "resv-cust"
		rawFlavor    = testSecretNamePrefix + "rf-tpu"
		rawZone      = "us-central1-a"
		rawHostPfx   = testSecretNamePrefix + "rack-"
		rawHostRootA = "a"
		rawHostRootB = "b"
		rawHostSfx   = "-0"
	)

	type modeCase struct {
		name       string
		hasher     SensitiveDataHasher
		expectFull bool
	}
	modes := []modeCase{
		{name: "noop", hasher: NewNoopHasher()},
		{name: "hash-names", hasher: NewSensitiveDataHasherWithOptions(HasherOptions{Salt: salt, FullAnonymization: false})},
		{name: "full-anonymization", hasher: NewSensitiveDataHasherWithOptions(HasherOptions{Salt: salt, FullAnonymization: true}), expectFull: true},
	}

	wantVal := func(h SensitiveDataHasher, raw string, hashed bool) string {
		if !hashed {
			return raw
		}
		return h.HashName(raw)
	}

	for _, tc := range modes {
		t.Run(tc.name, func(t *testing.T) {
			nodeObj := &corev1.Node{
				ObjectMeta: metav1.ObjectMeta{
					Name: rawNode,
					Labels: map[string]string{
						"kubernetes.io/hostname":            rawNode,
						"cloud.google.com/gke-nodepool":     rawNodePool,
						"cloud.google.com/reservation-name": rawResv,
						"topology.kubernetes.io/zone":       rawZone,
					},
				},
			}
			sanNode := SanitizeNode(nodeObj, tc.hasher)
			gotNodeName := (sanNode["metadata"].(map[string]any))["name"].(string)
			wantNodeName := wantVal(tc.hasher, rawNode, tc.expectFull)
			if gotNodeName != wantNodeName {
				t.Errorf("SanitizeNode metadata.name = %q, want %q", gotNodeName, wantNodeName)
			}
			gotNodeLabels := (sanNode["metadata"].(map[string]any))["labels"].(map[string]any)
			if gotNodeLabels["kubernetes.io/hostname"] != wantNodeName {
				t.Errorf("SanitizeNode hostname label = %v, want %q", gotNodeLabels["kubernetes.io/hostname"], wantNodeName)
			}
			wantPool := wantVal(tc.hasher, rawNodePool, tc.expectFull)
			if gotNodeLabels["cloud.google.com/gke-nodepool"] != wantPool {
				t.Errorf("SanitizeNode gke-nodepool label = %v, want %q", gotNodeLabels["cloud.google.com/gke-nodepool"], wantPool)
			}
			wantResv := wantVal(tc.hasher, rawResv, tc.expectFull)
			if gotNodeLabels["cloud.google.com/reservation-name"] != wantResv {
				t.Errorf("SanitizeNode reservation-name label = %v, want %q", gotNodeLabels["cloud.google.com/reservation-name"], wantResv)
			}
			if gotNodeLabels["topology.kubernetes.io/zone"] != rawZone {
				t.Errorf("SanitizeNode topology.kubernetes.io/zone = %v, want plain %q", gotNodeLabels["topology.kubernetes.io/zone"], rawZone)
			}

			topoObj := &kueuev1beta2.Topology{
				ObjectMeta: metav1.ObjectMeta{Name: rawTopology},
				Spec: kueuev1beta2.TopologySpec{
					Levels: []kueuev1beta2.TopologyLevel{{NodeLabel: "kubernetes.io/hostname"}},
				},
			}
			sanTopo := SanitizeTopology(topoObj, tc.hasher)
			gotTopoName := (sanTopo["metadata"].(map[string]any))["name"].(string)
			wantTopoName := wantVal(tc.hasher, rawTopology, tc.expectFull)
			if gotTopoName != wantTopoName {
				t.Errorf("SanitizeTopology metadata.name = %q, want %q", gotTopoName, wantTopoName)
			}

			rfObj := &kueuev1beta2.ResourceFlavor{
				ObjectMeta: metav1.ObjectMeta{Name: rawFlavor},
				Spec: kueuev1beta2.ResourceFlavorSpec{
					NodeLabels:   map[string]string{"cloud.google.com/gke-nodepool": rawNodePool},
					TopologyName: ptr.To(kueuev1beta2.TopologyReference(rawTopology)),
				},
			}
			sanRF := SanitizeResourceFlavor(rfObj, tc.hasher)
			rfSpec := sanRF["spec"].(map[string]any)
			if rfSpec["topologyName"] != gotTopoName {
				t.Errorf("ResourceFlavor spec.topologyName = %v, want %q", rfSpec["topologyName"], gotTopoName)
			}
			if (rfSpec["nodeLabels"].(map[string]any))["cloud.google.com/gke-nodepool"] != wantPool {
				t.Errorf("ResourceFlavor spec.nodeLabels[gke-nodepool] = %v, want %q", rfSpec["nodeLabels"], wantPool)
			}

			podSpec := &corev1.PodSpec{
				NodeName: rawNode,
				NodeSelector: map[string]string{
					"kubernetes.io/hostname":            rawNode,
					"cloud.google.com/gke-nodepool":     rawNodePool,
					"cloud.google.com/reservation-name": rawResv,
				},
				Affinity: &corev1.Affinity{
					NodeAffinity: &corev1.NodeAffinity{
						RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
							NodeSelectorTerms: []corev1.NodeSelectorTerm{{
								MatchExpressions: []corev1.NodeSelectorRequirement{{
									Key:      "kubernetes.io/hostname",
									Operator: corev1.NodeSelectorOpIn,
									Values:   []string{rawNode},
								}},
								MatchFields: []corev1.NodeSelectorRequirement{
									{
										Key:      "metadata.name",
										Operator: corev1.NodeSelectorOpIn,
										Values:   []string{rawNode, rawNodeAlt},
									},
									{
										Key:      "status.phase",
										Operator: corev1.NodeSelectorOpIn,
										Values:   []string{"Running"},
									},
								},
							}},
						},
					},
				},
				Containers: []corev1.Container{{Name: "c", Image: "img:1"}},
			}
			SanitizePodSpec(podSpec, DefaultPauseImage, tc.hasher)
			if podSpec.NodeName != wantNodeName {
				t.Errorf("SanitizePodSpec NodeName = %q, want %q", podSpec.NodeName, wantNodeName)
			}
			if podSpec.NodeSelector["kubernetes.io/hostname"] != wantNodeName ||
				podSpec.NodeSelector["cloud.google.com/gke-nodepool"] != wantPool ||
				podSpec.NodeSelector["cloud.google.com/reservation-name"] != wantResv {
				t.Errorf("SanitizePodSpec NodeSelector = %+v", podSpec.NodeSelector)
			}
			term := podSpec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms[0]
			if term.MatchExpressions[0].Values[0] != wantNodeName {
				t.Errorf("NodeAffinity matchExpressions[0] = %v, want %q", term.MatchExpressions[0].Values, wantNodeName)
			}
			if term.MatchFields[0].Values[0] != wantNodeName || term.MatchFields[0].Values[1] != wantVal(tc.hasher, rawNodeAlt, tc.expectFull) {
				t.Errorf("NodeAffinity matchFields[metadata.name] = %v", term.MatchFields[0].Values)
			}
			if term.MatchFields[1].Values[0] != "Running" {
				t.Errorf("NodeAffinity matchFields[status.phase] mutated: %v", term.MatchFields[1].Values)
			}

			podPayload := BuildScrapedPodPayload(&corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "p0", Namespace: "default"},
				Spec:       corev1.PodSpec{NodeName: rawNode},
			}, time.Unix(100, 0).UTC(), nil, tc.hasher)
			if podPayload.Placement != wantNodeName {
				t.Errorf("BuildScrapedPodPayload Placement = %q, want %q", podPayload.Placement, wantNodeName)
			}

			psas := SanitizePodSetAssignments([]kueuev1beta2.PodSetAssignment{{
				Name:  "worker",
				Count: ptr.To[int32](2),
				TopologyAssignment: &kueuev1beta2.TopologyAssignment{
					Levels: []string{"kubernetes.io/hostname"},
					Slices: []kueuev1beta2.TopologyAssignmentSlice{
						{
							DomainCount:    1,
							ValuesPerLevel: []kueuev1beta2.TopologyAssignmentSliceLevelValues{{Universal: ptr.To(rawNode)}},
							PodCounts:      kueuev1beta2.TopologyAssignmentSlicePodCounts{Universal: ptr.To[int32](1)},
						},
						{
							DomainCount: 2,
							ValuesPerLevel: []kueuev1beta2.TopologyAssignmentSliceLevelValues{{
								Individual: &kueuev1beta2.TopologyAssignmentSliceLevelIndividualValues{
									Prefix: ptr.To(rawHostPfx),
									Suffix: ptr.To(rawHostSfx),
									Roots:  []string{rawHostRootA, rawHostRootB},
								},
							}},
							PodCounts: kueuev1beta2.TopologyAssignmentSlicePodCounts{Universal: ptr.To[int32](1)},
						},
					},
				},
			}}, tc.hasher)
			ta := psas[0].TopologyAssignment
			if *ta.Slices[0].ValuesPerLevel[0].Universal != wantNodeName {
				t.Errorf("TopologyAssignment Universal hostname = %q, want %q", *ta.Slices[0].ValuesPerLevel[0].Universal, wantNodeName)
			}
			ind := ta.Slices[1].ValuesPerLevel[0].Individual
			if tc.expectFull {
				if ind.Prefix != nil || ind.Suffix != nil {
					t.Errorf("expected nil prefix/suffix under full-anonymization, got prefix=%v suffix=%v", ind.Prefix, ind.Suffix)
				}
				wantA := tc.hasher.HashName(rawHostPfx + rawHostRootA + rawHostSfx)
				wantB := tc.hasher.HashName(rawHostPfx + rawHostRootB + rawHostSfx)
				if !slices.Equal(ind.Roots, []string{wantA, wantB}) {
					t.Errorf("TopologyAssignment Individual roots = %v, want [%q, %q]", ind.Roots, wantA, wantB)
				}
			} else {
				if ind.Prefix == nil || *ind.Prefix != rawHostPfx || ind.Suffix == nil || *ind.Suffix != rawHostSfx || !slices.Equal(ind.Roots, []string{rawHostRootA, rawHostRootB}) {
					t.Errorf("expected Individual values unchanged outside full-anonymization, got %+v", ind)
				}
			}

			if gotShould := tc.hasher.ShouldHashLabel("kubernetes.io/hostname"); gotShould != tc.expectFull {
				t.Errorf("ShouldHashLabel(kubernetes.io/hostname) = %v, want %v", gotShould, tc.expectFull)
			}
			if tc.expectFull {
				if gotNodeName != podPayload.Placement ||
					gotNodeName != podSpec.NodeName ||
					gotNodeName != gotNodeLabels["kubernetes.io/hostname"] ||
					gotNodeName != term.MatchFields[0].Values[0] {
					t.Errorf("full-anonymization node digests diverged: node=%q placement=%q spec=%q label=%v matchFields=%q",
						gotNodeName, podPayload.Placement, podSpec.NodeName, gotNodeLabels["kubernetes.io/hostname"], term.MatchFields[0].Values[0])
				}
			}

			// Protected-value fallback: after SanitizeNode registers the raw node name,
			// an unrelated label repeating the raw node name is hashed under full-anonymization.
			gotDedicated := SanitizeInfraLabels(map[string]string{"dedicated": rawNode}, tc.hasher)["dedicated"]
			if gotDedicated != wantNodeName {
				t.Errorf("SanitizeInfraLabels dedicated = %q, want %q", gotDedicated, wantNodeName)
			}
			gotAnn := FilterAnnotations(map[string]string{"kubernetes.io/hostname": rawNode}, tc.hasher)
			if gotAnn["kubernetes.io/hostname"] != wantNodeName {
				t.Errorf("FilterAnnotations kubernetes.io/hostname = %q, want %q", gotAnn["kubernetes.io/hostname"], wantNodeName)
			}
		})
	}
}

func TestTASLabelKeyAnnotationsStayPlainWhenProtectedNameMatches(t *testing.T) {
	salt := bytes.Repeat([]byte{0x61}, 32)
	const topoAndLabelKey = "rack"

	type modeCase struct {
		name       string
		hasher     SensitiveDataHasher
		expectFull bool
	}
	modes := []modeCase{
		{name: "noop", hasher: NewNoopHasher()},
		{name: "hash-names", hasher: NewSensitiveDataHasherWithOptions(HasherOptions{Salt: salt, FullAnonymization: false})},
		{name: "full-anonymization", hasher: NewSensitiveDataHasherWithOptions(HasherOptions{Salt: salt, FullAnonymization: true}), expectFull: true},
	}

	for _, tc := range modes {
		t.Run(tc.name, func(t *testing.T) {
			topo := &kueuev1beta2.Topology{
				ObjectMeta: metav1.ObjectMeta{Name: topoAndLabelKey},
				Spec: kueuev1beta2.TopologySpec{
					Levels: []kueuev1beta2.TopologyLevel{
						{NodeLabel: topoAndLabelKey},
						{NodeLabel: "kubernetes.io/hostname"},
					},
				},
			}
			sanTopo := SanitizeTopology(topo, tc.hasher)
			levels := (sanTopo["spec"].(map[string]any))["levels"].([]any)
			if got := (levels[0].(map[string]any))["nodeLabel"]; got != topoAndLabelKey {
				t.Errorf("Topology.spec.levels[0].nodeLabel = %v, want plain %q", got, topoAndLabelKey)
			}

			gotAnn := FilterAnnotations(map[string]string{
				KueuePodSetRequiredTopologyAnnot:           topoAndLabelKey,
				KueuePodSetPreferredTopologyAnnot:          topoAndLabelKey,
				KueuePodSetUnconstrainedTopologyAnnot:      "true",
				KueuePodSetSliceRequiredTopologyAnnot:      topoAndLabelKey,
				KueuePodSetSliceConstraintsAnnot:           topoAndLabelKey,
				"kueue.x-k8s.io/pod-group-pod-index-label": topoAndLabelKey,
				"k8s.io/topo-hint":                         topoAndLabelKey,
			}, tc.hasher)

			for _, key := range []string{
				KueuePodSetRequiredTopologyAnnot,
				KueuePodSetPreferredTopologyAnnot,
				KueuePodSetSliceRequiredTopologyAnnot,
				KueuePodSetSliceConstraintsAnnot,
				"kueue.x-k8s.io/pod-group-pod-index-label",
			} {
				if gotAnn[key] != topoAndLabelKey {
					t.Errorf("annotation %s = %q, want plain %q", key, gotAnn[key], topoAndLabelKey)
				}
			}
			if gotAnn[KueuePodSetUnconstrainedTopologyAnnot] != "true" {
				t.Errorf("annotation %s = %q, want \"true\"", KueuePodSetUnconstrainedTopologyAnnot, gotAnn[KueuePodSetUnconstrainedTopologyAnnot])
			}
			wantControl := topoAndLabelKey
			if tc.expectFull {
				wantControl = tc.hasher.HashName(topoAndLabelKey)
			}
			if gotAnn["k8s.io/topo-hint"] != wantControl {
				t.Errorf("control annotation k8s.io/topo-hint = %q, want %q", gotAnn["k8s.io/topo-hint"], wantControl)
			}
		})
	}
}

func TestFullAnonymizationSyntheticUpdateAndRelistDeleted(t *testing.T) {
	t0 := time.Date(2026, 8, 2, 12, 0, 0, 0, time.UTC)
	salt := bytes.Repeat([]byte{0x7a}, 32)
	const (
		rawNS   = testSecretNamePrefix + "syn-ns"
		rawLQ   = testSecretNamePrefix + "syn-lq"
		rawName = testSecretNamePrefix + "syn-job"
	)

	s := NewScraper(Config{
		HashNames:          true,
		FullAnonymization:  true,
		HashSalt:           salt,
		DisableKueueConfig: true,
	}, nil, nil, nil, nil, nil, nil, nil)

	wantNS := s.hasher.HashNameForKind("Namespace", rawNS)
	wantLQ := s.hasher.HashNameForKind("LocalQueue", rawLQ)
	wantName := s.hasher.HashName(rawName)
	wfKey := "LeaderWorkerSet/" + rawNS + "/" + rawName

	s.mu.Lock()
	s.ownerStates[wfKey] = WorkloadStateAdmitted
	s.workflowStates[wfKey] = &trackedWorkflowState{
		kind:           "LeaderWorkerSet",
		name:           wantName,
		rawName:        rawName,
		namespace:      rawNS,
		localQueueName: rawLQ,
		workloadState:  WorkloadStateNotAdmitted,
		creationTime:   metav1.NewTime(t0),
		lastPayload:    map[string]any{"kind": "LeaderWorkerSet"},
	}
	updates := s.emitSyntheticWorkflowUpdatesLocked(wfKey, "LeaderWorkerSet", rawName, rawNS, t0.Add(1*time.Second))
	s.mu.Unlock()

	if len(updates) != 1 || updates[0].EventType != EventUpdate {
		t.Fatalf("expected 1 synthetic EventUpdate, got %+v", updates)
	}
	if updates[0].Payload.Namespace != wantNS || updates[0].Payload.LocalQueueName != wantLQ {
		t.Errorf("synthetic EventUpdate leaked raw namespace/localQueueName: got (%q, %q), want (%q, %q)",
			updates[0].Payload.Namespace, updates[0].Payload.LocalQueueName, wantNS, wantLQ)
	}

	tmpDir := t.TempDir()
	wfLog, err := NewJSONEventLog(filepath.Join(tmpDir, "workflows.json"))
	if err != nil {
		t.Fatalf("NewJSONEventLog: %v", err)
	}
	s.workflowsLog = wfLog
	s.reconcileWorkflowDeletionsOnRelist("LeaderWorkerSet", map[string]bool{}, t0.Add(2*time.Second))
	_ = wfLog.Close()

	rawWf, err := os.ReadFile(filepath.Join(tmpDir, "workflows.json"))
	if err != nil {
		t.Fatalf("read workflows.json: %v", err)
	}
	evs := readJSONLines[WorkflowEvent](t, rawWf)
	if len(evs) != 1 || evs[0].EventType != EventDeleted {
		t.Fatalf("expected 1 relist EventDeleted, got %+v", evs)
	}
	if evs[0].Payload.Namespace != wantNS || evs[0].Payload.LocalQueueName != wantLQ {
		t.Errorf("relist EventDeleted leaked raw namespace/localQueueName: got (%q, %q), want (%q, %q)",
			evs[0].Payload.Namespace, evs[0].Payload.LocalQueueName, wantNS, wantLQ)
	}
	if strings.Contains(string(rawWf), rawNS) || strings.Contains(string(rawWf), rawLQ) || strings.Contains(string(rawWf), rawName) {
		t.Errorf("workflows.json leaked plaintext tokens:\n%s", string(rawWf))
	}
}

func TestDictionaryWriterPermissionsNewlineRejectionAndIncrementalAppend(t *testing.T) {
	tmpDir := t.TempDir()
	dictPath := filepath.Join(tmpDir, "anon.dict")

	// Pre-create with overly permissive 0644 mode; syncDictionary must reset it strictly to 0600.
	if err := os.WriteFile(dictPath, []byte("old stale\n"), 0o644); err != nil {
		t.Fatalf("seed 0644 file: %v", err)
	}

	salt := bytes.Repeat([]byte{0x55}, 32)
	s := NewScraper(Config{
		HashNames:          true,
		FullAnonymization:  true,
		DictionaryFile:     dictPath,
		HashSalt:           salt,
		DisableKueueConfig: true,
	}, nil, nil, nil, nil, nil, nil, nil)

	// Newlines / CR / NUL in original values must be rejected without forging extra dictionary lines.
	anonA := s.hasher.HashName("alpha")
	_ = s.hasher.HashName("forged\nh-0000 bad-inject")
	_ = s.hasher.HashName("cr\rinject")
	_ = s.hasher.HashName("nul\x00inject")

	if err := s.syncDictionary(); err != nil {
		t.Fatalf("initial syncDictionary failed: %v", err)
	}
	info, err := os.Stat(dictPath)
	if err != nil {
		t.Fatalf("stat dictionary: %v", err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Errorf("expected 0600 permissions even when pre-existing file was 0644, got %o", info.Mode().Perm())
	}
	firstBytes, err := os.ReadFile(dictPath)
	if err != nil {
		t.Fatalf("read firstBytes: %v", err)
	}
	wantFirst := anonA + " alpha\n"
	if string(firstBytes) != wantFirst {
		t.Fatalf("unexpected initial dictionary content:\ngot:  %q\nwant: %q", string(firstBytes), wantFirst)
	}

	// Incremental append: new entry adds only a new line without rewriting earlier lines.
	anonB := s.hasher.HashName("beta")
	if err := s.syncDictionary(); err != nil {
		t.Fatalf("incremental syncDictionary failed: %v", err)
	}
	secondBytes, err := os.ReadFile(dictPath)
	if err != nil {
		t.Fatalf("read secondBytes: %v", err)
	}
	wantSecond := wantFirst + anonB + " beta\n"
	if string(secondBytes) != wantSecond {
		t.Fatalf("unexpected incremental dictionary content:\ngot:  %q\nwant: %q", string(secondBytes), wantSecond)
	}

	// Idempotent no-op when no new entries were recorded.
	if err := s.syncDictionary(); err != nil {
		t.Fatalf("noop syncDictionary failed: %v", err)
	}
	thirdBytes, err := os.ReadFile(dictPath)
	if err != nil {
		t.Fatalf("read thirdBytes: %v", err)
	}
	if string(thirdBytes) != wantSecond {
		t.Fatalf("noop syncDictionary modified file: %q", string(thirdBytes))
	}

	// Refuse writing or appending through a symlink target.
	realTarget := filepath.Join(tmpDir, "real-target.txt")
	if err := os.WriteFile(realTarget, []byte("untouched\n"), 0o600); err != nil {
		t.Fatalf("write realTarget: %v", err)
	}
	symlinkPath := filepath.Join(tmpDir, "symlink.dict")
	if err := os.Symlink(realTarget, symlinkPath); err != nil {
		t.Fatalf("Symlink: %v", err)
	}
	sLink := NewScraper(Config{
		HashNames:          true,
		DictionaryFile:     symlinkPath,
		HashSalt:           salt,
		DisableKueueConfig: true,
	}, nil, nil, nil, nil, nil, nil, nil)
	sLink.hasher.HashName("gamma")
	if err := sLink.syncDictionary(); err == nil {
		t.Errorf("expected error when dictionary path is a symlink")
	}
	if targetData, _ := os.ReadFile(realTarget); string(targetData) != "untouched\n" {
		t.Errorf("symlink target was modified: %q", string(targetData))
	}
}

func TestPR28R2SanitizationHardeningAndNodeEfficiency(t *testing.T) {
	hasher := NewSensitiveDataHasher(nil, []byte("0123456789abcdef0123456789abcdef"))
	noop := NewNoopHasher()

	// 1. SanitizeAdmissionCheck preserves plain MultiKueueConfig name even with lowercase/mixed-case Kind.
	ac := &kueuev1beta2.AdmissionCheck{
		ObjectMeta: metav1.ObjectMeta{Name: "mk-ac"},
		Spec: kueuev1beta2.AdmissionCheckSpec{
			ControllerName: KueueMultiKueueControllerName,
			Parameters: &kueuev1beta2.AdmissionCheckParametersReference{
				APIGroup: "kueue.x-k8s.io",
				Kind:     "multikueueconfig",
				Name:     "mk-cfg-plain",
			},
		},
	}
	acMap := SanitizeAdmissionCheck(ac, hasher)
	specMap := acMap["spec"].(map[string]any)
	paramsMap := specMap["parameters"].(map[string]any)
	if paramsMap["name"] != "mk-cfg-plain" {
		t.Errorf("expected non-canonical kind multikueueconfig to keep plain parameter name, got %v", paramsMap["name"])
	}

	// 2. SanitizeStandaloneKueuePod strips admission-injected labels/annotations, topology gate,
	//    long-running-pod, and infinite-duration; LWS group-key/subgroup-key & kueue.x-k8s.io/workload labels are hashed.
	standalonePod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "raw-pod-name",
			Namespace: "ai-lab",
			Labels: map[string]string{
				KueueQueueLabel:                            "lq-a",
				KueueWorkloadAnnot:                         "raw-wl-secret",
				"kueue.x-k8s.io/cluster-queue-name":        "cq-a",
				"kueue.x-k8s.io/local-queue-name":          "lq-a",
				"kueue.x-k8s.io/podset":                    "main",
				"leaderworkerset.sigs.k8s.io/group-key":    "raw-lws-group-key",
				"leaderworkerset.sigs.k8s.io/subgroup-key": "raw-lws-subgroup-key",
			},
			Annotations: map[string]string{
				KueueWorkloadAnnot:                  "raw-wl-secret",
				KueueOptimizerLongRunningPodAnnot:   "true",
				KueueOptimizerInfiniteDurationAnnot: "true",
			},
		},
		Spec: corev1.PodSpec{
			SchedulingGates: []corev1.PodSchedulingGate{
				{Name: KueueAdmissionGateName},
				{Name: KueueTopologyGateName},
			},
			Containers: []corev1.Container{{Name: "c", Image: "secret/img:1"}},
		},
	}
	podMap := SanitizeStandaloneKueuePod(standalonePod, DefaultPauseImage, hasher)
	podJSONBytes, err := json.Marshal(podMap)
	if err != nil {
		t.Fatalf("marshal sanitized standalone pod: %v", err)
	}
	podJSON := string(podJSONBytes)
	for _, forbidden := range []string{
		"raw-wl-secret",
		"raw-lws-group-key",
		"raw-lws-subgroup-key",
		KueueTopologyGateName,
		"kueue.x-k8s.io/cluster-queue-name",
		KueueOptimizerLongRunningPodAnnot,
		KueueOptimizerInfiniteDurationAnnot,
	} {
		if strings.Contains(podJSON, forbidden) {
			t.Errorf("SanitizeStandaloneKueuePod leaked/retained %q in %s", forbidden, podJSON)
		}
	}
	if !strings.Contains(podJSON, KueueAdmissionGateName) {
		t.Errorf("expected SanitizeStandaloneKueuePod to keep %q scheduling gate", KueueAdmissionGateName)
	}
	// Verify labelKeysHoldingWorkloadNames hashes kueue.x-k8s.io/workload and LWS group/subgroup keys as labels.
	sanLabels := SanitizeLabels(map[string]string{
		KueueWorkloadAnnot:                         "wl-raw-name",
		"leaderworkerset.sigs.k8s.io/group-key":    "lws-gk-raw",
		"leaderworkerset.sigs.k8s.io/subgroup-key": "lws-sgk-raw",
	}, hasher)
	for k, rawVal := range map[string]string{
		KueueWorkloadAnnot:                         "wl-raw-name",
		"leaderworkerset.sigs.k8s.io/group-key":    "lws-gk-raw",
		"leaderworkerset.sigs.k8s.io/subgroup-key": "lws-sgk-raw",
	} {
		if sanLabels[k] != hasher.HashName(rawVal) {
			t.Errorf("expected label %q to be hashed to %q, got %q", k, hasher.HashName(rawVal), sanLabels[k])
		}
	}

	// Verify infinite-duration is also stripped from Job (non-Deployment) metadata & template.
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "j-inf",
			Namespace:   "ai-lab",
			Annotations: map[string]string{KueueOptimizerInfiniteDurationAnnot: "true"},
		},
		Spec: batchv1.JobSpec{
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{KueueOptimizerInfiniteDurationAnnot: "true"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "img"}}},
			},
		},
	}
	jobBytes, err := json.Marshal(SanitizeJob(job, DefaultPauseImage, noop))
	if err != nil {
		t.Fatalf("marshal sanitized job: %v", err)
	}
	if strings.Contains(string(jobBytes), KueueOptimizerInfiniteDurationAnnot) {
		t.Errorf("expected SanitizeJob to strip %s, got %s", KueueOptimizerInfiniteDurationAnnot, string(jobBytes))
	}

	// 3. scrubConditionMessage scrubs quoted tokens, space-delimited token, Basic, password/secret/apikey,
	//    IPv6 endpoints, and non-HTTP URLs under --hash-names=false (both Node and ExecutionTimePayload).
	//    Construct synthetic credentials dynamically so static secret scanners do not raise false positives.
	basicAuth := base64.StdEncoding.EncodeToString([]byte("user:pass"))
	tokDouble, tokSingle, tokSpace := "tok_double", "tok_single", "tok_space"
	pwVal, secretVal, apiKeyVal := "pw123", "s_val", "k999"
	msg := fmt.Sprintf(
		`dial failed at 12:34:56: %s=%q %s='%s' %s %s %s %s %s=%s %s=%q %s=%s [2001:db8:1::10]:6443 fd00::5 grpc://ctrl.corp:443 tcp://10.0.0.1:6443 wss://internal.corp/watch gs://priv-bkt/obj s3://corp-bkt/ckpt`,
		"token", tokDouble, "token", tokSingle, "token", tokSpace,
		"Basic", basicAuth, "password", pwVal, "secret", secretVal, "api_key", apiKeyVal,
	)
	scrubbed := scrubConditionMessage(msg, noop)
	for _, leak := range []string{
		tokDouble, tokSingle, tokSpace, basicAuth, pwVal, secretVal, apiKeyVal,
		"2001:db8:1::10", "fd00::5", "grpc://ctrl.corp:443", "tcp://10.0.0.1:6443",
		"wss://internal.corp/watch", "gs://priv-bkt/obj", "s3://corp-bkt/ckpt",
	} {
		if strings.Contains(scrubbed, leak) {
			t.Errorf("scrubConditionMessage leaked %q in %q", leak, scrubbed)
		}
	}
	if !strings.Contains(scrubbed, "12:34:56") {
		t.Errorf("expected scrubConditionMessage to preserve benign timestamp 12:34:56, got %q", scrubbed)
	}
	// PR #32: IPv4-mapped / IPv4-embedded IPv6 endpoints are redacted as a whole (no leaked IPv4 tail or prefix).
	for _, tc := range []struct {
		msg   string
		leaks []string
	}{
		{msg: "peer ::ffff:10.20.30.40 failed", leaks: []string{"10.20.30.40", ".20.30.40", "ffff"}},
		{msg: "dial [::ffff:10.20.30.40]:6443 refused", leaks: []string{"10.20.30.40", "ffff", "6443"}},
		{msg: "nat64 64:ff9b::10.20.30.40 unreachable", leaks: []string{"10.20.30.40", ".20.30.40", "ff9b"}},
	} {
		got := scrubConditionMessage(tc.msg, noop)
		for _, leak := range tc.leaks {
			if strings.Contains(got, leak) {
				t.Errorf("scrubConditionMessage(%q) leaked %q in %q", tc.msg, leak, got)
			}
		}
	}
	if got := scrubConditionMessage("ratio [0.5:1.0] at 12:34:56", noop); !strings.Contains(got, "[0.5:1.0]") || !strings.Contains(got, "12:34:56") {
		t.Errorf("expected benign ratio and timestamp to be preserved, got %q", got)
	}

	// Verify ExecutionTimePayload scrubbing under --hash-names=false.
	t0 := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	sExec := newTestScraper(t, Config{HashNames: false}, nil, nil, nil)
	sExec.handleWorkloadWatchEventAt(watch.Added, &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "wl-scrub",
			Namespace:         "ai-lab",
			CreationTimestamp: metav1.NewTime(t0),
			OwnerReferences:   []metav1.OwnerReference{{APIVersion: "batch/v1", Kind: "Job", Name: "j-scrub", Controller: ptr.To(true)}},
		},
		Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq"},
		Status: kueuev1beta2.WorkloadStatus{
			Admission: &kueuev1beta2.Admission{ClusterQueue: "cq"},
			Conditions: []metav1.Condition{
				{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", Message: `connected grpc://internal.corp:443 token="secret_jwt" [2001:db8::1]:6443`, LastTransitionTime: metav1.NewTime(t0.Add(time.Second))},
			},
		},
	}, t0.Add(time.Second))
	execEvs := readJSONLines[ExecutionTimeEvent](t, mustReadFile(t, sExec.cfg.ExecutionTimeFile))
	if len(execEvs) != 1 {
		t.Fatalf("expected 1 exec event, got %d", len(execEvs))
	}
	for _, leak := range []string{"grpc://internal.corp:443", "secret_jwt", "2001:db8::1"} {
		if strings.Contains(execEvs[0].Payload.Message, leak) {
			t.Errorf("ExecutionTimePayload.Message leaked %q: %q", leak, execEvs[0].Payload.Message)
		}
	}

	// 4. SanitizeNode omits images/managedFields/nodeInfo/daemonEndpoints without mutating input Node.
	origNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:          "node-clean",
			ManagedFields: []metav1.ManagedFieldsEntry{{Manager: "kubelet"}},
		},
		Status: corev1.NodeStatus{
			Capacity:        corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("8")},
			Allocatable:     corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("8")},
			Images:          []corev1.ContainerImage{{Names: []string{"secret.registry/model:v1"}}},
			NodeInfo:        corev1.NodeSystemInfo{KernelVersion: "6.6.0-secret"},
			DaemonEndpoints: corev1.NodeDaemonEndpoints{KubeletEndpoint: corev1.DaemonEndpoint{Port: 10250}},
			Conditions:      []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue, Message: "ready at [fd00::1]:10250"}},
		},
	}
	nodeMap := SanitizeNode(origNode, noop)
	if len(origNode.ManagedFields) != 1 || origNode.Status.Conditions[0].Message != "ready at [fd00::1]:10250" {
		t.Errorf("SanitizeNode mutated caller's Node struct")
	}
	nodeStatus := nodeMap["status"].(map[string]any)
	for _, forbiddenKey := range []string{"nodeInfo", "daemonEndpoints", "images"} {
		if _, exists := nodeStatus[forbiddenKey]; exists {
			t.Errorf("expected SanitizeNode status to omit %q", forbiddenKey)
		}
	}
}
