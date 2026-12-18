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
	"encoding/json"
	"slices"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	nodev1 "k8s.io/api/node/v1"
	schedulingv1alpha3 "k8s.io/api/scheduling/v1alpha3"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/utils/ptr"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	leaderworkersetv1 "sigs.k8s.io/lws/api/leaderworkerset/v1"
)

func TestSelectorAndPodAffinityLabelHashingConsistency(t *testing.T) {
	hasher := NewSensitiveDataHasher([]string{"corp.io/*"}, nil)
	rawDeployName := testSecretNamePrefix + "ranker"
	wantDeployHash := hasher.HashName(rawDeployName)
	wantSecretHash := hasher.HashName(testSecretValue)

	// Deployment selecting pods ONLY via sensitive/hashed labels must keep a non-empty valid selector
	// (with original keys and hashed values) that matches its sanitized PodTemplateSpec labels, and PodSpec
	// affinities/spread constraints must match too.
	deploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      rawDeployName,
			Namespace: "ai-lab",
			Labels: map[string]string{
				"team":            testSecretValue,
				"project":         testSecretValue,
				"corp.io/service": testSecretValue,
			},
		},
		Spec: appsv1.DeploymentSpec{
			Selector: &metav1.LabelSelector{
				MatchLabels: map[string]string{
					"team":            testSecretValue,
					"project":         testSecretValue,
					"corp.io/service": testSecretValue,
				},
				MatchExpressions: []metav1.LabelSelectorRequirement{
					{
						Key:      "corp.io/tier",
						Operator: metav1.LabelSelectorOpIn,
						Values:   []string{testSecretValue},
					},
				},
			},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{
						"app":             rawDeployName,
						"team":            testSecretValue,
						"project":         testSecretValue,
						"corp.io/service": testSecretValue,
						"corp.io/tier":    testSecretValue,
					},
					Annotations: map[string]string{
						KueueOptimizerDeploymentNameAnnot:            rawDeployName,
						"kueue-optimizer.gke.io/original-owner-name": testSecretValue,
					},
				},
				Spec: corev1.PodSpec{
					Affinity: &corev1.Affinity{
						PodAntiAffinity: &corev1.PodAntiAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{
								{
									LabelSelector: &metav1.LabelSelector{
										MatchLabels: map[string]string{
											"app":  rawDeployName,
											"team": testSecretValue,
										},
									},
									MatchLabelKeys:    []string{"corp.io/service", "app"},
									MismatchLabelKeys: []string{"corp.io/tier"},
									TopologyKey:       "corp.io/team",
								},
							},
						},
					},
					TopologySpreadConstraints: []corev1.TopologySpreadConstraint{
						{
							MaxSkew:           1,
							TopologyKey:       "corp.io/team",
							WhenUnsatisfiable: corev1.DoNotSchedule,
							LabelSelector: &metav1.LabelSelector{
								MatchLabels: map[string]string{
									"app":             rawDeployName,
									"corp.io/service": testSecretValue,
								},
							},
							MatchLabelKeys: []string{"corp.io/tier"},
						},
					},
					Containers: []corev1.Container{{Name: "main", Image: testSecretImage}},
				},
			},
		},
	}

	sanitizedMap := SanitizeDeployment(deploy, DefaultPauseImage, hasher)
	rawJSON, err := json.Marshal(sanitizedMap)
	if err != nil {
		t.Fatalf("marshal sanitized deployment: %v", err)
	}
	jsonStr := string(rawJSON)
	for _, secret := range testForbiddenSubstrings {
		if strings.Contains(jsonStr, secret) {
			t.Errorf("sanitized Deployment leaked %q:\n%s", secret, jsonStr)
		}
	}

	var roundTrip appsv1.Deployment
	if err := json.Unmarshal(rawJSON, &roundTrip); err != nil {
		t.Fatalf("unmarshal sanitized deployment: %v", err)
	}
	if roundTrip.Name != wantDeployHash || roundTrip.Spec.Template.Labels["app"] != wantDeployHash {
		t.Errorf("expected sanitized Deployment.Name and template app label to equal %q; got name=%q app=%q", wantDeployHash, roundTrip.Name, roundTrip.Spec.Template.Labels["app"])
	}
	if got := roundTrip.Spec.Template.Annotations[KueueOptimizerDeploymentNameAnnot]; got != wantDeployHash {
		t.Errorf("expected sanitized %s=%q, got %q", KueueOptimizerDeploymentNameAnnot, wantDeployHash, got)
	}
	if _, ok := roundTrip.Spec.Template.Annotations["kueue-optimizer.gke.io/original-owner-name"]; ok {
		t.Errorf("expected sanitized Deployment template to strip kueue-optimizer.gke.io/original-owner-name")
	}
	// Explicitly verify exact hashed selector values so a tautological/always-true selector cannot pass silently.
	for _, key := range []string{"team", "project", "corp.io/service"} {
		if got := roundTrip.Spec.Selector.MatchLabels[key]; got != wantSecretHash {
			t.Errorf("expected Deployment.Spec.Selector.MatchLabels[%q]=%q, got %q", key, wantSecretHash, got)
		}
	}
	if len(roundTrip.Spec.Selector.MatchExpressions) != 1 ||
		roundTrip.Spec.Selector.MatchExpressions[0].Key != "corp.io/tier" ||
		!slices.Equal(roundTrip.Spec.Selector.MatchExpressions[0].Values, []string{wantSecretHash}) {
		t.Errorf("unexpected Deployment.Spec.Selector.MatchExpressions: %+v", roundTrip.Spec.Selector.MatchExpressions)
	}

	sel, err := metav1.LabelSelectorAsSelector(roundTrip.Spec.Selector)
	if err != nil {
		t.Fatalf("Deployment.Spec.Selector invalid after sanitization: %v", err)
	}
	podLabels := labels.Set(roundTrip.Spec.Template.Labels)
	if !sel.Matches(podLabels) {
		t.Errorf("sanitized Deployment selector %v does not match sanitized pod template labels %v", roundTrip.Spec.Selector, podLabels)
	}
	if sel.Matches(labels.Set{"team": "other"}) {
		t.Errorf("sanitized Deployment selector %v unexpectedly matched unrelated labels", roundTrip.Spec.Selector)
	}

	antiTerm := roundTrip.Spec.Template.Spec.Affinity.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution[0]
	if antiTerm.LabelSelector.MatchLabels["app"] != wantDeployHash || antiTerm.LabelSelector.MatchLabels["team"] != wantSecretHash {
		t.Errorf("unexpected PodAntiAffinity MatchLabels: %v", antiTerm.LabelSelector.MatchLabels)
	}
	antiSel, err := metav1.LabelSelectorAsSelector(antiTerm.LabelSelector)
	if err != nil || !antiSel.Matches(podLabels) {
		t.Errorf("sanitized PodAntiAffinity labelSelector %v failed to match pod labels %v (err=%v)", antiTerm.LabelSelector, podLabels, err)
	}
	tsc := roundTrip.Spec.Template.Spec.TopologySpreadConstraints[0]
	if tsc.LabelSelector.MatchLabels["app"] != wantDeployHash || tsc.LabelSelector.MatchLabels["corp.io/service"] != wantSecretHash {
		t.Errorf("unexpected TopologySpreadConstraint MatchLabels: %v", tsc.LabelSelector.MatchLabels)
	}
	tscSel, err := metav1.LabelSelectorAsSelector(tsc.LabelSelector)
	if err != nil || !tscSel.Matches(podLabels) {
		t.Errorf("sanitized TopologySpreadConstraint labelSelector %v failed to match pod labels %v (err=%v)", tsc.LabelSelector, podLabels, err)
	}
	if antiTerm.TopologyKey != "corp.io/team" || tsc.TopologyKey != "corp.io/team" {
		t.Errorf("expected topology keys to remain 'corp.io/team'; got anti=%q tsc=%q", antiTerm.TopologyKey, tsc.TopologyKey)
	}
}

func TestInfraAndWorkloadLabelHashingConsistency(t *testing.T) {
	hasher := NewSensitiveDataHasher([]string{"corp.io/*"}, nil)
	wantSecretHash := hasher.HashName(testSecretValue)

	podSpec := &corev1.PodSpec{
		NodeSelector: map[string]string{
			"cloud.google.com/gke-cluster-name": testSecretValue,
			"corp.io/team":                      testSecretValue,
			"instance":                          "gpu",
		},
		Affinity: &corev1.Affinity{
			NodeAffinity: &corev1.NodeAffinity{
				RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
					NodeSelectorTerms: []corev1.NodeSelectorTerm{
						{
							MatchExpressions: []corev1.NodeSelectorRequirement{
								{
									Key:      "cloud.google.com/gke-cluster-name",
									Operator: corev1.NodeSelectorOpIn,
									Values:   []string{testSecretValue},
								},
								{
									Key:      "corp.io/team",
									Operator: corev1.NodeSelectorOpIn,
									Values:   []string{testSecretValue},
								},
							},
						},
					},
				},
			},
			PodAntiAffinity: &corev1.PodAntiAffinity{
				RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{
					{
						NamespaceSelector: &metav1.LabelSelector{
							MatchLabels: map[string]string{
								"corp.io/tenant": testSecretValue,
							},
						},
						TopologyKey: "corp.io/team",
					},
				},
			},
		},
		Containers: []corev1.Container{{Name: "main", Image: testSecretImage}},
	}
	SanitizePodSpec(podSpec, DefaultPauseImage, hasher)

	nsMap := SanitizeNamespace(&corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "ai-lab",
			Labels: map[string]string{
				"team":           testSecretValue,
				"corp.io/tenant": testSecretValue,
			},
		},
	}, hasher)
	cqMap := SanitizeClusterQueue(&kueuev1beta2.ClusterQueue{
		ObjectMeta: metav1.ObjectMeta{Name: "ai-lab-cq"},
		Spec: kueuev1beta2.ClusterQueueSpec{
			NamespaceSelector: &metav1.LabelSelector{
				MatchLabels: map[string]string{
					"team":           testSecretValue,
					"corp.io/tenant": testSecretValue,
				},
			},
		},
	}, hasher)
	nsBytes, _ := json.Marshal(nsMap)
	cqBytes, _ := json.Marshal(cqMap)
	var cleanNS corev1.Namespace
	var cleanCQ kueuev1beta2.ClusterQueue
	_ = json.Unmarshal(nsBytes, &cleanNS)
	_ = json.Unmarshal(cqBytes, &cleanCQ)
	if cleanNS.Labels["team"] != wantSecretHash || cleanCQ.Spec.NamespaceSelector.MatchLabels["team"] != wantSecretHash {
		t.Errorf("expected default sensitive key 'team' to have hashed value %q across Namespace and ClusterQueue, got ns=%v cq=%v", wantSecretHash, cleanNS.Labels, cleanCQ.Spec.NamespaceSelector)
	}
	cqNsSel, err := metav1.LabelSelectorAsSelector(cleanCQ.Spec.NamespaceSelector)
	if err != nil || !cqNsSel.Matches(labels.Set(cleanNS.Labels)) {
		t.Errorf("sanitized ClusterQueue.Spec.NamespaceSelector %v does not match sanitized Namespace labels %v (err=%v)", cleanCQ.Spec.NamespaceSelector, cleanNS.Labels, err)
	}
	antiTerm := podSpec.Affinity.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution[0]
	antiNsSel, err := metav1.LabelSelectorAsSelector(antiTerm.NamespaceSelector)
	if err != nil || !antiNsSel.Matches(labels.Set(cleanNS.Labels)) {
		t.Errorf("sanitized PodAntiAffinity.NamespaceSelector %v does not match sanitized Namespace labels %v (err=%v)", antiTerm.NamespaceSelector, cleanNS.Labels, err)
	}

	nodeMap := SanitizeNode(&corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "node-0",
			Labels: map[string]string{
				"corp.io/team": testSecretValue,
				"instance":     "gpu",
			},
		},
	}, hasher)
	rfMap := SanitizeResourceFlavor(&kueuev1beta2.ResourceFlavor{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-rf"},
		Spec: kueuev1beta2.ResourceFlavorSpec{
			NodeLabels: map[string]string{
				"corp.io/team": testSecretValue,
				"instance":     "gpu",
			},
		},
	}, hasher)
	topoMap := SanitizeTopology(&kueuev1beta2.Topology{
		ObjectMeta: metav1.ObjectMeta{Name: "team-topo"},
		Spec: kueuev1beta2.TopologySpec{
			Levels: []kueuev1beta2.TopologyLevel{{NodeLabel: "corp.io/team"}},
		},
	}, hasher)
	rcMap := SanitizeRuntimeClass(&nodev1.RuntimeClass{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-runtime"},
		Handler:    "nvidia",
		Scheduling: &nodev1.Scheduling{
			NodeSelector: map[string]string{
				"cloud.google.com/gke-cluster-name": testSecretValue,
				"corp.io/team":                      testSecretValue,
				"instance":                          "gpu",
			},
		},
	}, hasher)
	nodeBytes, _ := json.Marshal(nodeMap)
	rfBytes, _ := json.Marshal(rfMap)
	topoBytes, _ := json.Marshal(topoMap)
	rcBytes, _ := json.Marshal(rcMap)
	var cleanNode corev1.Node
	var cleanRF kueuev1beta2.ResourceFlavor
	var cleanTopo kueuev1beta2.Topology
	var cleanRC nodev1.RuntimeClass
	_ = json.Unmarshal(nodeBytes, &cleanNode)
	_ = json.Unmarshal(rfBytes, &cleanRF)
	_ = json.Unmarshal(topoBytes, &cleanTopo)
	_ = json.Unmarshal(rcBytes, &cleanRC)

	if cleanNode.Labels["corp.io/team"] != wantSecretHash {
		t.Errorf("expected preserved key 'corp.io/team' with hashed value on Node, got %v", cleanNode.Labels)
	}
	if cleanRF.Spec.NodeLabels["corp.io/team"] != cleanNode.Labels["corp.io/team"] {
		t.Errorf("ResourceFlavor.Spec.NodeLabels %v out of sync with Node.Labels %v", cleanRF.Spec.NodeLabels, cleanNode.Labels)
	}
	if cleanRC.Scheduling == nil || cleanRC.Scheduling.NodeSelector["corp.io/team"] != cleanNode.Labels["corp.io/team"] {
		t.Errorf("RuntimeClass.Scheduling.NodeSelector %v out of sync with Node.Labels %v", cleanRC.Scheduling, cleanNode.Labels)
	}
	if _, leaked := cleanRC.Scheduling.NodeSelector["cloud.google.com/gke-cluster-name"]; leaked {
		t.Errorf("RuntimeClass.Scheduling.NodeSelector must strip cloud-identifying label")
	}
	if cleanTopo.Spec.Levels[0].NodeLabel != "corp.io/team" {
		t.Errorf("expected Topology level NodeLabel to remain 'corp.io/team', got %q", cleanTopo.Spec.Levels[0].NodeLabel)
	}
	for k, v := range podSpec.NodeSelector {
		if cleanNode.Labels[k] != v {
			t.Errorf("PodSpec.NodeSelector[%q]=%q does not match Node.Labels %v", k, v, cleanNode.Labels)
		}
	}
	nodeTerms := podSpec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms
	if len(nodeTerms) != 1 || len(nodeTerms[0].MatchExpressions) != 1 ||
		nodeTerms[0].MatchExpressions[0].Key != "corp.io/team" ||
		!slices.Equal(nodeTerms[0].MatchExpressions[0].Values, []string{wantSecretHash}) {
		t.Errorf("unexpected sanitized NodeAffinity terms: %+v", nodeTerms)
	}
}

func TestDefaultSensitiveNodeAndResourceFlavorLabelHashing(t *testing.T) {
	defaultHasher := NewSensitiveDataHasher(nil, nil)
	wantHash := defaultHasher.HashName(testSecretValue)

	nodeMap := SanitizeNode(&corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "node-default",
			Labels: map[string]string{"team": testSecretValue, "instance": "gpu"},
		},
	}, defaultHasher)
	rfMap := SanitizeResourceFlavor(&kueuev1beta2.ResourceFlavor{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-rf"},
		Spec: kueuev1beta2.ResourceFlavorSpec{
			NodeLabels: map[string]string{"team": testSecretValue, "instance": "gpu"},
		},
	}, defaultHasher)
	nodeBytes, _ := json.Marshal(nodeMap)
	rfBytes, _ := json.Marshal(rfMap)
	var cleanNode corev1.Node
	var cleanRF kueuev1beta2.ResourceFlavor
	_ = json.Unmarshal(nodeBytes, &cleanNode)
	_ = json.Unmarshal(rfBytes, &cleanRF)

	if cleanNode.Labels["team"] != wantHash {
		t.Errorf("expected default 'team' label on Node to be hashed to %q without --extra-hash-labels, got %v", wantHash, cleanNode.Labels)
	}
	if cleanRF.Spec.NodeLabels["team"] != wantHash {
		t.Errorf("expected default 'team' label on ResourceFlavor to be hashed to %q without --extra-hash-labels, got %v", wantHash, cleanRF.Spec.NodeLabels)
	}
}

func TestSanitizeLabelsSelectorsAnnotationsAcrossModes(t *testing.T) {
	salt := bytes.Repeat([]byte{0x42}, 32)
	hashOnly := NewSensitiveDataHasherWithOptions(HasherOptions{Salt: salt, FullAnonymization: false})
	fullAnon := NewSensitiveDataHasherWithOptions(HasherOptions{Salt: salt, FullAnonymization: true})

	const (
		rawNS      = testSecretNamePrefix + "ns"
		rawCQ      = testSecretNamePrefix + "cq"
		rawLQ      = testSecretNamePrefix + "lq"
		rawRayJob  = testSecretNamePrefix + "rayjob"
		rawTenantV = testSecretNamePrefix + "ns" // protected value repeated under unmapped key
	)
	registerProtectedName(fullAnon, "Namespace", rawNS)
	registerProtectedName(fullAnon, "ClusterQueue", rawCQ)
	registerProtectedName(fullAnon, "LocalQueue", rawLQ)

	type modeCase struct {
		name               string
		hasher             SensitiveDataHasher
		expectRayHashed    bool
		expectQueueHashed  bool
		expectTenantHashed bool
	}
	modes := []modeCase{
		{name: "noop", hasher: NewNoopHasher()},
		{name: "hash-names", hasher: hashOnly, expectRayHashed: true},
		{name: "full-anonymization", hasher: fullAnon, expectRayHashed: true, expectQueueHashed: true, expectTenantHashed: true},
	}

	wantVal := func(h SensitiveDataHasher, raw string, hashed bool) string {
		if !hashed {
			return raw
		}
		return h.HashName(raw)
	}

	for _, tc := range modes {
		t.Run(tc.name, func(t *testing.T) {
			inLabels := map[string]string{
				"kueue.x-k8s.io/queue-name":             rawLQ,
				"kueue.x-k8s.io/local-queue-name":       rawLQ,
				"kueue.x-k8s.io/cluster-queue-name":     rawCQ,
				"kubernetes.io/metadata.name":           rawNS,
				"kustomize.toolkit.fluxcd.io/namespace": rawNS,
				"ray.io/originated-from-cr-name":        rawRayJob,
				"dedicated":                             rawTenantV,
				"topology.kubernetes.io/zone":           rawCQ, // protectedValueMatchingDisabledKey keeps hardware/zone plain
			}
			gotLabels := SanitizeLabels(inLabels, tc.hasher)
			if gotLabels["kueue.x-k8s.io/queue-name"] != wantVal(tc.hasher, rawLQ, tc.expectQueueHashed) {
				t.Errorf("queue-name = %q", gotLabels["kueue.x-k8s.io/queue-name"])
			}
			if gotLabels["kueue.x-k8s.io/local-queue-name"] != wantVal(tc.hasher, rawLQ, tc.expectQueueHashed) {
				t.Errorf("local-queue-name = %q", gotLabels["kueue.x-k8s.io/local-queue-name"])
			}
			if gotLabels["kueue.x-k8s.io/cluster-queue-name"] != wantVal(tc.hasher, rawCQ, tc.expectQueueHashed) {
				t.Errorf("cluster-queue-name = %q", gotLabels["kueue.x-k8s.io/cluster-queue-name"])
			}
			if gotLabels["kubernetes.io/metadata.name"] != wantVal(tc.hasher, rawNS, tc.expectTenantHashed) {
				t.Errorf("kubernetes.io/metadata.name = %q", gotLabels["kubernetes.io/metadata.name"])
			}
			if gotLabels["kustomize.toolkit.fluxcd.io/namespace"] != wantVal(tc.hasher, rawNS, tc.expectTenantHashed) {
				t.Errorf("kustomize.toolkit.fluxcd.io/namespace = %q", gotLabels["kustomize.toolkit.fluxcd.io/namespace"])
			}
			if gotLabels["ray.io/originated-from-cr-name"] != wantVal(tc.hasher, rawRayJob, tc.expectRayHashed) {
				t.Errorf("ray.io/originated-from-cr-name label = %q", gotLabels["ray.io/originated-from-cr-name"])
			}
			if gotLabels["dedicated"] != wantVal(tc.hasher, rawTenantV, tc.expectTenantHashed) {
				t.Errorf("dedicated label = %q", gotLabels["dedicated"])
			}
			if gotLabels["topology.kubernetes.io/zone"] != rawCQ {
				t.Errorf("topology.kubernetes.io/zone should remain plain, got %q", gotLabels["topology.kubernetes.io/zone"])
			}

			sel := &metav1.LabelSelector{
				MatchLabels: map[string]string{
					"kueue.x-k8s.io/cluster-queue-name": rawCQ,
					"kueue.x-k8s.io/local-queue-name":   rawLQ,
					"dedicated":                         rawNS,
				},
				MatchExpressions: []metav1.LabelSelectorRequirement{
					{Key: "kueue.x-k8s.io/queue-name", Operator: metav1.LabelSelectorOpIn, Values: []string{rawLQ}},
					{Key: "kueue.x-k8s.io/local-queue-name", Operator: metav1.LabelSelectorOpIn, Values: []string{rawLQ}},
					{Key: "kueue.x-k8s.io/cluster-queue-name", Operator: metav1.LabelSelectorOpIn, Values: []string{rawCQ}},
					{Key: "dedicated", Operator: metav1.LabelSelectorOpIn, Values: []string{rawNS}},
				},
			}
			gotSel := SanitizeLabelSelector(sel, tc.hasher)
			if gotSel.MatchLabels["kueue.x-k8s.io/cluster-queue-name"] != wantVal(tc.hasher, rawCQ, tc.expectQueueHashed) {
				t.Errorf("selector matchLabels cluster-queue-name = %q", gotSel.MatchLabels["kueue.x-k8s.io/cluster-queue-name"])
			}
			if gotSel.MatchExpressions[0].Values[0] != wantVal(tc.hasher, rawLQ, tc.expectQueueHashed) {
				t.Errorf("selector matchExpressions queue-name = %q", gotSel.MatchExpressions[0].Values[0])
			}
			if gotSel.MatchExpressions[1].Values[0] != wantVal(tc.hasher, rawLQ, tc.expectQueueHashed) {
				t.Errorf("selector matchExpressions local-queue-name = %q", gotSel.MatchExpressions[1].Values[0])
			}
			if gotSel.MatchExpressions[2].Values[0] != wantVal(tc.hasher, rawCQ, tc.expectQueueHashed) {
				t.Errorf("selector matchExpressions cluster-queue-name = %q", gotSel.MatchExpressions[2].Values[0])
			}
			if gotSel.MatchExpressions[3].Values[0] != wantVal(tc.hasher, rawNS, tc.expectTenantHashed) {
				t.Errorf("selector matchExpressions dedicated = %q", gotSel.MatchExpressions[3].Values[0])
			}

			nsSel := SanitizeNamespaceLabelSelector(&metav1.LabelSelector{
				MatchLabels: map[string]string{"name": rawNS, "app.kubernetes.io/name": rawNS},
				MatchExpressions: []metav1.LabelSelectorRequirement{
					{Key: "name", Operator: metav1.LabelSelectorOpIn, Values: []string{rawNS, "default"}},
				},
			}, tc.hasher)
			if nsSel.MatchLabels["name"] != wantVal(tc.hasher, rawNS, tc.expectTenantHashed) ||
				nsSel.MatchLabels["app.kubernetes.io/name"] != wantVal(tc.hasher, rawNS, tc.expectTenantHashed) {
				t.Errorf("namespaceSelector name/app.kubernetes.io/name = %+v", nsSel.MatchLabels)
			}
			if nsSel.MatchExpressions[0].Values[0] != wantVal(tc.hasher, rawNS, tc.expectTenantHashed) || nsSel.MatchExpressions[0].Values[1] != "default" {
				t.Errorf("namespaceSelector matchExpressions = %+v", nsSel.MatchExpressions[0].Values)
			}

			gotAnn := FilterAnnotations(map[string]string{
				"kueue.x-k8s.io/queue-name":         rawLQ,
				"kueue.x-k8s.io/local-queue-name":   rawLQ,
				"kueue.x-k8s.io/cluster-queue-name": rawCQ,
				"k8s.io/tenant-hint":                rawNS,
			}, tc.hasher)
			if gotAnn["kueue.x-k8s.io/cluster-queue-name"] != wantVal(tc.hasher, rawCQ, tc.expectQueueHashed) ||
				gotAnn["kueue.x-k8s.io/local-queue-name"] != wantVal(tc.hasher, rawLQ, tc.expectQueueHashed) ||
				gotAnn["kueue.x-k8s.io/queue-name"] != wantVal(tc.hasher, rawLQ, tc.expectQueueHashed) ||
				gotAnn["k8s.io/tenant-hint"] != wantVal(tc.hasher, rawNS, tc.expectTenantHashed) {
				t.Errorf("FilterAnnotations = %+v", gotAnn)
			}
			// ray.io/originated-from-cr-name is preserved on labels; annotations follow the Kubernetes/Kueue domain allowlist.
			if gotRayAnn := FilterAnnotations(map[string]string{"kueue.x-k8s.io/podset-group-name": rawRayJob}, tc.hasher); gotRayAnn["kueue.x-k8s.io/podset-group-name"] != wantVal(tc.hasher, rawRayJob, tc.expectRayHashed) {
				t.Errorf("FilterAnnotations podset-group-name = %+v", gotRayAnn)
			}
		})
	}
}

func TestSchedulingFieldSanitization(t *testing.T) {
	hasher := NewSensitiveDataHasher(nil, bytes.Repeat([]byte{0x33}, 32))

	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: testSecretNamePrefix + "job", Namespace: "ai-lab"},
		Spec: batchv1.JobSpec{
			Scheduling: &batchv1.JobSchedulingConfiguration{
				SchedulingPolicy: &schedulingv1alpha3.WorkloadPodGroupSchedulingPolicy{
					Gang: &schedulingv1alpha3.WorkloadPodGroupGangSchedulingPolicy{MinCount: ptr.To[int32](2)},
				},
				ResourceClaims: []schedulingv1alpha3.WorkloadPodGroupResourceClaim{
					{Name: testSecretNamePrefix + "claim", ResourceClaimTemplateName: ptr.To(testSecretNamePrefix + "tpl")},
				},
			},
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: testSecretImage}}},
			},
		},
	}
	sanJob := SanitizeJob(job, DefaultPauseImage, hasher)
	jobBytes, _ := json.Marshal(sanJob)
	if strings.Contains(string(jobBytes), testSecretNamePrefix) {
		t.Fatalf("SanitizeJob leaked scheduling resourceClaims: %s", jobBytes)
	}

	js := &jobsetv1alpha2.JobSet{
		ObjectMeta: metav1.ObjectMeta{Name: testSecretNamePrefix + "js", Namespace: "ai-lab"},
		Spec: jobsetv1alpha2.JobSetSpec{
			Scheduling: &jobsetv1alpha2.JobSetScheduling{
				ReplicatedJobs: []jobsetv1alpha2.ReplicatedJobScheduling{{
					TargetReplicatedJobs: []string{testSecretNamePrefix + "rj"},
					Job: &jobsetv1alpha2.JobScheduling{
						ResourceClaims: []schedulingv1alpha3.WorkloadPodGroupResourceClaim{
							{Name: testSecretNamePrefix + "js-claim", ResourceClaimName: ptr.To(testSecretNamePrefix + "rc")},
						},
					},
				}},
			},
			ReplicatedJobs: []jobsetv1alpha2.ReplicatedJob{{
				Name: testSecretNamePrefix + "rj",
				Template: batchv1.JobTemplateSpec{
					Spec: batchv1.JobSpec{
						Template: corev1.PodTemplateSpec{
							Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: testSecretImage}}},
						},
					},
				},
			}},
		},
	}
	sanJS := SanitizeJobSet(js, DefaultPauseImage, hasher)
	jsBytes, _ := json.Marshal(sanJS)
	if strings.Contains(string(jsBytes), testSecretNamePrefix) {
		t.Fatalf("SanitizeJobSet leaked scheduling targetReplicatedJobs or resourceClaims: %s", jsBytes)
	}
	wantRJ := hasher.HashPodSetName(testSecretNamePrefix + "rj")
	specMap := sanJS["spec"].(map[string]any)
	schedMap := specMap["scheduling"].(map[string]any)
	rjSched := schedMap["replicatedJobs"].([]any)[0].(map[string]any)
	gotTarget := rjSched["targetReplicatedJobs"].([]any)[0].(string)
	if gotTarget != wantRJ {
		t.Fatalf("SanitizeJobSet scheduling targetReplicatedJobs[0] = %q, want %q", gotTarget, wantRJ)
	}

	lws := &leaderworkersetv1.LeaderWorkerSet{
		ObjectMeta: metav1.ObjectMeta{Name: testSecretNamePrefix + "lws", Namespace: "ai-lab"},
		Spec: leaderworkersetv1.LeaderWorkerSetSpec{
			Scheduling: &leaderworkersetv1.LeaderWorkerSetScheduling{
				Replica: &leaderworkersetv1.LeaderWorkerSetReplicaScheduling{
					Leader: &leaderworkersetv1.LeaderWorkerSetLeaderScheduling{
						ResourceClaims: []schedulingv1alpha3.WorkloadPodGroupResourceClaim{
							{Name: testSecretNamePrefix + "leader-claim", ResourceClaimTemplateName: ptr.To(testSecretNamePrefix + "leader-tpl")},
						},
					},
					Worker: &leaderworkersetv1.LeaderWorkerSetWorkerScheduling{
						ResourceClaims: []schedulingv1alpha3.WorkloadPodGroupResourceClaim{
							{Name: testSecretNamePrefix + "worker-claim", ResourceClaimName: ptr.To(testSecretNamePrefix + "worker-rc")},
						},
					},
				},
			},
			LeaderWorkerTemplate: leaderworkersetv1.LeaderWorkerTemplate{
				WorkerTemplate: corev1.PodTemplateSpec{
					Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: testSecretImage}}},
				},
			},
		},
	}
	sanLWS := SanitizeLeaderWorkerSet(lws, DefaultPauseImage, hasher)
	lwsBytes, _ := json.Marshal(sanLWS)
	if strings.Contains(string(lwsBytes), testSecretNamePrefix) {
		t.Fatalf("SanitizeLeaderWorkerSet leaked scheduling resourceClaims: %s", lwsBytes)
	}
}

func TestNamespaceSelectorMatchExpressionsPreservesSystemNamespacesWithExtraHashLabels(t *testing.T) {
	salt := bytes.Repeat([]byte{0x44}, 32)
	fullAnon := NewSensitiveDataHasherWithOptions(HasherOptions{
		ExtraLabels:       []string{"kubernetes.io/*", "app.kubernetes.io/name"},
		Salt:              salt,
		FullAnonymization: true,
	})
	registerProtectedName(fullAnon, "Namespace", "tenant-a")

	sel := &metav1.LabelSelector{
		MatchLabels: map[string]string{
			"kubernetes.io/metadata.name": "kube-system",
			"app.kubernetes.io/name":      "default",
		},
		MatchExpressions: []metav1.LabelSelectorRequirement{
			{
				Key:      "kubernetes.io/metadata.name",
				Operator: metav1.LabelSelectorOpIn,
				Values:   []string{"kube-system", "infra-pods", "tenant-a"},
			},
			{
				Key:      "app.kubernetes.io/name",
				Operator: metav1.LabelSelectorOpIn,
				Values:   []string{"default", "tenant-a"},
			},
		},
	}

	got := SanitizeNamespaceLabelSelector(sel, fullAnon)
	if got.MatchLabels["kubernetes.io/metadata.name"] != "kube-system" || got.MatchLabels["app.kubernetes.io/name"] != "default" {
		t.Fatalf("MatchLabels did not preserve system namespaces: %+v", got.MatchLabels)
	}
	wantTenant := fullAnon.HashName("tenant-a")
	wantExpr0 := []string{"kube-system", "infra-pods", wantTenant}
	if !slices.Equal(got.MatchExpressions[0].Values, wantExpr0) {
		t.Fatalf("MatchExpressions[0] = %v, want %v", got.MatchExpressions[0].Values, wantExpr0)
	}
	wantExpr1 := []string{"default", wantTenant}
	if !slices.Equal(got.MatchExpressions[1].Values, wantExpr1) {
		t.Fatalf("MatchExpressions[1] = %v, want %v", got.MatchExpressions[1].Values, wantExpr1)
	}
}
