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
	"context"
	"encoding/json"
	"maps"
	"strings"
	"testing"
	"time"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	kubefake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	kueuefake "sigs.k8s.io/kueue/client-go/clientset/versioned/fake"
)

func TestR4SanitizationAndAnonymizationFixes(t *testing.T) {
	salt := []byte("r4-sanitization-test-salt-0123456789abcdef")

	t.Run("P1a alpha.jobset.sigs.k8s.io/namespaced-job hashed consistently on Node, NodeSelector, NodeAffinity, and Job", func(t *testing.T) {
		for _, fullAnon := range []bool{false, true} {
			h := NewSensitiveDataHasherWithOptions(HasherOptions{FullAnonymization: fullAnon, Salt: salt})
			rawCompound := "secret-ns_secret-job"
			expected := h.HashName(rawCompound)
			rawJS := "secret-jobset"
			expectedJS := h.HashName(rawJS)

			node := &corev1.Node{
				ObjectMeta: metav1.ObjectMeta{
					Name: "node-js-1",
					Labels: map[string]string{
						"alpha.jobset.sigs.k8s.io/namespaced-job": rawCompound,
						"jobset.sigs.k8s.io/jobset-name":          rawJS,
					},
				},
			}
			sanNode := SanitizeNode(node, h)
			nodeMeta := sanNode["metadata"].(map[string]any)
			nodeLabels := nodeMeta["labels"].(map[string]any)
			if nodeLabels["alpha.jobset.sigs.k8s.io/namespaced-job"] != expected {
				t.Errorf("fullAnon=%v: Node namespaced-job=%v, want %s", fullAnon, nodeLabels["alpha.jobset.sigs.k8s.io/namespaced-job"], expected)
			}
			if nodeLabels["jobset.sigs.k8s.io/jobset-name"] != expectedJS {
				t.Errorf("fullAnon=%v: Node jobset-name=%v, want %s", fullAnon, nodeLabels["jobset.sigs.k8s.io/jobset-name"], expectedJS)
			}

			spec := &corev1.PodSpec{
				NodeSelector: map[string]string{
					"alpha.jobset.sigs.k8s.io/namespaced-job": rawCompound,
					"jobset.sigs.k8s.io/jobset-name":          rawJS,
				},
				Affinity: &corev1.Affinity{
					NodeAffinity: &corev1.NodeAffinity{
						RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
							NodeSelectorTerms: []corev1.NodeSelectorTerm{{
								MatchExpressions: []corev1.NodeSelectorRequirement{{
									Key:      "alpha.jobset.sigs.k8s.io/namespaced-job",
									Operator: corev1.NodeSelectorOpIn,
									Values:   []string{rawCompound},
								}},
							}},
						},
					},
				},
				Containers: []corev1.Container{{Name: "c", Image: "img"}},
			}
			SanitizePodSpec(spec, DefaultPauseImage, h)
			if spec.NodeSelector["alpha.jobset.sigs.k8s.io/namespaced-job"] != expected {
				t.Errorf("fullAnon=%v: NodeSelector namespaced-job=%q, want %q", fullAnon, spec.NodeSelector["alpha.jobset.sigs.k8s.io/namespaced-job"], expected)
			}
			if spec.NodeSelector["jobset.sigs.k8s.io/jobset-name"] != expectedJS {
				t.Errorf("fullAnon=%v: NodeSelector jobset-name=%q, want %q", fullAnon, spec.NodeSelector["jobset.sigs.k8s.io/jobset-name"], expectedJS)
			}
			gotAff := spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms[0].MatchExpressions[0].Values[0]
			if gotAff != expected {
				t.Errorf("fullAnon=%v: NodeAffinity namespaced-job=%q, want %q", fullAnon, gotAff, expected)
			}

			job := &batchv1.Job{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "secret-job",
					Namespace: "secret-ns",
					Labels: map[string]string{
						"alpha.jobset.sigs.k8s.io/namespaced-job": rawCompound,
					},
				},
				Spec: batchv1.JobSpec{
					Template: corev1.PodTemplateSpec{
						Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "img"}}},
					},
				},
			}
			sanJob := SanitizeJob(job, DefaultPauseImage, h)
			jobLabels := sanJob["metadata"].(map[string]any)["labels"].(map[string]any)
			if jobLabels["alpha.jobset.sigs.k8s.io/namespaced-job"] != expected {
				t.Errorf("fullAnon=%v: Job namespaced-job=%v, want %s", fullAnon, jobLabels["alpha.jobset.sigs.k8s.io/namespaced-job"], expected)
			}
		}
	})

	t.Run("P1b five KubeRay workload labels and disaggregatedset label are hashed while boolean ray.io/serve stays plain", func(t *testing.T) {
		h := NewSensitiveDataHasher(nil, salt)
		in := map[string]string{
			"ray.io/identifier":                "acme-train-head",
			"ray.io/headless-worker-svc":       "acme-train",
			"ray.io/worker-group-replica-name": "acme-workers-abcde",
			"ray.io/cronjob-name":              "acme-nightly",
			"ray.io/serve":                     "acme-serve-svc",
			"disaggregatedset.x-k8s.io/name":   "acme-disagg",
		}
		out := SanitizeLabels(in, h)
		for k, orig := range in {
			if out[k] != h.HashName(orig) {
				t.Errorf("label %s: got %q, want %q", k, out[k], h.HashName(orig))
			}
		}
		for _, boolVal := range []string{"true", "false", "TRUE", "False"} {
			got := SanitizeLabels(map[string]string{"ray.io/serve": boolVal}, h)
			if got["ray.io/serve"] != boolVal {
				t.Errorf("boolean ray.io/serve=%q should remain plain, got %q", boolVal, got["ray.io/serve"])
			}
		}
		// Ensure dead ray.io/originated-from-cr-name entry was removed from annotationKeysHoldingWorkloadNames.
		if annotationKeysHoldingWorkloadNames["ray.io/originated-from-cr-name"] {
			t.Errorf("expected unreachable ray.io/originated-from-cr-name removed from annotationKeysHoldingWorkloadNames")
		}
	})

	t.Run("P1c kueue.x-k8s.io/workload-allowed-resource-flavors CSV hashed under full-anon and plain under hash-names", func(t *testing.T) {
		ann := map[string]string{
			"kueue.x-k8s.io/workload-allowed-resource-flavors": "acme-tpu-v6e, acme-spot , ",
		}
		hHash := NewSensitiveDataHasher(nil, salt)
		outHash := FilterAnnotations(ann, hHash)
		if outHash["kueue.x-k8s.io/workload-allowed-resource-flavors"] != ann["kueue.x-k8s.io/workload-allowed-resource-flavors"] {
			t.Errorf("hash-names mode should keep flavors plain, got %q", outHash["kueue.x-k8s.io/workload-allowed-resource-flavors"])
		}

		hFull := NewSensitiveDataHasherWithOptions(HasherOptions{FullAnonymization: true, Salt: salt})
		outFull := FilterAnnotations(ann, hFull)
		want := hFull.HashNameForKind("ResourceFlavor", "acme-tpu-v6e") + "," + hFull.HashNameForKind("ResourceFlavor", "acme-spot")
		if outFull["kueue.x-k8s.io/workload-allowed-resource-flavors"] != want {
			t.Errorf("full-anon mode: got %q, want %q", outFull["kueue.x-k8s.io/workload-allowed-resource-flavors"], want)
		}
	})

	t.Run("P1d kueue.x-k8s.io/admission-gated-by stripped in all modes", func(t *testing.T) {
		ann := map[string]string{
			"kueue.x-k8s.io/admission-gated-by":       "corp.example.com/gate,acme.io/approval",
			"kueue.x-k8s.io/podset-required-topology": "topology.kubernetes.io/zone",
		}
		for _, tc := range []struct {
			name string
			h    SensitiveDataHasher
		}{
			{"noop", NoopHasher{}},
			{"hash-names", NewSensitiveDataHasher(nil, salt)},
			{"full-anon", NewSensitiveDataHasherWithOptions(HasherOptions{FullAnonymization: true, Salt: salt})},
		} {
			got := FilterAnnotations(ann, tc.h)
			if _, ok := got["kueue.x-k8s.io/admission-gated-by"]; ok {
				t.Errorf("%s: expected admission-gated-by stripped, got %v", tc.name, got)
			}
			if got["kueue.x-k8s.io/podset-required-topology"] != "topology.kubernetes.io/zone" {
				t.Errorf("%s: expected allowed Kueue annotation retained, got %v", tc.name, got)
			}
		}
	})

	t.Run("P1e K8s v1.37 PodSpec.EvictionResponders cleared by SanitizePodSpec", func(t *testing.T) {
		spec := &corev1.PodSpec{
			EvictionResponders: []corev1.EvictionResponder{
				{Name: "acme.io/graceful-checkpoint", Priority: ptr.To(int32(10000))},
			},
			Containers: []corev1.Container{{Name: "c", Image: "img"}},
		}
		SanitizePodSpec(spec, DefaultPauseImage, NoopHasher{})
		if len(spec.EvictionResponders) != 0 {
			t.Fatalf("expected EvictionResponders cleared, got %+v", spec.EvictionResponders)
		}
	})

	t.Run("P1f and P2-10 exclusive-topology annotations and role/numeric/hardware values stay plain when protected names collide", func(t *testing.T) {
		h := NewSensitiveDataHasherWithOptions(HasherOptions{FullAnonymization: true, Salt: salt})
		for _, name := range []string{"rack", "worker", "leader", "4", "spot", "nvidia-h100-80gb"} {
			registerProtectedName(h, "ResourceFlavor", name)
		}

		ann := map[string]string{
			"alpha.jobset.sigs.k8s.io/exclusive-topology":             "rack",
			"alpha.jobset.x-k8s.io/exclusive-topology":                "rack",
			"leaderworkerset.sigs.k8s.io/exclusive-topology":          "rack",
			"leaderworkerset.x-k8s.io/exclusive-topology":             "rack",
			"leaderworkerset.sigs.k8s.io/subgroup-exclusive-topology": "rack",
			"leaderworkerset.x-k8s.io/subgroup-exclusive-topology":    "rack",
			"kueue.x-k8s.io/podset-slice-size":                        "4",
			"kueue.x-k8s.io/pod-group-total-count":                    "4",
			"kueue.x-k8s.io/max-exec-time-seconds":                    "4",
		}
		gotAnn := FilterAnnotations(ann, h)
		for k, want := range ann {
			if gotAnn[k] != want {
				t.Errorf("annotation %s corrupted: got %q, want %q", k, gotAnn[k], want)
			}
		}

		lbls := map[string]string{
			"ray.io/node-type":                  "worker",
			"leaderworkerset.sigs.k8s.io/role":  "leader",
			"cloud.google.com/gke-provisioning": "spot",
			"nvidia.com/gpu.product":            "nvidia-h100-80gb",
			"custom.example.com/count":          "4",      // pure numeric exempted by isSafeProtectedMatchValue
			"custom.example.com/role":           "worker", // fixedPodSetNames exempted
			"custom.example.com/dedicated":      "rack",   // non-exempt arbitrary value matching protected name MUST still be hashed
		}
		gotLbls := SanitizeInfraLabels(lbls, h)
		for _, plainKey := range []string{
			"ray.io/node-type",
			"leaderworkerset.sigs.k8s.io/role",
			"cloud.google.com/gke-provisioning",
			"nvidia.com/gpu.product",
			"custom.example.com/count",
			"custom.example.com/role",
		} {
			if gotLbls[plainKey] != lbls[plainKey] {
				t.Errorf("label %s corrupted: got %q, want %q", plainKey, gotLbls[plainKey], lbls[plainKey])
			}
		}
		if gotLbls["custom.example.com/dedicated"] != h.HashName("rack") {
			t.Errorf("expected custom label matching protected name 'rack' to be hashed, got %q", gotLbls["custom.example.com/dedicated"])
		}
	})

	t.Run("P1g kueue queue and namespace keys hashed in Taints, Tolerations, NodeAffinity, and TopologyAssignment under full-anon", func(t *testing.T) {
		hFull := NewSensitiveDataHasherWithOptions(HasherOptions{FullAnonymization: true, Salt: salt})
		hHash := NewSensitiveDataHasher(nil, salt)

		wantLQ := hFull.HashNameForKind("LocalQueue", "team-lq")
		wantCQ := hFull.HashNameForKind("ClusterQueue", "team-cq")
		wantNS := hFull.HashNameForKind("Namespace", "team-ns")

		taints := []corev1.Taint{
			{Key: KueueQueueLabel, Value: "team-lq", Effect: corev1.TaintEffectNoSchedule},
			{Key: "kueue.x-k8s.io/cluster-queue-name", Value: "team-cq", Effect: corev1.TaintEffectNoSchedule},
			{Key: "kubernetes.io/metadata.name", Value: "team-ns", Effect: corev1.TaintEffectNoSchedule},
		}
		gotTaintsFull := SanitizeTaints(taints, hFull)
		if gotTaintsFull[0].Value != wantLQ || gotTaintsFull[1].Value != wantCQ || gotTaintsFull[2].Value != wantNS {
			t.Errorf("full-anon taints mismatch: got %+v", gotTaintsFull)
		}
		gotTaintsHash := SanitizeTaints(taints, hHash)
		if gotTaintsHash[0].Value != "team-lq" || gotTaintsHash[1].Value != "team-cq" || gotTaintsHash[2].Value != "team-ns" {
			t.Errorf("hash-names taints should stay plain: got %+v", gotTaintsHash)
		}

		tols := []corev1.Toleration{
			{Key: "kueue.x-k8s.io/local-queue-name", Value: "team-lq", Operator: corev1.TolerationOpEqual},
			{Key: "kueue.x-k8s.io/cluster-queue-name", Value: "team-cq", Operator: corev1.TolerationOpEqual},
		}
		gotTolsFull := SanitizeTolerations(tols, hFull)
		if gotTolsFull[0].Value != wantLQ || gotTolsFull[1].Value != wantCQ {
			t.Errorf("full-anon tolerations mismatch: got %+v", gotTolsFull)
		}
		gotTolsHash := SanitizeTolerations(tols, hHash)
		if gotTolsHash[0].Value != "team-lq" || gotTolsHash[1].Value != "team-cq" {
			t.Errorf("hash-names tolerations should stay plain: got %+v", gotTolsHash)
		}

		aff := &corev1.Affinity{
			NodeAffinity: &corev1.NodeAffinity{
				RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
					NodeSelectorTerms: []corev1.NodeSelectorTerm{{
						MatchExpressions: []corev1.NodeSelectorRequirement{
							{Key: KueueQueueLabel, Operator: corev1.NodeSelectorOpIn, Values: []string{"team-lq"}},
							{Key: "kubernetes.io/metadata.name", Operator: corev1.NodeSelectorOpIn, Values: []string{"team-ns", "kube-system"}},
						},
					}},
				},
			},
		}
		gotAffFull := SanitizeAffinity(aff, hFull)
		exprs := gotAffFull.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms[0].MatchExpressions
		if exprs[0].Values[0] != wantLQ {
			t.Errorf("NodeAffinity queue-name: got %q, want %q", exprs[0].Values[0], wantLQ)
		}
		if exprs[1].Values[0] != wantNS || exprs[1].Values[1] != "kube-system" {
			t.Errorf("NodeAffinity metadata.name: got %v, want [%s kube-system]", exprs[1].Values, wantNS)
		}

		pfx := "team-"
		sfx := ""
		assignments := []kueuev1beta2.PodSetAssignment{{
			Name: "main",
			TopologyAssignment: &kueuev1beta2.TopologyAssignment{
				Levels: []string{"kueue.x-k8s.io/cluster-queue-name", "kueue.x-k8s.io/queue-name"},
				Slices: []kueuev1beta2.TopologyAssignmentSlice{{
					DomainCount: 2,
					ValuesPerLevel: []kueuev1beta2.TopologyAssignmentSliceLevelValues{
						{Universal: ptr.To("team-cq")},
						{Individual: &kueuev1beta2.TopologyAssignmentSliceLevelIndividualValues{
							Prefix: &pfx,
							Suffix: &sfx,
							Roots:  []string{"lq", "lq2"},
						}},
					},
				}},
			},
		}}
		gotTA := SanitizePodSetAssignments(assignments, hFull)
		sl := gotTA[0].TopologyAssignment.Slices[0]
		if sl.ValuesPerLevel[0].Universal == nil || *sl.ValuesPerLevel[0].Universal != wantCQ {
			t.Errorf("TopologyAssignment Universal cluster-queue-name: got %v, want %q", sl.ValuesPerLevel[0].Universal, wantCQ)
		}
		ind := sl.ValuesPerLevel[1].Individual
		if ind == nil || ind.Prefix != nil || ind.Suffix != nil || len(ind.Roots) != 2 || ind.Roots[0] != wantLQ || ind.Roots[1] != hFull.HashNameForKind("LocalQueue", "team-lq2") {
			t.Errorf("TopologyAssignment Individual queue-name: got %+v", ind)
		}
	})

	t.Run("P1h app and Helm labels hashed on Namespace, Queues, Cohort, NamespaceSelectors, and Workflows while Node hardware labels stay plain", func(t *testing.T) {
		h := NewSensitiveDataHasherWithOptions(HasherOptions{FullAnonymization: true, Salt: salt})
		appLabels := map[string]string{
			"k8s-app":                      "gcp-filestore-csi-driver",
			"app.kubernetes.io/part-of":    "kueue-optimizer",
			"app.kubernetes.io/instance":   "prod-release",
			"app.kubernetes.io/component":  "scheduler",
			"app.kubernetes.io/managed-by": "helm",
			"helm.sh/chart":                "acme-chart-1.2.3",
			"app":                          "secret-app",
			"service":                      "billing",
			"release":                      "r42",
		}

		ns := &corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				Name:   "tenant-a",
				Labels: maps.Clone(appLabels),
			},
		}
		sanNS := SanitizeNamespace(ns, h)
		nsLabels := sanNS["metadata"].(map[string]any)["labels"].(map[string]any)
		for k, orig := range appLabels {
			if nsLabels[k] != h.HashName(orig) {
				t.Errorf("Namespace label %s: got %v, want %s", k, nsLabels[k], h.HashName(orig))
			}
		}

		cq := &kueuev1beta2.ClusterQueue{
			ObjectMeta: metav1.ObjectMeta{
				Name:   "cq-a",
				Labels: map[string]string{"app.kubernetes.io/part-of": "kueue-optimizer", "helm.sh/chart": "acme-chart"},
			},
			Spec: kueuev1beta2.ClusterQueueSpec{
				NamespaceSelector: &metav1.LabelSelector{
					MatchLabels: map[string]string{"app.kubernetes.io/part-of": "kueue-optimizer"},
				},
			},
		}
		sanCQ := SanitizeClusterQueue(cq, h)
		cqLabels := sanCQ["metadata"].(map[string]any)["labels"].(map[string]any)
		if cqLabels["app.kubernetes.io/part-of"] != h.HashName("kueue-optimizer") || cqLabels["helm.sh/chart"] != h.HashName("acme-chart") {
			t.Errorf("ClusterQueue app/helm labels not hashed: %+v", cqLabels)
		}
		cqSel := sanCQ["spec"].(map[string]any)["namespaceSelector"].(map[string]any)["matchLabels"].(map[string]any)
		if cqSel["app.kubernetes.io/part-of"] != h.HashName("kueue-optimizer") {
			t.Errorf("ClusterQueue namespaceSelector app.kubernetes.io/part-of not hashed: %+v", cqSel)
		}

		cohort := &kueuev1beta2.Cohort{
			ObjectMeta: metav1.ObjectMeta{
				Name:   "cohort-a",
				Labels: map[string]string{"k8s-app": "my-cohort-app"},
			},
		}
		sanCohort := SanitizeCohort(cohort, h)
		if sanCohort["metadata"].(map[string]any)["labels"].(map[string]any)["k8s-app"] != h.HashName("my-cohort-app") {
			t.Errorf("Cohort k8s-app not hashed: %+v", sanCohort["metadata"])
		}

		lq := &kueuev1beta2.LocalQueue{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "lq-a",
				Namespace: "tenant-a",
				Labels:    map[string]string{"release": "r42"},
			},
		}
		sanLQ := SanitizeLocalQueue(lq, h)
		if sanLQ["metadata"].(map[string]any)["labels"].(map[string]any)["release"] != h.HashName("r42") {
			t.Errorf("LocalQueue release label not hashed: %+v", sanLQ["metadata"])
		}

		// PodAffinityTerm.NamespaceSelector must hash app/Helm labels identically to Namespace labels.
		aff := &corev1.Affinity{
			PodAffinity: &corev1.PodAffinity{
				RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{{
					TopologyKey: "kubernetes.io/hostname",
					NamespaceSelector: &metav1.LabelSelector{
						MatchLabels: map[string]string{"app.kubernetes.io/part-of": "kueue-optimizer"},
					},
				}},
			},
		}
		sanAff := SanitizeAffinity(aff, h)
		if sanAff.PodAffinity.RequiredDuringSchedulingIgnoredDuringExecution[0].NamespaceSelector.MatchLabels["app.kubernetes.io/part-of"] != h.HashName("kueue-optimizer") {
			t.Errorf("PodAffinityTerm.NamespaceSelector app.kubernetes.io/part-of not hashed")
		}

		// Workflow k8s-app label must be hashed too.
		gotWF := SanitizeLabels(map[string]string{"k8s-app": "secret-daemon"}, h)
		if gotWF["k8s-app"] != h.HashName("secret-daemon") {
			t.Errorf("workflow k8s-app not hashed: got %q", gotWF["k8s-app"])
		}

		// Node hardware labels must remain plain.
		node := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name: "hw-node",
				Labels: map[string]string{
					"gpu.nvidia.com/model": "H100",
					"kubernetes.io/os":     "linux",
					"app":                  "infra-node-tag",
				},
			},
		}
		sanNode := SanitizeNode(node, h)
		nLabels := sanNode["metadata"].(map[string]any)["labels"].(map[string]any)
		if nLabels["gpu.nvidia.com/model"] != "H100" || nLabels["kubernetes.io/os"] != "linux" {
			t.Errorf("Node hardware labels corrupted: %+v", nLabels)
		}
	})

	t.Run("P2-9 watch out-of-scope LocalQueue, virtual Cohort ParentName, ClusterQueue OnFlavors, and startup protectedValueSet", func(t *testing.T) {
		k8sClient := kubefake.NewClientset(
			&corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: DefaultKueueConfigMapName, Namespace: DefaultKueueNamespace},
				Data: map[string]string{
					"controller_manager_config.yaml": "apiVersion: config.kueue.x-k8s.io/v1beta2\nkind: Configuration\nmanagedJobsNamespaceSelector:\n  matchLabels:\n    env: ml\n",
				},
			},
			&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "in-scope", Labels: map[string]string{"env": "ml"}}},
			&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "out-of-scope", Labels: map[string]string{"env": "other"}}},
			&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n1", Labels: map[string]string{
				"custom.io/cohort":   "virtual-parent-cohort",
				"custom.io/flavor":   "on-flavor-tpu",
				"custom.io/other-ns": "out-of-scope",
			}}},
		)
		kueueClient := kueuefake.NewSimpleClientset(
			&kueuev1beta2.Cohort{
				ObjectMeta: metav1.ObjectMeta{Name: "child-cohort"},
				Spec: kueuev1beta2.CohortSpec{
					ParentName: "virtual-parent-cohort",
				},
			},
			&kueuev1beta2.ClusterQueue{
				ObjectMeta: metav1.ObjectMeta{Name: "cq-main"},
				Spec: kueuev1beta2.ClusterQueueSpec{
					AdmissionChecksStrategy: &kueuev1beta2.AdmissionChecksStrategy{
						AdmissionChecks: []kueuev1beta2.AdmissionCheckStrategyRule{{
							Name:      "ac-1",
							OnFlavors: []kueuev1beta2.ResourceFlavorReference{"on-flavor-tpu"},
						}},
					},
				},
			},
		)

		s := newTestScraper(t, Config{
			HashNames:          true,
			FullAnonymization:  true,
			HashSalt:           salt,
			KueueNamespace:     DefaultKueueNamespace,
			KueueConfigMapName: DefaultKueueConfigMapName,
		}, k8sClient, kueueClient, nil)

		// Startup Phase A + scrapeInitialInfraAt should register Namespaces & Kueue resources BEFORE sanitizing Nodes.
		scrapeOnceForTest(context.Background(), s)
		infraEvs := readJSONLines[map[string]any](t, mustReadFile(t, s.cfg.InfraFile))
		var nodeLabels map[string]any
		for _, ev := range infraEvs {
			obj, _ := ev["payload"].(map[string]any)
			if obj != nil && obj["kind"] == "Node" {
				nodeLabels = obj["metadata"].(map[string]any)["labels"].(map[string]any)
			}
		}
		if nodeLabels == nil {
			t.Fatalf("expected Node event in initial infra scrape output")
		}
		if nodeLabels["custom.io/cohort"] != s.hasher.HashName("virtual-parent-cohort") {
			t.Errorf("virtual Cohort.Spec.ParentName not hashed on Node: got %v", nodeLabels["custom.io/cohort"])
		}
		if nodeLabels["custom.io/flavor"] != s.hasher.HashName("on-flavor-tpu") {
			t.Errorf("ClusterQueue OnFlavors not hashed on Node: got %v", nodeLabels["custom.io/flavor"])
		}
		if nodeLabels["custom.io/other-ns"] != s.hasher.HashName("out-of-scope") {
			t.Errorf("out-of-scope Namespace not hashed on Node: got %v", nodeLabels["custom.io/other-ns"])
		}

		// Watch-added out-of-scope LocalQueue must still pre-register its names in protectedValueSet
		// while NOT emitting an infra.json event for the out-of-scope namespace.
		fw := watch.NewFake()
		kueueClient.PrependWatchReactor("localqueues", k8stesting.DefaultWatchReactor(fw, nil))
		bindings := s.kueueInfraBindings()
		var lqBinding kueueInfraBinding
		for _, b := range bindings {
			if b.kind == "LocalQueue" {
				lqBinding = b
			}
		}
		watchCtx, cancel := context.WithCancel(context.Background())
		readyCh := make(chan struct{}, 1)
		doneCh := make(chan struct{})
		go func() {
			defer close(doneCh)
			lqBinding.watch(watchCtx, "1", func() {
				select {
				case readyCh <- struct{}{}:
				default:
				}
			})
		}()
		<-readyCh
		fw.Add(&kueuev1beta2.LocalQueue{
			ObjectMeta: metav1.ObjectMeta{Name: "secret-out-lq", Namespace: "out-of-scope", ResourceVersion: "2"},
			Spec:       kueuev1beta2.LocalQueueSpec{ClusterQueue: "secret-out-cq"},
		})
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) && (!isProtectedValue(s.hasher, "secret-out-lq") || !isProtectedValue(s.hasher, "secret-out-cq")) {
			time.Sleep(5 * time.Millisecond)
		}
		cancel()
		fw.Stop()
		<-doneCh
		if !isProtectedValue(s.hasher, "secret-out-lq") || !isProtectedValue(s.hasher, "secret-out-cq") {
			t.Errorf("expected watch-added out-of-scope LocalQueue names registered in protectedValueSet")
		}
		for _, ev := range readJSONLines[map[string]any](t, mustReadFile(t, s.cfg.InfraFile)) {
			if obj, _ := ev["payload"].(map[string]any); obj != nil && obj["kind"] == "LocalQueue" {
				t.Errorf("expected out-of-scope LocalQueue NOT emitted to infra.json, got %+v", obj)
			}
		}
	})

	t.Run("P2-11 RayCluster HeadService.Status is cleared", func(t *testing.T) {
		rc := &rayv1.RayCluster{
			ObjectMeta: metav1.ObjectMeta{Name: "rc-status", Namespace: "default"},
			Spec: rayv1.RayClusterSpec{
				HeadGroupSpec: rayv1.HeadGroupSpec{
					HeadService: &corev1.Service{
						ObjectMeta: metav1.ObjectMeta{Name: "rc-head-svc"},
						Spec:       corev1.ServiceSpec{Type: corev1.ServiceTypeLoadBalancer},
						Status: corev1.ServiceStatus{
							LoadBalancer: corev1.LoadBalancerStatus{
								Ingress: []corev1.LoadBalancerIngress{{IP: "10.99.88.77", Hostname: "internal.corp.local"}},
							},
						},
					},
					Template: corev1.PodTemplateSpec{
						Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "ray-head", Image: "ray"}}},
					},
				},
			},
		}
		sanRC := SanitizeRayCluster(rc, DefaultPauseImage, NoopHasher{})
		rawBytes, _ := json.Marshal(sanRC)
		raw := string(rawBytes)
		if strings.Contains(raw, "10.99.88.77") || strings.Contains(raw, "internal.corp.local") {
			t.Fatalf("expected HeadService.Status LoadBalancer.Ingress stripped, got %s", raw)
		}
	})

	t.Run("P2-12 SanitizeTopology strips deniedNodeLabelKeys from Spec.Levels", func(t *testing.T) {
		topo := &kueuev1beta2.Topology{
			ObjectMeta: metav1.ObjectMeta{Name: "gke-tas"},
			Spec: kueuev1beta2.TopologySpec{
				Levels: []kueuev1beta2.TopologyLevel{
					{NodeLabel: "topology.gke.io/cluster"},
					{NodeLabel: "cloud.google.com/gke-cluster-name"},
					{NodeLabel: "cloud.google.com/gce-topology-block"},
					{NodeLabel: "kubernetes.io/hostname"},
				},
			},
		}
		san := SanitizeTopology(topo, NoopHasher{})
		levels := san["spec"].(map[string]any)["levels"].([]any)
		if len(levels) != 2 {
			t.Fatalf("expected 2 kept levels after stripping denied keys, got %d: %+v", len(levels), levels)
		}
		if levels[0].(map[string]any)["nodeLabel"] != "cloud.google.com/gce-topology-block" ||
			levels[1].(map[string]any)["nodeLabel"] != "kubernetes.io/hostname" {
			t.Errorf("unexpected remaining levels: %+v", levels)
		}
	})

	t.Run("P2-13 strip-before-hash prevents admission-injected values from polluting dictionary", func(t *testing.T) {
		h := NewSensitiveDataHasherWithOptions(HasherOptions{FullAnonymization: true, Salt: salt, RecordDictionary: true})
		job := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{Name: "j-clean", Namespace: "default"},
			Spec: batchv1.JobSpec{
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{
						Labels: map[string]string{
							"kueue.x-k8s.io/workload":           "phantom-wl-label",
							"kueue.x-k8s.io/cluster-queue-name": "phantom-cq-label",
							"kueue.x-k8s.io/local-queue-name":   "phantom-lq-label",
							"kueue.x-k8s.io/podset":             "phantom-ps-label",
						},
						Annotations: map[string]string{
							"kueue.x-k8s.io/workload":           "phantom-wl-annot",
							"kueue.x-k8s.io/cluster-queue-name": "phantom-cq-annot",
						},
					},
					Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "img"}}},
				},
			},
		}
		_ = SanitizeJob(job, DefaultPauseImage, h)

		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "standalone-clean",
				Namespace: "default",
				Labels: map[string]string{
					KueueQueueLabel:                     "real-lq",
					"kueue.x-k8s.io/workload":           "phantom-pod-wl",
					"kueue.x-k8s.io/cluster-queue-name": "phantom-pod-cq",
				},
				Annotations: map[string]string{
					"kueue.x-k8s.io/podset": "phantom-pod-ps",
				},
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "img"}}},
		}
		_ = SanitizeStandaloneKueuePod(pod, DefaultPauseImage, h)

		entries := DictionaryEntries(h)
		if DictionaryLen(h) != len(entries) {
			t.Errorf("DictionaryLen=%d != len(DictionaryEntries)=%d", DictionaryLen(h), len(entries))
		}
		for _, e := range entries {
			if strings.HasPrefix(e.Original, "phantom-") {
				t.Errorf("stripped admission-injected value %q leaked into dictionary!", e.Original)
			}
		}
	})

	t.Run("P2-14 --extra-hash-labels=kubernetes.io/* without full-anon preserves kubernetes.io/metadata.name and scrubConditionMessage scrubs underscore secrets", func(t *testing.T) {
		h := NewSensitiveDataHasher([]string{"kubernetes.io/*"}, salt)
		ns := &corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				Name: "team-alpha",
				Labels: map[string]string{
					"kubernetes.io/metadata.name": "team-alpha",
					"kubernetes.io/custom":        "custom-val",
				},
			},
		}
		sanNS := SanitizeNamespace(ns, h)
		nsLabels := sanNS["metadata"].(map[string]any)["labels"].(map[string]any)
		if nsLabels["kubernetes.io/metadata.name"] != "team-alpha" {
			t.Errorf("expected kubernetes.io/metadata.name plain without --full-anonymization, got %v", nsLabels["kubernetes.io/metadata.name"])
		}
		if nsLabels["kubernetes.io/custom"] != h.HashName("custom-val") {
			t.Errorf("expected kubernetes.io/custom hashed via --extra-hash-labels, got %v", nsLabels["kubernetes.io/custom"])
		}

		// Under --full-anonymization, non-system kubernetes.io/metadata.name is still hashed while system ns stays plain.
		hFull := NewSensitiveDataHasherWithOptions(HasherOptions{
			ExtraLabels:       []string{"kubernetes.io/*"},
			Salt:              salt,
			FullAnonymization: true,
		})
		sanNSFull := SanitizeNamespace(ns, hFull)
		if sanNSFull["metadata"].(map[string]any)["labels"].(map[string]any)["kubernetes.io/metadata.name"] != hFull.HashNameForKind("Namespace", "team-alpha") {
			t.Errorf("expected full-anon kubernetes.io/metadata.name hashed")
		}

		// scrubConditionMessage must scrub underscore-prefixed secrets (client_secret, access_key).
		scrubbed := scrubConditionMessage("auth failed client_secret=supersecret123 access_key=AKIAEXAMPLE999 ok", NoopHasher{})
		if strings.Contains(scrubbed, "supersecret123") || strings.Contains(scrubbed, "AKIAEXAMPLE999") {
			t.Errorf("underscore-prefixed secrets not scrubbed: %q", scrubbed)
		}
	})

	t.Run("Perf Node heartbeat fast-path works under full-anonymization and invalidates on new protected name", func(t *testing.T) {
		t0 := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)
		s := newTestScraper(t, Config{
			HashNames:         true,
			FullAnonymization: true,
			HashSalt:          salt,
		}, nil, nil, nil)

		n := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name:            "fa-node",
				ResourceVersion: "1",
				Labels:          map[string]string{"custom.io/dedicated": "late-namespace"},
			},
			Status: corev1.NodeStatus{
				Phase:       corev1.NodeRunning,
				Capacity:    corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")},
				Allocatable: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")},
				Conditions: []corev1.NodeCondition{{
					Type: corev1.NodeReady, Status: corev1.ConditionTrue, Reason: "KubeletReady",
					LastHeartbeatTime: metav1.NewTime(t0), LastTransitionTime: metav1.NewTime(t0),
				}},
			},
		}
		s.handleNodeWatchEventAt(watch.Added, n, t0)

		// Unchanged heartbeat under --full-anonymization -> suppressed via fast-path.
		hb1 := n.DeepCopy()
		hb1.ResourceVersion = "2"
		hb1.Status.Conditions[0].LastHeartbeatTime = metav1.NewTime(t0.Add(5 * time.Second))
		s.handleNodeWatchEventAt(watch.Modified, hb1, t0.Add(5*time.Second))

		// Now register "late-namespace" in protectedValueSet (bumping generation).
		// Next heartbeat MUST NOT skip via fast-path so Node's custom.io/dedicated updates to hashed value!
		registerProtectedName(s.hasher, "Namespace", "late-namespace")
		hb2 := n.DeepCopy()
		hb2.ResourceVersion = "3"
		hb2.Status.Conditions[0].LastHeartbeatTime = metav1.NewTime(t0.Add(10 * time.Second))
		s.handleNodeWatchEventAt(watch.Modified, hb2, t0.Add(10*time.Second))

		evs := readJSONLines[map[string]any](t, mustReadFile(t, s.cfg.InfraFile))
		if len(evs) != 2 || evs[0]["eventType"] != string(EventNew) || evs[1]["eventType"] != string(EventUpdate) {
			t.Fatalf("expected [New, Update] after protectedValueSet bump, got %d: %+v", len(evs), evs)
		}
		initialLabels := evs[0]["payload"].(map[string]any)["metadata"].(map[string]any)["labels"].(map[string]any)
		if initialLabels["custom.io/dedicated"] != "late-namespace" {
			t.Errorf("expected initial Node label plain before protectedValueSet registration, got %v", initialLabels["custom.io/dedicated"])
		}
		updatedLabels := evs[1]["payload"].(map[string]any)["metadata"].(map[string]any)["labels"].(map[string]any)
		if updatedLabels["custom.io/dedicated"] != s.hasher.HashName("late-namespace") {
			t.Errorf("expected updated Node label hashed after protectedValueSet invalidation, got %v", updatedLabels["custom.io/dedicated"])
		}
	})
}

func TestProtectedValueSetRegisterBatch(t *testing.T) {
	var nilSet *protectedValueSet
	nilSet.RegisterBatch("Node", []string{"node-a"})

	p := newProtectedValueSet()
	if got := p.Gen(); got != 0 {
		t.Fatalf("initial Gen = %d, want 0", got)
	}

	// No-op batches must not bump generation.
	p.RegisterBatch("Node", nil)
	p.RegisterBatch("Node", []string{})
	p.RegisterBatch("Pod", []string{"pod-ignored"})
	p.RegisterBatch("Namespace", []string{"", "kube-system", "123", "true"})
	if got := p.Gen(); got != 0 {
		t.Fatalf("Gen after no-op batches = %d, want 0", got)
	}

	// Mixed valid, duplicate, and unsafe values increment gen exactly once.
	p.RegisterBatch("Node", []string{"node-a", "node-b", "node-a", "", "kube-system", "node-c", "node-b", "42"})
	if got := p.Gen(); got != 1 {
		t.Fatalf("Gen after first populated batch = %d, want 1", got)
	}
	for _, want := range []string{"node-a", "node-b", "node-c"} {
		if !p.Contains(want) {
			t.Errorf("expected protectedValueSet to contain %q", want)
		}
	}
	for _, unwant := range []string{"", "kube-system", "42", "pod-ignored"} {
		if p.Contains(unwant) {
			t.Errorf("did not expect protectedValueSet to contain %q", unwant)
		}
	}

	// Re-registering only already-present values is a no-op (0 gen bumps).
	p.RegisterBatch("Node", []string{"node-a", "node-c", "node-a"})
	if got := p.Gen(); got != 1 {
		t.Fatalf("Gen after duplicate-only batch = %d, want 1", got)
	}

	// Adding a batch with existing + new entries bumps gen once.
	p.RegisterBatch("Namespace", []string{"node-a", "tenant-1", "tenant-2", "tenant-1"})
	if got := p.Gen(); got != 2 {
		t.Fatalf("Gen after incremental batch = %d, want 2", got)
	}
	if !p.Contains("tenant-1") || !p.Contains("tenant-2") {
		t.Errorf("expected tenant-1 and tenant-2 to be registered")
	}

	// registerProtectedNames wires through full-anonymization hasher only.
	salt := []byte("0123456789abcdef0123456789abcdef")
	hPlain := NewSensitiveDataHasherWithOptions(HasherOptions{Salt: salt, FullAnonymization: false})
	registerProtectedNames(hPlain, "Node", []string{"n1", "n2"})
	if protectedValueSetGen(hPlain) != 0 || isProtectedValue(hPlain, "n1") {
		t.Errorf("expected non-full-anonymization hasher to ignore registerProtectedNames")
	}
	hFull := NewSensitiveDataHasherWithOptions(HasherOptions{Salt: salt, FullAnonymization: true})
	registerProtectedNames(hFull, "Node", []string{"n1", "n2", "n1", "kube-system"})
	if got := protectedValueSetGen(hFull); got != 1 {
		t.Errorf("full-anonymization hasher gen = %d, want 1", got)
	}
	if !isProtectedValue(hFull, "n1") || !isProtectedValue(hFull, "n2") {
		t.Errorf("expected n1 and n2 registered in full-anonymization hasher")
	}
}
