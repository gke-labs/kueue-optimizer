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
	"maps"

	corev1 "k8s.io/api/core/v1"
	nodev1 "k8s.io/api/node/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// BuildNamespaceManifest builds a Kubernetes Namespace manifest.
func BuildNamespaceManifest(name, partOf string, excludeFromKueue bool, extraLabels map[string]string) *corev1.Namespace {
	if partOf == "" {
		partOf = schema.ChamberPartOfLabelValue
	}
	labels := map[string]string{
		"app.kubernetes.io/part-of": partOf,
	}
	if excludeFromKueue {
		labels["kueue.x-k8s.io/exclude"] = "true"
		labels["kueue-optimizer.gke.io/kueue-exclude"] = "true"
	}
	maps.Copy(labels, extraLabels)
	return &corev1.Namespace{
		TypeMeta: metav1.TypeMeta{
			APIVersion: corev1.SchemeGroupVersion.String(),
			Kind:       "Namespace",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:   name,
			Labels: labels,
		},
	}
}

// BuildWorkloadPriorityClassManifest builds a Kueue v1beta2 WorkloadPriorityClass manifest.
func BuildWorkloadPriorityClassManifest(name string, value int) *kueuev1beta2.WorkloadPriorityClass {
	return &kueuev1beta2.WorkloadPriorityClass{
		TypeMeta: metav1.TypeMeta{
			APIVersion: kueuev1beta2.SchemeGroupVersion.String(),
			Kind:       "WorkloadPriorityClass",
		},
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Value:      int32(value),
	}
}

// BuildPriorityClassManifest builds a Kubernetes scheduling.k8s.io/v1 PriorityClass manifest.
func BuildPriorityClassManifest(name string, value int, globalDefault bool, description string) *schedulingv1.PriorityClass {
	return &schedulingv1.PriorityClass{
		TypeMeta: metav1.TypeMeta{
			APIVersion: schedulingv1.SchemeGroupVersion.String(),
			Kind:       "PriorityClass",
		},
		ObjectMeta:    metav1.ObjectMeta{Name: name},
		Value:         int32(value),
		GlobalDefault: globalDefault,
		Description:   description,
	}
}

// BuildRuntimeClassManifest builds a Kubernetes node.k8s.io/v1 RuntimeClass manifest.
func BuildRuntimeClassManifest(name, handler string) *nodev1.RuntimeClass {
	if handler == "" {
		handler = "runc"
	}
	return &nodev1.RuntimeClass{
		TypeMeta: metav1.TypeMeta{
			APIVersion: nodev1.SchemeGroupVersion.String(),
			Kind:       "RuntimeClass",
		},
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Handler:    handler,
	}
}

// BuildCohortManifest builds a Kueue v1beta2 Cohort manifest.
func BuildCohortManifest(name string) *kueuev1beta2.Cohort {
	return &kueuev1beta2.Cohort{
		TypeMeta: metav1.TypeMeta{
			APIVersion: kueuev1beta2.SchemeGroupVersion.String(),
			Kind:       "Cohort",
		},
		ObjectMeta: metav1.ObjectMeta{Name: name},
	}
}

// BuildLocalQueueManifest builds a Kueue v1beta2 LocalQueue manifest.
func BuildLocalQueueManifest(name, namespace, clusterQueue string) *kueuev1beta2.LocalQueue {
	return &kueuev1beta2.LocalQueue{
		TypeMeta: metav1.TypeMeta{
			APIVersion: kueuev1beta2.SchemeGroupVersion.String(),
			Kind:       "LocalQueue",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
		},
		Spec: kueuev1beta2.LocalQueueSpec{
			ClusterQueue: kueuev1beta2.ClusterQueueReference(clusterQueue),
		},
	}
}

// BuildMultiKueueKubeconfigSecretManifest builds an Opaque Secret storing a worker kubeconfig under key "kubeconfig".
func BuildMultiKueueKubeconfigSecretManifest(name, kubeconfigYAML, namespace string) *corev1.Secret {
	if namespace == "" {
		namespace = "kueue-system"
	}
	return &corev1.Secret{
		TypeMeta: metav1.TypeMeta{
			APIVersion: corev1.SchemeGroupVersion.String(),
			Kind:       "Secret",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
			Labels: map[string]string{
				"app.kubernetes.io/part-of": schema.MultiKueuePartOfLabelValue,
			},
		},
		Type: corev1.SecretTypeOpaque,
		Data: map[string][]byte{
			kueuev1beta2.MultiKueueConfigSecretKey: []byte(kubeconfigYAML),
		},
	}
}
