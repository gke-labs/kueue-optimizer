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
	"fmt"
	"maps"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	nodev1 "k8s.io/api/node/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// KWOKNodeOptions specifies parameters for BuildKWOKNodeManifest.
type KWOKNodeOptions struct {
	Name             string
	NodeIdx          int
	CPU              int
	MemGi            int
	Pods             int
	Role             string
	ExtraLabels      map[string]string
	ExtraAnnotations map[string]string
	AccelResource    string
	AccelCount       int
	UseLegacyCIDR    bool
}

// BuildKWOKNodeManifest builds a simulated KWOK Node manifest with annotations for Stage/node-initialize.
func BuildKWOKNodeManifest(opts KWOKNodeOptions) *corev1.Node {
	pods := opts.Pods
	if pods <= 0 {
		pods = 110
	}
	role := opts.Role
	if role == "" {
		role = "agent"
	}
	var cidr string
	if opts.UseLegacyCIDR && opts.NodeIdx < 256 {
		cidr = fmt.Sprintf("10.244.%d.0/24", opts.NodeIdx)
	} else {
		octet2 := 100 + (opts.NodeIdx / 256)
		octet3 := opts.NodeIdx % 256
		cidr = fmt.Sprintf("10.%d.%d.0/24", octet2, octet3)
	}

	annotations := map[string]string{
		"kwok.x-k8s.io/node":                 "fake",
		"node.alpha.kubernetes.io/ttl":       "0",
		"kueue-optimizer.gke.io/node-cpu":    strconv.Itoa(opts.CPU),
		"kueue-optimizer.gke.io/node-memory": fmt.Sprintf("%dGi", opts.MemGi),
		"kueue-optimizer.gke.io/node-pods":   strconv.Itoa(pods),
	}
	if opts.AccelResource != "" && opts.AccelCount > 0 {
		annotations["kueue-optimizer.gke.io/node-accel-resource"] = opts.AccelResource
		annotations["kueue-optimizer.gke.io/node-accel-count"] = strconv.Itoa(opts.AccelCount)
	}
	maps.Copy(annotations, opts.ExtraAnnotations)

	labels := map[string]string{
		"beta.kubernetes.io/arch":          "amd64",
		"beta.kubernetes.io/os":            "linux",
		"kubernetes.io/arch":               "amd64",
		"kubernetes.io/hostname":           opts.Name,
		"kubernetes.io/os":                 "linux",
		"kubernetes.io/role":               "agent",
		"node-role.kubernetes.io/agent":    "",
		"type":                             "kwok",
		"kueue-optimizer.gke.io/node-role": role,
	}
	maps.Copy(labels, opts.ExtraLabels)

	resources := corev1.ResourceList{
		corev1.ResourceCPU:    resource.MustParse(strconv.Itoa(opts.CPU)),
		corev1.ResourceMemory: resource.MustParse(fmt.Sprintf("%dGi", opts.MemGi)),
		corev1.ResourcePods:   resource.MustParse(strconv.Itoa(pods)),
	}
	if opts.AccelResource != "" && opts.AccelCount > 0 {
		resources[corev1.ResourceName(opts.AccelResource)] = resource.MustParse(strconv.Itoa(opts.AccelCount))
	}

	return &corev1.Node{
		TypeMeta: metav1.TypeMeta{
			APIVersion: corev1.SchemeGroupVersion.String(),
			Kind:       "Node",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:        opts.Name,
			Annotations: annotations,
			Labels:      labels,
		},
		Spec: corev1.NodeSpec{
			PodCIDR:  cidr,
			PodCIDRs: []string{cidr},
		},
		Status: corev1.NodeStatus{
			Allocatable: resources.DeepCopy(),
			Capacity:    resources,
			NodeInfo: corev1.NodeSystemInfo{
				Architecture:     "amd64",
				KubeProxyVersion: "fake",
				KubeletVersion:   "fake",
				OperatingSystem:  "linux",
			},
		},
	}
}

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

// BuildResourceFlavorManifest builds a Kueue v1beta2 ResourceFlavor manifest.
func BuildResourceFlavorManifest(name string, nodeLabels map[string]string) *kueuev1beta2.ResourceFlavor {
	if name == "" {
		name = schema.DefaultFlavorName
	}
	nl := map[string]string{}
	if nodeLabels == nil {
		nl["type"] = "kwok"
	} else {
		maps.Copy(nl, nodeLabels)
	}
	return &kueuev1beta2.ResourceFlavor{
		TypeMeta: metav1.TypeMeta{
			APIVersion: kueuev1beta2.SchemeGroupVersion.String(),
			Kind:       "ResourceFlavor",
		},
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: kueuev1beta2.ResourceFlavorSpec{
			NodeLabels: nl,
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

// ClusterQueueResource defines a single resource quota entry inside a ClusterQueue flavor.
type ClusterQueueResource struct {
	Name           string
	NominalQuota   string
	BorrowingLimit string
	LendingLimit   string
}

// ClusterQueueOptions configures BuildClusterQueueManifest.
type ClusterQueueOptions struct {
	Name              string
	FlavorName        string
	Resources         []ClusterQueueResource
	QueueingStrategy  string
	CohortName        string
	EnablePreemption  bool
	EnableFairSharing bool
	FairSharingWeight *resource.Quantity
	AdmissionChecks   []string
}

// BuildClusterQueueManifest builds a Kueue v1beta2 ClusterQueue manifest.
func BuildClusterQueueManifest(opts ClusterQueueOptions) (*kueuev1beta2.ClusterQueue, error) {
	strategy := opts.QueueingStrategy
	if strategy == "" {
		strategy = string(kueuev1beta2.StrictFIFO)
	}
	flavor := opts.FlavorName
	if flavor == "" {
		flavor = schema.DefaultFlavorName
	}

	covered := make([]corev1.ResourceName, 0, len(opts.Resources))
	resList := make([]kueuev1beta2.ResourceQuota, 0, len(opts.Resources))
	for _, r := range opts.Resources {
		nominal, err := resource.ParseQuantity(r.NominalQuota)
		if err != nil {
			return nil, fmt.Errorf("ClusterQueue %q resource %q invalid nominalQuota %q: %w", opts.Name, r.Name, r.NominalQuota, err)
		}
		covered = append(covered, corev1.ResourceName(r.Name))
		entry := kueuev1beta2.ResourceQuota{
			Name:         corev1.ResourceName(r.Name),
			NominalQuota: nominal,
		}
		if r.BorrowingLimit != "" {
			q, err := resource.ParseQuantity(r.BorrowingLimit)
			if err != nil {
				return nil, fmt.Errorf("ClusterQueue %q resource %q invalid borrowingLimit %q: %w", opts.Name, r.Name, r.BorrowingLimit, err)
			}
			entry.BorrowingLimit = &q
		}
		if r.LendingLimit != "" {
			q, err := resource.ParseQuantity(r.LendingLimit)
			if err != nil {
				return nil, fmt.Errorf("ClusterQueue %q resource %q invalid lendingLimit %q: %w", opts.Name, r.Name, r.LendingLimit, err)
			}
			entry.LendingLimit = &q
		}
		resList = append(resList, entry)
	}

	spec := kueuev1beta2.ClusterQueueSpec{
		NamespaceSelector: &metav1.LabelSelector{},
		QueueingStrategy:  kueuev1beta2.QueueingStrategy(strategy),
		CohortName:        kueuev1beta2.CohortReference(opts.CohortName),
		ResourceGroups: []kueuev1beta2.ResourceGroup{
			{
				CoveredResources: covered,
				Flavors: []kueuev1beta2.FlavorQuotas{
					{
						Name:      kueuev1beta2.ResourceFlavorReference(flavor),
						Resources: resList,
					},
				},
			},
		},
	}
	if opts.FairSharingWeight != nil {
		w := opts.FairSharingWeight.DeepCopy()
		spec.FairSharing = &kueuev1beta2.FairSharing{Weight: &w}
	} else if opts.EnableFairSharing {
		spec.FairSharing = &kueuev1beta2.FairSharing{Weight: resource.NewQuantity(1, resource.DecimalSI)}
	}
	if opts.EnablePreemption {
		preempt := &kueuev1beta2.ClusterQueuePreemption{
			WithinClusterQueue:  kueuev1beta2.PreemptionPolicyLowerPriority,
			ReclaimWithinCohort: kueuev1beta2.PreemptionPolicyAny,
		}
		if !opts.EnableFairSharing {
			preempt.BorrowWithinCohort = &kueuev1beta2.BorrowWithinCohort{
				Policy: kueuev1beta2.BorrowWithinCohortPolicyLowerPriority,
			}
		}
		spec.Preemption = preempt
	}
	if len(opts.AdmissionChecks) > 0 {
		seen := make(map[string]bool, len(opts.AdmissionChecks))
		checks := make([]kueuev1beta2.AdmissionCheckStrategyRule, 0, len(opts.AdmissionChecks))
		for _, ac := range opts.AdmissionChecks {
			acName := strings.TrimSpace(ac)
			if acName == "" {
				continue
			}
			if seen[acName] {
				return nil, fmt.Errorf("duplicate AdmissionCheck name in ClusterQueue %q: %q", opts.Name, acName)
			}
			seen[acName] = true
			checks = append(checks, kueuev1beta2.AdmissionCheckStrategyRule{
				Name: kueuev1beta2.AdmissionCheckReference(acName),
			})
		}
		if len(checks) > 64 {
			return nil, fmt.Errorf("ClusterQueue %q specifies %d admissionChecks (Kueue CRD maximum is 64)", opts.Name, len(checks))
		}
		if len(checks) > 0 {
			spec.AdmissionChecksStrategy = &kueuev1beta2.AdmissionChecksStrategy{AdmissionChecks: checks}
		}
	}

	return &kueuev1beta2.ClusterQueue{
		TypeMeta: metav1.TypeMeta{
			APIVersion: kueuev1beta2.SchemeGroupVersion.String(),
			Kind:       "ClusterQueue",
		},
		ObjectMeta: metav1.ObjectMeta{Name: opts.Name},
		Spec:       spec,
	}, nil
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

// BuildMultiKueueClusterManifest builds a Kueue v1beta2 MultiKueueCluster manifest referencing a Secret.
func BuildMultiKueueClusterManifest(name, secretName string) *kueuev1beta2.MultiKueueCluster {
	return &kueuev1beta2.MultiKueueCluster{
		TypeMeta: metav1.TypeMeta{
			APIVersion: kueuev1beta2.SchemeGroupVersion.String(),
			Kind:       "MultiKueueCluster",
		},
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: kueuev1beta2.MultiKueueClusterSpec{
			ClusterSource: kueuev1beta2.ClusterSource{
				KubeConfig: &kueuev1beta2.KubeConfig{
					LocationType: kueuev1beta2.SecretLocationType,
					Location:     secretName,
				},
			},
		},
	}
}

// BuildMultiKueueConfigManifest builds a Kueue v1beta2 MultiKueueConfig manifest (1..20 unique clusters).
func BuildMultiKueueConfigManifest(name string, clusters []string) (*kueuev1beta2.MultiKueueConfig, error) {
	seen := make(map[string]bool, len(clusters))
	clean := make([]string, 0, len(clusters))
	for _, c := range clusters {
		cname := strings.TrimSpace(c)
		if cname == "" {
			continue
		}
		if seen[cname] {
			return nil, fmt.Errorf("duplicate cluster name in MultiKueueConfig %q: %q", name, cname)
		}
		seen[cname] = true
		clean = append(clean, cname)
	}
	if len(clean) < 1 || len(clean) > 20 {
		return nil, fmt.Errorf("MultiKueueConfig %q must specify between 1 and 20 unique clusters, got %d", name, len(clean))
	}
	return &kueuev1beta2.MultiKueueConfig{
		TypeMeta: metav1.TypeMeta{
			APIVersion: kueuev1beta2.SchemeGroupVersion.String(),
			Kind:       "MultiKueueConfig",
		},
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: kueuev1beta2.MultiKueueConfigSpec{
			Clusters: clean,
		},
	}, nil
}

// BuildMultiKueueAdmissionCheckManifest builds a Kueue v1beta2 AdmissionCheck for MultiKueue.
func BuildMultiKueueAdmissionCheckManifest(name, configName, controllerName string) *kueuev1beta2.AdmissionCheck {
	if controllerName == "" {
		controllerName = kueuev1beta2.MultiKueueControllerName
	}
	return &kueuev1beta2.AdmissionCheck{
		TypeMeta: metav1.TypeMeta{
			APIVersion: kueuev1beta2.SchemeGroupVersion.String(),
			Kind:       "AdmissionCheck",
		},
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: kueuev1beta2.AdmissionCheckSpec{
			ControllerName: controllerName,
			Parameters: &kueuev1beta2.AdmissionCheckParametersReference{
				APIGroup: kueuev1beta2.SchemeGroupVersion.Group,
				Kind:     "MultiKueueConfig",
				Name:     configName,
			},
		},
	}
}
