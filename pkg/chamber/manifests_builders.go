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
	"encoding/base64"
	"fmt"
	"maps"
	"strconv"
	"strings"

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
func BuildKWOKNodeManifest(opts KWOKNodeOptions) map[string]any {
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

	annotations := map[string]any{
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
	for k, v := range opts.ExtraAnnotations {
		annotations[k] = v
	}

	labels := map[string]any{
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
	for k, v := range opts.ExtraLabels {
		labels[k] = v
	}

	resources := map[string]any{
		"cpu":    strconv.Itoa(opts.CPU),
		"memory": fmt.Sprintf("%dGi", opts.MemGi),
		"pods":   strconv.Itoa(pods),
	}
	if opts.AccelResource != "" && opts.AccelCount > 0 {
		resources[opts.AccelResource] = strconv.Itoa(opts.AccelCount)
	}

	return map[string]any{
		"apiVersion": "v1",
		"kind":       "Node",
		"metadata": map[string]any{
			"name":        opts.Name,
			"annotations": annotations,
			"labels":      labels,
		},
		"spec": map[string]any{
			"podCIDR":  cidr,
			"podCIDRs": []any{cidr},
		},
		"status": map[string]any{
			"allocatable": maps.Clone(resources),
			"capacity":    maps.Clone(resources),
			"nodeInfo": map[string]any{
				"architecture":     "amd64",
				"kubeProxyVersion": "fake",
				"kubeletVersion":   "fake",
				"operatingSystem":  "linux",
			},
		},
	}
}

// BuildNamespaceManifest builds a Kubernetes Namespace manifest.
func BuildNamespaceManifest(name, partOf string, excludeFromKueue bool, extraLabels map[string]string) map[string]any {
	if partOf == "" {
		partOf = schema.ChamberPartOfLabelValue
	}
	labels := map[string]any{
		"app.kubernetes.io/part-of": partOf,
	}
	if excludeFromKueue {
		labels["kueue.x-k8s.io/exclude"] = "true"
		labels["kueue-optimizer.gke.io/kueue-exclude"] = "true"
	}
	for k, v := range extraLabels {
		labels[k] = v
	}
	return map[string]any{
		"apiVersion": "v1",
		"kind":       "Namespace",
		"metadata": map[string]any{
			"name":   name,
			"labels": labels,
		},
	}
}

// BuildResourceFlavorManifest builds a Kueue v1beta2 ResourceFlavor manifest.
func BuildResourceFlavorManifest(name string, nodeLabels map[string]string) map[string]any {
	if name == "" {
		name = schema.DefaultFlavorName
	}
	nl := map[string]any{}
	if nodeLabels == nil {
		nl["type"] = "kwok"
	} else {
		for k, v := range nodeLabels {
			nl[k] = v
		}
	}
	return map[string]any{
		"apiVersion": "kueue.x-k8s.io/v1beta2",
		"kind":       "ResourceFlavor",
		"metadata":   map[string]any{"name": name},
		"spec": map[string]any{
			"nodeLabels": nl,
		},
	}
}

// BuildWorkloadPriorityClassManifest builds a Kueue v1beta2 WorkloadPriorityClass manifest.
func BuildWorkloadPriorityClassManifest(name string, value int) map[string]any {
	return map[string]any{
		"apiVersion": "kueue.x-k8s.io/v1beta2",
		"kind":       "WorkloadPriorityClass",
		"metadata":   map[string]any{"name": name},
		"value":      value,
	}
}

// BuildPriorityClassManifest builds a Kubernetes scheduling.k8s.io/v1 PriorityClass manifest.
func BuildPriorityClassManifest(name string, value int, globalDefault bool, description string) map[string]any {
	doc := map[string]any{
		"apiVersion":    "scheduling.k8s.io/v1",
		"kind":          "PriorityClass",
		"metadata":      map[string]any{"name": name},
		"value":         value,
		"globalDefault": globalDefault,
	}
	if description != "" {
		doc["description"] = description
	}
	return doc
}

// BuildRuntimeClassManifest builds a Kubernetes node.k8s.io/v1 RuntimeClass manifest.
func BuildRuntimeClassManifest(name, handler string) map[string]any {
	if handler == "" {
		handler = "runc"
	}
	return map[string]any{
		"apiVersion": "node.k8s.io/v1",
		"kind":       "RuntimeClass",
		"metadata":   map[string]any{"name": name},
		"handler":    handler,
	}
}

// BuildTopologyManifest builds a Kueue v1beta2 Topology manifest from ordered nodeLabel levels.
func BuildTopologyManifest(name string, levels []string) map[string]any {
	if name == "" {
		name = schema.DefaultTopologyName
	}
	lvlItems := make([]any, 0, len(levels))
	for _, l := range levels {
		if trimmed := strings.TrimSpace(l); trimmed != "" {
			lvlItems = append(lvlItems, map[string]any{"nodeLabel": trimmed})
		}
	}
	return map[string]any{
		"apiVersion": "kueue.x-k8s.io/v1beta2",
		"kind":       "Topology",
		"metadata":   map[string]any{"name": name},
		"spec": map[string]any{
			"levels": lvlItems,
		},
	}
}

// BuildCohortManifest builds a Kueue v1beta2 Cohort manifest.
func BuildCohortManifest(name string) map[string]any {
	return map[string]any{
		"apiVersion": "kueue.x-k8s.io/v1beta2",
		"kind":       "Cohort",
		"metadata":   map[string]any{"name": name},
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
	FairSharingWeight any
	AdmissionChecks   []string
}

// BuildClusterQueueManifest builds a Kueue v1beta2 ClusterQueue manifest.
func BuildClusterQueueManifest(opts ClusterQueueOptions) (map[string]any, error) {
	strategy := opts.QueueingStrategy
	if strategy == "" {
		strategy = "StrictFIFO"
	}
	flavor := opts.FlavorName
	if flavor == "" {
		flavor = schema.DefaultFlavorName
	}
	covered := make([]any, 0, len(opts.Resources))
	resList := make([]any, 0, len(opts.Resources))
	for _, r := range opts.Resources {
		covered = append(covered, r.Name)
		entry := map[string]any{
			"name":         r.Name,
			"nominalQuota": r.NominalQuota,
		}
		if r.BorrowingLimit != "" {
			entry["borrowingLimit"] = r.BorrowingLimit
		}
		if r.LendingLimit != "" {
			entry["lendingLimit"] = r.LendingLimit
		}
		resList = append(resList, entry)
	}

	spec := map[string]any{
		"namespaceSelector": map[string]any{},
		"queueingStrategy":  strategy,
		"resourceGroups": []any{
			map[string]any{
				"coveredResources": covered,
				"flavors": []any{
					map[string]any{
						"name":      flavor,
						"resources": resList,
					},
				},
			},
		},
	}
	if opts.CohortName != "" {
		spec["cohortName"] = opts.CohortName
	}
	if opts.EnableFairSharing {
		w := opts.FairSharingWeight
		if w == nil {
			w = 1
		}
		spec["fairSharing"] = map[string]any{"weight": w}
	} else if opts.FairSharingWeight != nil {
		spec["fairSharing"] = map[string]any{"weight": opts.FairSharingWeight}
	}
	if opts.EnablePreemption {
		preempt := map[string]any{
			"withinClusterQueue":  "LowerPriority",
			"reclaimWithinCohort": "Any",
		}
		if !opts.EnableFairSharing {
			preempt["borrowWithinCohort"] = map[string]any{
				"policy": "LowerPriority",
			}
		}
		spec["preemption"] = preempt
	}
	if len(opts.AdmissionChecks) > 0 {
		seen := make(map[string]bool, len(opts.AdmissionChecks))
		checks := make([]any, 0, len(opts.AdmissionChecks))
		for _, ac := range opts.AdmissionChecks {
			acName := strings.TrimSpace(ac)
			if acName == "" {
				continue
			}
			if seen[acName] {
				return nil, fmt.Errorf("duplicate AdmissionCheck name in ClusterQueue %q: %q", opts.Name, acName)
			}
			seen[acName] = true
			checks = append(checks, map[string]any{"name": acName})
		}
		if len(checks) > 64 {
			return nil, fmt.Errorf("ClusterQueue %q specifies %d admissionChecks (Kueue CRD maximum is 64)", opts.Name, len(checks))
		}
		if len(checks) > 0 {
			spec["admissionChecksStrategy"] = map[string]any{"admissionChecks": checks}
		}
	}

	return map[string]any{
		"apiVersion": "kueue.x-k8s.io/v1beta2",
		"kind":       "ClusterQueue",
		"metadata":   map[string]any{"name": opts.Name},
		"spec":       spec,
	}, nil
}

// BuildLocalQueueManifest builds a Kueue v1beta2 LocalQueue manifest.
func BuildLocalQueueManifest(name, namespace, clusterQueue string) map[string]any {
	return map[string]any{
		"apiVersion": "kueue.x-k8s.io/v1beta2",
		"kind":       "LocalQueue",
		"metadata": map[string]any{
			"name":      name,
			"namespace": namespace,
		},
		"spec": map[string]any{
			"clusterQueue": clusterQueue,
		},
	}
}

// BuildMultiKueueKubeconfigSecretManifest builds an Opaque Secret storing a worker kubeconfig under key "kubeconfig".
func BuildMultiKueueKubeconfigSecretManifest(name, kubeconfigYAML, namespace string) map[string]any {
	if namespace == "" {
		namespace = "kueue-system"
	}
	return map[string]any{
		"apiVersion": "v1",
		"kind":       "Secret",
		"metadata": map[string]any{
			"name":      name,
			"namespace": namespace,
			"labels": map[string]any{
				"app.kubernetes.io/part-of": schema.MultiKueuePartOfLabelValue,
			},
		},
		"type": "Opaque",
		"data": map[string]any{
			"kubeconfig": base64.StdEncoding.EncodeToString([]byte(kubeconfigYAML)),
		},
	}
}

// BuildMultiKueueClusterManifest builds a Kueue v1beta2 MultiKueueCluster manifest referencing a Secret.
func BuildMultiKueueClusterManifest(name, secretName string) map[string]any {
	return map[string]any{
		"apiVersion": "kueue.x-k8s.io/v1beta2",
		"kind":       "MultiKueueCluster",
		"metadata":   map[string]any{"name": name},
		"spec": map[string]any{
			"clusterSource": map[string]any{
				"kubeConfig": map[string]any{
					"locationType": "Secret",
					"location":     secretName,
				},
			},
		},
	}
}

// BuildMultiKueueConfigManifest builds a Kueue v1beta2 MultiKueueConfig manifest (1..20 unique clusters).
func BuildMultiKueueConfigManifest(name string, clusters []string) (map[string]any, error) {
	seen := make(map[string]bool, len(clusters))
	clean := make([]any, 0, len(clusters))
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
	return map[string]any{
		"apiVersion": "kueue.x-k8s.io/v1beta2",
		"kind":       "MultiKueueConfig",
		"metadata":   map[string]any{"name": name},
		"spec": map[string]any{
			"clusters": clean,
		},
	}, nil
}

// BuildMultiKueueAdmissionCheckManifest builds a Kueue v1beta2 AdmissionCheck for MultiKueue.
func BuildMultiKueueAdmissionCheckManifest(name, configName, controllerName string) map[string]any {
	if controllerName == "" {
		controllerName = "kueue.x-k8s.io/multikueue"
	}
	return map[string]any{
		"apiVersion": "kueue.x-k8s.io/v1beta2",
		"kind":       "AdmissionCheck",
		"metadata":   map[string]any{"name": name},
		"spec": map[string]any{
			"controllerName": controllerName,
			"parameters": map[string]any{
				"apiGroup": "kueue.x-k8s.io",
				"kind":     "MultiKueueConfig",
				"name":     configName,
			},
		},
	}
}

// JobSetOptions specifies parameters for BuildJobSetManifest.
type JobSetOptions struct {
	Name                string
	Namespace           string
	LocalQueueName      string
	Pods                int
	CPU                 int
	MemGi               int
	PodExecutionSeconds float64
	PauseImage          string
	ExtraAnnotations    map[string]string
	ExtraLabels         map[string]string
}

// BuildJobSetManifest builds a synthetic JobSet manifest targeting a Kueue LocalQueue.
func BuildJobSetManifest(opts JobSetOptions) map[string]any {
	pauseImg := opts.PauseImage
	if pauseImg == "" {
		pauseImg = schema.DefaultPauseImage
	}
	execStr := schema.FormatPodExecutionSeconds(opts.PodExecutionSeconds, 0.1)

	labels := map[string]any{
		"kueue.x-k8s.io/queue-name": opts.LocalQueueName,
	}
	for k, v := range opts.ExtraLabels {
		labels[k] = v
	}
	annotations := map[string]any{
		"kueue-optimizer.gke.io/pod-count":  strconv.Itoa(opts.Pods),
		"kueue-optimizer.gke.io/pod-cpu":    strconv.Itoa(opts.CPU),
		"kueue-optimizer.gke.io/pod-memory": fmt.Sprintf("%dGi", opts.MemGi),
	}
	for k, v := range opts.ExtraAnnotations {
		annotations[k] = v
	}

	res := map[string]any{
		"cpu":    strconv.Itoa(opts.CPU),
		"memory": fmt.Sprintf("%dGi", opts.MemGi),
	}

	return map[string]any{
		"apiVersion": "jobset.x-k8s.io/v1alpha2",
		"kind":       "JobSet",
		"metadata": map[string]any{
			"name":        opts.Name,
			"namespace":   opts.Namespace,
			"labels":      labels,
			"annotations": annotations,
		},
		"spec": map[string]any{
			"replicatedJobs": []any{
				map[string]any{
					"name":     "workers",
					"replicas": 1,
					"template": map[string]any{
						"spec": map[string]any{
							"parallelism":  opts.Pods,
							"completions":  opts.Pods,
							"backoffLimit": 0,
							"template": map[string]any{
								"metadata": map[string]any{
									"annotations": map[string]any{
										"kueue-optimizer.gke.io/pod-execution-time-seconds": execStr,
									},
								},
								"spec": map[string]any{
									"restartPolicy": "Never",
									"containers": []any{
										map[string]any{
											"name":  "pause",
											"image": pauseImg,
											"resources": map[string]any{
												"requests": maps.Clone(res),
												"limits":   maps.Clone(res),
											},
										},
									},
								},
							},
						},
					},
				},
			},
		},
	}
}
