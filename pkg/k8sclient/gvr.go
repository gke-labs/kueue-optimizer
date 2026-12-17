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

// Package k8sclient provides native client-go Kubernetes and virtual KWOK API
// server clients, in-process Service port-forwarding, Secret log redaction, and
// chamber cluster synchronization helpers.
package k8sclient

import (
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// ResourceAPIInfo describes default API routing and scoping metadata for a Kubernetes Kind.
type ResourceAPIInfo struct {
	DefaultAPIVersion string
	Group             string
	Version           string
	Resource          string
	Namespaced        bool
}

// ResourceAPIInfoMap maps known Kubernetes, Kueue, JobSet, Ray, LWS, KWOK, RBAC,
// and admission webhook Kinds to their default API version, plural resource name,
// and namespace scope.
var ResourceAPIInfoMap = map[string]ResourceAPIInfo{
	"Node":                           newResourceAPIInfo("v1", "nodes", false),
	"Namespace":                      newResourceAPIInfo("v1", "namespaces", false),
	"Secret":                         newResourceAPIInfo("v1", "secrets", true),
	"ConfigMap":                      newResourceAPIInfo("v1", "configmaps", true),
	"Service":                        newResourceAPIInfo("v1", "services", true),
	"ServiceAccount":                 newResourceAPIInfo("v1", "serviceaccounts", true),
	"Pod":                            newResourceAPIInfo("v1", "pods", true),
	"Job":                            newResourceAPIInfo("batch/v1", "jobs", true),
	"CronJob":                        newResourceAPIInfo("batch/v1", "cronjobs", true),
	"Deployment":                     newResourceAPIInfo("apps/v1", "deployments", true),
	"StatefulSet":                    newResourceAPIInfo("apps/v1", "statefulsets", true),
	"DaemonSet":                      newResourceAPIInfo("apps/v1", "daemonsets", true),
	"ReplicaSet":                     newResourceAPIInfo("apps/v1", "replicasets", true),
	"LeaderWorkerSet":                newResourceAPIInfo("leaderworkerset.x-k8s.io/v1", "leaderworkersets", true),
	"RayJob":                         newResourceAPIInfo("ray.io/v1", "rayjobs", true),
	"RayCluster":                     newResourceAPIInfo("ray.io/v1", "rayclusters", true),
	"RayService":                     newResourceAPIInfo("ray.io/v1", "rayservices", true),
	"JobSet":                         newResourceAPIInfo("jobset.x-k8s.io/v1alpha2", "jobsets", true),
	"Topology":                       newResourceAPIInfo("kueue.x-k8s.io/v1beta2", "topologies", false),
	"ResourceFlavor":                 newResourceAPIInfo("kueue.x-k8s.io/v1beta2", "resourceflavors", false),
	"AdmissionCheck":                 newResourceAPIInfo("kueue.x-k8s.io/v1beta2", "admissionchecks", false),
	"MultiKueueConfig":               newResourceAPIInfo("kueue.x-k8s.io/v1beta2", "multikueueconfigs", false),
	"MultiKueueCluster":              newResourceAPIInfo("kueue.x-k8s.io/v1beta2", "multikueueclusters", false),
	"ProvisioningRequestConfig":      newResourceAPIInfo("kueue.x-k8s.io/v1beta2", "provisioningrequestconfigs", false),
	"ProvisioningRequest":            newResourceAPIInfo("autoscaling.x-k8s.io/v1beta1", "provisioningrequests", true),
	"WorkloadPriorityClass":          newResourceAPIInfo("kueue.x-k8s.io/v1beta2", "workloadpriorityclasses", false),
	"PriorityClass":                  newResourceAPIInfo("scheduling.k8s.io/v1", "priorityclasses", false),
	"RuntimeClass":                   newResourceAPIInfo("node.k8s.io/v1", "runtimeclasses", false),
	"Cohort":                         newResourceAPIInfo("kueue.x-k8s.io/v1beta2", "cohorts", false),
	"ClusterQueue":                   newResourceAPIInfo("kueue.x-k8s.io/v1beta2", "clusterqueues", false),
	"LocalQueue":                     newResourceAPIInfo("kueue.x-k8s.io/v1beta2", "localqueues", true),
	"Workload":                       newResourceAPIInfo("kueue.x-k8s.io/v1beta2", "workloads", true),
	"Stage":                          newResourceAPIInfo("kwok.x-k8s.io/v1alpha1", "stages", false),
	"MutatingWebhookConfiguration":   newResourceAPIInfo("admissionregistration.k8s.io/v1", "mutatingwebhookconfigurations", false),
	"ValidatingWebhookConfiguration": newResourceAPIInfo("admissionregistration.k8s.io/v1", "validatingwebhookconfigurations", false),
	"ClusterRole":                    newResourceAPIInfo("rbac.authorization.k8s.io/v1", "clusterroles", false),
	"ClusterRoleBinding":             newResourceAPIInfo("rbac.authorization.k8s.io/v1", "clusterrolebindings", false),
	"Role":                           newResourceAPIInfo("rbac.authorization.k8s.io/v1", "roles", true),
	"RoleBinding":                    newResourceAPIInfo("rbac.authorization.k8s.io/v1", "rolebindings", true),
	"CustomResourceDefinition":       newResourceAPIInfo("apiextensions.k8s.io/v1", "customresourcedefinitions", false),
	"APIService":                     newResourceAPIInfo("apiregistration.k8s.io/v1", "apiservices", false),
}

func newResourceAPIInfo(defaultAPIVersion, resource string, namespaced bool) ResourceAPIInfo {
	group, version := ParseAPIVersion(defaultAPIVersion)
	return ResourceAPIInfo{
		DefaultAPIVersion: defaultAPIVersion,
		Group:             group,
		Version:           version,
		Resource:          resource,
		Namespaced:        namespaced,
	}
}

// ParseAPIVersion splits a Kubernetes apiVersion string (e.g. "v1" or "apps/v1")
// into its (group, version) pair.
func ParseAPIVersion(apiVersion string) (group, version string) {
	clean := strings.TrimSpace(apiVersion)
	if clean == "" {
		return "", "v1"
	}
	if idx := strings.IndexByte(clean, '/'); idx >= 0 {
		return clean[:idx], clean[idx+1:]
	}
	return "", clean
}

// LookupResourceAPIInfo returns metadata for a known Kubernetes Kind.
func LookupResourceAPIInfo(kind string) (ResourceAPIInfo, bool) {
	info, ok := ResourceAPIInfoMap[strings.TrimSpace(kind)]
	return info, ok
}

// PluralizeKind derives a lowercase REST plural name from an unknown Kubernetes Kind
// using English pluralization rules (consonant+y -> ies, s/x/z/ch/sh -> es, else s).
func PluralizeKind(kind string) string {
	lower := strings.ToLower(strings.TrimSpace(kind))
	if lower == "" {
		return ""
	}
	if strings.HasSuffix(lower, "y") && len(lower) > 1 && !strings.ContainsRune("aeiou", rune(lower[len(lower)-2])) {
		return lower[:len(lower)-1] + "ies"
	}
	for _, suffix := range []string{"s", "x", "z", "ch", "sh"} {
		if strings.HasSuffix(lower, suffix) {
			return lower + "es"
		}
	}
	return lower + "s"
}

// ResolveGVR resolves (apiVersion, kind) to a GroupVersionResource and namespace scope.
// Explicit apiVersion overrides the default API group/version for known kinds.
// Unknown kinds default to namespaced=true with English pluralization fallback.
func ResolveGVR(apiVersion, kind string) (schema.GroupVersionResource, bool) {
	cleanKind := strings.TrimSpace(kind)
	cleanAPI := strings.TrimSpace(apiVersion)

	info, known := ResourceAPIInfoMap[cleanKind]
	var resource string
	var namespaced bool
	effAPI := cleanAPI
	if known {
		resource = info.Resource
		namespaced = info.Namespaced
		if effAPI == "" {
			effAPI = info.DefaultAPIVersion
		}
	} else {
		resource = PluralizeKind(cleanKind)
		namespaced = true
		if effAPI == "" {
			effAPI = "v1"
		}
	}
	group, version := ParseAPIVersion(effAPI)
	return schema.GroupVersionResource{
		Group:    group,
		Version:  version,
		Resource: resource,
	}, namespaced
}

// ResourceRESTPath builds the Kubernetes REST API path for an object using unified
// GVR/plural/scope metadata, defaulting empty namespaces on known namespaced kinds to "default".
func ResourceRESTPath(apiVersion, kind, namespace, name string) (string, error) {
	return ResourceRESTPathWithDefaultNS(apiVersion, kind, namespace, name, "default")
}

// ResourceRESTPathWithDefaultNS builds the Kubernetes REST API path for an object,
// using defaultNamespace when a known namespaced kind omits namespace.
func ResourceRESTPathWithDefaultNS(apiVersion, kind, namespace, name, defaultNamespace string) (string, error) {
	cleanName := strings.TrimSpace(name)
	if cleanName == "" {
		return "", fmt.Errorf("resource name must be non-empty for kind %q", kind)
	}
	cleanKind := strings.TrimSpace(kind)
	_, known := ResourceAPIInfoMap[cleanKind]
	gvr, namespaced := ResolveGVR(apiVersion, cleanKind)

	var prefix string
	if gvr.Group == "" {
		prefix = "/api/" + gvr.Version
	} else {
		prefix = "/apis/" + gvr.Group + "/" + gvr.Version
	}

	if !namespaced {
		return fmt.Sprintf("%s/%s/%s", prefix, gvr.Resource, cleanName), nil
	}
	effNS := strings.TrimSpace(namespace)
	if effNS == "" && known {
		effNS = strings.TrimSpace(defaultNamespace)
	}
	if effNS != "" {
		return fmt.Sprintf("%s/namespaces/%s/%s/%s", prefix, effNS, gvr.Resource, cleanName), nil
	}
	return fmt.Sprintf("%s/%s/%s", prefix, gvr.Resource, cleanName), nil
}

// ParseYAMLDocuments decodes a single- or multi-document YAML stream into normalized
// JSON-compatible Kubernetes object maps (safe for unstructured.Unstructured and json.Marshal).
// Empty or comment-only documents are skipped.
func ParseYAMLDocuments(yamlText string) ([]map[string]any, error) {
	dec := yaml.NewDecoder(strings.NewReader(yamlText))
	var docs []map[string]any
	for {
		var node yaml.Node
		err := dec.Decode(&node)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("parse YAML document: %w", err)
		}
		if node.Kind == 0 {
			continue
		}
		var raw any
		if err := node.Decode(&raw); err != nil {
			return nil, fmt.Errorf("decode YAML document: %w", err)
		}
		if raw == nil {
			continue
		}
		normalized := normalizeYAMLValue(raw)
		m, ok := normalized.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("YAML document must be a mapping, got %T", raw)
		}
		if len(m) == 0 {
			continue
		}
		docs = append(docs, m)
	}
	return docs, nil
}

// normalizeYAMLValue recursively converts yaml.v3 decoded values into types accepted by
// k8s.io/apimachinery/pkg/apis/meta/v1/unstructured and encoding/json.
func normalizeYAMLValue(v any) any {
	switch tv := v.(type) {
	case nil, bool, string, float64, int64:
		return tv
	case int:
		return int64(tv)
	case int32:
		return int64(tv)
	case uint:
		return int64(tv)
	case uint32:
		return int64(tv)
	case uint64:
		return float64(tv)
	case float32:
		return float64(tv)
	case time.Time:
		if tv.Nanosecond() != 0 {
			return tv.UTC().Format(time.RFC3339Nano)
		}
		return tv.UTC().Format(time.RFC3339)
	case map[string]any:
		out := make(map[string]any, len(tv))
		for k, val := range tv {
			out[k] = normalizeYAMLValue(val)
		}
		return out
	case map[any]any:
		out := make(map[string]any, len(tv))
		for k, val := range tv {
			out[fmt.Sprint(k)] = normalizeYAMLValue(val)
		}
		return out
	case []any:
		out := make([]any, len(tv))
		for i, elem := range tv {
			out[i] = normalizeYAMLValue(elem)
		}
		return out
	default:
		return tv
	}
}
