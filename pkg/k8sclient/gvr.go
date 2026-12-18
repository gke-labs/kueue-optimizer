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

// Package k8sclient provides native client-go Kubernetes and virtual kwok-kube-apiserver
// clients, in-process Service port-forwarding, Secret log redaction, and
// kueue-optimizer chamber cluster synchronization helpers.
package k8sclient

import (
	"context"
	"fmt"
	"net/url"
	"strings"
	"sync"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	nodev1 "k8s.io/api/node/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	k8sschema "k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/discovery/cached/memory"
	"k8s.io/client-go/restmapper"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// Typed GroupVersionResource definitions for Kubernetes, Kueue, JobSet, and CRD resources.
var (
	PodsV1GVR       = corev1.SchemeGroupVersion.WithResource("pods")
	NodesV1GVR      = corev1.SchemeGroupVersion.WithResource("nodes")
	NamespacesV1GVR = corev1.SchemeGroupVersion.WithResource("namespaces")
	SecretsV1GVR    = corev1.SchemeGroupVersion.WithResource("secrets")
	ConfigMapsV1GVR = corev1.SchemeGroupVersion.WithResource("configmaps")

	DeploymentsV1GVR  = appsv1.SchemeGroupVersion.WithResource("deployments")
	StatefulSetsV1GVR = appsv1.SchemeGroupVersion.WithResource("statefulsets")
	ReplicaSetsV1GVR  = appsv1.SchemeGroupVersion.WithResource("replicasets")

	JobsV1GVR = batchv1.SchemeGroupVersion.WithResource("jobs")

	RuntimeClassesV1GVR  = nodev1.SchemeGroupVersion.WithResource("runtimeclasses")
	PriorityClassesV1GVR = schedulingv1.SchemeGroupVersion.WithResource("priorityclasses")

	MutatingWebhookConfigurationsV1GVR   = admissionregistrationv1.SchemeGroupVersion.WithResource("mutatingwebhookconfigurations")
	ValidatingWebhookConfigurationsV1GVR = admissionregistrationv1.SchemeGroupVersion.WithResource("validatingwebhookconfigurations")

	WorkloadV1Beta2GVR                  = kueuev1beta2.SchemeGroupVersion.WithResource("workloads")
	ClusterQueueV1Beta2GVR              = kueuev1beta2.SchemeGroupVersion.WithResource("clusterqueues")
	LocalQueueV1Beta2GVR                = kueuev1beta2.SchemeGroupVersion.WithResource("localqueues")
	CohortV1Beta2GVR                    = kueuev1beta2.SchemeGroupVersion.WithResource("cohorts")
	ResourceFlavorV1Beta2GVR            = kueuev1beta2.SchemeGroupVersion.WithResource("resourceflavors")
	TopologyV1Beta2GVR                  = kueuev1beta2.SchemeGroupVersion.WithResource("topologies")
	AdmissionCheckV1Beta2GVR            = kueuev1beta2.SchemeGroupVersion.WithResource("admissionchecks")
	MultiKueueConfigV1Beta2GVR          = kueuev1beta2.SchemeGroupVersion.WithResource("multikueueconfigs")
	MultiKueueClusterV1Beta2GVR         = kueuev1beta2.SchemeGroupVersion.WithResource("multikueueclusters")
	WorkloadPriorityClassV1Beta2GVR     = kueuev1beta2.SchemeGroupVersion.WithResource("workloadpriorityclasses")
	ProvisioningRequestConfigV1Beta2GVR = kueuev1beta2.SchemeGroupVersion.WithResource("provisioningrequestconfigs")

	WorkloadV1Beta1GVR            = k8sschema.GroupVersionResource{Group: kueuev1beta2.SchemeGroupVersion.Group, Version: "v1beta1", Resource: "workloads"}
	JobSetV1Alpha2GVR             = k8sschema.GroupVersionResource{Group: "jobset.x-k8s.io", Version: "v1alpha2", Resource: "jobsets"}
	CustomResourceDefinitionV1GVR = k8sschema.GroupVersionResource{Group: "apiextensions.k8s.io", Version: "v1", Resource: "customresourcedefinitions"}
)

// ResourceAPIInfo describes default API routing and scoping metadata for a Kubernetes Kind.
type ResourceAPIInfo struct {
	DefaultAPIVersion string
	Group             string
	Version           string
	Resource          string
	Namespaced        bool
}

type resourceAPIEntry struct {
	kind string
	info ResourceAPIInfo
}

var knownResourceAPIEntries = []resourceAPIEntry{
	{"Node", newResourceAPIInfo("v1", "nodes", false)},
	{"Namespace", newResourceAPIInfo("v1", "namespaces", false)},
	{"Secret", newResourceAPIInfo("v1", "secrets", true)},
	{"ConfigMap", newResourceAPIInfo("v1", "configmaps", true)},
	{"Service", newResourceAPIInfo("v1", "services", true)},
	{"ServiceAccount", newResourceAPIInfo("v1", "serviceaccounts", true)},
	{"Pod", newResourceAPIInfo("v1", "pods", true)},
	{"Job", newResourceAPIInfo("batch/v1", "jobs", true)},
	{"CronJob", newResourceAPIInfo("batch/v1", "cronjobs", true)},
	{"Deployment", newResourceAPIInfo("apps/v1", "deployments", true)},
	{"StatefulSet", newResourceAPIInfo("apps/v1", "statefulsets", true)},
	{"DaemonSet", newResourceAPIInfo("apps/v1", "daemonsets", true)},
	{"ReplicaSet", newResourceAPIInfo("apps/v1", "replicasets", true)},
	{"LeaderWorkerSet", newResourceAPIInfo("leaderworkerset.x-k8s.io/v1", "leaderworkersets", true)},
	{"RayJob", newResourceAPIInfo("ray.io/v1", "rayjobs", true)},
	{"RayCluster", newResourceAPIInfo("ray.io/v1", "rayclusters", true)},
	{"RayService", newResourceAPIInfo("ray.io/v1", "rayservices", true)},
	{"JobSet", newResourceAPIInfo("jobset.x-k8s.io/v1alpha2", "jobsets", true)},
	{"Topology", newResourceAPIInfo("kueue.x-k8s.io/v1beta2", "topologies", false)},
	{"ResourceFlavor", newResourceAPIInfo("kueue.x-k8s.io/v1beta2", "resourceflavors", false)},
	{"AdmissionCheck", newResourceAPIInfo("kueue.x-k8s.io/v1beta2", "admissionchecks", false)},
	{"MultiKueueConfig", newResourceAPIInfo("kueue.x-k8s.io/v1beta2", "multikueueconfigs", false)},
	{"MultiKueueCluster", newResourceAPIInfo("kueue.x-k8s.io/v1beta2", "multikueueclusters", false)},
	{"ProvisioningRequestConfig", newResourceAPIInfo("kueue.x-k8s.io/v1beta2", "provisioningrequestconfigs", false)},
	{"ProvisioningRequest", newResourceAPIInfo("autoscaling.x-k8s.io/v1beta1", "provisioningrequests", true)},
	{"WorkloadPriorityClass", newResourceAPIInfo("kueue.x-k8s.io/v1beta2", "workloadpriorityclasses", false)},
	{"PriorityClass", newResourceAPIInfo("scheduling.k8s.io/v1", "priorityclasses", false)},
	{"RuntimeClass", newResourceAPIInfo("node.k8s.io/v1", "runtimeclasses", false)},
	{"Cohort", newResourceAPIInfo("kueue.x-k8s.io/v1beta2", "cohorts", false)},
	{"ClusterQueue", newResourceAPIInfo("kueue.x-k8s.io/v1beta2", "clusterqueues", false)},
	{"LocalQueue", newResourceAPIInfo("kueue.x-k8s.io/v1beta2", "localqueues", true)},
	{"Workload", newResourceAPIInfo("kueue.x-k8s.io/v1beta2", "workloads", true)},
	{"Stage", newResourceAPIInfo("kwok.x-k8s.io/v1alpha1", "stages", false)},
	{"MutatingWebhookConfiguration", newResourceAPIInfo("admissionregistration.k8s.io/v1", "mutatingwebhookconfigurations", false)},
	{"ValidatingWebhookConfiguration", newResourceAPIInfo("admissionregistration.k8s.io/v1", "validatingwebhookconfigurations", false)},
	{"ClusterRole", newResourceAPIInfo("rbac.authorization.k8s.io/v1", "clusterroles", false)},
	{"ClusterRoleBinding", newResourceAPIInfo("rbac.authorization.k8s.io/v1", "clusterrolebindings", false)},
	{"Role", newResourceAPIInfo("rbac.authorization.k8s.io/v1", "roles", true)},
	{"RoleBinding", newResourceAPIInfo("rbac.authorization.k8s.io/v1", "rolebindings", true)},
	{"CustomResourceDefinition", newResourceAPIInfo("apiextensions.k8s.io/v1", "customresourcedefinitions", false)},
	{"APIService", newResourceAPIInfo("apiregistration.k8s.io/v1", "apiservices", false)},
}

// ResourceAPIInfoMap maps known Kubernetes, Kueue, JobSet, Ray, LWS, KWOK, RBAC,
// and admission webhook GroupKinds to their default API version, plural resource name,
// and namespace scope.
var ResourceAPIInfoMap = buildResourceAPIInfoMap()

var resourceAPIInfoByKind = buildResourceAPIInfoByKind()

func buildResourceAPIInfoMap() map[k8sschema.GroupKind]ResourceAPIInfo {
	m := make(map[k8sschema.GroupKind]ResourceAPIInfo, len(knownResourceAPIEntries))
	for _, e := range knownResourceAPIEntries {
		m[k8sschema.GroupKind{Group: e.info.Group, Kind: e.kind}] = e.info
	}
	return m
}

func buildResourceAPIInfoByKind() map[string]ResourceAPIInfo {
	m := make(map[string]ResourceAPIInfo, len(knownResourceAPIEntries))
	for _, e := range knownResourceAPIEntries {
		if _, exists := m[e.kind]; !exists {
			m[e.kind] = e.info
		}
	}
	return m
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

// LookupResourceAPIInfo returns default metadata for a known Kubernetes Kind when
// apiVersion/group is omitted.
func LookupResourceAPIInfo(kind string) (ResourceAPIInfo, bool) {
	info, ok := resourceAPIInfoByKind[strings.TrimSpace(kind)]
	return info, ok
}

// LookupResourceAPIInfoByGK returns metadata for a known (apiVersion, kind) pair using
// GroupKind lookup. When apiVersion is empty, it falls back to matching by Kind alone.
func LookupResourceAPIInfoByGK(apiVersion, kind string) (ResourceAPIInfo, bool) {
	cleanKind := strings.TrimSpace(kind)
	if cleanKind == "" {
		return ResourceAPIInfo{}, false
	}
	cleanAPI := strings.TrimSpace(apiVersion)
	if cleanAPI == "" {
		info, ok := resourceAPIInfoByKind[cleanKind]
		return info, ok
	}
	group, _ := ParseAPIVersion(cleanAPI)
	info, ok := ResourceAPIInfoMap[k8sschema.GroupKind{Group: group, Kind: cleanKind}]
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

func resolveFromInfo(cleanAPI string, info ResourceAPIInfo) (k8sschema.GroupVersionResource, bool) {
	effAPI := cleanAPI
	if effAPI == "" {
		effAPI = info.DefaultAPIVersion
	}
	group, version := ParseAPIVersion(effAPI)
	return k8sschema.GroupVersionResource{
		Group:    group,
		Version:  version,
		Resource: info.Resource,
	}, info.Namespaced
}

// ResolveGVR resolves (apiVersion, kind) to a GroupVersionResource and namespace scope.
// GroupKind lookup prevents collisions across API groups; explicit apiVersion overrides
// the default version for matching groups. Unknown GroupKinds default to namespaced=true
// with English pluralization fallback.
func ResolveGVR(apiVersion, kind string) (k8sschema.GroupVersionResource, bool) {
	cleanKind := strings.TrimSpace(kind)
	cleanAPI := strings.TrimSpace(apiVersion)

	if info, known := LookupResourceAPIInfoByGK(cleanAPI, cleanKind); known {
		return resolveFromInfo(cleanAPI, info)
	}
	effAPI := cleanAPI
	if effAPI == "" {
		effAPI = "v1"
	}
	group, version := ParseAPIVersion(effAPI)
	return k8sschema.GroupVersionResource{
		Group:    group,
		Version:  version,
		Resource: PluralizeKind(cleanKind),
	}, true
}

func apiGroupVersionPrefix(gvr k8sschema.GroupVersionResource) string {
	if gvr.Group == "" {
		return "/api/" + url.PathEscape(gvr.Version)
	}
	return "/apis/" + url.PathEscape(gvr.Group) + "/" + url.PathEscape(gvr.Version)
}

func buildCollectionAPIPath(gvr k8sschema.GroupVersionResource, namespace string) string {
	prefix := apiGroupVersionPrefix(gvr)
	escRes := url.PathEscape(gvr.Resource)
	if effNS := strings.TrimSpace(namespace); effNS != "" {
		return fmt.Sprintf("%s/namespaces/%s/%s", prefix, url.PathEscape(effNS), escRes)
	}
	return fmt.Sprintf("%s/%s", prefix, escRes)
}

// BuildAPIPath builds a safely path-escaped Kubernetes REST API path from an already-resolved
// GVR and namespace scope. For namespaced resources, an empty namespace falls back to
// defaultNamespace when non-empty.
func BuildAPIPath(gvr k8sschema.GroupVersionResource, namespaced bool, namespace, name, defaultNamespace string) (string, error) {
	cleanName := strings.TrimSpace(name)
	if cleanName == "" {
		return "", fmt.Errorf("resource name must be non-empty for resource %q", gvr.Resource)
	}
	prefix := apiGroupVersionPrefix(gvr)
	escRes := url.PathEscape(gvr.Resource)
	escName := url.PathEscape(cleanName)
	if !namespaced {
		return fmt.Sprintf("%s/%s/%s", prefix, escRes, escName), nil
	}
	effNS := strings.TrimSpace(namespace)
	if effNS == "" {
		effNS = strings.TrimSpace(defaultNamespace)
	}
	if effNS != "" {
		return fmt.Sprintf("%s/namespaces/%s/%s/%s", prefix, url.PathEscape(effNS), escRes, escName), nil
	}
	return fmt.Sprintf("%s/%s/%s", prefix, escRes, escName), nil
}

// ResourceRESTPath builds the Kubernetes REST API path for an object using unified
// GVR/plural/scope metadata, defaulting empty namespaces on namespaced kinds to "default".
func ResourceRESTPath(apiVersion, kind, namespace, name string) (string, error) {
	return ResourceRESTPathWithDefaultNS(apiVersion, kind, namespace, name, schema.DefaultNamespace)
}

// ResourceRESTPathWithDefaultNS builds the Kubernetes REST API path for an object,
// using defaultNamespace when a namespaced kind omits namespace.
func ResourceRESTPathWithDefaultNS(apiVersion, kind, namespace, name, defaultNamespace string) (string, error) {
	cleanName := strings.TrimSpace(name)
	if cleanName == "" {
		return "", fmt.Errorf("resource name must be non-empty for kind %q", kind)
	}
	gvr, namespaced := ResolveGVR(apiVersion, kind)
	return BuildAPIPath(gvr, namespaced, namespace, cleanName, defaultNamespace)
}

// discoveryGVRResolver resolves unknown GroupKinds through a cached Kubernetes discovery
// RESTMapper while keeping static GroupKind hits zero-RPC.
// DeferredDiscoveryRESTMapper is internally synchronized, so network RPCs never hold an outer mutex.
type discoveryGVRResolver struct {
	disc       discovery.DiscoveryInterface
	mapperOnce sync.Once
	mapper     *restmapper.DeferredDiscoveryRESTMapper
}

func newDiscoveryGVRResolver(disc discovery.DiscoveryInterface) *discoveryGVRResolver {
	if disc == nil {
		return nil
	}
	return &discoveryGVRResolver{disc: disc}
}

func (r *discoveryGVRResolver) getMapper() *restmapper.DeferredDiscoveryRESTMapper {
	r.mapperOnce.Do(func() {
		r.mapper = restmapper.NewDeferredDiscoveryRESTMapper(memory.NewMemCacheClient(r.disc))
	})
	return r.mapper
}

func (r *discoveryGVRResolver) Resolve(ctx context.Context, apiVersion, kind string) (gvr k8sschema.GroupVersionResource, namespaced bool, known bool) {
	cleanKind := strings.TrimSpace(kind)
	cleanAPI := strings.TrimSpace(apiVersion)
	if info, ok := LookupResourceAPIInfoByGK(cleanAPI, cleanKind); ok {
		gvr, namespaced = resolveFromInfo(cleanAPI, info)
		return gvr, namespaced, true
	}
	if r != nil && r.disc != nil && cleanKind != "" {
		if ctx == nil {
			ctx = context.Background()
		}
		group, version := ParseAPIVersion(cleanAPI)
		gk := k8sschema.GroupKind{Group: group, Kind: cleanKind}
		var versions []string
		if cleanAPI != "" && version != "" {
			versions = []string{version}
		}

		mapper := r.getMapper()
		mapping, err := mapper.RESTMappingWithContext(ctx, gk, versions...)
		if err != nil && meta.IsNoMatchError(err) {
			mapper.ResetWithContext(ctx)
			mapping, err = mapper.RESTMappingWithContext(ctx, gk, versions...)
		}

		if err == nil && mapping != nil {
			isNS := mapping.Scope != nil && mapping.Scope.Name() == meta.RESTScopeNameNamespace
			return mapping.Resource, isNS, true
		}
	}
	gvr, namespaced = ResolveGVR(cleanAPI, cleanKind)
	return gvr, namespaced, false
}

// ParseYAMLDocuments decodes a single- or multi-document YAML stream into normalized,
// deep-copy-safe *unstructured.Unstructured objects. Empty, null, or comment-only
// documents are skipped.
func ParseYAMLDocuments(yamlText string) ([]*unstructured.Unstructured, error) {
	return schema.ParseYAMLUnstructured(yamlText)
}
