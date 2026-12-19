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
	"fmt"
	"maps"
	"regexp"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
)

const (
	KueueQueueLabel                       = "kueue.x-k8s.io/queue-name"
	KueueManagedLabel                     = "kueue.x-k8s.io/managed"
	KueuePriorityClassLabel               = "kueue.x-k8s.io/priority-class"
	KueuePrebuiltWorkloadLabel            = "kueue.x-k8s.io/prebuilt-workload-name"
	KueueJobOwnerNameAnnotation           = "kueue.x-k8s.io/job-owner-name"
	KueueJobOwnerGVKAnnotation            = "kueue.x-k8s.io/job-owner-gvk"
	KueuePodGroupNameLabel                = "kueue.x-k8s.io/pod-group-name"
	KueueIsGroupWorkloadAnnotation        = "kueue.x-k8s.io/is-group-workload"
	KueueRoleHashAnnotation               = "kueue.x-k8s.io/role-hash"
	KueueSuspendedByParentAnnot           = "kueue.x-k8s.io/pod-suspending-parent"
	KueueAdmissionGateName                = "kueue.x-k8s.io/admission"
	KueueTopologyGateName                 = "kueue.x-k8s.io/topology"
	KueueWorkloadAnnot                    = "kueue.x-k8s.io/workload"
	KueueWorkloadSliceNameAnnot           = "kueue.x-k8s.io/workload-slice-name"
	KueueWorkloadSliceReplacementForAnnot = "kueue.x-k8s.io/workload-slice-replacement-for"
	KueuePodSetRequiredTopologyAnnot      = "kueue.x-k8s.io/podset-required-topology"
	KueuePodSetPreferredTopologyAnnot     = "kueue.x-k8s.io/podset-preferred-topology"
	KueuePodSetUnconstrainedTopologyAnnot = "kueue.x-k8s.io/podset-unconstrained-topology"
	KueuePodSetSliceRequiredTopologyAnnot = "kueue.x-k8s.io/podset-slice-required-topology"
	KueuePodSetSliceConstraintsAnnot      = "kueue.x-k8s.io/podset-slice-required-topology-constraints"
	KueuePodGroupPodIndexLabel            = "kueue.x-k8s.io/pod-group-pod-index"
	KueuePodGroupPodIndexLabelAnnot       = "kueue.x-k8s.io/pod-group-pod-index-label"
	KueuePodSetGroupNameAnnot             = "kueue.x-k8s.io/podset-group-name"
	KueueJobUIDLabel                      = "kueue.x-k8s.io/job-uid"
	KueueMultiKueueControllerName         = kueuev1beta2.MultiKueueControllerName
	KueueMultiKueueOriginLabel            = kueuev1beta2.MultiKueueOriginLabel
	KueueMultiKueueOriginUIDAnnotation    = kueuev1beta2.MultiKueueOriginUIDAnnotation
	KueueMultiKueueWorkerPodLabel         = kueuev1beta2.MultiKueueWorkerWorkloadPodLabel
	JobSetExclusiveTopologyAnnot          = "alpha.jobset.sigs.k8s.io/exclusive-topology"
	JobSetGraduatedExclusiveTopologyAnnot = "jobset.sigs.k8s.io/exclusive-topology"
	LWSExclusiveTopologyAnnot             = "leaderworkerset.sigs.k8s.io/exclusive-topology"
	LWSSubGroupExclusiveTopologyAnnot     = "leaderworkerset.sigs.k8s.io/subgroup-exclusive-topology"
	KueueOptimizerTemplateHashAnnot       = "kueue-optimizer.gke.io/template-hash"
	KueueOptimizerLongRunningPodAnnot     = "kueue-optimizer.gke.io/long-running-pod"
	KueueOptimizerDeploymentNameAnnot     = "kueue-optimizer.gke.io/deployment-name"
	KueueOptimizerInfiniteDurationAnnot   = "kueue-optimizer.gke.io/infinite-duration"
)

// nonHashedKinds lists object kinds (lowercase) whose names are preserved under plain --hash-names
// (without --full-anonymization). Under --full-anonymization, ClusterQueue, Cohort,
// LocalQueue, ResourceFlavor, Node, Topology, and non-system Namespaces are anonymized as well.
var nonHashedKinds = map[string]bool{
	"namespace":             true,
	"node":                  true,
	"clusterqueue":          true,
	"cohort":                true,
	"localqueue":            true,
	"resourceflavor":        true,
	"topology":              true,
	"workloadpriorityclass": true,
	"priorityclass":         true,
	"runtimeclass":          true,
	"admissioncheck":        true,
	"multikueueconfig":      true,
	"multikueuecluster":     true,
}

// preservedSystemNamespaces lists built-in Kubernetes, controller, and `kueue-optimizer` chamber
// system namespaces that carry no tenant identity and must remain plaintext even under
// --full-anonymization so replay and saturation accounting distinguish system/infra pods cleanly.
// Populated from scraper/contract.json (coreSystemNamespaces + defaultNamespace + chamberInfraNamespace).
var preservedSystemNamespaces = schemaContract.PreservedSystemNamespaces()

// IsPreservedSystemNamespace returns true if ns is empty or one of the standard built-in
// system/chamber namespaces kept plaintext under --full-anonymization.
func IsPreservedSystemNamespace(ns string) bool {
	return ns == "" || preservedSystemNamespaces[ns]
}

// controllerWorkloadNameLabelKeys lists controller-owned label keys (all lowercase) whose values
// always mirror a hashed Job, JobSet, LeaderWorkerSet, Ray, PodGroup, or Kueue Workload name/UID.
// Their keys remain plain even under --hash-label-keys so Kubernetes/Kueue controllers recognize
// them, while their values are always hashed under --hash-names to preserve referential integrity.
var controllerWorkloadNameLabelKeys = map[string]bool{
	"job-name":                                 true,
	"batch.kubernetes.io/job-name":             true,
	"controller-uid":                           true,
	"batch.kubernetes.io/controller-uid":       true,
	"jobset.sigs.k8s.io/jobset-name":           true,
	"jobset.sigs.k8s.io/jobset-uid":            true,
	"jobset.sigs.k8s.io/job-key":               true,
	"jobset.sigs.k8s.io/coordinator":           true,
	"alpha.jobset.sigs.k8s.io/namespaced-job":  true,
	"leaderworkerset.sigs.k8s.io/name":         true,
	"leaderworkerset.sigs.k8s.io/leader-name":  true,
	"leaderworkerset.sigs.k8s.io/group-key":    true,
	"leaderworkerset.sigs.k8s.io/subgroup-key": true,
	"ray.io/cluster":                           true,
	"ray.io/originated-from-cr-name":           true,
	KueuePrebuiltWorkloadLabel:                 true,
	KueuePodGroupNameLabel:                     true,
	KueueWorkloadAnnot:                         true,
	KueueJobUIDLabel:                           true,
	KueueMultiKueueOriginUIDAnnotation:         true,
}

// labelKeysHoldingWorkloadNames lists label keys (all lowercase) whose values represent
// workload/job/pod/cluster/deployment names that should be hashed when SHA-256 name replacement is enabled.
// Built from the base workload-name keys plus controllerWorkloadNameLabelKeys so the two sets stay in sync.
var labelKeysHoldingWorkloadNames = func() map[string]bool {
	m := map[string]bool{
		"app":                              true,
		"k8s-app":                          true,
		"app.kubernetes.io/name":           true,
		"app.kubernetes.io/instance":       true,
		"disaggregatedset.x-k8s.io/name":   true,
		"ray.io/identifier":                true,
		"ray.io/headless-worker-svc":       true,
		"ray.io/worker-group-replica-name": true,
		"ray.io/cronjob-name":              true,
	}
	maps.Copy(m, controllerWorkloadNameLabelKeys)
	return m
}()

// infraWorkloadLabelKeys lists strictly workload-scoped label keys (all lowercase) that can also
// appear on Node.metadata.labels, PodSpec.nodeSelector, and NodeAffinity (for example JobSet's
// exclusive-placement nodeSelector strategy alpha.jobset.sigs.k8s.io/namespaced-job=<ns>_<job>)
// and must therefore be hashed uniformly by both ShouldHashLabel and ShouldHashWorkloadLabel.
var infraWorkloadLabelKeys = map[string]bool{
	"jobset.sigs.k8s.io/jobset-name":          true,
	"jobset.sigs.k8s.io/jobset-uid":           true,
	"jobset.sigs.k8s.io/job-key":              true,
	"jobset.sigs.k8s.io/coordinator":          true,
	"alpha.jobset.sigs.k8s.io/namespaced-job": true,
}

// labelKeysHoldingPodSetNames lists label keys (all lowercase) whose values hold user-chosen
// PodSet / ReplicatedJob / Ray worker-group names that must be hashed with HashPodSetName so they
// match sanitized JobSet.spec.replicatedJobs[].name and Ray workerGroupSpecs[].groupName.
var labelKeysHoldingPodSetNames = map[string]bool{
	"jobset.sigs.k8s.io/replicatedjob-name": true,
	"jobset.sigs.k8s.io/group-name":         true,
	"kueue.x-k8s.io/podset":                 true,
	"ray.io/group":                          true,
}

// annotationKeysHoldingPodSetNames lists annotation keys (all lowercase) whose values hold
// user-chosen PodSet / ReplicatedJob names hashed with HashPodSetName.
var annotationKeysHoldingPodSetNames = map[string]bool{
	"jobset.sigs.k8s.io/replicatedjob-name": true,
	"jobset.sigs.k8s.io/group-name":         true,
	"kueue.x-k8s.io/podset":                 true,
}

// annotationKeysHoldingLabelKeys lists annotation keys (all lowercase) whose values are
// Kubernetes node or pod label keys (such as Kueue TAS topology levels, pod-index labels,
// or JobSet/LeaderWorkerSet exclusive topology keys) that must be rewritten with HashLabelKey
// whenever --hash-label-keys is enabled.
var annotationKeysHoldingLabelKeys = map[string]bool{
	KueuePodSetRequiredTopologyAnnot:                       true,
	KueuePodSetPreferredTopologyAnnot:                      true,
	KueuePodSetSliceRequiredTopologyAnnot:                  true,
	KueuePodGroupPodIndexLabelAnnot:                        true,
	JobSetExclusiveTopologyAnnot:                           true,
	"alpha.jobset.x-k8s.io/exclusive-topology":             true,
	JobSetGraduatedExclusiveTopologyAnnot:                  true,
	LWSExclusiveTopologyAnnot:                              true,
	"leaderworkerset.x-k8s.io/exclusive-topology":          true,
	LWSSubGroupExclusiveTopologyAnnot:                      true,
	"leaderworkerset.x-k8s.io/subgroup-exclusive-topology": true,
}

// fixedPodSetNames lists standard controller-generated PodSet role names that carry no
// user/business identity and must remain plain so Kueue/LWS/Ray/Job semantics stay intact.
var fixedPodSetNames = map[string]bool{
	"main":      true,
	"head":      true,
	"leader":    true,
	"worker":    true,
	"submitter": true,
	"default":   true,
}

// annotationKeysHoldingWorkloadNames lists annotation keys (all lowercase) whose values represent
// workload/job/pod names that should be hashed when SHA-256 name replacement is enabled.
var annotationKeysHoldingWorkloadNames = map[string]bool{
	KueueJobOwnerNameAnnotation:                  true,
	KueuePrebuiltWorkloadLabel:                   true,
	KueuePodGroupNameLabel:                       true,
	KueueWorkloadAnnot:                           true,
	KueueWorkloadSliceNameAnnot:                  true,
	KueueWorkloadSliceReplacementForAnnot:        true,
	KueuePodSetGroupNameAnnot:                    true,
	KueueJobUIDLabel:                             true,
	KueueOptimizerDeploymentNameAnnot:            true,
	"jobset.sigs.k8s.io/jobset-name":             true,
	"jobset.sigs.k8s.io/jobset-uid":              true,
	"jobset.sigs.k8s.io/job-key":                 true,
	"jobset.sigs.k8s.io/coordinator":             true,
	"alpha.jobset.sigs.k8s.io/namespaced-job":    true,
	"leaderworkerset.sigs.k8s.io/leader-name":    true,
	"leaderworkerset.sigs.k8s.io/leader-address": true,
	"leaderworkerset.sigs.k8s.io/group-key":      true,
	"leaderworkerset.sigs.k8s.io/subgroup-key":   true,
}

// parentWorkflowKinds lists Kubernetes/CRD kinds for the workflow APIs tracked separately from standalone Pods.
var parentWorkflowKinds = map[string]bool{
	"Job":             true,
	"JobSet":          true,
	"LeaderWorkerSet": true,
	"Deployment":      true,
	"ReplicaSet":      true,
	"StatefulSet":     true,
	"RayJob":          true,
	"RayCluster":      true,
}

// allowedAnnotationDomains lists the official DNS domains (matched exactly or as a dot-separated
// subdomain suffix) whose annotations are retained on sanitized objects.
var allowedAnnotationDomains = []string{
	"kubernetes.io",
	"k8s.io",
	"x-k8s.io",
	"kueue-optimizer.gke.io",
}

// deniedAnnotationDomains lists sub-domains within allowedAnnotationDomains (matched exact or as a
// dot-separated subdomain) whose annotations carry cluster-management or multicluster metadata that
// must always be stripped.
var deniedAnnotationDomains = []string{
	"cluster.x-k8s.io",
	"multicluster.x-k8s.io",
}

// deniedAnnotationKeys lists specific annotation keys (all lowercase) within allowed domains that
// must always be stripped because they can embed unsanitized manifests, CLI commands, container specs,
// container names, serialized owner references, raw UIDs, raw node selectors, host security profiles,
// cloud project/volume identifiers, internal node IPs, chamber-internal hold/original-name markers,
// or raw JSON workload maps.
var deniedAnnotationKeys = func() map[string]bool {
	m := map[string]bool{
		strings.ToLower(corev1.LastAppliedConfigAnnotation):  true, // kubectl.kubernetes.io/last-applied-configuration
		"kubectl.kubernetes.io/default-container":            true,
		"kubectl.kubernetes.io/default-logs-container":       true,
		"deployment.kubernetes.io/revision":                  true,
		"kubernetes.io/change-cause":                         true,
		"kubernetes.io/created-by":                           true,
		"kubernetes.io/description":                          true,
		"kubernetes.io/service-account.name":                 true,
		"kubernetes.io/service-account.uid":                  true,
		"pod.alpha.kubernetes.io/init-containers":            true,
		"pod.beta.kubernetes.io/init-containers":             true,
		"pod.alpha.kubernetes.io/init-container-statuses":    true,
		"pod.beta.kubernetes.io/init-container-statuses":     true,
		"csi.volume.kubernetes.io/nodeid":                    true,
		"alpha.kubernetes.io/provided-node-ip":               true,
		"seccomp.security.alpha.kubernetes.io/pod":           true,
		"kueue.x-k8s.io/multikueue-origin-uid":               true,
		"kueue.x-k8s.io/podset-topology-spreading":           true,
		"kueue.x-k8s.io/admission-gated-by":                  true,
		"scheduler.alpha.kubernetes.io/node-selector":        true,
		"leaderworkerset.sigs.k8s.io/group-restart-counts":   true,
		"leaderworkerset.sigs.k8s.io/group-recreate-pending": true,
	}
	// Chamber-internal runtime hold & replay metadata annotations are merged from
	// scraper/contract.json so the scraper and pkg/schema stay in sync.
	maps.Copy(m, schemaContract.LeakedRuntimeAnnotationKeys())
	return m
}()

// deniedAnnotationPrefixes lists annotation key prefixes (all lowercase) within allowed domains
// whose keys or values can embed container names, ProvisioningRequest parameters, or custom
// localhost security profile paths.
var deniedAnnotationPrefixes = []string{
	"seccomp.security.alpha.kubernetes.io/",
	"container.seccomp.security.alpha.kubernetes.io/",
	"apparmor.security.beta.kubernetes.io/",
	"container.apparmor.security.beta.kubernetes.io/",
	"provreq.kueue.x-k8s.io/",
}

// deniedNodeLabelKeys lists cloud-provider and cluster-identifying label keys (all lowercase)
// that can leak cluster names, cloud project/subscription IDs, VM instance IDs, or node service
// accounts across Nodes, infrastructure CRs, workflows, selectors, and TopologyAssignments,
// while preserving scheduling, hardware, and topology labels needed by ResourceFlavor, Topology,
// and Pod nodeSelector/nodeAffinity.
var deniedNodeLabelKeys = map[string]bool{
	"cloud.google.com/gke-cluster-name":    true,
	"cloud.google.com/gke-boot-disk":       true,
	"cloud.google.com/project":             true,
	"project.cloud.google.com/id":          true,
	"iam.gke.io/node-service-account":      true,
	"topology.gke.io/cluster":              true,
	"alpha.eksctl.io/cluster-name":         true,
	"alpha.eksctl.io/instance-id":          true,
	"eks.amazonaws.com/nodegroup-image":    true,
	"kubernetes.azure.com/cluster":         true,
	"kubernetes.azure.com/subscription-id": true,
}

// hashedLabelKeys lists default organizational/identity metadata label keys (all lowercase)
// matched both unprefixed and as "<domain>/<name>" across infrastructure (Nodes, Namespaces,
// ResourceFlavors, Taints, Tolerations) and workflow objects when hashing is enabled.
// Users can extend this list via --extra-hash-labels.
var hashedLabelKeys = map[string]bool{
	"owner":        true,
	"team":         true,
	"customer":     true,
	"client":       true,
	"user":         true,
	"username":     true,
	"author":       true,
	"creator":      true,
	"maintainer":   true,
	"contact":      true,
	"email":        true,
	"department":   true,
	"org":          true,
	"organization": true,
	"cost-center":  true,
	"cost_center":  true,
	"costcenter":   true,
	"billing":      true,
	"project":      true,
	"account":      true,
	"tenant":       true,
}

// fullAnonymizationHashedLabelKeys lists infrastructure and scheduling label keys (all lowercase)
// hashed only when --full-anonymization is enabled. Hostname labels repeat Node names, while GKE
// nodepool and reservation-name labels can embed customer identifiers. Hashing by key here keeps
// Node labels, ResourceFlavor nodeLabels, Pod nodeSelector/nodeAffinity, taints/tolerations,
// TopologyAssignment level values, and unhealthyNodes consistent across scraped files.
var fullAnonymizationHashedLabelKeys = map[string]bool{
	"kubernetes.io/hostname":                 true,
	"cloud.google.com/gke-nodepool":          true,
	"cloud.google.com/gke-np-default-subnet": true,
	"cloud.google.com/reservation-name":      true,
}

// workflowHashedLabelKeys lists exact application/service/ML metadata label keys (all lowercase)
// whose values are hashed strictly on workflow objects, templates, and workflow selectors (never on
// Node, ResourceFlavor, RuntimeClass, or Namespace labels, so vendor hardware/system labels such as
// gpu.nvidia.com/model or kubernetes.io/component remain plain and inspectable).
var workflowHashedLabelKeys = map[string]bool{
	"app.kubernetes.io/part-of":    true,
	"app.kubernetes.io/component":  true,
	"app.kubernetes.io/managed-by": true,
	"helm.sh/chart":                true,
	"service":                      true,
	"part-of":                      true,
	"component":                    true,
	"managed-by":                   true,
	"chart":                        true,
	"release":                      true,
	"model":                        true,
	"experiment":                   true,
	"workload":                     true,
	"run":                          true,
	"run-id":                       true,
	"run_id":                       true,
}

// appHelmHashedLabelKeys lists exact application/Helm/GitOps metadata label keys (all lowercase)
// hashed on Namespaces (matching SanitizeNamespaceLabelSelector), Kueue queue/cohort CRs
// (ClusterQueue, Cohort, LocalQueue), and workflows when hashing is enabled, while keeping
// Node, ResourceFlavor, and RuntimeClass hardware labels untouched.
var appHelmHashedLabelKeys = map[string]bool{
	"k8s-app":                      true,
	"app":                          true,
	"app.kubernetes.io/part-of":    true,
	"app.kubernetes.io/instance":   true,
	"app.kubernetes.io/component":  true,
	"app.kubernetes.io/managed-by": true,
	"helm.sh/chart":                true,
	"service":                      true,
	"release":                      true,
}

// protectedLabelKeys lists Kueue/Kubernetes control-plane label keys (all lowercase) whose values
// must never be hashed via --extra-hash-labels under plain --hash-names (under --full-anonymization,
// queue and non-system namespace keys are handled explicitly by sanitizeFullAnonLabelValue).
var protectedLabelKeys = map[string]bool{
	KueueQueueLabel:                     true,
	KueueManagedLabel:                   true,
	KueuePriorityClassLabel:             true,
	KueueMultiKueueOriginLabel:          true,
	KueueMultiKueueWorkerPodLabel:       true,
	"kueue.x-k8s.io/exclude":            true,
	"kueue.x-k8s.io/cluster-queue-name": true,
	"kueue.x-k8s.io/local-queue-name":   true,
	"kubernetes.io/metadata.name":       true,
}

// builtInPlainLabels lists the strictly minimal set of label/taint keys (all lowercase) whose
// keys and values must stay plain even in label allowlist mode (--hash-all-labels /
// --allow-plain-labels / --hash-label-keys) because Kubernetes, Kueue, KWOK, or the
// kueue-optimizer evaluation system inspects their exact keys and non-confidential control values
// (booleans, integer indices/counts, node-condition taints, or unhashed WorkloadPriorityClass names).
// Note: There is intentionally NO broad exemption for kubernetes.io, k8s.io, or x-k8s.io domains.
var builtInPlainLabels = map[string]bool{
	// Kueue control-plane flags & unhashed WorkloadPriorityClass references.
	KueuePriorityClassLabel:                   true,
	KueueManagedLabel:                         true,
	"kueue.x-k8s.io/exclude":                  true,
	KueueMultiKueueOriginLabel:                true,
	KueueMultiKueueWorkerPodLabel:             true,
	"kueue.x-k8s.io/pod-group-total-count":    true,
	"kueue.x-k8s.io/pod-group-fast-admission": true,
	KueuePodGroupPodIndexLabel:                true,
	"kueue.x-k8s.io/max-exec-time-seconds":    true,
	// KWOK node taint/toleration required by kueue-optimizer chambers.
	"kwok.x-k8s.io/node": true,
	// Built-in Kubernetes Node condition taints (always empty values; required for kube-controller-manager,
	// kube-scheduler, KWOK node-failure replay, and Kueue TAS node-failure handling).
	"node.kubernetes.io/not-ready":           true,
	"node.kubernetes.io/unreachable":         true,
	"node.kubernetes.io/unschedulable":       true,
	"node.kubernetes.io/out-of-disk":         true,
	"node.kubernetes.io/memory-pressure":     true,
	"node.kubernetes.io/disk-pressure":       true,
	"node.kubernetes.io/pid-pressure":        true,
	"node.kubernetes.io/network-unavailable": true,
	// Built-in Kubernetes / JobSet / LeaderWorkerSet / Ray numeric index and fixed-enum controller labels.
	"batch.kubernetes.io/job-completion-index":   true,
	"apps.kubernetes.io/pod-index":               true,
	"jobset.sigs.k8s.io/job-index":               true,
	"jobset.sigs.k8s.io/job-global-index":        true,
	"jobset.sigs.k8s.io/job-group-index":         true,
	"jobset.sigs.k8s.io/replicatedjob-replicas":  true,
	"jobset.sigs.k8s.io/global-replicas":         true,
	"jobset.sigs.k8s.io/group-replicas":          true,
	"leaderworkerset.sigs.k8s.io/group-index":    true,
	"leaderworkerset.sigs.k8s.io/worker-index":   true,
	"leaderworkerset.sigs.k8s.io/subgroup-index": true,
	"leaderworkerset.sigs.k8s.io/role":           true,
	"ray.io/node-type":                           true,
	"ray.io/is-ray-node":                         true,
}

// builtInSystemPlainKeyLabels lists structural Kubernetes/Kueue label keys (all lowercase) whose
// KEY must stay plain even under --hash-label-keys so Kubernetes apiserver, Kueue TAS/webhooks,
// and workflow controllers function, while their VALUE is still anonymized according to the
// referenced entity or label allowlist rules (e.g., kubernetes.io/hostname value is hashed unless
// allowlisted without --full-anonymization; kubernetes.io/metadata.name and queue labels match the
// anonymized Namespace/LocalQueue/ClusterQueue name; controller workload/PodSet labels are always hashed).
var builtInSystemPlainKeyLabels = map[string]bool{
	"kubernetes.io/metadata.name":       true,
	"kubernetes.io/hostname":            true,
	KueueQueueLabel:                     true,
	"kueue.x-k8s.io/local-queue-name":   true,
	"kueue.x-k8s.io/cluster-queue-name": true,
}

func isBuiltInPlainLabelLower(lowerKey string) bool {
	if builtInPlainLabels[lowerKey] {
		return true
	}
	return exactDomainMatches(lowerKey, "kueue-optimizer.gke.io")
}

func isBuiltInPlainKeyLower(lowerKey string) bool {
	return isBuiltInPlainLabelLower(lowerKey) ||
		builtInSystemPlainKeyLabels[lowerKey] ||
		controllerWorkloadNameLabelKeys[lowerKey] ||
		labelKeysHoldingPodSetNames[lowerKey]
}

// isStandardK8sOrKueueKeyLower reports whether lowerKey belongs to kubernetes.io (or a subdomain)
// or kueue.x-k8s.io (or a subdomain). Under --strict-anonymization (without --hash-label-keys),
// these standard upstream API keys stay readable while their values remain default-deny hashed,
// whereas all custom/cloud/unprefixed keys outside kubernetes.io/ and kueue.x-k8s.io/ are hashed.
func isStandardK8sOrKueueKeyLower(lowerKey string) bool {
	domain, name, hasSlash := strings.Cut(lowerKey, "/")
	if !hasSlash || domain == "" || name == "" {
		return false
	}
	return domain == "kubernetes.io" ||
		strings.HasSuffix(domain, ".kubernetes.io") ||
		domain == "kueue.x-k8s.io" ||
		strings.HasSuffix(domain, ".kueue.x-k8s.io")
}

func isBuiltInSystemPriorityClass(name string) bool {
	return name == "system-cluster-critical" || name == "system-node-critical"
}

func exactDomainMatches(lowerKey, domain string) bool {
	d, name, hasSlash := strings.Cut(lowerKey, "/")
	return hasSlash && name != "" && d == domain
}

type labelPatternKind int

const (
	labelPatternExact        labelPatternKind = iota // exact key: "<name>" or "<domain>/<name>"
	labelPatternExactDomain                          // "<domain>/*": exact domain only (never matches subdomains)
	labelPatternSubdomainAny                         // "*.<domain>/*": strict subdomains of <domain> only, any name
	labelPatternSubdomainKey                         // "*.<domain>/<name>": strict subdomains of <domain> with exact <name>
)

type labelAllowlistPattern struct {
	kind   labelPatternKind
	domain string // lowercased domain (without leading "*.")
	name   string // lowercased exact key (for Exact) or name part (for SubdomainKey)
	raw    string
}

func (p labelAllowlistPattern) matches(lowerKey string) bool {
	switch p.kind {
	case labelPatternExact:
		return lowerKey == p.name
	case labelPatternExactDomain:
		d, name, hasSlash := strings.Cut(lowerKey, "/")
		return hasSlash && name != "" && d == p.domain
	case labelPatternSubdomainAny:
		d, name, hasSlash := strings.Cut(lowerKey, "/")
		return hasSlash && name != "" && strings.HasSuffix(d, "."+p.domain)
	case labelPatternSubdomainKey:
		d, name, hasSlash := strings.Cut(lowerKey, "/")
		return hasSlash && name == p.name && strings.HasSuffix(d, "."+p.domain)
	default:
		return false
	}
}

func parseLabelAllowlistPattern(raw string) (labelAllowlistPattern, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return labelAllowlistPattern{}, fmt.Errorf("allow-plain-labels entry must not be empty")
	}
	entry := strings.ToLower(trimmed)
	if strings.ContainsAny(entry, " \t\r\n") {
		return labelAllowlistPattern{}, fmt.Errorf("invalid --allow-plain-labels entry %q: must not contain whitespace", raw)
	}
	if strings.Count(entry, "/") > 1 {
		return labelAllowlistPattern{}, fmt.Errorf("invalid --allow-plain-labels entry %q: at most one '/' is allowed", raw)
	}
	if !strings.Contains(entry, "*") {
		// Exact key: validate using Kubernetes qualified-name rules (using original case for name segment).
		if errs := validation.IsQualifiedName(trimmed); len(errs) > 0 {
			return labelAllowlistPattern{}, fmt.Errorf("invalid --allow-plain-labels exact key %q: %s", raw, strings.Join(errs, "; "))
		}
		return labelAllowlistPattern{
			kind: labelPatternExact,
			name: entry,
			raw:  entry,
		}, nil
	}

	prefix, namePart, hasSlash := strings.Cut(entry, "/")
	if !hasSlash || prefix == "" || namePart == "" {
		return labelAllowlistPattern{}, fmt.Errorf(
			"invalid --allow-plain-labels pattern %q: wildcards must use '<domain>/*' (exact domain only), '*.<domain>/*' (subdomains only), or '*.<domain>/<name>'",
			raw,
		)
	}

	if subDomain, isSub := strings.CutPrefix(prefix, "*."); isSub {
		if subDomain == "" || strings.Contains(subDomain, "*") {
			return labelAllowlistPattern{}, fmt.Errorf(
				"invalid --allow-plain-labels subdomain pattern %q: expected '*.<domain>/*' or '*.<domain>/<name>'",
				raw,
			)
		}
		if errs := validation.IsDNS1123Subdomain(subDomain); len(errs) > 0 {
			return labelAllowlistPattern{}, fmt.Errorf("invalid --allow-plain-labels domain %q in %q: %s", subDomain, raw, strings.Join(errs, "; "))
		}
		if namePart == "*" {
			return labelAllowlistPattern{
				kind:   labelPatternSubdomainAny,
				domain: subDomain,
				raw:    entry,
			}, nil
		}
		if strings.Contains(namePart, "*") {
			return labelAllowlistPattern{}, fmt.Errorf(
				"invalid --allow-plain-labels pattern %q: name segment must be '*' or an exact label name without '*'",
				raw,
			)
		}
		_, origName, _ := strings.Cut(trimmed, "/")
		if errs := validation.IsQualifiedName(origName); len(errs) > 0 {
			return labelAllowlistPattern{}, fmt.Errorf("invalid --allow-plain-labels name %q in %q: %s", origName, raw, strings.Join(errs, "; "))
		}
		return labelAllowlistPattern{
			kind:   labelPatternSubdomainKey,
			domain: subDomain,
			name:   namePart,
			raw:    entry,
		}, nil
	}

	// Exact-domain wildcard: must be "<domain>/*" with no "*" in domain.
	if namePart != "*" || strings.Contains(prefix, "*") {
		return labelAllowlistPattern{}, fmt.Errorf(
			"invalid --allow-plain-labels pattern %q: supported wildcard forms are '<domain>/*' (exact domain only), '*.<domain>/*' (subdomains only), and '*.<domain>/<name>'",
			raw,
		)
	}
	if errs := validation.IsDNS1123Subdomain(prefix); len(errs) > 0 {
		return labelAllowlistPattern{}, fmt.Errorf("invalid --allow-plain-labels domain %q in %q: %s", prefix, raw, strings.Join(errs, "; "))
	}
	return labelAllowlistPattern{
		kind:   labelPatternExactDomain,
		domain: prefix,
		raw:    entry,
	}, nil
}

// ValidateAllowPlainLabels validates a slice of --allow-plain-labels entries and returns an error
// if any entry is malformed or ambiguous.
func ValidateAllowPlainLabels(entries []string) error {
	for _, raw := range entries {
		if strings.TrimSpace(raw) == "" {
			continue
		}
		if _, err := parseLabelAllowlistPattern(raw); err != nil {
			return err
		}
	}
	return nil
}

// kueueAdmissionInjectedTemplateKeys lists runtime keys injected by Kueue onto workflow
// PodTemplateSpec metadata upon admission that should not be persisted on scraped templates.
var kueueAdmissionInjectedTemplateKeys = map[string]bool{
	KueueWorkloadAnnot:                  true,
	"kueue.x-k8s.io/cluster-queue-name": true,
	"kueue.x-k8s.io/local-queue-name":   true,
	"kueue.x-k8s.io/podset":             true,
}

type admissionCheckParamKey struct {
	apiGroup string
	kind     string
}

// allowedAdmissionCheckParamRefs is the fail-closed allowlist of scheduling-only
// AdmissionCheck.spec.parameters (apiGroup, kind) pairs (all lowercase). Every other
// parameter reference (Secret, ConfigMap, ClusterProfile, third-party credential CRDs, etc.)
// is unconditionally stripped.
var allowedAdmissionCheckParamRefs = map[admissionCheckParamKey]bool{
	{apiGroup: "kueue.x-k8s.io", kind: "multikueueconfig"}:          true,
	{apiGroup: "kueue.x-k8s.io", kind: "provisioningrequestconfig"}: true,
}

var (
	condURLPattern         = regexp.MustCompile(`(?i)(?:https?|wss?|grpc|tcp|s3|gs|redis)://[^\s"'` + "`" + `<>]+`)
	condIPv4Pattern        = regexp.MustCompile(`\b(?:\d{1,3}\.){3}\d{1,3}(?::\d+)?\b`)
	condIPv6BracketPattern = regexp.MustCompile(`\[[0-9a-fA-F:]*:(?:(?:\d{1,3}\.){3}\d{1,3}|[0-9a-fA-F:]+)\](?::\d+)?`)
	condIPv6PlainPattern   = regexp.MustCompile(`(?i)(?:^|[\s(@=,])(?:(?:[0-9a-f]{1,4}:){7}[0-9a-f]{1,4}|(?:[0-9a-f]{1,4}:){1,6}:(?:(?:\d{1,3}\.){3}\d{1,3}|[0-9a-f]{1,4}(?::[0-9a-f]{1,4}){0,5})|::(?:[0-9a-f]{1,4}:){0,5}(?:(?:\d{1,3}\.){3}\d{1,3}|[0-9a-f]{1,4}))(?:\b|$)`)
	condTokenPattern       = regexp.MustCompile(`(?i)\b(?:(?:bearer|basic|token)\s+(?:["'][^"'\s]+["']|[A-Za-z0-9._~+/=-]+)|(?:[A-Za-z0-9-]*_)?(?:token|password|passwd|secret|api[_-]?key|access[_-]?key)\s*[=:]\s*(?:["'][^"'\s]+["']|[A-Za-z0-9._~+/=-]+))`)
)

// scrubConditionMessage redacts free-form condition messages completely when --hash-names is enabled,
// and scrubs URLs, IPv4/IPv6 endpoints, and bearer/basic/key/password/token literals even when --hash-names is disabled.
func scrubConditionMessage(msg string, hasher SensitiveDataHasher) string {
	if msg == "" {
		return ""
	}
	if effectiveHasher(hasher).IsEnabled() {
		return ""
	}
	cleaned := condURLPattern.ReplaceAllString(msg, "[REDACTED]")
	cleaned = condTokenPattern.ReplaceAllString(cleaned, "[REDACTED]")
	cleaned = condIPv6BracketPattern.ReplaceAllString(cleaned, "[REDACTED]")
	cleaned = condIPv6PlainPattern.ReplaceAllStringFunc(cleaned, func(match string) string {
		if len(match) > 0 {
			switch match[0] {
			case ' ', '\t', '\n', '\r', '(', '@', '=', ',':
				return match[:1] + "[REDACTED]"
			}
		}
		return "[REDACTED]"
	})
	cleaned = condIPv4Pattern.ReplaceAllString(cleaned, "[REDACTED]")
	return cleaned
}

func matchesDomainList(domain string, list []string) bool {
	if domain == "" || strings.HasPrefix(domain, ".") {
		return false
	}
	for _, allowed := range list {
		if domain == allowed || strings.HasSuffix(domain, "."+allowed) {
			return true
		}
	}
	return false
}

func isAllowedDomain(domain string) bool {
	if matchesDomainList(domain, deniedAnnotationDomains) {
		return false
	}
	return matchesDomainList(domain, allowedAnnotationDomains)
}
