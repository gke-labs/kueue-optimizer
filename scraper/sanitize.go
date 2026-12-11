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
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash"
	"io"
	"log"
	"regexp"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	nodev1 "k8s.io/api/node/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	resourcehelper "k8s.io/component-helpers/resource"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	leaderworkersetv1 "sigs.k8s.io/lws/api/leaderworkerset/v1"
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
var labelKeysHoldingWorkloadNames = map[string]bool{
	"app":                                      true,
	"k8s-app":                                  true,
	"app.kubernetes.io/name":                   true,
	"app.kubernetes.io/instance":               true,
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
	"disaggregatedset.x-k8s.io/name":           true,
	"ray.io/cluster":                           true,
	"ray.io/originated-from-cr-name":           true,
	"ray.io/identifier":                        true,
	"ray.io/headless-worker-svc":               true,
	"ray.io/worker-group-replica-name":         true,
	"ray.io/cronjob-name":                      true,
	KueuePrebuiltWorkloadLabel:                 true,
	KueuePodGroupNameLabel:                     true,
	KueueWorkloadAnnot:                         true,
	KueueJobUIDLabel:                           true,
	KueueMultiKueueOriginUIDAnnotation:         true,
}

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
	KueuePodSetRequiredTopologyAnnot:      true,
	KueuePodSetPreferredTopologyAnnot:     true,
	KueuePodSetSliceRequiredTopologyAnnot: true,
	KueuePodGroupPodIndexLabelAnnot:       true,
	JobSetExclusiveTopologyAnnot:          true,
	JobSetGraduatedExclusiveTopologyAnnot: true,
	LWSExclusiveTopologyAnnot:             true,
	LWSSubGroupExclusiveTopologyAnnot:     true,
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
var deniedAnnotationKeys = map[string]bool{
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
	// Chamber-internal runtime hold & replay metadata annotations are merged from
	// scraper/contract.json during init() below so Go and Python stay in sync.
}

func init() {
	for key := range schemaContract.LeakedRuntimeAnnotationKeys() {
		deniedAnnotationKeys[key] = true
	}
}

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
	"kubernetes.io/hostname":            true,
	"cloud.google.com/gke-nodepool":     true,
	"cloud.google.com/reservation-name": true,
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

func effectiveHasher(h SensitiveDataHasher) SensitiveDataHasher {
	if h == nil {
		return NoopHasher{}
	}
	return h
}

// defaultProcessSalt is a 256-bit ephemeral CSPRNG key used as a fail-safe if an uninitialized
// hmacSensitiveDataHasher is ever invoked without an explicit per-Scraper salt.
var defaultProcessSalt = NewRandomHashSalt()

// NewRandomHashSalt generates a fresh 32-byte (256-bit) cryptographically random HMAC key from the OS CSPRNG.
func NewRandomHashSalt() []byte {
	salt := make([]byte, 32)
	if _, err := rand.Read(salt); err != nil {
		panic("crypto/rand.Read failed: " + err.Error())
	}
	return salt
}

// DictionaryEntry maps one anonymized identifier produced by a SensitiveDataHasher back to its original value.
type DictionaryEntry struct {
	Anonymized string
	Original   string
}

type hashDictionary struct {
	mu                  sync.RWMutex
	entries             map[DictionaryEntry]struct{}
	anonToOrig          map[string]string
	ordered             []DictionaryEntry
	warnedInvalidOnce   map[string]bool
	warnedCollisionOnce map[string]bool
}

func newHashDictionary() *hashDictionary {
	return &hashDictionary{
		entries:    make(map[DictionaryEntry]struct{}),
		anonToOrig: make(map[string]string),
	}
}

func isValidDictionaryLineValue(s string) bool {
	return !strings.ContainsAny(s, "\r\n\x00")
}

func sortDictionaryEntries(entries []DictionaryEntry) {
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].Anonymized != entries[j].Anonymized {
			return entries[i].Anonymized < entries[j].Anonymized
		}
		return entries[i].Original < entries[j].Original
	})
}

func (d *hashDictionary) Record(anonymized, original string) {
	if d == nil || anonymized == "" || original == "" || anonymized == original {
		return
	}
	if !isValidDictionaryLineValue(anonymized) || strings.ContainsRune(anonymized, ' ') || !isValidDictionaryLineValue(original) {
		d.mu.Lock()
		if d.warnedInvalidOnce == nil {
			d.warnedInvalidOnce = make(map[string]bool)
		}
		if !d.warnedInvalidOnce[anonymized] {
			d.warnedInvalidOnce[anonymized] = true
			log.Printf("WARN skipping dictionary mapping for %s: original or anonymized value contains newline/control characters", anonymized)
		}
		d.mu.Unlock()
		return
	}
	entry := DictionaryEntry{Anonymized: anonymized, Original: original}
	d.mu.RLock()
	_, exists := d.entries[entry]
	d.mu.RUnlock()
	if exists {
		return
	}
	d.mu.Lock()
	if _, exists := d.entries[entry]; !exists {
		if prevOrig, collision := d.anonToOrig[anonymized]; collision && prevOrig != original {
			if d.warnedCollisionOnce == nil {
				d.warnedCollisionOnce = make(map[string]bool)
			}
			if !d.warnedCollisionOnce[anonymized] {
				d.warnedCollisionOnce[anonymized] = true
				log.Printf("WARN hash dictionary collision detected for token %s", anonymized)
			}
		} else {
			d.anonToOrig[anonymized] = original
		}
		d.entries[entry] = struct{}{}
		d.ordered = append(d.ordered, entry)
	}
	d.mu.Unlock()
}

func (d *hashDictionary) Len() int {
	if d == nil {
		return 0
	}
	d.mu.RLock()
	n := len(d.ordered)
	d.mu.RUnlock()
	return n
}

func (d *hashDictionary) Snapshot() []DictionaryEntry {
	if d == nil {
		return nil
	}
	d.mu.RLock()
	out := slices.Clone(d.ordered)
	d.mu.RUnlock()
	sortDictionaryEntries(out)
	return out
}

func (d *hashDictionary) NewEntriesSince(cursor int) ([]DictionaryEntry, int) {
	if d == nil {
		return nil, cursor
	}
	d.mu.RLock()
	if cursor < 0 {
		cursor = 0
	}
	if cursor >= len(d.ordered) {
		total := len(d.ordered)
		d.mu.RUnlock()
		return nil, total
	}
	delta := slices.Clone(d.ordered[cursor:])
	total := len(d.ordered)
	d.mu.RUnlock()
	sortDictionaryEntries(delta)
	return delta, total
}

// protectedValueSet tracks raw protected infrastructure/tenant names seen when --full-anonymization
// is enabled so arbitrary labels, annotations, selectors, taints, and tolerations that repeat a
// protected Namespace, ClusterQueue, Cohort, LocalQueue, ResourceFlavor, Node, or Topology name
// under an unmapped key are still hashed consistently. Reads are lock-free via copy-on-write
// atomic.Pointer snapshots.
type protectedValueSet struct {
	mu       sync.Mutex
	snapshot atomic.Pointer[map[string]bool]
	gen      atomic.Uint64
}

func newProtectedValueSet() *protectedValueSet {
	p := &protectedValueSet{}
	empty := make(map[string]bool)
	p.snapshot.Store(&empty)
	return p
}

func isAllASCIIDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func isSafeProtectedMatchValue(val string) bool {
	if val == "" || IsPreservedSystemNamespace(val) || isAllASCIIDigits(val) || fixedPodSetNames[strings.ToLower(val)] {
		return false
	}
	switch val {
	case "true", "false", "amd64", "arm64", "linux", "windows", "kwok", "Always", "Never", "IfNotPresent":
		return false
	}
	return true
}

func isProtectedValueKind(kind string) bool {
	switch kind {
	case "Namespace", "ClusterQueue", "Cohort", "LocalQueue", "ResourceFlavor", "Node", "Topology":
		return true
	}
	return false
}

func (p *protectedValueSet) Register(kind, val string) {
	if p == nil || !isProtectedValueKind(kind) || !isSafeProtectedMatchValue(val) {
		return
	}
	if cur := p.snapshot.Load(); cur != nil && (*cur)[val] {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	cur := p.snapshot.Load()
	if cur != nil && (*cur)[val] {
		return
	}
	var prevLen int
	if cur != nil {
		prevLen = len(*cur)
	}
	next := make(map[string]bool, prevLen+1)
	if cur != nil {
		for k, v := range *cur {
			next[k] = v
		}
	}
	next[val] = true
	p.snapshot.Store(&next)
	p.gen.Add(1)
}

func (p *protectedValueSet) Contains(val string) bool {
	if p == nil || val == "" {
		return false
	}
	cur := p.snapshot.Load()
	if cur == nil {
		return false
	}
	return (*cur)[val]
}

func (p *protectedValueSet) Gen() uint64 {
	if p == nil {
		return 0
	}
	return p.gen.Load()
}

// HasherOptions configures SensitiveDataHasher construction.
type HasherOptions struct {
	ExtraLabels        []string
	AllowPlainLabels   []string
	LabelAllowlistMode bool
	HashLabelKeys      bool
	Salt               []byte
	FullAnonymization  bool
	RecordDictionary   bool
}

type sanitizeErrorState struct {
	mu  sync.Mutex
	err error
}

func (s *sanitizeErrorState) Record(err error) {
	if s == nil || err == nil {
		return
	}
	s.mu.Lock()
	if s.err == nil {
		s.err = err
	}
	s.mu.Unlock()
}

func (s *sanitizeErrorState) Err() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	err := s.err
	s.mu.Unlock()
	return err
}

// SensitiveDataHasher anonymizes workload/pod/job names and sensitive or workload-referencing
// label values across scraped infrastructure, workflow, and execution-time records.
type SensitiveDataHasher interface {
	IsEnabled() bool
	HashName(val string) string
	HashPodSetName(val string) string
	HashNameForKind(kind, name string) string
	ShouldHashLabel(key string) bool
	ShouldHashWorkloadLabel(key string) bool
}

// FullAnonymizer is an optional extension implemented by SensitiveDataHasher implementations
// that support --full-anonymization (ClusterQueues, Cohorts, LocalQueues, ResourceFlavors,
// Nodes, Topologies, and non-system Namespaces) via HashNameForKind.
type FullAnonymizer interface {
	SensitiveDataHasher
	IsFullAnonymization() bool
}

// LabelKeyHasher is an optional extension implemented by SensitiveDataHasher implementations
// that support allowlist-based label anonymization (--hash-all-labels / --allow-plain-labels)
// and label key anonymization (--hash-label-keys).
type LabelKeyHasher interface {
	SensitiveDataHasher
	IsLabelAllowlistMode() bool
	IsHashLabelKeys() bool
	ShouldHashLabelKey(key string) bool
	HashLabelKey(key string) string
}

type sanitizeErrorRecorder interface {
	recordSanitizeError(err error)
	sanitizeError() error
}

type protectedValueHasher interface {
	registerProtectedValue(kind, val string)
	isProtectedValue(val string) bool
	protectedValueGen() uint64
}

type unrecordedNameHasher interface {
	hashNameUnrecorded(val string) string
}

type failureRuleHasher interface {
	hashFailurePolicyRuleName(val string) string
}

type dictionaryProvider interface {
	DictionaryEntries() []DictionaryEntry
	DictionaryNewEntriesSince(cursor int) ([]DictionaryEntry, int)
	DictionaryLen() int
}

func isFullAnonymization(h SensitiveDataHasher) bool {
	if fa, ok := h.(FullAnonymizer); ok {
		return fa.IsFullAnonymization()
	}
	return false
}

func isLabelAllowlistMode(h SensitiveDataHasher) bool {
	if lkh, ok := h.(LabelKeyHasher); ok {
		return lkh.IsLabelAllowlistMode()
	}
	return false
}

func isHashLabelKeys(h SensitiveDataHasher) bool {
	if lkh, ok := h.(LabelKeyHasher); ok {
		return lkh.IsHashLabelKeys()
	}
	return false
}

func hashLabelKeyIfNeeded(h SensitiveDataHasher, key string) string {
	if key == "" {
		return ""
	}
	if lkh, ok := h.(LabelKeyHasher); ok && lkh.IsHashLabelKeys() {
		return lkh.HashLabelKey(key)
	}
	return key
}

func recordSanitizeError(h SensitiveDataHasher, err error) {
	if err == nil {
		return
	}
	if rec, ok := h.(sanitizeErrorRecorder); ok {
		rec.recordSanitizeError(err)
	}
}

// SanitizeError returns the first fatal sanitization error recorded by h (for example,
// a nodeAffinity Gt/Lt numeric operator referencing a non-allowlisted label key).
func SanitizeError(h SensitiveDataHasher) error {
	if rec, ok := h.(sanitizeErrorRecorder); ok {
		return rec.sanitizeError()
	}
	return nil
}

type userAllowPlainLabelMatcher interface {
	matchesUserAllowPlainLabel(lowerKey string) bool
}

func isUserAllowPlainLabel(h SensitiveDataHasher, lowerKey string) bool {
	if lowerKey == "" {
		return false
	}
	if m, ok := h.(userAllowPlainLabelMatcher); ok {
		return m.matchesUserAllowPlainLabel(lowerKey)
	}
	return false
}

func hashKindName(h SensitiveDataHasher, kind, name string) string {
	if name == "" {
		return ""
	}
	return effectiveHasher(h).HashNameForKind(kind, name)
}

func registerProtectedName(h SensitiveDataHasher, kind, val string) {
	if pvh, ok := h.(protectedValueHasher); ok {
		pvh.registerProtectedValue(kind, val)
	}
}

func isProtectedValue(h SensitiveDataHasher, val string) bool {
	if val == "" {
		return false
	}
	if pvh, ok := h.(protectedValueHasher); ok {
		return pvh.isProtectedValue(val)
	}
	return false
}

func protectedValueSetGen(h SensitiveDataHasher) uint64 {
	if pvh, ok := h.(protectedValueHasher); ok {
		return pvh.protectedValueGen()
	}
	return 0
}

func hashUnrecordedName(h SensitiveDataHasher, val string) string {
	if uh, ok := h.(unrecordedNameHasher); ok {
		return uh.hashNameUnrecorded(val)
	}
	return effectiveHasher(h).HashName(val)
}

func hashFailurePolicyRuleName(h SensitiveDataHasher, val string) string {
	if val == "" {
		return ""
	}
	if fr, ok := h.(failureRuleHasher); ok {
		return fr.hashFailurePolicyRuleName(val)
	}
	return strings.ReplaceAll(effectiveHasher(h).HashName(val), "-", "_")
}

// DictionaryEntries returns a deterministically sorted snapshot of all
// (anonymized, original) name mappings recorded by h (nil when recording is disabled).
func DictionaryEntries(h SensitiveDataHasher) []DictionaryEntry {
	if dp, ok := h.(dictionaryProvider); ok {
		return dp.DictionaryEntries()
	}
	return nil
}

// DictionaryNewEntriesSince returns newly recorded dictionary mappings since cursor
// (sorted within the batch) along with the updated cursor.
func DictionaryNewEntriesSince(h SensitiveDataHasher, cursor int) ([]DictionaryEntry, int) {
	if dp, ok := h.(dictionaryProvider); ok {
		return dp.DictionaryNewEntriesSince(cursor)
	}
	return nil, cursor
}

// DictionaryLen returns the number of recorded mappings in h without cloning or sorting.
func DictionaryLen(h SensitiveDataHasher) int {
	if dp, ok := h.(dictionaryProvider); ok {
		return dp.DictionaryLen()
	}
	return 0
}

// NoopHasher implements SensitiveDataHasher, FullAnonymizer, and LabelKeyHasher as a pass-through
// no-op when hashing (--hash-names / --full-anonymization) is disabled.
type NoopHasher struct{}

// NewNoopHasher returns a SensitiveDataHasher that leaves all names and label values in plain text.
func NewNoopHasher() SensitiveDataHasher {
	return NoopHasher{}
}

func (NoopHasher) IsEnabled() bool {
	return false
}

func (NoopHasher) IsFullAnonymization() bool {
	return false
}

func (NoopHasher) IsLabelAllowlistMode() bool {
	return false
}

func (NoopHasher) IsHashLabelKeys() bool {
	return false
}

func (NoopHasher) ShouldHashLabelKey(_ string) bool {
	return false
}

func (NoopHasher) HashLabelKey(key string) string {
	return key
}

func (NoopHasher) HashName(val string) string {
	return val
}

func (NoopHasher) HashPodSetName(val string) string {
	return val
}

func (NoopHasher) HashNameForKind(_, name string) string {
	return name
}

func (NoopHasher) ShouldHashLabel(_ string) bool {
	return false
}

func (NoopHasher) ShouldHashWorkloadLabel(_ string) bool {
	return false
}

// hmacSensitiveDataHasher deterministically hashes resource names and sensitive label keys/values using
// per-run HMAC-SHA256 so low-entropy values (such as short team, project, customer, or job names)
// cannot be dictionary-guessed while preserving 1-to-1 matching across all scraped objects, names,
// and label selectors within a capture session.
type hmacSensitiveDataHasher struct {
	extraExactLabels   map[string]bool
	extraLabelPatterns []string
	labelAllowlistMode bool
	hashLabelKeys      bool
	allowPlainPatterns []labelAllowlistPattern
	salt               []byte
	fullAnonymization  bool
	dict               *hashDictionary
	protected          *protectedValueSet
	macPool            *sync.Pool
	errState           *sanitizeErrorState
}

// NewSensitiveDataHasher constructs a per-run HMAC-SHA256 SensitiveDataHasher with normalized
// --extra-hash-labels exact keys and "<domain>/*" domain prefixes and a 256-bit key
// (generated from OS CSPRNG when salt is empty).
func NewSensitiveDataHasher(extraLabels []string, salt []byte) SensitiveDataHasher {
	return NewSensitiveDataHasherWithOptions(HasherOptions{
		ExtraLabels: extraLabels,
		Salt:        salt,
	})
}

// NewSensitiveDataHasherWithOptions constructs a configurable per-run HMAC-SHA256 hasher
// supporting optional --full-anonymization, allowlist label anonymization, label key hashing,
// and dictionary recording.
func NewSensitiveDataHasherWithOptions(opts HasherOptions) SensitiveDataHasher {
	var (
		exactLabels   map[string]bool
		labelPatterns []string
	)
	for _, raw := range opts.ExtraLabels {
		entry := strings.ToLower(strings.TrimSpace(raw))
		if entry == "" {
			continue
		}
		if prefix, ok := strings.CutSuffix(entry, "/*"); ok {
			if prefix != "" && !slices.Contains(labelPatterns, prefix) {
				labelPatterns = append(labelPatterns, prefix)
			}
			continue
		}
		if exactLabels == nil {
			exactLabels = make(map[string]bool)
		}
		exactLabels[entry] = true
	}
	allowlistMode := opts.LabelAllowlistMode || opts.HashLabelKeys || len(opts.AllowPlainLabels) > 0
	var allowPatterns []labelAllowlistPattern
	seenAllow := make(map[string]bool)
	for _, raw := range opts.AllowPlainLabels {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			continue
		}
		pat, err := parseLabelAllowlistPattern(trimmed)
		if err != nil {
			log.Printf("WARN ignoring invalid allow-plain-labels entry %q: %v", raw, err)
			continue
		}
		if !seenAllow[pat.raw] {
			seenAllow[pat.raw] = true
			allowPatterns = append(allowPatterns, pat)
		}
	}
	var key []byte
	if len(opts.Salt) > 0 {
		key = slices.Clone(opts.Salt)
	} else {
		key = NewRandomHashSalt()
	}
	var dict *hashDictionary
	if opts.RecordDictionary {
		dict = newHashDictionary()
	}
	var protected *protectedValueSet
	if opts.FullAnonymization {
		protected = newProtectedValueSet()
	}
	macPool := &sync.Pool{
		New: func() any {
			return hmac.New(sha256.New, key)
		},
	}
	return &hmacSensitiveDataHasher{
		extraExactLabels:   exactLabels,
		extraLabelPatterns: labelPatterns,
		labelAllowlistMode: allowlistMode,
		hashLabelKeys:      opts.HashLabelKeys,
		allowPlainPatterns: allowPatterns,
		salt:               key,
		fullAnonymization:  opts.FullAnonymization,
		dict:               dict,
		protected:          protected,
		macPool:            macPool,
		errState:           &sanitizeErrorState{},
	}
}

func (h *hmacSensitiveDataHasher) effectiveSalt() []byte {
	if h != nil && len(h.salt) > 0 {
		return h.salt
	}
	return defaultProcessSalt
}

func (h *hmacSensitiveDataHasher) hmacSum(val string) [32]byte {
	var mac hash.Hash
	if h != nil && h.macPool != nil {
		mac = h.macPool.Get().(hash.Hash)
		mac.Reset()
		defer h.macPool.Put(mac)
	} else {
		mac = hmac.New(sha256.New, h.effectiveSalt())
	}
	_, _ = io.WriteString(mac, val)
	var sum [32]byte
	mac.Sum(sum[:0])
	return sum
}

func (h *hmacSensitiveDataHasher) IsEnabled() bool {
	return true
}

func (h *hmacSensitiveDataHasher) IsFullAnonymization() bool {
	return h.fullAnonymization
}

func (h *hmacSensitiveDataHasher) IsLabelAllowlistMode() bool {
	return h.labelAllowlistMode
}

func (h *hmacSensitiveDataHasher) IsHashLabelKeys() bool {
	return h.hashLabelKeys
}

func (h *hmacSensitiveDataHasher) recordSanitizeError(err error) {
	h.errState.Record(err)
}

func (h *hmacSensitiveDataHasher) sanitizeError() error {
	return h.errState.Err()
}

func (h *hmacSensitiveDataHasher) matchesUserAllowPlainLabel(lowerKey string) bool {
	for _, pat := range h.allowPlainPatterns {
		if pat.matches(lowerKey) {
			return true
		}
	}
	return false
}

func (h *hmacSensitiveDataHasher) DictionaryEntries() []DictionaryEntry {
	return h.dict.Snapshot()
}

func (h *hmacSensitiveDataHasher) DictionaryNewEntriesSince(cursor int) ([]DictionaryEntry, int) {
	return h.dict.NewEntriesSince(cursor)
}

func (h *hmacSensitiveDataHasher) DictionaryLen() int {
	return h.dict.Len()
}

func (h *hmacSensitiveDataHasher) registerProtectedValue(kind, val string) {
	if !h.fullAnonymization {
		return
	}
	h.protected.Register(kind, val)
}

func (h *hmacSensitiveDataHasher) isProtectedValue(val string) bool {
	if !h.fullAnonymization {
		return false
	}
	return h.protected.Contains(val)
}

func (h *hmacSensitiveDataHasher) protectedValueGen() uint64 {
	if !h.fullAnonymization {
		return 0
	}
	return h.protected.Gen()
}

func (h *hmacSensitiveDataHasher) hashNameUnrecorded(val string) string {
	if val == "" {
		return ""
	}
	sum := h.hmacSum(val)
	var buf [34]byte
	buf[0] = 'h'
	buf[1] = '-'
	hex.Encode(buf[2:], sum[:16])
	return string(buf[:])
}

func (h *hmacSensitiveDataHasher) hashFailurePolicyRuleName(val string) string {
	if val == "" {
		return ""
	}
	anon := strings.ReplaceAll(h.hashNameUnrecorded(val), "-", "_")
	h.dict.Record(anon, val)
	return anon
}

// HashName returns a deterministic, Kubernetes-valid HMAC-SHA256 digest ("h-" + 32 hex chars,
// 34 chars total <= 63-char Kubernetes DNS/label limit) used consistently for both resource names
// and label values.
func (h *hmacSensitiveDataHasher) HashName(val string) string {
	if val == "" {
		return ""
	}
	anon := h.hashNameUnrecorded(val)
	h.dict.Record(anon, val)
	return anon
}

// ShouldHashLabelKey returns true when --hash-label-keys is enabled and key is neither a built-in
// required system key nor matched by --allow-plain-labels.
func (h *hmacSensitiveDataHasher) ShouldHashLabelKey(key string) bool {
	if !h.hashLabelKeys || key == "" {
		return false
	}
	lowerKey := strings.ToLower(key)
	if isBuiltInPlainKeyLower(lowerKey) {
		return false
	}
	if h.matchesUserAllowPlainLabel(lowerKey) {
		return false
	}
	return true
}

// HashLabelKey returns a deterministic, domain-separated, Kubernetes-valid HMAC-SHA256 label key
// ("k-" + 32 hex chars, 34 chars total <= 63-char Kubernetes label name limit) when key is not on
// the allowlist and --hash-label-keys is enabled, preserving exact case distinction across keys
// and recording the mapping in the deanonymization dictionary.
func (h *hmacSensitiveDataHasher) HashLabelKey(key string) string {
	if !h.ShouldHashLabelKey(key) {
		return key
	}
	sum := h.hmacSum("label-key:" + key)
	anon := "k-" + hex.EncodeToString(sum[:16])
	h.dict.Record(anon, key)
	return anon
}

func isLowerHex8(s string) bool {
	if len(s) != 8 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

// HashPodSetName returns a short, deterministic, Kubernetes DNS-valid salted digest ("r-" + 8 hex
// chars, 10 chars total) for user-chosen PodSet / ReplicatedJob / Ray worker-group names so child
// JobSet pod names (<jobset-34>-<rj-10>-<idx>-<pod>-<5char>) stay well within the 63-char DNS label
// limit. Fixed controller role names ("main", "head", "leader", "worker", "submitter", "default")
// are preserved verbatim. Kueue PodGroup 8-char hex role-hashes are exempted strictly at PodGroup
// call sites so user-chosen 8-char hex JobSet/Ray names are still hashed.
func (h *hmacSensitiveDataHasher) HashPodSetName(val string) string {
	if val == "" || fixedPodSetNames[strings.ToLower(val)] {
		return val
	}
	sum := h.hmacSum("podset:" + val)
	var buf [10]byte
	buf[0] = 'r'
	buf[1] = '-'
	hex.Encode(buf[2:], sum[:4])
	anon := string(buf[:])
	h.dict.Record(anon, val)
	return anon
}

// HashNameForKind hashes name according to kind: workloads/pods/jobs/jobsets/etc. are always
// hashed; ClusterQueues, Cohorts, LocalQueues, ResourceFlavors, Nodes, Topologies, and
// non-system Namespaces are hashed when full anonymization is enabled.
func (h *hmacSensitiveDataHasher) HashNameForKind(kind, name string) string {
	if name == "" {
		return ""
	}
	lowerKind := strings.ToLower(strings.TrimSpace(kind))
	if h.fullAnonymization {
		switch lowerKind {
		case "namespace":
			if IsPreservedSystemNamespace(name) {
				return name
			}
			return h.HashName(name)
		case "clusterqueue", "cohort", "localqueue", "resourceflavor", "node", "topology":
			return h.HashName(name)
		}
	}
	if nonHashedKinds[lowerKind] {
		return name
	}
	return h.HashName(name)
}

func (h *hmacSensitiveDataHasher) shouldHashLabelAllowlistLower(lowerKey string) bool {
	if lowerKey == "" {
		return false
	}
	// Entity-reference labels (queue-name, local-queue-name, cluster-queue-name, metadata.name)
	// are rewritten according to their entity's anonymization in sanitizeEntityRefLabelValue, while
	// non-entity protected Kueue flags stay plain.
	if protectedLabelKeys[lowerKey] || lowerKey == "kubernetes.io/metadata.name" {
		return false
	}
	// Under --full-anonymization, kubernetes.io/hostname must match the anonymized Node name.
	if lowerKey == "kubernetes.io/hostname" {
		if h.fullAnonymization {
			return true
		}
		return !h.matchesUserAllowPlainLabel(lowerKey)
	}
	// Controller-owned workload/job/podgroup name labels always mirror hashed object names.
	if controllerWorkloadNameLabelKeys[lowerKey] {
		return true
	}
	if isBuiltInPlainLabelLower(lowerKey) || h.matchesUserAllowPlainLabel(lowerKey) {
		return false
	}
	return true
}

func (h *hmacSensitiveDataHasher) shouldHashLabelLower(lowerKey string) bool {
	if lowerKey == "" {
		return false
	}
	if h.labelAllowlistMode {
		return h.shouldHashLabelAllowlistLower(lowerKey)
	}
	if h.fullAnonymization && fullAnonymizationHashedLabelKeys[lowerKey] {
		return true
	}
	if infraWorkloadLabelKeys[lowerKey] || h.extraExactLabels[lowerKey] || hashedLabelKeys[lowerKey] {
		return true
	}
	domain, name, hasSlash := strings.Cut(lowerKey, "/")
	if !hasSlash {
		return false
	}
	if hashedLabelKeys[name] {
		return true
	}
	for _, prefix := range h.extraLabelPatterns {
		if domain == prefix || strings.HasSuffix(domain, "."+prefix) {
			return true
		}
	}
	return false
}

func (h *hmacSensitiveDataHasher) ShouldHashLabel(key string) bool {
	if key == "" {
		return false
	}
	lowerKey := strings.ToLower(key)
	if protectedLabelKeys[lowerKey] {
		return false
	}
	return h.shouldHashLabelLower(lowerKey)
}

func (h *hmacSensitiveDataHasher) ShouldHashWorkloadLabel(key string) bool {
	if key == "" {
		return false
	}
	lowerKey := strings.ToLower(key)
	if protectedLabelKeys[lowerKey] {
		return false
	}
	if h.labelAllowlistMode {
		return h.shouldHashLabelAllowlistLower(lowerKey)
	}
	if labelKeysHoldingWorkloadNames[lowerKey] || workflowHashedLabelKeys[lowerKey] {
		return true
	}
	return h.shouldHashLabelLower(lowerKey)
}

func shouldKeepAnnotationLower(lower string) bool {
	if deniedAnnotationKeys[lower] {
		return false
	}
	for _, pfx := range deniedAnnotationPrefixes {
		if strings.HasPrefix(lower, pfx) {
			return false
		}
	}
	domain, name, hasSlash := strings.Cut(lower, "/")
	if !hasSlash || domain == "" || name == "" || strings.Contains(name, "/") {
		return false
	}
	return isAllowedDomain(domain)
}

// ShouldKeepAnnotation returns true iff key is a domain-prefixed annotation ("<domain>/<name>")
// whose domain is kubernetes.io, k8s.io, x-k8s.io, or kueue-optimizer.gke.io (or a subdomain thereof,
// excluding denied sub-domains such as cluster.x-k8s.io and multicluster.x-k8s.io), and key is not
// on the sensitive annotation denylist or denied prefix list.
func ShouldKeepAnnotation(key string) bool {
	return shouldKeepAnnotationLower(strings.ToLower(key))
}

func isProtectedValueMatchingDisabledKey(lowerKey string) bool {
	if protectedLabelKeys[lowerKey] ||
		annotationKeysHoldingLabelKeys[lowerKey] ||
		(isBuiltInPlainLabelLower(lowerKey) && lowerKey != KueueOptimizerDeploymentNameAnnot) {
		return true
	}
	// Exempt keys whose values are node/pod label keys (never hashed by value), hardware/region
	// metadata, controller role/index/count markers, or JobSet/LWS exclusive-topology label-key
	// annotations so value-based protected matching never corrupts them.
	switch lowerKey {
	case "kubernetes.io/arch", "kubernetes.io/os", "kubernetes.io/role",
		"beta.kubernetes.io/arch", "beta.kubernetes.io/os", "control-plane",
		"node.kubernetes.io/instance-type", "beta.kubernetes.io/instance-type",
		"topology.kubernetes.io/region", "topology.kubernetes.io/zone",
		"failure-domain.beta.kubernetes.io/region", "failure-domain.beta.kubernetes.io/zone",
		"cloud.google.com/gke-provisioning", "cloud.google.com/gke-accelerator",
		"cloud.google.com/gke-tpu-accelerator", "cloud.google.com/gke-tpu-topology",
		"cloud.google.com/machine-family", "cloud.google.com/gce-machine-type",
		"nvidia.com/gpu.product", "gpu.nvidia.com/model",
		"kueue.x-k8s.io/pod-suspending-parent", "kueue.x-k8s.io/role-hash", "kwok.x-k8s.io/node",
		"kueue.x-k8s.io/podset-slice-size", "kueue.x-k8s.io/pod-group-total-count",
		"kueue.x-k8s.io/pod-group-pod-index", "kueue.x-k8s.io/pod-index-offset",
		"kueue.x-k8s.io/max-exec-time-seconds", "kueue.x-k8s.io/priority-boost",
		KueuePodSetRequiredTopologyAnnot, KueuePodSetPreferredTopologyAnnot,
		KueuePodSetUnconstrainedTopologyAnnot, KueuePodSetSliceRequiredTopologyAnnot,
		KueuePodSetSliceConstraintsAnnot, "kueue.x-k8s.io/pod-group-pod-index-label",
		"alpha.jobset.sigs.k8s.io/exclusive-topology", "alpha.jobset.x-k8s.io/exclusive-topology",
		"leaderworkerset.sigs.k8s.io/exclusive-topology", "leaderworkerset.x-k8s.io/exclusive-topology",
		"leaderworkerset.sigs.k8s.io/subgroup-exclusive-topology", "leaderworkerset.x-k8s.io/subgroup-exclusive-topology",
		"leaderworkerset.sigs.k8s.io/role", "leaderworkerset.sigs.k8s.io/size",
		"leaderworkerset.sigs.k8s.io/replicas", "leaderworkerset.sigs.k8s.io/subgroup-size",
		"leaderworkerset.sigs.k8s.io/group-index", "leaderworkerset.sigs.k8s.io/worker-index",
		"jobset.sigs.k8s.io/job-index", "jobset.sigs.k8s.io/job-global-index",
		"jobset.sigs.k8s.io/replicatedjob-replicas", "jobset.sigs.k8s.io/group-replicas",
		"jobset.sigs.k8s.io/job-group-index", "ray.io/node-type":
		return true
	}
	return strings.HasPrefix(lowerKey, "node-role.kubernetes.io/") ||
		(strings.HasPrefix(lowerKey, "kueue-optimizer.gke.io/") && lowerKey != KueueOptimizerDeploymentNameAnnot)
}

func shouldHashKeyOrProtectedValue(hasher SensitiveDataHasher, lowerKey, val string, fullAnon bool) bool {
	if hasher.ShouldHashLabel(lowerKey) {
		return true
	}
	if isUserAllowPlainLabel(hasher, lowerKey) {
		return false
	}
	return fullAnon && !isProtectedValueMatchingDisabledKey(lowerKey) && isProtectedValue(hasher, val)
}

func sanitizeInfraKeyValue(hasher SensitiveDataHasher, lowerKey, val string, fullAnon bool) string {
	if val == "" {
		return val
	}
	if fullAnon {
		if anonVal, handled := sanitizeEntityRefLabelValue(hasher, lowerKey, val, fullAnon, false); handled {
			return anonVal
		}
	}
	if shouldHashKeyOrProtectedValue(hasher, lowerKey, val, fullAnon) {
		return hasher.HashName(val)
	}
	return val
}

func shouldHashNamespaceOrQueueLabelFunc(hasher SensitiveDataHasher) func(string) bool {
	enabled := hasher.IsEnabled()
	allowlist := isLabelAllowlistMode(hasher)
	return func(lowerKey string) bool {
		if protectedLabelKeys[lowerKey] {
			return false
		}
		if enabled && !allowlist && appHelmHashedLabelKeys[lowerKey] {
			return true
		}
		return hasher.ShouldHashLabel(lowerKey)
	}
}

func sanitizeSliceTopologyConstraintsAnnotation(raw string, hasher SensitiveDataHasher) string {
	if raw == "" || !isHashLabelKeys(hasher) {
		return raw
	}
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.UseNumber()
	var items []map[string]any
	if err := dec.Decode(&items); err != nil {
		return raw
	}
	changed := false
	for _, item := range items {
		if topo, ok := item["topology"].(string); ok && topo != "" {
			hashed := hashLabelKeyIfNeeded(hasher, topo)
			if hashed != topo {
				item["topology"] = hashed
				changed = true
			}
		}
	}
	if !changed {
		return raw
	}
	encoded, err := json.Marshal(items)
	if err != nil {
		return raw
	}
	return string(encoded)
}

// FilterAnnotations retains only allowed Kubernetes, SIG (x-k8s.io / k8s.io), and kueue-optimizer
// domain annotations (excluding sensitive keys like kubectl.kubernetes.io/last-applied-configuration),
// hashes any annotation value that holds a workload/job/pod, PodSet, or (under --full-anonymization)
// queue, ResourceFlavor CSV, or protected infrastructure/namespace name via hasher, and rewrites
// label-key-valued annotations consistently when --hash-label-keys is enabled.
func FilterAnnotations(annotations map[string]string, hasher SensitiveDataHasher) map[string]string {
	if len(annotations) == 0 {
		return nil
	}
	hasher = effectiveHasher(hasher)
	fullAnon := isFullAnonymization(hasher)
	var filtered map[string]string
	for k, v := range annotations {
		lowerKey := strings.ToLower(k)
		if !shouldKeepAnnotationLower(lowerKey) {
			continue
		}
		if annotationKeysHoldingPodSetNames[lowerKey] && v != "" {
			v = hasher.HashPodSetName(v)
		} else if annotationKeysHoldingWorkloadNames[lowerKey] && v != "" {
			v = hasher.HashName(v)
		} else if annotationKeysHoldingLabelKeys[lowerKey] && v != "" {
			v = hashLabelKeyIfNeeded(hasher, v)
		} else if lowerKey == KueuePodSetSliceConstraintsAnnot && v != "" {
			v = sanitizeSliceTopologyConstraintsAnnotation(v, hasher)
		} else if lowerKey == "kubernetes.io/hostname" && v != "" && hasher.ShouldHashLabel(lowerKey) {
			v = hasher.HashName(v)
		} else if fullAnon && v != "" {
			switch lowerKey {
			case KueueQueueLabel, "kueue.x-k8s.io/local-queue-name":
				v = hashKindName(hasher, "LocalQueue", v)
			case "kueue.x-k8s.io/cluster-queue-name":
				v = hashKindName(hasher, "ClusterQueue", v)
			case "kueue.x-k8s.io/workload-allowed-resource-flavors":
				parts := strings.Split(v, ",")
				outParts := make([]string, 0, len(parts))
				for _, part := range parts {
					f := strings.TrimSpace(part)
					if f == "" {
						continue
					}
					outParts = append(outParts, hashKindName(hasher, "ResourceFlavor", f))
				}
				v = strings.Join(outParts, ",")
			default:
				if !isProtectedValueMatchingDisabledKey(lowerKey) && isProtectedValue(hasher, v) {
					v = hasher.HashName(v)
				}
			}
		}
		if filtered == nil {
			filtered = make(map[string]string, len(annotations))
		}
		filtered[k] = v
	}
	if len(filtered) == 0 {
		return nil
	}
	return filtered
}

// FilterLabels copies labels while omitting any key present in deniedKeys (entries in deniedKeys must be lowercase).
func FilterLabels(labels map[string]string, deniedKeys []string) map[string]string {
	if len(labels) == 0 {
		return nil
	}
	deniedSet := make(map[string]bool, len(deniedKeys))
	for _, dk := range deniedKeys {
		deniedSet[dk] = true
	}
	out := make(map[string]string, len(labels))
	for k, v := range labels {
		if deniedSet[strings.ToLower(k)] {
			continue
		}
		out[k] = v
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func sanitizeEntityRefLabelValue(hasher SensitiveDataHasher, lowerKey, val string, fullAnon, matchNamespaceKeys bool) (string, bool) {
	if val == "" {
		return "", false
	}
	switch lowerKey {
	case KueueQueueLabel, "kueue.x-k8s.io/local-queue-name":
		return hashKindName(hasher, "LocalQueue", val), true
	case "kueue.x-k8s.io/cluster-queue-name":
		return hashKindName(hasher, "ClusterQueue", val), true
	case "kubernetes.io/metadata.name":
		return hashKindName(hasher, "Namespace", val), true
	case "kustomize.toolkit.fluxcd.io/namespace":
		if fullAnon {
			return hashKindName(hasher, "Namespace", val), true
		}
	case "name", "app.kubernetes.io/name":
		if fullAnon && matchNamespaceKeys {
			return hashKindName(hasher, "Namespace", val), true
		}
	}
	return "", false
}

func sanitizeSingleLabelValue(lowerKey, v string, shouldHash func(string) bool, hashPodSets, matchNamespaceKeys, fullAnon bool, hasher SensitiveDataHasher) string {
	if hasher.IsEnabled() {
		if anonVal, handled := sanitizeEntityRefLabelValue(hasher, lowerKey, v, fullAnon, matchNamespaceKeys); handled {
			return anonVal
		}
	}
	if lowerKey == "ray.io/serve" && v != "" && !strings.EqualFold(v, "true") && !strings.EqualFold(v, "false") && hasher.IsEnabled() {
		return hasher.HashName(v)
	}
	if hashPodSets && labelKeysHoldingPodSetNames[lowerKey] {
		return hasher.HashPodSetName(v)
	}
	if shouldHash(lowerKey) || (fullAnon && !isUserAllowPlainLabel(hasher, lowerKey) && !isProtectedValueMatchingDisabledKey(lowerKey) && isProtectedValue(hasher, v)) {
		return hasher.HashName(v)
	}
	return v
}

func sanitizeLabelsFunc(labels map[string]string, shouldHash func(string) bool, hashPodSets, matchNamespaceKeys bool, hasher SensitiveDataHasher) map[string]string {
	if len(labels) == 0 {
		return nil
	}
	hasher = effectiveHasher(hasher)
	fullAnon := isFullAnonymization(hasher)
	out := make(map[string]string, len(labels))
	for k, v := range labels {
		lowerKey := strings.ToLower(k)
		// Always strip cloud/cluster-identifying labels before hashing.
		if deniedNodeLabelKeys[lowerKey] {
			continue
		}
		sanitizedVal := sanitizeSingleLabelValue(lowerKey, v, shouldHash, hashPodSets, matchNamespaceKeys, fullAnon, hasher)
		outKey := hashLabelKeyIfNeeded(hasher, k)
		out[outKey] = sanitizedVal
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// SanitizeLabels strips cloud/cluster-identifying labels (deniedNodeLabelKeys) and hashes sensitive
// label values (and label keys when --hash-label-keys is enabled) and workload/job/pod/deployment-
// referencing label values via hasher.
// Under --full-anonymization, queue and namespace labels and repeated protected names are anonymized as well.
func SanitizeLabels(labels map[string]string, hasher SensitiveDataHasher) map[string]string {
	hasher = effectiveHasher(hasher)
	return sanitizeLabelsFunc(labels, hasher.ShouldHashWorkloadLabel, true, false, hasher)
}

func sanitizeLabelSelectorInPlace(sel *metav1.LabelSelector, shouldHash func(string) bool, hashPodSets, matchNamespaceKeys bool, hasher SensitiveDataHasher) {
	if sel == nil {
		return
	}
	fullAnon := isFullAnonymization(hasher)
	sel.MatchLabels = sanitizeLabelsFunc(sel.MatchLabels, shouldHash, hashPodSets, matchNamespaceKeys, hasher)
	if len(sel.MatchExpressions) > 0 {
		kept := make([]metav1.LabelSelectorRequirement, 0, len(sel.MatchExpressions))
		for i := range sel.MatchExpressions {
			expr := sel.MatchExpressions[i]
			lowerKey := strings.ToLower(expr.Key)
			if deniedNodeLabelKeys[lowerKey] {
				continue
			}
			for j, v := range expr.Values {
				expr.Values[j] = sanitizeSingleLabelValue(lowerKey, v, shouldHash, hashPodSets, matchNamespaceKeys, fullAnon, hasher)
			}
			expr.Key = hashLabelKeyIfNeeded(hasher, expr.Key)
			kept = append(kept, expr)
		}
		if len(kept) > 0 {
			sel.MatchExpressions = kept
		} else {
			sel.MatchExpressions = nil
		}
	}
}

func sanitizeLabelSelectorFunc(sel *metav1.LabelSelector, shouldHash func(string) bool, hashPodSets, matchNamespaceKeys bool, hasher SensitiveDataHasher) *metav1.LabelSelector {
	if sel == nil {
		return nil
	}
	hasher = effectiveHasher(hasher)
	cp := sel.DeepCopy()
	sanitizeLabelSelectorInPlace(cp, shouldHash, hashPodSets, matchNamespaceKeys, hasher)
	return cp
}

// SanitizeLabelSelector strips denied cloud/cluster keys and hashes MatchLabels and MatchExpressions
// values on a LabelSelector via hasher so sensitive and workload-referencing label selectors remain consistent.
func SanitizeLabelSelector(sel *metav1.LabelSelector, hasher SensitiveDataHasher) *metav1.LabelSelector {
	hasher = effectiveHasher(hasher)
	return sanitizeLabelSelectorFunc(sel, hasher.ShouldHashWorkloadLabel, true, false, hasher)
}

// SanitizeInfraLabels strips cloud/cluster-identifying labels (deniedNodeLabelKeys) and hashes
// sensitive label values (hashedLabelKeys plus --extra-hash-labels) on infrastructure objects via hasher.
func SanitizeInfraLabels(labels map[string]string, hasher SensitiveDataHasher) map[string]string {
	hasher = effectiveHasher(hasher)
	return sanitizeLabelsFunc(labels, hasher.ShouldHashLabel, false, false, hasher)
}

// SanitizeInfraLabelSelector strips denied cloud/cluster keys and hashes sensitive MatchLabels and
// MatchExpressions values on an infrastructure LabelSelector via hasher.
func SanitizeInfraLabelSelector(sel *metav1.LabelSelector, hasher SensitiveDataHasher) *metav1.LabelSelector {
	hasher = effectiveHasher(hasher)
	return sanitizeLabelSelectorFunc(sel, hasher.ShouldHashLabel, false, false, hasher)
}

// SanitizeNamespaceLabelSelector sanitizes a LabelSelector targeting Namespaces (such as
// ClusterQueue.spec.namespaceSelector or PodAffinityTerm.namespaceSelector), additionally hashing
// legacy/GitOps namespace-identifying keys (name, app.kubernetes.io/name, kustomize.toolkit.fluxcd.io/namespace)
// consistently with Namespace metadata under --full-anonymization.
func SanitizeNamespaceLabelSelector(sel *metav1.LabelSelector, hasher SensitiveDataHasher) *metav1.LabelSelector {
	hasher = effectiveHasher(hasher)
	return sanitizeLabelSelectorFunc(sel, shouldHashNamespaceOrQueueLabelFunc(hasher), false, true, hasher)
}

// SanitizeNodeLabels strips cloud/cluster-identifying node labels (deniedNodeLabelKeys) and hashes
// sensitive label values (hashedLabelKeys plus --extra-hash-labels) via hasher so Node, ResourceFlavor,
// and Pod nodeSelector stay consistent.
func SanitizeNodeLabels(labels map[string]string, hasher SensitiveDataHasher) map[string]string {
	return SanitizeInfraLabels(labels, hasher)
}

func nodeAffinityNumericOpError(hasher SensitiveDataHasher, expr corev1.NodeSelectorRequirement) error {
	if isLabelAllowlistMode(hasher) {
		return fmt.Errorf("nodeAffinity uses %s operator on non-allowlisted label key %q; add %q to --allow-plain-labels so numeric comparison values remain plain", expr.Operator, expr.Key, expr.Key)
	}
	return fmt.Errorf("nodeAffinity uses %s operator on hashed label key %q; numeric comparison values cannot be anonymized (remove %q from hashed labels or allowlist it with --allow-plain-labels)", expr.Operator, expr.Key, expr.Key)
}

func validateNodeSelectorTerm(term *corev1.NodeSelectorTerm, hasher SensitiveDataHasher) error {
	if term == nil {
		return nil
	}
	for _, expr := range term.MatchExpressions {
		lowerKey := strings.ToLower(expr.Key)
		if deniedNodeLabelKeys[lowerKey] {
			continue
		}
		if (expr.Operator == corev1.NodeSelectorOpGt || expr.Operator == corev1.NodeSelectorOpLt) && hasher.ShouldHashLabel(lowerKey) {
			return nodeAffinityNumericOpError(hasher, expr)
		}
	}
	return nil
}

// ValidateNodeAffinity checks that no nodeAffinity MatchExpression compares a non-allowlisted
// (or hashed) label key with the numeric Gt or Lt operators, because hashing integer label values
// invalidates numeric comparisons.
func ValidateNodeAffinity(aff *corev1.Affinity, hasher SensitiveDataHasher) error {
	if aff == nil || aff.NodeAffinity == nil {
		return nil
	}
	hasher = effectiveHasher(hasher)
	if req := aff.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution; req != nil {
		for i := range req.NodeSelectorTerms {
			if err := validateNodeSelectorTerm(&req.NodeSelectorTerms[i], hasher); err != nil {
				return err
			}
		}
	}
	for i := range aff.NodeAffinity.PreferredDuringSchedulingIgnoredDuringExecution {
		if err := validateNodeSelectorTerm(&aff.NodeAffinity.PreferredDuringSchedulingIgnoredDuringExecution[i].Preference, hasher); err != nil {
			return err
		}
	}
	return nil
}

func sanitizeNodeSelectorTermInPlace(term *corev1.NodeSelectorTerm, hasher SensitiveDataHasher) bool {
	if len(term.MatchExpressions) > 0 {
		fullAnon := isFullAnonymization(hasher)
		kept := term.MatchExpressions[:0]
		for _, expr := range term.MatchExpressions {
			lowerKey := strings.ToLower(expr.Key)
			if deniedNodeLabelKeys[lowerKey] {
				continue
			}
			if expr.Operator == corev1.NodeSelectorOpGt || expr.Operator == corev1.NodeSelectorOpLt {
				if hasher.ShouldHashLabel(lowerKey) {
					recordSanitizeError(hasher, nodeAffinityNumericOpError(hasher, expr))
					kept = append(kept, expr)
					continue
				}
				// Numeric Gt/Lt values must stay plain integers on allowlisted keys.
				expr.Key = hashLabelKeyIfNeeded(hasher, expr.Key)
				kept = append(kept, expr)
				continue
			}
			if len(expr.Values) > 0 {
				for i, v := range expr.Values {
					expr.Values[i] = sanitizeInfraKeyValue(hasher, lowerKey, v, fullAnon)
				}
			}
			expr.Key = hashLabelKeyIfNeeded(hasher, expr.Key)
			kept = append(kept, expr)
		}
		if len(kept) > 0 {
			term.MatchExpressions = kept
		} else {
			term.MatchExpressions = nil
		}
	}
	for i := range term.MatchFields {
		if term.MatchFields[i].Key != "metadata.name" {
			continue
		}
		for j, v := range term.MatchFields[i].Values {
			term.MatchFields[i].Values[j] = hashKindName(hasher, "Node", v)
		}
	}
	return len(term.MatchExpressions) > 0 || len(term.MatchFields) > 0
}

func sanitizePodAffinityTermInPlace(term *corev1.PodAffinityTerm, hasher SensitiveDataHasher) {
	sanitizeLabelSelectorInPlace(term.LabelSelector, hasher.ShouldHashWorkloadLabel, true, false, hasher)
	sanitizeLabelSelectorInPlace(term.NamespaceSelector, shouldHashNamespaceOrQueueLabelFunc(hasher), false, true, hasher)
	if term.TopologyKey != "" {
		term.TopologyKey = hashLabelKeyIfNeeded(hasher, term.TopologyKey)
	}
	for i, k := range term.MatchLabelKeys {
		term.MatchLabelKeys[i] = hashLabelKeyIfNeeded(hasher, k)
	}
	for i, k := range term.MismatchLabelKeys {
		term.MismatchLabelKeys[i] = hashLabelKeyIfNeeded(hasher, k)
	}
	if len(term.Namespaces) > 0 && isFullAnonymization(hasher) {
		for i, ns := range term.Namespaces {
			term.Namespaces[i] = hashKindName(hasher, "Namespace", ns)
		}
	}
}

// SanitizeAffinity sanitizes NodeAffinity, PodAffinity, and PodAntiAffinity terms consistently with
// Node, Namespace, and Pod label sanitization using a single top-level DeepCopy.
func SanitizeAffinity(aff *corev1.Affinity, hasher SensitiveDataHasher) *corev1.Affinity {
	if aff == nil {
		return nil
	}
	hasher = effectiveHasher(hasher)
	cp := aff.DeepCopy()
	if cp.NodeAffinity != nil {
		if req := cp.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution; req != nil {
			kept := req.NodeSelectorTerms[:0]
			for i := range req.NodeSelectorTerms {
				if sanitizeNodeSelectorTermInPlace(&req.NodeSelectorTerms[i], hasher) {
					kept = append(kept, req.NodeSelectorTerms[i])
				}
			}
			if len(kept) > 0 {
				req.NodeSelectorTerms = kept
			} else {
				cp.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution = nil
			}
		}
		if prefs := cp.NodeAffinity.PreferredDuringSchedulingIgnoredDuringExecution; len(prefs) > 0 {
			kept := prefs[:0]
			for i := range prefs {
				if sanitizeNodeSelectorTermInPlace(&prefs[i].Preference, hasher) {
					kept = append(kept, prefs[i])
				}
			}
			if len(kept) > 0 {
				cp.NodeAffinity.PreferredDuringSchedulingIgnoredDuringExecution = kept
			} else {
				cp.NodeAffinity.PreferredDuringSchedulingIgnoredDuringExecution = nil
			}
		}
		if cp.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution == nil &&
			len(cp.NodeAffinity.PreferredDuringSchedulingIgnoredDuringExecution) == 0 {
			cp.NodeAffinity = nil
		}
	}
	if cp.PodAffinity != nil {
		for i := range cp.PodAffinity.RequiredDuringSchedulingIgnoredDuringExecution {
			sanitizePodAffinityTermInPlace(&cp.PodAffinity.RequiredDuringSchedulingIgnoredDuringExecution[i], hasher)
		}
		for i := range cp.PodAffinity.PreferredDuringSchedulingIgnoredDuringExecution {
			sanitizePodAffinityTermInPlace(&cp.PodAffinity.PreferredDuringSchedulingIgnoredDuringExecution[i].PodAffinityTerm, hasher)
		}
	}
	if cp.PodAntiAffinity != nil {
		for i := range cp.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution {
			sanitizePodAffinityTermInPlace(&cp.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution[i], hasher)
		}
		for i := range cp.PodAntiAffinity.PreferredDuringSchedulingIgnoredDuringExecution {
			sanitizePodAffinityTermInPlace(&cp.PodAntiAffinity.PreferredDuringSchedulingIgnoredDuringExecution[i].PodAffinityTerm, hasher)
		}
	}
	if cp.NodeAffinity == nil && cp.PodAffinity == nil && cp.PodAntiAffinity == nil {
		return nil
	}
	return cp
}

// SanitizeTaints returns a copy of taints with any taint Value whose Key matches
// hasher.ShouldHashLabel hashed consistently with Node/ResourceFlavor/Pod labels and tolerations,
// and taint Keys hashed consistently when --hash-label-keys is enabled.
func SanitizeTaints(taints []corev1.Taint, hasher SensitiveDataHasher) []corev1.Taint {
	if len(taints) == 0 {
		return nil
	}
	hasher = effectiveHasher(hasher)
	fullAnon := isFullAnonymization(hasher)
	out := make([]corev1.Taint, len(taints))
	for i, t := range taints {
		if t.TimeAdded != nil {
			ta := *t.TimeAdded
			t.TimeAdded = &ta
		}
		lowerKey := strings.ToLower(t.Key)
		if t.Value != "" {
			t.Value = sanitizeInfraKeyValue(hasher, lowerKey, t.Value, fullAnon)
		}
		t.Key = hashLabelKeyIfNeeded(hasher, t.Key)
		out[i] = t
	}
	return out
}

// SanitizeTolerations returns a copy of tolerations with any toleration Value whose Key matches
// hasher.ShouldHashLabel (or a protected value under --full-anonymization) hashed consistently with
// Node/ResourceFlavor taints and labels, and non-empty toleration Keys hashed consistently when
// --hash-label-keys is enabled.
func SanitizeTolerations(tols []corev1.Toleration, hasher SensitiveDataHasher) []corev1.Toleration {
	if len(tols) == 0 {
		return nil
	}
	hasher = effectiveHasher(hasher)
	fullAnon := isFullAnonymization(hasher)
	out := make([]corev1.Toleration, len(tols))
	for i, tol := range tols {
		if tol.TolerationSeconds != nil {
			sec := *tol.TolerationSeconds
			tol.TolerationSeconds = &sec
		}
		lowerKey := strings.ToLower(tol.Key)
		if tol.Value != "" {
			tol.Value = sanitizeInfraKeyValue(hasher, lowerKey, tol.Value, fullAnon)
		}
		if tol.Key != "" {
			tol.Key = hashLabelKeyIfNeeded(hasher, tol.Key)
		}
		out[i] = tol
	}
	return out
}

// SanitizeOwnerReferences copies owner references, hashes non-infrastructure owner names via hasher,
// and clears owner UIDs when hashing is enabled so traces cannot be linked to cluster audit logs.
func SanitizeOwnerReferences(refs []metav1.OwnerReference, hasher SensitiveDataHasher) []metav1.OwnerReference {
	if len(refs) == 0 {
		return nil
	}
	hasher = effectiveHasher(hasher)
	out := make([]metav1.OwnerReference, len(refs))
	for i, r := range refs {
		out[i] = r
		out[i].Name = hasher.HashNameForKind(r.Kind, r.Name)
		if hasher.IsEnabled() {
			out[i].UID = ""
		}
	}
	return out
}

func isNonDeploymentLeakedAnnotation(lowerKey string) bool {
	return lowerKey == KueueOptimizerLongRunningPodAnnot || lowerKey == KueueOptimizerInfiniteDurationAnnot
}

func stripLongRunningAnnotation(meta *metav1.ObjectMeta) {
	if meta == nil || len(meta.Annotations) == 0 {
		return
	}
	for k := range meta.Annotations {
		if isNonDeploymentLeakedAnnotation(strings.ToLower(k)) {
			delete(meta.Annotations, k)
		}
	}
	if len(meta.Annotations) == 0 {
		meta.Annotations = nil
	}
}

func stripKueueAdmissionInjectedFields(meta *metav1.ObjectMeta, spec *corev1.PodSpec, stripLongRunning bool) {
	if meta != nil {
		if len(meta.Annotations) > 0 {
			for k := range meta.Annotations {
				lk := strings.ToLower(k)
				if kueueAdmissionInjectedTemplateKeys[lk] || (stripLongRunning && isNonDeploymentLeakedAnnotation(lk)) {
					delete(meta.Annotations, k)
				}
			}
			if len(meta.Annotations) == 0 {
				meta.Annotations = nil
			}
		}
		if len(meta.Labels) > 0 {
			for k := range meta.Labels {
				if kueueAdmissionInjectedTemplateKeys[strings.ToLower(k)] {
					delete(meta.Labels, k)
				}
			}
			if len(meta.Labels) == 0 {
				meta.Labels = nil
			}
		}
	}
	if spec != nil && len(spec.SchedulingGates) > 0 {
		kept := spec.SchedulingGates[:0]
		for _, g := range spec.SchedulingGates {
			if strings.ToLower(g.Name) == KueueTopologyGateName {
				continue
			}
			kept = append(kept, g)
		}
		if len(kept) > 0 {
			spec.SchedulingGates = kept
		} else {
			spec.SchedulingGates = nil
		}
	}
}

func stripKueueAdmissionInjectedTemplateFields(tpl *corev1.PodTemplateSpec, stripLongRunning bool) {
	if tpl == nil {
		return
	}
	stripKueueAdmissionInjectedFields(&tpl.ObjectMeta, &tpl.Spec, stripLongRunning)
}

func sanitizeTemplateObjectMeta(meta *metav1.ObjectMeta, hasher SensitiveDataHasher) {
	SanitizeWorkflowObjectMeta(meta, hasher)
}

// SanitizeWorkflowObjectMeta sanitizes top-level ObjectMeta on workflow objects.
func SanitizeWorkflowObjectMeta(meta *metav1.ObjectMeta, hasher SensitiveDataHasher) {
	hasher = effectiveHasher(hasher)
	meta.ManagedFields = nil
	meta.Finalizers = nil
	if hasher.IsEnabled() {
		meta.UID = ""
	}
	meta.Name = hasher.HashName(meta.Name)
	if meta.Namespace != "" {
		registerProtectedName(hasher, "Namespace", meta.Namespace)
		meta.Namespace = hashKindName(hasher, "Namespace", meta.Namespace)
	}
	if meta.GenerateName != "" {
		meta.GenerateName = hasher.HashName(meta.GenerateName)
	}
	meta.Annotations = FilterAnnotations(meta.Annotations, hasher)
	meta.Labels = SanitizeLabels(meta.Labels, hasher)
	meta.OwnerReferences = SanitizeOwnerReferences(meta.OwnerReferences, hasher)
}

func sanitizePodSecurityContext(sc *corev1.PodSecurityContext) {
	if sc == nil {
		return
	}
	if sc.SeccompProfile != nil && (sc.SeccompProfile.Type == corev1.SeccompProfileTypeLocalhost || sc.SeccompProfile.LocalhostProfile != nil) {
		sc.SeccompProfile = nil
	}
	if sc.AppArmorProfile != nil && (sc.AppArmorProfile.Type == corev1.AppArmorProfileTypeLocalhost || sc.AppArmorProfile.LocalhostProfile != nil) {
		sc.AppArmorProfile = nil
	}
	sc.SELinuxOptions = nil
	sc.Sysctls = nil
	sc.WindowsOptions = nil
}

func sanitizeContainerSecurityContext(sc *corev1.SecurityContext) {
	if sc == nil {
		return
	}
	if sc.SeccompProfile != nil && (sc.SeccompProfile.Type == corev1.SeccompProfileTypeLocalhost || sc.SeccompProfile.LocalhostProfile != nil) {
		sc.SeccompProfile = nil
	}
	if sc.AppArmorProfile != nil && (sc.AppArmorProfile.Type == corev1.AppArmorProfileTypeLocalhost || sc.AppArmorProfile.LocalhostProfile != nil) {
		sc.AppArmorProfile = nil
	}
	sc.SELinuxOptions = nil
	sc.WindowsOptions = nil
}

// SanitizePodSpec strips business-specific fields and hashes sensitive label selectors, tolerations, and container names in a PodSpec:
//   - Replaces container images with pauseImage and clears Command, Args, WorkingDir, Ports, TerminationMessagePath, and DRA resource claims
//   - Hashes container names (and ephemeral targetContainerName) and SchedulingGroup.PodGroupName when --hash-names is enabled
//   - Removes container probes (LivenessProbe, ReadinessProbe, StartupProbe), Lifecycle hooks, ReadinessGates, and non-Kueue SchedulingGates
//   - Clears localhost SeccompProfile/AppArmorProfile paths, SELinuxOptions, Sysctls, and WindowsOptions on Pod and container SecurityContexts
//   - Clears ServiceAccountName (and DeprecatedServiceAccount), Hostname, HostnameOverride, Subdomain, HostAliases, and DNSConfig
//   - Removes Volumes, VolumeMounts, VolumeDevices, and ResourceClaims
//   - Removes Secrets (ImagePullSecrets, secret env/volumes)
//   - Removes Environment variables (Env and EnvFrom)
//   - Sanitizes NodeSelector, Tolerations, Affinity (NodeAffinity, PodAffinity, PodAntiAffinity), and TopologySpreadConstraints
//   - Anonymizes Spec.NodeName when --full-anonymization is enabled
func SanitizePodSpec(spec *corev1.PodSpec, pauseImage string, hasher SensitiveDataHasher) {
	if spec == nil {
		return
	}
	hasher = effectiveHasher(hasher)
	if pauseImage == "" {
		pauseImage = DefaultPauseImage
	}
	spec.Volumes = nil
	spec.ResourceClaims = nil
	if spec.Resources != nil {
		spec.Resources.Claims = nil
	}
	spec.ImagePullSecrets = nil
	spec.ServiceAccountName = ""
	spec.DeprecatedServiceAccount = ""
	spec.Hostname = ""
	spec.HostnameOverride = nil
	spec.Subdomain = ""
	spec.HostAliases = nil
	spec.DNSConfig = nil
	spec.ReadinessGates = nil
	spec.EvictionResponders = nil
	if len(spec.SchedulingGates) > 0 {
		kept := make([]corev1.PodSchedulingGate, 0, len(spec.SchedulingGates))
		for _, g := range spec.SchedulingGates {
			if strings.HasPrefix(strings.ToLower(g.Name), "kueue.x-k8s.io/") {
				kept = append(kept, g)
			}
		}
		if len(kept) > 0 {
			spec.SchedulingGates = kept
		} else {
			spec.SchedulingGates = nil
		}
	}
	if spec.SchedulingGroup != nil && spec.SchedulingGroup.PodGroupName != nil && *spec.SchedulingGroup.PodGroupName != "" {
		hashed := hasher.HashName(*spec.SchedulingGroup.PodGroupName)
		spec.SchedulingGroup.PodGroupName = &hashed
	}
	sanitizePodSecurityContext(spec.SecurityContext)
	if spec.NodeName != "" {
		spec.NodeName = hashKindName(hasher, "Node", spec.NodeName)
	}
	spec.NodeSelector = SanitizeNodeLabels(spec.NodeSelector, hasher)
	spec.Tolerations = SanitizeTolerations(spec.Tolerations, hasher)
	spec.Affinity = SanitizeAffinity(spec.Affinity, hasher)
	for i := range spec.TopologySpreadConstraints {
		tsc := &spec.TopologySpreadConstraints[i]
		tsc.LabelSelector = SanitizeLabelSelector(tsc.LabelSelector, hasher)
		if tsc.TopologyKey != "" {
			tsc.TopologyKey = hashLabelKeyIfNeeded(hasher, tsc.TopologyKey)
		}
		for j, k := range tsc.MatchLabelKeys {
			tsc.MatchLabelKeys[j] = hashLabelKeyIfNeeded(hasher, k)
		}
	}

	for i := range spec.Containers {
		sanitizeContainer(&spec.Containers[i], pauseImage, hasher)
	}
	for i := range spec.InitContainers {
		sanitizeContainer(&spec.InitContainers[i], pauseImage, hasher)
	}
	for i := range spec.EphemeralContainers {
		sanitizeEphemeralContainer(&spec.EphemeralContainers[i], pauseImage, hasher)
	}
}

func sanitizeContainer(c *corev1.Container, pauseImage string, hasher SensitiveDataHasher) {
	c.Name = hasher.HashName(c.Name)
	c.Image = pauseImage
	c.Command = nil
	c.Args = nil
	c.WorkingDir = ""
	c.Ports = nil
	c.TerminationMessagePath = ""
	c.Resources.Claims = nil
	c.Env = nil
	c.EnvFrom = nil
	c.VolumeMounts = nil
	c.VolumeDevices = nil
	c.LivenessProbe = nil
	c.ReadinessProbe = nil
	c.StartupProbe = nil
	c.Lifecycle = nil
	sanitizeContainerSecurityContext(c.SecurityContext)
}

func sanitizeEphemeralContainer(c *corev1.EphemeralContainer, pauseImage string, hasher SensitiveDataHasher) {
	c.Name = hasher.HashName(c.Name)
	if c.TargetContainerName != "" {
		c.TargetContainerName = hasher.HashName(c.TargetContainerName)
	}
	c.Image = pauseImage
	c.Command = nil
	c.Args = nil
	c.WorkingDir = ""
	c.Ports = nil
	c.TerminationMessagePath = ""
	c.Resources.Claims = nil
	c.Env = nil
	c.EnvFrom = nil
	c.VolumeMounts = nil
	c.VolumeDevices = nil
	c.LivenessProbe = nil
	c.ReadinessProbe = nil
	c.StartupProbe = nil
	c.Lifecycle = nil
	sanitizeContainerSecurityContext(c.SecurityContext)
}

func sanitizePodTemplateSpec(tpl *corev1.PodTemplateSpec, pauseImage string, hasher SensitiveDataHasher, stripLongRunning bool) {
	if tpl == nil {
		return
	}
	// Strip admission-injected runtime fields BEFORE hashing metadata so discarded values
	// never pollute --dictionary-file.
	stripKueueAdmissionInjectedTemplateFields(tpl, stripLongRunning)
	sanitizeTemplateObjectMeta(&tpl.ObjectMeta, hasher)
	SanitizePodSpec(&tpl.Spec, pauseImage, hasher)
}

// SanitizePodTemplateSpec sanitizes both the template ObjectMeta and PodSpec, and strips
// Kueue admission-injected runtime fields (kueue.x-k8s.io/topology gate, workload/queue/podset
// template metadata) and non-Deployment chamber hold markers.
func SanitizePodTemplateSpec(tpl *corev1.PodTemplateSpec, pauseImage string, hasher SensitiveDataHasher) {
	sanitizePodTemplateSpec(tpl, pauseImage, hasher, true)
}

func toMapWithoutStatus(obj any) map[string]any {
	raw, err := json.Marshal(obj)
	if err != nil {
		log.Printf("WARN failed to marshal sanitized object %T: %v", obj, err)
		return nil
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		log.Printf("WARN failed to unmarshal sanitized object %T: %v", obj, err)
		return nil
	}
	delete(m, "status")
	return m
}

func extractLabelOrAnnotation(obj metav1.Object, key string) string {
	if obj == nil {
		return ""
	}
	if labels := obj.GetLabels(); labels != nil {
		if v := strings.TrimSpace(labels[key]); v != "" {
			return v
		}
	}
	if ann := obj.GetAnnotations(); ann != nil {
		if v := strings.TrimSpace(ann[key]); v != "" {
			return v
		}
	}
	return ""
}

// ExtractLocalQueueName returns the Kueue LocalQueue name from labels or annotations on obj.
func ExtractLocalQueueName(obj metav1.Object) string {
	return extractLabelOrAnnotation(obj, KueueQueueLabel)
}

// ExtractDeploymentLocalQueueName returns the Kueue LocalQueue name from a Deployment's
// metadata or its PodTemplateSpec metadata.
func ExtractDeploymentLocalQueueName(deploy *appsv1.Deployment) string {
	if deploy == nil {
		return ""
	}
	if lq := ExtractLocalQueueName(deploy); lq != "" {
		return lq
	}
	return ExtractLocalQueueName(&deploy.Spec.Template.ObjectMeta)
}

// ExtractPrebuiltWorkloadName returns kueue.x-k8s.io/prebuilt-workload-name from labels or annotations.
func ExtractPrebuiltWorkloadName(obj metav1.Object) string {
	return extractLabelOrAnnotation(obj, KueuePrebuiltWorkloadLabel)
}

// ExtractMultiKueueOrigin returns kueue.x-k8s.io/multikueue-origin from labels or annotations.
func ExtractMultiKueueOrigin(obj metav1.Object) string {
	return extractLabelOrAnnotation(obj, KueueMultiKueueOriginLabel)
}

// ExtractMultiKueueOriginUID returns kueue.x-k8s.io/multikueue-origin-uid from annotations or labels.
func ExtractMultiKueueOriginUID(obj metav1.Object) string {
	if obj == nil {
		return ""
	}
	if ann := obj.GetAnnotations(); ann != nil {
		if v := strings.TrimSpace(ann[KueueMultiKueueOriginUIDAnnotation]); v != "" {
			return v
		}
	}
	if labels := obj.GetLabels(); labels != nil {
		if v := strings.TrimSpace(labels[KueueMultiKueueOriginUIDAnnotation]); v != "" {
			return v
		}
	}
	return ""
}

// ExtractPodGroupName returns kueue.x-k8s.io/pod-group-name from annotations first (Kueue v0.18+) then labels.
func ExtractPodGroupName(obj metav1.Object) string {
	if obj == nil {
		return ""
	}
	if ann := obj.GetAnnotations(); ann != nil {
		if v := strings.TrimSpace(ann[KueuePodGroupNameLabel]); v != "" {
			return v
		}
	}
	if labels := obj.GetLabels(); labels != nil {
		if v := strings.TrimSpace(labels[KueuePodGroupNameLabel]); v != "" {
			return v
		}
	}
	return ""
}

// IsKueueManagedDeployment returns true if the Deployment (or its PodTemplateSpec)
// is marked to be scheduled with Kueue regardless of namespace.
func IsKueueManagedDeployment(deploy *appsv1.Deployment) bool {
	if deploy == nil {
		return false
	}
	if ExtractDeploymentLocalQueueName(deploy) != "" {
		return true
	}
	if (deploy.Labels != nil && deploy.Labels[KueueManagedLabel] == "true") ||
		(deploy.Spec.Template.Labels != nil && deploy.Spec.Template.Labels[KueueManagedLabel] == "true") {
		return true
	}
	return false
}

// IsKueueManagedPod returns true if the Pod is marked to be scheduled with Kueue.
func IsKueueManagedPod(pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	if ExtractLocalQueueName(pod) != "" {
		return true
	}
	if pod.Labels != nil && pod.Labels[KueueManagedLabel] == "true" {
		return true
	}
	for _, g := range pod.Spec.SchedulingGates {
		if g.Name == KueueAdmissionGateName || g.Name == KueueTopologyGateName {
			return true
		}
	}
	return false
}

func hasParentWorkflowOwner(pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	for _, ref := range pod.OwnerReferences {
		if parentWorkflowKinds[ref.Kind] {
			return true
		}
	}
	if pod.Annotations != nil && pod.Annotations[KueueSuspendedByParentAnnot] != "" {
		return true
	}
	if pod.Labels != nil {
		if pod.Labels["job-name"] != "" ||
			pod.Labels["batch.kubernetes.io/job-name"] != "" ||
			pod.Labels["jobset.sigs.k8s.io/jobset-name"] != "" ||
			pod.Labels["leaderworkerset.sigs.k8s.io/name"] != "" ||
			pod.Labels["ray.io/cluster"] != "" {
			return true
		}
	}
	return false
}

// IsStandaloneKueuePod returns true if the Pod is marked to be scheduled with Kueue
// AND does not belong to any of the higher-level workflow APIs (Job, JobSet,
// LeaderWorkerSet, Deployment, RayJob, RayCluster).
func IsStandaloneKueuePod(pod *corev1.Pod) bool {
	if !IsKueueManagedPod(pod) {
		return false
	}
	return !hasParentWorkflowOwner(pod)
}

// IsTerminalPod returns true if the Pod has reached a terminal phase (Succeeded or Failed).
func IsTerminalPod(pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	return pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed
}

// IsScheduledAndRunningPod returns true if the pod has been bound onto a node and has not
// terminated or begun deletion. Including bound PodPending pods (e.g. ContainerCreating while
// pulling images in vanilla Kubernetes) ensures t0 node occupancy and Kueue quota sync match
// kube-scheduler's actual node allocation.
func IsScheduledAndRunningPod(pod *corev1.Pod) bool {
	if pod == nil || pod.Spec.NodeName == "" {
		return false
	}
	if pod.DeletionTimestamp != nil && !pod.DeletionTimestamp.IsZero() {
		return false
	}
	if IsTerminalPod(pod) {
		return false
	}
	return pod.Status.Phase == corev1.PodRunning || pod.Status.Phase == corev1.PodPending || pod.Status.Phase == ""
}

// ExtractPodEndTime extracts the timestamp when a Pod released its node resources: the latest main
// container Terminated.FinishedAt once all main containers have terminated, falling back to the
// watch/scrape observation time when main containers have not all terminated yet. InitContainerStatuses
// (which finish at pod startup) and DeletionTimestamp (which Kubernetes sets to request time +
// terminationGracePeriodSeconds) are intentionally ignored.
func ExtractPodEndTime(pod *corev1.Pod, fallback time.Time) time.Time {
	if pod == nil || len(pod.Status.ContainerStatuses) == 0 {
		return fallback.UTC()
	}
	var latest time.Time
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.State.Terminated == nil || cs.State.Terminated.FinishedAt.IsZero() {
			return fallback.UTC()
		}
		t := cs.State.Terminated.FinishedAt.Time.UTC()
		if t.After(latest) {
			latest = t
		}
	}
	if !latest.IsZero() {
		return latest
	}
	return fallback.UTC()
}

// ComputePodResourceRequest returns the effective resource requests of the pod spec,
// computed with resource.PodRequests, the helper kube-scheduler uses. Because a sidecar
// (an init container with restartPolicy Always) keeps running once started, it adds to
// the containers and to the init containers listed after it, but not to those before it.
func ComputePodResourceRequest(pod *corev1.Pod) corev1.ResourceList {
	if pod == nil {
		return corev1.ResourceList{}
	}
	reqs := resourcehelper.PodRequests(pod, resourcehelper.PodResourcesOptions{ExcludeOverhead: true})
	if reqs == nil {
		reqs = corev1.ResourceList{}
	}

	// Add the overhead here so zero entries are skipped. reqs may hold the pod's own
	// pod-level quantities, so add to a copy rather than to them.
	for rName, qty := range pod.Spec.Overhead {
		if !qty.IsZero() {
			cur := reqs[rName].DeepCopy()
			cur.Add(qty)
			reqs[rName] = cur
		}
	}
	return reqs
}

// ExtractPodSchedulingTime extracts the timestamp when the Pod was scheduled (from the PodScheduled condition),
// falling back to Status.StartTime or CreationTimestamp if the condition is absent.
func ExtractPodSchedulingTime(pod *corev1.Pod) *metav1.Time {
	if pod == nil {
		return nil
	}
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodScheduled && cond.Status == corev1.ConditionTrue && !cond.LastTransitionTime.IsZero() {
			t := metav1.NewTime(cond.LastTransitionTime.Time.UTC())
			return &t
		}
	}
	if pod.Status.StartTime != nil && !pod.Status.StartTime.IsZero() {
		t := metav1.NewTime(pod.Status.StartTime.Time.UTC())
		return &t
	}
	if !pod.CreationTimestamp.IsZero() {
		t := metav1.NewTime(pod.CreationTimestamp.Time.UTC())
		return &t
	}
	return nil
}

// PodWorkloadLinkage holds raw (unhashed) Kueue workload and workflow owner identifiers
// resolved for a scheduled/running Pod before HMAC-SHA256 name hashing is applied.
type PodWorkloadLinkage struct {
	RawWorkloadName  string
	OwnerKind        string
	RawOwnerName     string
	PodSetName       string
	IsTAS            bool
	MultiKueueOrigin string
}

var tasPodAnnotations = [5]string{
	KueuePodSetRequiredTopologyAnnot,
	KueuePodSetPreferredTopologyAnnot,
	KueuePodSetUnconstrainedTopologyAnnot,
	KueuePodSetSliceRequiredTopologyAnnot,
	KueuePodSetSliceConstraintsAnnot,
}

// IsTASPod returns true if the Pod carries any Kueue Topology-Aware Scheduling annotation or gate.
func IsTASPod(pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	if pod.Annotations != nil {
		for _, k := range tasPodAnnotations {
			if pod.Annotations[k] != "" {
				return true
			}
		}
	}
	for _, g := range pod.Spec.SchedulingGates {
		if g.Name == KueueTopologyGateName {
			return true
		}
	}
	return false
}

// SanitizePodSetAssignments returns a deep copy of Kueue PodSetAssignments with user-chosen
// PodSet names hashed via HashPodSetName, denied cloud/cluster topology levels stripped, and
// any sensitive topology domain label values hashed via hasher so node labels, JobSet/Ray specs,
// and topology assignments stay consistent.
func SanitizePodSetAssignments(in []kueuev1beta2.PodSetAssignment, hasher SensitiveDataHasher) []kueuev1beta2.PodSetAssignment {
	return SanitizePodSetAssignmentsForPodGroup(in, false, hasher)
}

// SanitizePodSetAssignmentsForPodGroup sanitizes PodSetAssignments while preserving 8-char hex
// Kueue PodGroup role-hash PodSet names strictly when isPodGroup is true.
func SanitizePodSetAssignmentsForPodGroup(in []kueuev1beta2.PodSetAssignment, isPodGroup bool, hasher SensitiveDataHasher) []kueuev1beta2.PodSetAssignment {
	if len(in) == 0 {
		return nil
	}
	hasher = effectiveHasher(hasher)
	fullAnon := isFullAnonymization(hasher)
	out := make([]kueuev1beta2.PodSetAssignment, len(in))
	for i := range in {
		out[i] = *in[i].DeepCopy()
		rawName := string(out[i].Name)
		if !(isPodGroup && isLowerHex8(rawName)) {
			out[i].Name = kueuev1beta2.PodSetReference(hasher.HashPodSetName(rawName))
		}
		if fullAnon && len(out[i].Flavors) > 0 {
			for resName, flvName := range out[i].Flavors {
				if flvName != "" {
					out[i].Flavors[resName] = kueuev1beta2.ResourceFlavorReference(hashKindName(hasher, "ResourceFlavor", string(flvName)))
				}
			}
		}
		ta := out[i].TopologyAssignment
		if ta == nil {
			continue
		}
		// Strip any denied cloud/cluster topology levels while maintaining len(valuesPerLevel) == len(levels).
		keptIndices := make([]int, 0, len(ta.Levels))
		hasDeniedLevel := false
		for lIdx, lvl := range ta.Levels {
			if deniedNodeLabelKeys[strings.ToLower(lvl)] {
				hasDeniedLevel = true
				continue
			}
			keptIndices = append(keptIndices, lIdx)
		}
		if hasDeniedLevel {
			if len(keptIndices) == 0 {
				out[i].TopologyAssignment = nil
				continue
			}
			newLevels := make([]string, len(keptIndices))
			for ni, oi := range keptIndices {
				newLevels[ni] = ta.Levels[oi]
			}
			ta.Levels = newLevels
			for sIdx := range ta.Slices {
				sl := &ta.Slices[sIdx]
				newVals := make([]kueuev1beta2.TopologyAssignmentSliceLevelValues, 0, len(keptIndices))
				for _, oi := range keptIndices {
					if oi < len(sl.ValuesPerLevel) {
						newVals = append(newVals, sl.ValuesPerLevel[oi])
					}
				}
				sl.ValuesPerLevel = newVals
			}
		}
		for sIdx := range ta.Slices {
			sl := &ta.Slices[sIdx]
			for lIdx := range sl.ValuesPerLevel {
				if lIdx >= len(ta.Levels) {
					continue
				}
				lowerLvl := strings.ToLower(ta.Levels[lIdx])
				lv := &sl.ValuesPerLevel[lIdx]
				if lv.Universal != nil {
					if sanitized := sanitizeInfraKeyValue(hasher, lowerLvl, *lv.Universal, fullAnon); sanitized != *lv.Universal {
						lv.Universal = &sanitized
					}
				}
				if lv.Individual != nil {
					var pfx, sfx string
					if lv.Individual.Prefix != nil {
						pfx = *lv.Individual.Prefix
					}
					if lv.Individual.Suffix != nil {
						sfx = *lv.Individual.Suffix
					}
					keyMatches := hasher.ShouldHashLabel(lowerLvl)
					anyMatched := keyMatches
					if !anyMatched && fullAnon {
						for _, r := range lv.Individual.Roots {
							full := pfx + r + sfx
							if anonVal, handled := sanitizeEntityRefLabelValue(hasher, lowerLvl, full, fullAnon, false); handled && anonVal != full {
								anyMatched = true
								break
							}
							if !isUserAllowPlainLabel(hasher, lowerLvl) && !isProtectedValueMatchingDisabledKey(lowerLvl) && isProtectedValue(hasher, full) {
								anyMatched = true
								break
							}
						}
					}
					if anyMatched {
						hashedRoots := make([]string, len(lv.Individual.Roots))
						for rIdx, r := range lv.Individual.Roots {
							full := pfx + r + sfx
							if fullAnon {
								if anonVal, handled := sanitizeEntityRefLabelValue(hasher, lowerLvl, full, fullAnon, false); handled {
									hashedRoots[rIdx] = anonVal
									continue
								}
							}
							if keyMatches || isProtectedValue(hasher, full) {
								hashedRoots[rIdx] = hasher.HashName(full)
							} else {
								hashedRoots[rIdx] = full
							}
						}
						lv.Individual.Prefix = nil
						lv.Individual.Suffix = nil
						lv.Individual.Roots = hashedRoots
					}
				}
			}
		}
		for lIdx := range ta.Levels {
			ta.Levels[lIdx] = hashLabelKeyIfNeeded(hasher, ta.Levels[lIdx])
		}
	}
	return out
}

// BuildScrapedPodPayload constructs the strictly-scoped ScrapedPodPayload for infra.json.
func BuildScrapedPodPayload(pod *corev1.Pod, firstNoticeTime time.Time, deletionTime *time.Time, hasher SensitiveDataHasher) ScrapedPodPayload {
	return BuildScrapedPodPayloadWithLinkage(pod, firstNoticeTime, deletionTime, PodWorkloadLinkage{}, hasher)
}

func buildScrapedPodPayloadWithMetrics(
	pod *corev1.Pod,
	reqs corev1.ResourceList,
	schedTime *metav1.Time,
	firstNoticeTime time.Time,
	deletionTime *time.Time,
	linkage PodWorkloadLinkage,
	hasher SensitiveDataHasher,
) ScrapedPodPayload {
	if pod == nil {
		return ScrapedPodPayload{}
	}
	hasher = effectiveHasher(hasher)
	var delTime *metav1.Time
	if deletionTime != nil && !deletionTime.IsZero() {
		t := metav1.NewTime(deletionTime.UTC())
		delTime = &t
	}
	var wlName, ownerName string
	if linkage.RawWorkloadName != "" {
		wlName = hasher.HashName(linkage.RawWorkloadName)
	}
	if linkage.RawOwnerName != "" {
		ownerName = hasher.HashNameForKind(linkage.OwnerKind, linkage.RawOwnerName)
	}
	podSetName := linkage.PodSetName
	if !(linkage.OwnerKind == "PodGroup" && isLowerHex8(podSetName)) {
		podSetName = hasher.HashPodSetName(podSetName)
	}
	return ScrapedPodPayload{
		APIVersion:       "v1",
		Kind:             "Pod",
		Name:             hasher.HashName(pod.Name),
		Namespace:        hashKindName(hasher, "Namespace", pod.Namespace),
		Placement:        hashKindName(hasher, "Node", pod.Spec.NodeName),
		ResourceRequest:  reqs,
		SchedulingTime:   schedTime,
		FirstNoticeTime:  metav1.NewTime(firstNoticeTime.UTC()),
		DeletionTime:     delTime,
		WorkloadName:     wlName,
		OwnerKind:        linkage.OwnerKind,
		OwnerName:        ownerName,
		PodSetName:       podSetName,
		IsTAS:            linkage.IsTAS,
		MultiKueueOrigin: linkage.MultiKueueOrigin,
	}
}

// BuildScrapedPodPayloadWithLinkage constructs ScrapedPodPayload including optional sanitized
// Kueue Workload and top-level workflow owner linkage for t0 pod-to-quota synchronization.
func BuildScrapedPodPayloadWithLinkage(
	pod *corev1.Pod,
	firstNoticeTime time.Time,
	deletionTime *time.Time,
	linkage PodWorkloadLinkage,
	hasher SensitiveDataHasher,
) ScrapedPodPayload {
	if pod == nil {
		return ScrapedPodPayload{}
	}
	return buildScrapedPodPayloadWithMetrics(
		pod,
		ComputePodResourceRequest(pod),
		ExtractPodSchedulingTime(pod),
		firstNoticeTime,
		deletionTime,
		linkage,
		hasher,
	)
}

func sanitizeNamespaceObjectMeta(meta *metav1.ObjectMeta, hasher SensitiveDataHasher) {
	hasher = effectiveHasher(hasher)
	meta.ManagedFields = nil
	meta.Finalizers = nil
	if hasher.IsEnabled() {
		meta.UID = ""
	}
	meta.Annotations = FilterAnnotations(meta.Annotations, hasher)
	meta.Labels = sanitizeLabelsFunc(meta.Labels, shouldHashNamespaceOrQueueLabelFunc(hasher), false, true, hasher)
	meta.OwnerReferences = SanitizeOwnerReferences(meta.OwnerReferences, hasher)
}

func sanitizeQueueObjectMeta(meta *metav1.ObjectMeta, hasher SensitiveDataHasher) {
	hasher = effectiveHasher(hasher)
	meta.ManagedFields = nil
	meta.Finalizers = nil
	if hasher.IsEnabled() {
		meta.UID = ""
	}
	meta.Annotations = FilterAnnotations(meta.Annotations, hasher)
	meta.Labels = sanitizeLabelsFunc(meta.Labels, shouldHashNamespaceOrQueueLabelFunc(hasher), false, false, hasher)
	meta.OwnerReferences = SanitizeOwnerReferences(meta.OwnerReferences, hasher)
}

func sanitizeInfraObjectMeta(meta *metav1.ObjectMeta, hasher SensitiveDataHasher) {
	hasher = effectiveHasher(hasher)
	meta.ManagedFields = nil
	meta.Finalizers = nil
	if hasher.IsEnabled() {
		meta.UID = ""
	}
	meta.Annotations = FilterAnnotations(meta.Annotations, hasher)
	meta.Labels = SanitizeInfraLabels(meta.Labels, hasher)
	meta.OwnerReferences = SanitizeOwnerReferences(meta.OwnerReferences, hasher)
}

// SanitizeNode prepares a Node for infra.json, retaining only scheduling-relevant spec fields
// (taints, unschedulable) and status fields (capacity, allocatable, conditions, phase), stripping
// zero-valued nodeInfo and daemonEndpoints from status, filtering annotations, stripping
// cloud/cluster-identifying node labels, hashing sensitive/--extra-hash-labels (and under
// --full-anonymization, hostname, nodepool, and reservation) label & taint values via hasher,
// anonymizing Node names under --full-anonymization, sanitizing ownerReferences/finalizers,
// scrubbing URLs/IPs/tokens from condition messages, and redacting free-form Node condition
// messages and metadata UID when --hash-names is enabled.
type sanitizedNodeStatus struct {
	Capacity    corev1.ResourceList    `json:"capacity,omitempty"`
	Allocatable corev1.ResourceList    `json:"allocatable,omitempty"`
	Phase       corev1.NodePhase       `json:"phase,omitempty"`
	Conditions  []corev1.NodeCondition `json:"conditions,omitempty"`
}

type sanitizedNodeObject struct {
	metav1.TypeMeta `json:",inline"`
	ObjectMeta      metav1.ObjectMeta   `json:"metadata,omitempty"`
	Spec            corev1.NodeSpec     `json:"spec,omitempty"`
	Status          sanitizedNodeStatus `json:"status"`
}

func SanitizeNode(node *corev1.Node, hasher SensitiveDataHasher) map[string]any {
	if node == nil {
		return nil
	}
	hasher = effectiveHasher(hasher)
	// Shallow-copy ObjectMeta and drop ManagedFields before DeepCopy to avoid cloning
	// large ManagedFields/Status.Images/Addresses/Volumes arrays that are immediately discarded.
	metaShallow := node.ObjectMeta
	metaShallow.ManagedFields = nil
	metaCopy := metaShallow.DeepCopy()
	registerProtectedName(hasher, "Node", metaCopy.Name)
	metaCopy.Name = hashKindName(hasher, "Node", metaCopy.Name)
	sanitizeInfraObjectMeta(metaCopy, hasher)

	var conds []corev1.NodeCondition
	if len(node.Status.Conditions) > 0 {
		conds = make([]corev1.NodeCondition, len(node.Status.Conditions))
		copy(conds, node.Status.Conditions)
		for i := range conds {
			conds[i].Message = scrubConditionMessage(conds[i].Message, hasher)
		}
	}

	cp := sanitizedNodeObject{
		TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Node"},
		ObjectMeta: *metaCopy,
		Spec: corev1.NodeSpec{
			Taints:        SanitizeTaints(node.Spec.Taints, hasher),
			Unschedulable: node.Spec.Unschedulable,
		},
		Status: sanitizedNodeStatus{
			Capacity:    node.Status.Capacity,
			Allocatable: node.Status.Allocatable,
			Conditions:  conds,
			Phase:       node.Status.Phase,
		},
	}
	raw, err := json.Marshal(cp)
	if err != nil {
		log.Printf("WARN failed to marshal sanitized Node %q: %v", cp.ObjectMeta.Name, err)
		return nil
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		log.Printf("WARN failed to unmarshal sanitized Node %q: %v", cp.ObjectMeta.Name, err)
		return nil
	}
	return m
}

// SanitizeNamespace prepares a Namespace for infra.json (filtering annotations, stripping cloud labels
// and spec.finalizers, hashing sensitive/--extra-hash-labels values via hasher, anonymizing non-system
// namespace names under --full-anonymization, and omitting status).
func SanitizeNamespace(ns *corev1.Namespace, hasher SensitiveDataHasher) map[string]any {
	if ns == nil {
		return nil
	}
	hasher = effectiveHasher(hasher)
	shallow := *ns
	shallow.ManagedFields = nil
	shallow.Status = corev1.NamespaceStatus{}
	cp := shallow.DeepCopy()
	cp.TypeMeta = metav1.TypeMeta{APIVersion: "v1", Kind: "Namespace"}
	registerProtectedName(hasher, "Namespace", cp.Name)
	cp.Name = hashKindName(hasher, "Namespace", cp.Name)
	sanitizeNamespaceObjectMeta(&cp.ObjectMeta, hasher)
	cp.Spec.Finalizers = nil
	return toMapWithoutStatus(cp)
}

// SanitizeClusterQueue prepares a ClusterQueue for infra.json (filtering annotations, stripping cloud labels,
// hashing sensitive/--extra-hash-labels/app-Helm values including spec.namespaceSelector via hasher, anonymizing
// ClusterQueue/Cohort/ResourceFlavor references under --full-anonymization, and omitting status).
func SanitizeClusterQueue(cq *kueuev1beta2.ClusterQueue, hasher SensitiveDataHasher) map[string]any {
	if cq == nil {
		return nil
	}
	hasher = effectiveHasher(hasher)
	shallow := *cq
	shallow.ManagedFields = nil
	shallow.Status = kueuev1beta2.ClusterQueueStatus{}
	cp := shallow.DeepCopy()
	cp.TypeMeta = metav1.TypeMeta{APIVersion: kueuev1beta2.SchemeGroupVersion.String(), Kind: "ClusterQueue"}
	registerProtectedName(hasher, "ClusterQueue", cp.Name)
	if cp.Spec.CohortName != "" {
		registerProtectedName(hasher, "Cohort", string(cp.Spec.CohortName))
	}
	for i := range cp.Spec.ResourceGroups {
		for j := range cp.Spec.ResourceGroups[i].Flavors {
			registerProtectedName(hasher, "ResourceFlavor", string(cp.Spec.ResourceGroups[i].Flavors[j].Name))
		}
	}
	if cp.Spec.AdmissionChecksStrategy != nil {
		for i := range cp.Spec.AdmissionChecksStrategy.AdmissionChecks {
			for _, flv := range cp.Spec.AdmissionChecksStrategy.AdmissionChecks[i].OnFlavors {
				if flv != "" {
					registerProtectedName(hasher, "ResourceFlavor", string(flv))
				}
			}
		}
	}
	cp.Name = hashKindName(hasher, "ClusterQueue", cp.Name)
	sanitizeQueueObjectMeta(&cp.ObjectMeta, hasher)
	cp.Spec.NamespaceSelector = SanitizeNamespaceLabelSelector(cp.Spec.NamespaceSelector, hasher)
	if isFullAnonymization(hasher) {
		if cp.Spec.CohortName != "" {
			cp.Spec.CohortName = kueuev1beta2.CohortReference(hashKindName(hasher, "Cohort", string(cp.Spec.CohortName)))
		}
		for i := range cp.Spec.ResourceGroups {
			for j := range cp.Spec.ResourceGroups[i].Flavors {
				flvName := string(cp.Spec.ResourceGroups[i].Flavors[j].Name)
				if flvName != "" {
					cp.Spec.ResourceGroups[i].Flavors[j].Name = kueuev1beta2.ResourceFlavorReference(hashKindName(hasher, "ResourceFlavor", flvName))
				}
			}
		}
		if cp.Spec.AdmissionChecksStrategy != nil {
			for i := range cp.Spec.AdmissionChecksStrategy.AdmissionChecks {
				acRule := &cp.Spec.AdmissionChecksStrategy.AdmissionChecks[i]
				for j := range acRule.OnFlavors {
					flvName := string(acRule.OnFlavors[j])
					if flvName != "" {
						acRule.OnFlavors[j] = kueuev1beta2.ResourceFlavorReference(hashKindName(hasher, "ResourceFlavor", flvName))
					}
				}
			}
		}
	}
	return toMapWithoutStatus(cp)
}

// SanitizeCohort prepares a Cohort for infra.json (filtering annotations, stripping cloud labels,
// hashing sensitive/--extra-hash-labels/app-Helm values via hasher, anonymizing Cohort/ResourceFlavor
// names under --full-anonymization, and omitting status).
func SanitizeCohort(cohort *kueuev1beta2.Cohort, hasher SensitiveDataHasher) map[string]any {
	if cohort == nil {
		return nil
	}
	hasher = effectiveHasher(hasher)
	shallow := *cohort
	shallow.ManagedFields = nil
	shallow.Status = kueuev1beta2.CohortStatus{}
	cp := shallow.DeepCopy()
	cp.TypeMeta = metav1.TypeMeta{APIVersion: kueuev1beta2.SchemeGroupVersion.String(), Kind: "Cohort"}
	registerProtectedName(hasher, "Cohort", cp.Name)
	if cp.Spec.ParentName != "" {
		registerProtectedName(hasher, "Cohort", string(cp.Spec.ParentName))
	}
	for i := range cp.Spec.ResourceGroups {
		for j := range cp.Spec.ResourceGroups[i].Flavors {
			registerProtectedName(hasher, "ResourceFlavor", string(cp.Spec.ResourceGroups[i].Flavors[j].Name))
		}
	}
	cp.Name = hashKindName(hasher, "Cohort", cp.Name)
	sanitizeQueueObjectMeta(&cp.ObjectMeta, hasher)
	if isFullAnonymization(hasher) {
		if cp.Spec.ParentName != "" {
			cp.Spec.ParentName = kueuev1beta2.CohortReference(hashKindName(hasher, "Cohort", string(cp.Spec.ParentName)))
		}
		for i := range cp.Spec.ResourceGroups {
			for j := range cp.Spec.ResourceGroups[i].Flavors {
				flvName := string(cp.Spec.ResourceGroups[i].Flavors[j].Name)
				if flvName != "" {
					cp.Spec.ResourceGroups[i].Flavors[j].Name = kueuev1beta2.ResourceFlavorReference(hashKindName(hasher, "ResourceFlavor", flvName))
				}
			}
		}
	}
	return toMapWithoutStatus(cp)
}

// SanitizeLocalQueue prepares a LocalQueue for infra.json (filtering annotations, stripping cloud labels,
// hashing sensitive/--extra-hash-labels/app-Helm values via hasher, anonymizing LocalQueue/Namespace/ClusterQueue
// references under --full-anonymization, and omitting status).
func SanitizeLocalQueue(lq *kueuev1beta2.LocalQueue, hasher SensitiveDataHasher) map[string]any {
	if lq == nil {
		return nil
	}
	hasher = effectiveHasher(hasher)
	shallow := *lq
	shallow.ManagedFields = nil
	shallow.Status = kueuev1beta2.LocalQueueStatus{}
	cp := shallow.DeepCopy()
	cp.TypeMeta = metav1.TypeMeta{APIVersion: kueuev1beta2.SchemeGroupVersion.String(), Kind: "LocalQueue"}
	registerProtectedName(hasher, "LocalQueue", cp.Name)
	registerProtectedName(hasher, "Namespace", cp.Namespace)
	if cp.Spec.ClusterQueue != "" {
		registerProtectedName(hasher, "ClusterQueue", string(cp.Spec.ClusterQueue))
	}
	cp.Name = hashKindName(hasher, "LocalQueue", cp.Name)
	if cp.Namespace != "" {
		cp.Namespace = hashKindName(hasher, "Namespace", cp.Namespace)
	}
	sanitizeQueueObjectMeta(&cp.ObjectMeta, hasher)
	if isFullAnonymization(hasher) && cp.Spec.ClusterQueue != "" {
		cp.Spec.ClusterQueue = kueuev1beta2.ClusterQueueReference(hashKindName(hasher, "ClusterQueue", string(cp.Spec.ClusterQueue)))
	}
	return toMapWithoutStatus(cp)
}

// SanitizeResourceFlavor prepares a ResourceFlavor for infra.json (filtering annotations, stripping cloud labels,
// hashing sensitive/--extra-hash-labels values including spec.nodeLabels, spec.nodeTaints, and spec.tolerations
// via hasher, anonymizing ResourceFlavor and Topology names under --full-anonymization, and omitting status).
func SanitizeResourceFlavor(rf *kueuev1beta2.ResourceFlavor, hasher SensitiveDataHasher) map[string]any {
	if rf == nil {
		return nil
	}
	hasher = effectiveHasher(hasher)
	cp := rf.DeepCopy()
	cp.TypeMeta = metav1.TypeMeta{APIVersion: kueuev1beta2.SchemeGroupVersion.String(), Kind: "ResourceFlavor"}
	registerProtectedName(hasher, "ResourceFlavor", cp.Name)
	cp.Name = hashKindName(hasher, "ResourceFlavor", cp.Name)
	if cp.Spec.TopologyName != nil && *cp.Spec.TopologyName != "" {
		registerProtectedName(hasher, "Topology", string(*cp.Spec.TopologyName))
		hashed := kueuev1beta2.TopologyReference(hashKindName(hasher, "Topology", string(*cp.Spec.TopologyName)))
		cp.Spec.TopologyName = &hashed
	}
	sanitizeInfraObjectMeta(&cp.ObjectMeta, hasher)
	cp.Spec.NodeLabels = SanitizeNodeLabels(cp.Spec.NodeLabels, hasher)
	cp.Spec.NodeTaints = SanitizeTaints(cp.Spec.NodeTaints, hasher)
	cp.Spec.Tolerations = SanitizeTolerations(cp.Spec.Tolerations, hasher)
	return toMapWithoutStatus(cp)
}

// SanitizeTopology prepares a Topology for infra.json (filtering annotations, stripping cloud labels,
// hashing sensitive label values and Topology level nodeLabel keys when --hash-label-keys is enabled,
// anonymizing Topology names under --full-anonymization, and omitting status).
func SanitizeTopology(topo *kueuev1beta2.Topology, hasher SensitiveDataHasher) map[string]any {
	if topo == nil {
		return nil
	}
	hasher = effectiveHasher(hasher)
	shallow := *topo
	shallow.ManagedFields = nil
	cp := shallow.DeepCopy()
	cp.TypeMeta = metav1.TypeMeta{APIVersion: kueuev1beta2.SchemeGroupVersion.String(), Kind: "Topology"}
	registerProtectedName(hasher, "Topology", cp.Name)
	cp.Name = hashKindName(hasher, "Topology", cp.Name)
	sanitizeInfraObjectMeta(&cp.ObjectMeta, hasher)
	if len(cp.Spec.Levels) > 0 {
		kept := make([]kueuev1beta2.TopologyLevel, 0, len(cp.Spec.Levels))
		for _, lvl := range cp.Spec.Levels {
			if deniedNodeLabelKeys[strings.ToLower(lvl.NodeLabel)] {
				continue
			}
			lvl.NodeLabel = hashLabelKeyIfNeeded(hasher, lvl.NodeLabel)
			kept = append(kept, lvl)
		}
		cp.Spec.Levels = kept
	}
	return toMapWithoutStatus(cp)
}

// SanitizeWorkloadPriorityClass prepares a WorkloadPriorityClass for infra.json (filtering annotations,
// stripping cloud labels, hashing sensitive/--extra-hash-labels values via hasher, clearing free-form
// description, and omitting status).
func SanitizeWorkloadPriorityClass(wpc *kueuev1beta2.WorkloadPriorityClass, hasher SensitiveDataHasher) map[string]any {
	if wpc == nil {
		return nil
	}
	cp := wpc.DeepCopy()
	cp.TypeMeta = metav1.TypeMeta{APIVersion: kueuev1beta2.SchemeGroupVersion.String(), Kind: "WorkloadPriorityClass"}
	sanitizeInfraObjectMeta(&cp.ObjectMeta, hasher)
	cp.Description = ""
	return toMapWithoutStatus(cp)
}

// SanitizeAdmissionCheck prepares an AdmissionCheck for infra.json using a fail-closed allowlist for
// spec.parameters: only known Kueue scheduling parameter refs (kueue.x-k8s.io/MultiKueueConfig and
// kueue.x-k8s.io/ProvisioningRequestConfig) are preserved (with ProvisioningRequestConfig names hashed
// under --hash-names). Secret, ConfigMap, ClusterProfile, and all third-party/unknown parameter refs
// as well as .status are unconditionally stripped.
func SanitizeAdmissionCheck(ac *kueuev1beta2.AdmissionCheck, hasher SensitiveDataHasher) map[string]any {
	if ac == nil {
		return nil
	}
	hasher = effectiveHasher(hasher)
	cp := ac.DeepCopy()
	cp.TypeMeta = metav1.TypeMeta{APIVersion: kueuev1beta2.SchemeGroupVersion.String(), Kind: "AdmissionCheck"}
	sanitizeInfraObjectMeta(&cp.ObjectMeta, hasher)
	if cp.Spec.Parameters != nil {
		key := admissionCheckParamKey{
			apiGroup: strings.ToLower(strings.TrimSpace(cp.Spec.Parameters.APIGroup)),
			kind:     strings.ToLower(strings.TrimSpace(cp.Spec.Parameters.Kind)),
		}
		if !allowedAdmissionCheckParamRefs[key] {
			cp.Spec.Parameters = nil
		} else {
			paramKind := cp.Spec.Parameters.Kind
			if key.kind == "multikueueconfig" {
				paramKind = "MultiKueueConfig"
			}
			cp.Spec.Parameters.Name = hasher.HashNameForKind(paramKind, cp.Spec.Parameters.Name)
		}
	}
	cp.Status = kueuev1beta2.AdmissionCheckStatus{}
	return toMapWithoutStatus(cp)
}

// SanitizeMultiKueueConfig prepares a MultiKueueConfig for infra.json, retaining the scheduling
// cluster list (spec.clusters) and omitting status.
func SanitizeMultiKueueConfig(cfg *kueuev1beta2.MultiKueueConfig, hasher SensitiveDataHasher) map[string]any {
	if cfg == nil {
		return nil
	}
	cp := cfg.DeepCopy()
	cp.TypeMeta = metav1.TypeMeta{APIVersion: kueuev1beta2.SchemeGroupVersion.String(), Kind: "MultiKueueConfig"}
	sanitizeInfraObjectMeta(&cp.ObjectMeta, hasher)
	return toMapWithoutStatus(cp)
}

// SanitizeMultiKueueCluster prepares a MultiKueueCluster for infra.json, retaining only the
// worker cluster name and sanitized metadata while strictly removing all cluster connection and
// credential fields (spec.clusterSource.kubeConfig, clusterProfileRef, and .status).
func SanitizeMultiKueueCluster(mc *kueuev1beta2.MultiKueueCluster, hasher SensitiveDataHasher) map[string]any {
	if mc == nil {
		return nil
	}
	meta := mc.ObjectMeta.DeepCopy()
	sanitizeInfraObjectMeta(meta, hasher)
	rawMeta, err := json.Marshal(meta)
	if err != nil {
		log.Printf("WARN failed to marshal sanitized MultiKueueCluster metadata %q: %v", mc.Name, err)
		return nil
	}
	var metaMap map[string]any
	if err := json.Unmarshal(rawMeta, &metaMap); err != nil {
		log.Printf("WARN failed to unmarshal sanitized MultiKueueCluster metadata %q: %v", mc.Name, err)
		return nil
	}
	return map[string]any{
		"apiVersion": kueuev1beta2.SchemeGroupVersion.String(),
		"kind":       "MultiKueueCluster",
		"metadata":   metaMap,
	}
}

// SanitizePriorityClass prepares a Kubernetes scheduling.k8s.io/v1 PriorityClass for infra.json
// (filtering annotations, stripping cloud labels, hashing sensitive/--extra-hash-labels values via hasher,
// clearing description, and omitting status).
func SanitizePriorityClass(pc *schedulingv1.PriorityClass, hasher SensitiveDataHasher) map[string]any {
	if pc == nil {
		return nil
	}
	cp := pc.DeepCopy()
	cp.TypeMeta = metav1.TypeMeta{APIVersion: schedulingv1.SchemeGroupVersion.String(), Kind: "PriorityClass"}
	sanitizeInfraObjectMeta(&cp.ObjectMeta, hasher)
	cp.Description = ""
	return toMapWithoutStatus(cp)
}

// SanitizeRuntimeClass prepares a RuntimeClass for infra.json (filtering annotations, stripping cloud labels,
// sanitizing scheduling.nodeSelector, scheduling.tolerations, and metadata.labels via hasher, and omitting status).
func SanitizeRuntimeClass(rc *nodev1.RuntimeClass, hasher SensitiveDataHasher) map[string]any {
	if rc == nil {
		return nil
	}
	cp := rc.DeepCopy()
	cp.TypeMeta = metav1.TypeMeta{APIVersion: nodev1.SchemeGroupVersion.String(), Kind: "RuntimeClass"}
	sanitizeInfraObjectMeta(&cp.ObjectMeta, hasher)
	if cp.Scheduling != nil {
		// RuntimeClass scheduling.nodeSelector is a plain labels map (map[string]string) and does
		// not support matchExpressions, so label map sanitization via SanitizeNodeLabels is sufficient.
		cp.Scheduling.NodeSelector = SanitizeNodeLabels(cp.Scheduling.NodeSelector, hasher)
		cp.Scheduling.Tolerations = SanitizeTolerations(cp.Scheduling.Tolerations, hasher)
		if len(cp.Scheduling.NodeSelector) == 0 && len(cp.Scheduling.Tolerations) == 0 {
			cp.Scheduling = nil
		}
	}
	return toMapWithoutStatus(cp)
}

func sanitizeJobSpec(spec *batchv1.JobSpec, pauseImage string, hasher SensitiveDataHasher) {
	if spec == nil {
		return
	}
	hasher = effectiveHasher(hasher)
	spec.Selector = SanitizeLabelSelector(spec.Selector, hasher)
	if spec.Scheduling != nil {
		spec.Scheduling.ResourceClaims = nil
	}
	if spec.PodFailurePolicy != nil {
		for i := range spec.PodFailurePolicy.Rules {
			rule := &spec.PodFailurePolicy.Rules[i]
			if rule.OnExitCodes != nil && rule.OnExitCodes.ContainerName != nil && *rule.OnExitCodes.ContainerName != "" {
				hashed := hasher.HashName(*rule.OnExitCodes.ContainerName)
				rule.OnExitCodes.ContainerName = &hashed
			}
		}
	}
	SanitizePodTemplateSpec(&spec.Template, pauseImage, hasher)
}

// SanitizeJob sanitizes a batch/v1 Job for workflows.json.
func SanitizeJob(job *batchv1.Job, pauseImage string, hasher SensitiveDataHasher) map[string]any {
	if job == nil {
		return nil
	}
	hasher = effectiveHasher(hasher)
	shallow := *job
	shallow.ManagedFields = nil
	shallow.Status = batchv1.JobStatus{}
	cp := shallow.DeepCopy()
	cp.TypeMeta = metav1.TypeMeta{APIVersion: "batch/v1", Kind: "Job"}
	SanitizeWorkflowObjectMeta(&cp.ObjectMeta, hasher)
	stripLongRunningAnnotation(&cp.ObjectMeta)
	sanitizeJobSpec(&cp.Spec, pauseImage, hasher)
	return toMapWithoutStatus(cp)
}

// SanitizeJobSet sanitizes a jobset.x-k8s.io/v1alpha2 JobSet for workflows.json.
func SanitizeJobSet(js *jobsetv1alpha2.JobSet, pauseImage string, hasher SensitiveDataHasher) map[string]any {
	if js == nil {
		return nil
	}
	hasher = effectiveHasher(hasher)
	shallow := *js
	shallow.ManagedFields = nil
	shallow.Status = jobsetv1alpha2.JobSetStatus{}
	cp := shallow.DeepCopy()
	cp.TypeMeta = metav1.TypeMeta{APIVersion: jobsetv1alpha2.GroupVersion.String(), Kind: "JobSet"}
	SanitizeWorkflowObjectMeta(&cp.ObjectMeta, hasher)
	stripLongRunningAnnotation(&cp.ObjectMeta)
	cp.Spec.VolumeClaimPolicies = nil
	if cp.Spec.Network != nil {
		cp.Spec.Network.Subdomain = ""
	}
	if cp.Spec.Coordinator != nil {
		if hasher.IsEnabled() {
			// JobSet's coordinator label "<jobset>-<rj>-<j>-<p>.<jobset>" must be <= 63 bytes,
			// which a 34-char h-<32-hex> JobSet name cannot satisfy (2*34 > 63). Coordinator is
			// purely an app-networking endpoint annotation and unused by Kueue scheduling.
			cp.Spec.Coordinator = nil
		}
	}
	if cp.Spec.SuccessPolicy != nil {
		for i, name := range cp.Spec.SuccessPolicy.TargetReplicatedJobs {
			cp.Spec.SuccessPolicy.TargetReplicatedJobs[i] = hasher.HashPodSetName(name)
		}
	}
	if cp.Spec.FailurePolicy != nil {
		for i := range cp.Spec.FailurePolicy.Rules {
			rule := &cp.Spec.FailurePolicy.Rules[i]
			// Always strip failure message regex patterns (proprietary app logs, unused by pause-container replay).
			rule.OnJobFailureMessagePatterns = nil
			if hasher.IsEnabled() && rule.Name != "" {
				// JobSet FailurePolicyRule.Name requires ^[A-Za-z]([A-Za-z0-9_,:]*[A-Za-z0-9_])?$ (no hyphens).
				rule.Name = hashFailurePolicyRuleName(hasher, rule.Name)
			}
			for j, name := range rule.TargetReplicatedJobs {
				rule.TargetReplicatedJobs[j] = hasher.HashPodSetName(name)
			}
		}
	}
	if cp.Spec.Scheduling != nil {
		for i := range cp.Spec.Scheduling.ReplicatedJobs {
			rjs := &cp.Spec.Scheduling.ReplicatedJobs[i]
			for j, name := range rjs.TargetReplicatedJobs {
				rjs.TargetReplicatedJobs[j] = hasher.HashPodSetName(name)
			}
			if rjs.Job != nil {
				rjs.Job.ResourceClaims = nil
			}
		}
	}
	for i := range cp.Spec.ReplicatedJobs {
		rj := &cp.Spec.ReplicatedJobs[i]
		rj.Name = hasher.HashPodSetName(rj.Name)
		if rj.GroupName != "" {
			rj.GroupName = hasher.HashPodSetName(rj.GroupName)
		}
		for j := range rj.DependsOn {
			rj.DependsOn[j].Name = hasher.HashPodSetName(rj.DependsOn[j].Name)
		}
		sanitizeTemplateObjectMeta(&rj.Template.ObjectMeta, hasher)
		stripLongRunningAnnotation(&rj.Template.ObjectMeta)
		sanitizeJobSpec(&rj.Template.Spec, pauseImage, hasher)
	}
	cp.Status = jobsetv1alpha2.JobSetStatus{}
	return toMapWithoutStatus(cp)
}

// SanitizeLeaderWorkerSet sanitizes a leaderworkerset.x-k8s.io/v1 LeaderWorkerSet for workflows.json.
func SanitizeLeaderWorkerSet(lws *leaderworkersetv1.LeaderWorkerSet, pauseImage string, hasher SensitiveDataHasher) map[string]any {
	if lws == nil {
		return nil
	}
	hasher = effectiveHasher(hasher)
	shallow := *lws
	shallow.ManagedFields = nil
	shallow.Status = leaderworkersetv1.LeaderWorkerSetStatus{}
	cp := shallow.DeepCopy()
	cp.TypeMeta = metav1.TypeMeta{APIVersion: leaderworkersetv1.GroupVersion.String(), Kind: "LeaderWorkerSet"}
	SanitizeWorkflowObjectMeta(&cp.ObjectMeta, hasher)
	stripLongRunningAnnotation(&cp.ObjectMeta)
	cp.Spec.LeaderWorkerTemplate.VolumeClaimTemplates = nil
	if cp.Spec.Scheduling != nil && cp.Spec.Scheduling.Replica != nil {
		if cp.Spec.Scheduling.Replica.Leader != nil {
			cp.Spec.Scheduling.Replica.Leader.ResourceClaims = nil
		}
		if cp.Spec.Scheduling.Replica.Worker != nil {
			cp.Spec.Scheduling.Replica.Worker.ResourceClaims = nil
		}
	}
	if cp.Spec.LeaderWorkerTemplate.LeaderTemplate != nil {
		SanitizePodTemplateSpec(cp.Spec.LeaderWorkerTemplate.LeaderTemplate, pauseImage, hasher)
	}
	SanitizePodTemplateSpec(&cp.Spec.LeaderWorkerTemplate.WorkerTemplate, pauseImage, hasher)
	cp.Status = leaderworkersetv1.LeaderWorkerSetStatus{}
	return toMapWithoutStatus(cp)
}

// ComputePodTemplateRevisionHash returns a deterministic privacy-preserving revision digest
// ("th-<16-hex>") of a PodTemplateSpec prior to image/command/env sanitization so Deployment
// rolling upgrades remain observable in workflows.json and trigger authentic ReplicaSet rollouts
// during chamber replay without leaking container images, arguments, or environment variables.
// When any enabled SensitiveDataHasher is provided, the digest is derived through an unrecorded
// keyed hash (never falling back to unsalted SHA-256 and never polluting the dictionary).
func ComputePodTemplateRevisionHash(tpl *corev1.PodTemplateSpec, hasher SensitiveDataHasher) string {
	if tpl == nil {
		return ""
	}
	hasher = effectiveHasher(hasher)
	cp := *tpl
	cp.ObjectMeta.ManagedFields = nil
	cp.ObjectMeta.CreationTimestamp = metav1.Time{}
	rawBytes, err := json.Marshal(&cp)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(rawBytes)
	if hasher.IsEnabled() {
		hashed := hashUnrecordedName(hasher, "deployment-template:"+hex.EncodeToString(sum[:]))
		if trimmed, ok := strings.CutPrefix(hashed, "h-"); ok && len(trimmed) >= 16 {
			return "th-" + trimmed[:16]
		}
		finalSum := sha256.Sum256([]byte(hashed))
		return "th-" + hex.EncodeToString(finalSum[:8])
	}
	return "th-" + hex.EncodeToString(sum[:8])
}

// SanitizeDeployment sanitizes an apps/v1 Deployment for workflows.json while stamping
// kueue-optimizer.gke.io/template-hash on spec.template.metadata.annotations so rolling
// upgrades across image/command/env changes survive sanitization.
func SanitizeDeployment(deploy *appsv1.Deployment, pauseImage string, hasher SensitiveDataHasher) map[string]any {
	if deploy == nil {
		return nil
	}
	hasher = effectiveHasher(hasher)
	shallow := *deploy
	shallow.ManagedFields = nil
	shallow.Status = appsv1.DeploymentStatus{}
	cp := shallow.DeepCopy()
	cp.TypeMeta = metav1.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"}
	tplHash := ComputePodTemplateRevisionHash(&cp.Spec.Template, hasher)
	SanitizeWorkflowObjectMeta(&cp.ObjectMeta, hasher)
	cp.Spec.Selector = SanitizeLabelSelector(cp.Spec.Selector, hasher)
	// Preserve kueue-optimizer.gke.io/long-running-pod on Deployments while stripping admission-injected Kueue fields.
	sanitizePodTemplateSpec(&cp.Spec.Template, pauseImage, hasher, false)
	if tplHash != "" {
		if cp.Spec.Template.Annotations == nil {
			cp.Spec.Template.Annotations = make(map[string]string, 1)
		}
		cp.Spec.Template.Annotations[KueueOptimizerTemplateHashAnnot] = tplHash
	}
	cp.Status = appsv1.DeploymentStatus{}
	return toMapWithoutStatus(cp)
}

func sanitizeServiceSpec(spec *corev1.ServiceSpec, hasher SensitiveDataHasher) {
	if spec == nil {
		return
	}
	spec.Selector = SanitizeLabels(spec.Selector, hasher)
	spec.Ports = nil
	if spec.ClusterIP != corev1.ClusterIPNone {
		spec.ClusterIP = ""
	}
	if len(spec.ClusterIPs) != 1 || spec.ClusterIPs[0] != corev1.ClusterIPNone {
		spec.ClusterIPs = nil
	}
	spec.ExternalIPs = nil
	spec.LoadBalancerIP = ""
	spec.LoadBalancerSourceRanges = nil
	spec.LoadBalancerClass = nil
	spec.ExternalName = ""
	if spec.Type == corev1.ServiceTypeExternalName {
		spec.Type = corev1.ServiceTypeClusterIP
	}
}

func sanitizeRayClusterSpec(spec *rayv1.RayClusterSpec, pauseImage string, hasher SensitiveDataHasher) {
	if spec == nil {
		return
	}
	hasher = effectiveHasher(hasher)
	if pauseImage == "" {
		pauseImage = DefaultPauseImage
	}
	spec.HeadServiceAnnotations = FilterAnnotations(spec.HeadServiceAnnotations, hasher)
	if spec.AutoscalerOptions != nil {
		if spec.AutoscalerOptions.Image != nil && *spec.AutoscalerOptions.Image != "" {
			img := pauseImage
			spec.AutoscalerOptions.Image = &img
		}
		spec.AutoscalerOptions.Command = nil
		spec.AutoscalerOptions.Args = nil
		spec.AutoscalerOptions.Env = nil
		spec.AutoscalerOptions.EnvFrom = nil
		spec.AutoscalerOptions.VolumeMounts = nil
		sanitizeContainerSecurityContext(spec.AutoscalerOptions.SecurityContext)
		if spec.AutoscalerOptions.Resources != nil {
			spec.AutoscalerOptions.Resources.Claims = nil
		}
	}
	if spec.HistoryServerOptions != nil && spec.HistoryServerOptions.CollectorOptions != nil {
		co := spec.HistoryServerOptions.CollectorOptions
		if co.Image != nil && *co.Image != "" {
			img := pauseImage
			co.Image = &img
		}
		co.Env = nil
		sanitizeContainerSecurityContext(co.SecurityContext)
		if co.Resources != nil {
			co.Resources.Claims = nil
		}
	}
	spec.GcsFaultToleranceOptions = nil
	if spec.AuthOptions != nil {
		spec.AuthOptions.SecretName = nil
	}
	spec.NetworkPolicy = nil
	spec.HeadGroupSpec.RayStartParams = nil
	spec.HeadGroupSpec.Resources = nil
	spec.HeadGroupSpec.EnableIngress = nil
	spec.HeadGroupSpec.IngressOptions = nil
	spec.HeadGroupSpec.Labels = SanitizeLabels(spec.HeadGroupSpec.Labels, hasher)
	if spec.HeadGroupSpec.HeadService != nil {
		SanitizeWorkflowObjectMeta(&spec.HeadGroupSpec.HeadService.ObjectMeta, hasher)
		sanitizeServiceSpec(&spec.HeadGroupSpec.HeadService.Spec, hasher)
		spec.HeadGroupSpec.HeadService.Status = corev1.ServiceStatus{}
	}
	SanitizePodTemplateSpec(&spec.HeadGroupSpec.Template, pauseImage, hasher)
	for i := range spec.WorkerGroupSpecs {
		w := &spec.WorkerGroupSpecs[i]
		w.GroupName = hasher.HashPodSetName(w.GroupName)
		w.RayStartParams = nil
		w.Resources = nil
		w.ScaleStrategy = rayv1.ScaleStrategy{}
		w.LabelRefs = nil
		w.Labels = SanitizeLabels(w.Labels, hasher)
		SanitizePodTemplateSpec(&w.Template, pauseImage, hasher)
	}
}

// SanitizeRayJob sanitizes a ray.io/v1 RayJob for workflows.json.
func SanitizeRayJob(rj *rayv1.RayJob, pauseImage string, hasher SensitiveDataHasher) map[string]any {
	if rj == nil {
		return nil
	}
	hasher = effectiveHasher(hasher)
	shallow := *rj
	shallow.ManagedFields = nil
	shallow.Status = rayv1.RayJobStatus{}
	cp := shallow.DeepCopy()
	cp.TypeMeta = metav1.TypeMeta{APIVersion: rayv1.GroupVersion.String(), Kind: "RayJob"}
	SanitizeWorkflowObjectMeta(&cp.ObjectMeta, hasher)
	stripLongRunningAnnotation(&cp.ObjectMeta)
	cp.Spec.Entrypoint = ""
	cp.Spec.EntrypointResources = ""
	cp.Spec.RuntimeEnvYAML = ""
	cp.Spec.JobId = ""
	cp.Spec.Metadata = nil
	cp.Spec.ClusterSelector = SanitizeLabels(cp.Spec.ClusterSelector, hasher)
	if cp.Spec.SubmitterPodTemplate != nil {
		SanitizePodTemplateSpec(cp.Spec.SubmitterPodTemplate, pauseImage, hasher)
	}
	sanitizeRayClusterSpec(cp.Spec.RayClusterSpec, pauseImage, hasher)
	return toMapWithoutStatus(cp)
}

// SanitizeRayCluster sanitizes a ray.io/v1 RayCluster for workflows.json.
func SanitizeRayCluster(rc *rayv1.RayCluster, pauseImage string, hasher SensitiveDataHasher) map[string]any {
	if rc == nil {
		return nil
	}
	hasher = effectiveHasher(hasher)
	shallow := *rc
	shallow.ManagedFields = nil
	shallow.Status = rayv1.RayClusterStatus{}
	cp := shallow.DeepCopy()
	cp.TypeMeta = metav1.TypeMeta{APIVersion: rayv1.GroupVersion.String(), Kind: "RayCluster"}
	SanitizeWorkflowObjectMeta(&cp.ObjectMeta, hasher)
	stripLongRunningAnnotation(&cp.ObjectMeta)
	sanitizeRayClusterSpec(&cp.Spec, pauseImage, hasher)
	return toMapWithoutStatus(cp)
}

// SanitizeStandaloneKueuePod sanitizes a standalone Kueue-managed v1/Pod for workflows.json.
func SanitizeStandaloneKueuePod(pod *corev1.Pod, pauseImage string, hasher SensitiveDataHasher) map[string]any {
	if pod == nil {
		return nil
	}
	hasher = effectiveHasher(hasher)
	shallow := *pod
	shallow.ManagedFields = nil
	shallow.Status = corev1.PodStatus{}
	cp := shallow.DeepCopy()
	cp.TypeMeta = metav1.TypeMeta{APIVersion: "v1", Kind: "Pod"}
	// Strip admission-injected fields BEFORE hashing metadata so discarded keys never pollute the dictionary.
	stripKueueAdmissionInjectedFields(&cp.ObjectMeta, &cp.Spec, true)
	SanitizeWorkflowObjectMeta(&cp.ObjectMeta, hasher)
	SanitizePodSpec(&cp.Spec, pauseImage, hasher)
	return toMapWithoutStatus(cp)
}
