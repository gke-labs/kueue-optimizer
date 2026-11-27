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
	"log"
	"slices"
	"strings"
	"time"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	nodev1 "k8s.io/api/node/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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
	KueuePodSetGroupNameAnnot             = "kueue.x-k8s.io/podset-group-name"
	KueueJobUIDLabel                      = "kueue.x-k8s.io/job-uid"
	KueueMultiKueueControllerName         = kueuev1beta2.MultiKueueControllerName
	KueueMultiKueueOriginLabel            = kueuev1beta2.MultiKueueOriginLabel
	KueueMultiKueueOriginUIDAnnotation    = kueuev1beta2.MultiKueueOriginUIDAnnotation
	KueueMultiKueueWorkerPodLabel         = kueuev1beta2.MultiKueueWorkerWorkloadPodLabel
	KueueOptimizerTemplateHashAnnot       = "kueue-optimizer.gke.io/template-hash"
)

// nonHashedKinds lists object kinds whose names must NEVER be hashed even when --hash-names is enabled.
var nonHashedKinds = map[string]bool{
	"Namespace":             true,
	"Node":                  true,
	"ClusterQueue":          true,
	"Cohort":                true,
	"LocalQueue":            true,
	"ResourceFlavor":        true,
	"Topology":              true,
	"WorkloadPriorityClass": true,
	"PriorityClass":         true,
	"RuntimeClass":          true,
	"AdmissionCheck":        true,
	"MultiKueueConfig":      true,
	"MultiKueueCluster":     true,
}

// labelKeysHoldingWorkloadNames lists label keys (all lowercase) whose values represent
// workload/job/pod/cluster/deployment names that should be hashed when SHA-256 name replacement is enabled.
var labelKeysHoldingWorkloadNames = map[string]bool{
	"app":                                     true,
	"app.kubernetes.io/name":                  true,
	"app.kubernetes.io/instance":              true,
	"job-name":                                true,
	"batch.kubernetes.io/job-name":            true,
	"controller-uid":                          true,
	"batch.kubernetes.io/controller-uid":      true,
	"jobset.sigs.k8s.io/jobset-name":          true,
	"jobset.sigs.k8s.io/jobset-uid":           true,
	"jobset.sigs.k8s.io/job-key":              true,
	"jobset.sigs.k8s.io/coordinator":          true,
	"alpha.jobset.sigs.k8s.io/namespaced-job": true,
	"leaderworkerset.sigs.k8s.io/name":        true,
	"leaderworkerset.sigs.k8s.io/leader-name": true,
	"ray.io/cluster":                          true,
	KueuePrebuiltWorkloadLabel:                true,
	KueuePodGroupNameLabel:                    true,
	KueueJobUIDLabel:                          true,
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
	"jobset.sigs.k8s.io/jobset-name":             true,
	"jobset.sigs.k8s.io/jobset-uid":              true,
	"jobset.sigs.k8s.io/job-key":                 true,
	"jobset.sigs.k8s.io/coordinator":             true,
	"alpha.jobset.sigs.k8s.io/namespaced-job":    true,
	"leaderworkerset.sigs.k8s.io/leader-name":    true,
	"leaderworkerset.sigs.k8s.io/leader-address": true,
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
// subdomain suffix) whose annotations are retained on sanitized workflow objects.
var allowedAnnotationDomains = []string{
	"kubernetes.io",
	"k8s.io",
	"x-k8s.io",
	"kueue-optimizer.gke.io",
}

// deniedAnnotationKeys lists specific annotation keys within allowed domains that must always
// be stripped because they can embed unsanitized manifests, CLI commands, container specs,
// container names, serialized owner references, raw UIDs, raw node selectors, host security
// profiles, cloud project/volume identifiers, or internal node IPs.
var deniedAnnotationKeys = []string{
	strings.ToLower(corev1.LastAppliedConfigAnnotation), // kubectl.kubernetes.io/last-applied-configuration
	"kubectl.kubernetes.io/default-container",
	"kubectl.kubernetes.io/default-logs-container",
	"deployment.kubernetes.io/revision",
	"kubernetes.io/change-cause",
	"kubernetes.io/created-by",
	"kubernetes.io/description",
	"kubernetes.io/service-account.name",
	"kubernetes.io/service-account.uid",
	"pod.alpha.kubernetes.io/init-containers",
	"pod.beta.kubernetes.io/init-containers",
	"pod.alpha.kubernetes.io/init-container-statuses",
	"pod.beta.kubernetes.io/init-container-statuses",
	"csi.volume.kubernetes.io/nodeid",
	"alpha.kubernetes.io/provided-node-ip",
	"seccomp.security.alpha.kubernetes.io/pod",
	"kueue.x-k8s.io/multikueue-origin-uid",
	"scheduler.alpha.kubernetes.io/node-selector",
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

// deniedNodeLabelKeys lists cloud-provider and cluster-identifying Node label keys (all lowercase)
// that can leak cluster names, cloud project/subscription IDs, VM instance IDs, or node service
// accounts, while preserving scheduling, hardware, and topology labels needed by ResourceFlavor,
// Topology, and Pod nodeSelector/nodeAffinity.
var deniedNodeLabelKeys = []string{
	"cloud.google.com/gke-cluster-name",
	"cloud.google.com/gke-boot-disk",
	"cloud.google.com/project",
	"project.cloud.google.com/id",
	"iam.gke.io/node-service-account",
	"topology.gke.io/cluster",
	"alpha.eksctl.io/cluster-name",
	"alpha.eksctl.io/instance-id",
	"eks.amazonaws.com/nodegroup-image",
	"kubernetes.azure.com/cluster",
	"kubernetes.azure.com/subscription-id",
}

// hashedLabelKeys lists default organizational/identity metadata label keys (all lowercase)
// matched both unprefixed and as "<domain>/<name>" across infrastructure (Nodes, Namespaces,
// ResourceFlavors, Taints, Tolerations) and workflow objects when hashing is enabled.
// Users can extend this list via --extra-hash-labels.
var hashedLabelKeys = []string{
	"owner",
	"team",
	"customer",
	"client",
	"user",
	"username",
	"author",
	"creator",
	"maintainer",
	"contact",
	"email",
	"department",
	"org",
	"organization",
	"cost-center",
	"cost_center",
	"costcenter",
	"billing",
	"project",
	"account",
	"tenant",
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

// protectedLabelKeys lists Kueue control-plane label keys (all lowercase) whose values must never
// be hashed even if matched by user-supplied --extra-hash-labels patterns.
var protectedLabelKeys = map[string]bool{
	KueueQueueLabel:                     true,
	KueueManagedLabel:                   true,
	KueuePriorityClassLabel:             true,
	KueueMultiKueueOriginLabel:          true,
	KueueMultiKueueWorkerPodLabel:       true,
	"kueue.x-k8s.io/exclude":            true,
	"kueue.x-k8s.io/cluster-queue-name": true,
	"kueue.x-k8s.io/local-queue-name":   true,
}

func isAllowedDomain(domain string) bool {
	if domain == "" || strings.HasPrefix(domain, ".") {
		return false
	}
	for _, allowed := range allowedAnnotationDomains {
		if domain == allowed || strings.HasSuffix(domain, "."+allowed) {
			return true
		}
	}
	return false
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

// NoopHasher implements SensitiveDataHasher as a pass-through no-op when hashing (--hash-names) is disabled.
type NoopHasher struct{}

// NewNoopHasher returns a SensitiveDataHasher that leaves all names and label values in plain text.
func NewNoopHasher() SensitiveDataHasher {
	return NoopHasher{}
}

func (NoopHasher) IsEnabled() bool {
	return false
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

// hmacSensitiveDataHasher deterministically hashes resource names and sensitive label values using
// per-run HMAC-SHA256 so low-entropy values (such as short team, project, customer, or job names)
// cannot be dictionary-guessed while preserving 1-to-1 matching across all scraped objects, names,
// and label selectors within a capture session.
type hmacSensitiveDataHasher struct {
	extraExactLabels   map[string]bool
	extraLabelPatterns []string
	salt               []byte
}

// NewSensitiveDataHasher constructs a per-run HMAC-SHA256 SensitiveDataHasher with normalized
// --extra-hash-labels exact keys and "<domain>/*" domain prefixes and a 256-bit key
// (generated from OS CSPRNG when salt is empty).
func NewSensitiveDataHasher(extraLabels []string, salt []byte) SensitiveDataHasher {
	var (
		exactLabels   map[string]bool
		labelPatterns []string
	)
	for _, raw := range extraLabels {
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
	var key []byte
	if len(salt) > 0 {
		key = slices.Clone(salt)
	} else {
		key = NewRandomHashSalt()
	}
	return hmacSensitiveDataHasher{
		extraExactLabels:   exactLabels,
		extraLabelPatterns: labelPatterns,
		salt:               key,
	}
}

func (h hmacSensitiveDataHasher) effectiveSalt() []byte {
	if len(h.salt) > 0 {
		return h.salt
	}
	return defaultProcessSalt
}

func (h hmacSensitiveDataHasher) hmacSum(val string) [32]byte {
	mac := hmac.New(sha256.New, h.effectiveSalt())
	_, _ = mac.Write([]byte(val))
	var sum [32]byte
	copy(sum[:], mac.Sum(nil))
	return sum
}

func (h hmacSensitiveDataHasher) IsEnabled() bool {
	return true
}

// HashName returns a deterministic, Kubernetes-valid HMAC-SHA256 digest ("h-" + 32 hex chars,
// 34 chars total <= 63-char Kubernetes DNS/label limit) used consistently for both resource names
// and label values.
func (h hmacSensitiveDataHasher) HashName(val string) string {
	if val == "" {
		return ""
	}
	sum := h.hmacSum(val)
	return "h-" + hex.EncodeToString(sum[:16])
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
func (h hmacSensitiveDataHasher) HashPodSetName(val string) string {
	if val == "" || fixedPodSetNames[strings.ToLower(val)] {
		return val
	}
	sum := h.hmacSum("podset:" + val)
	return "r-" + hex.EncodeToString(sum[:4])
}

// HashNameForKind hashes name only if kind is a workload/pod/job/jobset/etc.
// Names of namespaces, nodes, queues, cohorts, resource flavors, topologies, workload priority classes, and runtime classes are never hashed.
func (h hmacSensitiveDataHasher) HashNameForKind(kind, name string) string {
	if name == "" || nonHashedKinds[kind] {
		return name
	}
	return h.HashName(name)
}

func (h hmacSensitiveDataHasher) shouldHashLabel(lowerKey string) bool {
	if h.extraExactLabels[lowerKey] || slices.Contains(hashedLabelKeys, lowerKey) {
		return true
	}
	domain, name, hasSlash := strings.Cut(lowerKey, "/")
	if !hasSlash {
		return false
	}
	if slices.Contains(hashedLabelKeys, name) {
		return true
	}
	for _, prefix := range h.extraLabelPatterns {
		if domain == prefix || strings.HasSuffix(domain, "."+prefix) {
			return true
		}
	}
	return false
}

func (h hmacSensitiveDataHasher) ShouldHashLabel(key string) bool {
	lowerKey := strings.ToLower(key)
	if protectedLabelKeys[lowerKey] {
		return false
	}
	return h.shouldHashLabel(lowerKey)
}

func (h hmacSensitiveDataHasher) ShouldHashWorkloadLabel(key string) bool {
	lowerKey := strings.ToLower(key)
	if protectedLabelKeys[lowerKey] {
		return false
	}
	if labelKeysHoldingWorkloadNames[lowerKey] || workflowHashedLabelKeys[lowerKey] {
		return true
	}
	return h.ShouldHashLabel(lowerKey)
}

// ShouldKeepAnnotation returns true iff key is a domain-prefixed annotation ("<domain>/<name>")
// whose domain is kubernetes.io, k8s.io, x-k8s.io, or kueue-optimizer.gke.io (or a subdomain thereof),
// and key is not on the sensitive annotation denylist or denied prefix list.
func ShouldKeepAnnotation(key string) bool {
	lower := strings.ToLower(key)
	if slices.Contains(deniedAnnotationKeys, lower) {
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

// FilterAnnotations retains only allowed Kubernetes, SIG (x-k8s.io / k8s.io), and kueue-optimizer
// domain annotations (excluding sensitive keys like kubectl.kubernetes.io/last-applied-configuration),
// and hashes any annotation value that holds a workload/job/pod or PodSet name via hasher.
func FilterAnnotations(annotations map[string]string, hasher SensitiveDataHasher) map[string]string {
	if len(annotations) == 0 {
		return nil
	}
	filtered := make(map[string]string)
	for k, v := range annotations {
		if !ShouldKeepAnnotation(k) {
			continue
		}
		lowerKey := strings.ToLower(k)
		if annotationKeysHoldingPodSetNames[lowerKey] && v != "" {
			v = hasher.HashPodSetName(v)
		} else if annotationKeysHoldingWorkloadNames[lowerKey] && v != "" {
			v = hasher.HashName(v)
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
	out := make(map[string]string, len(labels))
	for k, v := range labels {
		if slices.Contains(deniedKeys, strings.ToLower(k)) {
			continue
		}
		out[k] = v
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func sanitizeLabelsFunc(labels map[string]string, shouldHash func(string) bool, hashPodSets bool, hasher SensitiveDataHasher) map[string]string {
	if len(labels) == 0 {
		return nil
	}
	out := make(map[string]string, len(labels))
	for k, v := range labels {
		if hashPodSets && labelKeysHoldingPodSetNames[strings.ToLower(k)] {
			out[k] = hasher.HashPodSetName(v)
			continue
		}
		if shouldHash(k) {
			out[k] = hasher.HashName(v)
			continue
		}
		out[k] = v
	}
	return out
}

// SanitizeLabels hashes sensitive label values (hashedLabelKeys plus any --extra-hash-labels patterns) and
// workload/job/pod/deployment-referencing label values via hasher while keeping all label keys intact.
// Queue names (kueue.x-k8s.io/queue-name) are never hashed.
func SanitizeLabels(labels map[string]string, hasher SensitiveDataHasher) map[string]string {
	return sanitizeLabelsFunc(labels, hasher.ShouldHashWorkloadLabel, true, hasher)
}

func sanitizeLabelSelectorFunc(sel *metav1.LabelSelector, shouldHash func(string) bool, hashPodSets bool, hasher SensitiveDataHasher) *metav1.LabelSelector {
	if sel == nil {
		return nil
	}
	cp := sel.DeepCopy()
	cp.MatchLabels = sanitizeLabelsFunc(cp.MatchLabels, shouldHash, hashPodSets, hasher)
	for i := range cp.MatchExpressions {
		expr := &cp.MatchExpressions[i]
		if hashPodSets && labelKeysHoldingPodSetNames[strings.ToLower(expr.Key)] {
			for j, v := range expr.Values {
				expr.Values[j] = hasher.HashPodSetName(v)
			}
			continue
		}
		if shouldHash(expr.Key) {
			for j, v := range expr.Values {
				expr.Values[j] = hasher.HashName(v)
			}
		}
	}
	return cp
}

// SanitizeLabelSelector hashes MatchLabels and MatchExpressions values on a LabelSelector via hasher so
// sensitive and workload-referencing label selectors remain non-empty and consistent.
func SanitizeLabelSelector(sel *metav1.LabelSelector, hasher SensitiveDataHasher) *metav1.LabelSelector {
	return sanitizeLabelSelectorFunc(sel, hasher.ShouldHashWorkloadLabel, true, hasher)
}

// SanitizeInfraLabels hashes sensitive label values (hashedLabelKeys plus --extra-hash-labels) on infrastructure objects via hasher.
func SanitizeInfraLabels(labels map[string]string, hasher SensitiveDataHasher) map[string]string {
	return sanitizeLabelsFunc(labels, hasher.ShouldHashLabel, false, hasher)
}

// SanitizeInfraLabelSelector hashes sensitive MatchLabels and MatchExpressions values on an infrastructure
// LabelSelector (such as ClusterQueue.spec.namespaceSelector or PodAffinityTerm.namespaceSelector) via hasher.
func SanitizeInfraLabelSelector(sel *metav1.LabelSelector, hasher SensitiveDataHasher) *metav1.LabelSelector {
	return sanitizeLabelSelectorFunc(sel, hasher.ShouldHashLabel, false, hasher)
}

// SanitizeNodeLabels strips cloud/cluster-identifying node labels (deniedNodeLabelKeys) and hashes
// sensitive label values (hashedLabelKeys plus --extra-hash-labels) via hasher so Node, ResourceFlavor, and Pod nodeSelector stay consistent.
func SanitizeNodeLabels(labels map[string]string, hasher SensitiveDataHasher) map[string]string {
	return SanitizeInfraLabels(FilterLabels(labels, deniedNodeLabelKeys), hasher)
}

func sanitizeSlice[T any](items []T, hasher SensitiveDataHasher, sanitize func(T, SensitiveDataHasher) *T) []T {
	if len(items) == 0 {
		return nil
	}
	out := make([]T, 0, len(items))
	for _, item := range items {
		if clean := sanitize(item, hasher); clean != nil {
			out = append(out, *clean)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func sanitizeNodeSelectorTerm(term corev1.NodeSelectorTerm, hasher SensitiveDataHasher) *corev1.NodeSelectorTerm {
	out := corev1.NodeSelectorTerm{
		MatchFields: slices.Clone(term.MatchFields),
	}
	if len(term.MatchExpressions) > 0 {
		exprs := make([]corev1.NodeSelectorRequirement, 0, len(term.MatchExpressions))
		for _, expr := range term.MatchExpressions {
			lowerKey := strings.ToLower(expr.Key)
			if slices.Contains(deniedNodeLabelKeys, lowerKey) {
				continue
			}
			cleanExpr := expr
			if hasher.ShouldHashLabel(expr.Key) && len(expr.Values) > 0 {
				vals := make([]string, len(expr.Values))
				for i, v := range expr.Values {
					vals[i] = hasher.HashName(v)
				}
				cleanExpr.Values = vals
			} else if len(expr.Values) > 0 {
				cleanExpr.Values = slices.Clone(expr.Values)
			}
			exprs = append(exprs, cleanExpr)
		}
		if len(exprs) > 0 {
			out.MatchExpressions = exprs
		}
	}
	if len(out.MatchExpressions) == 0 && len(out.MatchFields) == 0 {
		return nil
	}
	return &out
}

func sanitizePreferredSchedulingTerm(pref corev1.PreferredSchedulingTerm, hasher SensitiveDataHasher) *corev1.PreferredSchedulingTerm {
	clean := sanitizeNodeSelectorTerm(pref.Preference, hasher)
	if clean == nil {
		return nil
	}
	return &corev1.PreferredSchedulingTerm{
		Weight:     pref.Weight,
		Preference: *clean,
	}
}

func sanitizePodAffinityTerm(term corev1.PodAffinityTerm, hasher SensitiveDataHasher) *corev1.PodAffinityTerm {
	out := term.DeepCopy()
	out.LabelSelector = SanitizeLabelSelector(out.LabelSelector, hasher)
	out.NamespaceSelector = SanitizeInfraLabelSelector(out.NamespaceSelector, hasher)
	return out
}

func sanitizeWeightedPodAffinityTerm(term corev1.WeightedPodAffinityTerm, hasher SensitiveDataHasher) *corev1.WeightedPodAffinityTerm {
	out := term
	out.PodAffinityTerm = *sanitizePodAffinityTerm(term.PodAffinityTerm, hasher)
	return &out
}

// SanitizeAffinity sanitizes NodeAffinity, PodAffinity, and PodAntiAffinity terms consistently with
// Node, Namespace, and Pod label sanitization.
func SanitizeAffinity(aff *corev1.Affinity, hasher SensitiveDataHasher) *corev1.Affinity {
	if aff == nil {
		return nil
	}
	cp := aff.DeepCopy()
	if cp.NodeAffinity != nil {
		if req := cp.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution; req != nil {
			req.NodeSelectorTerms = sanitizeSlice(req.NodeSelectorTerms, hasher, sanitizeNodeSelectorTerm)
			if len(req.NodeSelectorTerms) == 0 {
				cp.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution = nil
			}
		}
		cp.NodeAffinity.PreferredDuringSchedulingIgnoredDuringExecution = sanitizeSlice(
			cp.NodeAffinity.PreferredDuringSchedulingIgnoredDuringExecution, hasher, sanitizePreferredSchedulingTerm,
		)
		if cp.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution == nil &&
			len(cp.NodeAffinity.PreferredDuringSchedulingIgnoredDuringExecution) == 0 {
			cp.NodeAffinity = nil
		}
	}
	if cp.PodAffinity != nil {
		cp.PodAffinity.RequiredDuringSchedulingIgnoredDuringExecution = sanitizeSlice(
			cp.PodAffinity.RequiredDuringSchedulingIgnoredDuringExecution, hasher, sanitizePodAffinityTerm,
		)
		cp.PodAffinity.PreferredDuringSchedulingIgnoredDuringExecution = sanitizeSlice(
			cp.PodAffinity.PreferredDuringSchedulingIgnoredDuringExecution, hasher, sanitizeWeightedPodAffinityTerm,
		)
	}
	if cp.PodAntiAffinity != nil {
		cp.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution = sanitizeSlice(
			cp.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution, hasher, sanitizePodAffinityTerm,
		)
		cp.PodAntiAffinity.PreferredDuringSchedulingIgnoredDuringExecution = sanitizeSlice(
			cp.PodAntiAffinity.PreferredDuringSchedulingIgnoredDuringExecution, hasher, sanitizeWeightedPodAffinityTerm,
		)
	}
	if cp.NodeAffinity == nil && cp.PodAffinity == nil && cp.PodAntiAffinity == nil {
		return nil
	}
	return cp
}

// SanitizeTaints returns a deep copy of taints with any taint Value whose Key matches
// hasher.ShouldHashLabel hashed consistently with Node/ResourceFlavor/Pod labels and tolerations.
func SanitizeTaints(taints []corev1.Taint, hasher SensitiveDataHasher) []corev1.Taint {
	if len(taints) == 0 {
		return nil
	}
	out := make([]corev1.Taint, len(taints))
	for i, t := range taints {
		cp := *t.DeepCopy()
		if hasher.ShouldHashLabel(cp.Key) && cp.Value != "" {
			cp.Value = hasher.HashName(cp.Value)
		}
		out[i] = cp
	}
	return out
}

// SanitizeTolerations returns a deep copy of tolerations with any toleration Value whose Key matches
// hasher.ShouldHashLabel hashed consistently with Node/ResourceFlavor taints and labels.
func SanitizeTolerations(tols []corev1.Toleration, hasher SensitiveDataHasher) []corev1.Toleration {
	if len(tols) == 0 {
		return nil
	}
	out := make([]corev1.Toleration, len(tols))
	for i, tol := range tols {
		cp := *tol.DeepCopy()
		if hasher.ShouldHashLabel(cp.Key) && cp.Value != "" {
			cp.Value = hasher.HashName(cp.Value)
		}
		out[i] = cp
	}
	return out
}

// SanitizeOwnerReferences copies owner references, hashes non-infrastructure owner names via hasher,
// and clears owner UIDs when hashing is enabled so traces cannot be linked to cluster audit logs.
func SanitizeOwnerReferences(refs []metav1.OwnerReference, hasher SensitiveDataHasher) []metav1.OwnerReference {
	if len(refs) == 0 {
		return nil
	}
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

func sanitizeTemplateObjectMeta(meta *metav1.ObjectMeta, hasher SensitiveDataHasher) {
	meta.ManagedFields = nil
	meta.Finalizers = nil
	if hasher.IsEnabled() {
		meta.UID = ""
	}
	if meta.Name != "" {
		meta.Name = hasher.HashName(meta.Name)
	}
	if meta.GenerateName != "" {
		meta.GenerateName = hasher.HashName(meta.GenerateName)
	}
	meta.Annotations = FilterAnnotations(meta.Annotations, hasher)
	meta.Labels = SanitizeLabels(meta.Labels, hasher)
	meta.OwnerReferences = SanitizeOwnerReferences(meta.OwnerReferences, hasher)
}

// SanitizeWorkflowObjectMeta sanitizes top-level ObjectMeta on workflow objects.
func SanitizeWorkflowObjectMeta(meta *metav1.ObjectMeta, hasher SensitiveDataHasher) {
	meta.ManagedFields = nil
	meta.Finalizers = nil
	if hasher.IsEnabled() {
		meta.UID = ""
	}
	meta.Name = hasher.HashName(meta.Name)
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
func SanitizePodSpec(spec *corev1.PodSpec, pauseImage string, hasher SensitiveDataHasher) {
	if spec == nil {
		return
	}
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
	spec.NodeSelector = SanitizeNodeLabels(spec.NodeSelector, hasher)
	spec.Tolerations = SanitizeTolerations(spec.Tolerations, hasher)
	spec.Affinity = SanitizeAffinity(spec.Affinity, hasher)
	for i := range spec.TopologySpreadConstraints {
		tsc := &spec.TopologySpreadConstraints[i]
		tsc.LabelSelector = SanitizeLabelSelector(tsc.LabelSelector, hasher)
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

// SanitizePodTemplateSpec sanitizes both the template ObjectMeta and PodSpec.
func SanitizePodTemplateSpec(tpl *corev1.PodTemplateSpec, pauseImage string, hasher SensitiveDataHasher) {
	if tpl == nil {
		return
	}
	sanitizeTemplateObjectMeta(&tpl.ObjectMeta, hasher)
	SanitizePodSpec(&tpl.Spec, pauseImage, hasher)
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

// ExtractLocalQueueName returns the Kueue LocalQueue name from labels or annotations on obj.
func ExtractLocalQueueName(obj metav1.Object) string {
	if obj == nil {
		return ""
	}
	if labels := obj.GetLabels(); labels != nil {
		if q := labels[KueueQueueLabel]; q != "" {
			return q
		}
	}
	if ann := obj.GetAnnotations(); ann != nil {
		if q := ann[KueueQueueLabel]; q != "" {
			return q
		}
	}
	return ""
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

// IsStandaloneKueuePod returns true if the Pod is marked to be scheduled with Kueue
// AND does not belong to any of the higher-level workflow APIs (Job, JobSet,
// LeaderWorkerSet, Deployment, RayJob, RayCluster).
func IsStandaloneKueuePod(pod *corev1.Pod) bool {
	if !IsKueueManagedPod(pod) {
		return false
	}
	for _, ref := range pod.OwnerReferences {
		if parentWorkflowKinds[ref.Kind] {
			return false
		}
	}
	if pod.Annotations != nil && pod.Annotations[KueueSuspendedByParentAnnot] != "" {
		return false
	}
	if pod.Labels != nil {
		if pod.Labels["job-name"] != "" ||
			pod.Labels["batch.kubernetes.io/job-name"] != "" ||
			pod.Labels["jobset.sigs.k8s.io/jobset-name"] != "" ||
			pod.Labels["leaderworkerset.sigs.k8s.io/name"] != "" ||
			pod.Labels["ray.io/cluster"] != "" {
			return false
		}
	}
	return true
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

	// Add the overhead here so zero entries are skipped. reqs may hold the pod's own
	// pod-level quantities, so add to a copy rather than to them.
	for rName, qty := range pod.Spec.Overhead {
		if !qty.IsZero() {
			cur := reqs[rName].DeepCopy()
			cur.Add(qty)
			reqs[rName] = cur
		}
	}

	// Normalize quantities to clean canonical string representations.
	normalized := make(corev1.ResourceList, len(reqs))
	for rName, qty := range reqs {
		normalized[rName] = resource.MustParse(qty.String())
	}
	return normalized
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
	ClusterName      string
	RawWorkloadName  string
	OwnerKind        string
	RawOwnerName     string
	PodSetName       string
	IsTAS            bool
	MultiKueueOrigin string
}

// IsTASPod returns true if the Pod carries any Kueue Topology-Aware Scheduling annotation or gate.
func IsTASPod(pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	if pod.Annotations != nil {
		for _, k := range []string{
			KueuePodSetRequiredTopologyAnnot,
			KueuePodSetPreferredTopologyAnnot,
			KueuePodSetUnconstrainedTopologyAnnot,
			KueuePodSetSliceRequiredTopologyAnnot,
			KueuePodSetSliceConstraintsAnnot,
		} {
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
// PodSet names hashed via HashPodSetName and any sensitive topology domain label values hashed
// via hasher so node labels, JobSet/Ray specs, and topology assignments stay consistent.
func SanitizePodSetAssignments(in []kueuev1beta2.PodSetAssignment, hasher SensitiveDataHasher) []kueuev1beta2.PodSetAssignment {
	return SanitizePodSetAssignmentsForPodGroup(in, false, hasher)
}

// SanitizePodSetAssignmentsForPodGroup sanitizes PodSetAssignments while preserving 8-char hex
// Kueue PodGroup role-hash PodSet names strictly when isPodGroup is true.
func SanitizePodSetAssignmentsForPodGroup(in []kueuev1beta2.PodSetAssignment, isPodGroup bool, hasher SensitiveDataHasher) []kueuev1beta2.PodSetAssignment {
	if len(in) == 0 {
		return nil
	}
	out := make([]kueuev1beta2.PodSetAssignment, len(in))
	for i := range in {
		out[i] = *in[i].DeepCopy()
		rawName := string(out[i].Name)
		if !(isPodGroup && isLowerHex8(rawName)) {
			out[i].Name = kueuev1beta2.PodSetReference(hasher.HashPodSetName(rawName))
		}
		ta := out[i].TopologyAssignment
		if ta == nil {
			continue
		}
		for sIdx := range ta.Slices {
			sl := &ta.Slices[sIdx]
			for lIdx := range sl.ValuesPerLevel {
				if lIdx >= len(ta.Levels) || !hasher.ShouldHashLabel(ta.Levels[lIdx]) {
					continue
				}
				lv := &sl.ValuesPerLevel[lIdx]
				if lv.Universal != nil {
					hashed := hasher.HashName(*lv.Universal)
					lv.Universal = &hashed
				}
				if lv.Individual != nil {
					var pfx, sfx string
					if lv.Individual.Prefix != nil {
						pfx = *lv.Individual.Prefix
					}
					if lv.Individual.Suffix != nil {
						sfx = *lv.Individual.Suffix
					}
					hashedRoots := make([]string, len(lv.Individual.Roots))
					for rIdx, r := range lv.Individual.Roots {
						hashedRoots[rIdx] = hasher.HashName(pfx + r + sfx)
					}
					lv.Individual.Prefix = nil
					lv.Individual.Suffix = nil
					lv.Individual.Roots = hashedRoots
				}
			}
		}
	}
	return out
}

// BuildScrapedPodPayload constructs the strictly-scoped ScrapedPodPayload for infra.json.
func BuildScrapedPodPayload(pod *corev1.Pod, firstNoticeTime time.Time, deletionTime *time.Time, hasher SensitiveDataHasher) ScrapedPodPayload {
	return BuildScrapedPodPayloadWithLinkage(pod, firstNoticeTime, deletionTime, PodWorkloadLinkage{}, hasher)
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
		ClusterName:      linkage.ClusterName,
		Name:             hasher.HashName(pod.Name),
		Namespace:        pod.Namespace,
		Placement:        pod.Spec.NodeName,
		ResourceRequest:  ComputePodResourceRequest(pod),
		SchedulingTime:   ExtractPodSchedulingTime(pod),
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

func sanitizeInfraObjectMeta(meta *metav1.ObjectMeta, hasher SensitiveDataHasher) {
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
// cloud/cluster-identifying node labels, hashing sensitive/--extra-hash-labels label & taint values
// via hasher, sanitizing ownerReferences/finalizers, and redacting free-form Node condition messages
// and metadata UID when --hash-names is enabled.
func SanitizeNode(node *corev1.Node, hasher SensitiveDataHasher) map[string]any {
	if node == nil {
		return nil
	}
	cp := node.DeepCopy()
	cp.TypeMeta = metav1.TypeMeta{APIVersion: "v1", Kind: "Node"}
	cp.ManagedFields = nil
	cp.Finalizers = nil
	if hasher.IsEnabled() {
		cp.UID = ""
	}
	cp.Annotations = FilterAnnotations(cp.Annotations, hasher)
	cp.Labels = SanitizeNodeLabels(cp.Labels, hasher)
	cp.OwnerReferences = SanitizeOwnerReferences(cp.OwnerReferences, hasher)
	cp.Spec = corev1.NodeSpec{
		Taints:        SanitizeTaints(cp.Spec.Taints, hasher),
		Unschedulable: cp.Spec.Unschedulable,
	}
	conds := cp.Status.Conditions
	if hasher.IsEnabled() && len(conds) > 0 {
		for i := range conds {
			conds[i].Message = ""
		}
	}
	cp.Status = corev1.NodeStatus{
		Capacity:    cp.Status.Capacity,
		Allocatable: cp.Status.Allocatable,
		Conditions:  conds,
		Phase:       cp.Status.Phase,
	}
	raw, err := json.Marshal(cp)
	if err != nil {
		log.Printf("WARN failed to marshal sanitized Node %q: %v", cp.Name, err)
		return nil
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		log.Printf("WARN failed to unmarshal sanitized Node %q: %v", cp.Name, err)
		return nil
	}
	if status, ok := m["status"].(map[string]any); ok {
		delete(status, "nodeInfo")
		delete(status, "daemonEndpoints")
	}
	return m
}

// SanitizeNamespace prepares a Namespace for infra.json (filtering annotations, hashing sensitive/--extra-hash-labels values via hasher, and omitting status).
func SanitizeNamespace(ns *corev1.Namespace, hasher SensitiveDataHasher) map[string]any {
	if ns == nil {
		return nil
	}
	cp := ns.DeepCopy()
	cp.TypeMeta = metav1.TypeMeta{APIVersion: "v1", Kind: "Namespace"}
	sanitizeInfraObjectMeta(&cp.ObjectMeta, hasher)
	return toMapWithoutStatus(cp)
}

// SanitizeClusterQueue prepares a ClusterQueue for infra.json (filtering annotations, hashing sensitive/--extra-hash-labels
// values including spec.namespaceSelector via hasher, and omitting status).
func SanitizeClusterQueue(cq *kueuev1beta2.ClusterQueue, hasher SensitiveDataHasher) map[string]any {
	if cq == nil {
		return nil
	}
	cp := cq.DeepCopy()
	cp.TypeMeta = metav1.TypeMeta{APIVersion: kueuev1beta2.SchemeGroupVersion.String(), Kind: "ClusterQueue"}
	sanitizeInfraObjectMeta(&cp.ObjectMeta, hasher)
	cp.Spec.NamespaceSelector = SanitizeInfraLabelSelector(cp.Spec.NamespaceSelector, hasher)
	return toMapWithoutStatus(cp)
}

// SanitizeCohort prepares a Cohort for infra.json (filtering annotations, hashing sensitive/--extra-hash-labels values via hasher, and omitting status).
func SanitizeCohort(cohort *kueuev1beta2.Cohort, hasher SensitiveDataHasher) map[string]any {
	if cohort == nil {
		return nil
	}
	cp := cohort.DeepCopy()
	cp.TypeMeta = metav1.TypeMeta{APIVersion: kueuev1beta2.SchemeGroupVersion.String(), Kind: "Cohort"}
	sanitizeInfraObjectMeta(&cp.ObjectMeta, hasher)
	return toMapWithoutStatus(cp)
}

// SanitizeLocalQueue prepares a LocalQueue for infra.json (filtering annotations, hashing sensitive/--extra-hash-labels values via hasher, and omitting status).
func SanitizeLocalQueue(lq *kueuev1beta2.LocalQueue, hasher SensitiveDataHasher) map[string]any {
	if lq == nil {
		return nil
	}
	cp := lq.DeepCopy()
	cp.TypeMeta = metav1.TypeMeta{APIVersion: kueuev1beta2.SchemeGroupVersion.String(), Kind: "LocalQueue"}
	sanitizeInfraObjectMeta(&cp.ObjectMeta, hasher)
	return toMapWithoutStatus(cp)
}

// SanitizeResourceFlavor prepares a ResourceFlavor for infra.json (filtering annotations, hashing sensitive/--extra-hash-labels
// values including spec.nodeLabels, spec.nodeTaints, and spec.tolerations via hasher, and omitting status).
func SanitizeResourceFlavor(rf *kueuev1beta2.ResourceFlavor, hasher SensitiveDataHasher) map[string]any {
	if rf == nil {
		return nil
	}
	cp := rf.DeepCopy()
	cp.TypeMeta = metav1.TypeMeta{APIVersion: kueuev1beta2.SchemeGroupVersion.String(), Kind: "ResourceFlavor"}
	sanitizeInfraObjectMeta(&cp.ObjectMeta, hasher)
	cp.Spec.NodeLabels = SanitizeNodeLabels(cp.Spec.NodeLabels, hasher)
	cp.Spec.NodeTaints = SanitizeTaints(cp.Spec.NodeTaints, hasher)
	cp.Spec.Tolerations = SanitizeTolerations(cp.Spec.Tolerations, hasher)
	return toMapWithoutStatus(cp)
}

// SanitizeTopology prepares a Topology for infra.json (filtering annotations, hashing sensitive/--extra-hash-labels values via hasher, and omitting status).
func SanitizeTopology(topo *kueuev1beta2.Topology, hasher SensitiveDataHasher) map[string]any {
	if topo == nil {
		return nil
	}
	cp := topo.DeepCopy()
	cp.TypeMeta = metav1.TypeMeta{APIVersion: kueuev1beta2.SchemeGroupVersion.String(), Kind: "Topology"}
	sanitizeInfraObjectMeta(&cp.ObjectMeta, hasher)
	return toMapWithoutStatus(cp)
}

// SanitizeWorkloadPriorityClass prepares a WorkloadPriorityClass for infra.json (filtering annotations,
// hashing sensitive/--extra-hash-labels values via hasher, clearing free-form description, and omitting status).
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

func sanitizeMultiKueueInfraObjectMeta(meta *metav1.ObjectMeta, hasher SensitiveDataHasher) {
	sanitizeInfraObjectMeta(meta, hasher)
	meta.Labels = FilterLabels(meta.Labels, deniedNodeLabelKeys)
}

// SanitizeAdmissionCheck prepares an AdmissionCheck for infra.json, retaining scheduling fields
// (spec.controllerName and non-secret/configmap spec.parameters references) while omitting .status
// and stripping any Secret, ConfigMap, or ClusterProfile parameter references.
func SanitizeAdmissionCheck(ac *kueuev1beta2.AdmissionCheck, hasher SensitiveDataHasher) map[string]any {
	if ac == nil {
		return nil
	}
	cp := ac.DeepCopy()
	cp.TypeMeta = metav1.TypeMeta{APIVersion: kueuev1beta2.SchemeGroupVersion.String(), Kind: "AdmissionCheck"}
	sanitizeMultiKueueInfraObjectMeta(&cp.ObjectMeta, hasher)
	if cp.Spec.Parameters != nil {
		paramKind := strings.ToLower(strings.TrimSpace(cp.Spec.Parameters.Kind))
		if paramKind == "secret" || paramKind == "configmap" || paramKind == "clusterprofile" {
			cp.Spec.Parameters = nil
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
	sanitizeMultiKueueInfraObjectMeta(&cp.ObjectMeta, hasher)
	return toMapWithoutStatus(cp)
}

// SanitizeMultiKueueCluster prepares a MultiKueueCluster for infra.json, retaining only the
// worker cluster name and sanitized metadata while strictly removing all cluster connection and
// credential fields (spec.clusterSource.kubeConfig, clusterProfileRef, and .status).
func SanitizeMultiKueueCluster(mc *kueuev1beta2.MultiKueueCluster, hasher SensitiveDataHasher) map[string]any {
	if mc == nil {
		return nil
	}
	cp := mc.DeepCopy()
	cp.TypeMeta = metav1.TypeMeta{APIVersion: kueuev1beta2.SchemeGroupVersion.String(), Kind: "MultiKueueCluster"}
	sanitizeMultiKueueInfraObjectMeta(&cp.ObjectMeta, hasher)
	cp.Spec = kueuev1beta2.MultiKueueClusterSpec{}
	cp.Status = kueuev1beta2.MultiKueueClusterStatus{}
	m := toMapWithoutStatus(cp)
	if m != nil {
		delete(m, "spec")
	}
	return m
}

// SanitizePriorityClass prepares a Kubernetes scheduling.k8s.io/v1 PriorityClass for infra.json
// (filtering annotations, hashing sensitive/--extra-hash-labels values via hasher, clearing description, and omitting status).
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

// SanitizeRuntimeClass prepares a RuntimeClass for infra.json (filtering annotations, sanitizing
// scheduling.nodeSelector, scheduling.tolerations, and metadata.labels via hasher, and omitting status).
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
	spec.Selector = SanitizeLabelSelector(spec.Selector, hasher)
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
	cp := job.DeepCopy()
	cp.TypeMeta = metav1.TypeMeta{APIVersion: "batch/v1", Kind: "Job"}
	SanitizeWorkflowObjectMeta(&cp.ObjectMeta, hasher)
	sanitizeJobSpec(&cp.Spec, pauseImage, hasher)
	return toMapWithoutStatus(cp)
}

// SanitizeJobSet sanitizes a jobset.x-k8s.io/v1alpha2 JobSet for workflows.json.
func SanitizeJobSet(js *jobsetv1alpha2.JobSet, pauseImage string, hasher SensitiveDataHasher) map[string]any {
	cp := js.DeepCopy()
	cp.TypeMeta = metav1.TypeMeta{APIVersion: jobsetv1alpha2.GroupVersion.String(), Kind: "JobSet"}
	SanitizeWorkflowObjectMeta(&cp.ObjectMeta, hasher)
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
				rule.Name = strings.ReplaceAll(hasher.HashName(rule.Name), "-", "_")
			}
			for j, name := range rule.TargetReplicatedJobs {
				rule.TargetReplicatedJobs[j] = hasher.HashPodSetName(name)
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
		sanitizeJobSpec(&rj.Template.Spec, pauseImage, hasher)
	}
	return toMapWithoutStatus(cp)
}

// SanitizeLeaderWorkerSet sanitizes a leaderworkerset.x-k8s.io/v1 LeaderWorkerSet for workflows.json.
func SanitizeLeaderWorkerSet(lws *leaderworkersetv1.LeaderWorkerSet, pauseImage string, hasher SensitiveDataHasher) map[string]any {
	cp := lws.DeepCopy()
	cp.TypeMeta = metav1.TypeMeta{APIVersion: leaderworkersetv1.GroupVersion.String(), Kind: "LeaderWorkerSet"}
	SanitizeWorkflowObjectMeta(&cp.ObjectMeta, hasher)
	cp.Spec.LeaderWorkerTemplate.VolumeClaimTemplates = nil
	if cp.Spec.LeaderWorkerTemplate.LeaderTemplate != nil {
		SanitizePodTemplateSpec(cp.Spec.LeaderWorkerTemplate.LeaderTemplate, pauseImage, hasher)
	}
	SanitizePodTemplateSpec(&cp.Spec.LeaderWorkerTemplate.WorkerTemplate, pauseImage, hasher)
	return toMapWithoutStatus(cp)
}

// ComputePodTemplateRevisionHash returns a deterministic privacy-preserving revision digest
// ("th-<16-hex>") of a PodTemplateSpec prior to image/command/env sanitization so Deployment
// rolling upgrades remain observable in workflows.json and trigger authentic ReplicaSet rollouts
// during chamber replay without leaking container images, arguments, or environment variables.
// When --hash-names is enabled, the digest is keyed with the per-run HMAC-SHA256 salt.
func ComputePodTemplateRevisionHash(tpl *corev1.PodTemplateSpec, hasher SensitiveDataHasher) string {
	if tpl == nil {
		return ""
	}
	cp := tpl.DeepCopy()
	cp.ObjectMeta.ManagedFields = nil
	cp.ObjectMeta.CreationTimestamp = metav1.Time{}
	rawBytes, err := json.Marshal(cp)
	if err != nil {
		return ""
	}
	var salt []byte
	switch hm := hasher.(type) {
	case hmacSensitiveDataHasher:
		salt = hm.effectiveSalt()
	case *hmacSensitiveDataHasher:
		if hm != nil {
			salt = hm.effectiveSalt()
		}
	}
	if len(salt) > 0 {
		mac := hmac.New(sha256.New, salt)
		_, _ = mac.Write([]byte("deployment-template:"))
		_, _ = mac.Write(rawBytes)
		sum := mac.Sum(nil)
		return "th-" + hex.EncodeToString(sum[:8])
	}
	sum := sha256.Sum256(rawBytes)
	return "th-" + hex.EncodeToString(sum[:8])
}

// SanitizeDeployment sanitizes an apps/v1 Deployment for workflows.json while stamping
// kueue-optimizer.gke.io/template-hash on spec.template.metadata.annotations so rolling
// upgrades across image/command/env changes survive sanitization.
func SanitizeDeployment(deploy *appsv1.Deployment, pauseImage string, hasher SensitiveDataHasher) map[string]any {
	cp := deploy.DeepCopy()
	cp.TypeMeta = metav1.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"}
	tplHash := ComputePodTemplateRevisionHash(&cp.Spec.Template, hasher)
	SanitizeWorkflowObjectMeta(&cp.ObjectMeta, hasher)
	cp.Spec.Selector = SanitizeLabelSelector(cp.Spec.Selector, hasher)
	SanitizePodTemplateSpec(&cp.Spec.Template, pauseImage, hasher)
	if tplHash != "" {
		if cp.Spec.Template.Annotations == nil {
			cp.Spec.Template.Annotations = make(map[string]string, 1)
		}
		cp.Spec.Template.Annotations[KueueOptimizerTemplateHashAnnot] = tplHash
	}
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
	spec.ExternalName = ""
	if spec.Type == corev1.ServiceTypeExternalName {
		spec.Type = corev1.ServiceTypeClusterIP
	}
}

func sanitizeRayClusterSpec(spec *rayv1.RayClusterSpec, pauseImage string, hasher SensitiveDataHasher) {
	if spec == nil {
		return
	}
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
	}
	SanitizePodTemplateSpec(&spec.HeadGroupSpec.Template, pauseImage, hasher)
	for i := range spec.WorkerGroupSpecs {
		w := &spec.WorkerGroupSpecs[i]
		w.GroupName = hasher.HashPodSetName(w.GroupName)
		w.RayStartParams = nil
		w.Resources = nil
		w.Labels = SanitizeLabels(w.Labels, hasher)
		SanitizePodTemplateSpec(&w.Template, pauseImage, hasher)
	}
}

// SanitizeRayJob sanitizes a ray.io/v1 RayJob for workflows.json.
func SanitizeRayJob(rj *rayv1.RayJob, pauseImage string, hasher SensitiveDataHasher) map[string]any {
	cp := rj.DeepCopy()
	cp.TypeMeta = metav1.TypeMeta{APIVersion: rayv1.GroupVersion.String(), Kind: "RayJob"}
	SanitizeWorkflowObjectMeta(&cp.ObjectMeta, hasher)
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
	cp := rc.DeepCopy()
	cp.TypeMeta = metav1.TypeMeta{APIVersion: rayv1.GroupVersion.String(), Kind: "RayCluster"}
	SanitizeWorkflowObjectMeta(&cp.ObjectMeta, hasher)
	sanitizeRayClusterSpec(&cp.Spec, pauseImage, hasher)
	return toMapWithoutStatus(cp)
}

// SanitizeStandaloneKueuePod sanitizes a standalone Kueue-managed v1/Pod for workflows.json.
func SanitizeStandaloneKueuePod(pod *corev1.Pod, pauseImage string, hasher SensitiveDataHasher) map[string]any {
	cp := pod.DeepCopy()
	cp.TypeMeta = metav1.TypeMeta{APIVersion: "v1", Kind: "Pod"}
	SanitizeWorkflowObjectMeta(&cp.ObjectMeta, hasher)
	SanitizePodSpec(&cp.Spec, pauseImage, hasher)
	return toMapWithoutStatus(cp)
}
