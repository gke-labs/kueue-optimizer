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
	"encoding/json"
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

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
			case KueuePriorityClassLabel:
				if isStrictAnonymization(hasher) {
					v = hashKindName(hasher, "WorkloadPriorityClass", v)
				}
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
	case KueuePriorityClassLabel:
		if isStrictAnonymization(hasher) {
			return hashKindName(hasher, "WorkloadPriorityClass", val), true
		}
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

func sanitizePodAffinityTermInPlace(term *corev1.PodAffinityTerm, hasher SensitiveDataHasher) bool {
	if term.TopologyKey != "" && deniedNodeLabelKeys[strings.ToLower(term.TopologyKey)] {
		return false
	}
	sanitizeLabelSelectorInPlace(term.LabelSelector, hasher.ShouldHashWorkloadLabel, true, false, hasher)
	sanitizeLabelSelectorInPlace(term.NamespaceSelector, shouldHashNamespaceOrQueueLabelFunc(hasher), false, true, hasher)
	if term.TopologyKey != "" {
		term.TopologyKey = hashLabelKeyIfNeeded(hasher, term.TopologyKey)
	}
	if len(term.MatchLabelKeys) > 0 {
		kept := make([]string, 0, len(term.MatchLabelKeys))
		for _, k := range term.MatchLabelKeys {
			if deniedNodeLabelKeys[strings.ToLower(k)] {
				continue
			}
			kept = append(kept, hashLabelKeyIfNeeded(hasher, k))
		}
		if len(kept) > 0 {
			term.MatchLabelKeys = kept
		} else {
			term.MatchLabelKeys = nil
		}
	}
	if len(term.MismatchLabelKeys) > 0 {
		kept := make([]string, 0, len(term.MismatchLabelKeys))
		for _, k := range term.MismatchLabelKeys {
			if deniedNodeLabelKeys[strings.ToLower(k)] {
				continue
			}
			kept = append(kept, hashLabelKeyIfNeeded(hasher, k))
		}
		if len(kept) > 0 {
			term.MismatchLabelKeys = kept
		} else {
			term.MismatchLabelKeys = nil
		}
	}
	if len(term.Namespaces) > 0 && isFullAnonymization(hasher) {
		for i, ns := range term.Namespaces {
			term.Namespaces[i] = hashKindName(hasher, "Namespace", ns)
		}
	}
	return true
}

func sanitizePodAffinityTerms(req []corev1.PodAffinityTerm, pref []corev1.WeightedPodAffinityTerm, hasher SensitiveDataHasher) ([]corev1.PodAffinityTerm, []corev1.WeightedPodAffinityTerm) {
	if len(req) > 0 {
		keptReq := req[:0]
		for i := range req {
			if sanitizePodAffinityTermInPlace(&req[i], hasher) {
				keptReq = append(keptReq, req[i])
			}
		}
		if len(keptReq) > 0 {
			req = keptReq
		} else {
			req = nil
		}
	}
	if len(pref) > 0 {
		keptPref := pref[:0]
		for i := range pref {
			if sanitizePodAffinityTermInPlace(&pref[i].PodAffinityTerm, hasher) {
				keptPref = append(keptPref, pref[i])
			}
		}
		if len(keptPref) > 0 {
			pref = keptPref
		} else {
			pref = nil
		}
	}
	return req, pref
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
		cp.PodAffinity.RequiredDuringSchedulingIgnoredDuringExecution,
			cp.PodAffinity.PreferredDuringSchedulingIgnoredDuringExecution = sanitizePodAffinityTerms(
			cp.PodAffinity.RequiredDuringSchedulingIgnoredDuringExecution,
			cp.PodAffinity.PreferredDuringSchedulingIgnoredDuringExecution,
			hasher,
		)
		if len(cp.PodAffinity.RequiredDuringSchedulingIgnoredDuringExecution) == 0 &&
			len(cp.PodAffinity.PreferredDuringSchedulingIgnoredDuringExecution) == 0 {
			cp.PodAffinity = nil
		}
	}
	if cp.PodAntiAffinity != nil {
		cp.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution,
			cp.PodAntiAffinity.PreferredDuringSchedulingIgnoredDuringExecution = sanitizePodAffinityTerms(
			cp.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution,
			cp.PodAntiAffinity.PreferredDuringSchedulingIgnoredDuringExecution,
			hasher,
		)
		if len(cp.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution) == 0 &&
			len(cp.PodAntiAffinity.PreferredDuringSchedulingIgnoredDuringExecution) == 0 {
			cp.PodAntiAffinity = nil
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
