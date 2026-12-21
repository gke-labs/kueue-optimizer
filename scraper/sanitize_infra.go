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
	"log"
	"strings"

	corev1 "k8s.io/api/core/v1"
	nodev1 "k8s.io/api/node/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
)

func sanitizeObjectMetaWithLabels(meta *metav1.ObjectMeta, hasher SensitiveDataHasher, sanitizeLabels func(map[string]string, SensitiveDataHasher) map[string]string) {
	hasher = effectiveHasher(hasher)
	meta.ManagedFields = nil
	meta.Finalizers = nil
	if hasher.IsEnabled() {
		meta.UID = ""
	}
	meta.Annotations = FilterAnnotations(meta.Annotations, hasher)
	meta.Labels = sanitizeLabels(meta.Labels, hasher)
	meta.OwnerReferences = SanitizeOwnerReferences(meta.OwnerReferences, hasher)
}

func sanitizeNamespaceOrQueueLabels(matchNamespaceKeys bool) func(map[string]string, SensitiveDataHasher) map[string]string {
	return func(labels map[string]string, hasher SensitiveDataHasher) map[string]string {
		return sanitizeLabelsFunc(labels, shouldHashNamespaceOrQueueLabelFunc(hasher), false, matchNamespaceKeys, hasher)
	}
}

func sanitizeQueueObjectMeta(meta *metav1.ObjectMeta, hasher SensitiveDataHasher) {
	sanitizeObjectMetaWithLabels(meta, hasher, sanitizeNamespaceOrQueueLabels(false))
}

func sanitizeInfraObjectMeta(meta *metav1.ObjectMeta, hasher SensitiveDataHasher) {
	sanitizeObjectMetaWithLabels(meta, hasher, SanitizeInfraLabels)
}

func collectResourceGroupFlavorNames(b *protectedNameBatch, rgs []kueuev1beta2.ResourceGroup) {
	for i := range rgs {
		for j := range rgs[i].Flavors {
			b.add("ResourceFlavor", string(rgs[i].Flavors[j].Name))
		}
	}
}

func anonymizeResourceGroupFlavors(rgs []kueuev1beta2.ResourceGroup, hasher SensitiveDataHasher) {
	for i := range rgs {
		for j := range rgs[i].Flavors {
			if flvName := string(rgs[i].Flavors[j].Name); flvName != "" {
				rgs[i].Flavors[j].Name = kueuev1beta2.ResourceFlavorReference(hashKindName(hasher, "ResourceFlavor", flvName))
			}
		}
	}
}

func collectClusterQueueProtectedNames(b *protectedNameBatch, cq *kueuev1beta2.ClusterQueue) {
	if cq == nil {
		return
	}
	b.add("ClusterQueue", cq.Name)
	b.add("Cohort", string(cq.Spec.CohortName))
	collectResourceGroupFlavorNames(b, cq.Spec.ResourceGroups)
	if cq.Spec.AdmissionChecksStrategy != nil {
		for i := range cq.Spec.AdmissionChecksStrategy.AdmissionChecks {
			for _, flv := range cq.Spec.AdmissionChecksStrategy.AdmissionChecks[i].OnFlavors {
				b.add("ResourceFlavor", string(flv))
			}
		}
	}
}

func registerClusterQueueProtectedNames(h SensitiveDataHasher, cq *kueuev1beta2.ClusterQueue) {
	if cq == nil || !isFullAnonymization(h) {
		return
	}
	var b protectedNameBatch
	collectClusterQueueProtectedNames(&b, cq)
	b.flush(h)
}

func collectCohortProtectedNames(b *protectedNameBatch, cohort *kueuev1beta2.Cohort) {
	if cohort == nil {
		return
	}
	b.add("Cohort", cohort.Name)
	b.add("Cohort", string(cohort.Spec.ParentName))
	collectResourceGroupFlavorNames(b, cohort.Spec.ResourceGroups)
}

func registerCohortProtectedNames(h SensitiveDataHasher, cohort *kueuev1beta2.Cohort) {
	if cohort == nil || !isFullAnonymization(h) {
		return
	}
	var b protectedNameBatch
	collectCohortProtectedNames(&b, cohort)
	b.flush(h)
}

func collectLocalQueueProtectedNames(b *protectedNameBatch, lq *kueuev1beta2.LocalQueue) {
	if lq == nil {
		return
	}
	b.add("LocalQueue", lq.Name)
	b.add("Namespace", lq.Namespace)
	b.add("ClusterQueue", string(lq.Spec.ClusterQueue))
}

func registerLocalQueueProtectedNames(h SensitiveDataHasher, lq *kueuev1beta2.LocalQueue) {
	if lq == nil || !isFullAnonymization(h) {
		return
	}
	var b protectedNameBatch
	collectLocalQueueProtectedNames(&b, lq)
	b.flush(h)
}

func collectResourceFlavorProtectedNames(b *protectedNameBatch, rf *kueuev1beta2.ResourceFlavor) {
	if rf == nil {
		return
	}
	b.add("ResourceFlavor", rf.Name)
	if rf.Spec.TopologyName != nil {
		b.add("Topology", string(*rf.Spec.TopologyName))
	}
}

func registerResourceFlavorProtectedNames(h SensitiveDataHasher, rf *kueuev1beta2.ResourceFlavor) {
	if rf == nil || !isFullAnonymization(h) {
		return
	}
	var b protectedNameBatch
	collectResourceFlavorProtectedNames(&b, rf)
	b.flush(h)
}

func collectTopologyProtectedNames(b *protectedNameBatch, topo *kueuev1beta2.Topology) {
	if topo == nil {
		return
	}
	b.add("Topology", topo.Name)
}

func registerTopologyProtectedNames(h SensitiveDataHasher, topo *kueuev1beta2.Topology) {
	if topo == nil || !isFullAnonymization(h) {
		return
	}
	registerProtectedName(h, "Topology", topo.Name)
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
	sanitizeObjectMetaWithLabels(&cp.ObjectMeta, hasher, sanitizeNamespaceOrQueueLabels(true))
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
	registerClusterQueueProtectedNames(hasher, cp)
	cp.Name = hashKindName(hasher, "ClusterQueue", cp.Name)
	sanitizeQueueObjectMeta(&cp.ObjectMeta, hasher)
	cp.Spec.NamespaceSelector = SanitizeNamespaceLabelSelector(cp.Spec.NamespaceSelector, hasher)
	if isFullAnonymization(hasher) {
		if cp.Spec.CohortName != "" {
			cp.Spec.CohortName = kueuev1beta2.CohortReference(hashKindName(hasher, "Cohort", string(cp.Spec.CohortName)))
		}
		anonymizeResourceGroupFlavors(cp.Spec.ResourceGroups, hasher)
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
	registerCohortProtectedNames(hasher, cp)
	cp.Name = hashKindName(hasher, "Cohort", cp.Name)
	sanitizeQueueObjectMeta(&cp.ObjectMeta, hasher)
	if isFullAnonymization(hasher) {
		if cp.Spec.ParentName != "" {
			cp.Spec.ParentName = kueuev1beta2.CohortReference(hashKindName(hasher, "Cohort", string(cp.Spec.ParentName)))
		}
		anonymizeResourceGroupFlavors(cp.Spec.ResourceGroups, hasher)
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
	registerLocalQueueProtectedNames(hasher, cp)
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
	registerResourceFlavorProtectedNames(hasher, cp)
	cp.Name = hashKindName(hasher, "ResourceFlavor", cp.Name)
	if cp.Spec.TopologyName != nil && *cp.Spec.TopologyName != "" {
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
	registerTopologyProtectedNames(hasher, cp)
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
	hasher = effectiveHasher(hasher)
	cp := wpc.DeepCopy()
	cp.TypeMeta = metav1.TypeMeta{APIVersion: kueuev1beta2.SchemeGroupVersion.String(), Kind: "WorkloadPriorityClass"}
	if isStrictAnonymization(hasher) {
		registerProtectedName(hasher, "WorkloadPriorityClass", cp.Name)
		cp.Name = hashKindName(hasher, "WorkloadPriorityClass", cp.Name)
	}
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
	hasher = effectiveHasher(hasher)
	cp := pc.DeepCopy()
	cp.TypeMeta = metav1.TypeMeta{APIVersion: schedulingv1.SchemeGroupVersion.String(), Kind: "PriorityClass"}
	if isStrictAnonymization(hasher) && !isBuiltInSystemPriorityClass(cp.Name) {
		registerProtectedName(hasher, "PriorityClass", cp.Name)
		cp.Name = hashKindName(hasher, "PriorityClass", cp.Name)
	}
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
	hasher = effectiveHasher(hasher)
	cp := rc.DeepCopy()
	cp.TypeMeta = metav1.TypeMeta{APIVersion: nodev1.SchemeGroupVersion.String(), Kind: "RuntimeClass"}
	if isStrictAnonymization(hasher) {
		registerProtectedName(hasher, "RuntimeClass", cp.Name)
		cp.Name = hashKindName(hasher, "RuntimeClass", cp.Name)
		if cp.Handler != "" {
			cp.Handler = hasher.HashName(cp.Handler)
		}
	}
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
