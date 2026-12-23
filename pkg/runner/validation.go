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

package runner

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// GVK represents a (apiVersion, kind) tuple for allowlist checks.
type GVK struct {
	APIVersion string
	Kind       string
}

// Validation and metadata stripping constants aligned with scraper/contract.json.
const (
	MaxK8sNameLen            = 62
	MultiKueueControllerName = "kueue.x-k8s.io/multikueue"
)

// Allowlists and metadata stripping tables.
var (
	AllowedWorkflowGVKs = map[GVK]bool{
		{APIVersion: "batch/v1", Kind: "Job"}:                                true,
		{APIVersion: "jobset.x-k8s.io/v1alpha2", Kind: "JobSet"}:             true,
		{APIVersion: "leaderworkerset.x-k8s.io/v1", Kind: "LeaderWorkerSet"}: true,
		{APIVersion: "apps/v1", Kind: "Deployment"}:                          true,
		{APIVersion: "ray.io/v1", Kind: "RayJob"}:                            true,
		{APIVersion: "ray.io/v1", Kind: "RayCluster"}:                        true,
		{APIVersion: "v1", Kind: "Pod"}:                                      true,
	}

	AllowedWorkflowKinds = map[string]bool{
		"Job":             true,
		"JobSet":          true,
		"LeaderWorkerSet": true,
		"Deployment":      true,
		"RayJob":          true,
		"RayCluster":      true,
		"Pod":             true,
	}

	AllowedInfraGVKs = map[GVK]bool{
		{APIVersion: "v1", Kind: "Node"}:                                      true,
		{APIVersion: "v1", Kind: "Namespace"}:                                 true,
		{APIVersion: "v1", Kind: "Pod"}:                                       true,
		{APIVersion: "node.k8s.io/v1", Kind: "RuntimeClass"}:                  true,
		{APIVersion: "scheduling.k8s.io/v1", Kind: "PriorityClass"}:           true,
		{APIVersion: "config.kueue.x-k8s.io/v1beta2", Kind: "Configuration"}:  true,
		{APIVersion: "config.kueue.x-k8s.io/v1beta1", Kind: "Configuration"}:  true,
		{APIVersion: "kueue.x-k8s.io/v1beta2", Kind: "ClusterQueue"}:          true,
		{APIVersion: "kueue.x-k8s.io/v1beta2", Kind: "LocalQueue"}:            true,
		{APIVersion: "kueue.x-k8s.io/v1beta2", Kind: "ResourceFlavor"}:        true,
		{APIVersion: "kueue.x-k8s.io/v1beta2", Kind: "Topology"}:              true,
		{APIVersion: "kueue.x-k8s.io/v1beta2", Kind: "Cohort"}:                true,
		{APIVersion: "kueue.x-k8s.io/v1beta2", Kind: "WorkloadPriorityClass"}: true,
		{APIVersion: "kueue.x-k8s.io/v1beta2", Kind: "AdmissionCheck"}:        true,
		{APIVersion: "kueue.x-k8s.io/v1beta2", Kind: "MultiKueueConfig"}:      true,
		{APIVersion: "kueue.x-k8s.io/v1beta2", Kind: "MultiKueueCluster"}:     true,
		// Legacy Kueue v1beta1 / v1alpha1 API versions emitted by older clusters/scrapes;
		// normalized to kueue.x-k8s.io/v1beta2 in prepareKueueOrNSDoc.
		{APIVersion: "kueue.x-k8s.io/v1beta1", Kind: "ClusterQueue"}:          true,
		{APIVersion: "kueue.x-k8s.io/v1beta1", Kind: "LocalQueue"}:            true,
		{APIVersion: "kueue.x-k8s.io/v1beta1", Kind: "ResourceFlavor"}:        true,
		{APIVersion: "kueue.x-k8s.io/v1beta1", Kind: "Topology"}:              true,
		{APIVersion: "kueue.x-k8s.io/v1beta1", Kind: "Cohort"}:                true,
		{APIVersion: "kueue.x-k8s.io/v1beta1", Kind: "WorkloadPriorityClass"}: true,
		{APIVersion: "kueue.x-k8s.io/v1beta1", Kind: "AdmissionCheck"}:        true,
		{APIVersion: "kueue.x-k8s.io/v1beta1", Kind: "MultiKueueConfig"}:      true,
		{APIVersion: "kueue.x-k8s.io/v1beta1", Kind: "MultiKueueCluster"}:     true,
		{APIVersion: "kueue.x-k8s.io/v1alpha1", Kind: "Topology"}:             true,
		{APIVersion: "kueue.x-k8s.io/v1alpha1", Kind: "Cohort"}:               true,
	}

	ServerMetadataFields = []string{
		"uid",
		"resourceVersion",
		"creationTimestamp",
		"generation",
		"managedFields",
		"selfLink",
		"deletionTimestamp",
		"deletionGracePeriodSeconds",
		"finalizers",
		"ownerReferences",
	}

	NonDeploymentLeakedAnnotations = map[string]bool{
		"kueue-optimizer.gke.io/long-running-pod":  true,
		"kueue-optimizer.gke.io/infinite-duration": true,
	}

	KueueAdmissionInjectedAnnotations = map[string]bool{
		"kueue.x-k8s.io/workload":                  true,
		"kueue.x-k8s.io/cluster-queue-name":        true,
		"kueue.x-k8s.io/local-queue-name":          true,
		"kueue.x-k8s.io/podset":                    true,
		"kueue.x-k8s.io/admission-gated-by":        true,
		"kueue.x-k8s.io/podset-topology-spreading": true,
	}

	// PodIntegrationTemplateAnnotations lists Kueue pod-integration annotations stamped onto
	// pod templates by parent-framework webhooks (such as LeaderWorkerSet). Retaining them on
	// Job or JobSet pod templates causes Kueue's Pod webhook to bypass ancestor ownership checks
	// and inject permanent scheduling gates onto child Pods.
	PodIntegrationTemplateAnnotations = map[string]bool{
		"kueue.x-k8s.io/pod-suspending-parent":         true,
		"kueue.x-k8s.io/pod-group-serving":             true,
		"kueue.x-k8s.io/pod-group-name":                true,
		"kueue.x-k8s.io/pod-group-total-count":         true,
		"kueue.x-k8s.io/pod-group-fast-admission":      true,
		"kueue.x-k8s.io/pod-group-max-not-ready-count": true,
		"kueue.x-k8s.io/pod-group-pod-index-label":     true,
		"kueue.x-k8s.io/role-hash":                     true,
		"kueue.x-k8s.io/retriable-in-group":            true,
		"kueue.x-k8s.io/is-group-workload":             true,
	}

	// PodIntegrationTemplateLabels lists Kueue labels that belong on the top-level Job/JobSet
	// rather than on child pod templates.
	PodIntegrationTemplateLabels = map[string]bool{
		"kueue.x-k8s.io/managed":             true,
		"kueue.x-k8s.io/pod-group-name":      true,
		"kueue.x-k8s.io/pod-group-pod-index": true,
		"kueue.x-k8s.io/queue-name":          true,
		"kueue.x-k8s.io/priority-class":      true,
	}

	MultiKueueWorkloadMetaKeys = []string{
		"kueue.x-k8s.io/prebuilt-workload-name",
		"kueue.x-k8s.io/multikueue-origin",
		"kueue.x-k8s.io/multikueue-origin-uid",
	}

	standalonePodKeepLabels = map[string]bool{
		"kueue.x-k8s.io/queue-name":     true,
		"kueue.x-k8s.io/priority-class": true,
	}
)

// stripPodIntegrationTemplateMetadata removes pod-group / parent-suspending annotations and
// labels from a template's annotation and label maps so child Pods of a Job or JobSet are not
// treated as standalone PodGroup members by Kueue's Pod webhook.
func stripPodIntegrationTemplateMetadata(tAnn, tLabels map[string]any, stripPodIndexOffset bool) {
	if tAnn != nil {
		for k := range PodIntegrationTemplateAnnotations {
			delete(tAnn, k)
		}
		if stripPodIndexOffset {
			delete(tAnn, "kueue.x-k8s.io/pod-index-offset")
		}
	}
	if tLabels != nil {
		for k := range PodIntegrationTemplateLabels {
			delete(tLabels, k)
		}
	}
}

func overheadRuntimeClassName(overhead map[string]any) string {
	norm := make(map[string]string, len(overhead))
	for k, v := range overhead {
		norm[k] = schema.FormatScalar(v)
	}
	raw, err := json.Marshal(norm)
	if err != nil {
		panic(fmt.Sprintf("marshal pod overhead map: %v", err))
	}
	sum := sha256.Sum256(raw)
	return "kueue-optimizer-overhead-" + hex.EncodeToString(sum[:])[:8]
}

func requireEventEpoch(rawTS, sourceFile string, eventIndex int) (float64, error) {
	trimmed := strings.TrimSpace(rawTS)
	if trimmed == "" {
		return 0, fmt.Errorf("%s event #%d: missing required 'timestamp' field.", sourceFile, eventIndex)
	}
	ep, ok, err := schema.ParseRFC3339Epoch(trimmed, true)
	if err != nil {
		return 0, fmt.Errorf("%s event #%d: invalid RFC3339 timestamp %q: %w", sourceFile, eventIndex, trimmed, err)
	}
	if !ok {
		return 0, fmt.Errorf("%s event #%d: invalid RFC3339 timestamp %q.", sourceFile, eventIndex, trimmed)
	}
	return ep, nil
}

func parseOptionalEventEpoch(rawTS, sourceFile string, eventIndex int, fieldName string) (*float64, error) {
	s := strings.TrimSpace(rawTS)
	if s == "" {
		return nil, nil
	}
	ep, ok, err := schema.ParseRFC3339Epoch(s, true)
	if err != nil {
		return nil, fmt.Errorf("%s event #%d: invalid RFC3339 %s %q: %w", sourceFile, eventIndex, fieldName, s, err)
	}
	if !ok {
		return nil, nil
	}
	return &ep, nil
}

// ValidateWorkflowEvents validates workflow event payloads, GVK allowlists, DNS labels, and metadata consistency.
func ValidateWorkflowEvents(workflowEvents []schema.WorkflowEvent, wfFile string) error {
	for idx, ev := range workflowEvents {
		evType := ev.EventType
		if !schema.ContractEventTypes[evType] {
			return fmt.Errorf(
				"%s event #%d: disallowed workflow eventType %q; allowed: %v.",
				wfFile, idx, evType, schema.SortedKeys(schema.ContractEventTypes),
			)
		}
		if ev.WorkloadState != "" && !schema.ContractWorkloadStates[ev.WorkloadState] {
			return fmt.Errorf(
				"%s event #%d: disallowed workflow workloadState %q; allowed: %v.",
				wfFile, idx, ev.WorkloadState, schema.SortedKeys(schema.ContractWorkloadStates),
			)
		}
		if !ev.HasPayload {
			return fmt.Errorf("%s event #%d: missing or non-object 'payload'.", wfFile, idx)
		}
		pl := ev.Payload
		kind := pl.ObjectKind
		if !AllowedWorkflowKinds[kind] {
			return fmt.Errorf(
				"%s event #%d: disallowed workflow objectKind %q; allowed kinds: %v.",
				wfFile, idx, kind, schema.SortedKeys(AllowedWorkflowKinds),
			)
		}
		wfName, err := schema.ValidateDNSSubdomain(pl.Name, fmt.Sprintf("%s event #%d payload.name", wfFile, idx))
		if err != nil {
			return err
		}
		rawNS := pl.Namespace
		if rawNS == "" {
			rawNS = "default"
		}
		wfOrigNS, err := schema.ValidateDNSLabel(rawNS, fmt.Sprintf("%s event #%d payload.namespace", wfFile, idx))
		if err != nil {
			return err
		}
		if pl.LocalQueueName != "" {
			if _, err := schema.ValidateDNSSubdomain(pl.LocalQueueName, fmt.Sprintf("%s event #%d payload.localQueueName", wfFile, idx)); err != nil {
				return err
			}
		}
		if _, err := parseOptionalEventEpoch(pl.CreationTime, wfFile, idx, "payload.creationTime"); err != nil {
			return err
		}

		if evType != "Deleted" || pl.Object != nil || pl.HasInvalidObject {
			if pl.HasInvalidObject || pl.Object == nil || pl.Object.Object == nil {
				return fmt.Errorf("%s event #%d: missing or non-object 'payload.object'.", wfFile, idx)
			}
			rawObj := pl.Object.Object
			objAPIVer := schema.FormatScalar(rawObj["apiVersion"])
			objKind := schema.FormatScalar(rawObj["kind"])
			if objKind != kind {
				return fmt.Errorf(
					"%s event #%d: payload.objectKind %q does not match embedded object kind %q.",
					wfFile, idx, kind, objKind,
				)
			}
			if !AllowedWorkflowGVKs[GVK{APIVersion: objAPIVer, Kind: objKind}] {
				return fmt.Errorf(
					"%s event #%d: disallowed workflow (apiVersion, kind)=(%q, %q).",
					wfFile, idx, objAPIVer, objKind,
				)
			}
			if metaVal, hasMeta := rawObj["metadata"]; hasMeta && metaVal != nil && schema.AsMap(metaVal) == nil {
				return fmt.Errorf("%s event #%d: 'payload.object.metadata' must be a JSON object.", wfFile, idx)
			}
			if specVal, hasSpec := rawObj["spec"]; hasSpec && specVal != nil && schema.AsMap(specVal) == nil {
				return fmt.Errorf("%s event #%d: 'payload.object.spec' must be a JSON object.", wfFile, idx)
			}
			if metaDict := schema.AsMap(rawObj["metadata"]); metaDict != nil {
				if rawMN := schema.FormatScalar(metaDict["name"]); rawMN != "" {
					metaName, err := schema.ValidateDNSSubdomain(rawMN, fmt.Sprintf("%s event #%d payload.object.metadata.name", wfFile, idx))
					if err != nil {
						return err
					}
					if metaName != wfName {
						return fmt.Errorf(
							"%s event #%d: payload.name %q does not match payload.object.metadata.name %q.",
							wfFile, idx, wfName, metaName,
						)
					}
				}
				if rawMNS := schema.FormatScalar(metaDict["namespace"]); rawMNS != "" {
					metaNS, err := schema.ValidateDNSLabel(rawMNS, fmt.Sprintf("%s event #%d payload.object.metadata.namespace", wfFile, idx))
					if err != nil {
						return err
					}
					if metaNS != wfOrigNS {
						return fmt.Errorf(
							"%s event #%d: payload.namespace %q does not match payload.object.metadata.namespace %q.",
							wfFile, idx, wfOrigNS, metaNS,
						)
					}
				}
			}
		}
	}
	return nil
}

func cleanObjectMeta(meta *metav1.ObjectMeta, keepAnnotations bool) {
	if meta == nil {
		return
	}
	meta.UID = ""
	meta.ResourceVersion = ""
	meta.CreationTimestamp = metav1.Time{}
	meta.Generation = 0
	meta.ManagedFields = nil
	meta.SelfLink = "" //nolint:staticcheck // strip deprecated server-managed metadata for parity
	meta.DeletionTimestamp = nil
	meta.DeletionGracePeriodSeconds = nil
	meta.Finalizers = nil
	meta.OwnerReferences = nil
	if !keepAnnotations {
		meta.Annotations = nil
	}
}

func normalizeMetadataStringMaps(meta map[string]any) {
	if meta == nil {
		return
	}
	for _, k := range []string{"labels", "annotations"} {
		if m, ok := meta[k].(map[string]string); ok {
			meta[k] = schema.AsMap(m)
		}
	}
}

func cleanMetadataMapInPlace(meta map[string]any, keepAnnotations bool) {
	if meta == nil {
		return
	}
	for _, k := range ServerMetadataFields {
		delete(meta, k)
	}
	if !keepAnnotations {
		delete(meta, "annotations")
	}
	normalizeMetadataStringMaps(meta)
}

func cleanUnstructuredMetadata(u *unstructured.Unstructured, keepAnnotations bool) {
	if u == nil {
		return
	}
	u = ensureUnstructuredObject(u)
	cleanMetadataMapInPlace(schema.EnsureMap(u.Object, "metadata"), keepAnnotations)
}

// ExtractNodeReadyStatus returns the Node's Ready condition status ("True", "False", "Unknown") or "".
func ExtractNodeReadyStatus(node *corev1.Node) string {
	if node == nil {
		return ""
	}
	for i := len(node.Status.Conditions) - 1; i >= 0; i-- {
		if node.Status.Conditions[i].Type == corev1.NodeReady {
			return string(node.Status.Conditions[i].Status)
		}
	}
	return ""
}

// IsNodePayloadUnhealthy returns (isNotReady, hasNoExecuteTaint) for a Node object.
func IsNodePayloadUnhealthy(node *corev1.Node) (bool, bool) {
	if node == nil {
		return false, false
	}
	readySt := ExtractNodeReadyStatus(node)
	explicitFailed := strings.ToLower(node.Annotations["kueue-optimizer.gke.io/node-failed"]) == "true"
	isNotReady := explicitFailed || readySt == string(corev1.ConditionFalse) || readySt == string(corev1.ConditionUnknown)
	hasNoExec := false
	for _, t := range node.Spec.Taints {
		if t.Effect == corev1.TaintEffectNoExecute {
			hasNoExec = true
			break
		}
	}
	return isNotReady, hasNoExec
}

// PrepareNodeManifest prepares a scraped v1/Node manifest so KWOK initializes it with exact scraped capacity.
func PrepareNodeManifest(nodeObj *corev1.Node, nodeIdx int) *corev1.Node {
	var node *corev1.Node
	if nodeObj != nil {
		node = nodeObj.DeepCopy()
	} else {
		node = &corev1.Node{}
	}
	isNotReady, _ := IsNodePayloadUnhealthy(node)
	cleanObjectMeta(&node.ObjectMeta, true)
	if node.Name == "" {
		node.Name = fmt.Sprintf("kwok-node-%d", nodeIdx)
	}

	labels := copyStringMap(node.Labels)
	setDefault := func(k, v string) {
		if _, ok := labels[k]; !ok {
			labels[k] = v
		}
	}
	setDefault("type", "kwok")
	hostnameLabel := node.Name
	if len(hostnameLabel) > 63 {
		hostnameLabel = schema.SanitizeK8sName(node.Name, 63)
	}
	setDefault("kubernetes.io/hostname", hostnameLabel)
	setDefault("kubernetes.io/os", "linux")
	setDefault("kubernetes.io/arch", "amd64")
	setDefault("kubernetes.io/role", "agent")
	setDefault("node-role.kubernetes.io/agent", "")
	node.Labels = labels

	var alloc corev1.ResourceList
	if len(node.Status.Allocatable) > 0 {
		alloc = node.Status.Allocatable.DeepCopy()
	} else if len(node.Status.Capacity) > 0 {
		alloc = node.Status.Capacity.DeepCopy()
	} else {
		alloc = corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("4"),
			corev1.ResourceMemory: resource.MustParse("16Gi"),
			corev1.ResourcePods:   resource.MustParse("110"),
		}
	}
	var capMap corev1.ResourceList
	if len(node.Status.Capacity) > 0 {
		capMap = node.Status.Capacity.DeepCopy()
	} else {
		capMap = alloc.DeepCopy()
	}

	annotations := copyStringMap(node.Annotations)
	annotations["kwok.x-k8s.io/node"] = "fake"
	annotations["node.alpha.kubernetes.io/ttl"] = "0"
	if isNotReady {
		annotations["kueue-optimizer.gke.io/node-failed"] = "true"
	} else {
		delete(annotations, "kueue-optimizer.gke.io/node-failed")
	}
	for _, pair := range []struct {
		res corev1.ResourceName
		ann string
	}{
		{corev1.ResourceCPU, "kueue-optimizer.gke.io/node-cpu"},
		{corev1.ResourceMemory, "kueue-optimizer.gke.io/node-memory"},
		{corev1.ResourcePods, "kueue-optimizer.gke.io/node-pods"},
	} {
		if v, ok := alloc[pair.res]; ok {
			annotations[pair.ann] = v.String()
		} else {
			delete(annotations, pair.ann)
		}
	}

	type accelCandidate struct {
		priority int
		key      string
		val      resource.Quantity
	}
	var accelCandidates []accelCandidate
	for rName, rVal := range alloc {
		rKey := string(rName)
		if schema.IsNonAccelResource(rKey) {
			continue
		}
		if schema.QuantityToStandardFloat(rVal, rKey) <= 0 {
			continue
		}
		prio := 1
		if strings.HasPrefix(rKey, "google.com/tpu") ||
			strings.HasPrefix(rKey, "nvidia.com/") ||
			strings.HasPrefix(rKey, "amd.com/") ||
			strings.HasPrefix(rKey, "habana.ai/") {
			prio = 0
		}
		accelCandidates = append(accelCandidates, accelCandidate{priority: prio, key: rKey, val: rVal})
	}
	chosenAccelKey := ""
	if len(accelCandidates) > 0 {
		sort.Slice(accelCandidates, func(i, j int) bool {
			if accelCandidates[i].priority != accelCandidates[j].priority {
				return accelCandidates[i].priority < accelCandidates[j].priority
			}
			return accelCandidates[i].key < accelCandidates[j].key
		})
		chosenAccelKey = accelCandidates[0].key
		annotations["kueue-optimizer.gke.io/node-accel-resource"] = chosenAccelKey
		annotations["kueue-optimizer.gke.io/node-accel-count"] = accelCandidates[0].val.String()
	} else {
		delete(annotations, "kueue-optimizer.gke.io/node-accel-resource")
		delete(annotations, "kueue-optimizer.gke.io/node-accel-count")
	}

	allocKeys := make([]string, 0, len(alloc))
	for rName := range alloc {
		allocKeys = append(allocKeys, string(rName))
	}
	slices.Sort(allocKeys)
	extraResources := map[string]string{}
	for _, rKey := range allocKeys {
		if rKey == "cpu" || rKey == "memory" || rKey == "pods" || rKey == chosenAccelKey {
			continue
		}
		q := alloc[corev1.ResourceName(rKey)]
		if schema.QuantityToStandardFloat(q, rKey) <= 0 {
			continue
		}
		extraResources[rKey] = q.String()
	}
	if len(extraResources) > 0 {
		rawExtra, err := json.Marshal(extraResources)
		if err != nil {
			panic(fmt.Sprintf("marshal node extra resources: %v", err))
		}
		annotations["kueue-optimizer.gke.io/node-extra-resources"] = string(rawExtra)
	} else {
		delete(annotations, "kueue-optimizer.gke.io/node-extra-resources")
	}
	node.Annotations = annotations

	if node.Spec.PodCIDR == "" {
		blk := nodeIdx / 256
		octet2 := 100 + blk
		if blk >= 156 {
			octet2 = (blk - 156) % 100
		}
		octet3 := nodeIdx % 256
		cidr := fmt.Sprintf("10.%d.%d.0/24", octet2, octet3)
		node.Spec.PodCIDR = cidr
		node.Spec.PodCIDRs = []string{cidr}
	}

	nodeInfo := node.Status.NodeInfo
	if nodeInfo == (corev1.NodeSystemInfo{}) {
		nodeInfo = corev1.NodeSystemInfo{
			Architecture:     "amd64",
			KubeProxyVersion: "fake",
			KubeletVersion:   "fake",
			OperatingSystem:  "linux",
		}
	}
	node.TypeMeta = metav1.TypeMeta{APIVersion: "v1", Kind: "Node"}
	node.Status = corev1.NodeStatus{
		Allocatable: alloc,
		Capacity:    capMap,
		NodeInfo:    nodeInfo,
	}
	return node
}
