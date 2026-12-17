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
	"sort"
	"strings"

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
		"kueue.x-k8s.io/workload":           true,
		"kueue.x-k8s.io/cluster-queue-name": true,
		"kueue.x-k8s.io/local-queue-name":   true,
		"kueue.x-k8s.io/podset":             true,
	}

	MultiKueueWorkloadMetaKeys = []string{
		"kueue.x-k8s.io/prebuilt-workload-name",
		"kueue.x-k8s.io/multikueue-origin",
	}

	standalonePodKeepLabels = map[string]bool{
		"kueue.x-k8s.io/queue-name":     true,
		"kueue.x-k8s.io/priority-class": true,
	}
)

func overheadRuntimeClassName(overhead map[string]any) string {
	norm := make(map[string]string, len(overhead))
	for k, v := range overhead {
		norm[k] = asString(v)
	}
	raw, _ := json.Marshal(norm)
	sum := sha256.Sum256(raw)
	return "kueue-optimizer-overhead-" + hex.EncodeToString(sum[:])[:8]
}

func requireEventEpoch(ev map[string]any, sourceFile string, eventIndex int) (float64, error) {
	rawTS := strings.TrimSpace(asString(ev["timestamp"]))
	if rawTS == "" {
		return 0, fmt.Errorf("%s event #%d: missing required 'timestamp' field.", sourceFile, eventIndex)
	}
	ep, ok, err := schema.ParseRFC3339Epoch(rawTS, true)
	if err != nil {
		return 0, fmt.Errorf("%s event #%d: invalid RFC3339 timestamp %q: %w", sourceFile, eventIndex, rawTS, err)
	}
	if !ok {
		return 0, fmt.Errorf("%s event #%d: invalid RFC3339 timestamp %q.", sourceFile, eventIndex, rawTS)
	}
	return ep, nil
}

func parseOptionalEventEpoch(rawTS any, sourceFile string, eventIndex int, fieldName string) (*float64, error) {
	if rawTS == nil {
		return nil, nil
	}
	s := strings.TrimSpace(asString(rawTS))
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
func ValidateWorkflowEvents(workflowEvents []map[string]any, wfFile string) error {
	for idx, ev := range workflowEvents {
		evType := asString(ev["eventType"])
		if !schema.ContractEventTypes[evType] {
			return fmt.Errorf(
				"%s event #%d: disallowed workflow eventType %q; allowed: %v.",
				wfFile, idx, evType, sortedMapKeys(schema.ContractEventTypes),
			)
		}
		if rawState, has := ev["workloadState"]; has && rawState != nil && asString(rawState) != "" {
			wlState := asString(rawState)
			if !schema.ContractWorkloadStates[wlState] {
				return fmt.Errorf(
					"%s event #%d: disallowed workflow workloadState %q; allowed: %v.",
					wfFile, idx, wlState, sortedMapKeys(schema.ContractWorkloadStates),
				)
			}
		}
		pl := asMap(ev["payload"])
		if pl == nil {
			return fmt.Errorf("%s event #%d: missing or non-object 'payload'.", wfFile, idx)
		}
		kind := asString(pl["objectKind"])
		if !AllowedWorkflowKinds[kind] {
			return fmt.Errorf(
				"%s event #%d: disallowed workflow objectKind %q; allowed kinds: %v.",
				wfFile, idx, kind, sortedMapKeys(AllowedWorkflowKinds),
			)
		}
		wfName, err := schema.ValidateDNSSubdomain(asString(pl["name"]), fmt.Sprintf("%s event #%d payload.name", wfFile, idx))
		if err != nil {
			return err
		}
		rawNS := asString(pl["namespace"])
		if rawNS == "" {
			rawNS = "default"
		}
		wfOrigNS, err := schema.ValidateDNSLabel(rawNS, fmt.Sprintf("%s event #%d payload.namespace", wfFile, idx))
		if err != nil {
			return err
		}
		wfLQ := asString(pl["localQueueName"])
		if wfLQ != "" {
			if _, err := schema.ValidateDNSSubdomain(wfLQ, fmt.Sprintf("%s event #%d payload.localQueueName", wfFile, idx)); err != nil {
				return err
			}
		}
		if _, err := parseOptionalEventEpoch(pl["creationTime"], wfFile, idx, "payload.creationTime"); err != nil {
			return err
		}

		rawObjVal, hasObj := pl["object"]
		if evType != "Deleted" || (hasObj && rawObjVal != nil) {
			rawObj := asMap(rawObjVal)
			if rawObj == nil {
				return fmt.Errorf("%s event #%d: missing or non-object 'payload.object'.", wfFile, idx)
			}
			objAPIVer := asString(rawObj["apiVersion"])
			objKind := asString(rawObj["kind"])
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
			if metaVal, hasMeta := rawObj["metadata"]; hasMeta && metaVal != nil && asMap(metaVal) == nil {
				return fmt.Errorf("%s event #%d: 'payload.object.metadata' must be a JSON object.", wfFile, idx)
			}
			if specVal, hasSpec := rawObj["spec"]; hasSpec && specVal != nil && asMap(specVal) == nil {
				return fmt.Errorf("%s event #%d: 'payload.object.spec' must be a JSON object.", wfFile, idx)
			}
			metaDict := asMap(rawObj["metadata"])
			if metaDict != nil {
				if rawMN := asString(metaDict["name"]); rawMN != "" {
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
				if rawMNS := asString(metaDict["namespace"]); rawMNS != "" {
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

func cleanMetadata(meta map[string]any, keepAnnotations, copyMeta bool) map[string]any {
	var cleaned map[string]any
	if copyMeta {
		cleaned = deepCopyMap(meta)
	} else if meta != nil {
		cleaned = copyStringAnyMap(meta)
	}
	if cleaned == nil {
		cleaned = map[string]any{}
	}
	for _, k := range ServerMetadataFields {
		delete(cleaned, k)
	}
	if !keepAnnotations {
		delete(cleaned, "annotations")
	}
	return cleaned
}

// ExtractNodeReadyStatus returns the Node's Ready condition status ("True", "False", "Unknown") or "".
func ExtractNodeReadyStatus(nodeObj map[string]any) string {
	st := asMap(nodeObj["status"])
	if st == nil {
		return ""
	}
	for _, item := range asSlice(st["conditions"]) {
		cond := asMap(item)
		if cond != nil && asString(cond["type"]) == "Ready" {
			if status := asString(cond["status"]); status != "" {
				return status
			}
		}
	}
	return ""
}

// IsNodePayloadUnhealthy returns (isNotReady, hasNoExecuteTaint) for a Node object.
func IsNodePayloadUnhealthy(nodeObj map[string]any) (bool, bool) {
	readySt := ExtractNodeReadyStatus(nodeObj)
	ann := asMap(asMap(nodeObj["metadata"])["annotations"])
	explicitFailed := strings.ToLower(asString(ann["kueue-optimizer.gke.io/node-failed"])) == "true"
	isNotReady := explicitFailed || readySt == "False" || readySt == "Unknown"
	hasNoExec := false
	for _, item := range asSlice(asMap(nodeObj["spec"])["taints"]) {
		t := asMap(item)
		if t != nil && asString(t["effect"]) == "NoExecute" {
			hasNoExec = true
			break
		}
	}
	return isNotReady, hasNoExec
}

// PrepareNodeManifest prepares a scraped v1/Node manifest so KWOK initializes it with exact scraped capacity.
func PrepareNodeManifest(nodeObj map[string]any, nodeIdx int) map[string]any {
	node := deepCopyMap(nodeObj)
	if node == nil {
		node = map[string]any{}
	}
	meta := cleanMetadata(asMap(node["metadata"]), true, false)
	name := asString(meta["name"])
	if name == "" {
		name = fmt.Sprintf("kwok-node-%d", nodeIdx)
	}
	meta["name"] = name

	labels := copyStringAnyMap(asMap(meta["labels"]))
	setDefault := func(k, v string) {
		if _, ok := labels[k]; !ok {
			labels[k] = v
		}
	}
	setDefault("type", "kwok")
	hostnameLabel := name
	if len(hostnameLabel) > 63 {
		hostnameLabel = schema.SanitizeK8sName(name, 63)
	}
	setDefault("kubernetes.io/hostname", hostnameLabel)
	setDefault("kubernetes.io/os", "linux")
	setDefault("kubernetes.io/arch", "amd64")
	setDefault("kubernetes.io/role", "agent")
	setDefault("node-role.kubernetes.io/agent", "")
	meta["labels"] = labels

	st := asMap(node["status"])
	var alloc map[string]any
	if st != nil && len(asMap(st["allocatable"])) > 0 {
		alloc = copyStringAnyMap(asMap(st["allocatable"]))
	} else if st != nil && len(asMap(st["capacity"])) > 0 {
		alloc = copyStringAnyMap(asMap(st["capacity"]))
	} else {
		alloc = map[string]any{"cpu": "4", "memory": "16Gi", "pods": "110"}
	}
	var capMap map[string]any
	if st != nil && len(asMap(st["capacity"])) > 0 {
		capMap = copyStringAnyMap(asMap(st["capacity"]))
	} else {
		capMap = copyStringAnyMap(alloc)
	}

	isNotReady, _ := IsNodePayloadUnhealthy(node)

	annotations := copyStringAnyMap(asMap(meta["annotations"]))
	annotations["kwok.x-k8s.io/node"] = "fake"
	annotations["node.alpha.kubernetes.io/ttl"] = "0"
	if isNotReady {
		annotations["kueue-optimizer.gke.io/node-failed"] = "true"
	} else {
		delete(annotations, "kueue-optimizer.gke.io/node-failed")
	}
	for _, pair := range [][2]string{
		{"cpu", "kueue-optimizer.gke.io/node-cpu"},
		{"memory", "kueue-optimizer.gke.io/node-memory"},
		{"pods", "kueue-optimizer.gke.io/node-pods"},
	} {
		if v, ok := alloc[pair[0]]; ok {
			annotations[pair[1]] = asString(v)
		} else {
			delete(annotations, pair[1])
		}
	}

	type accelCandidate struct {
		priority int
		key      string
		val      any
	}
	var accelCandidates []accelCandidate
	for rKey, rVal := range alloc {
		if rKey == "cpu" || rKey == "memory" || rKey == "pods" || rKey == "ephemeral-storage" || strings.HasPrefix(rKey, "hugepages-") {
			continue
		}
		if schema.ParseK8sQuantity(rVal, rKey) <= 0 {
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
		annotations["kueue-optimizer.gke.io/node-accel-count"] = asString(accelCandidates[0].val)
	} else {
		delete(annotations, "kueue-optimizer.gke.io/node-accel-resource")
		delete(annotations, "kueue-optimizer.gke.io/node-accel-count")
	}

	extraResources := map[string]string{}
	for _, rKey := range sortedMapKeys(alloc) {
		if rKey == "cpu" || rKey == "memory" || rKey == "pods" || rKey == chosenAccelKey {
			continue
		}
		if schema.ParseK8sQuantity(alloc[rKey], rKey) <= 0 {
			continue
		}
		extraResources[rKey] = asString(alloc[rKey])
	}
	if len(extraResources) > 0 {
		rawExtra, _ := json.Marshal(extraResources)
		annotations["kueue-optimizer.gke.io/node-extra-resources"] = string(rawExtra)
	} else {
		delete(annotations, "kueue-optimizer.gke.io/node-extra-resources")
	}
	meta["annotations"] = annotations

	spec := copyStringAnyMap(asMap(node["spec"]))
	if asString(spec["podCIDR"]) == "" {
		blk := nodeIdx / 256
		octet2 := 100 + blk
		if blk >= 156 {
			octet2 = (blk - 156) % 100
		}
		octet3 := nodeIdx % 256
		cidr := fmt.Sprintf("10.%d.%d.0/24", octet2, octet3)
		spec["podCIDR"] = cidr
		spec["podCIDRs"] = []any{cidr}
	}

	var nodeInfo any
	if st != nil && st["nodeInfo"] != nil {
		nodeInfo = st["nodeInfo"]
	} else {
		nodeInfo = map[string]any{
			"architecture":     "amd64",
			"kubeProxyVersion": "fake",
			"kubeletVersion":   "fake",
			"operatingSystem":  "linux",
		}
	}
	return map[string]any{
		"apiVersion": "v1",
		"kind":       "Node",
		"metadata":   meta,
		"spec":       spec,
		"status": map[string]any{
			"allocatable": alloc,
			"capacity":    capMap,
			"nodeInfo":    nodeInfo,
		},
	}
}
