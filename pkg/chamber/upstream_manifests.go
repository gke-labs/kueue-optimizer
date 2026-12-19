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
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"

	"go.yaml.in/yaml/v3"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

const (
	nodeFailedSelectorKey = `.metadata.annotations["kueue-optimizer.gke.io/node-failed"]`
	initialPodLabelKey    = "kueue-optimizer.gke.io/initial-pod"
)

var yamlDocSepLineRe = regexp.MustCompile(`(?m)^---[ \t]*(?:\r?\n|$)`)

// StripDescriptions recursively removes OpenAPI string "description" annotations from CRD
// schema objects (while preserving schema fields literally named "description" inside
// "properties" maps, such as WorkloadPriorityClass.description) so CRD ConfigMaps stay
// well under Kubernetes size limits.
func StripDescriptions(obj any) {
	stripDescriptions(obj, false)
}

type yamlLabelSelectorReq struct {
	Key      string   `yaml:"key"`
	Operator string   `yaml:"operator"`
	Values   []string `yaml:"values"`
}

func stripDescriptions(obj any, inProperties bool) {
	switch tv := obj.(type) {
	case *unstructured.Unstructured:
		if tv != nil {
			stripDescriptions(tv.Object, inProperties)
		}
	case []*unstructured.Unstructured:
		for _, item := range tv {
			stripDescriptions(item, false)
		}
	case map[string]any:
		if !inProperties {
			if _, isStr := tv["description"].(string); isStr {
				delete(tv, "description")
			}
		}
		for k, v := range tv {
			stripDescriptions(v, k == "properties" && !inProperties)
		}
	case []any:
		for _, item := range tv {
			stripDescriptions(item, false)
		}
	case []map[string]any:
		for _, item := range tv {
			stripDescriptions(item, false)
		}
	}
}

// RewriteWebhookClientConfig sets caBundle and service.port inside a webhook clientConfig.
func RewriteWebhookClientConfig(whCfg map[string]any, caBundle string, port int) {
	if port <= 0 {
		port = 9443
	}
	whCfg["caBundle"] = caBundle
	schema.EnsureMap(whCfg, "service")["port"] = port
}

// RewriteExternalNameService converts a cluster-internal Service into an ExternalName Service.
func RewriteExternalNameService(doc *unstructured.Unstructured, externalName string) {
	if doc == nil {
		return
	}
	if doc.Object == nil {
		doc.Object = map[string]any{}
	}
	unstructured.RemoveNestedField(doc.Object, "spec", "ports")
	unstructured.RemoveNestedField(doc.Object, "spec", "selector")
	_ = unstructured.SetNestedField(doc.Object, string(corev1.ServiceTypeExternalName), "spec", "type")
	_ = unstructured.SetNestedField(doc.Object, externalName, "spec", "externalName")
}

// SetNamespace updates the target namespace across Kustomize manifests and optional Prometheus scrape interval.
func SetNamespace(deployDir, namespace, scrapeInterval string) error {
	ns, err := schema.ValidateDNSLabel(namespace, "namespace")
	if err != nil {
		return err
	}
	if err := PatchNamespaceManifest(filepath.Join(deployDir, "base", "namespace.yaml"), ns); err != nil {
		return err
	}
	relKusts := []string{
		filepath.Join("base", "kustomization.yaml"),
		filepath.Join("overlays", "with-sample-queues", "kustomization.yaml"),
		"kustomization.yaml",
	}
	for _, rel := range relKusts {
		if err := PatchKustomizationNamespace(filepath.Join(deployDir, rel), ns); err != nil {
			return err
		}
	}
	if strings.TrimSpace(scrapeInterval) != "" {
		if err := PatchPrometheusScrapeInterval(filepath.Join(deployDir, "base", "config", "prometheus.yaml"), scrapeInterval); err != nil {
			return err
		}
	}
	return nil
}

// PatchKWOKConfig applies high-throughput KWOK controller parallelism and minimal-CRD settings
// in place and prepends ApacheYAMLHeader.
func PatchKWOKConfig(configPath string) error {
	return mutateYAMLMappingFile(configPath, ApacheYAMLHeader, func(root *yaml.Node) error {
		opts := mappingEnsureMap(root, "options")
		mappingSet(opts, "enableDebuggingHandlers", scalarBoolNode(false))
		mappingSet(opts, "nodeLeaseParallelism", scalarIntNode(32))
		mappingSet(opts, "podPlayStageParallelism", scalarIntNode(256))
		mappingSet(opts, "nodePlayStageParallelism", scalarIntNode(32))
		mappingSet(opts, "podsOnNodeSyncParallelism", scalarIntNode(64))
		crdsNode, err := encodeValueToNode([]string{"Stage"})
		if err != nil {
			return err
		}
		mappingSet(opts, "enableCRDs", crdsNode)
		return nil
	})
}

// RenderKWOKNodes renders 0..256 simulated KWOK Node YAML manifests with ApacheYAMLHeader.
func RenderKWOKNodes(nodeCount, nodeCPU, nodeMemoryGB int) (string, error) {
	if nodeCount < 0 || nodeCount > 256 {
		return "", fmt.Errorf("node_count must be between 0 and 256 (got %d)", nodeCount)
	}
	if nodeCPU <= 0 {
		return "", fmt.Errorf("node_cpu must be > 0 (got %d)", nodeCPU)
	}
	if nodeMemoryGB <= 0 {
		return "", fmt.Errorf("node_memory_gb must be > 0 (got %d)", nodeMemoryGB)
	}
	if nodeCount == 0 {
		return ApacheYAMLHeader, nil
	}

	nodes := make([]*corev1.Node, 0, nodeCount)
	for i := 0; i < nodeCount; i++ {
		name := fmt.Sprintf("kwok-node-%d", i)
		cidr := fmt.Sprintf("10.244.%d.0/24", i)
		resources := corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse(strconv.Itoa(nodeCPU)),
			corev1.ResourceMemory: resource.MustParse(fmt.Sprintf("%dGi", nodeMemoryGB)),
			corev1.ResourcePods:   resource.MustParse("110"),
		}
		nodes = append(nodes, &corev1.Node{
			TypeMeta: metav1.TypeMeta{
				APIVersion: corev1.SchemeGroupVersion.String(),
				Kind:       "Node",
			},
			ObjectMeta: metav1.ObjectMeta{
				Name: name,
				Annotations: map[string]string{
					"kwok.x-k8s.io/node":           "fake",
					"node.alpha.kubernetes.io/ttl": "0",
				},
				Labels: map[string]string{
					"beta.kubernetes.io/arch":       "amd64",
					"beta.kubernetes.io/os":         "linux",
					"kubernetes.io/arch":            "amd64",
					"kubernetes.io/hostname":        name,
					"kubernetes.io/os":              "linux",
					"kubernetes.io/role":            "agent",
					"node-role.kubernetes.io/agent": "",
					"type":                          "kwok",
				},
			},
			Spec: corev1.NodeSpec{
				PodCIDR:  cidr,
				PodCIDRs: []string{cidr},
			},
			Status: corev1.NodeStatus{
				Allocatable: resources.DeepCopy(),
				Capacity:    resources,
				NodeInfo: corev1.NodeSystemInfo{
					Architecture:     "amd64",
					KubeProxyVersion: "fake",
					KubeletVersion:   "fake",
					OperatingSystem:  "linux",
				},
			},
		})
	}
	rendered, err := nodesToPrettyYAML(nodes)
	if err != nil {
		return "", err
	}
	return ApacheYAMLHeader + rendered, nil
}

func isHeartbeatStageDoc(doc *unstructured.Unstructured) bool {
	return doc != nil && doc.GetKind() == "Stage" && doc.GetName() == "node-heartbeat-with-lease"
}

// PatchKWOKHeartbeatStageDocs parses upstream KWOK heartbeat Stage YAML and injects
// NotIn ["true"] selector on .metadata.annotations["kueue-optimizer.gke.io/node-failed"].
func PatchKWOKHeartbeatStageDocs(rawYAML string) ([]*yaml.Node, bool, error) {
	docs, err := decodeYAMLNodeDocs(rawYAML)
	if err != nil {
		return nil, false, err
	}
	foundHB := false
	for _, doc := range docs {
		root := unwrapDocNode(doc)
		if root == nil || root.Kind != yaml.MappingNode {
			continue
		}
		kNode, kIdx := mappingGet(root, "kind")
		metaNode, mIdx := mappingGet(root, "metadata")
		if kIdx < 0 || kNode.Value != "Stage" || mIdx < 0 || metaNode.Kind != yaml.MappingNode {
			continue
		}
		nNode, nIdx := mappingGet(metaNode, "name")
		if nIdx < 0 || nNode.Value != "node-heartbeat-with-lease" {
			continue
		}
		foundHB = true
		specNode := mappingEnsureMap(root, "spec")
		selNode := mappingEnsureMap(specNode, "selector")
		exprsNode := mappingEnsureSeq(selNode, "matchExpressions")
		alreadyPresent := false
		for _, item := range exprsNode.Content {
			if item.Kind != yaml.MappingNode {
				continue
			}
			ek, ekIdx := mappingGet(item, "key")
			eo, eoIdx := mappingGet(item, "operator")
			ev, evIdx := mappingGet(item, "values")
			if ekIdx >= 0 && ek.Value == nodeFailedSelectorKey && eoIdx >= 0 && eo.Value == "NotIn" && evIdx >= 0 && ev.Kind == yaml.SequenceNode {
				for _, valItem := range ev.Content {
					if valItem.Value == "true" {
						alreadyPresent = true
						break
					}
				}
			}
		}
		if !alreadyPresent {
			entry, encErr := encodeValueToNode(yamlLabelSelectorReq{
				Key:      nodeFailedSelectorKey,
				Operator: string(metav1.LabelSelectorOpNotIn),
				Values:   []string{"true"},
			})
			if encErr != nil {
				return nil, false, encErr
			}
			exprsNode.Content = append(exprsNode.Content, entry)
		}
	}
	return docs, foundHB, nil
}

// UpdateKWOKHeartbeat replaces only Stage/node-heartbeat-with-lease in kwok-stages.yaml,
// preserving all custom stages and comments, and renders multiline strings with literal '|' scalars.
func UpdateKWOKHeartbeat(stagesPath, upstreamHeartbeatYAML string) error {
	hbDocs, foundHB, err := PatchKWOKHeartbeatStageDocs(upstreamHeartbeatYAML)
	if err != nil {
		return fmt.Errorf("parse upstream heartbeat YAML: %w", err)
	}
	if !foundHB {
		return fmt.Errorf("no Stage/node-heartbeat-with-lease document found in upstream heartbeat YAML")
	}

	renderedHBChunks := make([]string, 0, len(hbDocs))
	for _, d := range hbDocs {
		s, eErr := encodeYAMLNodeDocs([]*yaml.Node{d})
		if eErr != nil {
			return fmt.Errorf("encode heartbeat stage: %w", eErr)
		}
		renderedHBChunks = append(renderedHBChunks, strings.TrimRight(s, "\n"))
	}

	rawBytes, err := os.ReadFile(stagesPath)
	if err != nil {
		return fmt.Errorf("read %q: %w", stagesPath, err)
	}
	rawChunks := yamlDocSepLineRe.Split(string(rawBytes), -1)

	var outChunks []string
	replaced := false
	for idx, chunk := range rawChunks {
		docs, _ := schema.ParseYAMLUnstructured(chunk)
		if len(docs) == 1 && isHeartbeatStageDoc(docs[0]) {
			if !replaced {
				prefix := LeadingYAMLHeader(chunk)
				first := renderedHBChunks[0]
				if prefix != "" {
					first = prefix + first
				}
				outChunks = append(outChunks, first)
				outChunks = append(outChunks, renderedHBChunks[1:]...)
				replaced = true
			}
			continue
		}
		stripped := strings.Trim(chunk, "\r\n")
		if stripped == "" && idx == 0 && len(rawChunks) > 1 {
			continue
		}
		if stripped != "" {
			outChunks = append(outChunks, strings.TrimRight(chunk, "\r\n"))
		}
	}

	if !replaced {
		insertIdx := len(outChunks)
		for i, chunk := range outChunks {
			docs, _ := schema.ParseYAMLUnstructured(chunk)
			if len(docs) == 1 && docs[0].GetKind() == "Stage" && docs[0].GetName() == "node-initialize" {
				insertIdx = i + 1
				break
			}
		}
		head := append([]string(nil), outChunks[:insertIdx]...)
		tail := outChunks[insertIdx:]
		outChunks = append(head, renderedHBChunks...)
		outChunks = append(outChunks, tail...)
	}

	return os.WriteFile(stagesPath, []byte(strings.Join(outChunks, "\n---\n")+"\n"), 0o644)
}
