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
	"encoding/json"
	"fmt"
	"os"

	"go.yaml.in/yaml/v3"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func transformCRD(doc map[string]any, caBundle string) {
	if anns := schema.MetaAnnotations(doc); anns != nil {
		delete(anns, "cert-manager.io/inject-ca-from")
	}
	spec := schema.AsMap(doc["spec"])
	if spec == nil {
		return
	}
	if conv := schema.AsMap(spec["conversion"]); conv != nil && schema.AsString(conv["strategy"]) == "Webhook" {
		wh := schema.EnsureMap(conv, "webhook")
		RewriteWebhookClientConfig(schema.EnsureMap(wh, "clientConfig"), caBundle, 9443)
	}
	StripDescriptions(spec["versions"])
}

func transformWebhookConfiguration(doc map[string]any, caBundle string, addInitialPodSelector bool) {
	kind := schema.AsString(doc["kind"])
	if anns := schema.MetaAnnotations(doc); anns != nil {
		delete(anns, "cert-manager.io/inject-ca-from")
	}
	for _, wh := range schema.SliceOfMaps(doc["webhooks"]) {
		RewriteWebhookClientConfig(schema.EnsureMap(wh, "clientConfig"), caBundle, 9443)
		if addInitialPodSelector && kind == "MutatingWebhookConfiguration" && schema.AsString(wh["name"]) == "mpod.kb.io" {
			objSel := schema.EnsureMap(wh, "objectSelector")
			exprs := schema.AsSlice(objSel["matchExpressions"])
			hasExcl := false
			for _, ex := range schema.SliceOfMaps(exprs) {
				if schema.AsString(ex["key"]) == initialPodLabelKey && schema.AsString(ex["operator"]) == "NotIn" {
					hasExcl = true
					break
				}
			}
			if !hasExcl {
				objSel["matchExpressions"] = append(exprs, map[string]any{
					"key":      initialPodLabelKey,
					"operator": "NotIn",
					"values":   []any{"true"},
				})
			}
		}
	}
}

func readUpstreamManifestDocs(path, label string) ([]map[string]any, error) {
	rawBytes, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read raw %s manifest %q: %w", label, path, err)
	}
	docs, err := parseYAMLDocsStrict(string(rawBytes))
	if err != nil {
		return nil, fmt.Errorf("parse raw %s manifest %q: %w", label, path, err)
	}
	return docs, nil
}

func transformManagerConfigCM(doc map[string]any, cmName string, mutate func(cfgNode *yaml.Node)) (string, error) {
	rawCfg := schema.AsString(schema.AsMap(doc["data"])["controller_manager_config.yaml"])
	cfgDocs, err := decodeYAMLNodeDocs(rawCfg)
	if err != nil {
		return "", fmt.Errorf("parse %s YAML: %w", cmName, err)
	}
	var cfgNode *yaml.Node
	if len(cfgDocs) > 0 && unwrapDocNode(cfgDocs[0]).Kind == yaml.MappingNode {
		cfgNode = unwrapDocNode(cfgDocs[0])
	} else {
		cfgNode = &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
		cfgDocs = []*yaml.Node{{Kind: yaml.DocumentNode, Content: []*yaml.Node{cfgNode}}}
	}
	mutate(cfgNode)
	body, err := encodeYAMLNodeDocs(cfgDocs)
	if err != nil {
		return "", fmt.Errorf("encode %s: %w", cmName, err)
	}
	return ApacheYAMLHeader + body, nil
}

func writeYAMLDocsFile(path string, docs []map[string]any, label string) error {
	rawYAML, err := DumpYAMLDocs(docs)
	if err != nil {
		return fmt.Errorf("encode %s: %w", label, err)
	}
	if err := os.WriteFile(path, []byte(rawYAML), 0o644); err != nil {
		return fmt.Errorf("write %q: %w", path, err)
	}
	return nil
}

func writeJSONFile(path string, payload any, label string) error {
	rawJSON, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal %s: %w", label, err)
	}
	rawJSON = append(rawJSON, '\n')
	if err := os.WriteFile(path, rawJSON, 0o644); err != nil {
		return fmt.Errorf("write %q: %w", path, err)
	}
	return nil
}

func kueueMetricsReaderRBACDocs() []map[string]any {
	return []map[string]any{
		{
			"apiVersion": "rbac.authorization.k8s.io/v1",
			"kind":       "ClusterRole",
			"metadata": map[string]any{
				"labels": map[string]any{
					"app.kubernetes.io/component": "metrics-reader",
					"app.kubernetes.io/name":      "kueue",
					"app.kubernetes.io/part-of":   "kueue-optimizer",
				},
				"name": "kueue-metrics-reader",
			},
			"rules": []any{
				map[string]any{
					"nonResourceURLs": []any{"/metrics"},
					"verbs":           []any{"get"},
				},
			},
		},
		{
			"apiVersion": "rbac.authorization.k8s.io/v1",
			"kind":       "ClusterRoleBinding",
			"metadata": map[string]any{
				"labels": map[string]any{
					"app.kubernetes.io/component": "metrics-reader",
					"app.kubernetes.io/name":      "kueue",
					"app.kubernetes.io/part-of":   "kueue-optimizer",
				},
				"name": "kueue-metrics-reader-binding",
			},
			"roleRef": map[string]any{
				"apiGroup": "rbac.authorization.k8s.io",
				"kind":     "ClusterRole",
				"name":     "kueue-metrics-reader",
			},
			"subjects": []any{
				map[string]any{
					"apiGroup": "rbac.authorization.k8s.io",
					"kind":     "User",
					"name":     "kwok-metrics-reader",
				},
			},
		},
	}
}

// TransformKueueOptions configures TransformKueue.
type TransformKueueOptions struct {
	RawManifestPath     string
	CABundle            string
	ExternalName        string
	OutConfigPath       string
	OutCRDsPath         string
	OutWorkloadsCRDPath string
	OutBootstrapPath    string
}

// TransformKueue splits and transforms upstream Kueue `kustomize config/default` output into
// chamber config, CRDs, workloads CRD JSON, and bootstrap manifests.
func TransformKueue(opts TransformKueueOptions) error {
	docs, err := readUpstreamManifestDocs(opts.RawManifestPath, "Kueue")
	if err != nil {
		return err
	}

	var otherCRDs []map[string]any
	var workloadsCRD map[string]any
	var bootstrapDocs []map[string]any
	var managerConfigStr string

	for _, doc := range docs {
		kind := schema.AsString(doc["kind"])
		apiVersion := schema.AsString(doc["apiVersion"])
		name := schema.MetaName(doc)

		switch {
		case kind == "ConfigMap" && name == "kueue-manager-config":
			managerConfigStr, err = transformManagerConfigCM(doc, "kueue-manager-config", func(cfgNode *yaml.Node) {
				mappingSet(cfgNode, "namespace", scalarStrNode("kueue-system"))
				mappingSet(mappingEnsureMap(cfgNode, "metrics"), "enableClusterQueueResources", scalarBoolNode(true))
				mappingSet(mappingEnsureMap(cfgNode, "leaderElection"), "leaderElect", scalarBoolNode(false))
				mappingSet(mappingEnsureMap(cfgNode, "internalCertManagement"), "enable", scalarBoolNode(false))
				fsStrats, _ := encodeValueToNode([]string{"LessThanOrEqualToFinalShare", "LessThanInitialShare"})
				mappingSet(mappingEnsureMap(cfgNode, "fairSharing"), "preemptionStrategies", fsStrats)
				gkConc := mappingEnsureMap(mappingEnsureMap(cfgNode, "controller"), "groupKindConcurrency")
				for _, gk := range []string{"Job.batch", "Pod", "Workload.kueue.x-k8s.io", "JobSet.jobset.x-k8s.io"} {
					mappingSet(gkConc, gk, scalarIntNode(20))
				}
				ccNode, _ := encodeValueToNode(map[string]any{"qps": 1000, "burst": 2000})
				mappingSet(cfgNode, "clientConnection", ccNode)
				nsSelNode, _ := encodeValueToNode(map[string]any{
					"matchExpressions": []any{
						map[string]any{
							"key":      "kubernetes.io/metadata.name",
							"operator": "NotIn",
							"values":   []any{"kube-system", "kueue-system", "infra-pods"},
						},
						map[string]any{
							"key":      "kueue.x-k8s.io/exclude",
							"operator": "NotIn",
							"values":   []any{"true"},
						},
					},
				})
				mappingSet(cfgNode, "managedJobsNamespaceSelector", nsSelNode)
			})
			if err != nil {
				return err
			}

		case kind == "CustomResourceDefinition" && apiVersion == "apiextensions.k8s.io/v1":
			transformCRD(doc, opts.CABundle)
			if name == "workloads.kueue.x-k8s.io" {
				workloadsCRD = doc
			} else {
				otherCRDs = append(otherCRDs, doc)
			}

		case kind == "Namespace" && apiVersion == "v1":
			bootstrapDocs = append(bootstrapDocs, doc)

		case kind == "Service" && apiVersion == "v1":
			RewriteExternalNameService(doc, opts.ExternalName)
			bootstrapDocs = append(bootstrapDocs, doc)

		case kind == "APIService" && apiVersion == "apiregistration.k8s.io/v1":
			if anns := schema.MetaAnnotations(doc); anns != nil {
				delete(anns, "cert-manager.io/inject-ca-from")
			}
			spec := schema.EnsureMap(doc, "spec")
			delete(spec, "insecureSkipTLSVerify")
			if opts.CABundle != "" {
				spec["caBundle"] = opts.CABundle
			}
			port := 9443
			if schema.AsString(spec["group"]) == "visibility.kueue.x-k8s.io" {
				port = 8082
			}
			schema.EnsureMap(spec, "service")["port"] = port
			bootstrapDocs = append(bootstrapDocs, doc)

		case (kind == "MutatingWebhookConfiguration" || kind == "ValidatingWebhookConfiguration") && apiVersion == "admissionregistration.k8s.io/v1":
			transformWebhookConfiguration(doc, opts.CABundle, true)
			bootstrapDocs = append(bootstrapDocs, doc)
		}
	}

	if managerConfigStr == "" {
		return fmt.Errorf("kueue-manager-config ConfigMap not found in kustomize output")
	}
	if workloadsCRD == nil {
		return fmt.Errorf("workloads.kueue.x-k8s.io CRD not found in kustomize output")
	}

	bootstrapDocs = append(bootstrapDocs, kueueMetricsReaderRBACDocs()...)

	if err := os.WriteFile(opts.OutConfigPath, []byte(managerConfigStr), 0o644); err != nil {
		return fmt.Errorf("write %q: %w", opts.OutConfigPath, err)
	}
	if err := writeYAMLDocsFile(opts.OutCRDsPath, otherCRDs, "Kueue CRDs"); err != nil {
		return err
	}
	if err := writeJSONFile(opts.OutWorkloadsCRDPath, workloadsCRD, "workloads CRD JSON"); err != nil {
		return err
	}
	return writeYAMLDocsFile(opts.OutBootstrapPath, bootstrapDocs, "Kueue bootstrap YAML")
}

// TransformJobSetOptions configures TransformJobSet.
type TransformJobSetOptions struct {
	RawManifestPath  string
	CABundle         string
	ExternalName     string
	OutConfigPath    string
	OutCRDsPath      string
	OutBootstrapPath string
}

// TransformJobSet splits and transforms upstream JobSet `kustomize config/default` output into
// chamber config, compact CRD JSON (single CRD or v1 List), and bootstrap manifests.
func TransformJobSet(opts TransformJobSetOptions) error {
	docs, err := readUpstreamManifestDocs(opts.RawManifestPath, "JobSet")
	if err != nil {
		return err
	}

	var jobsetCRDs []map[string]any
	var bootstrapDocs []map[string]any
	var managerConfigStr string
	hasJobSetsCRD := false

	for _, doc := range docs {
		kind := schema.AsString(doc["kind"])
		apiVersion := schema.AsString(doc["apiVersion"])
		name := schema.MetaName(doc)

		switch {
		case kind == "ConfigMap" && name == "jobset-manager-config":
			managerConfigStr, err = transformManagerConfigCM(doc, "jobset-manager-config", func(cfgNode *yaml.Node) {
				mappingSet(mappingEnsureMap(cfgNode, "health"), "healthProbeBindAddress", scalarStrNode(":8081"))
				mappingSet(mappingEnsureMap(cfgNode, "metrics"), "bindAddress", scalarStrNode(":8443"))
				mappingSet(mappingEnsureMap(cfgNode, "webhook"), "port", scalarIntNode(9443))
				leNode := mappingEnsureMap(cfgNode, "leaderElection")
				mappingSet(leNode, "leaderElect", scalarBoolNode(false))
				if _, hasRN := mappingGet(leNode, "resourceName"); hasRN < 0 {
					mappingSet(leNode, "resourceName", scalarStrNode("6d4f6a47.jobset.x-k8s.io"))
				}
				ccNode, _ := encodeValueToNode(map[string]any{"qps": 1000, "burst": 2000})
				mappingSet(cfgNode, "clientConnection", ccNode)
				mappingSet(mappingEnsureMap(cfgNode, "internalCertManagement"), "enable", scalarBoolNode(false))
			})
			if err != nil {
				return err
			}

		case kind == "CustomResourceDefinition" && apiVersion == "apiextensions.k8s.io/v1":
			transformCRD(doc, opts.CABundle)
			jobsetCRDs = append(jobsetCRDs, doc)
			if name == "jobsets.jobset.x-k8s.io" {
				hasJobSetsCRD = true
			}

		case kind == "Namespace" && apiVersion == "v1":
			bootstrapDocs = append(bootstrapDocs, doc)

		case kind == "Service" && apiVersion == "v1":
			RewriteExternalNameService(doc, opts.ExternalName)
			bootstrapDocs = append(bootstrapDocs, doc)

		case (kind == "MutatingWebhookConfiguration" || kind == "ValidatingWebhookConfiguration") && apiVersion == "admissionregistration.k8s.io/v1":
			transformWebhookConfiguration(doc, opts.CABundle, false)
			bootstrapDocs = append(bootstrapDocs, doc)
		}
	}

	if managerConfigStr == "" {
		return fmt.Errorf("jobset-manager-config ConfigMap not found in kustomize output")
	}
	if !hasJobSetsCRD {
		return fmt.Errorf("jobsets.jobset.x-k8s.io CRD not found in kustomize output")
	}

	var crdsPayload map[string]any
	if len(jobsetCRDs) == 1 {
		crdsPayload = jobsetCRDs[0]
	} else {
		items := make([]any, len(jobsetCRDs))
		for i, c := range jobsetCRDs {
			items[i] = c
		}
		crdsPayload = map[string]any{
			"apiVersion": "v1",
			"kind":       "List",
			"items":      items,
		}
	}

	if err := os.WriteFile(opts.OutConfigPath, []byte(managerConfigStr), 0o644); err != nil {
		return fmt.Errorf("write %q: %w", opts.OutConfigPath, err)
	}
	if err := writeJSONFile(opts.OutCRDsPath, crdsPayload, "JobSet CRDs JSON"); err != nil {
		return err
	}
	return writeYAMLDocsFile(opts.OutBootstrapPath, bootstrapDocs, "JobSet bootstrap YAML")
}
