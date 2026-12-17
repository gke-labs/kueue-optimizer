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
)

func transformCRD(doc map[string]any, caBundle string) {
	if anns := mapVal(mapVal(doc["metadata"])["annotations"]); anns != nil {
		delete(anns, "cert-manager.io/inject-ca-from")
	}
	spec := mapVal(doc["spec"])
	if spec == nil {
		return
	}
	if conv := mapVal(spec["conversion"]); conv != nil && strVal(conv["strategy"]) == "Webhook" {
		wh := mapVal(conv["webhook"])
		if wh == nil {
			wh = map[string]any{}
			conv["webhook"] = wh
		}
		cc := mapVal(wh["clientConfig"])
		if cc == nil {
			cc = map[string]any{}
			wh["clientConfig"] = cc
		}
		RewriteWebhookClientConfig(cc, caBundle, 9443)
	}
	StripDescriptions(spec["versions"])
}

func transformWebhookConfiguration(doc map[string]any, caBundle string, addInitialPodSelector bool) {
	kind := strVal(doc["kind"])
	if anns := mapVal(mapVal(doc["metadata"])["annotations"]); anns != nil {
		delete(anns, "cert-manager.io/inject-ca-from")
	}
	for _, rawWH := range sliceVal(doc["webhooks"]) {
		wh := mapVal(rawWH)
		if wh == nil {
			continue
		}
		cc := mapVal(wh["clientConfig"])
		if cc == nil {
			cc = map[string]any{}
			wh["clientConfig"] = cc
		}
		RewriteWebhookClientConfig(cc, caBundle, 9443)
		if addInitialPodSelector && kind == "MutatingWebhookConfiguration" && strVal(wh["name"]) == "mpod.kb.io" {
			objSel := mapVal(wh["objectSelector"])
			if objSel == nil {
				objSel = map[string]any{}
				wh["objectSelector"] = objSel
			}
			exprs := sliceVal(objSel["matchExpressions"])
			hasExcl := false
			for _, rawEx := range exprs {
				ex := mapVal(rawEx)
				if ex != nil && strVal(ex["key"]) == initialPodLabelKey && strVal(ex["operator"]) == "NotIn" {
					hasExcl = true
					break
				}
			}
			if !hasExcl {
				exprs = append(exprs, map[string]any{
					"key":      initialPodLabelKey,
					"operator": "NotIn",
					"values":   []any{"true"},
				})
				objSel["matchExpressions"] = exprs
			}
		}
	}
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
	rawBytes, err := os.ReadFile(opts.RawManifestPath)
	if err != nil {
		return fmt.Errorf("read raw Kueue manifest %q: %w", opts.RawManifestPath, err)
	}
	docs, err := parseYAMLDocsStrict(string(rawBytes))
	if err != nil {
		return fmt.Errorf("parse raw Kueue manifest %q: %w", opts.RawManifestPath, err)
	}

	var otherCRDs []map[string]any
	var workloadsCRD map[string]any
	var bootstrapDocs []map[string]any
	var managerConfigStr string

	for _, doc := range docs {
		kind := strVal(doc["kind"])
		apiVersion := strVal(doc["apiVersion"])
		meta := mapVal(doc["metadata"])
		name := strVal(meta["name"])

		switch {
		case kind == "ConfigMap" && name == "kueue-manager-config":
			rawCfg := strVal(mapVal(doc["data"])["controller_manager_config.yaml"])
			cfgDocs, cErr := decodeYAMLNodeDocs(rawCfg)
			if cErr != nil {
				return fmt.Errorf("parse kueue-manager-config YAML: %w", cErr)
			}
			var cfgNode *yaml.Node
			if len(cfgDocs) > 0 && unwrapDocNode(cfgDocs[0]).Kind == yaml.MappingNode {
				cfgNode = unwrapDocNode(cfgDocs[0])
			} else {
				cfgNode = &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
				cfgDocs = []*yaml.Node{{Kind: yaml.DocumentNode, Content: []*yaml.Node{cfgNode}}}
			}
			mappingSet(cfgNode, "namespace", scalarStrNode("kueue-system"))
			mappingSet(mappingEnsureMap(cfgNode, "metrics"), "enableClusterQueueResources", &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!bool", Value: "true"})
			mappingSet(mappingEnsureMap(cfgNode, "leaderElection"), "leaderElect", &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!bool", Value: "false"})
			mappingSet(mappingEnsureMap(cfgNode, "internalCertManagement"), "enable", &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!bool", Value: "false"})
			fsStrats, _ := encodeValueToNode([]string{"LessThanOrEqualToFinalShare", "LessThanInitialShare"})
			mappingSet(mappingEnsureMap(cfgNode, "fairSharing"), "preemptionStrategies", fsStrats)
			gkConc := mappingEnsureMap(mappingEnsureMap(cfgNode, "controller"), "groupKindConcurrency")
			mappingSet(gkConc, "Job.batch", scalarIntNode(20))
			mappingSet(gkConc, "Pod", scalarIntNode(20))
			mappingSet(gkConc, "Workload.kueue.x-k8s.io", scalarIntNode(20))
			mappingSet(gkConc, "JobSet.jobset.x-k8s.io", scalarIntNode(20))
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
			body, eErr := encodeYAMLNodeDocs(cfgDocs)
			if eErr != nil {
				return fmt.Errorf("encode kueue-manager-config: %w", eErr)
			}
			managerConfigStr = ApacheYAMLHeader + body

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
			if anns := mapVal(meta["annotations"]); anns != nil {
				delete(anns, "cert-manager.io/inject-ca-from")
			}
			spec := mapVal(doc["spec"])
			if spec == nil {
				spec = map[string]any{}
				doc["spec"] = spec
			}
			port := 9443
			if strVal(spec["group"]) == "visibility.kueue.x-k8s.io" {
				port = 8082
			}
			svc := mapVal(spec["service"])
			if svc == nil {
				svc = map[string]any{}
				spec["service"] = svc
			}
			svc["port"] = port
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
	crdsYAML, err := DumpYAMLDocs(otherCRDs)
	if err != nil {
		return fmt.Errorf("encode Kueue CRDs: %w", err)
	}
	if err := os.WriteFile(opts.OutCRDsPath, []byte(crdsYAML), 0o644); err != nil {
		return fmt.Errorf("write %q: %w", opts.OutCRDsPath, err)
	}
	wlJSON, err := json.Marshal(workloadsCRD)
	if err != nil {
		return fmt.Errorf("marshal workloads CRD JSON: %w", err)
	}
	if err := os.WriteFile(opts.OutWorkloadsCRDPath, wlJSON, 0o644); err != nil {
		return fmt.Errorf("write %q: %w", opts.OutWorkloadsCRDPath, err)
	}
	bootYAML, err := DumpYAMLDocs(bootstrapDocs)
	if err != nil {
		return fmt.Errorf("encode Kueue bootstrap YAML: %w", err)
	}
	if err := os.WriteFile(opts.OutBootstrapPath, []byte(bootYAML), 0o644); err != nil {
		return fmt.Errorf("write %q: %w", opts.OutBootstrapPath, err)
	}
	return nil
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
	rawBytes, err := os.ReadFile(opts.RawManifestPath)
	if err != nil {
		return fmt.Errorf("read raw JobSet manifest %q: %w", opts.RawManifestPath, err)
	}
	docs, err := parseYAMLDocsStrict(string(rawBytes))
	if err != nil {
		return fmt.Errorf("parse raw JobSet manifest %q: %w", opts.RawManifestPath, err)
	}

	var jobsetCRDs []map[string]any
	var bootstrapDocs []map[string]any
	var managerConfigStr string
	hasJobSetsCRD := false

	for _, doc := range docs {
		kind := strVal(doc["kind"])
		apiVersion := strVal(doc["apiVersion"])
		meta := mapVal(doc["metadata"])
		name := strVal(meta["name"])

		switch {
		case kind == "ConfigMap" && name == "jobset-manager-config":
			rawCfg := strVal(mapVal(doc["data"])["controller_manager_config.yaml"])
			cfgDocs, cErr := decodeYAMLNodeDocs(rawCfg)
			if cErr != nil {
				return fmt.Errorf("parse jobset-manager-config YAML: %w", cErr)
			}
			var cfgNode *yaml.Node
			if len(cfgDocs) > 0 && unwrapDocNode(cfgDocs[0]).Kind == yaml.MappingNode {
				cfgNode = unwrapDocNode(cfgDocs[0])
			} else {
				cfgNode = &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
				cfgDocs = []*yaml.Node{{Kind: yaml.DocumentNode, Content: []*yaml.Node{cfgNode}}}
			}
			mappingSet(mappingEnsureMap(cfgNode, "health"), "healthProbeBindAddress", scalarStrNode(":8081"))
			mappingSet(mappingEnsureMap(cfgNode, "metrics"), "bindAddress", scalarStrNode(":8443"))
			mappingSet(mappingEnsureMap(cfgNode, "webhook"), "port", scalarIntNode(9443))
			leNode := mappingEnsureMap(cfgNode, "leaderElection")
			mappingSet(leNode, "leaderElect", &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!bool", Value: "false"})
			if _, hasRN := mappingGet(leNode, "resourceName"); hasRN < 0 {
				mappingSet(leNode, "resourceName", scalarStrNode("6d4f6a47.jobset.x-k8s.io"))
			}
			ccNode, _ := encodeValueToNode(map[string]any{"qps": 1000, "burst": 2000})
			mappingSet(cfgNode, "clientConnection", ccNode)
			mappingSet(mappingEnsureMap(cfgNode, "internalCertManagement"), "enable", &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!bool", Value: "false"})
			body, eErr := encodeYAMLNodeDocs(cfgDocs)
			if eErr != nil {
				return fmt.Errorf("encode jobset-manager-config: %w", eErr)
			}
			managerConfigStr = ApacheYAMLHeader + body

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
	crdsJSON, err := json.Marshal(crdsPayload)
	if err != nil {
		return fmt.Errorf("marshal JobSet CRDs JSON: %w", err)
	}
	if err := os.WriteFile(opts.OutCRDsPath, crdsJSON, 0o644); err != nil {
		return fmt.Errorf("write %q: %w", opts.OutCRDsPath, err)
	}
	bootYAML, err := DumpYAMLDocs(bootstrapDocs)
	if err != nil {
		return fmt.Errorf("encode JobSet bootstrap YAML: %w", err)
	}
	if err := os.WriteFile(opts.OutBootstrapPath, []byte(bootYAML), 0o644); err != nil {
		return fmt.Errorf("write %q: %w", opts.OutBootstrapPath, err)
	}
	return nil
}
