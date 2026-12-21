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
	"sort"

	"go.yaml.in/yaml/v3"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

type yamlClientConnection struct {
	Burst int `yaml:"burst"`
	QPS   int `yaml:"qps"`
}

type yamlLabelSelector struct {
	MatchExpressions []yamlLabelSelectorReq `yaml:"matchExpressions"`
}

type unstructuredJSONList struct {
	APIVersion string                       `json:"apiVersion"`
	Items      []*unstructured.Unstructured `json:"items"`
	Kind       string                       `json:"kind"`
}

func transformCRD(doc *unstructured.Unstructured, caBundle string) {
	if doc == nil || doc.Object == nil {
		return
	}
	unstructured.RemoveNestedField(doc.Object, "metadata", "annotations", "cert-manager.io/inject-ca-from")
	rawSpec, ok, _ := unstructured.NestedFieldNoCopy(doc.Object, "spec")
	spec := schema.AsMap(rawSpec)
	if !ok || spec == nil {
		return
	}
	if conv := schema.AsMap(spec["conversion"]); conv != nil && schema.AsString(conv["strategy"]) == "Webhook" {
		wh := schema.EnsureMap(conv, "webhook")
		RewriteWebhookClientConfig(schema.EnsureMap(wh, "clientConfig"), caBundle, 9443)
	}
	StripDescriptions(spec["versions"])
}

func transformWebhookConfiguration(doc *unstructured.Unstructured, caBundle string, isKueue bool) {
	if doc == nil || doc.Object == nil {
		return
	}
	kind := doc.GetKind()
	unstructured.RemoveNestedField(doc.Object, "metadata", "annotations", "cert-manager.io/inject-ca-from")
	rawWebhooks, _, _ := unstructured.NestedFieldNoCopy(doc.Object, "webhooks")
	for _, wh := range schema.SliceOfMaps(rawWebhooks) {
		RewriteWebhookClientConfig(schema.EnsureMap(wh, "clientConfig"), caBundle, 9443)
		if isKueue {
			if nsSel := schema.AsMap(wh["namespaceSelector"]); nsSel != nil {
				nsExprs := schema.AsSlice(nsSel["matchExpressions"])
				hasExclLabel := false
				for _, ex := range schema.SliceOfMaps(nsExprs) {
					key := schema.AsString(ex["key"])
					op := schema.AsString(ex["operator"])
					if key == "kubernetes.io/metadata.name" && op == string(metav1.LabelSelectorOpNotIn) {
						vals := schema.AsSlice(ex["values"])
						hasInfra := false
						for _, v := range vals {
							if schema.AsString(v) == schema.ChamberInfraNamespace {
								hasInfra = true
								break
							}
						}
						if !hasInfra {
							ex["values"] = append(vals, schema.ChamberInfraNamespace)
						}
					}
					if key == "kueue.x-k8s.io/exclude" && op == string(metav1.LabelSelectorOpNotIn) {
						hasExclLabel = true
					}
				}
				if !hasExclLabel {
					reqMap, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&metav1.LabelSelectorRequirement{
						Key:      "kueue.x-k8s.io/exclude",
						Operator: metav1.LabelSelectorOpNotIn,
						Values:   []string{"true"},
					})
					if err == nil {
						nsSel["matchExpressions"] = append(nsExprs, reqMap)
					}
				}
			}
		}
		if isKueue && kind == "MutatingWebhookConfiguration" && schema.AsString(wh["name"]) == "mpod.kb.io" {
			objSel := schema.EnsureMap(wh, "objectSelector")
			exprs := schema.AsSlice(objSel["matchExpressions"])
			hasExcl := false
			for _, ex := range schema.SliceOfMaps(exprs) {
				if schema.AsString(ex["key"]) == initialPodLabelKey && schema.AsString(ex["operator"]) == string(metav1.LabelSelectorOpNotIn) {
					hasExcl = true
					break
				}
			}
			if !hasExcl {
				reqMap, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&metav1.LabelSelectorRequirement{
					Key:      initialPodLabelKey,
					Operator: metav1.LabelSelectorOpNotIn,
					Values:   []string{"true"},
				})
				if err == nil {
					objSel["matchExpressions"] = append(exprs, reqMap)
				}
			}
		}
	}
}

func readUpstreamManifestDocs(path, label string) ([]*unstructured.Unstructured, error) {
	rawBytes, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read raw %s manifest %q: %w", label, path, err)
	}
	docs, err := schema.ParseYAMLUnstructured(string(rawBytes))
	if err != nil {
		return nil, fmt.Errorf("parse raw %s manifest %q: %w", label, path, err)
	}
	return docs, nil
}

func transformManagerConfigCM(doc *unstructured.Unstructured, cmName string, mutate func(cfgNode *yaml.Node)) (string, error) {
	rawCfg, _, _ := unstructured.NestedString(doc.Object, "data", "controller_manager_config.yaml")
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

func writeYAMLDocsFile(path string, docs []*unstructured.Unstructured, label string) error {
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

func kueueMetricsReaderRBACDocs() ([]*unstructured.Unstructured, error) {
	rbacLabels := map[string]string{
		"app.kubernetes.io/component": "metrics-reader",
		"app.kubernetes.io/name":      "kueue",
		"app.kubernetes.io/part-of":   "kueue-optimizer",
	}
	role := &rbacv1.ClusterRole{
		TypeMeta: metav1.TypeMeta{
			APIVersion: rbacv1.SchemeGroupVersion.String(),
			Kind:       "ClusterRole",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:   "kueue-metrics-reader",
			Labels: rbacLabels,
		},
		Rules: []rbacv1.PolicyRule{
			{
				NonResourceURLs: []string{"/metrics"},
				Verbs:           []string{"get"},
			},
		},
	}
	binding := &rbacv1.ClusterRoleBinding{
		TypeMeta: metav1.TypeMeta{
			APIVersion: rbacv1.SchemeGroupVersion.String(),
			Kind:       "ClusterRoleBinding",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:   "kueue-metrics-reader-binding",
			Labels: rbacLabels,
		},
		RoleRef: rbacv1.RoleRef{
			APIGroup: rbacv1.GroupName,
			Kind:     "ClusterRole",
			Name:     "kueue-metrics-reader",
		},
		Subjects: []rbacv1.Subject{
			{
				APIGroup: rbacv1.GroupName,
				Kind:     rbacv1.UserKind,
				Name:     "kwok-metrics-reader",
			},
		},
	}
	roleU, err := schema.ObjectToUnstructuredForSSA(role, false)
	if err != nil {
		return nil, err
	}
	bindingU, err := schema.ObjectToUnstructuredForSSA(binding, false)
	if err != nil {
		return nil, err
	}
	return []*unstructured.Unstructured{roleU, bindingU}, nil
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

	var otherCRDs []*unstructured.Unstructured
	seenCRDs := make(map[string]bool)
	var workloadsCRD *unstructured.Unstructured
	var bootstrapDocs []*unstructured.Unstructured
	var managerConfigStr string

	for _, doc := range docs {
		kind := doc.GetKind()
		apiVersion := doc.GetAPIVersion()
		name := doc.GetName()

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
				ccNode, _ := encodeValueToNode(yamlClientConnection{QPS: 5000, Burst: 10000})
				mappingSet(cfgNode, "clientConnection", ccNode)
				nsSelNode, _ := encodeValueToNode(yamlLabelSelector{
					MatchExpressions: []yamlLabelSelectorReq{
						{
							Key:      "kubernetes.io/metadata.name",
							Operator: string(metav1.LabelSelectorOpNotIn),
							Values:   []string{"kube-system", "kueue-system", "infra-pods"},
						},
						{
							Key:      "kueue.x-k8s.io/exclude",
							Operator: string(metav1.LabelSelectorOpNotIn),
							Values:   []string{"true"},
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
				if workloadsCRD == nil {
					workloadsCRD = doc
				}
			} else if !seenCRDs[name] {
				seenCRDs[name] = true
				otherCRDs = append(otherCRDs, doc)
			}

		case kind == "Namespace" && apiVersion == "v1":
			bootstrapDocs = append(bootstrapDocs, doc)

		case kind == "Service" && apiVersion == "v1":
			RewriteExternalNameService(doc, opts.ExternalName)
			bootstrapDocs = append(bootstrapDocs, doc)

		case kind == "APIService" && apiVersion == "apiregistration.k8s.io/v1":
			unstructured.RemoveNestedField(doc.Object, "metadata", "annotations", "cert-manager.io/inject-ca-from")
			spec := schema.EnsureMap(doc.Object, "spec")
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

	rbacDocs, err := kueueMetricsReaderRBACDocs()
	if err != nil {
		return fmt.Errorf("build Kueue metrics reader RBAC manifests: %w", err)
	}
	bootstrapDocs = append(bootstrapDocs, rbacDocs...)

	if err := os.WriteFile(opts.OutConfigPath, []byte(managerConfigStr), 0o644); err != nil {
		return fmt.Errorf("write %q: %w", opts.OutConfigPath, err)
	}
	sort.Slice(otherCRDs, func(i, j int) bool {
		return otherCRDs[i].GetName() < otherCRDs[j].GetName()
	})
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

	var jobsetCRDs []*unstructured.Unstructured
	var bootstrapDocs []*unstructured.Unstructured
	var managerConfigStr string
	hasJobSetsCRD := false

	for _, doc := range docs {
		kind := doc.GetKind()
		apiVersion := doc.GetAPIVersion()
		name := doc.GetName()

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
				ccNode, _ := encodeValueToNode(yamlClientConnection{QPS: 5000, Burst: 10000})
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

	var crdsPayload any
	if len(jobsetCRDs) == 1 {
		crdsPayload = jobsetCRDs[0]
	} else {
		crdsPayload = unstructuredJSONList{
			APIVersion: corev1.SchemeGroupVersion.String(),
			Kind:       "List",
			Items:      jobsetCRDs,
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
