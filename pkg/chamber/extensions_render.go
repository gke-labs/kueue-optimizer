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
	"strings"

	"go.yaml.in/yaml/v3"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func injectExtensionContainerWiring(ctr map[string]any, tlsCertMountPath string, resolvedImages map[string]string) {
	rawImg := strings.TrimSpace(strVal(ctr["image"]))
	if rawImg != "" {
		if rewritten, ok := resolvedImages[rawImg]; ok && rewritten != "" {
			ctr["image"] = rewritten
			if strings.HasPrefix(rewritten, "localhost:") {
				ctr["imagePullPolicy"] = "Always"
			}
		}
	}

	envList := sliceVal(ctr["env"])
	hasKubeconfig := false
	for _, rawE := range envList {
		if em := mapVal(rawE); em != nil && strVal(em["name"]) == "KUBECONFIG" {
			hasKubeconfig = true
			break
		}
	}
	if !hasKubeconfig {
		envList = append(envList, map[string]any{
			"name":  "KUBECONFIG",
			"value": ChamberKubeconfigPath,
		})
	}
	ctr["env"] = envList

	mounts := sliceVal(ctr["volumeMounts"])
	existingPaths := map[string]bool{}
	for _, rawM := range mounts {
		if mm := mapVal(rawM); mm != nil {
			existingPaths[strVal(mm["mountPath"])] = true
		}
	}
	if !existingPaths["/etc/kubernetes/pki"] {
		mounts = append(mounts, map[string]any{
			"name":      "kwok-pki",
			"mountPath": "/etc/kubernetes/pki",
			"readOnly":  true,
		})
	}
	if tlsCertMountPath != "" && !existingPaths[tlsCertMountPath] {
		mounts = append(mounts, map[string]any{
			"name":      "kwok-tls-certs",
			"mountPath": tlsCertMountPath,
			"readOnly":  true,
		})
	}
	ctr["volumeMounts"] = mounts
}

func kubectlInitContainer(name string, kubectlArgs []string, manifestVolName, manifestMountPath string) map[string]any {
	args := make([]any, 0, len(kubectlArgs)+2)
	args = append(args, "--kubeconfig="+ChamberKubeconfigPath, "--cache-dir=/tmp/kube-cache")
	for _, a := range kubectlArgs {
		args = append(args, a)
	}
	return map[string]any{
		"name":            name,
		"image":           ExtensionKubectlImage,
		"imagePullPolicy": "IfNotPresent",
		"args":            args,
		"securityContext": map[string]any{
			"runAsNonRoot":             true,
			"runAsUser":                65532,
			"runAsGroup":               65532,
			"allowPrivilegeEscalation": false,
			"readOnlyRootFilesystem":   true,
			"capabilities":             map[string]any{"drop": []any{"ALL"}},
			"seccompProfile":           map[string]any{"type": "RuntimeDefault"},
		},
		"resources": map[string]any{
			"requests": map[string]any{"cpu": "50m", "memory": "64Mi"},
		},
		"volumeMounts": []any{
			map[string]any{"name": "kwok-pki", "mountPath": "/etc/kubernetes/pki", "readOnly": true},
			map[string]any{"name": manifestVolName, "mountPath": manifestMountPath, "readOnly": true},
			map[string]any{"name": "tmp", "mountPath": "/tmp"},
		},
	}
}

func buildExtCRDInitContainers() []any {
	return []any{
		kubectlInitContainer(
			extCRDApplyInitContainer,
			[]string{"apply", "--server-side", "--force-conflicts", "-f", "/etc/manifests/ext-crds/"},
			"ext-crds",
			"/etc/manifests/ext-crds",
		),
		kubectlInitContainer(
			extCRDWaitInitContainer,
			[]string{"wait", "--for=condition=Established", "--timeout=120s", "-f", "/etc/manifests/ext-crds/"},
			"ext-crds",
			"/etc/manifests/ext-crds",
		),
	}
}

func buildExtBootstrapInitContainer() map[string]any {
	return kubectlInitContainer(
		extBootstrapInitContainer,
		[]string{"apply", "--server-side", "--force-conflicts", "-f", "/etc/manifests/ext-bootstrap/"},
		"ext-bootstrap",
		"/etc/manifests/ext-bootstrap",
	)
}

// RenderExtensionHostManifests renders host-cluster manifests for ext wired with chamber PKI,
// KUBECONFIG, TLS serving cert mounts, automountServiceAccountToken=false, image rewrites,
// and non-root (65532) kubectl CRD/bootstrap initContainers.
func RenderExtensionHostManifests(ext *ChamberExtension, resolvedImages map[string]string) []map[string]any {
	if ext == nil {
		return nil
	}
	hasCRDs := len(ext.CRDDocs) > 0
	hasBootstrap := len(ext.BootstrapManifestDocs) > 0
	crdCMName := fmt.Sprintf("ext-%s-crds", ext.Name)
	bootstrapCMName := fmt.Sprintf("ext-%s-bootstrap", ext.Name)

	rendered := make([]map[string]any, 0, len(ext.HostDocs))
	for _, doc := range ext.HostDocs {
		cp := deepCopyMap(doc)
		meta := mapVal(cp["metadata"])
		if meta == nil {
			meta = map[string]any{}
			cp["metadata"] = meta
		}
		labels := map[string]any{}
		for k, v := range mapVal(meta["labels"]) {
			labels[k] = v
		}
		labels["app.kubernetes.io/part-of"] = schema.ChamberPartOfLabelValue
		labels["kueue-optimizer.gke.io/extension"] = ext.Name
		meta["labels"] = labels

		if strVal(cp["kind"]) == "Deployment" {
			depName := strVal(meta["name"])
			spec := mapVal(cp["spec"])
			if spec == nil {
				spec = map[string]any{}
				cp["spec"] = spec
			}
			tpl := mapVal(spec["template"])
			if tpl == nil {
				tpl = map[string]any{}
				spec["template"] = tpl
			}
			tMeta := mapVal(tpl["metadata"])
			if tMeta == nil {
				tMeta = map[string]any{}
				tpl["metadata"] = tMeta
			}
			tLabels := map[string]any{}
			for k, v := range mapVal(tMeta["labels"]) {
				tLabels[k] = v
			}
			tLabels["app.kubernetes.io/part-of"] = schema.ChamberPartOfLabelValue
			tLabels["kueue-optimizer.gke.io/extension"] = ext.Name
			if depName != "" {
				tLabels["kueue-optimizer.gke.io/deployment"] = depName
			}
			tMeta["labels"] = tLabels

			podSpec := mapVal(tpl["spec"])
			if podSpec == nil {
				podSpec = map[string]any{}
				tpl["spec"] = podSpec
			}
			delete(podSpec, "serviceAccountName")
			delete(podSpec, "serviceAccount")
			podSpec["automountServiceAccountToken"] = false

			volumes := sliceVal(podSpec["volumes"])
			existingVols := map[string]bool{}
			for _, rawV := range volumes {
				if vm := mapVal(rawV); vm != nil {
					existingVols[strVal(vm["name"])] = true
				}
			}
			if !existingVols["kwok-pki"] {
				volumes = append(volumes, map[string]any{
					"name":   "kwok-pki",
					"secret": map[string]any{"secretName": "kwok-pki", "defaultMode": 0o444},
				})
			}
			if !existingVols["kwok-tls-certs"] {
				volumes = append(volumes, map[string]any{
					"name": "kwok-tls-certs",
					"secret": map[string]any{
						"secretName":  "kwok-pki",
						"defaultMode": 0o444,
						"items": []any{
							map[string]any{"key": "ca.crt", "path": "ca.crt"},
							map[string]any{"key": "admin.crt", "path": "tls.crt"},
							map[string]any{"key": "admin.key", "path": "tls.key"},
						},
					},
				})
			}
			if hasCRDs && !existingVols["ext-crds"] {
				volumes = append(volumes, map[string]any{
					"name":      "ext-crds",
					"configMap": map[string]any{"name": crdCMName},
				})
			}
			if hasBootstrap && !existingVols["ext-bootstrap"] {
				volumes = append(volumes, map[string]any{
					"name":      "ext-bootstrap",
					"configMap": map[string]any{"name": bootstrapCMName},
				})
			}
			if (hasCRDs || hasBootstrap) && !existingVols["tmp"] {
				volumes = append(volumes, map[string]any{
					"name":     "tmp",
					"emptyDir": map[string]any{},
				})
			}
			podSpec["volumes"] = volumes

			for _, rawCtr := range sliceVal(podSpec["containers"]) {
				if ctr := mapVal(rawCtr); ctr != nil {
					injectExtensionContainerWiring(ctr, ext.TLSCertMountPath, resolvedImages)
				}
			}
			var userInits []any
			for _, rawICtr := range sliceVal(podSpec["initContainers"]) {
				if ictr := mapVal(rawICtr); ictr != nil {
					injectExtensionContainerWiring(ictr, ext.TLSCertMountPath, resolvedImages)
					userInits = append(userInits, ictr)
				}
			}
			var prependInits []any
			if hasCRDs {
				prependInits = append(prependInits, buildExtCRDInitContainers()...)
			}
			if hasBootstrap {
				prependInits = append(prependInits, buildExtBootstrapInitContainer())
			}
			if len(prependInits) > 0 || len(userInits) > 0 {
				podSpec["initContainers"] = append(prependInits, userInits...)
			}
		}
		rendered = append(rendered, cp)
	}
	return rendered
}

// PatchPrometheusExtensionScrapes appends extension Service scrape_configs to chamber Prometheus config YAML.
func PatchPrometheusExtensionScrapes(promPath string, extensions []*ChamberExtension) error {
	type extTarget struct {
		extName string
		tgt     ExtensionMetricsTarget
	}
	var targets []extTarget
	for _, ext := range extensions {
		if ext == nil {
			continue
		}
		for _, tgt := range ext.MetricsTargets {
			targets = append(targets, extTarget{extName: ext.Name, tgt: tgt})
		}
	}
	if len(targets) == 0 {
		return nil
	}

	rawBytes, err := os.ReadFile(promPath)
	if err != nil {
		return fmt.Errorf("read %q: %w", promPath, err)
	}
	rawText := string(rawBytes)
	header := LeadingYAMLHeader(rawText)
	docs, err := decodeYAMLNodeDocs(rawText)
	if err != nil {
		return fmt.Errorf("parse %q: %w", promPath, err)
	}
	if len(docs) == 0 {
		return fmt.Errorf("expected YAML mapping in %s, got empty file", promPath)
	}
	root := unwrapDocNode(docs[0])
	if root == nil || root.Kind != yaml.MappingNode {
		return fmt.Errorf("expected YAML mapping in %s", promPath)
	}

	interval := "10s"
	if globalNode, gIdx := mappingGet(root, "global"); gIdx >= 0 && globalNode.Kind == yaml.MappingNode {
		if siNode, siIdx := mappingGet(globalNode, "scrape_interval"); siIdx >= 0 && siNode.Value != "" {
			interval = siNode.Value
		}
	}

	scrapeSeq := mappingEnsureSeq(root, "scrape_configs")
	existingJobs := map[string]bool{}
	for _, item := range scrapeSeq.Content {
		if item.Kind == yaml.MappingNode {
			if jn, jIdx := mappingGet(item, "job_name"); jIdx >= 0 && jn.Value != "" {
				existingJobs[jn.Value] = true
			}
		}
	}

	for _, et := range targets {
		if existingJobs[et.tgt.JobName] {
			return fmt.Errorf("duplicate Prometheus job_name %q in %s", et.tgt.JobName, promPath)
		}
		existingJobs[et.tgt.JobName] = true
		entry := map[string]any{
			"job_name":        et.tgt.JobName,
			"scrape_interval": interval,
			"metrics_path":    et.tgt.Path,
			"scheme":          et.tgt.Scheme,
			"static_configs": []any{
				map[string]any{
					"targets": []any{fmt.Sprintf("%s:%d", et.tgt.Service, et.tgt.Port)},
					"labels": map[string]any{
						"component": "extension-" + et.extName,
						"extension": et.extName,
					},
				},
			},
		}
		if et.tgt.Scheme == "https" {
			entry["tls_config"] = map[string]any{
				"ca_file":     "/etc/kubernetes/pki/ca.crt",
				"server_name": et.tgt.Service,
			}
		}
		if et.tgt.AuthToken {
			entry["authorization"] = map[string]any{
				"type":        "Bearer",
				"credentials": "kwok-metrics-reader-token",
			}
		}
		node, encErr := encodeValueToNode(entry)
		if encErr != nil {
			return fmt.Errorf("encode Prometheus job %q: %w", et.tgt.JobName, encErr)
		}
		scrapeSeq.Content = append(scrapeSeq.Content, node)
	}

	body, err := encodeYAMLNodeDocs(docs)
	if err != nil {
		return fmt.Errorf("encode %q: %w", promPath, err)
	}
	return os.WriteFile(promPath, []byte(header+body), 0o644)
}

// PatchKustomizationExtensions registers extension host manifest files and CRD/bootstrap
// ConfigMaps in base/kustomization.yaml.
func PatchKustomizationExtensions(kustPath string, extensionResourceFiles []string, crdConfigMaps [][2]string) error {
	if len(extensionResourceFiles) == 0 && len(crdConfigMaps) == 0 {
		return nil
	}
	rawBytes, err := os.ReadFile(kustPath)
	if err != nil {
		return fmt.Errorf("read %q: %w", kustPath, err)
	}
	rawText := string(rawBytes)
	header := LeadingYAMLHeader(rawText)
	docs, err := decodeYAMLNodeDocs(rawText)
	if err != nil {
		return fmt.Errorf("parse %q: %w", kustPath, err)
	}
	if len(docs) == 0 {
		return fmt.Errorf("expected YAML mapping in %s, got empty file", kustPath)
	}
	root := unwrapDocNode(docs[0])
	if root == nil || root.Kind != yaml.MappingNode {
		return fmt.Errorf("expected YAML mapping in %s", kustPath)
	}

	resSeq := mappingEnsureSeq(root, "resources")
	existingRes := map[string]bool{}
	for _, r := range resSeq.Content {
		existingRes[r.Value] = true
	}
	for _, rf := range extensionResourceFiles {
		if !existingRes[rf] {
			resSeq.Content = append(resSeq.Content, scalarStrNode(rf))
			existingRes[rf] = true
		}
	}

	cmSeq := mappingEnsureSeq(root, "configMapGenerator")
	existingCMs := map[string]bool{}
	for _, cm := range cmSeq.Content {
		if cm.Kind == yaml.MappingNode {
			if nNode, idx := mappingGet(cm, "name"); idx >= 0 && nNode.Value != "" {
				existingCMs[nNode.Value] = true
			}
		}
	}
	for _, pair := range crdConfigMaps {
		cmName, relFile := pair[0], pair[1]
		if existingCMs[cmName] {
			continue
		}
		cmNode, encErr := encodeValueToNode(map[string]any{
			"name":  cmName,
			"files": []any{relFile},
		})
		if encErr != nil {
			return fmt.Errorf("encode configMapGenerator %q: %w", cmName, encErr)
		}
		cmSeq.Content = append(cmSeq.Content, cmNode)
		existingCMs[cmName] = true
	}

	body, err := encodeYAMLNodeDocs(docs)
	if err != nil {
		return fmt.Errorf("encode %q: %w", kustPath, err)
	}
	return os.WriteFile(kustPath, []byte(header+body), 0o644)
}

// OrderNamespacesFirst returns manifest documents with Namespace objects first, preserving relative order.
func OrderNamespacesFirst(docs []map[string]any) []map[string]any {
	var nsDocs, otherDocs []map[string]any
	for _, d := range docs {
		if strVal(d["kind"]) == "Namespace" {
			nsDocs = append(nsDocs, d)
		} else {
			otherDocs = append(otherDocs, d)
		}
	}
	return append(nsDocs, otherDocs...)
}

// SubstituteCABundleInDocs substitutes __KWOK_CA_BUNDLE__ and caBundle fields inside virtual manifest maps.
func SubstituteCABundleInDocs(docs []map[string]any, caPEM []byte) ([]map[string]any, error) {
	if len(docs) == 0 {
		return nil, nil
	}
	rawYAML, err := DumpYAMLDocs(docs)
	if err != nil {
		return nil, err
	}
	replaced, _ := InjectCABundleText(rawYAML, caPEM)
	return parseYAMLDocsStrict(replaced)
}

// RenderExtensionBootstrapYAML orders Namespace docs first, substitutes __KWOK_CA_BUNDLE__,
// and serializes multi-document YAML for ext-<name>-bootstrap ConfigMap.
func RenderExtensionBootstrapYAML(docs []map[string]any, caPEM []byte) (string, error) {
	if len(docs) == 0 {
		return "", nil
	}
	rawYAML, err := DumpYAMLDocs(OrderNamespacesFirst(docs))
	if err != nil {
		return "", err
	}
	replaced, _ := InjectCABundleText(rawYAML, caPEM)
	return replaced, nil
}
