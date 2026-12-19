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
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func resolveExtensionFile(rawPath string) (string, error) {
	expanded := rawPath
	if strings.HasPrefix(expanded, "~/") {
		if home, err := os.UserHomeDir(); err == nil {
			expanded = filepath.Join(home, expanded[2:])
		}
	}
	abs, err := filepath.Abs(expanded)
	if err != nil {
		return "", fmt.Errorf("resolve extension path %q: %w", rawPath, err)
	}
	info, err := os.Stat(abs)
	if err != nil {
		return "", fmt.Errorf("ChamberExtension file not found: %q", abs)
	}
	if info.IsDir() {
		for _, cand := range []string{"extension.yaml", "extension.yml"} {
			p := filepath.Join(abs, cand)
			if st, sErr := os.Stat(p); sErr == nil && !st.IsDir() {
				return p, nil
			}
		}
		return "", fmt.Errorf("extension directory %q does not contain 'extension.yaml' or 'extension.yml'", abs)
	}
	return abs, nil
}

func isManifestExtension(path string) bool {
	ext := strings.ToLower(filepath.Ext(path))
	return ext == ".yaml" || ext == ".yml" || ext == ".json"
}

func loadManifestPath(baseDir string, relStr string, fieldName string) ([]*unstructured.Unstructured, error) {
	if strings.TrimSpace(relStr) == "" {
		return nil, fmt.Errorf("%s entries must be non-empty relative file or directory paths", fieldName)
	}
	target, err := filepath.Abs(filepath.Join(baseDir, strings.TrimSpace(relStr)))
	if err != nil {
		return nil, fmt.Errorf("resolve %s path %q: %w", fieldName, relStr, err)
	}
	info, err := os.Stat(target)
	if err != nil {
		return nil, fmt.Errorf("%s path not found: %q", fieldName, target)
	}
	var files []string
	if info.IsDir() {
		err = filepath.WalkDir(target, func(p string, d fs.DirEntry, wErr error) error {
			if wErr != nil {
				return wErr
			}
			if !d.IsDir() && isManifestExtension(p) {
				files = append(files, p)
			}
			return nil
		})
		if err != nil {
			return nil, fmt.Errorf("walk %s directory %q: %w", fieldName, target, err)
		}
		slices.Sort(files)
		if len(files) == 0 {
			return nil, fmt.Errorf("%s directory %q contains no .yaml/.yml/.json files", fieldName, target)
		}
	} else {
		files = []string{target}
	}

	var docs []*unstructured.Unstructured
	for _, fpath := range files {
		rawBytes, rErr := os.ReadFile(fpath)
		if rErr != nil {
			return nil, fmt.Errorf("read %q: %w", fpath, rErr)
		}
		parsed, pErr := schema.ParseYAMLUnstructured(string(rawBytes))
		if pErr != nil {
			return nil, fmt.Errorf("failed to parse YAML/JSON in %q: %w", fpath, pErr)
		}
		for idx, doc := range parsed {
			if strings.TrimSpace(schema.FormatScalar(doc.Object["kind"])) == "" || strings.TrimSpace(schema.FormatScalar(doc.Object["apiVersion"])) == "" {
				return nil, fmt.Errorf("%s document #%d: missing 'apiVersion' or 'kind'", fpath, idx)
			}
			docs = append(docs, doc)
		}
	}
	return docs, nil
}

func loadManifestList(baseDir string, entries []string, fieldName string) ([]*unstructured.Unstructured, error) {
	if len(entries) == 0 {
		return nil, nil
	}
	var out []*unstructured.Unstructured
	for _, entry := range entries {
		loaded, err := loadManifestPath(baseDir, entry, fieldName)
		if err != nil {
			return nil, err
		}
		out = append(out, loaded...)
	}
	return out, nil
}

func normalizeExtensionStrList(items []string, fieldName string, validator func(string, string) (string, error)) ([]string, error) {
	if len(items) == 0 {
		return nil, nil
	}
	seen := make(map[string]bool)
	var out []string
	for _, item := range items {
		val := strings.TrimSpace(item)
		if val == "" {
			return nil, fmt.Errorf("%s entries must be non-empty strings", fieldName)
		}
		if validator != nil {
			v, err := validator(val, fieldName)
			if err != nil {
				return nil, err
			}
			val = v
		}
		if !seen[val] {
			seen[val] = true
			out = append(out, val)
		}
	}
	return out, nil
}

func parseAdmissionCheckPolicy(extName string, rawAC *rawAdmissionCheckPolicy, defined []DefinedAdmissionCheck) (ExtensionAdmissionCheckPolicy, error) {
	pol := ExtensionAdmissionCheckPolicy{
		PreserveControllers: map[string]bool{},
		PreserveNames:       map[string]bool{},
		DefinedChecks:       defined,
	}
	if rawAC == nil {
		return pol, nil
	}
	ctrls, err := normalizeExtensionStrList(rawAC.PreserveControllers, "spec.admissionChecks.preserveControllers", nil)
	if err != nil {
		return pol, err
	}
	for _, c := range ctrls {
		pol.PreserveControllers[c] = true
	}
	names, err := normalizeExtensionStrList(rawAC.PreserveNames, "spec.admissionChecks.preserveNames", schema.ValidateDNSSubdomain)
	if err != nil {
		return pol, err
	}
	for _, n := range names {
		pol.PreserveNames[n] = true
	}
	for idx, rule := range rawAC.AttachToClusterQueues {
		acName, err := schema.ValidateDNSSubdomain(rule.Name, fmt.Sprintf("spec.admissionChecks.attachToClusterQueues[%d].name", idx))
		if err != nil {
			return pol, err
		}
		cqFilters, err := normalizeExtensionStrList(rule.ClusterQueues, fmt.Sprintf("spec.admissionChecks.attachToClusterQueues[%d].clusterQueues", idx), schema.ValidateDNSSubdomain)
		if err != nil {
			return pol, err
		}
		flavorFilters, err := normalizeExtensionStrList(rule.OnFlavors, fmt.Sprintf("spec.admissionChecks.attachToClusterQueues[%d].onFlavors", idx), schema.ValidateDNSSubdomain)
		if err != nil {
			return pol, err
		}
		pol.AttachRules = append(pol.AttachRules, AdmissionCheckAttachRule{
			Name:          acName,
			ClusterQueues: cqFilters,
			OnFlavors:     flavorFilters,
		})
	}
	return pol, nil
}

func parseMetricsTargets(extName string, rawMetrics []rawExtensionMetricsEntry) ([]ExtensionMetricsTarget, error) {
	if len(rawMetrics) == 0 {
		return nil, nil
	}
	var targets []ExtensionMetricsTarget
	seenJobs := make(map[string]bool)
	for idx, item := range rawMetrics {
		svc, err := schema.ValidateDNSLabel(item.Service, fmt.Sprintf("spec.metrics[%d].service", idx))
		if err != nil {
			return nil, err
		}
		if item.Port < 1 || item.Port > 65535 {
			return nil, fmt.Errorf("extension %q: spec.metrics[%d].port must be an integer in 1..65535", extName, idx)
		}
		schemeStr := strings.ToLower(strings.TrimSpace(item.Scheme))
		if schemeStr == "" {
			schemeStr = "http"
		}
		if schemeStr != "http" && schemeStr != "https" {
			return nil, fmt.Errorf("extension %q: spec.metrics[%d].scheme must be 'http' or 'https' (got %q)", extName, idx, schemeStr)
		}
		mPath := strings.TrimSpace(item.Path)
		if mPath == "" {
			mPath = "/metrics"
		}
		if !strings.HasPrefix(mPath, "/") {
			mPath = "/" + mPath
		}
		jobName := strings.TrimSpace(item.JobName)
		if jobName == "" {
			jobName = fmt.Sprintf("ext-%s-%s", extName, svc)
		}
		if jobName == "kubernetes-apiserver" || jobName == "kueue-metrics" {
			return nil, fmt.Errorf("extension %q: spec.metrics[%d].jobName %q collides with core job", extName, idx, jobName)
		}
		if seenJobs[jobName] {
			return nil, fmt.Errorf("extension %q: duplicate metrics jobName %q in spec.metrics", extName, jobName)
		}
		seenJobs[jobName] = true
		targets = append(targets, ExtensionMetricsTarget{
			Service:   svc,
			Port:      item.Port,
			Scheme:    schemeStr,
			Path:      mPath,
			JobName:   jobName,
			AuthToken: item.AuthToken,
		})
	}
	return targets, nil
}

type webhookServiceRefProbe struct {
	Namespace any `json:"namespace"`
	Name      any `json:"name"`
}

type webhookConfigProbe struct {
	Webhooks []struct {
		ClientConfig struct {
			Service *webhookServiceRefProbe `json:"service"`
		} `json:"clientConfig"`
	} `json:"webhooks"`
}

func extractVirtualWebhookServices(docs []*unstructured.Unstructured, extName string) ([]VirtualWebhookService, error) {
	var out []VirtualWebhookService
	seen := make(map[VirtualWebhookService]bool)
	for _, doc := range docs {
		if doc == nil {
			continue
		}
		kind := doc.GetKind()
		if kind != "ValidatingWebhookConfiguration" && kind != "MutatingWebhookConfiguration" {
			continue
		}
		whCfgName := doc.GetName()
		if whCfgName == "" {
			whCfgName = "<unnamed>"
		}
		// Decode only clientConfig.service so non-base64 caBundle placeholders do not fail decoding.
		probe, err := schema.FromUnstructured[webhookConfigProbe](doc)
		if err != nil || probe == nil {
			continue
		}
		for _, wh := range probe.Webhooks {
			svcCfg := wh.ClientConfig.Service
			if svcCfg == nil {
				continue
			}
			ns, err := schema.ValidateDNSLabel(schema.FormatScalar(svcCfg.Namespace), fmt.Sprintf("extension '%s' %s/%s clientConfig.service.namespace", extName, kind, whCfgName))
			if err != nil {
				return nil, err
			}
			name, err := schema.ValidateDNSLabel(schema.FormatScalar(svcCfg.Name), fmt.Sprintf("extension '%s' %s/%s clientConfig.service.name", extName, kind, whCfgName))
			if err != nil {
				return nil, err
			}
			entry := VirtualWebhookService{Namespace: ns, Name: name}
			if !seen[entry] {
				seen[entry] = true
				out = append(out, entry)
			}
		}
	}
	return out, nil
}

func validateAndNormalizeHostDocs(extName string, hostDocs []*unstructured.Unstructured, hasCRDs, hasBootstrap bool) ([]*unstructured.Unstructured, []string, []string, error) {
	reservedCtrNames := map[string]bool{}
	if hasCRDs {
		reservedCtrNames[extCRDApplyInitContainer] = true
		reservedCtrNames[extCRDWaitInitContainer] = true
	}
	if hasBootstrap {
		reservedCtrNames[extBootstrapInitContainer] = true
	}

	normalized := make([]*unstructured.Unstructured, 0, len(hostDocs))
	var depNames, svcNames []string

	for _, doc := range hostDocs {
		cp := schema.CloneUnstructured(doc)
		kind := schema.FormatScalar(cp.Object["kind"])
		rawMeta, hasMeta, _ := unstructured.NestedFieldNoCopy(cp.Object, "metadata")
		meta := schema.AsMap(rawMeta)
		if !hasMeta || meta == nil {
			return nil, nil, nil, fmt.Errorf("extension %q: host %s metadata must be a mapping", extName, kind)
		}
		objName, err := schema.ValidateDNSSubdomain(schema.FormatScalar(meta["name"]), fmt.Sprintf("extension '%s' host %s metadata.name", extName, kind))
		if err != nil {
			return nil, nil, nil, err
		}
		if DisallowedHostRBACKinds[kind] {
			return nil, nil, nil, fmt.Errorf(
				"extension %q: host resource %s/%s is disallowed in spec.deployments. "+
					"Chamber controllers run against the virtual kwok-kube-apiserver using injected Secret/kwok-pki "+
					"(KUBECONFIG=/etc/kubernetes/pki/kubeconfig) with automountServiceAccountToken=false and need no host RBAC",
				extName, kind, objName,
			)
		}
		if !AllowedHostKinds[kind] {
			return nil, nil, nil, fmt.Errorf("extension %q: unsupported host resource kind %q in spec.deployments; allowed: [ConfigMap Deployment Secret Service]", extName, kind)
		}
		if CoreChamberResourceNames[objName] {
			return nil, nil, nil, fmt.Errorf("extension %q: host %s/%s collides with core chamber resource name %q", extName, kind, objName, objName)
		}
		if kind == "ConfigMap" && hasCRDs && objName == fmt.Sprintf("ext-%s-crds", extName) {
			return nil, nil, nil, fmt.Errorf("extension %q: host ConfigMap/%s collides with generated CRD ConfigMap %q", extName, objName, objName)
		}
		if kind == "ConfigMap" && hasBootstrap && objName == fmt.Sprintf("ext-%s-bootstrap", extName) {
			return nil, nil, nil, fmt.Errorf("extension %q: host ConfigMap/%s collides with generated bootstrap ConfigMap %q", extName, objName, objName)
		}
		unstructured.RemoveNestedField(cp.Object, "metadata", "namespace")

		switch kind {
		case "Deployment":
			depName, err := schema.ValidateDNSLabel(objName, fmt.Sprintf("extension '%s' Deployment metadata.name", extName))
			if err != nil {
				return nil, nil, nil, err
			}
			if rawSpec, ok, _ := unstructured.NestedFieldNoCopy(cp.Object, "spec"); !ok || schema.AsMap(rawSpec) == nil {
				return nil, nil, nil, fmt.Errorf("extension %q: Deployment/%s is missing spec", extName, depName)
			}
			if rawTpl, ok, _ := unstructured.NestedFieldNoCopy(cp.Object, "spec", "template"); !ok || schema.AsMap(rawTpl) == nil {
				return nil, nil, nil, fmt.Errorf("extension %q: Deployment/%s is missing spec.template", extName, depName)
			}
			if rawPodSpec, ok, _ := unstructured.NestedFieldNoCopy(cp.Object, "spec", "template", "spec"); !ok || schema.AsMap(rawPodSpec) == nil {
				return nil, nil, nil, fmt.Errorf("extension %q: Deployment/%s is missing spec.template.spec", extName, depName)
			}
			dep, err := schema.FromUnstructured[appsv1.Deployment](cp)
			if err != nil || dep == nil {
				return nil, nil, nil, fmt.Errorf("extension %q: decode Deployment/%s: %w", extName, depName, err)
			}
			dep.Spec.Template.Spec.ServiceAccountName = ""
			dep.Spec.Template.Spec.DeprecatedServiceAccount = ""
			dep.Spec.Template.Spec.AutomountServiceAccountToken = ptr.To(false)
			if len(dep.Spec.Template.Spec.Containers) == 0 {
				return nil, nil, nil, fmt.Errorf("extension %q: Deployment/%s must define at least one container", extName, depName)
			}
			if len(reservedCtrNames) > 0 {
				for _, group := range []struct {
					key  string
					list []corev1.Container
				}{
					{"containers", dep.Spec.Template.Spec.Containers},
					{"initContainers", dep.Spec.Template.Spec.InitContainers},
				} {
					for i := range group.list {
						ctrName := strings.TrimSpace(group.list[i].Name)
						if reservedCtrNames[ctrName] {
							return nil, nil, nil, fmt.Errorf(
								"extension %q: Deployment/%s %s entry %q collides with generated extension initContainer name %q",
								extName, depName, group.key, ctrName, ctrName,
							)
						}
					}
				}
			}
			updated, err := schema.ObjectToUnstructuredForSSA(dep, false)
			if err != nil {
				return nil, nil, nil, fmt.Errorf("extension %q: encode Deployment/%s: %w", extName, depName, err)
			}
			cp = updated
			depNames = append(depNames, depName)
		case "Service":
			svcName, err := schema.ValidateDNSLabel(objName, fmt.Sprintf("extension '%s' Service metadata.name", extName))
			if err != nil {
				return nil, nil, nil, err
			}
			svcNames = append(svcNames, svcName)
		}
		normalized = append(normalized, cp)
	}
	return normalized, depNames, svcNames, nil
}

// ParseExtensionImageOverride parses `[EXT:]DEPLOYMENT[/CONTAINER]=IMAGE`.
func ParseExtensionImageOverride(raw string) (ExtensionImageOverride, error) {
	text := strings.TrimSpace(raw)
	target, image, hasEq := strings.Cut(text, "=")
	if !hasEq {
		return ExtensionImageOverride{}, fmt.Errorf(
			"invalid --extension-image value %q; expected TARGET=IMAGE (e.g. 'my-controller=localhost/my-controller:dev' or 'my-ext:my-dep/manager=my-img:dev')",
			raw,
		)
	}
	target = strings.TrimSpace(target)
	image = strings.TrimSpace(image)
	if target == "" || image == "" {
		return ExtensionImageOverride{}, fmt.Errorf("invalid --extension-image value %q; TARGET and IMAGE must be non-empty", raw)
	}

	var extName string
	rem := target
	if ep, dp, hasColon := strings.Cut(rem, ":"); hasColon {
		if ep == "" || dp == "" {
			return ExtensionImageOverride{}, fmt.Errorf("invalid --extension-image target %q; empty extension or deployment name", target)
		}
		validExt, err := schema.ValidateDNSLabel(ep, "--extension-image extension name")
		if err != nil {
			return ExtensionImageOverride{}, err
		}
		extName = validExt
		rem = dp
	}

	var depName, containerName string
	if dp, cp, hasSlash := strings.Cut(rem, "/"); hasSlash {
		if dp == "" || cp == "" || strings.ContainsRune(cp, '/') {
			return ExtensionImageOverride{}, fmt.Errorf("invalid --extension-image target %q; expected DEPLOYMENT/CONTAINER", target)
		}
		validDep, err := schema.ValidateDNSLabel(dp, "--extension-image deployment name")
		if err != nil {
			return ExtensionImageOverride{}, err
		}
		validCtr, err := schema.ValidateDNSLabel(cp, "--extension-image container name")
		if err != nil {
			return ExtensionImageOverride{}, err
		}
		depName = validDep
		containerName = validCtr
	} else {
		validDep, err := schema.ValidateDNSLabel(rem, "--extension-image deployment name")
		if err != nil {
			return ExtensionImageOverride{}, err
		}
		depName = validDep
	}

	return ExtensionImageOverride{
		ExtensionName:  extName,
		DeploymentName: depName,
		ContainerName:  containerName,
		Image:          image,
	}, nil
}

// ApplyExtensionImageOverrides applies `--extension-image TARGET=IMAGE` overrides to loaded extensions.
func ApplyExtensionImageOverrides(extensions []*ChamberExtension, rawOverrides []string) ([]*ChamberExtension, error) {
	if len(rawOverrides) == 0 {
		return extensions, nil
	}
	parsed := make([]ExtensionImageOverride, 0, len(rawOverrides))
	for _, raw := range rawOverrides {
		ov, err := ParseExtensionImageOverride(raw)
		if err != nil {
			return nil, err
		}
		parsed = append(parsed, ov)
	}

	type decodedDep struct {
		extIdx int
		docIdx int
		ext    *ChamberExtension
		dep    *appsv1.Deployment
		dirty  bool
	}
	clonedExts := make([]*ChamberExtension, len(extensions))
	var (
		allDeps          []*decodedDep
		availableTargets []string
	)
	for i, ext := range extensions {
		cp := *ext
		cp.HostDocs = make([]*unstructured.Unstructured, len(ext.HostDocs))
		for j, d := range ext.HostDocs {
			if d != nil {
				cp.HostDocs[j] = schema.CloneUnstructured(d)
			}
			if d == nil || d.GetKind() != "Deployment" {
				continue
			}
			dep, err := schema.FromUnstructured[appsv1.Deployment](d)
			if err != nil || dep == nil {
				return nil, fmt.Errorf("extension %q: decode Deployment/%s: %w", ext.Name, d.GetName(), err)
			}
			allDeps = append(allDeps, &decodedDep{extIdx: i, docIdx: j, ext: &cp, dep: dep})
			for k := range dep.Spec.Template.Spec.Containers {
				if cName := dep.Spec.Template.Spec.Containers[k].Name; cName != "" {
					availableTargets = append(availableTargets, fmt.Sprintf("%s:%s/%s", ext.Name, dep.Name, cName))
				}
			}
			for k := range dep.Spec.Template.Spec.InitContainers {
				if cName := dep.Spec.Template.Spec.InitContainers[k].Name; cName != "" {
					availableTargets = append(availableTargets, fmt.Sprintf("%s:%s/%s", ext.Name, dep.Name, cName))
				}
			}
		}
		cp.OverriddenContainers = make(map[[2]string]bool, len(ext.OverriddenContainers))
		maps.Copy(cp.OverriddenContainers, ext.OverriddenContainers)
		clonedExts[i] = &cp
	}

	type matchEntry struct {
		dd  *decodedDep
		ctr *corev1.Container
	}
	for _, ov := range parsed {
		var matches []matchEntry
		for _, dd := range allDeps {
			if ov.ExtensionName != "" && dd.ext.Name != ov.ExtensionName {
				continue
			}
			if dd.dep.Name != ov.DeploymentName {
				continue
			}
			for _, list := range [][]corev1.Container{
				dd.dep.Spec.Template.Spec.Containers,
				dd.dep.Spec.Template.Spec.InitContainers,
			} {
				for k := range list {
					if ov.ContainerName != "" && list[k].Name != ov.ContainerName {
						continue
					}
					matches = append(matches, matchEntry{dd: dd, ctr: &list[k]})
				}
			}
		}
		if len(matches) == 0 {
			avail := ""
			if len(availableTargets) > 0 {
				avail = " Available targets: " + strings.Join(availableTargets, ", ") + "."
			}
			return nil, fmt.Errorf("--extension-image target for deployment %q matched no extension container.%s", ov.DeploymentName, avail)
		}
		if len(matches) > 1 {
			cands := make([]string, len(matches))
			for i, m := range matches {
				cands[i] = fmt.Sprintf("%s:%s/%s", m.dd.ext.Name, m.dd.dep.Name, m.ctr.Name)
			}
			return nil, fmt.Errorf("--extension-image target for deployment %q is ambiguous; disambiguate with EXT:DEPLOYMENT/CONTAINER (%s)", ov.DeploymentName, strings.Join(cands, ", "))
		}
		m := matches[0]
		m.ctr.Image = ov.Image
		m.dd.dirty = true
		m.dd.ext.OverriddenContainers[[2]string{m.dd.dep.Name, m.ctr.Name}] = true
	}
	for _, dd := range allDeps {
		if !dd.dirty {
			continue
		}
		updated, err := schema.ObjectToUnstructuredForSSA(dd.dep, false)
		if err != nil {
			return nil, fmt.Errorf("extension %q: encode Deployment/%s: %w", dd.ext.Name, dd.dep.Name, err)
		}
		clonedExts[dd.extIdx].HostDocs[dd.docIdx] = updated
	}
	return clonedExts, nil
}
