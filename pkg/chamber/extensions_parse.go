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

func loadManifestPath(baseDir string, rawEntry any, fieldName string) ([]map[string]any, error) {
	relStr, ok := rawEntry.(string)
	if !ok || strings.TrimSpace(relStr) == "" {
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

	var docs []map[string]any
	for _, fpath := range files {
		rawBytes, rErr := os.ReadFile(fpath)
		if rErr != nil {
			return nil, fmt.Errorf("read %q: %w", fpath, rErr)
		}
		parsed, pErr := parseYAMLDocsStrict(string(rawBytes))
		if pErr != nil {
			return nil, fmt.Errorf("failed to parse YAML/JSON in %q: %w", fpath, pErr)
		}
		for idx, doc := range parsed {
			if strings.TrimSpace(schema.AnyToString(doc["kind"])) == "" || strings.TrimSpace(schema.AnyToString(doc["apiVersion"])) == "" {
				return nil, fmt.Errorf("%s document #%d: missing 'apiVersion' or 'kind'", fpath, idx)
			}
			docs = append(docs, doc)
		}
	}
	return docs, nil
}

func loadManifestList(baseDir string, rawEntries any, fieldName string) ([]map[string]any, error) {
	if rawEntries == nil {
		return nil, nil
	}
	items := schema.AsSlice(rawEntries)
	if items == nil {
		return nil, fmt.Errorf("%s must be a list of file/directory paths", fieldName)
	}
	var out []map[string]any
	for _, entry := range items {
		loaded, err := loadManifestPath(baseDir, entry, fieldName)
		if err != nil {
			return nil, err
		}
		out = append(out, loaded...)
	}
	return out, nil
}

func checkUnknownKeys(m map[string]any, allowed map[string]bool) []string {
	var bad []string
	for k := range m {
		if !allowed[k] {
			bad = append(bad, k)
		}
	}
	slices.Sort(bad)
	return bad
}

func parseExtensionStrList(raw any, fieldName string, validator func(string, string) (string, error)) ([]string, error) {
	if raw == nil {
		return nil, nil
	}
	items := schema.AsSlice(raw)
	if items == nil {
		return nil, fmt.Errorf("%s must be a list of strings", fieldName)
	}
	seen := make(map[string]bool)
	var out []string
	for _, item := range items {
		s, ok := item.(string)
		if !ok || strings.TrimSpace(s) == "" {
			return nil, fmt.Errorf("%s entries must be non-empty strings", fieldName)
		}
		val := strings.TrimSpace(s)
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

func parseAdmissionCheckPolicy(extName string, rawAC any, defined []DefinedAdmissionCheck) (ExtensionAdmissionCheckPolicy, error) {
	pol := ExtensionAdmissionCheckPolicy{
		PreserveControllers: map[string]bool{},
		PreserveNames:       map[string]bool{},
		DefinedChecks:       defined,
	}
	if rawAC == nil {
		return pol, nil
	}
	acMap := schema.AsMap(rawAC)
	if acMap == nil {
		return pol, fmt.Errorf("extension %q: spec.admissionChecks must be a mapping", extName)
	}
	if bad := checkUnknownKeys(acMap, allowedACPolicyKeys); len(bad) > 0 {
		return pol, fmt.Errorf("extension %q: unknown spec.admissionChecks key(s): %s", extName, strings.Join(bad, ", "))
	}
	ctrls, err := parseExtensionStrList(acMap["preserveControllers"], "spec.admissionChecks.preserveControllers", nil)
	if err != nil {
		return pol, err
	}
	for _, c := range ctrls {
		pol.PreserveControllers[c] = true
	}
	names, err := parseExtensionStrList(acMap["preserveNames"], "spec.admissionChecks.preserveNames", schema.ValidateDNSSubdomain)
	if err != nil {
		return pol, err
	}
	for _, n := range names {
		pol.PreserveNames[n] = true
	}
	if rawAttach := acMap["attachToClusterQueues"]; rawAttach != nil {
		items := schema.AsSlice(rawAttach)
		if items == nil {
			return pol, fmt.Errorf("extension %q: spec.admissionChecks.attachToClusterQueues must be a list", extName)
		}
		for idx, rawItem := range items {
			im := schema.AsMap(rawItem)
			if im == nil {
				return pol, fmt.Errorf("extension %q: spec.admissionChecks.attachToClusterQueues[%d] must be a mapping", extName, idx)
			}
			if bad := checkUnknownKeys(im, allowedAttachRuleKeys); len(bad) > 0 {
				return pol, fmt.Errorf("extension %q: unknown key(s) in attachToClusterQueues[%d]: %s", extName, idx, strings.Join(bad, ", "))
			}
			acName, err := schema.ValidateDNSSubdomain(schema.AnyToString(im["name"]), fmt.Sprintf("spec.admissionChecks.attachToClusterQueues[%d].name", idx))
			if err != nil {
				return pol, err
			}
			cqFilters, err := parseExtensionStrList(im["clusterQueues"], fmt.Sprintf("spec.admissionChecks.attachToClusterQueues[%d].clusterQueues", idx), schema.ValidateDNSSubdomain)
			if err != nil {
				return pol, err
			}
			flavorFilters, err := parseExtensionStrList(im["onFlavors"], fmt.Sprintf("spec.admissionChecks.attachToClusterQueues[%d].onFlavors", idx), schema.ValidateDNSSubdomain)
			if err != nil {
				return pol, err
			}
			pol.AttachRules = append(pol.AttachRules, AdmissionCheckAttachRule{
				Name:          acName,
				ClusterQueues: cqFilters,
				OnFlavors:     flavorFilters,
			})
		}
	}
	return pol, nil
}

func parseMetricsTargets(extName string, rawMetrics any) ([]ExtensionMetricsTarget, error) {
	if rawMetrics == nil {
		return nil, nil
	}
	items := schema.AsSlice(rawMetrics)
	if items == nil {
		return nil, fmt.Errorf("extension %q: spec.metrics must be a list", extName)
	}
	var targets []ExtensionMetricsTarget
	seenJobs := make(map[string]bool)
	for idx, rawItem := range items {
		im := schema.AsMap(rawItem)
		if im == nil {
			return nil, fmt.Errorf("extension %q: spec.metrics[%d] must be a mapping", extName, idx)
		}
		if bad := checkUnknownKeys(im, allowedMetricsKeys); len(bad) > 0 {
			return nil, fmt.Errorf("extension %q: unknown key(s) in spec.metrics[%d]: %s", extName, idx, strings.Join(bad, ", "))
		}
		svc, err := schema.ValidateDNSLabel(schema.AnyToString(im["service"]), fmt.Sprintf("spec.metrics[%d].service", idx))
		if err != nil {
			return nil, err
		}
		rawPort := im["port"]
		if _, isBool := rawPort.(bool); isBool {
			return nil, fmt.Errorf("extension %q: spec.metrics[%d].port must be an integer in 1..65535", extName, idx)
		}
		port, ok := exactInt(rawPort)
		if !ok || port < 1 || port > 65535 {
			return nil, fmt.Errorf("extension %q: spec.metrics[%d].port must be an integer in 1..65535", extName, idx)
		}
		schemeStr := strings.ToLower(strings.TrimSpace(schema.AnyToString(im["scheme"])))
		if schemeStr == "" {
			schemeStr = "http"
		}
		if schemeStr != "http" && schemeStr != "https" {
			return nil, fmt.Errorf("extension %q: spec.metrics[%d].scheme must be 'http' or 'https' (got %q)", extName, idx, schemeStr)
		}
		mPath := strings.TrimSpace(schema.AnyToString(im["path"]))
		if mPath == "" {
			mPath = "/metrics"
		}
		if !strings.HasPrefix(mPath, "/") {
			mPath = "/" + mPath
		}
		jobName := strings.TrimSpace(schema.AnyToString(im["jobName"]))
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

		authToken := false
		if rawAuth, hasAuth := im["authToken"]; hasAuth && rawAuth != nil {
			b, bOk := schema.AsBool(rawAuth)
			if !bOk {
				return nil, fmt.Errorf("extension %q: spec.metrics[%d].authToken must be a boolean", extName, idx)
			}
			authToken = b
		}
		targets = append(targets, ExtensionMetricsTarget{
			Service:   svc,
			Port:      port,
			Scheme:    schemeStr,
			Path:      mPath,
			JobName:   jobName,
			AuthToken: authToken,
		})
	}
	return targets, nil
}

func extractVirtualWebhookServices(docs []map[string]any, extName string) ([]VirtualWebhookService, error) {
	var out []VirtualWebhookService
	seen := make(map[VirtualWebhookService]bool)
	for _, doc := range docs {
		kind := schema.AsString(doc["kind"])
		if kind != "ValidatingWebhookConfiguration" && kind != "MutatingWebhookConfiguration" {
			continue
		}
		whCfgName := schema.MetaName(doc)
		if whCfgName == "" {
			whCfgName = "<unnamed>"
		}
		for _, wh := range schema.SliceOfMaps(doc["webhooks"]) {
			svcCfg := schema.AsMap(schema.AsMap(wh["clientConfig"])["service"])
			if svcCfg == nil {
				continue
			}
			ns, err := schema.ValidateDNSLabel(schema.AnyToString(svcCfg["namespace"]), fmt.Sprintf("extension '%s' %s/%s clientConfig.service.namespace", extName, kind, whCfgName))
			if err != nil {
				return nil, err
			}
			name, err := schema.ValidateDNSLabel(schema.AnyToString(svcCfg["name"]), fmt.Sprintf("extension '%s' %s/%s clientConfig.service.name", extName, kind, whCfgName))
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

func validateAndNormalizeHostDocs(extName string, hostDocs []map[string]any, hasCRDs, hasBootstrap bool) ([]map[string]any, []string, []string, error) {
	reservedCtrNames := map[string]bool{}
	if hasCRDs {
		reservedCtrNames[extCRDApplyInitContainer] = true
		reservedCtrNames[extCRDWaitInitContainer] = true
	}
	if hasBootstrap {
		reservedCtrNames[extBootstrapInitContainer] = true
	}

	normalized := make([]map[string]any, 0, len(hostDocs))
	var depNames, svcNames []string

	for _, doc := range hostDocs {
		cp := schema.DeepCopyMap(doc)
		kind := schema.AnyToString(cp["kind"])
		meta := schema.AsMap(cp["metadata"])
		if meta == nil {
			return nil, nil, nil, fmt.Errorf("extension %q: host %s metadata must be a mapping", extName, kind)
		}
		objName, err := schema.ValidateDNSSubdomain(schema.AnyToString(meta["name"]), fmt.Sprintf("extension '%s' host %s metadata.name", extName, kind))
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
		delete(meta, "namespace")
		cp["metadata"] = meta

		switch kind {
		case "Deployment":
			depName, err := schema.ValidateDNSLabel(objName, fmt.Sprintf("extension '%s' Deployment metadata.name", extName))
			if err != nil {
				return nil, nil, nil, err
			}
			spec := schema.AsMap(cp["spec"])
			if spec == nil {
				return nil, nil, nil, fmt.Errorf("extension %q: Deployment/%s is missing spec", extName, depName)
			}
			tpl := schema.AsMap(spec["template"])
			if tpl == nil {
				return nil, nil, nil, fmt.Errorf("extension %q: Deployment/%s is missing spec.template", extName, depName)
			}
			podSpec := schema.AsMap(tpl["spec"])
			if podSpec == nil {
				return nil, nil, nil, fmt.Errorf("extension %q: Deployment/%s is missing spec.template.spec", extName, depName)
			}
			delete(podSpec, "serviceAccountName")
			delete(podSpec, "serviceAccount")
			podSpec["automountServiceAccountToken"] = false
			if len(schema.AsSlice(podSpec["containers"])) == 0 {
				return nil, nil, nil, fmt.Errorf("extension %q: Deployment/%s must define at least one container", extName, depName)
			}
			if len(reservedCtrNames) > 0 {
				for _, ctrKey := range []string{"containers", "initContainers"} {
					for _, ctr := range schema.SliceOfMaps(podSpec[ctrKey]) {
						ctrName := strings.TrimSpace(schema.AnyToString(ctr["name"]))
						if reservedCtrNames[ctrName] {
							return nil, nil, nil, fmt.Errorf(
								"extension %q: Deployment/%s %s entry %q collides with generated extension initContainer name %q",
								extName, depName, ctrKey, ctrName, ctrName,
							)
						}
					}
				}
			}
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

	clonedExts := make([]*ChamberExtension, len(extensions))
	var availableTargets []string
	for i, ext := range extensions {
		cp := *ext
		cp.HostDocs = make([]map[string]any, len(ext.HostDocs))
		for j, d := range ext.HostDocs {
			cp.HostDocs[j] = schema.DeepCopyMap(d)
			if schema.AsString(d["kind"]) == "Deployment" {
				depName := schema.MetaName(d)
				podSpec := schema.AsMap(schema.AsMap(schema.AsMap(d["spec"])["template"])["spec"])
				for _, key := range []string{"containers", "initContainers"} {
					for _, ctr := range schema.SliceOfMaps(podSpec[key]) {
						if cName := schema.AnyToString(ctr["name"]); cName != "" {
							availableTargets = append(availableTargets, fmt.Sprintf("%s:%s/%s", ext.Name, depName, cName))
						}
					}
				}
			}
		}
		cp.OverriddenContainers = make(map[[2]string]bool, len(ext.OverriddenContainers))
		maps.Copy(cp.OverriddenContainers, ext.OverriddenContainers)
		clonedExts[i] = &cp
	}

	type matchEntry struct {
		ext *ChamberExtension
		dep string
		ctr map[string]any
	}
	for _, ov := range parsed {
		var matches []matchEntry
		for _, ext := range clonedExts {
			if ov.ExtensionName != "" && ext.Name != ov.ExtensionName {
				continue
			}
			for _, doc := range ext.HostDocs {
				if schema.AsString(doc["kind"]) != "Deployment" {
					continue
				}
				depName := schema.MetaName(doc)
				if depName != ov.DeploymentName {
					continue
				}
				podSpec := schema.AsMap(schema.AsMap(schema.AsMap(doc["spec"])["template"])["spec"])
				for _, key := range []string{"containers", "initContainers"} {
					for _, ctr := range schema.SliceOfMaps(podSpec[key]) {
						cName := schema.AnyToString(ctr["name"])
						if ov.ContainerName != "" && cName != ov.ContainerName {
							continue
						}
						matches = append(matches, matchEntry{ext: ext, dep: depName, ctr: ctr})
					}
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
				cands[i] = fmt.Sprintf("%s:%s/%s", m.ext.Name, m.dep, schema.AnyToString(m.ctr["name"]))
			}
			return nil, fmt.Errorf("--extension-image target for deployment %q is ambiguous; disambiguate with EXT:DEPLOYMENT/CONTAINER (%s)", ov.DeploymentName, strings.Join(cands, ", "))
		}
		m := matches[0]
		m.ctr["image"] = ov.Image
		m.ext.OverriddenContainers[[2]string{m.dep, schema.AnyToString(m.ctr["name"])}] = true
	}
	return clonedExts, nil
}
