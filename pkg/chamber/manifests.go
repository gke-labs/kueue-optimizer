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
	"math"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"

	"go.yaml.in/yaml/v3"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

const defaultKueueImageRepo = "us-central1-docker.pkg.dev/k8s-staging-images/kueue/kueue"

// PatchNamespaceManifest structurally sets metadata.name on all Namespace documents in nsPath,
// preserving leading comments.
func PatchNamespaceManifest(nsPath, namespace string) error {
	ns, err := schema.ValidateDNSLabel(namespace, "namespace")
	if err != nil {
		return err
	}
	rawBytes, err := os.ReadFile(nsPath)
	if err != nil {
		return fmt.Errorf("read %q: %w", nsPath, err)
	}
	rawText := string(rawBytes)
	header := LeadingYAMLHeader(rawText)
	docs, err := decodeYAMLNodeDocs(rawText)
	if err != nil {
		return fmt.Errorf("parse %q: %w", nsPath, err)
	}

	updated := false
	for _, doc := range docs {
		root := unwrapDocNode(doc)
		if root == nil || root.Kind != yaml.MappingNode {
			continue
		}
		if kNode, idx := mappingGet(root, "kind"); idx >= 0 && kNode.Value == "Namespace" {
			meta := mappingEnsureMap(root, "metadata")
			mappingSet(meta, "name", scalarStrNode(ns))
			updated = true
		}
	}
	if !updated {
		return fmt.Errorf("no Namespace manifest found in %s", nsPath)
	}
	body, err := encodeYAMLNodeDocs(docs)
	if err != nil {
		return fmt.Errorf("encode %q: %w", nsPath, err)
	}
	return os.WriteFile(nsPath, []byte(header+body), 0o644)
}

// PatchKustomizationNamespace structurally sets top-level namespace in a Kustomization YAML file,
// preserving leading comments and multiline patch block scalars.
func PatchKustomizationNamespace(kustPath, namespace string) error {
	ns, err := schema.ValidateDNSLabel(namespace, "namespace")
	if err != nil {
		return err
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
	mappingSet(root, "namespace", scalarStrNode(ns))
	body, err := encodeYAMLNodeDocs(docs)
	if err != nil {
		return fmt.Errorf("encode %q: %w", kustPath, err)
	}
	return os.WriteFile(kustPath, []byte(header+body), 0o644)
}

// PatchPrometheusScrapeInterval updates global.scrape_interval, global.evaluation_interval,
// and scrape_interval on every scrape_configs entry that already defines it.
func PatchPrometheusScrapeInterval(promPath, scrapeInterval string) error {
	interval := schema.NormalizeScrapeInterval(scrapeInterval)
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

	globalBlk := mappingEnsureMap(root, "global")
	mappingSet(globalBlk, "scrape_interval", scalarStrNode(interval))
	mappingSet(globalBlk, "evaluation_interval", scalarStrNode(interval))

	if scNode, idx := mappingGet(root, "scrape_configs"); idx >= 0 && scNode.Kind == yaml.SequenceNode {
		for _, item := range scNode.Content {
			if item.Kind == yaml.MappingNode {
				if _, hasSI := mappingGet(item, "scrape_interval"); hasSI >= 0 {
					mappingSet(item, "scrape_interval", scalarStrNode(interval))
				}
			}
		}
	}
	body, err := encodeYAMLNodeDocs(docs)
	if err != nil {
		return fmt.Errorf("encode %q: %w", promPath, err)
	}
	return os.WriteFile(promPath, []byte(header+body), 0o644)
}

// PatchChamberResourceProfile scales container CPU/memory requests and GOMEMLIMIT for "small" profile.
// Under "default", it is a no-op leaving deploy/base/*.yaml verbatim.
func PatchChamberResourceProfile(baseDst, resourceProfile string) error {
	profile, err := schema.NormalizeResourceProfile(resourceProfile)
	if err != nil {
		return err
	}
	if profile == schema.DefaultResourceProfile {
		return nil
	}

	matches, err := filepath.Glob(filepath.Join(baseDst, "*.yaml"))
	if err != nil {
		return fmt.Errorf("glob %q: %w", baseDst, err)
	}
	sort.Strings(matches)

	for _, yamlPath := range matches {
		baseName := filepath.Base(yamlPath)
		if baseName == "kustomization.yaml" || baseName == "namespace.yaml" {
			continue
		}
		rawBytes, err := os.ReadFile(yamlPath)
		if err != nil {
			return fmt.Errorf("read %q: %w", yamlPath, err)
		}
		rawText := string(rawBytes)
		header := LeadingYAMLHeader(rawText)
		docs, err := decodeYAMLNodeDocs(rawText)
		if err != nil {
			return fmt.Errorf("parse %q: %w", yamlPath, err)
		}
		if len(docs) == 0 {
			continue
		}

		changed := false
		for _, doc := range docs {
			root := unwrapDocNode(doc)
			if root == nil || root.Kind != yaml.MappingNode {
				continue
			}
			kNode, kIdx := mappingGet(root, "kind")
			if kIdx < 0 || kNode.Value != "Deployment" {
				continue
			}
			metaNode, mIdx := mappingGet(root, "metadata")
			if mIdx < 0 || metaNode.Kind != yaml.MappingNode {
				continue
			}
			nameNode, nIdx := mappingGet(metaNode, "name")
			if nIdx < 0 {
				continue
			}
			targetReq, ok := schema.SmallChamberResourceRequests[nameNode.Value]
			if !ok {
				continue
			}

			specNode, sIdx := mappingGet(root, "spec")
			if sIdx < 0 || specNode.Kind != yaml.MappingNode {
				continue
			}
			tplNode, tIdx := mappingGet(specNode, "template")
			if tIdx < 0 || tplNode.Kind != yaml.MappingNode {
				continue
			}
			podSpec, psIdx := mappingGet(tplNode, "spec")
			if psIdx < 0 || podSpec.Kind != yaml.MappingNode {
				continue
			}
			containers, cIdx := mappingGet(podSpec, "containers")
			if cIdx < 0 || containers.Kind != yaml.SequenceNode {
				continue
			}

			resKeys := make([]string, 0, len(targetReq))
			for rk := range targetReq {
				resKeys = append(resKeys, rk)
			}
			sort.Strings(resKeys)

			for _, ctr := range containers.Content {
				if ctr.Kind != yaml.MappingNode {
					continue
				}
				resNode := mappingEnsureMap(ctr, "resources")
				limNode, _ := mappingGet(resNode, "limits")
				reqNode := mappingEnsureMap(resNode, "requests")

				for _, resKey := range resKeys {
					desiredVal := targetReq[resKey]
					effVal := desiredVal
					if limNode != nil && limNode.Kind == yaml.MappingNode {
						if lv, lvIdx := mappingGet(limNode, resKey); lvIdx >= 0 && lv.Value != "" {
							desiredNum := schema.ParseK8sQuantity(desiredVal, resKey)
							limNum := schema.ParseK8sQuantity(lv.Value, resKey)
							if limNum > 0 && desiredNum > limNum {
								effVal = lv.Value
							}
						}
					}
					mappingSet(reqNode, resKey, scalarStrNode(effVal))
				}

				// Scale GOMEMLIMIT proportionally when memory request is shrunk (e.g. 256Mi -> 205MiB).
				envNode, envIdx := mappingGet(ctr, "env")
				reqMemNode, reqMemIdx := mappingGet(reqNode, "memory")
				if envIdx >= 0 && envNode.Kind == yaml.SequenceNode && reqMemIdx >= 0 && reqMemNode.Value != "" {
					reqMemGiB := schema.ParseK8sQuantity(reqMemNode.Value, "memory")
					if reqMemGiB > 0 {
						targetMiB := max(64, int(math.Round(reqMemGiB*1024.0*0.8)))
						for _, envItem := range envNode.Content {
							if envItem.Kind != yaml.MappingNode {
								continue
							}
							en, enIdx := mappingGet(envItem, "name")
							if enIdx < 0 || en.Value != "GOMEMLIMIT" {
								continue
							}
							curVal := ""
							if ev, evIdx := mappingGet(envItem, "value"); evIdx >= 0 {
								curVal = strings.TrimSpace(ev.Value)
							}
							curK8s := strings.TrimSuffix(curVal, "B")
							curGiB := 0.0
							if curK8s != "" {
								curGiB = schema.ParseK8sQuantity(curK8s, "memory")
							}
							if curGiB <= 0 || (curGiB*1024.0) > float64(targetMiB) {
								mappingSet(envItem, "value", scalarStrNode(fmt.Sprintf("%dMiB", targetMiB)))
							}
						}
					}
				}
				changed = true
			}
		}

		if changed {
			body, err := encodeYAMLNodeDocs(docs)
			if err != nil {
				return fmt.Errorf("encode %q: %w", yamlPath, err)
			}
			if err := os.WriteFile(yamlPath, []byte(header+body), 0o644); err != nil {
				return fmt.Errorf("write %q: %w", yamlPath, err)
			}
		}
	}
	return nil
}

var nodePortLineRe = regexp.MustCompile(`(?m)^([ \t]*nodePort:[ \t]*)\d+`)

// MatchYAMLSectionField returns the scalar value of fieldKey inside an indented YAML mapping sectionKey.
func MatchYAMLSectionField(yamlText, sectionKey, fieldKey string) (string, bool) {
	lines := strings.Split(yamlText, "\n")
	secPrefix := sectionKey + ":"
	fldPrefix := fieldKey + ":"
	for i := 0; i < len(lines); i++ {
		trimmed := strings.TrimLeft(lines[i], " \t")
		indent := len(lines[i]) - len(trimmed)
		afterDash := trimmed
		if strings.HasPrefix(afterDash, "- ") || strings.HasPrefix(afterDash, "-\t") {
			afterDash = strings.TrimLeft(afterDash[1:], " \t")
		}
		if !strings.HasPrefix(afterDash, secPrefix) {
			continue
		}
		rest := strings.TrimSpace(afterDash[len(secPrefix):])
		if rest != "" && !strings.HasPrefix(rest, "#") {
			continue
		}
		for j := i + 1; j < len(lines); j++ {
			if strings.TrimSpace(lines[j]) == "" {
				break
			}
			cTrim := strings.TrimLeft(lines[j], " \t")
			cIndent := len(lines[j]) - len(cTrim)
			if cIndent <= indent {
				break
			}
			if strings.HasPrefix(cTrim, fldPrefix) {
				val := strings.TrimSpace(cTrim[len(fldPrefix):])
				if idx := strings.IndexByte(val, '#'); idx >= 0 {
					val = strings.TrimSpace(val[:idx])
				}
				return val, true
			}
		}
	}
	return "", false
}

// ReplaceYAMLSectionField replaces the scalar value of fieldKey inside every YAML mapping sectionKey.
func ReplaceYAMLSectionField(yamlText, sectionKey, fieldKey, newValue string) string {
	lines := strings.Split(yamlText, "\n")
	secPrefix := sectionKey + ":"
	fldPrefix := fieldKey + ":"
	for i := 0; i < len(lines); i++ {
		trimmed := strings.TrimLeft(lines[i], " \t")
		indent := len(lines[i]) - len(trimmed)
		afterDash := trimmed
		if strings.HasPrefix(afterDash, "- ") || strings.HasPrefix(afterDash, "-\t") {
			afterDash = strings.TrimLeft(afterDash[1:], " \t")
		}
		if !strings.HasPrefix(afterDash, secPrefix) {
			continue
		}
		rest := strings.TrimSpace(afterDash[len(secPrefix):])
		if rest != "" && !strings.HasPrefix(rest, "#") {
			continue
		}
		for j := i + 1; j < len(lines); j++ {
			if strings.TrimSpace(lines[j]) == "" {
				break
			}
			cTrim := strings.TrimLeft(lines[j], " \t")
			cIndent := len(lines[j]) - len(cTrim)
			if cIndent <= indent {
				break
			}
			if strings.HasPrefix(cTrim, fldPrefix) {
				leadingWS := lines[j][:cIndent]
				lines[j] = leadingWS + fldPrefix + " " + newValue
				break
			}
		}
	}
	return strings.Join(lines, "\n")
}

// PatchRegistryManifest patches Service/kwok-registry nodePort and Deployment/kwok-registry memory limit/request.
func PatchRegistryManifest(baseDst string, nodePort int, memoryLimit string) error {
	regYAML := filepath.Join(baseDst, "registry.yaml")
	rawBytes, err := os.ReadFile(regYAML)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("read %q: %w", regYAML, err)
	}
	regText := string(rawBytes)
	header := LeadingYAMLHeader(regText)
	memLim := strings.TrimSpace(memoryLimit)

	docs, parseErr := decodeYAMLNodeDocs(regText)
	allFullK8s := parseErr == nil && len(docs) > 0
	if allFullK8s {
		for _, d := range docs {
			root := unwrapDocNode(d)
			if root == nil || root.Kind != yaml.MappingNode {
				allFullK8s = false
				break
			}
			_, hasKind := mappingGet(root, "kind")
			_, hasAPI := mappingGet(root, "apiVersion")
			if hasKind < 0 || hasAPI < 0 {
				allFullK8s = false
				break
			}
		}
	}

	if allFullK8s {
		for _, doc := range docs {
			root := unwrapDocNode(doc)
			kNode, _ := mappingGet(root, "kind")
			metaNode, _ := mappingGet(root, "metadata")
			var name string
			if metaNode != nil {
				if nNode, nIdx := mappingGet(metaNode, "name"); nIdx >= 0 {
					name = nNode.Value
				}
			}
			switch {
			case kNode.Value == "Service" && name == "kwok-registry":
				specNode, sIdx := mappingGet(root, "spec")
				if sIdx < 0 || specNode.Kind != yaml.MappingNode {
					continue
				}
				portsNode, pIdx := mappingGet(specNode, "ports")
				if pIdx < 0 || portsNode.Kind != yaml.SequenceNode {
					continue
				}
				for _, pe := range portsNode.Content {
					if pe.Kind != yaml.MappingNode {
						continue
					}
					_, hasNP := mappingGet(pe, "nodePort")
					portNode, hasPort := mappingGet(pe, "port")
					if hasNP >= 0 || (hasPort >= 0 && portNode.Value == "5000") {
						mappingSet(pe, "nodePort", scalarIntNode(nodePort))
						break
					}
				}
			case kNode.Value == "Deployment" && name == "kwok-registry" && memLim != "":
				specNode, sIdx := mappingGet(root, "spec")
				if sIdx < 0 {
					continue
				}
				tplNode, tIdx := mappingGet(specNode, "template")
				if tIdx < 0 {
					continue
				}
				podSpec, psIdx := mappingGet(tplNode, "spec")
				if psIdx < 0 || podSpec.Kind != yaml.MappingNode {
					continue
				}
				if vols, vIdx := mappingGet(podSpec, "volumes"); vIdx >= 0 && vols.Kind == yaml.SequenceNode {
					for _, vol := range vols.Content {
						if vol.Kind != yaml.MappingNode {
							continue
						}
						if ed, edIdx := mappingGet(vol, "emptyDir"); edIdx >= 0 && ed.Kind == yaml.MappingNode {
							mappingSet(ed, "sizeLimit", scalarStrNode(memLim))
						}
					}
				}
				if ctrs, cIdx := mappingGet(podSpec, "containers"); cIdx >= 0 && ctrs.Kind == yaml.SequenceNode {
					limGiB := schema.ParseK8sQuantity(memLim, "memory")
					for _, ctr := range ctrs.Content {
						if ctr.Kind != yaml.MappingNode {
							continue
						}
						resNode := mappingEnsureMap(ctr, "resources")
						limNode := mappingEnsureMap(resNode, "limits")
						mappingSet(limNode, "memory", scalarStrNode(memLim))
						if reqNode, rIdx := mappingGet(resNode, "requests"); rIdx >= 0 && reqNode.Kind == yaml.MappingNode {
							if rmNode, rmIdx := mappingGet(reqNode, "memory"); rmIdx >= 0 {
								reqGiB := schema.ParseK8sQuantity(rmNode.Value, "memory")
								if limGiB > 0 && reqGiB > limGiB {
									mappingSet(reqNode, "memory", scalarStrNode(memLim))
								}
							}
						}
					}
				}
			}
		}
		body, err := encodeYAMLNodeDocs(docs)
		if err != nil {
			return fmt.Errorf("encode %q: %w", regYAML, err)
		}
		return os.WriteFile(regYAML, []byte(header+body), 0o644)
	}

	// Fragment fallback for partial YAML snippets lacking full Kubernetes document headers.
	regText = nodePortLineRe.ReplaceAllString(regText, fmt.Sprintf("${1}%d", nodePort))
	if memLim != "" {
		regText = ReplaceYAMLSectionField(regText, "emptyDir", "sizeLimit", memLim)
		regText = ReplaceYAMLSectionField(regText, "limits", "memory", memLim)
		if curReq, ok := MatchYAMLSectionField(regText, "requests", "memory"); ok {
			reqGiB := schema.ParseK8sQuantity(curReq, "memory")
			limGiB := schema.ParseK8sQuantity(memLim, "memory")
			if limGiB > 0 && reqGiB > limGiB {
				regText = ReplaceYAMLSectionField(regText, "requests", "memory", memLim)
			}
		}
	}
	return os.WriteFile(regYAML, []byte(regText), 0o644)
}

// PatchKustomizeKueueImage updates container "manager" in kueue.yaml and removes any overriding
// Kustomize images entry for the default Kueue staging repo in kustomization.yaml.
func PatchKustomizeKueueImage(baseDst, imageRef string) error {
	ref := strings.TrimSpace(imageRef)
	if ref == "" {
		return nil
	}

	kueueYAML := filepath.Join(baseDst, "kueue.yaml")
	if rawBytes, err := os.ReadFile(kueueYAML); err == nil {
		rawText := string(rawBytes)
		header := LeadingYAMLHeader(rawText)
		docs, pErr := decodeYAMLNodeDocs(rawText)
		if pErr != nil {
			return fmt.Errorf("parse %q: %w", kueueYAML, pErr)
		}
		changed := false
		for _, doc := range docs {
			root := unwrapDocNode(doc)
			if root == nil || root.Kind != yaml.MappingNode {
				continue
			}
			kNode, kIdx := mappingGet(root, "kind")
			if kIdx < 0 || kNode.Value != "Deployment" {
				continue
			}
			specNode, _ := mappingGet(root, "spec")
			tplNode, _ := mappingGet(specNode, "template")
			podSpec, _ := mappingGet(tplNode, "spec")
			ctrs, cIdx := mappingGet(podSpec, "containers")
			if cIdx < 0 || ctrs.Kind != yaml.SequenceNode {
				continue
			}
			for _, ctr := range ctrs.Content {
				if ctr.Kind != yaml.MappingNode {
					continue
				}
				if cn, cnIdx := mappingGet(ctr, "name"); cnIdx >= 0 && cn.Value == "manager" {
					mappingSet(ctr, "image", scalarStrNode(ref))
					mappingSet(ctr, "imagePullPolicy", scalarStrNode("Always"))
					changed = true
				}
			}
		}
		if changed {
			body, eErr := encodeYAMLNodeDocs(docs)
			if eErr != nil {
				return fmt.Errorf("encode %q: %w", kueueYAML, eErr)
			}
			if wErr := os.WriteFile(kueueYAML, []byte(header+body), 0o644); wErr != nil {
				return fmt.Errorf("write %q: %w", kueueYAML, wErr)
			}
		}
	} else if !os.IsNotExist(err) {
		return fmt.Errorf("read %q: %w", kueueYAML, err)
	}

	kustYAML := filepath.Join(baseDst, "kustomization.yaml")
	if rawBytes, err := os.ReadFile(kustYAML); err == nil {
		rawText := string(rawBytes)
		header := LeadingYAMLHeader(rawText)
		docs, pErr := decodeYAMLNodeDocs(rawText)
		if pErr != nil {
			return fmt.Errorf("parse %q: %w", kustYAML, pErr)
		}
		if len(docs) > 0 {
			root := unwrapDocNode(docs[0])
			if imgs, imgIdx := mappingGet(root, "images"); imgIdx >= 0 && imgs.Kind == yaml.SequenceNode {
				filtered := make([]*yaml.Node, 0, len(imgs.Content))
				for _, item := range imgs.Content {
					if item.Kind == yaml.MappingNode {
						if nm, nmIdx := mappingGet(item, "name"); nmIdx >= 0 && nm.Value == defaultKueueImageRepo {
							continue
						}
					}
					filtered = append(filtered, item)
				}
				if len(filtered) != len(imgs.Content) {
					if len(filtered) > 0 {
						imgs.Content = filtered
					} else {
						mappingDelete(root, "images")
					}
					body, eErr := encodeYAMLNodeDocs(docs)
					if eErr != nil {
						return fmt.Errorf("encode %q: %w", kustYAML, eErr)
					}
					if wErr := os.WriteFile(kustYAML, []byte(header+body), 0o644); wErr != nil {
						return fmt.Errorf("write %q: %w", kustYAML, wErr)
					}
				}
			}
		}
	} else if !os.IsNotExist(err) {
		return fmt.Errorf("read %q: %w", kustYAML, err)
	}
	return nil
}
