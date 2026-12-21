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
	"slices"
	"strings"

	"go.yaml.in/yaml/v3"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

const defaultKueueImageRepo = "us-central1-docker.pkg.dev/k8s-staging-images/kueue/kueue"

func yamlDeploymentPodSpec(root *yaml.Node) *yaml.Node {
	specNode, sIdx := mappingGet(root, "spec")
	if sIdx < 0 || specNode.Kind != yaml.MappingNode {
		return nil
	}
	tplNode, tIdx := mappingGet(specNode, "template")
	if tIdx < 0 || tplNode.Kind != yaml.MappingNode {
		return nil
	}
	podSpec, psIdx := mappingGet(tplNode, "spec")
	if psIdx < 0 || podSpec.Kind != yaml.MappingNode {
		return nil
	}
	return podSpec
}

// PatchNamespaceManifest structurally sets metadata.name on all Namespace documents in nsPath,
// preserving leading comments.
func PatchNamespaceManifest(nsPath, namespace string) error {
	ns, err := schema.ValidateDNSLabel(namespace, "namespace")
	if err != nil {
		return err
	}
	_, err = mutateYAMLFile(nsPath, false, "", func(docs []*yaml.Node) ([]*yaml.Node, bool, error) {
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
			return nil, false, fmt.Errorf("no Namespace manifest found in %s", nsPath)
		}
		return docs, true, nil
	})
	return err
}

// PatchKustomizationNamespace structurally sets top-level namespace in a Kustomization YAML file,
// preserving leading comments and multiline patch block scalars.
func PatchKustomizationNamespace(kustPath, namespace string) error {
	ns, err := schema.ValidateDNSLabel(namespace, "namespace")
	if err != nil {
		return err
	}
	return mutateYAMLMappingFile(kustPath, "", func(root *yaml.Node) error {
		mappingSet(root, "namespace", scalarStrNode(ns))
		return nil
	})
}

// PatchPrometheusScrapeInterval updates global.scrape_interval, global.evaluation_interval,
// and scrape_interval on every scrape_configs entry that already defines it.
func PatchPrometheusScrapeInterval(promPath, scrapeInterval string) error {
	interval := schema.NormalizeScrapeInterval(scrapeInterval)
	return mutateYAMLMappingFile(promPath, "", func(root *yaml.Node) error {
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
		return nil
	})
}

// PatchChamberResourceProfile scales container CPU/memory requests for the "small" profile.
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
	slices.Sort(matches)

	for _, yamlPath := range matches {
		baseName := filepath.Base(yamlPath)
		if baseName == "kustomization.yaml" || baseName == "namespace.yaml" {
			continue
		}
		_, err := mutateYAMLFile(yamlPath, false, "", func(docs []*yaml.Node) ([]*yaml.Node, bool, error) {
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
				podSpec := yamlDeploymentPodSpec(root)
				if podSpec == nil {
					continue
				}
				applyReqToContainer := func(ctr *yaml.Node, targetReq map[string]string) {
					resNode := mappingEnsureMap(ctr, "resources")
					limNode, _ := mappingGet(resNode, "limits")
					reqNode := mappingEnsureMap(resNode, "requests")

					for _, resKey := range schema.SortedKeys(targetReq) {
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
					changed = true
				}

				if nameNode.Value == schema.SinglePodChamberDeploymentName {
					for _, listKey := range []string{"initContainers", "containers"} {
						ctrs, cIdx := mappingGet(podSpec, listKey)
						if cIdx < 0 || ctrs.Kind != yaml.SequenceNode {
							continue
						}
						for _, ctr := range ctrs.Content {
							if ctr.Kind != yaml.MappingNode {
								continue
							}
							cn, cnIdx := mappingGet(ctr, "name")
							if cnIdx < 0 {
								continue
							}
							if targetReq, ok := schema.SmallSinglePodChamberContainerRequests[cn.Value]; ok {
								applyReqToContainer(ctr, targetReq)
							}
						}
					}
					continue
				}

				targetReq, ok := schema.SmallChamberResourceRequests[nameNode.Value]
				if !ok {
					continue
				}
				containers, cIdx := mappingGet(podSpec, "containers")
				if cIdx < 0 || containers.Kind != yaml.SequenceNode {
					continue
				}
				for _, ctr := range containers.Content {
					if ctr.Kind != yaml.MappingNode {
						continue
					}
					applyReqToContainer(ctr, targetReq)
				}
			}
			return docs, changed, nil
		})
		if err != nil {
			return err
		}
	}
	return nil
}

// PatchComponentResourceProfiles applies optional per-component sizing profile overrides
// ("small", "default", "large", "xlarge") for kwok-kube-apiserver, kwok-etcd, and
// kueue-controller-manager independently of the chamber-wide --resource-profile baseline.
func PatchComponentResourceProfiles(baseDst, apiServerProfile, etcdProfile, kueueProfile string) error {
	overrides := []struct {
		file       string
		deployment string
		container  string
		profile    string
		flagName   string
	}{
		{file: "kube-apiserver.yaml", deployment: "kwok-kube-apiserver", container: "kube-apiserver", profile: apiServerProfile, flagName: "--apiserver-resource-profile"},
		{file: "etcd.yaml", deployment: "kwok-etcd", container: "etcd", profile: etcdProfile, flagName: "--etcd-resource-profile"},
		{file: "kueue.yaml", deployment: "kueue-controller-manager", container: "manager", profile: kueueProfile, flagName: "--kueue-resource-profile"},
	}

	_, singlePodStatErr := os.Stat(filepath.Join(baseDst, "chamber.yaml"))
	isSinglePod := singlePodStatErr == nil

	for _, ov := range overrides {
		norm, err := schema.NormalizeComponentResourceProfile(ov.profile, ov.flagName)
		if err != nil {
			return err
		}
		if norm == "" {
			continue
		}
		spec, ok := schema.ComponentResourceProfiles[ov.deployment][norm]
		if !ok {
			return fmt.Errorf("no resource profile %q defined for %s", norm, ov.deployment)
		}
		targetFile := ov.file
		targetDep := ov.deployment
		listKeys := []string{"containers"}
		if isSinglePod {
			targetFile = "chamber.yaml"
			targetDep = schema.SinglePodChamberDeploymentName
			listKeys = []string{"initContainers", "containers"}
		}
		yamlPath := filepath.Join(baseDst, targetFile)
		_, err = mutateYAMLFile(yamlPath, true, "", func(docs []*yaml.Node) ([]*yaml.Node, bool, error) {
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
				if nIdx < 0 || nameNode.Value != targetDep {
					continue
				}
				podSpec := yamlDeploymentPodSpec(root)
				if podSpec == nil {
					continue
				}
				for _, lk := range listKeys {
					ctrs, cIdx := mappingGet(podSpec, lk)
					if cIdx < 0 || ctrs.Kind != yaml.SequenceNode {
						continue
					}
					for _, ctr := range ctrs.Content {
						if ctr.Kind != yaml.MappingNode {
							continue
						}
						if cn, cnIdx := mappingGet(ctr, "name"); cnIdx >= 0 && ov.container != "" && cn.Value != ov.container {
							continue
						}
						resNode := mappingEnsureMap(ctr, "resources")
						if len(spec.Requests) > 0 {
							reqNode := mappingEnsureMap(resNode, "requests")
							for _, rk := range schema.SortedKeys(spec.Requests) {
								mappingSet(reqNode, rk, scalarStrNode(spec.Requests[rk]))
							}
						}
						if len(spec.Limits) > 0 {
							limNode := mappingEnsureMap(resNode, "limits")
							if _, hasCPU := spec.Limits["cpu"]; !hasCPU {
								mappingDelete(limNode, "cpu")
							}
							for _, rk := range schema.SortedKeys(spec.Limits) {
								mappingSet(limNode, rk, scalarStrNode(spec.Limits[rk]))
							}
						}
						if spec.EtcdQuotaBackendBytes != "" {
							argsNode, aIdx := mappingGet(ctr, "args")
							if aIdx >= 0 && argsNode.Kind == yaml.SequenceNode {
								wantArg := "--quota-backend-bytes=" + spec.EtcdQuotaBackendBytes
								updatedQuota := false
								for _, arg := range argsNode.Content {
									if arg.Kind == yaml.ScalarNode && strings.HasPrefix(arg.Value, "--quota-backend-bytes=") {
										arg.Value = wantArg
										updatedQuota = true
										break
									}
								}
								if !updatedQuota {
									argsNode.Content = append(argsNode.Content, scalarStrNode(wantArg))
								}
							}
						}
						if spec.GoMemLimit != "" {
							envNode, eIdx := mappingGet(ctr, "env")
							if eIdx < 0 || envNode.Kind != yaml.SequenceNode {
								envNode = &yaml.Node{Kind: yaml.SequenceNode, Tag: "!!seq"}
								mappingSet(ctr, "env", envNode)
							}
							updatedEnv := false
							for _, item := range envNode.Content {
								if item.Kind != yaml.MappingNode {
									continue
								}
								if en, enIdx := mappingGet(item, "name"); enIdx >= 0 && en.Value == "GOMEMLIMIT" {
									mappingSet(item, "value", scalarStrNode(spec.GoMemLimit))
									updatedEnv = true
									break
								}
							}
							if !updatedEnv {
								envEntry := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
								mappingSet(envEntry, "name", scalarStrNode("GOMEMLIMIT"))
								mappingSet(envEntry, "value", scalarStrNode(spec.GoMemLimit))
								envNode.Content = append(envNode.Content, envEntry)
							}
						}
						changed = true
					}
				}
				if spec.EtcdTmpfsSizeLimit != "" {
					if vols, vIdx := mappingGet(podSpec, "volumes"); vIdx >= 0 && vols.Kind == yaml.SequenceNode {
						for _, vol := range vols.Content {
							if vol.Kind != yaml.MappingNode {
								continue
							}
							if vn, vnIdx := mappingGet(vol, "name"); vnIdx >= 0 && vn.Value == "etcd-data" {
								ed := mappingEnsureMap(vol, "emptyDir")
								mappingSet(ed, "sizeLimit", scalarStrNode(spec.EtcdTmpfsSizeLimit))
								changed = true
								break
							}
						}
					}
				}
			}
			return docs, changed, nil
		})
		if err != nil {
			return err
		}
	}
	return nil
}

// PatchKueuePprofManifest exposes the internal pprof TCP port (default 6060) on Service/kwok-kueue
// and Deployment/kueue-controller-manager (or Deployment/kwok-chamber in single-pod mode).
func PatchKueuePprofManifest(baseDst string, port int) error {
	if port <= 0 {
		port = schema.DefaultKueuePprofPort
	}
	for _, fname := range []string{"kueue.yaml", "chamber.yaml"} {
		_, err := mutateYAMLFile(filepath.Join(baseDst, fname), true, "", func(docs []*yaml.Node) ([]*yaml.Node, bool, error) {
			changed := false
			for _, doc := range docs {
				root := unwrapDocNode(doc)
				if root == nil || root.Kind != yaml.MappingNode {
					continue
				}
				kNode, kIdx := mappingGet(root, "kind")
				if kIdx < 0 {
					continue
				}
				metaNode, _ := mappingGet(root, "metadata")
				name := ""
				if metaNode != nil {
					if nNode, nIdx := mappingGet(metaNode, "name"); nIdx >= 0 {
						name = nNode.Value
					}
				}
				switch {
				case kNode.Value == "Service" && name == "kwok-kueue":
					specNode, sIdx := mappingGet(root, "spec")
					if sIdx < 0 || specNode.Kind != yaml.MappingNode {
						continue
					}
					portsNode, pIdx := mappingGet(specNode, "ports")
					if pIdx < 0 || portsNode.Kind != yaml.SequenceNode {
						portsNode = &yaml.Node{Kind: yaml.SequenceNode, Tag: "!!seq"}
						mappingSet(specNode, "ports", portsNode)
					}
					exists := false
					for _, pe := range portsNode.Content {
						if pe.Kind == yaml.MappingNode {
							if pn, pnIdx := mappingGet(pe, "name"); pnIdx >= 0 && pn.Value == "pprof" {
								mappingSet(pe, "port", scalarIntNode(port))
								mappingSet(pe, "targetPort", scalarIntNode(port))
								exists = true
								changed = true
								break
							}
						}
					}
					if !exists {
						entry := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
						mappingSet(entry, "name", scalarStrNode("pprof"))
						mappingSet(entry, "port", scalarIntNode(port))
						mappingSet(entry, "targetPort", scalarIntNode(port))
						mappingSet(entry, "protocol", scalarStrNode("TCP"))
						portsNode.Content = append(portsNode.Content, entry)
						changed = true
					}
				case kNode.Value == "Deployment" && (name == "kueue-controller-manager" || name == schema.SinglePodChamberDeploymentName):
					podSpec := yamlDeploymentPodSpec(root)
					if podSpec == nil {
						continue
					}
					ctrs, cIdx := mappingGet(podSpec, "containers")
					if cIdx < 0 || ctrs.Kind != yaml.SequenceNode {
						continue
					}
					for _, ctr := range ctrs.Content {
						if ctr.Kind != yaml.MappingNode {
							continue
						}
						if cn, cnIdx := mappingGet(ctr, "name"); cnIdx < 0 || cn.Value != "manager" {
							continue
						}
						portsNode, pIdx := mappingGet(ctr, "ports")
						if pIdx < 0 || portsNode.Kind != yaml.SequenceNode {
							portsNode = &yaml.Node{Kind: yaml.SequenceNode, Tag: "!!seq"}
							mappingSet(ctr, "ports", portsNode)
						}
						exists := false
						for _, pe := range portsNode.Content {
							if pe.Kind == yaml.MappingNode {
								if pn, pnIdx := mappingGet(pe, "name"); pnIdx >= 0 && pn.Value == "pprof" {
									mappingSet(pe, "containerPort", scalarIntNode(port))
									exists = true
									changed = true
									break
								}
							}
						}
						if !exists {
							entry := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
							mappingSet(entry, "name", scalarStrNode("pprof"))
							mappingSet(entry, "containerPort", scalarIntNode(port))
							mappingSet(entry, "protocol", scalarStrNode("TCP"))
							portsNode.Content = append(portsNode.Content, entry)
							changed = true
						}
					}
				}
			}
			return docs, changed, nil
		})
		if err != nil {
			return err
		}
	}
	return nil
}

// registryTmpfsSizeLimit computes an emptyDir(medium: Memory) sizeLimit strictly below the
// container memory limit so the registry binary retains headroom (512Mi, or 25% for small limits)
// and hits ENOSPC cleanly rather than OOMKill. Returns an error if memLim is invalid or < 2Ki.
func registryTmpfsSizeLimit(memLim string) (string, error) {
	limGiB := schema.ParseK8sQuantity(memLim, "memory")
	if limGiB <= 0 {
		return "", fmt.Errorf("invalid registry memory limit %q: must be a positive Kubernetes memory quantity", memLim)
	}
	limKiB := int64(math.Floor(limGiB * 1024.0 * 1024.0))
	if limKiB < 2 {
		return "", fmt.Errorf("registry memory limit %q is too small (minimum 2Ki required to reserve tmpfs headroom)", memLim)
	}
	headroomKiB := min(int64(512*1024), max(int64(1), limKiB/4))
	tmpfsKiB := limKiB - headroomKiB
	if tmpfsKiB >= 1024 && tmpfsKiB%1024 == 0 {
		return fmt.Sprintf("%dMi", tmpfsKiB/1024), nil
	}
	return fmt.Sprintf("%dKi", tmpfsKiB), nil
}

// PatchRegistryManifest patches Service/kwok-registry nodePort and registry container/tmpfs
// memory limits across registry.yaml (multi-pod) and/or chamber.yaml (single-pod).
func PatchRegistryManifest(baseDst string, nodePort int, memoryLimit string) error {
	memLim := strings.TrimSpace(memoryLimit)
	var tmpfsLim string
	var limGiB float64
	if memLim != "" {
		var err error
		tmpfsLim, err = registryTmpfsSizeLimit(memLim)
		if err != nil {
			return err
		}
		limGiB = schema.ParseK8sQuantity(memLim, "memory")
	}

	patchOne := func(yamlPath string) error {
		rawBytes, err := os.ReadFile(yamlPath)
		if err != nil {
			if os.IsNotExist(err) {
				return nil
			}
			return fmt.Errorf("read %q: %w", yamlPath, err)
		}
		regText := string(rawBytes)
		header := LeadingYAMLHeader(regText)
		docs, err := decodeYAMLNodeDocs(regText)
		if err != nil {
			return fmt.Errorf("parse %q: %w", yamlPath, err)
		}
		for _, doc := range docs {
			root := unwrapDocNode(doc)
			if root == nil || root.Kind != yaml.MappingNode {
				continue
			}
			kNode, kIdx := mappingGet(root, "kind")
			if kIdx < 0 {
				continue
			}
			metaNode, _ := mappingGet(root, "metadata")
			var name string
			if metaNode != nil {
				if nNode, nIdx := mappingGet(metaNode, "name"); nIdx >= 0 {
					name = nNode.Value
				}
			}
			switch {
			case kNode.Value == "Service" && name == "kwok-registry" && nodePort > 0:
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
			case kNode.Value == "Deployment" && (name == "kwok-registry" || name == schema.SinglePodChamberDeploymentName) && memLim != "":
				isSinglePod := name == schema.SinglePodChamberDeploymentName
				podSpec := yamlDeploymentPodSpec(root)
				if podSpec == nil {
					continue
				}
				if vols, vIdx := mappingGet(podSpec, "volumes"); vIdx >= 0 && vols.Kind == yaml.SequenceNode {
					for _, vol := range vols.Content {
						if vol.Kind != yaml.MappingNode {
							continue
						}
						if isSinglePod {
							if vn, vnIdx := mappingGet(vol, "name"); vnIdx < 0 || vn.Value != "registry-storage" {
								continue
							}
						}
						if ed, edIdx := mappingGet(vol, "emptyDir"); edIdx >= 0 && ed.Kind == yaml.MappingNode {
							if med, mIdx := mappingGet(ed, "medium"); mIdx >= 0 && med.Value == "Memory" {
								mappingSet(ed, "sizeLimit", scalarStrNode(tmpfsLim))
							}
						}
					}
				}
				if ctrs, cIdx := mappingGet(podSpec, "containers"); cIdx >= 0 && ctrs.Kind == yaml.SequenceNode {
					for _, ctr := range ctrs.Content {
						if ctr.Kind != yaml.MappingNode {
							continue
						}
						if isSinglePod {
							if cn, cnIdx := mappingGet(ctr, "name"); cnIdx < 0 || cn.Value != "registry" {
								continue
							}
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
			return fmt.Errorf("encode %q: %w", yamlPath, err)
		}
		return os.WriteFile(yamlPath, []byte(header+body), 0o644)
	}

	for _, fname := range []string{"registry.yaml", "chamber.yaml"} {
		if err := patchOne(filepath.Join(baseDst, fname)); err != nil {
			return err
		}
	}
	return nil
}

// PatchKustomizeKueueImage updates container "manager" in kueue.yaml and/or chamber.yaml and removes
// any overriding Kustomize images entry for the default Kueue staging repo in kustomization.yaml.
func PatchKustomizeKueueImage(baseDst, imageRef string) error {
	ref := strings.TrimSpace(imageRef)
	if ref == "" {
		return nil
	}

	for _, fname := range []string{"kueue.yaml", "chamber.yaml"} {
		_, err := mutateYAMLFile(filepath.Join(baseDst, fname), true, "", func(docs []*yaml.Node) ([]*yaml.Node, bool, error) {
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
				podSpec := yamlDeploymentPodSpec(root)
				if podSpec == nil {
					continue
				}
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
			return docs, changed, nil
		})
		if err != nil {
			return err
		}
	}

	_, err := mutateYAMLFile(filepath.Join(baseDst, "kustomization.yaml"), true, "", func(docs []*yaml.Node) ([]*yaml.Node, bool, error) {
		if len(docs) == 0 {
			return docs, false, nil
		}
		root := unwrapDocNode(docs[0])
		imgs, imgIdx := mappingGet(root, "images")
		if imgIdx < 0 || imgs.Kind != yaml.SequenceNode {
			return docs, false, nil
		}
		filtered := make([]*yaml.Node, 0, len(imgs.Content))
		for _, item := range imgs.Content {
			if item.Kind == yaml.MappingNode {
				if nm, nmIdx := mappingGet(item, "name"); nmIdx >= 0 && nm.Value == defaultKueueImageRepo {
					continue
				}
			}
			filtered = append(filtered, item)
		}
		if len(filtered) == len(imgs.Content) {
			return docs, false, nil
		}
		if len(filtered) > 0 {
			imgs.Content = filtered
		} else {
			mappingDelete(root, "images")
		}
		return docs, true, nil
	})
	return err
}
