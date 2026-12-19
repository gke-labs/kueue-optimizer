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
	"path/filepath"
	"strings"

	"go.yaml.in/yaml/v3"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

const (
	singlePodJobSetHealthAddr  = ":8083"
	singlePodJobSetMetricsAddr = ":8444"
	singlePodJobSetWebhookPort = 9444
)

var multiPodManifestFiles = []string{
	"etcd.yaml",
	"kube-apiserver.yaml",
	"kube-controller-manager.yaml",
	"kube-scheduler.yaml",
	"kwok-controller.yaml",
	"jobset.yaml",
	"kueue.yaml",
	"prometheus.yaml",
}

// prepareSinglePodDeployDir converts a staged deploy/base directory into the opt-in
// single-pod chamber layout (Deployment/kwok-chamber with loopback 127.0.0.1 traffic).
// When keepStandaloneRegistry is true (a local image was pre-staged into standalone
// Deployment/kwok-registry before chamber deploy), registry.yaml is retained and the
// in-pod registry container/Services are stripped from chamber.yaml so kubelet pulls
// local images from the already-running registry without restarting it.
func prepareSinglePodDeployDir(baseDst, deployDir string, keepStandaloneRegistry bool) error {
	srcChamber := filepath.Join(deployDir, "single-pod", "chamber.yaml")
	rawChamber, err := os.ReadFile(srcChamber)
	if err != nil {
		return fmt.Errorf("read single-pod manifest %q: %w", srcChamber, err)
	}
	dstChamber := filepath.Join(baseDst, "chamber.yaml")
	if err := os.WriteFile(dstChamber, rawChamber, 0o644); err != nil {
		return fmt.Errorf("write staged %q: %w", dstChamber, err)
	}

	// Remove superseded multi-pod Deployment manifests from staged baseDst.
	for _, fname := range multiPodManifestFiles {
		_ = os.Remove(filepath.Join(baseDst, fname))
	}
	if !keepStandaloneRegistry {
		_ = os.Remove(filepath.Join(baseDst, "registry.yaml"))
	} else {
		if err := stripRegistryFromSinglePodChamber(dstChamber); err != nil {
			return err
		}
	}

	// Stage loopback-kubeconfig alongside kubeconfig in Secret/kwok-pki so containers
	// inside Deployment/kwok-chamber use 127.0.0.1:6443 while external Pods (extensions,
	// sample-queues Job, or fallback testrunner Pods) keep using kwok-kube-apiserver:6443.
	rawKC, err := os.ReadFile(filepath.Join(baseDst, "pki", "kubeconfig"))
	if err != nil {
		return fmt.Errorf("read staged pki/kubeconfig for single-pod loopback: %w", err)
	}
	loopbackKC := strings.ReplaceAll(string(rawKC), "https://kwok-kube-apiserver:6443", "https://127.0.0.1:6443")
	if err := WriteFileMode(filepath.Join(baseDst, "pki", "loopback-kubeconfig"), []byte(loopbackKC), 0o600); err != nil {
		return fmt.Errorf("write staged pki/loopback-kubeconfig: %w", err)
	}

	// Rewrite staged kustomization.yaml: switch resources to chamber.yaml, add
	// pki/loopback-kubeconfig to Secret/kwok-pki, and drop multi-pod Deployment patches.
	if err := patchKustomizationForSinglePod(filepath.Join(baseDst, "kustomization.yaml"), keepStandaloneRegistry); err != nil {
		return err
	}

	// Move JobSet ports inside the shared pod network namespace to 9444/8444/8083
	// so they do not collide with Kueue on 9443/8443/8081.
	if err := patchJobSetConfigForSinglePod(filepath.Join(baseDst, "config", "jobset_controller_manager_config.yaml")); err != nil {
		return err
	}

	// Point Prometheus scrape targets at 127.0.0.1 while keeping TLS server_name intact.
	if err := patchPrometheusTargetsForSinglePod(filepath.Join(baseDst, "config", "prometheus.yaml")); err != nil {
		return err
	}

	// Route virtual-cluster ExternalName Services and JobSet webhooks over localhost / port 9444.
	if err := patchBootstrapManifestsForSinglePod(filepath.Join(baseDst, "manifests")); err != nil {
		return err
	}
	return nil
}

func stripRegistryFromSinglePodChamber(chamberYAML string) error {
	_, err := mutateYAMLFile(chamberYAML, false, "", func(docs []*yaml.Node) ([]*yaml.Node, bool, error) {
		out := make([]*yaml.Node, 0, len(docs))
		for _, doc := range docs {
			root := unwrapDocNode(doc)
			if root == nil || root.Kind != yaml.MappingNode {
				out = append(out, doc)
				continue
			}
			kNode, kIdx := mappingGet(root, "kind")
			metaNode, _ := mappingGet(root, "metadata")
			name := ""
			if metaNode != nil {
				if nNode, nIdx := mappingGet(metaNode, "name"); nIdx >= 0 {
					name = nNode.Value
				}
			}
			if kIdx >= 0 && kNode.Value == "Service" && (name == "kwok-registry" || name == "registry") {
				continue
			}
			if kIdx >= 0 && kNode.Value == "Deployment" && name == schema.SinglePodChamberDeploymentName {
				if podSpec := yamlDeploymentPodSpec(root); podSpec != nil {
					if ctrs, cIdx := mappingGet(podSpec, "containers"); cIdx >= 0 && ctrs.Kind == yaml.SequenceNode {
						filtered := make([]*yaml.Node, 0, len(ctrs.Content))
						for _, ctr := range ctrs.Content {
							if ctr.Kind == yaml.MappingNode {
								if cn, cnIdx := mappingGet(ctr, "name"); cnIdx >= 0 && cn.Value == "registry" {
									continue
								}
							}
							filtered = append(filtered, ctr)
						}
						ctrs.Content = filtered
					}
					if vols, vIdx := mappingGet(podSpec, "volumes"); vIdx >= 0 && vols.Kind == yaml.SequenceNode {
						filtered := make([]*yaml.Node, 0, len(vols.Content))
						for _, vol := range vols.Content {
							if vol.Kind == yaml.MappingNode {
								if vn, vnIdx := mappingGet(vol, "name"); vnIdx >= 0 && vn.Value == "registry-storage" {
									continue
								}
							}
							filtered = append(filtered, vol)
						}
						vols.Content = filtered
					}
				}
			}
			out = append(out, doc)
		}
		return out, true, nil
	})
	return err
}

func patchKustomizationForSinglePod(kustPath string, keepStandaloneRegistry bool) error {
	return mutateYAMLMappingFile(kustPath, "", func(root *yaml.Node) error {
		resList := []string{"namespace.yaml"}
		if keepStandaloneRegistry {
			resList = append(resList, "registry.yaml")
		}
		resList = append(resList, "chamber.yaml")
		resNode, err := encodeValueToNode(resList)
		if err != nil {
			return err
		}
		mappingSet(root, "resources", resNode)
		mappingDelete(root, "patches")

		if secGen, sIdx := mappingGet(root, "secretGenerator"); sIdx >= 0 && secGen.Kind == yaml.SequenceNode {
			for _, item := range secGen.Content {
				if item.Kind != yaml.MappingNode {
					continue
				}
				if nm, nmIdx := mappingGet(item, "name"); nmIdx < 0 || nm.Value != schema.PKISecretName {
					continue
				}
				filesNode := mappingEnsureSeq(item, "files")
				hasLoopback := false
				for _, f := range filesNode.Content {
					if f.Value == "pki/loopback-kubeconfig" {
						hasLoopback = true
						break
					}
				}
				if !hasLoopback {
					filesNode.Content = append(filesNode.Content, scalarStrNode("pki/loopback-kubeconfig"))
				}
			}
		}
		return nil
	})
}

func patchJobSetConfigForSinglePod(cfgPath string) error {
	return mutateYAMLMappingFile(cfgPath, "", func(root *yaml.Node) error {
		mappingSet(mappingEnsureMap(root, "health"), "healthProbeBindAddress", scalarStrNode(singlePodJobSetHealthAddr))
		mappingSet(mappingEnsureMap(root, "metrics"), "bindAddress", scalarStrNode(singlePodJobSetMetricsAddr))
		mappingSet(mappingEnsureMap(root, "webhook"), "port", scalarIntNode(singlePodJobSetWebhookPort))
		return nil
	})
}

func patchPrometheusTargetsForSinglePod(promPath string) error {
	return mutateYAMLMappingFile(promPath, "", func(root *yaml.Node) error {
		scNode, sIdx := mappingGet(root, "scrape_configs")
		if sIdx < 0 || scNode.Kind != yaml.SequenceNode {
			return nil
		}
		for _, job := range scNode.Content {
			if job.Kind != yaml.MappingNode {
				continue
			}
			statics, stIdx := mappingGet(job, "static_configs")
			if stIdx < 0 || statics.Kind != yaml.SequenceNode {
				continue
			}
			for _, st := range statics.Content {
				if st.Kind != yaml.MappingNode {
					continue
				}
				targets, tIdx := mappingGet(st, "targets")
				if tIdx < 0 || targets.Kind != yaml.SequenceNode {
					continue
				}
				for _, tgt := range targets.Content {
					switch tgt.Value {
					case "kwok-kueue:8443":
						tgt.Value = "127.0.0.1:8443"
					case "kwok-kube-apiserver:6443":
						tgt.Value = "127.0.0.1:6443"
					}
				}
			}
		}
		return nil
	})
}

func patchBootstrapManifestsForSinglePod(manifestsDir string) error {
	// 1. jobset-bootstrap.yaml: ExternalName kwok-jobset -> localhost, webhook port 9443 -> 9444.
	jsBootPath := filepath.Join(manifestsDir, "jobset-bootstrap.yaml")
	if _, err := mutateYAMLFile(jsBootPath, true, "", func(docs []*yaml.Node) ([]*yaml.Node, bool, error) {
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
			switch kNode.Value {
			case "Service":
				if spec, sIdx := mappingGet(root, "spec"); sIdx >= 0 && spec.Kind == yaml.MappingNode {
					if ext, eIdx := mappingGet(spec, "externalName"); eIdx >= 0 && ext.Value == "kwok-jobset" {
						ext.Value = "localhost"
						changed = true
					}
				}
			case "MutatingWebhookConfiguration", "ValidatingWebhookConfiguration":
				if whs, wIdx := mappingGet(root, "webhooks"); wIdx >= 0 && whs.Kind == yaml.SequenceNode {
					for _, wh := range whs.Content {
						if wh.Kind != yaml.MappingNode {
							continue
						}
						cc, ccIdx := mappingGet(wh, "clientConfig")
						if ccIdx < 0 || cc.Kind != yaml.MappingNode {
							continue
						}
						svc, svcIdx := mappingGet(cc, "service")
						if svcIdx < 0 || svc.Kind != yaml.MappingNode {
							continue
						}
						if pNode, pIdx := mappingGet(svc, "port"); pIdx >= 0 && pNode.Value == "9443" {
							mappingSet(svc, "port", scalarIntNode(singlePodJobSetWebhookPort))
							changed = true
						}
					}
				}
			}
		}
		return docs, changed, nil
	}); err != nil {
		return err
	}

	// 2. jobset-crds.json: conversion webhook port 9443 -> 9444.
	jsCRDPath := filepath.Join(manifestsDir, "jobset-crds.json")
	if raw, err := os.ReadFile(jsCRDPath); err == nil {
		var payload any
		if uErr := json.Unmarshal(raw, &payload); uErr != nil {
			return fmt.Errorf("parse %q for single-pod rewrite: %w", jsCRDPath, uErr)
		}
		if rewriteJobSetCRDConversionPort(payload, singlePodJobSetWebhookPort) {
			encoded, mErr := json.Marshal(payload)
			if mErr != nil {
				return fmt.Errorf("encode %q for single-pod rewrite: %w", jsCRDPath, mErr)
			}
			encoded = append(encoded, '\n')
			if wErr := os.WriteFile(jsCRDPath, encoded, 0o644); wErr != nil {
				return fmt.Errorf("write %q for single-pod rewrite: %w", jsCRDPath, wErr)
			}
		}
	} else if !os.IsNotExist(err) {
		return fmt.Errorf("read %q: %w", jsCRDPath, err)
	}

	// 3. kueue-bootstrap.yaml: ExternalName kwok-kueue -> localhost.
	kueueBootPath := filepath.Join(manifestsDir, "kueue-bootstrap.yaml")
	if _, err := mutateYAMLFile(kueueBootPath, true, "", func(docs []*yaml.Node) ([]*yaml.Node, bool, error) {
		changed := false
		for _, doc := range docs {
			root := unwrapDocNode(doc)
			if root == nil || root.Kind != yaml.MappingNode {
				continue
			}
			if kNode, kIdx := mappingGet(root, "kind"); kIdx >= 0 && kNode.Value == "Service" {
				if spec, sIdx := mappingGet(root, "spec"); sIdx >= 0 && spec.Kind == yaml.MappingNode {
					if ext, eIdx := mappingGet(spec, "externalName"); eIdx >= 0 && ext.Value == "kwok-kueue" {
						ext.Value = "localhost"
						changed = true
					}
				}
			}
		}
		return docs, changed, nil
	}); err != nil {
		return err
	}
	return nil
}

func rewriteJobSetCRDConversionPort(obj any, port int) bool {
	m, ok := obj.(map[string]any)
	if !ok || m == nil {
		return false
	}
	changed := false
	if schema.AsString(m["kind"]) == "List" {
		for _, item := range schema.AsSlice(m["items"]) {
			if rewriteJobSetCRDConversionPort(item, port) {
				changed = true
			}
		}
		return changed
	}
	if spec := schema.AsMap(m["spec"]); spec != nil {
		if conv := schema.AsMap(spec["conversion"]); conv != nil {
			if wh := schema.AsMap(conv["webhook"]); wh != nil {
				if cc := schema.AsMap(wh["clientConfig"]); cc != nil {
					if svc := schema.AsMap(cc["service"]); svc != nil {
						if p, ok := schema.AsInt(svc["port"]); ok && p == 9443 {
							svc["port"] = port
							changed = true
						}
					}
				}
			}
		}
	}
	return changed
}
