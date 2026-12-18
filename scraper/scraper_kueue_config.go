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

package main

import (
	"context"
	"encoding/json"
	"log"
	"sort"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"sigs.k8s.io/yaml"
)

func parseKueueConfigurationYAML(rawYAML string) (map[string]any, labels.Selector, *metav1.LabelSelector, bool) {
	trimmed := strings.TrimSpace(rawYAML)
	if trimmed == "" {
		return nil, nil, nil, false
	}
	jsonBytes, err := yaml.YAMLToJSON([]byte(trimmed))
	if err != nil {
		return nil, nil, nil, false
	}
	var raw map[string]any
	if err := json.Unmarshal(jsonBytes, &raw); err != nil {
		return nil, nil, nil, false
	}
	kind, _ := raw["kind"].(string)
	apiVer, _ := raw["apiVersion"].(string)
	if kind != "Configuration" || !strings.HasPrefix(apiVer, "config.kueue.x-k8s.io/") {
		return nil, nil, nil, false
	}

	var nsSel labels.Selector
	var rawNSLabelSel *metav1.LabelSelector
	if rawSel, exists := raw["managedJobsNamespaceSelector"]; exists && rawSel != nil {
		if selBytes, err := json.Marshal(rawSel); err != nil {
			log.Printf("WARN failed to parse managedJobsNamespaceSelector in Kueue Configuration; falling back to default: %v", err)
		} else {
			var ls metav1.LabelSelector
			if err := json.Unmarshal(selBytes, &ls); err != nil {
				log.Printf("WARN failed to parse managedJobsNamespaceSelector in Kueue Configuration; falling back to default: %v", err)
			} else if sel, err := metav1.LabelSelectorAsSelector(&ls); err != nil {
				log.Printf("WARN failed to parse managedJobsNamespaceSelector in Kueue Configuration; falling back to default: %v", err)
			} else {
				nsSel = sel
				lsCopy := ls
				rawNSLabelSel = &lsCopy
			}
		}
	}

	isV1Beta1 := apiVer == "config.kueue.x-k8s.io/v1beta1"

	out := map[string]any{
		"apiVersion": "config.kueue.x-k8s.io/v1beta2",
		"kind":       "Configuration",
	}

	if fsVal, exists := raw["fairSharing"]; exists && fsVal != nil {
		if fsMap, ok := fsVal.(map[string]any); ok {
			// In v1beta1, fairSharing.enable defaulted to false when omitted; in v1beta2, presence enables it.
			enabled := !isV1Beta1
			if en, hasEn := fsMap["enable"].(bool); hasEn {
				enabled = en
			}
			if enabled {
				cleanFS := map[string]any{}
				if strats, ok := fsMap["preemptionStrategies"].([]any); ok && len(strats) > 0 {
					cleanFS["preemptionStrategies"] = strats
				} else {
					cleanFS["preemptionStrategies"] = []any{
						"LessThanOrEqualToFinalShare",
						"LessThanInitialShare",
					}
				}
				out["fairSharing"] = cleanFS
			}
		}
	}

	if afsVal, exists := raw["admissionFairSharing"]; exists && afsVal != nil {
		if afsMap, ok := afsVal.(map[string]any); ok {
			out["admissionFairSharing"] = afsMap
		}
	}

	var fgOut map[string]any
	if fgVal, exists := raw["featureGates"]; exists && fgVal != nil {
		if fgMap, ok := fgVal.(map[string]any); ok && len(fgMap) > 0 {
			fgOut = make(map[string]any, len(fgMap))
			for k, v := range fgMap {
				fgOut[k] = v
			}
		}
	}

	ensureDisableWFPR := func() {
		if fgOut == nil {
			fgOut = make(map[string]any, 1)
		}
		if _, alreadySet := fgOut["DisableWaitForPodsReady"]; !alreadySet {
			fgOut["DisableWaitForPodsReady"] = true
		}
	}

	wfprVal, hasWFPR := raw["waitForPodsReady"]
	if hasWFPR && wfprVal != nil {
		if wfprMap, ok := wfprVal.(map[string]any); ok {
			// In v1beta1, waitForPodsReady.enable defaulted to false when omitted; in v1beta2, waitForPodsReady is ON unless disabled.
			en, hasEn := wfprMap["enable"].(bool)
			wfprDisabled := (hasEn && !en) || (isV1Beta1 && !hasEn)
			if wfprDisabled {
				ensureDisableWFPR()
			} else if len(wfprMap) > 0 {
				cleanWFPR := make(map[string]any, len(wfprMap))
				for k, v := range wfprMap {
					if k == "enable" {
						continue
					}
					cleanWFPR[k] = v
				}
				if len(cleanWFPR) > 0 {
					out["waitForPodsReady"] = cleanWFPR
				}
			}
		}
	} else if isV1Beta1 {
		// In v1beta1, omitting waitForPodsReady completely also meant waitForPodsReady was disabled.
		ensureDisableWFPR()
	}

	if len(fgOut) > 0 {
		out["featureGates"] = fgOut
	}

	if resVal, exists := raw["resources"]; exists && resVal != nil {
		if resMap, ok := resVal.(map[string]any); ok && len(resMap) > 0 {
			out["resources"] = resMap
		}
	}

	if mjwqn, ok := raw["manageJobsWithoutQueueName"].(bool); ok && mjwqn {
		out["manageJobsWithoutQueueName"] = true
	}

	if mkVal, exists := raw["multiKueue"]; exists && mkVal != nil {
		if mkMap, ok := mkVal.(map[string]any); ok {
			// Retain strictly scheduling/reconciliation MultiKueue policy fields and never
			// copy clusterProfile (accessProviders/credentialsProviders/execConfig).
			cleanMK := make(map[string]any)
			for _, allowedKey := range []string{
				"gcInterval",
				"origin",
				"workerLostTimeout",
				"dispatcherName",
				"externalFrameworks",
				"incrementalDispatcherConfig",
			} {
				if v, has := mkMap[allowedKey]; has && v != nil {
					cleanMK[allowedKey] = v
				}
			}
			if len(cleanMK) > 0 {
				out["multiKueue"] = cleanMK
			}
		}
	}

	return out, nsSel, rawNSLabelSel, true
}

func attachSanitizedManagedJobsNSSelector(out map[string]any, rawLS *metav1.LabelSelector, hasher SensitiveDataHasher) {
	if out == nil || rawLS == nil {
		return
	}
	sanLS := SanitizeNamespaceLabelSelector(rawLS, hasher)
	if sanLS == nil {
		return
	}
	b, err := json.Marshal(sanLS)
	if err != nil {
		return
	}
	var m map[string]any
	if err := json.Unmarshal(b, &m); err == nil {
		if m == nil {
			m = map[string]any{}
		}
		out["managedJobsNamespaceSelector"] = m
	}
}

// SanitizeKueueConfigurationYAML parses a Kueue controller_manager_config.yaml document
// and retains strictly scheduler/admission policy fields (fairSharing, admissionFairSharing,
// waitForPodsReady, featureGates, resources, manageJobsWithoutQueueName, managedJobsNamespaceSelector,
// allowlisted multiKueue), stripping all cluster-internal networking, webhook, TLS, leader-election,
// and client-connection settings.
func SanitizeKueueConfigurationYAML(rawYAML string) (map[string]any, bool) {
	out, _, rawLS, ok := parseKueueConfigurationYAML(rawYAML)
	if ok && rawLS != nil {
		attachSanitizedManagedJobsNSSelector(out, rawLS, nil)
	}
	return out, ok
}

func parseManagedJobsNamespaceSelectorYAML(rawYAML string) labels.Selector {
	_, sel, _, _ := parseKueueConfigurationYAML(rawYAML)
	return sel
}

func extractKueueDeploymentOverrides(deploy *appsv1.Deployment) (cmName string, cliFeatureGates map[string]bool) {
	if deploy == nil {
		return "", nil
	}
	mountToCM := make(map[string]string)
	for _, vol := range deploy.Spec.Template.Spec.Volumes {
		if vol.ConfigMap != nil && vol.ConfigMap.Name != "" {
			mountToCM[vol.Name] = vol.ConfigMap.Name
		}
	}
	for _, c := range deploy.Spec.Template.Spec.Containers {
		pathToCM := make(map[string]string)
		for _, vm := range c.VolumeMounts {
			if cm, ok := mountToCM[vm.Name]; ok {
				pathToCM[strings.TrimRight(vm.MountPath, "/")] = cm
			}
		}
		mountPaths := make([]string, 0, len(pathToCM))
		for mp := range pathToCM {
			mountPaths = append(mountPaths, mp)
		}
		sort.Slice(mountPaths, func(i, j int) bool {
			if len(mountPaths[i]) != len(mountPaths[j]) {
				return len(mountPaths[i]) > len(mountPaths[j])
			}
			return mountPaths[i] < mountPaths[j]
		})
		tokens := append(append([]string{}, c.Command...), c.Args...)
		for idx, tok := range tokens {
			var cfgPath string
			if strings.HasPrefix(tok, "--config=") {
				cfgPath = strings.TrimPrefix(tok, "--config=")
			} else if tok == "--config" && idx+1 < len(tokens) {
				cfgPath = tokens[idx+1]
			}
			if cfgPath != "" && cmName == "" {
				for _, mp := range mountPaths {
					if mp != "" && (cfgPath == mp || strings.HasPrefix(cfgPath, mp+"/")) {
						cmName = pathToCM[mp]
						break
					}
				}
			}
			var fgRaw string
			if strings.HasPrefix(tok, "--feature-gates=") {
				fgRaw = strings.TrimPrefix(tok, "--feature-gates=")
			} else if tok == "--feature-gates" && idx+1 < len(tokens) {
				fgRaw = tokens[idx+1]
			}
			if fgRaw != "" {
				for _, entry := range strings.Split(fgRaw, ",") {
					kv := strings.SplitN(strings.TrimSpace(entry), "=", 2)
					if len(kv) != 2 || kv[0] == "" {
						continue
					}
					val := strings.ToLower(strings.TrimSpace(kv[1]))
					if cliFeatureGates == nil {
						cliFeatureGates = make(map[string]bool)
					}
					switch val {
					case "true", "1":
						cliFeatureGates[strings.TrimSpace(kv[0])] = true
					case "false", "0":
						cliFeatureGates[strings.TrimSpace(kv[0])] = false
					}
				}
			}
		}
	}
	return cmName, cliFeatureGates
}

// fetchKueueConfiguration reads the Kueue controller Deployment/ConfigMap once, updates
// manageJobsWithoutQueueName / managedJobsNamespaceSelector in memory, and returns the
// Configuration payload plus the raw parsed managedJobsNamespaceSelector (deferred so callers
// can sanitize it AFTER protected Namespace/Cohort/Queue names are registered in the hasher).
// Returns (nil, nil, true) on NotFound so caller reconciles deletion, or (nil, nil, false)
// when disabled or on non-NotFound error.
func (s *Scraper) fetchKueueConfiguration(ctx context.Context) (map[string]any, *metav1.LabelSelector, bool) {
	if s.cfg.DisableKueueConfig || s.kubeClient == nil || s.cfg.KueueNamespace == "" || s.cfg.KueueConfigMapName == "" {
		return nil, nil, false
	}
	var cliFeatureGates map[string]bool
	var discoveredCMName string
	if deploy, dErr := s.kubeClient.AppsV1().Deployments(s.cfg.KueueNamespace).Get(ctx, "kueue-controller-manager", metav1.GetOptions{}); dErr == nil {
		discoveredCMName, cliFeatureGates = extractKueueDeploymentOverrides(deploy)
	} else if dList, lErr := s.kubeClient.AppsV1().Deployments(s.cfg.KueueNamespace).List(ctx, metav1.ListOptions{}); lErr == nil {
		sort.Slice(dList.Items, func(i, j int) bool { return dList.Items[i].Name < dList.Items[j].Name })
		isKueueCtrl := func(d *appsv1.Deployment) bool {
			if d == nil {
				return false
			}
			nameLower := strings.ToLower(d.Name)
			if strings.Contains(nameLower, "kueue") && strings.Contains(nameLower, "controller") {
				return true
			}
			if d.Labels["control-plane"] == "controller-manager" ||
				d.Labels["app.kubernetes.io/component"] == "controller-manager" ||
				d.Labels["app.kubernetes.io/component"] == "kueue-controller-manager" {
				return true
			}
			return false
		}
		for i := range dList.Items {
			d := &dList.Items[i]
			if !isKueueCtrl(d) {
				continue
			}
			cmCand, fgCand := extractKueueDeploymentOverrides(d)
			if cmCand != "" || len(fgCand) > 0 {
				discoveredCMName = cmCand
				cliFeatureGates = fgCand
				break
			}
		}
		if discoveredCMName == "" && len(cliFeatureGates) == 0 {
			for i := range dList.Items {
				cmCand, fgCand := extractKueueDeploymentOverrides(&dList.Items[i])
				if cmCand != "" {
					discoveredCMName = cmCand
					cliFeatureGates = fgCand
					break
				}
			}
		}
	}

	targetCM := s.cfg.KueueConfigMapName
	cm, err := s.kubeClient.CoreV1().ConfigMaps(s.cfg.KueueNamespace).Get(ctx, targetCM, metav1.GetOptions{})
	if err != nil && apierrors.IsNotFound(err) && discoveredCMName != "" && discoveredCMName != targetCM {
		cm, err = s.kubeClient.CoreV1().ConfigMaps(s.cfg.KueueNamespace).Get(ctx, discoveredCMName, metav1.GetOptions{})
	}
	if err != nil {
		if apierrors.IsNotFound(err) {
			s.clearUnavailable("Configuration")
			s.mu.Lock()
			s.manageJobsWithoutQueueName = false
			s.managedJobsNamespaceSelector = nil
			s.mu.Unlock()
			s.logNamespaceScopeSelector(true)
			if len(cliFeatureGates) > 0 {
				fgAny := make(map[string]any, len(cliFeatureGates))
				for k, v := range cliFeatureGates {
					fgAny[k] = v
				}
				return map[string]any{
					"apiVersion":   "config.kueue.x-k8s.io/v1beta2",
					"kind":         "Configuration",
					"featureGates": fgAny,
				}, nil, true
			}
			return nil, nil, true
		}
		if apierrors.IsForbidden(err) {
			s.logUnavailableOnce("Configuration", "getting ConfigMap "+s.cfg.KueueNamespace+"/"+targetCM+" for", err)
		} else {
			log.Printf("WARN failed to get ConfigMap %s/%s: %v", s.cfg.KueueNamespace, s.cfg.KueueConfigMapName, err)
		}
		return nil, nil, false
	}
	s.clearUnavailable("Configuration")
	rawYAML := cm.Data["controller_manager_config.yaml"]
	if strings.TrimSpace(rawYAML) == "" {
		keys := make([]string, 0, len(cm.Data))
		for k := range cm.Data {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			if strings.HasSuffix(k, ".yaml") || strings.HasSuffix(k, ".yml") {
				rawYAML = cm.Data[k]
				break
			}
		}
	}
	payload, nsSel, rawNSLS, ok := parseKueueConfigurationYAML(rawYAML)
	if !ok {
		if strings.TrimSpace(rawYAML) != "" {
			log.Printf("WARN ConfigMap %s/%s did not contain a valid Kueue Configuration YAML; retaining previous configuration", s.cfg.KueueNamespace, cm.Name)
		}
		return nil, nil, false
	}
	if len(cliFeatureGates) > 0 {
		fgMap, _ := payload["featureGates"].(map[string]any)
		if fgMap == nil {
			fgMap = make(map[string]any, len(cliFeatureGates))
		}
		for k, v := range cliFeatureGates {
			fgMap[k] = v
		}
		payload["featureGates"] = fgMap
	}
	mjwqn, _ := payload["manageJobsWithoutQueueName"].(bool)
	s.mu.Lock()
	s.manageJobsWithoutQueueName = mjwqn
	s.managedJobsNamespaceSelector = nsSel
	s.mu.Unlock()
	s.logNamespaceScopeSelector(true)
	return payload, rawNSLS, true
}

func (s *Scraper) reconcileFetchedKueueConfiguration(payload map[string]any, rawNSLS *metav1.LabelSelector, now time.Time) {
	if payload == nil {
		s.reconcileInfraKind("Configuration", now, nil)
		return
	}
	if rawNSLS != nil {
		attachSanitizedManagedJobsNSSelector(payload, rawNSLS, s.hasher)
	}
	s.reconcileInfraKind("Configuration", now, map[string]cachedObject{
		"kueue-configuration": {
			name:       "kueue-configuration",
			digest:     canonicalDigest(payload),
			observedAt: now,
			payload:    payload,
		},
	})
}

func (s *Scraper) scrapeKueueConfiguration(ctx context.Context, now time.Time) {
	payload, rawNSLS, shouldReconcile := s.fetchKueueConfiguration(ctx)
	if !shouldReconcile {
		return
	}
	s.reconcileFetchedKueueConfiguration(payload, rawNSLS, now)
}
