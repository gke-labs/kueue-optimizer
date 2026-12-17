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

package k8sclient

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"time"
)

const (
	nodeFailedAnnotationKey = "kueue-optimizer.gke.io/node-failed"
	kwokNodeAnnotationKey   = "kwok.x-k8s.io/node"
	initialPodSelectorKey   = "kueue-optimizer.gke.io/initial-pod"
	kueueExcludeLabelKey    = "kueue.x-k8s.io/exclude"
	kueueAdmissionManager   = "kueue-admission"
)

// WaitForCRDs polls the virtual apiserver until every CRD in requiredCRDs reports Established=True.
func (c *ChamberClient) WaitForCRDs(ctx context.Context, requiredCRDs []string, timeout time.Duration) error {
	reqSet := make(map[string]struct{}, len(requiredCRDs))
	for _, name := range requiredCRDs {
		if trimmed := strings.TrimSpace(name); trimmed != "" {
			reqSet[trimmed] = struct{}{}
		}
	}
	if len(reqSet) == 0 {
		return nil
	}
	if timeout <= 0 {
		timeout = 120 * time.Second
	}

	deadline := time.Now().Add(timeout)
	step := c.effectivePollInterval(time.Second)
	var lastEstablished map[string]struct{}

	for {
		items, err := c.ListItems(ctx, "/apis/apiextensions.k8s.io/v1/customresourcedefinitions", DefaultRequestOptions())
		if err == nil {
			established := make(map[string]struct{}, len(items))
			for _, item := range items {
				meta, _ := item["metadata"].(map[string]any)
				name := stringFromAny(meta["name"])
				if hasConditionStatus(item, "Established", "True") {
					established[name] = struct{}{}
				}
			}
			lastEstablished = established
			if isSubset(reqSet, established) {
				return nil
			}
		}
		if time.Now().After(deadline) {
			break
		}
		if err := sleepWithContext(ctx, step); err != nil {
			return err
		}
	}

	missing := make([]string, 0)
	for name := range reqSet {
		if _, ok := lastEstablished[name]; !ok {
			missing = append(missing, name)
		}
	}
	sort.Strings(missing)
	return fmt.Errorf("timed out waiting for CRDs to be Established: %v", missing)
}

// EnsureKueueWebhookNamespaceExclusions ensures Kueue's mutating and validating webhooks
// exclude excludedNamespaces, label kueue.x-k8s.io/exclude=true, and (on mpod.kb.io)
// object label kueue-optimizer.gke.io/initial-pod=true.
func (c *ChamberClient) EnsureKueueWebhookNamespaceExclusions(ctx context.Context, excludedNamespaces []string) error {
	targets := []struct {
		kind string
		path string
	}{
		{
			kind: "MutatingWebhookConfiguration",
			path: "/apis/admissionregistration.k8s.io/v1/mutatingwebhookconfigurations/kueue-mutating-webhook-configuration",
		},
		{
			kind: "ValidatingWebhookConfiguration",
			path: "/apis/admissionregistration.k8s.io/v1/validatingwebhookconfigurations/kueue-validating-webhook-configuration",
		},
	}

	for _, target := range targets {
		status, raw, err := c.APIRequest(ctx, http.MethodGet, target.path, nil, "", DefaultRequestOptions())
		if err != nil {
			return err
		}
		if status != http.StatusOK || len(raw) == 0 {
			continue
		}
		var obj map[string]any
		if err := json.Unmarshal(raw, &obj); err != nil {
			return fmt.Errorf("decode %s: %w", target.path, err)
		}

		webhooks, ok := asAnySlice(obj["webhooks"])
		if !ok || len(webhooks) == 0 {
			continue
		}

		changed := patchWebhookSelectors(target.kind, webhooks, excludedNamespaces)
		if changed {
			meta, _ := obj["metadata"].(map[string]any)
			patchDoc := map[string]any{
				"apiVersion": "admissionregistration.k8s.io/v1",
				"kind":       target.kind,
				"metadata":   map[string]any{"name": stringFromAny(meta["name"])},
				"webhooks":   webhooks,
			}
			if err := c.SSAApplyDoc(ctx, patchDoc, ""); err != nil {
				return err
			}
		}
	}
	return nil
}

func patchWebhookSelectors(kind string, webhooks []any, excludedNamespaces []string) bool {
	changed := false
	for _, rawWH := range webhooks {
		wh, ok := rawWH.(map[string]any)
		if !ok {
			continue
		}
		nsSel, ok := wh["namespaceSelector"].(map[string]any)
		if !ok || nsSel == nil {
			continue
		}
		exprs, _ := asAnySlice(nsSel["matchExpressions"])
		var nameExpr, exclLabelExpr map[string]any
		for _, rawEx := range exprs {
			ex, ok := rawEx.(map[string]any)
			if !ok {
				continue
			}
			key := stringFromAny(ex["key"])
			op := stringFromAny(ex["operator"])
			if key == "kubernetes.io/metadata.name" && op == "NotIn" {
				nameExpr = ex
			} else if key == kueueExcludeLabelKey && op == "NotIn" {
				exclLabelExpr = ex
			}
		}

		if nameExpr != nil {
			vals, _ := asAnySlice(nameExpr["values"])
			existing := make(map[string]struct{}, len(vals))
			for _, v := range vals {
				existing[stringFromAny(v)] = struct{}{}
			}
			for _, nsName := range excludedNamespaces {
				if nsName == "" {
					continue
				}
				if _, present := existing[nsName]; !present {
					vals = append(vals, nsName)
					existing[nsName] = struct{}{}
					changed = true
				}
			}
			nameExpr["values"] = vals
		}

		if exclLabelExpr == nil {
			exprs = append(exprs, map[string]any{
				"key":      kueueExcludeLabelKey,
				"operator": "NotIn",
				"values":   []any{"true"},
			})
			changed = true
		}
		nsSel["matchExpressions"] = exprs

		if kind == "MutatingWebhookConfiguration" && stringFromAny(wh["name"]) == "mpod.kb.io" {
			objSel, ok := wh["objectSelector"].(map[string]any)
			if !ok || objSel == nil {
				objSel = map[string]any{}
				wh["objectSelector"] = objSel
			}
			objExprs, _ := asAnySlice(objSel["matchExpressions"])
			hasInitialPodExcl := false
			for _, rawEx := range objExprs {
				ex, ok := rawEx.(map[string]any)
				if ok && stringFromAny(ex["key"]) == initialPodSelectorKey && stringFromAny(ex["operator"]) == "NotIn" {
					hasInitialPodExcl = true
					break
				}
			}
			if !hasInitialPodExcl {
				objExprs = append(objExprs, map[string]any{
					"key":      initialPodSelectorKey,
					"operator": "NotIn",
					"values":   []any{"true"},
				})
				objSel["matchExpressions"] = objExprs
				changed = true
			}
		}
	}
	return changed
}

// ClearWorkloadNamespace deletes workload collections in parent-before-child order
// inside workloadNS and optionally deletes the sample "cluster-queue" ClusterQueue.
func (c *ChamberClient) ClearWorkloadNamespace(ctx context.Context, workloadNS string, deleteSampleCQ bool) error {
	ns := strings.TrimSpace(workloadNS)
	if ns == "" {
		ns = c.WorkloadNamespace()
	}
	collections := []string{
		fmt.Sprintf("/apis/jobset.x-k8s.io/v1alpha2/namespaces/%s/jobsets", ns),
		fmt.Sprintf("/apis/apps/v1/namespaces/%s/deployments", ns),
		fmt.Sprintf("/apis/apps/v1/namespaces/%s/statefulsets", ns),
		fmt.Sprintf("/apis/apps/v1/namespaces/%s/replicasets", ns),
		fmt.Sprintf("/apis/batch/v1/namespaces/%s/jobs", ns),
		fmt.Sprintf("/apis/kueue.x-k8s.io/v1beta2/namespaces/%s/workloads", ns),
		fmt.Sprintf("/api/v1/namespaces/%s/pods", ns),
	}
	for _, colPath := range collections {
		if err := c.DeleteCollection(ctx, colPath, false); err != nil {
			return err
		}
	}
	if deleteSampleCQ {
		if err := c.DeleteObj(ctx, "kueue.x-k8s.io/v1beta2", "ClusterQueue", "", "cluster-queue", true); err != nil {
			return err
		}
	}
	return nil
}

// ApplyAndWaitQueues applies queue manifests in 3 dependency waves (Namespace ->
// prerequisites -> ClusterQueue/LocalQueue) and waits until all CQs and LQs report Active=True.
func (c *ChamberClient) ApplyAndWaitQueues(ctx context.Context, queueDocs []map[string]any, timeout time.Duration) error {
	if timeout <= 0 {
		timeout = 60 * time.Second
	}
	defaultNS := c.WorkloadNamespace()
	cqNames := make(map[string]struct{})
	lqKeys := make(map[[2]string]struct{})

	var nsDocs, prereqDocs, cqLQDocs []map[string]any
	for _, doc := range queueDocs {
		kind := stringFromAny(doc["kind"])
		meta, _ := doc["metadata"].(map[string]any)
		name := strings.TrimSpace(stringFromAny(meta["name"]))
		switch kind {
		case "Namespace":
			nsDocs = append(nsDocs, doc)
		case "ClusterQueue":
			cqLQDocs = append(cqLQDocs, doc)
			if name != "" {
				cqNames[name] = struct{}{}
			}
		case "LocalQueue":
			cqLQDocs = append(cqLQDocs, doc)
			if name != "" {
				ns := strings.TrimSpace(stringFromAny(meta["namespace"]))
				if ns == "" {
					ns = defaultNS
				}
				lqKeys[[2]string{ns, name}] = struct{}{}
			}
		default:
			prereqDocs = append(prereqDocs, doc)
		}
	}

	if err := c.ApplyManifestsParallel(ctx, nsDocs, 16, ""); err != nil {
		return err
	}
	if err := c.ApplyManifestsParallel(ctx, prereqDocs, 16, ""); err != nil {
		return err
	}
	if err := c.ApplyManifestsParallel(ctx, cqLQDocs, 16, ""); err != nil {
		return err
	}

	if len(cqNames) == 0 && len(lqKeys) == 0 {
		return nil
	}

	deadline := time.Now().Add(timeout)
	step := c.effectivePollInterval(500 * time.Millisecond)
	lastCQs := make(map[string]map[string]any)
	lastLQs := make(map[[2]string]map[string]any)

	for {
		cqItems, cqErr := c.ListItems(ctx, "/apis/kueue.x-k8s.io/v1beta2/clusterqueues", DefaultRequestOptions())
		lqItems, lqErr := c.ListItems(ctx, "/apis/kueue.x-k8s.io/v1beta2/localqueues", DefaultRequestOptions())
		if cqErr == nil && lqErr == nil {
			lastCQs = make(map[string]map[string]any, len(cqItems))
			activeCQs := make(map[string]struct{}, len(cqItems))
			for _, it := range cqItems {
				meta, _ := it["metadata"].(map[string]any)
				name := stringFromAny(meta["name"])
				lastCQs[name] = it
				if hasConditionStatus(it, "Active", "True") {
					activeCQs[name] = struct{}{}
				}
			}

			lastLQs = make(map[[2]string]map[string]any, len(lqItems))
			activeLQs := make(map[[2]string]struct{}, len(lqItems))
			for _, it := range lqItems {
				meta, _ := it["metadata"].(map[string]any)
				ns := stringFromAny(meta["namespace"])
				if ns == "" {
					ns = "default"
				}
				key := [2]string{ns, stringFromAny(meta["name"])}
				lastLQs[key] = it
				if hasConditionStatus(it, "Active", "True") {
					activeLQs[key] = struct{}{}
				}
			}

			if isSubset(cqNames, activeCQs) && isSubsetPair(lqKeys, activeLQs) {
				return nil
			}
		}

		if time.Now().After(deadline) {
			break
		}
		if err := sleepWithContext(ctx, step); err != nil {
			return err
		}
	}

	var diagParts []string
	for _, name := range sortedMapKeys(cqNames) {
		obj := lastCQs[name]
		if !hasConditionStatus(obj, "Active", "True") {
			diagParts = append(diagParts, fmt.Sprintf("ClusterQueue/%s: %s", name, activeConditionDiag(obj)))
		}
	}
	for _, key := range sortedPairKeys(lqKeys) {
		obj := lastLQs[key]
		if !hasConditionStatus(obj, "Active", "True") {
			diagParts = append(diagParts, fmt.Sprintf("LocalQueue/%s/%s: %s", key[0], key[1], activeConditionDiag(obj)))
		}
	}
	suffix := ""
	if len(diagParts) > 0 {
		suffix = fmt.Sprintf(" (%s)", strings.Join(diagParts, "; "))
	}
	return fmt.Errorf("timed out waiting for ClusterQueues and LocalQueues to become Active%s", suffix)
}

func (c *ChamberClient) effectivePollInterval(fallback time.Duration) time.Duration {
	if c.pollInterval > 0 {
		return c.pollInterval
	}
	return fallback
}

func hasConditionStatus(obj map[string]any, condType, wantStatus string) bool {
	if obj == nil {
		return false
	}
	st := mapOrNil(obj["status"])
	conds, _ := asAnySlice(st["conditions"])
	for _, rawC := range conds {
		cm, ok := rawC.(map[string]any)
		if ok && stringFromAny(cm["type"]) == condType && stringFromAny(cm["status"]) == wantStatus {
			return true
		}
	}
	return false
}

func activeConditionDiag(obj map[string]any) string {
	if obj == nil {
		return "missing"
	}
	st := mapOrNil(obj["status"])
	conds, _ := asAnySlice(st["conditions"])
	for _, rawC := range conds {
		cm, ok := rawC.(map[string]any)
		if ok && stringFromAny(cm["type"]) == "Active" {
			reason := stringFromAny(cm["reason"])
			msg := stringFromAny(cm["message"])
			out := fmt.Sprintf("status=%s, reason=%s", stringFromAny(cm["status"]), reason)
			if msg != "" {
				out += ", message=" + msg
			}
			return out
		}
	}
	return "Active condition not yet reported"
}
