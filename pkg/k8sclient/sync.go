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

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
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
				name := schema.MetaName(item)
				if schema.HasConditionTrue(item, "Established") {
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
		if err := schema.SleepContext(ctx, step); err != nil {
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

		webhooks := schema.AsSlice(obj["webhooks"])
		if len(webhooks) == 0 {
			continue
		}

		changed := patchWebhookSelectors(target.kind, webhooks, excludedNamespaces)
		if changed {
			patchDoc := map[string]any{
				"apiVersion": "admissionregistration.k8s.io/v1",
				"kind":       target.kind,
				"metadata":   map[string]any{"name": schema.MetaName(obj)},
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
		exprs := schema.AsSlice(nsSel["matchExpressions"])
		var nameExpr, exclLabelExpr map[string]any
		for _, rawEx := range exprs {
			ex, ok := rawEx.(map[string]any)
			if !ok {
				continue
			}
			key := schema.AsString(ex["key"])
			op := schema.AsString(ex["operator"])
			if key == "kubernetes.io/metadata.name" && op == "NotIn" {
				nameExpr = ex
			} else if key == kueueExcludeLabelKey && op == "NotIn" {
				exclLabelExpr = ex
			}
		}

		if nameExpr != nil {
			vals := schema.AsSlice(nameExpr["values"])
			existing := make(map[string]struct{}, len(vals))
			for _, v := range vals {
				existing[schema.AnyToString(v)] = struct{}{}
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

		if kind == "MutatingWebhookConfiguration" && schema.AsString(wh["name"]) == "mpod.kb.io" {
			objSel := schema.EnsureMap(wh, "objectSelector")
			objExprs := schema.AsSlice(objSel["matchExpressions"])
			hasInitialPodExcl := false
			for _, rawEx := range objExprs {
				ex, ok := rawEx.(map[string]any)
				if ok && schema.AsString(ex["key"]) == initialPodSelectorKey && schema.AsString(ex["operator"]) == "NotIn" {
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
		kind := schema.AsString(doc["kind"])
		name := strings.TrimSpace(schema.MetaName(doc))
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
				ns := strings.TrimSpace(schema.MetaNamespace(doc))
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
				name := schema.MetaName(it)
				lastCQs[name] = it
				if schema.HasConditionTrue(it, "Active") {
					activeCQs[name] = struct{}{}
				}
			}

			lastLQs = make(map[[2]string]map[string]any, len(lqItems))
			activeLQs := make(map[[2]string]struct{}, len(lqItems))
			for _, it := range lqItems {
				ns := schema.MetaNamespace(it)
				if ns == "" {
					ns = "default"
				}
				key := [2]string{ns, schema.MetaName(it)}
				lastLQs[key] = it
				if schema.HasConditionTrue(it, "Active") {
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
		if err := schema.SleepContext(ctx, step); err != nil {
			return err
		}
	}

	var diagParts []string
	for _, name := range schema.SortedKeys(cqNames) {
		obj := lastCQs[name]
		if !schema.HasConditionTrue(obj, "Active") {
			diagParts = append(diagParts, fmt.Sprintf("ClusterQueue/%s: %s", name, schema.SummarizeObjectCondition(obj, "Active")))
		}
	}
	for _, key := range sortedPairKeysMap(lqKeys) {
		obj := lastLQs[key]
		if !schema.HasConditionTrue(obj, "Active") {
			diagParts = append(diagParts, fmt.Sprintf("LocalQueue/%s/%s: %s", key[0], key[1], schema.SummarizeObjectCondition(obj, "Active")))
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
