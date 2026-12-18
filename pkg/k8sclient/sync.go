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
	"fmt"
	"net/url"
	"sort"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

const (
	nodeFailedAnnotationKey = "kueue-optimizer.gke.io/node-failed"
	kwokNodeAnnotationKey   = "kwok.x-k8s.io/node"
	initialPodSelectorKey   = "kueue-optimizer.gke.io/initial-pod"
	kueueExcludeLabelKey    = "kueue.x-k8s.io/exclude"
	kueueAdmissionManager   = "kueue-admission"
	maxPollRequestTimeout   = 15 * time.Second
)

func pollRequestContextAndOpts(parentCtx context.Context, deadline time.Time) (context.Context, context.CancelFunc, RequestOptions, bool) {
	if parentCtx == nil {
		parentCtx = context.Background()
	}
	if parentCtx.Err() != nil {
		return nil, func() {}, RequestOptions{}, false
	}
	remaining := time.Until(deadline)
	if remaining <= 0 {
		return nil, func() {}, RequestOptions{}, false
	}
	reqCtx, cancel := context.WithDeadline(parentCtx, deadline)
	opts := DefaultRequestOptions()
	opts.Timeout = min(remaining, maxPollRequestTimeout)
	return reqCtx, cancel, opts, true
}

func sleepPollStep(ctx context.Context, step time.Duration, deadline time.Time) (done bool, err error) {
	if ctx != nil && ctx.Err() != nil {
		return true, ctx.Err()
	}
	remaining := time.Until(deadline)
	if remaining <= 0 {
		return true, nil
	}
	if err := schema.SleepContext(ctx, min(step, remaining)); err != nil {
		return true, err
	}
	return false, nil
}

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
		reqCtx, cancel, opts, ok := pollRequestContextAndOpts(ctx, deadline)
		if !ok {
			if ctx != nil && ctx.Err() != nil {
				return ctx.Err()
			}
			break
		}
		items, err := c.ListItems(reqCtx, "/apis/apiextensions.k8s.io/v1/customresourcedefinitions", opts)
		cancel()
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
		done, sleepErr := sleepPollStep(ctx, step, deadline)
		if sleepErr != nil {
			return sleepErr
		}
		if done {
			break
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
// object label kueue-optimizer.gke.io/initial-pod=true, using typed client-go AdmissionregistrationV1.
func (c *ChamberClient) EnsureKueueWebhookNamespaceExclusions(ctx context.Context, excludedNamespaces []string) error {
	reqCtx, cancel := c.withDefaultTimeout(ctx)
	defer cancel()

	// 1. MutatingWebhookConfiguration
	const mwhName = "kueue-mutating-webhook-configuration"
	mwh, err := c.clientset.AdmissionregistrationV1().MutatingWebhookConfigurations().Get(reqCtx, mwhName, metav1.GetOptions{})
	if err != nil {
		if !apierrors.IsNotFound(err) {
			return c.wrapDynamicError("GET", "/apis/admissionregistration.k8s.io/v1/mutatingwebhookconfigurations/"+mwhName, err, nil)
		}
	} else if len(mwh.Webhooks) > 0 {
		changed := false
		for i := range mwh.Webhooks {
			wh := &mwh.Webhooks[i]
			if wh.NamespaceSelector == nil {
				wh.NamespaceSelector = &metav1.LabelSelector{}
			}
			if ensureTypedNamespaceSelectorExclusions(wh.NamespaceSelector, excludedNamespaces) {
				changed = true
			}
			if wh.Name == "mpod.kb.io" {
				if wh.ObjectSelector == nil {
					wh.ObjectSelector = &metav1.LabelSelector{}
				}
				if ensureLabelSelectorNotIn(wh.ObjectSelector, initialPodSelectorKey, "true") {
					changed = true
				}
			}
		}
		if changed {
			patchObj := map[string]any{
				"apiVersion": "admissionregistration.k8s.io/v1",
				"kind":       "MutatingWebhookConfiguration",
				"metadata":   map[string]any{"name": mwh.Name},
				"webhooks":   mwh.Webhooks,
			}
			if err := c.SSAApplyDoc(reqCtx, patchObj, ""); err != nil {
				return err
			}
		}
	}

	// 2. ValidatingWebhookConfiguration
	const vwhName = "kueue-validating-webhook-configuration"
	vwh, err := c.clientset.AdmissionregistrationV1().ValidatingWebhookConfigurations().Get(reqCtx, vwhName, metav1.GetOptions{})
	if err != nil {
		if !apierrors.IsNotFound(err) {
			return c.wrapDynamicError("GET", "/apis/admissionregistration.k8s.io/v1/validatingwebhookconfigurations/"+vwhName, err, nil)
		}
	} else if len(vwh.Webhooks) > 0 {
		changed := false
		for i := range vwh.Webhooks {
			wh := &vwh.Webhooks[i]
			if wh.NamespaceSelector == nil {
				wh.NamespaceSelector = &metav1.LabelSelector{}
			}
			if ensureTypedNamespaceSelectorExclusions(wh.NamespaceSelector, excludedNamespaces) {
				changed = true
			}
		}
		if changed {
			patchObj := map[string]any{
				"apiVersion": "admissionregistration.k8s.io/v1",
				"kind":       "ValidatingWebhookConfiguration",
				"metadata":   map[string]any{"name": vwh.Name},
				"webhooks":   vwh.Webhooks,
			}
			if err := c.SSAApplyDoc(reqCtx, patchObj, ""); err != nil {
				return err
			}
		}
	}

	return nil
}

func ensureTypedNamespaceSelectorExclusions(sel *metav1.LabelSelector, excludedNamespaces []string) bool {
	if sel == nil {
		return false
	}
	changed := false
	hasNSExpr := false
	hasExclLabel := false
	for i := range sel.MatchExpressions {
		ex := &sel.MatchExpressions[i]
		if ex.Key == "kubernetes.io/metadata.name" && ex.Operator == metav1.LabelSelectorOpNotIn {
			hasNSExpr = true
			existing := make(map[string]struct{}, len(ex.Values))
			for _, v := range ex.Values {
				existing[v] = struct{}{}
			}
			for _, nsName := range excludedNamespaces {
				if nsName == "" {
					continue
				}
				if _, present := existing[nsName]; !present {
					ex.Values = append(ex.Values, nsName)
					existing[nsName] = struct{}{}
					changed = true
				}
			}
		} else if ex.Key == kueueExcludeLabelKey && ex.Operator == metav1.LabelSelectorOpNotIn {
			hasExclLabel = true
		}
	}
	if !hasNSExpr {
		var vals []string
		seen := make(map[string]struct{}, len(excludedNamespaces))
		for _, nsName := range excludedNamespaces {
			if nsName == "" {
				continue
			}
			if _, present := seen[nsName]; !present {
				vals = append(vals, nsName)
				seen[nsName] = struct{}{}
			}
		}
		if len(vals) > 0 {
			sel.MatchExpressions = append(sel.MatchExpressions, metav1.LabelSelectorRequirement{
				Key:      "kubernetes.io/metadata.name",
				Operator: metav1.LabelSelectorOpNotIn,
				Values:   vals,
			})
			changed = true
		}
	}
	if !hasExclLabel {
		sel.MatchExpressions = append(sel.MatchExpressions, metav1.LabelSelectorRequirement{
			Key:      kueueExcludeLabelKey,
			Operator: metav1.LabelSelectorOpNotIn,
			Values:   []string{"true"},
		})
		changed = true
	}
	return changed
}

func ensureLabelSelectorNotIn(sel *metav1.LabelSelector, key, value string) bool {
	for _, ex := range sel.MatchExpressions {
		if ex.Key == key && ex.Operator == metav1.LabelSelectorOpNotIn {
			return false
		}
	}
	sel.MatchExpressions = append(sel.MatchExpressions, metav1.LabelSelectorRequirement{
		Key:      key,
		Operator: metav1.LabelSelectorOpNotIn,
		Values:   []string{value},
	})
	return true
}

// ClearWorkloadNamespace deletes workload collections in parent-before-child order
// inside workloadNS and optionally deletes the sample "cluster-queue" ClusterQueue.
func (c *ChamberClient) ClearWorkloadNamespace(ctx context.Context, workloadNS string, deleteSampleCQ bool) error {
	ns := strings.TrimSpace(workloadNS)
	if ns == "" {
		ns = c.WorkloadNamespace()
	}
	escNS := url.PathEscape(ns)
	collections := []string{
		fmt.Sprintf("/apis/jobset.x-k8s.io/v1alpha2/namespaces/%s/jobsets", escNS),
		fmt.Sprintf("/apis/apps/v1/namespaces/%s/deployments", escNS),
		fmt.Sprintf("/apis/apps/v1/namespaces/%s/statefulsets", escNS),
		fmt.Sprintf("/apis/apps/v1/namespaces/%s/replicasets", escNS),
		fmt.Sprintf("/apis/batch/v1/namespaces/%s/jobs", escNS),
		fmt.Sprintf("/apis/kueue.x-k8s.io/v1beta2/namespaces/%s/workloads", escNS),
		fmt.Sprintf("/api/v1/namespaces/%s/pods", escNS),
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
		reqCtx, cancel, opts, ok := pollRequestContextAndOpts(ctx, deadline)
		if !ok {
			if ctx != nil && ctx.Err() != nil {
				return ctx.Err()
			}
			break
		}
		cqItems, cqErr := c.ListItems(reqCtx, "/apis/kueue.x-k8s.io/v1beta2/clusterqueues", opts)
		var lqItems []map[string]any
		var lqErr error
		if cqErr == nil {
			if rem := time.Until(deadline); rem > 0 {
				opts.Timeout = min(rem, maxPollRequestTimeout)
				lqItems, lqErr = c.ListItems(reqCtx, "/apis/kueue.x-k8s.io/v1beta2/localqueues", opts)
			} else {
				lqErr = context.DeadlineExceeded
			}
		}
		cancel()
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
					ns = defaultNS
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

		done, sleepErr := sleepPollStep(ctx, step, deadline)
		if sleepErr != nil {
			return sleepErr
		}
		if done {
			break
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
