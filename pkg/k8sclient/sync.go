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
	"sort"
	"strings"
	"time"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	k8sschema "k8s.io/apimachinery/pkg/runtime/schema"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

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

func pollRequestContext(parentCtx context.Context, deadline time.Time) (context.Context, context.CancelFunc, bool) {
	if parentCtx == nil {
		parentCtx = context.Background()
	}
	if parentCtx.Err() != nil {
		return nil, func() {}, false
	}
	remaining := time.Until(deadline)
	if remaining <= 0 {
		return nil, func() {}, false
	}
	deadlineCtx, cancel := context.WithDeadline(parentCtx, deadline)
	reqCtx := WithAttemptTimeout(deadlineCtx, min(remaining, maxPollRequestTimeout))
	return reqCtx, cancel, true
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
		reqCtx, cancel, ok := pollRequestContext(ctx, deadline)
		if !ok {
			if ctx != nil && ctx.Err() != nil {
				return ctx.Err()
			}
			break
		}
		list, err := c.dynamic.Resource(CustomResourceDefinitionV1GVR).List(reqCtx, metav1.ListOptions{})
		cancel()
		if err == nil && list != nil {
			established := make(map[string]struct{}, len(list.Items))
			for i := range list.Items {
				item := &list.Items[i]
				if schema.HasConditionTrue(item.Object, "Established") {
					established[item.GetName()] = struct{}{}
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
	reqCtx := ensureContext(ctx)

	// 1. MutatingWebhookConfiguration
	const mwhName = "kueue-mutating-webhook-configuration"
	mwh, err := c.clientset.AdmissionregistrationV1().MutatingWebhookConfigurations().Get(reqCtx, mwhName, metav1.GetOptions{})
	if err != nil {
		if !apierrors.IsNotFound(err) {
			mwhPath, _ := buildAPIPath(MutatingWebhookConfigurationsV1GVR, false, "", mwhName, "")
			return c.wrapDynamicError("GET", mwhPath, err, nil)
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
			patchObj := &admissionregistrationv1.MutatingWebhookConfiguration{
				TypeMeta: metav1.TypeMeta{
					APIVersion: admissionregistrationv1.SchemeGroupVersion.String(),
					Kind:       "MutatingWebhookConfiguration",
				},
				ObjectMeta: metav1.ObjectMeta{Name: mwh.Name},
				Webhooks:   mwh.Webhooks,
			}
			if err := c.SSAApply(reqCtx, patchObj, ""); err != nil {
				return err
			}
		}
	}

	// 2. ValidatingWebhookConfiguration
	const vwhName = "kueue-validating-webhook-configuration"
	vwh, err := c.clientset.AdmissionregistrationV1().ValidatingWebhookConfigurations().Get(reqCtx, vwhName, metav1.GetOptions{})
	if err != nil {
		if !apierrors.IsNotFound(err) {
			vwhPath, _ := buildAPIPath(ValidatingWebhookConfigurationsV1GVR, false, "", vwhName, "")
			return c.wrapDynamicError("GET", vwhPath, err, nil)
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
			patchObj := &admissionregistrationv1.ValidatingWebhookConfiguration{
				TypeMeta: metav1.TypeMeta{
					APIVersion: admissionregistrationv1.SchemeGroupVersion.String(),
					Kind:       "ValidatingWebhookConfiguration",
				},
				ObjectMeta: metav1.ObjectMeta{Name: vwh.Name},
				Webhooks:   vwh.Webhooks,
			}
			if err := c.SSAApply(reqCtx, patchObj, ""); err != nil {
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
	collections := []k8sschema.GroupVersionResource{
		JobSetV1Alpha2GVR,
		DeploymentsV1GVR,
		StatefulSetsV1GVR,
		ReplicaSetsV1GVR,
		JobsV1GVR,
		WorkloadV1Beta2GVR,
		PodsV1GVR,
	}
	for _, gvr := range collections {
		if err := c.DeleteCollectionByGVR(ctx, gvr, ns, false); err != nil {
			return err
		}
	}
	if deleteSampleCQ {
		const sampleCQ = "cluster-queue"
		reqCtx := ensureContext(ctx)
		err := c.kueue.KueueV1beta2().ClusterQueues().Delete(reqCtx, sampleCQ, metav1.DeleteOptions{})
		if err != nil && !apierrors.IsNotFound(err) {
			cqPath, _ := buildAPIPath(ClusterQueueV1Beta2GVR, false, "", sampleCQ, "")
			return c.wrapDynamicError("DELETE", cqPath, err, nil)
		}
	}
	return nil
}

// ScaleQueueReadinessTimeout scales queue readiness wait deadlines proportionally with the
// number of active LocalQueues (`max(base, 60s + 50ms * lqCount)`) so wide clusters with
// thousands of queues do not time out prematurely while preserving explicit short timeouts
// on small scenarios (e.g. unit tests).
func ScaleQueueReadinessTimeout(base time.Duration, lqCount int) time.Duration {
	if base <= 0 {
		base = 60 * time.Second
	}
	if lqCount <= 0 {
		return base
	}
	scaled := 60*time.Second + time.Duration(lqCount)*50*time.Millisecond
	if base >= 60*time.Second || lqCount > 100 {
		if scaled > base {
			return scaled
		}
	}
	return base
}

// ExtractLocalQueueClusterQueue returns the spec.clusterQueue name from a typed or unstructured
// LocalQueue object, or "" if absent/unreadable.
func ExtractLocalQueueClusterQueue(doc runtime.Object) string {
	switch obj := doc.(type) {
	case *kueuev1beta2.LocalQueue:
		if obj != nil {
			return strings.TrimSpace(string(obj.Spec.ClusterQueue))
		}
	case *unstructured.Unstructured:
		if obj != nil {
			if val, ok, _ := unstructured.NestedString(obj.Object, "spec", "clusterQueue"); ok {
				return strings.TrimSpace(val)
			}
		}
	}
	return ""
}

// ApplyAndWaitQueues applies queue manifests in 3 dependency waves (Namespace ->
// prerequisites -> ClusterQueue/LocalQueue) and waits until all CQs and non-dangling LQs report Active=True.
func (c *ChamberClient) ApplyAndWaitQueues(ctx context.Context, queueDocs []runtime.Object, timeout time.Duration) error {
	if timeout <= 0 {
		timeout = 60 * time.Second
	}
	defaultNS := c.WorkloadNamespace()
	cqNames := make(map[string]struct{})
	lqTargets := make(map[[2]string]string)

	var nsDocs, prereqDocs, cqLQDocs []runtime.Object
	for _, doc := range queueDocs {
		if schema.IsNilRuntimeObject(doc) {
			continue
		}
		doc = ensureTypedObjectGVK(doc)
		kind := doc.GetObjectKind().GroupVersionKind().Kind
		var name, ns string
		if acc, err := meta.Accessor(doc); err == nil {
			name = strings.TrimSpace(acc.GetName())
			ns = strings.TrimSpace(acc.GetNamespace())
		}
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
				if ns == "" {
					ns = defaultNS
				}
				lqTargets[[2]string{ns, name}] = ExtractLocalQueueClusterQueue(doc)
			}
		default:
			prereqDocs = append(prereqDocs, doc)
		}
	}

	// Scope readiness wait to LocalQueues referencing an existing ClusterQueue in this manifest set
	// (skipping dangling optional LocalQueues that reference non-existent ClusterQueues).
	lqKeys := make(map[[2]string]struct{}, len(lqTargets))
	for key, targetCQ := range lqTargets {
		if len(cqNames) > 0 && targetCQ != "" {
			if _, exists := cqNames[targetCQ]; !exists {
				continue
			}
		}
		lqKeys[key] = struct{}{}
	}
	timeout = ScaleQueueReadinessTimeout(timeout, len(lqKeys))

	if err := ApplySliceParallel(ctx, c, nsDocs, 16, ""); err != nil {
		return err
	}
	if err := ApplySliceParallel(ctx, c, prereqDocs, 16, ""); err != nil {
		return err
	}
	if err := ApplySliceParallel(ctx, c, cqLQDocs, 16, ""); err != nil {
		return err
	}

	if len(cqNames) == 0 && len(lqKeys) == 0 {
		return nil
	}

	deadline := time.Now().Add(timeout)
	step := c.effectivePollInterval(500 * time.Millisecond)
	lastCQs := make(map[string]*kueuev1beta2.ClusterQueue)
	lastLQs := make(map[[2]string]*kueuev1beta2.LocalQueue)

	for {
		reqCtx, cancel, ok := pollRequestContext(ctx, deadline)
		if !ok {
			if ctx != nil && ctx.Err() != nil {
				return ctx.Err()
			}
			break
		}
		cqList, cqErr := c.kueue.KueueV1beta2().ClusterQueues().List(reqCtx, metav1.ListOptions{})
		var lqList *kueuev1beta2.LocalQueueList
		var lqErr error
		if cqErr == nil {
			lqList, lqErr = c.kueue.KueueV1beta2().LocalQueues(metav1.NamespaceAll).List(reqCtx, metav1.ListOptions{})
		}
		cancel()
		if cqErr == nil && lqErr == nil {
			lastCQs = make(map[string]*kueuev1beta2.ClusterQueue, len(cqList.Items))
			activeCQs := make(map[string]struct{}, len(cqList.Items))
			for i := range cqList.Items {
				cq := &cqList.Items[i]
				lastCQs[cq.Name] = cq
				if schema.HasMetaConditionTrue(cq.Status.Conditions, "Active") {
					activeCQs[cq.Name] = struct{}{}
				}
			}

			lastLQs = make(map[[2]string]*kueuev1beta2.LocalQueue, len(lqList.Items))
			activeLQs := make(map[[2]string]struct{}, len(lqList.Items))
			for i := range lqList.Items {
				lq := &lqList.Items[i]
				ns := lq.Namespace
				if ns == "" {
					ns = defaultNS
				}
				key := [2]string{ns, lq.Name}
				lastLQs[key] = lq
				if schema.HasMetaConditionTrue(lq.Status.Conditions, "Active") {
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

	const maxDiagEntries = 10
	var diagParts []string
	omittedDiag := 0
	appendDiag := func(msg string) {
		if len(diagParts) < maxDiagEntries {
			diagParts = append(diagParts, msg)
		} else {
			omittedDiag++
		}
	}
	for _, name := range schema.SortedKeys(cqNames) {
		obj := lastCQs[name]
		if obj == nil {
			appendDiag(fmt.Sprintf("ClusterQueue/%s: missing", name))
		} else if !schema.HasMetaConditionTrue(obj.Status.Conditions, "Active") {
			appendDiag(fmt.Sprintf("ClusterQueue/%s: %s", name, schema.SummarizeMetaCondition(obj.Status.Conditions, "Active")))
		}
	}
	for _, key := range sortedPairKeysMap(lqKeys) {
		obj := lastLQs[key]
		if obj == nil {
			appendDiag(fmt.Sprintf("LocalQueue/%s/%s: missing", key[0], key[1]))
		} else if !schema.HasMetaConditionTrue(obj.Status.Conditions, "Active") {
			appendDiag(fmt.Sprintf("LocalQueue/%s/%s: %s", key[0], key[1], schema.SummarizeMetaCondition(obj.Status.Conditions, "Active")))
		}
	}
	if omittedDiag > 0 {
		diagParts = append(diagParts, fmt.Sprintf("... +%d more", omittedDiag))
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
