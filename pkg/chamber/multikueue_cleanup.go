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
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	nodev1 "k8s.io/api/node/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	k8sschema "k8s.io/apimachinery/pkg/runtime/schema"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

type gvrDeleteTarget struct {
	gvr        k8sschema.GroupVersionResource
	namespace  string
	background bool
}

type cleanupResourceSpec struct {
	gvr        k8sschema.GroupVersionResource
	apiVersion string
	kind       string
	label      string
}

func deleteCollectionsParallel(ctx context.Context, cc *k8sclient.ChamberClient, targets []gvrDeleteTarget) error {
	if len(targets) == 0 {
		return nil
	}
	var (
		mu   sync.Mutex
		errs []error
	)
	if err := schema.RunBounded(ctx, targets, 24, func(c context.Context, t gvrDeleteTarget) error {
		if dErr := cc.DeleteCollectionByGVR(c, t.gvr, t.namespace, t.background); dErr != nil {
			if c.Err() != nil {
				return dErr
			}
			mu.Lock()
			errs = append(errs, dErr)
			mu.Unlock()
		}
		return nil
	}); err != nil {
		mu.Lock()
		errs = append(errs, err)
		mu.Unlock()
	}
	return errors.Join(errs...)
}

func deleteNamedObjectsParallel(
	ctx context.Context,
	cc *k8sclient.ChamberClient,
	apiVersion, kind, namespace string,
	names []string,
) error {
	if len(names) == 0 {
		return nil
	}
	var (
		mu   sync.Mutex
		errs []error
	)
	if err := schema.RunBounded(ctx, names, 24, func(c context.Context, name string) error {
		if dErr := cc.DeleteObj(c, apiVersion, kind, namespace, name, true); dErr != nil {
			if c.Err() != nil {
				return dErr
			}
			mu.Lock()
			errs = append(errs, dErr)
			mu.Unlock()
		}
		return nil
	}); err != nil {
		mu.Lock()
		errs = append(errs, err)
		mu.Unlock()
	}
	return errors.Join(errs...)
}

func deleteAllClusterScopedByGVR(
	ctx context.Context,
	cc *k8sclient.ChamberClient,
	spec cleanupResourceSpec,
	listTimeout time.Duration,
	includeFn func(string) bool,
) (int, error) {
	listCtx, cancel := context.WithTimeout(ctx, max(listTimeout, 15*time.Second))
	items, err := cc.ListUnstructured(listCtx, spec.gvr, "", metav1.ListOptions{})
	cancel()
	if err != nil {
		if k8sclient.IsStatusNotFound(err) {
			return 0, nil
		}
		return 0, err
	}
	if len(items) == 0 {
		return 0, nil
	}
	names := make([]string, 0, len(items))
	for _, obj := range items {
		if obj == nil {
			continue
		}
		if n := obj.GetName(); n != "" && (includeFn == nil || includeFn(n)) {
			names = append(names, n)
		}
	}
	if len(names) == 0 {
		return 0, nil
	}
	return len(names), deleteNamedObjectsParallel(ctx, cc, spec.apiVersion, spec.kind, "", names)
}

func nameEquals(target string) func(*unstructured.Unstructured) bool {
	return func(o *unstructured.Unstructured) bool {
		return o != nil && o.GetName() == target
	}
}

func deleteSecretsSorted(ctx context.Context, cc *k8sclient.ChamberClient, secretNames map[string]bool) error {
	var errs []error
	for _, sn := range schema.SortedKeys(secretNames) {
		if err := cc.DeleteObj(ctx, corev1.SchemeGroupVersion.String(), "Secret", "kueue-system", sn, true); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// WaitCollectionEmpty polls gvr (scoped to namespace when non-empty) until no items satisfy
// predicate (or timeout expires). A non-positive timeout returns false immediately without
// issuing an RPC; HTTP 404 is treated as empty and returns true.
func WaitCollectionEmpty(
	ctx context.Context,
	cc *k8sclient.ChamberClient,
	gvr k8sschema.GroupVersionResource,
	namespace string,
	predicate func(*unstructured.Unstructured) bool,
	timeout time.Duration,
	warnLabel, chamberNS string,
) bool {
	if ctx.Err() != nil || timeout <= 0 {
		return false
	}
	deadline := time.Now().Add(timeout)
	for {
		if ctx.Err() != nil {
			return false
		}
		rem := time.Until(deadline)
		if rem <= 0 {
			break
		}
		reqTimeout := min(5*time.Second, rem)
		reqCtx, cancel := k8sclient.WithFastFailTimeout(ctx, reqTimeout)
		items, err := cc.ListUnstructured(reqCtx, gvr, namespace, metav1.ListOptions{})
		cancel()
		if k8sclient.IsStatusNotFound(err) {
			return true
		}
		if err == nil {
			remaining := 0
			for _, it := range items {
				if predicate == nil || predicate(it) {
					remaining++
				}
			}
			if remaining == 0 {
				return true
			}
		}
		rem = time.Until(deadline)
		if rem <= 0 {
			break
		}
		if err := schema.SleepContext(ctx, min(250*time.Millisecond, rem)); err != nil {
			return false
		}
	}
	if warnLabel != "" {
		chamberWarnf(
			os.Stderr,
			"    WARNING: Timed out after %.0fs waiting for %s to clear in chamber '%s'; remaining objects may block downstream deletion.\n",
			timeout.Seconds(), warnLabel, chamberNS,
		)
	}
	return false
}

// ClearManagerMultiKueueCRsOptions configures ClearManagerMultiKueueCRs.
type ClearManagerMultiKueueCRsOptions struct {
	KnownSecretNames         []string
	DeleteAllQueues          bool
	AdmissionCheckName       string
	MultiKueueConfigName     string
	WorkerClusterNames       []string
	WaitTimeout              time.Duration
	DeleteClusterQueuesFirst bool
}

// ClearManagerMultiKueueCRs deletes MultiKueue CRs and worker kubeconfig Secrets on a manager chamber.
func ClearManagerMultiKueueCRs(ctx context.Context, mgr *ChamberManager, opts ClearManagerMultiKueueCRsOptions) error {
	cc := mgr.ChamberClient()
	if cc == nil {
		return fmt.Errorf("chamber %q is not connected", mgr.ChamberNamespace)
	}
	waitTimeout := opts.WaitTimeout
	if waitTimeout <= 0 {
		waitTimeout = 15 * time.Second
	}
	kueueAPI := kueuev1beta2.SchemeGroupVersion.String()
	var errs []error
	recordErr := func(err error) {
		if err != nil {
			errs = append(errs, err)
		}
	}

	if opts.DeleteAllQueues {
		if opts.DeleteClusterQueuesFirst {
			cqSpec := cleanupResourceSpec{k8sclient.ClusterQueueV1Beta2GVR, kueueAPI, "ClusterQueue", "ClusterQueues"}
			n, err := deleteAllClusterScopedByGVR(ctx, cc, cqSpec, waitTimeout, nil)
			recordErr(err)
			if n > 0 {
				WaitCollectionEmpty(ctx, cc, cqSpec.gvr, "", nil, min(waitTimeout, 15*time.Second), cqSpec.label, mgr.ChamberNamespace)
			}
		}
		for _, spec := range []cleanupResourceSpec{
			{k8sclient.AdmissionCheckV1Beta2GVR, kueueAPI, "AdmissionCheck", "admissionchecks"},
			{k8sclient.MultiKueueConfigV1Beta2GVR, kueueAPI, "MultiKueueConfig", "multikueueconfigs"},
			{k8sclient.MultiKueueClusterV1Beta2GVR, kueueAPI, "MultiKueueCluster", "multikueueclusters"},
		} {
			n, err := deleteAllClusterScopedByGVR(ctx, cc, spec, waitTimeout, nil)
			recordErr(err)
			if n > 0 {
				WaitCollectionEmpty(ctx, cc, spec.gvr, "", nil, min(waitTimeout, 10*time.Second), spec.label, mgr.ChamberNamespace)
			}
		}

		secretNames := map[string]bool{}
		for _, s := range opts.KnownSecretNames {
			if s != "" {
				secretNames[s] = true
			}
		}
		listCtx, listCancel := context.WithTimeout(ctx, max(waitTimeout, 15*time.Second))
		secList, err := cc.Clientset().CoreV1().Secrets("kueue-system").List(listCtx, metav1.ListOptions{})
		listCancel()
		if err != nil {
			if !k8sclient.IsStatusNotFound(err) {
				recordErr(err)
			}
		} else {
			for i := range secList.Items {
				sec := &secList.Items[i]
				if sec.Name == "" {
					continue
				}
				partOf := sec.Labels["app.kubernetes.io/part-of"]
				if secretNames[sec.Name] ||
					partOf == schema.MultiKueuePartOfLabelValue ||
					partOf == "kueue-optimizer-testrunner" ||
					strings.HasPrefix(sec.Name, "multikueue-") ||
					strings.HasSuffix(sec.Name, "-kubeconfig") ||
					(strings.HasPrefix(sec.Name, "mk-") && strings.HasSuffix(sec.Name, "-kc")) {
					secretNames[sec.Name] = true
				}
			}
		}
		recordErr(deleteSecretsSorted(ctx, cc, secretNames))
		return errors.Join(errs...)
	}

	if opts.AdmissionCheckName != "" {
		recordErr(cc.DeleteObj(ctx, kueueAPI, "AdmissionCheck", "", opts.AdmissionCheckName, true))
		WaitCollectionEmpty(ctx, cc, k8sclient.AdmissionCheckV1Beta2GVR, "", nameEquals(opts.AdmissionCheckName),
			min(waitTimeout, 10*time.Second), fmt.Sprintf("AdmissionCheck '%s'", opts.AdmissionCheckName), mgr.ChamberNamespace)
	}
	if opts.MultiKueueConfigName != "" {
		recordErr(cc.DeleteObj(ctx, kueueAPI, "MultiKueueConfig", "", opts.MultiKueueConfigName, true))
		WaitCollectionEmpty(ctx, cc, k8sclient.MultiKueueConfigV1Beta2GVR, "", nameEquals(opts.MultiKueueConfigName),
			min(waitTimeout, 10*time.Second), fmt.Sprintf("MultiKueueConfig '%s'", opts.MultiKueueConfigName), mgr.ChamberNamespace)
	}
	if len(opts.WorkerClusterNames) > 0 {
		targets := map[string]bool{}
		for _, cname := range opts.WorkerClusterNames {
			if cname != "" {
				targets[cname] = true
				recordErr(cc.DeleteObj(ctx, kueueAPI, "MultiKueueCluster", "", cname, true))
			}
		}
		if len(targets) > 0 {
			WaitCollectionEmpty(ctx, cc, k8sclient.MultiKueueClusterV1Beta2GVR, "", func(o *unstructured.Unstructured) bool {
				return o != nil && targets[o.GetName()]
			}, min(waitTimeout, 10*time.Second), "MultiKueueClusters", mgr.ChamberNamespace)
		}
	}

	scopedSecrets := map[string]bool{}
	for _, s := range opts.KnownSecretNames {
		if s != "" {
			scopedSecrets[s] = true
		}
	}
	lblSel := labels.SelectorFromSet(labels.Set{"app.kubernetes.io/part-of": schema.MultiKueuePartOfLabelValue}).String()
	listCtx, listCancel := context.WithTimeout(ctx, max(waitTimeout, 15*time.Second))
	secList, err := cc.Clientset().CoreV1().Secrets("kueue-system").List(listCtx, metav1.ListOptions{LabelSelector: lblSel})
	listCancel()
	if err != nil {
		if !k8sclient.IsStatusNotFound(err) {
			recordErr(err)
		}
	} else {
		for i := range secList.Items {
			if sn := secList.Items[i].Name; sn != "" {
				scopedSecrets[sn] = true
			}
		}
	}
	recordErr(deleteSecretsSorted(ctx, cc, scopedSecrets))
	return errors.Join(errs...)
}

// CleanupChamberKueueResourcesOptions configures CleanupChamberKueueResourcesViaAPI.
type CleanupChamberKueueResourcesOptions struct {
	WorkloadNamespace       string
	ExtraNamespaces         []string
	IsManager               bool
	DeleteAllQueues         bool
	ClusterQueueName        string
	LocalQueueName          string
	ResourceFlavorName      string
	AdmissionCheckName      string
	MultiKueueConfigName    string
	WorkerClusterNames      []string
	WorkerSecretNames       []string
	DeleteNamespace         bool
	BackgroundPropagation   bool
	IncludeDefaultNamespace bool
	WaitTimeout             time.Duration
}

// CleanupChamberKueueResourcesViaAPI performs 5-wave dependency-ordered cleanup over HTTPS API
// to prevent Kueue finalizer deadlocks across workloads, queues, MultiKueue CRs, and flavors.
func CleanupChamberKueueResourcesViaAPI(ctx context.Context, mgr *ChamberManager, opts CleanupChamberKueueResourcesOptions) error {
	cc := mgr.ChamberClient()
	if cc == nil {
		return fmt.Errorf("chamber %q is not connected", mgr.ChamberNamespace)
	}
	waitTimeout := opts.WaitTimeout
	if waitTimeout <= 0 {
		waitTimeout = 30 * time.Second
	}
	kueueAPI := kueuev1beta2.SchemeGroupVersion.String()
	wlNS := opts.WorkloadNamespace
	var errs []error
	recordErr := func(err error) {
		if err != nil {
			errs = append(errs, err)
		}
	}

	targetNamespaces := map[string]bool{}
	if wlNS != "" && !schema.CoreSystemNamespaces[wlNS] {
		targetNamespaces[wlNS] = true
	}
	for _, ns := range opts.ExtraNamespaces {
		if ns != "" && !schema.CoreSystemNamespaces[ns] {
			targetNamespaces[ns] = true
		}
	}
	if opts.DeleteAllQueues {
		listCtx, listCancel := context.WithTimeout(ctx, max(waitTimeout, 15*time.Second))
		nsList, err := cc.Clientset().CoreV1().Namespaces().List(listCtx, metav1.ListOptions{})
		listCancel()
		if err != nil {
			if !k8sclient.IsStatusNotFound(err) {
				recordErr(err)
			}
		} else {
			for i := range nsList.Items {
				if n := nsList.Items[i].Name; n != "" && !schema.SystemNamespaces[n] {
					targetNamespaces[n] = true
				}
			}
		}

		wlCtx, wlCancel := context.WithTimeout(ctx, max(waitTimeout, 15*time.Second))
		wlList, wlErr := cc.Kueue().KueueV1beta2().Workloads(metav1.NamespaceAll).List(wlCtx, metav1.ListOptions{})
		wlCancel()
		if wlErr != nil {
			if !k8sclient.IsStatusNotFound(wlErr) {
				recordErr(wlErr)
			}
		} else {
			for i := range wlList.Items {
				if nsVal := strings.TrimSpace(wlList.Items[i].Namespace); nsVal != "" && !schema.CoreSystemNamespaces[nsVal] {
					targetNamespaces[nsVal] = true
				}
			}
		}

		lqCtx, lqCancel := context.WithTimeout(ctx, max(waitTimeout, 15*time.Second))
		lqList, lqErr := cc.Kueue().KueueV1beta2().LocalQueues(metav1.NamespaceAll).List(lqCtx, metav1.ListOptions{})
		lqCancel()
		if lqErr != nil {
			if !k8sclient.IsStatusNotFound(lqErr) {
				recordErr(lqErr)
			}
		} else {
			for i := range lqList.Items {
				if nsVal := strings.TrimSpace(lqList.Items[i].Namespace); nsVal != "" && !schema.CoreSystemNamespaces[nsVal] {
					targetNamespaces[nsVal] = true
				}
			}
		}
		if opts.IncludeDefaultNamespace {
			targetNamespaces["default"] = true
		}
	}

	sortedNS := schema.SortedKeys(targetNamespaces)
	inTargetNS := func(obj *unstructured.Unstructured) bool {
		if obj == nil {
			return false
		}
		return targetNamespaces[defaultNamespace(obj.GetNamespace())]
	}

	// Wave 1: Delete parent workloads -> child Jobs/ReplicaSets -> Pods + wait Pods empty.
	type waveEntry struct {
		gvr        k8sschema.GroupVersionResource
		background bool
	}
	waves := [][]waveEntry{
		{
			{k8sclient.JobSetV1Alpha2GVR, opts.BackgroundPropagation},
			{k8sclient.DeploymentsV1GVR, opts.BackgroundPropagation},
			{k8sclient.StatefulSetsV1GVR, opts.BackgroundPropagation},
		},
		{
			{k8sclient.JobsV1GVR, opts.BackgroundPropagation},
			{k8sclient.ReplicaSetsV1GVR, opts.BackgroundPropagation},
		},
		{
			{k8sclient.PodsV1GVR, false},
		},
	}
	for _, wave := range waves {
		targets := make([]gvrDeleteTarget, 0, len(sortedNS)*len(wave))
		for _, ns := range sortedNS {
			for _, entry := range wave {
				targets = append(targets, gvrDeleteTarget{
					gvr:        entry.gvr,
					namespace:  ns,
					background: entry.background,
				})
			}
		}
		recordErr(deleteCollectionsParallel(ctx, cc, targets))
	}
	if opts.DeleteAllQueues {
		WaitCollectionEmpty(ctx, cc, k8sclient.PodsV1GVR, "", inTargetNS, min(waitTimeout, 10*time.Second), "workload Pods", mgr.ChamberNamespace)
	} else if len(sortedNS) > 0 {
		podWaitDeadline := time.Now().Add(min(waitTimeout, 10*time.Second))
		for _, ns := range sortedNS {
			rem := time.Until(podWaitDeadline)
			if ctx.Err() != nil || rem <= 0 {
				break
			}
			WaitCollectionEmpty(ctx, cc, k8sclient.PodsV1GVR, ns, nil, rem, "", mgr.ChamberNamespace)
		}
	}

	// Wave 2: Delete Workloads + wait empty.
	wlTargets := make([]gvrDeleteTarget, 0, len(sortedNS))
	for _, ns := range sortedNS {
		wlTargets = append(wlTargets, gvrDeleteTarget{gvr: k8sclient.WorkloadV1Beta2GVR, namespace: ns})
	}
	recordErr(deleteCollectionsParallel(ctx, cc, wlTargets))
	if opts.DeleteAllQueues {
		WaitCollectionEmpty(ctx, cc, k8sclient.WorkloadV1Beta2GVR, "", inTargetNS, min(waitTimeout, 15*time.Second), "Workloads", mgr.ChamberNamespace)
	} else if len(sortedNS) > 0 {
		wlWaitDeadline := time.Now().Add(min(waitTimeout, 15*time.Second))
		for _, ns := range sortedNS {
			rem := time.Until(wlWaitDeadline)
			if ctx.Err() != nil || rem <= 0 {
				break
			}
			WaitCollectionEmpty(ctx, cc, k8sclient.WorkloadV1Beta2GVR, ns, nil, rem, "", mgr.ChamberNamespace)
		}
	}

	// Wave 3: Delete LocalQueues -> ClusterQueues + wait ClusterQueues empty.
	if opts.DeleteAllQueues {
		lqTargets := make([]gvrDeleteTarget, 0, len(sortedNS))
		for _, ns := range sortedNS {
			lqTargets = append(lqTargets, gvrDeleteTarget{gvr: k8sclient.LocalQueueV1Beta2GVR, namespace: ns})
		}
		recordErr(deleteCollectionsParallel(ctx, cc, lqTargets))
		if opts.BackgroundPropagation {
			WaitCollectionEmpty(ctx, cc, k8sclient.LocalQueueV1Beta2GVR, "", inTargetNS, min(waitTimeout, 10*time.Second), "LocalQueues", mgr.ChamberNamespace)
		}
		cqSpec := cleanupResourceSpec{k8sclient.ClusterQueueV1Beta2GVR, kueueAPI, "ClusterQueue", "ClusterQueues"}
		n, err := deleteAllClusterScopedByGVR(ctx, cc, cqSpec, waitTimeout, nil)
		recordErr(err)
		if n > 0 {
			WaitCollectionEmpty(ctx, cc, cqSpec.gvr, "", nil, min(waitTimeout, 15*time.Second), cqSpec.label, mgr.ChamberNamespace)
		}
	} else {
		if opts.LocalQueueName != "" {
			recordErr(cc.DeleteObj(ctx, kueueAPI, "LocalQueue", wlNS, opts.LocalQueueName, true))
		}
		if opts.ClusterQueueName != "" {
			recordErr(cc.DeleteObj(ctx, kueueAPI, "ClusterQueue", "", opts.ClusterQueueName, true))
			WaitCollectionEmpty(ctx, cc, k8sclient.ClusterQueueV1Beta2GVR, "", nameEquals(opts.ClusterQueueName),
				min(waitTimeout, 15*time.Second), "", mgr.ChamberNamespace)
			if err := ctx.Err(); err != nil {
				recordErr(err)
				return errors.Join(errs...)
			}
		}
	}

	// Wave 4: On manager, delete MultiKueue CRs and kubeconfig Secrets.
	if opts.IsManager {
		if err := ClearManagerMultiKueueCRs(ctx, mgr, ClearManagerMultiKueueCRsOptions{
			KnownSecretNames:         opts.WorkerSecretNames,
			DeleteAllQueues:          opts.DeleteAllQueues,
			AdmissionCheckName:       opts.AdmissionCheckName,
			MultiKueueConfigName:     opts.MultiKueueConfigName,
			WorkerClusterNames:       opts.WorkerClusterNames,
			WaitTimeout:              waitTimeout,
			DeleteClusterQueuesFirst: false,
		}); err != nil {
			recordErr(err)
			if ctx.Err() != nil {
				return errors.Join(errs...)
			}
		}
	}

	// Wave 5: Delete ResourceFlavors, TAS/scheduling prereqs, and optional workload Namespace.
	if opts.DeleteAllQueues {
		for _, spec := range []cleanupResourceSpec{
			{k8sclient.ResourceFlavorV1Beta2GVR, kueueAPI, "ResourceFlavor", "ResourceFlavors"},
			{k8sclient.TopologyV1Beta2GVR, kueueAPI, "Topology", "Topologies"},
			{k8sclient.CohortV1Beta2GVR, kueueAPI, "Cohort", "Cohorts"},
			{k8sclient.WorkloadPriorityClassV1Beta2GVR, kueueAPI, "WorkloadPriorityClass", ""},
			{k8sclient.RuntimeClassesV1GVR, nodev1.SchemeGroupVersion.String(), "RuntimeClass", ""},
		} {
			n, lErr := deleteAllClusterScopedByGVR(ctx, cc, spec, waitTimeout, nil)
			recordErr(lErr)
			if n > 0 && spec.label != "" {
				WaitCollectionEmpty(ctx, cc, spec.gvr, "", nil, min(waitTimeout, 10*time.Second), spec.label, mgr.ChamberNamespace)
			}
		}
		pcSpec := cleanupResourceSpec{k8sclient.PriorityClassesV1GVR, schedulingv1.SchemeGroupVersion.String(), "PriorityClass", ""}
		_, pcErr := deleteAllClusterScopedByGVR(ctx, cc, pcSpec, waitTimeout, func(name string) bool {
			return !strings.HasPrefix(name, "system-")
		})
		recordErr(pcErr)
	} else if opts.ResourceFlavorName != "" {
		recordErr(cc.DeleteObj(ctx, kueueAPI, "ResourceFlavor", "", opts.ResourceFlavorName, true))
	}

	if opts.DeleteNamespace && wlNS != "" && wlNS != "default" {
		recordErr(cc.DeleteObj(ctx, corev1.SchemeGroupVersion.String(), "Namespace", "", wlNS, true))
	}
	return errors.Join(errs...)
}
