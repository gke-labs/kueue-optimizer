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

package runner

import (
	"context"
	"fmt"
	"io"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func mkListPodsNoRetry(ctx context.Context, client *k8sclient.ChamberClient, ns string) (*corev1.PodList, error) {
	if client == nil || client.Clientset() == nil {
		return nil, fmt.Errorf("chamber clientset is nil")
	}
	coreAPI := client.Clientset().CoreV1()
	if rc := coreAPI.RESTClient(); rc != nil {
		out := &corev1.PodList{}
		req := rc.Get()
		if ns != "" {
			req = req.Namespace(ns)
		}
		if err := req.Resource("pods").VersionedParams(&metav1.ListOptions{}, metav1.ParameterCodec).MaxRetries(0).Do(ctx).Into(out); err != nil {
			return nil, err
		}
		return out, nil
	}
	return coreAPI.Pods(ns).List(ctx, metav1.ListOptions{})
}

func discoverPartialHeldPods(ctx context.Context, client *k8sclient.ChamberClient, items []*t0Link) [][2]string {
	if client == nil || len(items) == 0 {
		return nil
	}
	nsSet := make(map[string]bool)
	for _, it := range items {
		if it != nil && it.IsFinite() && it.Namespace() != "" {
			nsSet[it.Namespace()] = true
		}
	}
	if len(nsSet) == 0 {
		return nil
	}
	baseCtx := ctx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	scanCtx, cancel := k8sclient.WithFastFailTimeout(context.WithoutCancel(baseCtx), 10*time.Second)
	defer cancel()
	var partial [][2]string
	for _, ns := range sortedMapKeys(nsSet) {
		if scanCtx.Err() != nil {
			break
		}
		podList, err := mkListPodsNoRetry(scanCtx, client, ns)
		if err != nil || podList == nil {
			continue
		}
		for i := range podList.Items {
			pod := &podList.Items[i]
			if pod.DeletionTimestamp != nil || pod.Name == "" {
				continue
			}
			if strings.EqualFold(pod.Annotations[T0CompletionHoldAnnotation], "true") {
				partial = append(partial, [2]string{ns, pod.Name})
			}
		}
	}
	return partial
}

func bootstrapWorkerT0Links(
	ctx context.Context,
	wMgr *chamber.ChamberManager,
	wb *MultiKueueWorkerBundle,
	items []*t0Link,
	refEpoch float64,
	timeout time.Duration,
	onHeldPods func([][2]string),
	errOut io.Writer,
) ([][2]string, map[[2]string]bool, error) {
	heldTemplateWLKeys := make(map[[2]string]bool)
	if len(items) == 0 {
		return nil, heldTemplateWLKeys, nil
	}
	client := wMgr.ChamberClient()
	if client == nil {
		return nil, heldTemplateWLKeys, fmt.Errorf("worker '%s' chamber client is nil", wb.ClusterName)
	}
	cat := buildClusterResourceCatalog(wb.Bundle)
	nowStatusTS := rfc3339FromEpoch(float64(time.Now().UnixNano()) / 1e9)

	workloadPairs := make([]k8sclient.PreAdmittedWorkload, 0, len(items))
	type finalStatusEntry struct {
		it     *t0Link
		status kueuev1beta2.WorkloadStatus
	}
	var finalStatuses []finalStatusEntry
	parentDocs := make([]*unstructured.Unstructured, 0, len(items))

	for _, it := range items {
		srcIWL := it.Link.SourceIWL()
		var wlSpec kueuev1beta2.WorkloadSpec
		var mgrLabels map[string]string
		if it.MgrWorkload != nil {
			wlSpec = *it.MgrWorkload.Spec.DeepCopy()
			mgrLabels = it.MgrWorkload.Labels
		}
		var cqCands []string
		if it.Link.WorkerIWL != nil && it.Link.WorkerIWL.ClusterQueueName != "" {
			cqCands = append(cqCands, it.Link.WorkerIWL.ClusterQueueName)
		}
		if wlLQ := string(wlSpec.QueueName); wlLQ != "" {
			if m := cat.LQToCQ[[2]string{it.Namespace(), wlLQ}]; m != "" {
				cqCands = append(cqCands, m)
			}
		}
		if it.Link.WorkerIWL != nil && it.Link.WorkerIWL.LocalQueueName != "" {
			if m := cat.LQToCQ[[2]string{it.Namespace(), it.Link.WorkerIWL.LocalQueueName}]; m != "" {
				cqCands = append(cqCands, m)
			}
		}
		if it.Link.ManagerIWL.ClusterQueueName != "" {
			cqCands = append(cqCands, it.Link.ManagerIWL.ClusterQueueName)
		}
		cqName, cqDoc := resolveCQFromCatalog(cat, cqCands)

		psas, taByPS := buildPodSetAssignments(buildPSAOptions{
			WLSpec:      wlSpec,
			CQDoc:       cqDoc,
			Bundle:      wb.Bundle,
			Placements:  podPlacements(srcIWL),
			ScrapedPSAs: srcIWL.ScrapedPodSetAssignments,
			Pods:        srcIWL.Pods,
			Catalog:     cat,
		})
		it.TopologyAssignments = taByPS

		labels := copyStringMap(mgrLabels)
		delete(labels, "kueue.x-k8s.io/job-uid")
		labels[multiKueueOriginLabel] = it.Link.Origin
		wlDoc := &kueuev1beta2.Workload{
			TypeMeta: metav1.TypeMeta{
				APIVersion: kueuev1beta2.SchemeGroupVersion.String(),
				Kind:       "Workload",
			},
			ObjectMeta: metav1.ObjectMeta{
				Name:       it.WorkloadName(),
				Namespace:  it.Namespace(),
				Labels:     labels,
				Finalizers: []string{kueuev1beta2.ResourceInUseFinalizerName},
			},
			Spec: wlSpec,
		}
		workloadPairs = append(workloadPairs, k8sclient.PreAdmittedWorkload{
			Workload: wlDoc,
			Status:   preAdmittedStatus(cqName, psas, nowStatusTS, "worker"),
		})
		if it.AgeOffsetSec > 0 {
			finalStatuses = append(finalStatuses, finalStatusEntry{
				it:     it,
				status: preAdmittedStatus(cqName, psas, rfc3339FromEpoch(refEpoch-it.AgeOffsetSec), "worker"),
			})
		}

		parent := buildWorkerT0Parent(it)
		if it.IsFinite() && (it.Kind == "Job" || it.Kind == "JobSet") {
			heldTemplateWLKeys[[2]string{it.Namespace(), it.WorkloadName()}] = true
		}
		it.WorkerParentName = parent.GetName()
		if it.WorkerParentName == "" {
			it.WorkerParentName = it.Name
		}

		wlPodSets := wlSpec.PodSets
		matchedByPS := matchPodPlacementsForPodSets(wlPodSets, podPlacements(srcIWL), srcIWL.Pods)
		placementsByPS := make(map[string][]string, len(wlPodSets))
		skipPinPS := make(map[string]bool)
		for psN := range it.TopologyAssignments {
			skipPinPS[psN] = true
		}
		for i, ps := range wlPodSets {
			psN := string(ps.Name)
			if psN == "" {
				psN = "main"
			}
			placementsByPS[psN] = matchedByPS[i]
			if hasTopologyRequest(ps.TopologyRequest) {
				skipPinPS[psN] = true
			}
		}

		var nonTASTpls []podTemplateHandle
		for _, tpl := range iterParentPodTemplates(parent) {
			if !skipPinPS[tpl.PodSetName] {
				nonTASTpls = append(nonTASTpls, tpl)
			}
		}
		if len(nonTASTpls) > 0 {
			missingAny := false
			fallbackHosts := t0PlacementHosts(srcIWL, cat.NodesByName)
			for _, tpl := range nonTASTpls {
				psPl := placementsByPS[tpl.PodSetName]
				var psHosts []string
				if len(psPl) > 0 {
					allKnown := true
					hostSet := make(map[string]bool)
					for _, p := range psPl {
						nd, ok := cat.NodesByName[p]
						if p == "" || !ok || nd == nil {
							allKnown = false
							break
						}
						h := nd.Labels[hostnameLabel]
						if h == "" {
							h = p
						}
						hostSet[h] = true
					}
					if allKnown {
						psHosts = sortedMapKeys(hostSet)
					}
				} else if len(skipPinPS) == 0 {
					psHosts = fallbackHosts
				}
				if len(psHosts) > 0 {
					pinTemplateToHosts(tpl.Template, psHosts)
				} else {
					missingAny = true
				}
			}
			if missingAny && errOut != nil {
				fmt.Fprintf(
					errOut,
					"    WARNING: t0 workload '%s/%s' on worker '%s' has pods without a known node placement; leaving it unpinned.\n",
					it.Namespace(), it.WorkerParentName, wb.ClusterName,
				)
			}
		}
		parentDocs = append(parentDocs, parent)
	}

	if err := client.ApplyPreAdmittedWorkloadsParallel(ctx, workloadPairs, 16); err != nil {
		return nil, nil, err
	}
	hasStandalonePod := false
	hasFiniteLink := false
	var standaloneHeld [][2]string
	for _, it := range items {
		if it.IsFinite() {
			hasFiniteLink = true
		}
		if it.Kind == "Pod" {
			hasStandalonePod = true
			if it.IsFinite() && it.WorkerParentName != "" {
				standaloneHeld = append(standaloneHeld, [2]string{it.Namespace(), it.WorkerParentName})
			}
		}
	}
	if hasStandalonePod {
		_ = schema.SleepContext(ctx, 250*time.Millisecond)
	}
	if onHeldPods != nil && len(standaloneHeld) > 0 {
		onHeldPods(standaloneHeld)
	}
	recordPartialHeld := func() [][2]string {
		partial := append([][2]string(nil), standaloneHeld...)
		if hasFiniteLink && len(parentDocs) > 0 {
			discovered := discoverPartialHeldPods(ctx, client, items)
			appendUniquePodKeys(&partial, discovered)
			if onHeldPods != nil && len(discovered) > 0 {
				onHeldPods(discovered)
			}
		}
		return partial
	}
	if err := k8sclient.ApplySliceParallel(ctx, client, parentDocs, 16, ""); err != nil {
		return recordPartialHeld(), heldTemplateWLKeys, err
	}

	podsByItem, err := waitForWorkerAdoption(ctx, client, wb.ClusterName, items, timeout)
	if err != nil {
		return recordPartialHeld(), heldTemplateWLKeys, err
	}

	var heldPods [][2]string
	var waitPodKeys [][2]string
	for pos, it := range items {
		for _, pod := range podsByItem[pos] {
			if pod == nil || pod.Name == "" {
				continue
			}
			pn := pod.Name
			waitPodKeys = append(waitPodKeys, [2]string{it.Namespace(), pn})
			if it.IsFinite() {
				anns := pod.Annotations
				if strings.EqualFold(anns[T0CompletionHoldAnnotation], "true") ||
					(!strings.EqualFold(anns[infiniteDurationAnnotation], "true") && !strings.EqualFold(anns[longRunningAnnotation], "true")) {
					heldPods = append(heldPods, [2]string{it.Namespace(), pn})
				}
			}
		}
	}
	if onHeldPods != nil && len(heldPods) > 0 {
		onHeldPods(append([][2]string(nil), heldPods...))
	}
	if err := client.WaitForPodsRunning(ctx, waitPodKeys, 120*time.Second, true); err != nil {
		return heldPods, heldTemplateWLKeys, err
	}

	if err := schema.RunBounded(ctx, finalStatuses, min(24, len(finalStatuses)), func(c context.Context, f finalStatusEntry) error {
		return ssaApplyWorkloadStatus(c, client, f.it.Namespace(), f.it.WorkloadName(), f.status)
	}); err != nil {
		return heldPods, heldTemplateWLKeys, err
	}
	return heldPods, heldTemplateWLKeys, nil
}

func admitMgrT0Links(ctx context.Context, mgr *chamber.ChamberManager, mkBundle *MultiKueueScenarioBundle, items []*t0Link, refEpoch float64) error {
	client := mgr.ChamberClient()
	cat := buildClusterResourceCatalog(mkBundle.Management)
	nowStatusTS := rfc3339FromEpoch(float64(time.Now().UnixNano()) / 1e9)

	type prepared struct {
		it          *t0Link
		worker      string
		nowStatus   kueuev1beta2.WorkloadStatus
		finalStatus *kueuev1beta2.WorkloadStatus
	}
	entries := make([]prepared, 0, len(items))
	for _, it := range items {
		mIWL := it.Link.ManagerIWL
		worker := it.Link.WorkerClusterName
		var wlSpec kueuev1beta2.WorkloadSpec
		if it.MgrWorkload != nil {
			wlSpec = it.MgrWorkload.Spec
		}
		var cqCands []string
		if mIWL.ClusterQueueName != "" {
			cqCands = append(cqCands, mIWL.ClusterQueueName)
		}
		if wlLQ := string(wlSpec.QueueName); wlLQ != "" {
			if m := cat.LQToCQ[[2]string{it.Namespace(), wlLQ}]; m != "" {
				cqCands = append(cqCands, m)
			}
		}
		if mIWL.LocalQueueName != "" {
			if m := cat.LQToCQ[[2]string{it.Namespace(), mIWL.LocalQueueName}]; m != "" {
				cqCands = append(cqCands, m)
			}
		}
		effCQName, cqDoc := resolveCQFromCatalog(cat, cqCands)
		if cqDoc != nil && cqDoc.Name != "" {
			effCQName = cqDoc.Name
		}
		if effCQName == "" {
			effCQName = mIWL.ClusterQueueName
		}
		psas, _ := buildPodSetAssignments(buildPSAOptions{
			WLSpec:               wlSpec,
			CQDoc:                cqDoc,
			Bundle:               mkBundle.Management,
			ScrapedPSAs:          mIWL.ScrapedPodSetAssignments,
			DelayedTopologyReady: true,
			OverrideTASByPS:      it.TopologyAssignments,
			Catalog:              cat,
		})
		checks := cqAdmissionChecks(cqDoc, mkBundle.Topology.AdmissionCheckName)
		nowSt := dispatchedStatus(worker, checks, effCQName, psas, nowStatusTS)
		var finSt *kueuev1beta2.WorkloadStatus
		if it.AgeOffsetSec > 0 {
			st := dispatchedStatus(worker, checks, effCQName, psas, rfc3339FromEpoch(refEpoch-it.AgeOffsetSec))
			finSt = &st
		}
		entries = append(entries, prepared{it: it, worker: worker, nowStatus: nowSt, finalStatus: finSt})
	}

	return schema.RunBounded(ctx, entries, min(24, len(entries)), func(c context.Context, e prepared) error {
		// SSA nominate then admit with fieldManager=kueue-admission so nominatedClusterNames is cleared atomically.
		if err := ssaApplyWorkloadStatus(c, client, e.it.Namespace(), e.it.WorkloadName(), kueuev1beta2.WorkloadStatus{NominatedClusterNames: []string{e.worker}}); err != nil {
			return err
		}
		if err := ssaApplyWorkloadStatus(c, client, e.it.Namespace(), e.it.WorkloadName(), e.nowStatus); err != nil {
			return err
		}
		if e.it.Kind != "Pod" {
			apiVer := ""
			if e.it.MgrParent != nil {
				apiVer = e.it.MgrParent.GetAPIVersion()
			}
			if err := client.PatchObj(
				c, apiVer, e.it.Kind, e.it.Namespace(), e.it.Name,
				types.MergePatchType, []byte(`{"spec":{"suspend":false}}`),
			); err != nil {
				return fmt.Errorf("unsuspend management t0 parent %s/%s (%s): %w", e.it.Namespace(), e.it.Name, e.it.Kind, err)
			}
		}
		if e.finalStatus != nil {
			if err := ssaApplyWorkloadStatus(c, client, e.it.Namespace(), e.it.WorkloadName(), *e.finalStatus); err != nil {
				return err
			}
		}
		return nil
	})
}

func bootstrapMultiKueueInitialWorkloads(
	ctx context.Context,
	federation *chamber.MultiKueueFederation,
	mkBundle *MultiKueueScenarioBundle,
	refEpoch float64,
	timeout time.Duration,
	onWorkerHeldPods func(string, [][2]string),
	out, errOut io.Writer,
) (*pairedT0BootstrapResult, error) {
	out, errOut = schema.NewSyncWriterPair(out, errOut)
	res := &pairedT0BootstrapResult{
		FiniteMgrKeys:                 make(map[[2]string]bool),
		HeldPodsByWorker:              make(map[string][][2]string),
		HeldTemplateWorkers:           make(map[string]bool),
		HeldTemplateWorkloadsByWorker: make(map[string]map[[2]string]bool),
		MgrLiveWorkloadBySynthetic:    make(map[[2]string][2]string),
		MgrParentBySynthetic:          make(map[[2]string][2]string),
	}
	links := mkBundle.InitialLinks
	if len(links) == 0 {
		return res, nil
	}
	if out != nil {
		fmt.Fprintf(out, "==> Bootstrapping %d paired t0 MultiKueue workload(s) consistently across management + worker chambers before queue activation...\n", len(links))
	}
	mgr := federation.Manager
	mgrClient := mgr.ChamberClient()

	rawAges := make([]float64, len(links))
	for i, lk := range links {
		a := lk.SourceIWL().OriginalAgeSec
		if a <= 0 {
			a = lk.ManagerIWL.OriginalAgeSec
		}
		if a > 0 {
			rawAges[i] = a
		}
	}
	ageOffsets := ComputeT0AdmissionAgeOffsets(rawAges)
	items := make([]*t0Link, 0, len(links))
	mgrParents := make([]*unstructured.Unstructured, 0, len(links))
	for i, lk := range links {
		parent := buildMgrT0Parent(lk.ManagerIWL)
		pName := parent.GetName()
		if pName == "" {
			pName = lk.ManagerIWL.OwnerName
		}
		it := &t0Link{
			Link:         lk,
			Kind:         parent.GetKind(),
			Name:         pName,
			MgrParent:    parent,
			AgeOffsetSec: ageOffsets[i],
		}
		items = append(items, it)
		mgrParents = append(mgrParents, parent)
	}
	if err := k8sclient.ApplySliceParallel(ctx, mgrClient, mgrParents, 16, ""); err != nil {
		return res, err
	}
	if err := waitForMgrWorkloads(ctx, mgrClient, items, timeout); err != nil {
		return res, err
	}
	var podItems []*t0Link
	for _, it := range items {
		if it.Kind == "Pod" {
			podItems = append(podItems, it)
		}
	}
	if err := waitForMgrStandalonePods(ctx, mgrClient, podItems, timeout); err != nil {
		return res, err
	}

	itemsByWorker := make(map[string][]*t0Link)
	for _, it := range items {
		w := it.Link.WorkerClusterName
		itemsByWorker[w] = append(itemsByWorker[w], it)
	}
	workerNames := schema.SortedKeys(itemsByWorker)

	type wOut struct {
		heldPods [][2]string
		tplKeys  map[[2]string]bool
		err      error
	}
	wOuts := make([]wOut, len(workerNames))
	wRunErr := runParallel(ctx, len(workerNames), min(24, len(workerNames)), func(c context.Context, i int) {
		wName := workerNames[i]
		var cb func([][2]string)
		if onWorkerHeldPods != nil {
			cb = func(pods [][2]string) { onWorkerHeldPods(wName, pods) }
		}
		hp, tk, err := bootstrapWorkerT0Links(c, federation.Workers[wName], mkBundle.Workers[wName], itemsByWorker[wName], refEpoch, timeout, cb, errOut)
		wOuts[i] = wOut{heldPods: hp, tplKeys: tk, err: err}
	})
	for i, wName := range workerNames {
		if len(wOuts[i].heldPods) > 0 {
			res.HeldPodsByWorker[wName] = wOuts[i].heldPods
		}
		if len(wOuts[i].tplKeys) > 0 {
			res.HeldTemplateWorkloadsByWorker[wName] = wOuts[i].tplKeys
			res.HeldTemplateWorkers[wName] = true
		}
	}
	for _, wo := range wOuts {
		if wo.err != nil {
			return res, wo.err
		}
	}
	if wRunErr != nil {
		return res, wRunErr
	}

	if err := admitMgrT0Links(ctx, mgr, mkBundle, items, refEpoch); err != nil {
		return res, err
	}
	if out != nil {
		fmt.Fprintf(out, "    -> Synchronized %d paired t0 workload(s) across manager and workers.\n", len(links))
	}

	for _, it := range items {
		if it.IsFinite() {
			res.FiniteMgrKeys[[2]string{it.Namespace(), it.WorkloadName()}] = true
		}
		synthName := it.Link.ManagerIWL.WorkloadName
		if synthName != "" && it.WorkloadName() != "" {
			synthKey := [2]string{it.Namespace(), synthName}
			res.MgrLiveWorkloadBySynthetic[synthKey] = [2]string{it.Namespace(), it.WorkloadName()}
			res.MgrParentBySynthetic[synthKey] = [2]string{it.Kind, it.Name}
		}
	}
	return res, nil
}
