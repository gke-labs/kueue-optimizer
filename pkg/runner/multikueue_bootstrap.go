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
	"slices"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

var staticPrereqKinds = []string{
	"RuntimeClass",
	"PriorityClass",
	"Topology",
	"ResourceFlavor",
	"Cohort",
	"WorkloadPriorityClass",
}

// FederationT0State records the t0 workloads and held finite pods built by SetupAndActivateFederation.
type FederationT0State struct {
	FiniteWorkloadKeys              map[string]map[[2]string]bool
	HeldPodsByWorker                map[string][][2]string
	HeldPodsByManager               [][2]string
	T0HeldTemplateWorkers           map[string]bool
	T0HeldTemplateWorkloadsByWorker map[string]map[[2]string]bool
	MgrT0LiveWorkloadBySynthetic    map[[2]string][2]string
	MgrT0ParentBySynthetic          map[[2]string][2]string
	T0WorkloadCount                 int
	T0PodCount                      int
}

func parentTemplateHasFinitePod(parentDoc *unstructured.Unstructured) bool {
	if parentDoc == nil || len(parentDoc.Object) == 0 {
		return false
	}
	spec, hasSpec, _ := unstructured.NestedMap(parentDoc.Object, "spec")
	if !hasSpec || spec == nil {
		return false
	}
	var annMaps []map[string]string
	switch parentDoc.GetKind() {
	case "Pod":
		annMaps = append(annMaps, parentDoc.GetAnnotations())
	case "Job":
		anns, _, _ := unstructured.NestedStringMap(spec, "template", "metadata", "annotations")
		annMaps = append(annMaps, anns)
	case "JobSet":
		rjs, _, _ := unstructured.NestedSlice(spec, "replicatedJobs")
		for _, rawRJ := range rjs {
			rj, ok := rawRJ.(map[string]any)
			if !ok || rj == nil {
				continue
			}
			anns, _, _ := unstructured.NestedStringMap(rj, "template", "spec", "template", "metadata", "annotations")
			annMaps = append(annMaps, anns)
		}
	}
	if len(annMaps) == 0 {
		return false
	}
	for _, anns := range annMaps {
		if !strings.EqualFold(anns[infiniteDurationAnnotation], "true") &&
			!strings.EqualFold(anns[longRunningAnnotation], "true") {
			return true
		}
	}
	return false
}

func iwlIsFinite(iwl InitialWorkloadPodGroup, parentDoc *unstructured.Unstructured) bool {
	if len(iwl.Pods) > 0 {
		for _, p := range iwl.Pods {
			if !p.IsInfinite {
				return true
			}
		}
		return false
	}
	doc := parentDoc
	if doc == nil || len(doc.Object) == 0 {
		doc = iwl.RawParentManifest
	}
	return parentTemplateHasFinitePod(doc)
}

// ReleaseT0PodCompletionHold starts the completion countdown of every held finite t0 Pod across the federation.
func ReleaseT0PodCompletionHold(ctx context.Context, federation *chamber.MultiKueueFederation, t0State *FederationT0State) error {
	if t0State == nil || federation == nil {
		return nil
	}
	var targets []podHoldTarget
	for _, pk := range t0State.HeldPodsByManager {
		targets = append(targets, podHoldTarget{client: federation.Manager.ChamberClient(), cluster: ManagementClusterKey, ns: pk[0], podName: pk[1]})
	}
	for wName, podKeys := range t0State.HeldPodsByWorker {
		wMgr, ok := federation.Workers[wName]
		if !ok {
			continue
		}
		wClient := wMgr.ChamberClient()
		for _, pk := range podKeys {
			targets = append(targets, podHoldTarget{client: wClient, cluster: wName, ns: pk[0], podName: pk[1]})
		}
	}
	if len(targets) == 0 {
		return nil
	}

	released, _, firstErr := releasePodCompletionHolds(ctx, targets, false, 24)

	var nextMgr [][2]string
	for _, pk := range t0State.HeldPodsByManager {
		if !released[[3]string{ManagementClusterKey, pk[0], pk[1]}] {
			nextMgr = append(nextMgr, pk)
		}
	}
	t0State.HeldPodsByManager = nextMgr

	for wName, list := range t0State.HeldPodsByWorker {
		var next [][2]string
		for _, pk := range list {
			if !released[[3]string{wName, pk[0], pk[1]}] {
				next = append(next, pk)
			}
		}
		t0State.HeldPodsByWorker[wName] = next
	}
	return firstErr
}

func applyHeldT0Pods(
	ctx context.Context,
	client *k8sclient.ChamberClient,
	pods []InitialPodSpec,
	onHeldPods func([][2]string),
) ([][2]string, error) {
	if len(pods) == 0 {
		return nil, nil
	}
	podDocs, heldPods := HoldFiniteT0PodCompletion(pods)
	podKeys := make([][2]string, len(pods))
	for i, pod := range pods {
		name := ""
		if podDocs[i] != nil {
			name = podDocs[i].Name
		}
		if name == "" {
			name = pod.Name
		}
		podKeys[i] = [2]string{pod.Namespace, name}
	}
	if onHeldPods != nil && len(heldPods) > 0 {
		onHeldPods(append([][2]string(nil), heldPods...))
	}
	if err := k8sclient.ApplySliceParallel(ctx, client, podDocs, 16, ""); err != nil {
		return heldPods, err
	}
	if err := client.WaitForPodsRunning(ctx, podKeys, InitialPodsRunningTimeout(len(podKeys)), false); err != nil {
		return heldPods, err
	}
	return heldPods, nil
}

func appendUniquePodKeys(dst *[][2]string, podKeys [][2]string) {
	if len(podKeys) == 0 {
		return
	}
	seen := make(map[[2]string]bool, len(*dst))
	for _, pk := range *dst {
		seen[pk] = true
	}
	for _, pk := range podKeys {
		if !seen[pk] {
			*dst = append(*dst, pk)
			seen[pk] = true
		}
	}
}

func bootstrapClusterLocalInitialState(
	ctx context.Context,
	client *k8sclient.ChamberClient,
	bundle *ScenarioBundle,
	localIWLs []InitialWorkloadPodGroup,
	clusterLabel string,
	nowTime time.Time,
	onHeldPods func([][2]string),
	out io.Writer,
) ([][2]string, [][2]string, error) {
	var finiteKeys [][2]string
	if len(localIWLs) > 0 {
		if out != nil {
			fmt.Fprintf(out, "    -> %s: bootstrapping %d local t0 PodGroup workload(s)...\n", clusterLabel, len(localIWLs))
		}
		stamped := StampInitialWorkloadsForBootstrap(localIWLs, nowTime)
		if err := client.ApplyPreAdmittedWorkloadsParallel(ctx, stamped, 16); err != nil {
			return nil, nil, err
		}
		for _, iwl := range localIWLs {
			wlName := ""
			if iwl.WorkloadManifest != nil {
				wlName = iwl.WorkloadManifest.Name
			}
			if wlName == "" {
				wlName = iwl.WorkloadName
			}
			if wlName != "" && iwlIsFinite(iwl, nil) {
				finiteKeys = append(finiteKeys, [2]string{iwl.Namespace, wlName})
			}
		}
	}

	var allLocalPods []InitialPodSpec
	for _, iwl := range localIWLs {
		allLocalPods = append(allLocalPods, iwl.Pods...)
	}
	allLocalPods = append(allLocalPods, bundle.InitialPods...)
	heldPods, err := applyHeldT0Pods(ctx, client, allLocalPods, onHeldPods)
	if err != nil {
		return finiteKeys, heldPods, err
	}

	if len(bundle.InitialDeployments) > 0 {
		if err := BootstrapInitialDeployments(ctx, client, bundle.InitialDeployments, out); err != nil {
			return finiteKeys, heldPods, err
		}
	}
	return finiteKeys, heldPods, nil
}

func bootstrapWorkerLocalInitialState(
	ctx context.Context,
	wMgr *chamber.ChamberManager,
	wb *MultiKueueWorkerBundle,
	nowTime time.Time,
	onHeldPods func([][2]string),
	out io.Writer,
) ([][2]string, [][2]string, error) {
	bundle := wb.Bundle
	client := wMgr.ChamberClient()
	if client == nil {
		return nil, nil, fmt.Errorf("worker '%s' chamber client is nil", wb.ClusterName)
	}
	if err := k8sclient.ApplySliceParallel(ctx, client, docsOfKind(bundle, "Namespace"), 16, ""); err != nil {
		return nil, nil, err
	}
	if err := k8sclient.ApplySliceParallel(ctx, client, docsOfKind(bundle, staticPrereqKinds...), 16, ""); err != nil {
		return nil, nil, err
	}
	return bootstrapClusterLocalInitialState(ctx, client, bundle, wb.LocalInitialWorkloads, fmt.Sprintf("Worker '%s'", wb.ClusterName), nowTime, onHeldPods, out)
}

// SetupAndActivateFederation initializes 1+N chambers, bootstraps t0 state, wires Secrets/CRs, and waits until Active.
func SetupAndActivateFederation(
	ctx context.Context,
	federation *chamber.MultiKueueFederation,
	mkBundle *MultiKueueScenarioBundle,
	timeout time.Duration,
	skipDeploy bool,
	out, errOut io.Writer,
) (*FederationT0State, error) {
	out, errOut = schema.NewSyncWriterPair(out, errOut)
	if timeout <= 0 {
		timeout = 90 * time.Second
	}
	mgr := federation.Manager
	mgrB := mkBundle.Management
	workers := mkBundle.WorkerOrder
	knownSecrets := make([]string, 0, len(workers))
	for _, w := range workers {
		knownSecrets = append(knownSecrets, mkBundle.Workers[w].SecretName())
	}
	slices.Sort(knownSecrets)

	hasMgrNodes := len(mgrB.Nodes) > 0
	var mgrLocalIWLs []InitialWorkloadPodGroup
	if hasMgrNodes {
		mgrLocalIWLs = append(mgrLocalIWLs, mkBundle.ManagementLocalInitialWorkloads...)
	}
	t0WLCount, t0PodCount := countT0WorkloadsAndPods(mkBundle, nil)

	state := &FederationT0State{
		FiniteWorkloadKeys:              make(map[string]map[[2]string]bool, 1+len(workers)),
		HeldPodsByWorker:                make(map[string][][2]string, len(workers)),
		T0HeldTemplateWorkers:           make(map[string]bool),
		T0HeldTemplateWorkloadsByWorker: make(map[string]map[[2]string]bool),
		MgrT0LiveWorkloadBySynthetic:    make(map[[2]string][2]string),
		MgrT0ParentBySynthetic:          make(map[[2]string][2]string),
		T0WorkloadCount:                 t0WLCount,
		T0PodCount:                      t0PodCount,
	}
	for _, nb := range mkBundle.ClusterBundles() {
		state.FiniteWorkloadKeys[nb.ClusterKey] = make(map[[2]string]bool)
	}
	for _, w := range workers {
		state.HeldPodsByWorker[w] = nil
	}

	var heldMu sync.Mutex
	recordWorkerHeldPods := func(wName string, podKeys [][2]string) {
		heldMu.Lock()
		defer heldMu.Unlock()
		cur := state.HeldPodsByWorker[wName]
		appendUniquePodKeys(&cur, podKeys)
		state.HeldPodsByWorker[wName] = cur
	}
	recordMgrHeldPods := func(podKeys [][2]string) {
		heldMu.Lock()
		defer heldMu.Unlock()
		appendUniquePodKeys(&state.HeldPodsByManager, podKeys)
	}

	if out != nil {
		fmt.Fprintf(out, "==> Initializing %d MultiKueue chamber API servers, CRDs, stages, and nodes...\n", 1+len(workers))
	}
	clusterBundles := mkBundle.ClusterBundles()
	if err := schema.RunBounded(ctx, clusterBundles, min(24, len(clusterBundles)), func(c context.Context, nb NamedScenarioBundle) error {
		isMgr := nb.ClusterKey == ManagementClusterKey
		cMgr := federation.Workers[nb.ClusterKey]
		if isMgr {
			cMgr = mgr
		}
		return initMultiKueueChamber(c, cMgr, nb.Bundle, isMgr, timeout, knownSecrets, skipDeploy, out)
	}); err != nil {
		return state, err
	}

	bootstrapRefTime := time.Now().UTC()
	var setupErr error
	defer func() {
		if setupErr != nil {
			baseCtx := ctx
			if baseCtx == nil {
				baseCtx = context.Background()
			}
			relCtx, relCancel := context.WithTimeout(context.WithoutCancel(baseCtx), 15*time.Second)
			rErr := ReleaseT0PodCompletionHold(relCtx, federation, state)
			relCancel()
			if rErr != nil && errOut != nil {
				fmt.Fprintf(errOut, "WARNING: could not clean up t0 completion holds: %v\n", rErr)
			}
		}
	}()

	// Worker prerequisites and worker-local t0 state.
	type localRes struct {
		finiteKeys [][2]string
		heldPods   [][2]string
		err        error
	}
	localResults := make([]localRes, len(workers))
	localRunErr := runParallel(ctx, len(workers), min(24, len(workers)), func(c context.Context, i int) {
		w := workers[i]
		fk, hp, err := bootstrapWorkerLocalInitialState(
			c, federation.Workers[w], mkBundle.Workers[w], bootstrapRefTime,
			func(pods [][2]string) { recordWorkerHeldPods(w, pods) }, out,
		)
		localResults[i] = localRes{finiteKeys: fk, heldPods: hp, err: err}
	})
	for i, w := range workers {
		recordWorkerHeldPods(w, localResults[i].heldPods)
	}
	for _, lr := range localResults {
		if lr.err != nil {
			setupErr = lr.err
			return state, setupErr
		}
	}
	if localRunErr != nil {
		setupErr = localRunErr
		return state, setupErr
	}
	for i, w := range workers {
		for _, fk := range localResults[i].finiteKeys {
			state.FiniteWorkloadKeys[w][fk] = true
		}
	}

	// Management prerequisites (including MultiKueueConfig + AdmissionCheck before paired t0).
	mgrClient := mgr.ChamberClient()
	if mgrClient == nil {
		setupErr = fmt.Errorf("management chamber client is nil")
		return state, setupErr
	}
	if err := k8sclient.ApplySliceParallel(ctx, mgrClient, docsOfKind(mgrB, "Namespace"), 16, ""); err != nil {
		setupErr = err
		return state, err
	}
	if err := k8sclient.ApplySliceParallel(ctx, mgrClient, docsOfKind(mgrB, staticPrereqKinds...), 16, ""); err != nil {
		setupErr = err
		return state, err
	}
	cfgACDocs := docsOfKind(mgrB, "MultiKueueConfig", "AdmissionCheck")
	if len(cfgACDocs) > 0 {
		if err := k8sclient.ApplySliceParallel(ctx, mgrClient, cfgACDocs, 8, ""); err != nil {
			setupErr = err
			return state, err
		}
	}
	if hasMgrNodes {
		fk, hp, err := bootstrapClusterLocalInitialState(ctx, mgrClient, mgrB, mgrLocalIWLs, "Management", bootstrapRefTime, recordMgrHeldPods, out)
		if err != nil {
			setupErr = err
			return state, err
		}
		for _, k := range fk {
			state.FiniteWorkloadKeys[ManagementClusterKey][k] = true
		}
		recordMgrHeldPods(hp)
	} else if len(mgrB.InitialPods) > 0 || len(mgrB.InitialDeployments) > 0 || len(mkBundle.ManagementLocalInitialWorkloads) > 0 {
		if errOut != nil {
			fmt.Fprintf(
				errOut,
				"    WARNING: Skipping %d management-local t0 workload(s), %d initial pod(s), and %d initial Deployment(s) because management chamber has 0 KWOK Nodes.\n",
				len(mkBundle.ManagementLocalInitialWorkloads), len(mgrB.InitialPods), len(mgrB.InitialDeployments),
			)
		}
	}

	pairedRefEpoch := float64(time.Now().UnixNano()) / 1e9
	mkRes, err := bootstrapMultiKueueInitialWorkloads(ctx, federation, mkBundle, pairedRefEpoch, timeout, recordWorkerHeldPods, out, errOut)
	if mkRes != nil {
		for w, hp := range mkRes.HeldPodsByWorker {
			recordWorkerHeldPods(w, hp)
		}
		for w := range mkRes.HeldTemplateWorkers {
			state.T0HeldTemplateWorkers[w] = true
		}
		for w, wls := range mkRes.HeldTemplateWorkloadsByWorker {
			if state.T0HeldTemplateWorkloadsByWorker[w] == nil {
				state.T0HeldTemplateWorkloadsByWorker[w] = make(map[[2]string]bool)
			}
			for k := range wls {
				state.T0HeldTemplateWorkloadsByWorker[w][k] = true
			}
		}
	}
	if err != nil {
		setupErr = err
		return state, err
	}
	for k := range mkRes.FiniteMgrKeys {
		state.FiniteWorkloadKeys[ManagementClusterKey][k] = true
	}
	for k, v := range mkRes.MgrLiveWorkloadBySynthetic {
		state.MgrT0LiveWorkloadBySynthetic[k] = v
	}
	for k, v := range mkRes.MgrParentBySynthetic {
		state.MgrT0ParentBySynthetic[k] = v
	}

	// Activate worker queues first, then extract cross-chamber worker kubeconfigs.
	kubeconfigs := make([]string, len(workers))
	kcErrs := make([]error, len(workers))
	kcRunErr := runParallel(ctx, len(workers), min(24, len(workers)), func(c context.Context, i int) {
		wName := workers[i]
		wMgr := federation.Workers[wName]
		qDocs := docsOfKind(mkBundle.Workers[wName].Bundle, "ClusterQueue", "LocalQueue")
		wClient := wMgr.ChamberClient()
		if wClient == nil {
			kcErrs[i] = fmt.Errorf("worker '%s' chamber client is nil", wName)
			return
		}
		if err := wClient.ApplyAndWaitQueues(c, qDocs, timeout); err != nil {
			kcErrs[i] = err
			return
		}
		kc, err := chamber.ExtractWorkerExternalKubeconfig(c, wMgr, true, false)
		kubeconfigs[i] = kc
		kcErrs[i] = err
	})
	for _, err := range kcErrs {
		if err != nil {
			setupErr = err
			return state, err
		}
	}
	if kcRunErr != nil {
		setupErr = kcRunErr
		return state, kcRunErr
	}

	secretDocs := make([]*corev1.Secret, 0, len(workers))
	for i, w := range workers {
		secretDocs = append(secretDocs, chamber.BuildMultiKueueKubeconfigSecretManifest(mkBundle.Workers[w].SecretName(), kubeconfigs[i], "kueue-system"))
	}
	var clusterDocs []runtime.Object
	for _, d := range docsOfKind(mgrB, "MultiKueueCluster") {
		switch mkc := d.(type) {
		case *kueuev1beta2.MultiKueueCluster:
			dc := mkc.DeepCopy()
			if wb, ok := mkBundle.Workers[dc.Name]; ok {
				EnsureMultiKueueClusterKubeconfig(dc, wb.SecretName(), true)
			}
			clusterDocs = append(clusterDocs, dc)
		case *unstructured.Unstructured:
			dc := schema.CloneUnstructured(mkc)
			if wb, ok := mkBundle.Workers[dc.GetName()]; ok {
				ensureUnstructuredMKCKubeconfig(dc, wb.SecretName(), true)
			}
			clusterDocs = append(clusterDocs, dc)
		}
	}
	queueDocs := docsOfKind(mgrB, "ClusterQueue", "LocalQueue")

	if err := k8sclient.ApplySliceParallel(ctx, mgrClient, secretDocs, 8, ""); err != nil {
		setupErr = err
		return state, err
	}
	if err := k8sclient.ApplySliceParallel(ctx, mgrClient, clusterDocs, 8, ""); err != nil {
		setupErr = err
		return state, err
	}
	if err := k8sclient.ApplySliceParallel(ctx, mgrClient, queueDocs, 16, ""); err != nil {
		setupErr = err
		return state, err
	}

	expectedClusters := make(map[string]bool)
	for _, d := range clusterDocs {
		if n, _ := mkRuntimeObjNameNamespace(d); n != "" {
			expectedClusters[n] = true
		}
	}
	expectedACs := make(map[string]bool)
	for _, d := range cfgACDocs {
		if runtimeObjectKind(d) == "AdmissionCheck" {
			if n, _ := mkRuntimeObjNameNamespace(d); n != "" {
				expectedACs[n] = true
			}
		}
	}
	expectedCQs := make(map[string]bool)
	lqTargets := make(map[[2]string]string)
	for _, d := range queueDocs {
		kind := runtimeObjectKind(d)
		n, ns := mkRuntimeObjNameNamespace(d)
		if n == "" {
			continue
		}
		if kind == "ClusterQueue" {
			expectedCQs[n] = true
		} else if kind == "LocalQueue" {
			if ns == "" {
				ns = "default"
			}
			lqTargets[[2]string{ns, n}] = k8sclient.ExtractLocalQueueClusterQueue(d)
		}
	}
	expectedLQs := make(map[[2]string]bool, len(lqTargets))
	var danglingMgrLQs []string
	for lqK, targetCQ := range lqTargets {
		if len(expectedCQs) > 0 && targetCQ != "" && !expectedCQs[targetCQ] {
			danglingMgrLQs = append(danglingMgrLQs, fmt.Sprintf("%s/%s->%s", lqK[0], lqK[1], targetCQ))
			continue
		}
		expectedLQs[lqK] = true
	}
	if len(danglingMgrLQs) > 0 && out != nil {
		slices.Sort(danglingMgrLQs)
		sample := danglingMgrLQs
		suffix := ""
		if len(sample) > 5 {
			sample = sample[:5]
			suffix = fmt.Sprintf(", ... (+%d more)", len(danglingMgrLQs)-5)
		}
		fmt.Fprintf(
			out,
			"WARNING: Skipping Active readiness wait for %d dangling management LocalQueue(s) referencing non-existent ClusterQueue(s): %s%s\n",
			len(danglingMgrLQs), strings.Join(sample, ", "), suffix,
		)
	}
	if err := waitForFederationActive(ctx, mgr, expectedClusters, expectedACs, expectedCQs, expectedLQs, k8sclient.ScaleQueueReadinessTimeout(timeout, len(expectedLQs))); err != nil {
		setupErr = err
		return state, err
	}

	if out != nil {
		fmt.Fprintf(
			out,
			"==> MultiKueue federation active (%d worker(s), %d AdmissionCheck(s), %d ClusterQueue(s)).\n",
			len(expectedClusters), len(expectedACs), len(expectedCQs),
		)
	}
	return state, nil
}
