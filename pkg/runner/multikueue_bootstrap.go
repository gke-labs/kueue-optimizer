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
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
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

func parentTemplateHasFinitePod(parentDoc map[string]any) bool {
	if len(parentDoc) == 0 {
		return false
	}
	kind := asString(parentDoc["kind"])
	spec := asMap(parentDoc["spec"])
	if spec == nil {
		return false
	}
	var metas []map[string]any
	switch kind {
	case "Pod":
		metas = append(metas, asMap(parentDoc["metadata"]))
	case "Job":
		metas = append(metas, asMap(asMap(spec["template"])["metadata"]))
	case "JobSet":
		for _, rawRJ := range asSlice(spec["replicatedJobs"]) {
			rj := asMap(rawRJ)
			if rj == nil {
				continue
			}
			jSpec := asMap(asMap(rj["template"])["spec"])
			metas = append(metas, asMap(asMap(jSpec["template"])["metadata"]))
		}
	}
	if len(metas) == 0 {
		return false
	}
	for _, m := range metas {
		anns := asMap(m["annotations"])
		if !strings.EqualFold(asString(anns[infiniteDurationAnnotation]), "true") &&
			!strings.EqualFold(asString(anns[longRunningAnnotation]), "true") {
			return true
		}
	}
	return false
}

func iwlIsFinite(iwl InitialWorkloadPodGroup, parentDoc map[string]any) bool {
	if len(iwl.Pods) > 0 {
		for _, p := range iwl.Pods {
			if !p.IsInfinite {
				return true
			}
		}
		return false
	}
	doc := parentDoc
	if len(doc) == 0 {
		doc = iwl.RawParentManifest
	}
	return parentTemplateHasFinitePod(doc)
}

func releaseHeldPod(ctx context.Context, mgr *chamber.ChamberManager, namespace, podName string) error {
	body := map[string]any{
		"metadata": map[string]any{
			"annotations": map[string]any{
				T0CompletionHoldAnnotation: nil,
			},
		},
	}
	_, _, err := CheckedAPIRequest(
		ctx, mgr.ChamberClient(), "PATCH",
		fmt.Sprintf("/api/v1/namespaces/%s/pods/%s", namespace, podName),
		body, "application/merge-patch+json", true,
		fmt.Sprintf("Release t0 completion hold on Pod '%s/%s'", namespace, podName),
	)
	return err
}

func releaseHeldPodTargets(ctx context.Context, federation *chamber.MultiKueueFederation, t0State *FederationT0State) error {
	if t0State == nil || federation == nil {
		return nil
	}
	type task struct {
		clusterKey string
		mgr        *chamber.ChamberManager
		ns         string
		podName    string
	}
	var tasks []task
	for _, pk := range t0State.HeldPodsByManager {
		tasks = append(tasks, task{clusterKey: ManagementClusterKey, mgr: federation.Manager, ns: pk[0], podName: pk[1]})
	}
	for wName, podKeys := range t0State.HeldPodsByWorker {
		wMgr, ok := federation.Workers[wName]
		if !ok {
			continue
		}
		for _, pk := range podKeys {
			tasks = append(tasks, task{clusterKey: wName, mgr: wMgr, ns: pk[0], podName: pk[1]})
		}
	}
	if len(tasks) == 0 {
		return nil
	}

	var mu sync.Mutex
	released := make(map[[3]string]bool, len(tasks))
	var firstErr error
	runParallel(len(tasks), min(24, len(tasks)), func(i int) {
		t := tasks[i]
		err := releaseHeldPod(ctx, t.mgr, t.ns, t.podName)
		mu.Lock()
		defer mu.Unlock()
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			return
		}
		released[[3]string{t.clusterKey, t.ns, t.podName}] = true
	})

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

// ReleaseT0PodCompletionHold starts the completion countdown of every held finite t0 Pod across the federation.
func ReleaseT0PodCompletionHold(ctx context.Context, federation *chamber.MultiKueueFederation, t0State *FederationT0State) error {
	return releaseHeldPodTargets(ctx, federation, t0State)
}

// RestorePodCompleteStages releases any remaining held finite t0 Pods (safe no-op if already released).
func RestorePodCompleteStages(ctx context.Context, federation *chamber.MultiKueueFederation, t0State *FederationT0State) error {
	return releaseHeldPodTargets(ctx, federation, t0State)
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
	var heldPods [][2]string
	podDocs := make([]map[string]any, 0, len(pods))
	podKeys := make([][2]string, 0, len(pods))
	for _, pod := range pods {
		doc := deepCopyMap(pod.Manifest)
		meta := ensureMap(doc, "metadata")
		name := asString(meta["name"])
		if name == "" {
			name = pod.Name
		}
		if name != "" && !pod.IsInfinite {
			ensureMap(meta, "annotations")[T0CompletionHoldAnnotation] = "true"
			heldPods = append(heldPods, [2]string{pod.Namespace, name})
		}
		podDocs = append(podDocs, doc)
		podKeys = append(podKeys, [2]string{pod.Namespace, name})
	}
	if onHeldPods != nil && len(heldPods) > 0 {
		onHeldPods(append([][2]string(nil), heldPods...))
	}
	if err := client.ApplyManifestsParallel(ctx, podDocs, 16, ""); err != nil {
		return heldPods, err
	}
	if err := client.WaitForPodsRunning(ctx, podKeys, 120*time.Second, false); err != nil {
		return heldPods, err
	}
	return heldPods, nil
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
	if err := client.ApplyManifestsParallel(ctx, docsOfKind(bundle, "Namespace"), 16, ""); err != nil {
		return nil, nil, err
	}
	if err := client.ApplyManifestsParallel(ctx, docsOfKind(bundle, staticPrereqKinds...), 16, ""); err != nil {
		return nil, nil, err
	}

	var finiteKeys [][2]string
	if len(wb.LocalInitialWorkloads) > 0 {
		if out != nil {
			fmt.Fprintf(out, "    -> Worker '%s': bootstrapping %d local t0 PodGroup workload(s)...\n", wb.ClusterName, len(wb.LocalInitialWorkloads))
		}
		stamped := StampInitialWorkloadsForBootstrap(wb.LocalInitialWorkloads, nowTime)
		if err := client.ApplyPreAdmittedWorkloadsParallel(ctx, stamped, 16); err != nil {
			return nil, nil, err
		}
		for _, iwl := range wb.LocalInitialWorkloads {
			wlName := metaName(iwl.WorkloadManifest)
			if wlName == "" {
				wlName = iwl.WorkloadName
			}
			if wlName != "" && iwlIsFinite(iwl, nil) {
				finiteKeys = append(finiteKeys, [2]string{iwl.Namespace, wlName})
			}
		}
	}

	var allLocalPods []InitialPodSpec
	for _, iwl := range wb.LocalInitialWorkloads {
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

// SetupAndActivateFederation initializes 1+N chambers, bootstraps t0 state, wires Secrets/CRs, and waits until Active.
func SetupAndActivateFederation(
	ctx context.Context,
	federation *chamber.MultiKueueFederation,
	mkBundle *MultiKueueScenarioBundle,
	timeout time.Duration,
	skipDeploy bool,
	out, errOut io.Writer,
) (*FederationT0State, error) {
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
	sort.Strings(knownSecrets)

	hasMgrNodes := len(mgrB.Nodes) > 0
	var mgrLocalIWLs []InitialWorkloadPodGroup
	if hasMgrNodes {
		mgrLocalIWLs = append(mgrLocalIWLs, mkBundle.ManagementLocalInitialWorkloads...)
	}

	t0WLCount := len(mkBundle.InitialLinks) + len(mgrLocalIWLs) + mkBundle.TotalInitialWorkerLocalWorkloads()
	if hasMgrNodes {
		t0WLCount += len(mgrB.InitialDeployments)
	}
	t0PodCount := 0
	for _, lk := range mkBundle.InitialLinks {
		t0PodCount += len(lk.SourceIWL().Pods)
	}
	for _, iwl := range mgrLocalIWLs {
		t0PodCount += len(iwl.Pods)
	}
	if hasMgrNodes {
		t0PodCount += len(mgrB.InitialPods)
		for _, d := range mgrB.InitialDeployments {
			t0PodCount += d.AdmittedReplicas
		}
	}
	for _, w := range workers {
		wb := mkBundle.Workers[w]
		t0WLCount += len(wb.Bundle.InitialDeployments)
		for _, iwl := range wb.LocalInitialWorkloads {
			t0PodCount += len(iwl.Pods)
		}
		t0PodCount += len(wb.Bundle.InitialPods)
		for _, d := range wb.Bundle.InitialDeployments {
			t0PodCount += d.AdmittedReplicas
		}
	}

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
		if len(podKeys) == 0 {
			return
		}
		heldMu.Lock()
		defer heldMu.Unlock()
		seen := make(map[[2]string]bool, len(state.HeldPodsByWorker[wName]))
		for _, pk := range state.HeldPodsByWorker[wName] {
			seen[pk] = true
		}
		for _, pk := range podKeys {
			if !seen[pk] {
				state.HeldPodsByWorker[wName] = append(state.HeldPodsByWorker[wName], pk)
				seen[pk] = true
			}
		}
	}
	recordMgrHeldPods := func(podKeys [][2]string) {
		if len(podKeys) == 0 {
			return
		}
		heldMu.Lock()
		defer heldMu.Unlock()
		seen := make(map[[2]string]bool, len(state.HeldPodsByManager))
		for _, pk := range state.HeldPodsByManager {
			seen[pk] = true
		}
		for _, pk := range podKeys {
			if !seen[pk] {
				state.HeldPodsByManager = append(state.HeldPodsByManager, pk)
				seen[pk] = true
			}
		}
	}

	if out != nil {
		fmt.Fprintf(out, "==> Initializing %d MultiKueue chamber API servers, CRDs, stages, and nodes...\n", 1+len(workers))
	}
	clusterBundles := mkBundle.ClusterBundles()
	var initMu sync.Mutex
	var initErr error
	runParallel(len(clusterBundles), min(24, len(clusterBundles)), func(i int) {
		nb := clusterBundles[i]
		isMgr := nb.ClusterKey == ManagementClusterKey
		cMgr := federation.Workers[nb.ClusterKey]
		if isMgr {
			cMgr = mgr
		}
		if err := initMultiKueueChamber(ctx, cMgr, nb.Bundle, isMgr, timeout, knownSecrets, skipDeploy, out); err != nil {
			initMu.Lock()
			if initErr == nil {
				initErr = err
			}
			initMu.Unlock()
		}
	})
	if initErr != nil {
		return state, initErr
	}

	bootstrapRefTime := time.Now().UTC()
	var setupErr error
	defer func() {
		if setupErr != nil {
			if rErr := RestorePodCompleteStages(ctx, federation, state); rErr != nil && errOut != nil {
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
	runParallel(len(workers), min(24, len(workers)), func(i int) {
		w := workers[i]
		fk, hp, err := bootstrapWorkerLocalInitialState(
			ctx, federation.Workers[w], mkBundle.Workers[w], bootstrapRefTime,
			func(pods [][2]string) { recordWorkerHeldPods(w, pods) }, out,
		)
		localResults[i] = localRes{finiteKeys: fk, heldPods: hp, err: err}
	})
	for i, w := range workers {
		if localResults[i].err != nil {
			setupErr = localResults[i].err
			return state, setupErr
		}
		for _, fk := range localResults[i].finiteKeys {
			state.FiniteWorkloadKeys[w][fk] = true
		}
		recordWorkerHeldPods(w, localResults[i].heldPods)
	}

	// Management prerequisites (including MultiKueueConfig + AdmissionCheck before paired t0).
	mgrClient := mgr.ChamberClient()
	if err := mgrClient.ApplyManifestsParallel(ctx, docsOfKind(mgrB, "Namespace"), 16, ""); err != nil {
		setupErr = err
		return state, err
	}
	if err := mgrClient.ApplyManifestsParallel(ctx, docsOfKind(mgrB, staticPrereqKinds...), 16, ""); err != nil {
		setupErr = err
		return state, err
	}
	cfgACDocs := docsOfKind(mgrB, "MultiKueueConfig", "AdmissionCheck")
	if len(cfgACDocs) > 0 {
		if err := mgrClient.ApplyManifestsParallel(ctx, cfgACDocs, 8, ""); err != nil {
			setupErr = err
			return state, err
		}
	}
	if hasMgrNodes {
		if len(mgrLocalIWLs) > 0 {
			if out != nil {
				fmt.Fprintf(out, "    -> Management: bootstrapping %d local t0 PodGroup workload(s)...\n", len(mgrLocalIWLs))
			}
			stamped := StampInitialWorkloadsForBootstrap(mgrLocalIWLs, bootstrapRefTime)
			if err := mgrClient.ApplyPreAdmittedWorkloadsParallel(ctx, stamped, 16); err != nil {
				setupErr = err
				return state, err
			}
			for _, iwl := range mgrLocalIWLs {
				wlName := metaName(iwl.WorkloadManifest)
				if wlName == "" {
					wlName = iwl.WorkloadName
				}
				if wlName != "" && iwlIsFinite(iwl, nil) {
					state.FiniteWorkloadKeys[ManagementClusterKey][[2]string{iwl.Namespace, wlName}] = true
				}
			}
		}
		var allMgrPods []InitialPodSpec
		for _, iwl := range mgrLocalIWLs {
			allMgrPods = append(allMgrPods, iwl.Pods...)
		}
		allMgrPods = append(allMgrPods, mgrB.InitialPods...)
		if len(allMgrPods) > 0 {
			hp, err := applyHeldT0Pods(ctx, mgrClient, allMgrPods, recordMgrHeldPods)
			if err != nil {
				setupErr = err
				return state, err
			}
			recordMgrHeldPods(hp)
		}
		if len(mgrB.InitialDeployments) > 0 {
			if err := BootstrapInitialDeployments(ctx, mgrClient, mgrB.InitialDeployments, out); err != nil {
				setupErr = err
				return state, err
			}
		}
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
	if err != nil {
		setupErr = err
		return state, err
	}
	for k := range mkRes.FiniteMgrKeys {
		state.FiniteWorkloadKeys[ManagementClusterKey][k] = true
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
	for k, v := range mkRes.MgrLiveWorkloadBySynthetic {
		state.MgrT0LiveWorkloadBySynthetic[k] = v
	}
	for k, v := range mkRes.MgrParentBySynthetic {
		state.MgrT0ParentBySynthetic[k] = v
	}
	for w, hp := range mkRes.HeldPodsByWorker {
		recordWorkerHeldPods(w, hp)
	}

	// Activate worker queues first, then extract cross-chamber worker kubeconfigs.
	kubeconfigs := make([]string, len(workers))
	kcErrs := make([]error, len(workers))
	runParallel(len(workers), min(24, len(workers)), func(i int) {
		wName := workers[i]
		wMgr := federation.Workers[wName]
		qDocs := docsOfKind(mkBundle.Workers[wName].Bundle, "ClusterQueue", "LocalQueue")
		if err := wMgr.ChamberClient().ApplyAndWaitQueues(ctx, qDocs, timeout); err != nil {
			kcErrs[i] = err
			return
		}
		kc, err := chamber.ExtractWorkerExternalKubeconfig(ctx, wMgr, true, false)
		kubeconfigs[i] = kc
		kcErrs[i] = err
	})
	for _, err := range kcErrs {
		if err != nil {
			setupErr = err
			return state, err
		}
	}

	secretDocs := make([]map[string]any, 0, len(workers))
	for i, w := range workers {
		secretDocs = append(secretDocs, chamber.BuildMultiKueueKubeconfigSecretManifest(mkBundle.Workers[w].SecretName(), kubeconfigs[i], "kueue-system"))
	}
	var clusterDocs []map[string]any
	for _, d := range docsOfKind(mgrB, "MultiKueueCluster") {
		dc := deepCopyMap(d)
		cName := metaName(dc)
		if wb, ok := mkBundle.Workers[cName]; ok {
			EnsureMultiKueueClusterKubeconfig(dc, wb.SecretName(), true)
		}
		clusterDocs = append(clusterDocs, dc)
	}
	queueDocs := docsOfKind(mgrB, "ClusterQueue", "LocalQueue")

	if err := mgrClient.ApplyManifestsParallel(ctx, secretDocs, 8, ""); err != nil {
		setupErr = err
		return state, err
	}
	if err := mgrClient.ApplyManifestsParallel(ctx, clusterDocs, 8, ""); err != nil {
		setupErr = err
		return state, err
	}
	if err := mgrClient.ApplyManifestsParallel(ctx, queueDocs, 16, ""); err != nil {
		setupErr = err
		return state, err
	}

	expectedClusters := make(map[string]bool)
	for _, d := range clusterDocs {
		if n := metaName(d); n != "" {
			expectedClusters[n] = true
		}
	}
	expectedACs := make(map[string]bool)
	for _, d := range cfgACDocs {
		if asString(d["kind"]) == "AdmissionCheck" {
			if n := metaName(d); n != "" {
				expectedACs[n] = true
			}
		}
	}
	expectedCQs := make(map[string]bool)
	expectedLQs := make(map[[2]string]bool)
	for _, d := range queueDocs {
		kind := asString(d["kind"])
		n := metaName(d)
		if n == "" {
			continue
		}
		if kind == "ClusterQueue" {
			expectedCQs[n] = true
		} else if kind == "LocalQueue" {
			ns := asString(asMap(d["metadata"])["namespace"])
			if ns == "" {
				ns = "default"
			}
			expectedLQs[[2]string{ns, n}] = true
		}
	}
	if err := waitForFederationActive(ctx, mgr, expectedClusters, expectedACs, expectedCQs, expectedLQs, timeout); err != nil {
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
