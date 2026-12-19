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
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"sync"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

type workloadStatusMergePatch struct {
	Status kueuev1beta2.WorkloadStatus `json:"status"`
}

func buildSinglePodDeploymentWorkloadStatus(idep InitialDeploymentBootstrap, wl *kueuev1beta2.Workload, placement, wlTS string) kueuev1beta2.WorkloadStatus {
	psName := "main"
	if wl != nil && len(wl.Spec.PodSets) > 0 && wl.Spec.PodSets[0].Name != "" {
		psName = string(wl.Spec.PodSets[0].Name)
	}

	coveredToFlavors, allCQFlavors := extractCQResourceGroupFlavors(idep.CQDoc)

	var node *corev1.Node
	if placement != "" {
		node = idep.NodesByName[placement]
	}

	scrapedFlavorsByRK := make(map[string]map[string]bool)
	for _, sPSA := range idep.ScrapedPodSetAssignments {
		for rawRK, rawFN := range sPSA.Flavors {
			rk := string(rawRK)
			fn := string(rawFN)
			if _, ok := idep.FlavorsByName[fn]; ok {
				if scrapedFlavorsByRK[rk] == nil {
					scrapedFlavorsByRK[rk] = make(map[string]bool)
				}
				scrapedFlavorsByRK[rk][fn] = true
			}
		}
	}
	pickScrapedFlv := func(rk string, _ []string) string {
		cands := scrapedFlavorsByRK[rk]
		if len(cands) == 0 {
			return ""
		}
		sortedCands := schema.SortedKeys(cands)
		if node != nil {
			for _, fn := range sortedCands {
				if nodeMatchesFlavor(node, idep.FlavorsByName[fn]) {
					return fn
				}
			}
			return ""
		}
		if len(sortedCands) == 1 {
			return sortedCands[0]
		}
		return ""
	}

	targetResources := selectTargetResources(idep.PerPodRequests, coveredToFlavors, false)
	entry := buildPodSetAssignmentEntry(
		psName, 1, targetResources, idep.PerPodRequests,
		coveredToFlavors, allCQFlavors, idep.FlavorsByName, node, nil, pickScrapedFlv,
	)
	psa := entry.PSA
	if entry.TASTopology != "" && placement != "" {
		if topoDoc, ok := idep.TopologiesByName[entry.TASTopology]; ok {
			if ta := schema.BuildTopologyAssignment([]string{placement}, extractTopologyLevels(topoDoc), idep.NodesByName); ta != nil {
				psa.TopologyAssignment = ta
			}
		}
	}

	return buildPreAdmittedWorkloadStatus(
		idep.ClusterQueueName,
		[]kueuev1beta2.PodSetAssignment{psa},
		wlTS,
		"Pre-admitted initial Deployment replica at scenario start",
		CQApplicableAdmissionChecks(idep.CQDoc, entry.AssignedFlvs),
		"Pre-admitted at t0",
	)
}

// InitialDeploymentBootstrapTimeout scales the t0 Deployment Workload creation wait deadline
// with total desired replicas (`max(120s, 30s + 50ms * totalDesiredReplicas)`) so wide clusters
// with hundreds of t0 Deployments and thousands of replicas do not time out at 30s.
func InitialDeploymentBootstrapTimeout(totalDesiredReplicas int) time.Duration {
	if totalDesiredReplicas < 0 {
		totalDesiredReplicas = 0
	}
	scaled := 30*time.Second + time.Duration(totalDesiredReplicas)*50*time.Millisecond
	if scaled < 120*time.Second {
		return 120 * time.Second
	}
	return scaled
}

// InitialPodsRunningTimeout scales the t0 WaitForPodsRunning deadline with total pod count
// (`max(120s, 60s + 50ms * podCount)`) so wide clusters with thousands of t0 pods finish cleanly.
func InitialPodsRunningTimeout(podCount int) time.Duration {
	if podCount < 0 {
		podCount = 0
	}
	scaled := 60*time.Second + time.Duration(podCount)*50*time.Millisecond
	if scaled < 120*time.Second {
		return 120 * time.Second
	}
	return scaled
}

// BootstrapInitialDeployments bootstraps t0 apps/v1 Deployments (including paused unpause->ready->backdate->re-pause).
func BootstrapInitialDeployments(
	ctx context.Context,
	client *k8sclient.ChamberClient,
	initialDeployments []InitialDeploymentBootstrap,
	out io.Writer,
) error {
	if len(initialDeployments) == 0 {
		return nil
	}
	if client == nil {
		return fmt.Errorf("chamber client is nil")
	}
	totalAdmitted, totalDesired := 0, 0
	for _, d := range initialDeployments {
		totalAdmitted += d.AdmittedReplicas
		totalDesired += d.DesiredReplicas
	}
	if out != nil {
		fmt.Fprintf(
			out,
			"==> Bootstrapping %d t0 Deployment(s) (%d/%d replica(s) pre-admitted) before queue activation...\n",
			len(initialDeployments), totalAdmitted, totalDesired,
		)
	}

	initialApplyDocs := make([]runtime.Object, 0, len(initialDeployments))
	var pausedToRestore []*appsv1.Deployment
	for _, d := range initialDeployments {
		if d.AdmittedReplicas > 0 && d.Manifest != nil && d.Manifest.Spec.Paused {
			unpaused := d.Manifest.DeepCopy()
			unpaused.Spec.Paused = false
			uDoc, err := schema.ObjectToUnstructuredForSSA(unpaused, false)
			if err != nil {
				return fmt.Errorf("prepare unpaused t0 Deployment '%s/%s': %w", d.Namespace, d.AppliedName, err)
			}
			schema.EnsureMap(uDoc.Object, "spec")["paused"] = false
			initialApplyDocs = append(initialApplyDocs, uDoc)
			pausedToRestore = append(pausedToRestore, d.Manifest)
		} else {
			initialApplyDocs = append(initialApplyDocs, d.Manifest)
		}
	}
	if err := k8sclient.ApplySliceParallel(ctx, client, initialApplyDocs, 16, ""); err != nil {
		return err
	}

	if out != nil {
		for i, idep := range initialDeployments {
			if i >= 8 {
				break
			}
			tasTag := ""
			if idep.IsTAS {
				tasTag = " [TAS]"
			}
			fmt.Fprintf(
				out,
				"    [Initial Deployment] %s/%s -> cq=%s lq=%s ready=%d/%d%s\n",
				idep.Namespace, idep.AppliedName, idep.ClusterQueueName, idep.LocalQueueName,
				idep.AdmittedReplicas, idep.DesiredReplicas, tasTag,
			)
		}
		if len(initialDeployments) > 8 {
			fmt.Fprintf(out, "    ... and %d more initial Deployments.\n", len(initialDeployments)-8)
		}
	}

	type activeDep struct {
		idx  int
		idep InitialDeploymentBootstrap
	}
	var activeDeps []activeDep
	nsSet := make(map[string]bool)
	for i, idep := range initialDeployments {
		if idep.AdmittedReplicas > 0 {
			activeDeps = append(activeDeps, activeDep{idx: i, idep: idep})
			nsSet[idep.Namespace] = true
		}
	}
	if len(activeDeps) == 0 {
		return nil
	}

	namespaces := schema.SortedKeys(nsSet)
	listScopeNS := metav1.NamespaceAll
	if len(namespaces) == 1 {
		listScopeNS = namespaces[0]
	}
	type podWLPair struct {
		podName string
		wl      *kueuev1beta2.Workload
	}
	matchedByIdx := make(map[int][]podWLPair)
	baseCtx := ensureContext(ctx)
	waitStart := time.Now()
	waitDeadline := waitStart.Add(InitialDeploymentBootstrapTimeout(totalDesired))
	deadlineCtx, deadlineCancel := context.WithDeadline(baseCtx, waitDeadline)
	defer deadlineCancel()

	for time.Now().Before(waitDeadline) {
		if baseCtx.Err() != nil {
			return baseCtx.Err()
		}
		rem := time.Until(waitDeadline)
		if rem <= 0 {
			break
		}
		reqCtx := k8sclient.WithAttemptTimeout(deadlineCtx, min(rem, maxRunnerPollAttemptTimeout))
		rsByDep := make(map[[2]string]map[string]bool)
		podsByRS := make(map[[2]string][]string)
		wlByPod := make(map[[2]string]*kueuev1beta2.Workload)

		// Use a single cluster-wide list when multiple namespaces own t0 Deployments
		// instead of O(3 * namespaces) sequential per-namespace LIST requests.
		if client != nil && client.Clientset() != nil {
			rsList, err := client.Clientset().AppsV1().ReplicaSets(listScopeNS).List(reqCtx, metav1.ListOptions{})
			if err == nil && rsList != nil {
				for i := range rsList.Items {
					rsIt := &rsList.Items[i]
					nsQ := rsIt.Namespace
					if nsQ == "" {
						nsQ = schema.DefaultNamespace
					}
					if !nsSet[nsQ] || rsIt.Name == "" {
						continue
					}
					for _, ref := range rsIt.OwnerReferences {
						if ref.Kind != "Deployment" || ref.Name == "" {
							continue
						}
						k := [2]string{nsQ, ref.Name}
						if rsByDep[k] == nil {
							rsByDep[k] = make(map[string]bool)
						}
						rsByDep[k][rsIt.Name] = true
					}
				}
			}
			podList, err := client.Clientset().CoreV1().Pods(listScopeNS).List(reqCtx, metav1.ListOptions{})
			if err == nil && podList != nil {
				for i := range podList.Items {
					pIt := &podList.Items[i]
					nsQ := pIt.Namespace
					if nsQ == "" {
						nsQ = schema.DefaultNamespace
					}
					if !nsSet[nsQ] || pIt.Name == "" {
						continue
					}
					for _, ref := range pIt.OwnerReferences {
						if ref.Kind == "ReplicaSet" && ref.Name != "" {
							podsByRS[[2]string{nsQ, ref.Name}] = append(podsByRS[[2]string{nsQ, ref.Name}], pIt.Name)
						}
					}
				}
			}
		}
		if client != nil && client.Kueue() != nil {
			wlList, err := client.Kueue().KueueV1beta2().Workloads(listScopeNS).List(reqCtx, metav1.ListOptions{})
			if err == nil && wlList != nil {
				for i := range wlList.Items {
					wlIt := &wlList.Items[i]
					nsQ := wlIt.Namespace
					if nsQ == "" {
						nsQ = schema.DefaultNamespace
					}
					if !nsSet[nsQ] {
						continue
					}
					for _, ref := range wlIt.OwnerReferences {
						if ref.Kind == "Pod" && ref.Name != "" {
							wlByPod[[2]string{nsQ, ref.Name}] = wlIt
							break
						}
					}
				}
			}
		}

		allReady := true
		elapsed := time.Since(waitStart).Seconds()
		for _, ad := range activeDeps {
			if _, ok := matchedByIdx[ad.idx]; ok {
				continue
			}
			var ownedPods []string
			for rsn := range rsByDep[[2]string{ad.idep.Namespace, ad.idep.AppliedName}] {
				ownedPods = append(ownedPods, podsByRS[[2]string{ad.idep.Namespace, rsn}]...)
			}
			slices.Sort(ownedPods)
			var curPairs []podWLPair
			for _, pn := range ownedPods {
				if wl, ok := wlByPod[[2]string{ad.idep.Namespace, pn}]; ok {
					curPairs = append(curPairs, podWLPair{podName: pn, wl: wl})
				}
			}
			allDesired := len(ownedPods) >= ad.idep.DesiredReplicas && len(curPairs) >= ad.idep.DesiredReplicas
			enoughAfterGrace := len(curPairs) >= ad.idep.AdmittedReplicas && elapsed >= 3.0
			if allDesired || enoughAfterGrace {
				matchedByIdx[ad.idx] = curPairs[:ad.idep.AdmittedReplicas]
			} else {
				allReady = false
			}
		}
		if allReady {
			break
		}
		if schema.SleepContext(ctx, 150*time.Millisecond) != nil {
			break
		}
	}

	for _, ad := range activeDeps {
		if len(matchedByIdx[ad.idx]) < ad.idep.AdmittedReplicas {
			return fmt.Errorf(
				"timed out waiting for Kueue Workloads of t0 Deployment '%s/%s' (got %d/%d)",
				ad.idep.Namespace, ad.idep.AppliedName, len(matchedByIdx[ad.idx]), ad.idep.AdmittedReplicas,
			)
		}
	}

	refNow := time.Now().UTC()
	nowTS := refNow.Format(time.RFC3339)
	rawAges := make([]float64, len(initialDeployments))
	for i, d := range initialDeployments {
		rawAges[i] = d.OriginalAgeSec
	}
	depAgeOffsets := ComputeT0AdmissionAgeOffsets(rawAges)

	type patchTask struct {
		ns     string
		wlName string
		status kueuev1beta2.WorkloadStatus
	}
	var initialTasks []patchTask
	var finalTasks []patchTask
	var admittedPodKeys [][2]string
	for _, ad := range activeDeps {
		wlTS := refNow.Add(-time.Duration(depAgeOffsets[ad.idx] * float64(time.Second))).UTC().Format(time.RFC3339)
		for idxP, pair := range matchedByIdx[ad.idx] {
			wlName := pair.wl.Name
			plc := ""
			if idxP < len(ad.idep.Placements) {
				plc = ad.idep.Placements[idxP]
			}
			initialTasks = append(initialTasks, patchTask{
				ns: ad.idep.Namespace, wlName: wlName,
				status: buildSinglePodDeploymentWorkloadStatus(ad.idep, pair.wl, plc, nowTS),
			})
			finalTasks = append(finalTasks, patchTask{
				ns: ad.idep.Namespace, wlName: wlName,
				status: buildSinglePodDeploymentWorkloadStatus(ad.idep, pair.wl, plc, wlTS),
			})
			admittedPodKeys = append(admittedPodKeys, [2]string{ad.idep.Namespace, pair.podName})
		}
	}

	patchBatch := func(tasks []patchTask) error {
		var mu sync.Mutex
		var firstErr error
		if err := runParallel(ctx, len(tasks), min(16, len(tasks)), func(c context.Context, i int) {
			t := tasks[i]
			var err error
			if client == nil || client.Kueue() == nil {
				err = fmt.Errorf("Failed to patch t0 Deployment Workload status '%s/%s': chamber client is nil", t.ns, t.wlName)
			} else if payload, mErr := json.Marshal(workloadStatusMergePatch{Status: t.status}); mErr != nil {
				err = fmt.Errorf("Failed to patch t0 Deployment Workload status '%s/%s': %w", t.ns, t.wlName, mErr)
			} else {
				_, pErr := client.Kueue().KueueV1beta2().Workloads(t.ns).Patch(c, t.wlName, types.MergePatchType, payload, metav1.PatchOptions{}, "status")
				if pErr != nil {
					err = fmt.Errorf("Failed to patch t0 Deployment Workload status '%s/%s': %w", t.ns, t.wlName, pErr)
				}
			}
			if err != nil {
				mu.Lock()
				if firstErr == nil {
					firstErr = err
				}
				mu.Unlock()
			}
		}); err != nil && firstErr == nil {
			firstErr = err
		}
		return firstErr
	}

	if err := patchBatch(initialTasks); err != nil {
		return err
	}
	if err := client.WaitForPodsRunning(ctx, admittedPodKeys, InitialPodsRunningTimeout(len(admittedPodKeys)), true); err != nil {
		return err
	}
	if err := patchBatch(finalTasks); err != nil {
		return err
	}
	if len(pausedToRestore) > 0 {
		if err := k8sclient.ApplySliceParallel(ctx, client, pausedToRestore, 16, ""); err != nil {
			return err
		}
	}
	return nil
}
