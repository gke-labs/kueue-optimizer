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
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

var queueDiagTimeout = 5 * time.Second

// ApplyScenarioQueuesOptions configures ApplyScenarioQueuesAndWait.
type ApplyScenarioQueuesOptions struct {
	Timeout            time.Duration
	InitialWorkloads   []InitialWorkloadPodGroup
	InitialDeployments []InitialDeploymentBootstrap
	InitialPods        []InitialPodSpec
	HoldFiniteT0Pods   bool
	HoldState          *T0HoldState
	Out                io.Writer
}

// ApplyScenarioQueuesAndWait applies prerequisites, bootstraps t0 workloads/pods/deployments, then activates queues.
// Returns the timestamp when finite t0 pods reached Running (zero time if there are no finite t0 pods).
func ApplyScenarioQueuesAndWait(
	ctx context.Context,
	client *k8sclient.ChamberClient,
	prereqAndQueueDocs []runtime.Object,
	opts ApplyScenarioQueuesOptions,
) (time.Time, error) {
	if client == nil {
		return time.Time{}, fmt.Errorf("chamber client is nil")
	}
	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = 60 * time.Second
	}
	out := opts.Out

	cqNames := make(map[string]bool)
	lqTargets := make(map[[2]string]string)
	var nsDocs, otherPrereqDocs, cqLQDocs []runtime.Object
	for _, d := range prereqAndQueueDocs {
		if schema.IsNilRuntimeObject(d) {
			continue
		}
		kind := runtimeObjectKind(d)
		var name, ns string
		if acc, err := meta.Accessor(d); err == nil {
			name = acc.GetName()
			ns = acc.GetNamespace()
		}
		switch kind {
		case "Namespace":
			nsDocs = append(nsDocs, d)
		case "ClusterQueue":
			cqNames[name] = true
			cqLQDocs = append(cqLQDocs, d)
		case "LocalQueue":
			if ns == "" {
				ns = schema.DefaultNamespace
			}
			lqTargets[[2]string{ns, name}] = k8sclient.ExtractLocalQueueClusterQueue(d)
			cqLQDocs = append(cqLQDocs, d)
		default:
			otherPrereqDocs = append(otherPrereqDocs, d)
		}
	}

	// Scope Active=True readiness wait to LocalQueues referencing an existing ClusterQueue
	// so dangling optional LocalQueues (pointing at missing ClusterQueues) warn instead of hanging.
	lqKeys := make(map[[2]string]bool, len(lqTargets))
	var danglingLQs []string
	for lqK, targetCQ := range lqTargets {
		if len(cqNames) > 0 && targetCQ != "" && !cqNames[targetCQ] {
			danglingLQs = append(danglingLQs, fmt.Sprintf("%s/%s->%s", lqK[0], lqK[1], targetCQ))
			continue
		}
		lqKeys[lqK] = true
	}
	if len(danglingLQs) > 0 && out != nil {
		slices.Sort(danglingLQs)
		sample := danglingLQs
		suffix := ""
		if len(sample) > 5 {
			sample = sample[:5]
			suffix = fmt.Sprintf(", ... (+%d more)", len(danglingLQs)-5)
		}
		fmt.Fprintf(
			out,
			"WARNING: Skipping Active readiness wait for %d dangling LocalQueue(s) referencing non-existent ClusterQueue(s): %s%s\n",
			len(danglingLQs), strings.Join(sample, ", "), suffix,
		)
	}
	timeout = k8sclient.ScaleQueueReadinessTimeout(timeout, len(lqKeys))

	if err := k8sclient.ApplySliceParallel(ctx, client, nsDocs, 16, ""); err != nil {
		return time.Time{}, err
	}
	if err := k8sclient.ApplySliceParallel(ctx, client, otherPrereqDocs, 16, ""); err != nil {
		return time.Time{}, err
	}

	if len(opts.InitialWorkloads) > 0 {
		wlPodTotal := 0
		for _, w := range opts.InitialWorkloads {
			wlPodTotal += len(w.Pods)
		}
		if out != nil {
			fmt.Fprintf(
				out,
				"==> Bootstrapping %d pre-admitted t0 Kueue PodGroup Workload(s) (%d pod(s)) before queue activation...\n",
				len(opts.InitialWorkloads), wlPodTotal,
			)
		}
		stamped := StampInitialWorkloadsForBootstrap(opts.InitialWorkloads, time.Now().UTC())
		if err := client.ApplyPreAdmittedWorkloadsParallel(ctx, stamped, 16); err != nil {
			return time.Time{}, err
		}
		if out != nil {
			for i, iwl := range opts.InitialWorkloads {
				if i >= 8 {
					break
				}
				tasTag := ""
				if iwl.IsTAS {
					tasTag = " [TAS]"
				}
				fmt.Fprintf(
					out,
					"    [Initial Workload] %s/%s -> cq=%s lq=%s pods=%d%s\n",
					iwl.Namespace, iwl.WorkloadName, iwl.ClusterQueueName, iwl.LocalQueueName, len(iwl.Pods), tasTag,
				)
			}
			if len(opts.InitialWorkloads) > 8 {
				fmt.Fprintf(out, "    ... and %d more initial Kueue workloads.\n", len(opts.InitialWorkloads)-8)
			}
		}
	}

	opts.HoldState.Reset()
	var t0PodsStarted time.Time
	var allBootstrapPods []InitialPodSpec
	for _, w := range opts.InitialWorkloads {
		allBootstrapPods = append(allBootstrapPods, w.Pods...)
	}
	allBootstrapPods = append(allBootstrapPods, opts.InitialPods...)

	if len(allBootstrapPods) > 0 {
		if len(opts.InitialPods) > 0 && out != nil {
			fmt.Fprintf(
				out,
				"==> Placing %d non-Kueue initial Pod(s) into Kueue-excluded namespace '%s' onto their nodes...\n",
				len(opts.InitialPods), opts.InitialPods[0].Namespace,
			)
			for i, ipod := range opts.InitialPods {
				if i >= 8 {
					break
				}
				durLabel := fmt.Sprintf("%.2fs", ipod.RemainingDurationSec)
				if ipod.IsInfinite {
					durLabel = "infinite/super-long"
				}
				fmt.Fprintf(
					out,
					"    [Initial Infra Pod] %s/%s -> node=%s requests=%v remaining=%s\n",
					ipod.Namespace, ipod.Name, ipod.Placement, ipod.ResourceRequest, durLabel,
				)
			}
			if len(opts.InitialPods) > 8 {
				fmt.Fprintf(out, "    ... and %d more initial infra pods.\n", len(opts.InitialPods)-8)
			}
		}
		bootstrapManifests, heldPodKeys := HoldFiniteT0PodCompletion(allBootstrapPods)
		if opts.HoldFiniteT0Pods {
			for i, p := range allBootstrapPods {
				if !p.IsInfinite && bootstrapManifests[i] != nil {
					if bootstrapManifests[i].Annotations == nil {
						bootstrapManifests[i].Annotations = make(map[string]string)
					}
					bootstrapManifests[i].Annotations[FiniteT0HoldAnnotation] = "true"
				}
			}
		}
		opts.HoldState.Set(heldPodKeys, opts.HoldFiniteT0Pods && len(heldPodKeys) > 0)
		if err := k8sclient.ApplySliceParallel(ctx, client, bootstrapManifests, 16, ""); err != nil {
			return time.Time{}, err
		}
		podKeys := make([][2]string, 0, len(allBootstrapPods))
		hasFinite := false
		for _, p := range allBootstrapPods {
			pn := ""
			if p.Manifest != nil {
				pn = p.Manifest.Name
			}
			if pn == "" {
				pn = p.Name
			}
			podKeys = append(podKeys, [2]string{p.Namespace, pn})
			if !p.IsInfinite {
				hasFinite = true
			}
		}
		if err := client.WaitForPodsRunning(ctx, podKeys, InitialPodsRunningTimeout(len(podKeys)), false); err != nil {
			return time.Time{}, err
		}
		if hasFinite {
			t0PodsStarted = time.Now()
		}
	}

	if len(opts.InitialDeployments) > 0 {
		if err := BootstrapInitialDeployments(ctx, client, opts.InitialDeployments, out); err != nil {
			return t0PodsStarted, err
		}
	}

	if err := k8sclient.ApplySliceParallel(ctx, client, cqLQDocs, 16, ""); err != nil {
		return t0PodsStarted, err
	}
	if len(cqNames) == 0 && len(lqKeys) == 0 {
		return t0PodsStarted, nil
	}
	if client.Kueue() == nil {
		return t0PodsStarted, fmt.Errorf("chamber kueue client is nil")
	}

	baseCtx := ensureContext(ctx)
	waitStart := time.Now()
	deadline := waitStart.Add(timeout)
	deadlineCtx, deadlineCancel := context.WithDeadline(baseCtx, deadline)
	defer deadlineCancel()
	for time.Now().Before(deadline) {
		if baseCtx.Err() != nil {
			return t0PodsStarted, baseCtx.Err()
		}
		rem := time.Until(deadline)
		if rem <= 0 {
			break
		}
		reqCtx := k8sclient.WithAttemptTimeout(deadlineCtx, min(rem, maxRunnerPollAttemptTimeout))
		cqList, cqErr := client.Kueue().KueueV1beta2().ClusterQueues().List(reqCtx, metav1.ListOptions{})
		var lqList *kueuev1beta2.LocalQueueList
		var lqErr error
		if cqErr == nil {
			lqList, lqErr = client.Kueue().KueueV1beta2().LocalQueues(metav1.NamespaceAll).List(reqCtx, metav1.ListOptions{})
		}
		if cqErr == nil && lqErr == nil && cqList != nil && lqList != nil {
			activeCQs := make(map[string]bool)
			for i := range cqList.Items {
				it := &cqList.Items[i]
				if schema.HasMetaConditionTrue(it.Status.Conditions, "Active") {
					activeCQs[it.Name] = true
				}
			}
			activeLQs := make(map[[2]string]bool)
			for i := range lqList.Items {
				it := &lqList.Items[i]
				if schema.HasMetaConditionTrue(it.Status.Conditions, "Active") {
					ns := it.Namespace
					if ns == "" {
						ns = schema.DefaultNamespace
					}
					activeLQs[[2]string{ns, it.Name}] = true
				}
			}
			allOK := true
			for cqN := range cqNames {
				if !activeCQs[cqN] {
					allOK = false
					break
				}
			}
			if allOK {
				for lqK := range lqKeys {
					if !activeLQs[lqK] {
						allOK = false
						break
					}
				}
			}
			if allOK {
				return t0PodsStarted, nil
			}
		}
		waited := time.Since(waitStart).Seconds()
		sleepD := 500 * time.Millisecond
		if waited < 2.0 {
			sleepD = 100 * time.Millisecond
		} else if waited < 5.0 {
			sleepD = 250 * time.Millisecond
		}
		if err := schema.SleepContext(deadlineCtx, sleepD); err != nil {
			if baseCtx.Err() != nil {
				return t0PodsStarted, baseCtx.Err()
			}
			break
		}
	}
	if baseCtx.Err() != nil {
		return t0PodsStarted, baseCtx.Err()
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
	cqDiagCtx, cqDiagCancel := k8sclient.WithFastFailTimeout(baseCtx, queueDiagTimeout)
	cqList, cqDiagErr := client.Kueue().KueueV1beta2().ClusterQueues().List(cqDiagCtx, metav1.ListOptions{})
	cqDiagCancel()
	if cqDiagErr == nil && cqList != nil {
		cqByN := make(map[string]*kueuev1beta2.ClusterQueue, len(cqList.Items))
		for i := range cqList.Items {
			it := &cqList.Items[i]
			cqByN[it.Name] = it
		}
		for _, cqN := range schema.SortedKeys(cqNames) {
			obj := cqByN[cqN]
			if obj == nil {
				appendDiag(fmt.Sprintf("ClusterQueue/%s: missing", cqN))
			} else if !schema.HasMetaConditionTrue(obj.Status.Conditions, "Active") {
				appendDiag(fmt.Sprintf("ClusterQueue/%s: %s", cqN, schema.SummarizeMetaCondition(obj.Status.Conditions, "Active")))
			}
		}
	}
	if len(lqKeys) > 0 {
		lqDiagCtx, lqDiagCancel := k8sclient.WithFastFailTimeout(baseCtx, queueDiagTimeout)
		lqList, lqDiagErr := client.Kueue().KueueV1beta2().LocalQueues(metav1.NamespaceAll).List(lqDiagCtx, metav1.ListOptions{})
		lqDiagCancel()
		if lqDiagErr == nil && lqList != nil {
			lqByKey := make(map[[2]string]*kueuev1beta2.LocalQueue, len(lqList.Items))
			for i := range lqList.Items {
				it := &lqList.Items[i]
				ns := it.Namespace
				if ns == "" {
					ns = schema.DefaultNamespace
				}
				lqByKey[[2]string{ns, it.Name}] = it
			}
			lqSorted := make([][2]string, 0, len(lqKeys))
			for lqK := range lqKeys {
				lqSorted = append(lqSorted, lqK)
			}
			slices.SortFunc(lqSorted, func(a, b [2]string) int {
				if a[0] != b[0] {
					return strings.Compare(a[0], b[0])
				}
				return strings.Compare(a[1], b[1])
			})
			for _, lqK := range lqSorted {
				obj := lqByKey[lqK]
				if obj == nil {
					appendDiag(fmt.Sprintf("LocalQueue/%s/%s: missing", lqK[0], lqK[1]))
				} else if !schema.HasMetaConditionTrue(obj.Status.Conditions, "Active") {
					appendDiag(fmt.Sprintf("LocalQueue/%s/%s: %s", lqK[0], lqK[1], schema.SummarizeMetaCondition(obj.Status.Conditions, "Active")))
				}
			}
		}
	}
	acDiagCtx, acDiagCancel := k8sclient.WithFastFailTimeout(baseCtx, queueDiagTimeout)
	acList, acDiagErr := client.Kueue().KueueV1beta2().AdmissionChecks().List(acDiagCtx, metav1.ListOptions{})
	acDiagCancel()
	if acDiagErr == nil && acList != nil {
		for i := range acList.Items {
			acIt := &acList.Items[i]
			if !schema.HasMetaConditionTrue(acIt.Status.Conditions, "Active") {
				appendDiag(fmt.Sprintf("AdmissionCheck/%s: %s", acIt.Name, schema.SummarizeMetaCondition(acIt.Status.Conditions, "Active")))
			}
		}
	}
	if omittedDiag > 0 {
		diagParts = append(diagParts, fmt.Sprintf("... +%d more", omittedDiag))
	}
	suffix := ""
	if len(diagParts) > 0 {
		suffix = " (" + strings.Join(diagParts, "; ") + ")"
	}
	return t0PodsStarted, fmt.Errorf("timed out waiting for ClusterQueues and LocalQueues to become Active%s", suffix)
}

// ResetReusedChamberWorkloads clears prior workloads, controllers, pods, and queues on chamber reuse.
func ResetReusedChamberWorkloads(
	ctx context.Context,
	mgr *chamber.ChamberManager,
	workloadNamespaces []string,
	infraPodsNamespace string,
	waitTimeout time.Duration,
	errOut io.Writer,
) {
	if waitTimeout <= 0 {
		waitTimeout = 60 * time.Second
	}
	extraNS := append([]string(nil), workloadNamespaces...)
	if infraPodsNamespace != "" {
		extraNS = append(extraNS, infraPodsNamespace)
	}
	if err := chamber.CleanupChamberKueueResourcesViaAPI(ctx, mgr, chamber.CleanupChamberKueueResourcesOptions{
		ExtraNamespaces:         extraNS,
		DeleteAllQueues:         true,
		BackgroundPropagation:   true,
		IncludeDefaultNamespace: true,
		WaitTimeout:             waitTimeout,
	}); err != nil && errOut != nil {
		fmt.Fprintf(
			errOut,
			"    WARNING: Failed to reset reused chamber '%s': %v\n",
			mgr.ChamberNamespace, err,
		)
	}
}

// CleanupScenarioWorkloads deletes scenario workloads, pods, queues, flavors, topologies, and namespaces via API.
func CleanupScenarioWorkloads(ctx context.Context, mgr *chamber.ChamberManager, bundle *ScenarioBundle, out io.Writer) error {
	client, err := mgr.EnsureKWOKConnection(ctx, false)
	if err != nil {
		return err
	}
	if client == nil {
		return fmt.Errorf("chamber client is nil")
	}
	var cleanupNS []string
	seenNS := make(map[string]bool)
	for _, ns := range bundle.WorkloadNamespaces {
		valid, err := schema.ValidateDNSLabel(ns, "workload namespace")
		if err != nil {
			return err
		}
		if !seenNS[valid] {
			seenNS[valid] = true
			cleanupNS = append(cleanupNS, valid)
		}
	}
	var discoveredNS []string
	if client.Clientset() != nil {
		nsList, listErr := client.Clientset().CoreV1().Namespaces().List(ensureContext(ctx), metav1.ListOptions{})
		if listErr == nil && nsList != nil {
			for i := range nsList.Items {
				rawNS := nsList.Items[i].Name
				if rawNS == "" || (schema.SystemNamespaces[rawNS] && rawNS != "default") {
					continue
				}
				valid, vErr := schema.ValidateDNSLabel(rawNS, "live workload namespace")
				if vErr != nil {
					continue
				}
				discoveredNS = append(discoveredNS, valid)
				if !seenNS[valid] {
					seenNS[valid] = true
					cleanupNS = append(cleanupNS, valid)
				}
			}
		}
	}
	if out != nil {
		fmt.Fprintf(
			out,
			"==> Cleaning up scenario workloads and queues in KWOK cluster (chamber: '%s', namespaces: %s)...\n",
			mgr.ChamberNamespace, strings.Join(cleanupNS, ", "),
		)
	}
	if cErr := chamber.CleanupChamberKueueResourcesViaAPI(ctx, mgr, chamber.CleanupChamberKueueResourcesOptions{
		ExtraNamespaces:         cleanupNS,
		IsManager:               true,
		DeleteAllQueues:         true,
		IncludeDefaultNamespace: true,
		WaitTimeout:             30 * time.Second,
	}); cErr != nil && out != nil {
		fmt.Fprintf(out, "WARNING: partial error cleaning up Kueue resources in chamber '%s': %v\n", mgr.ChamberNamespace, cErr)
	}

	seenDel := make(map[string]bool)
	var nsToDelete []string
	for _, nsDoc := range bundle.Namespaces {
		rawName := ""
		if nsDoc != nil {
			rawName = nsDoc.Name
		}
		name, err := schema.ValidateDNSLabel(rawName, "scenario namespace")
		if err != nil {
			return err
		}
		if !schema.SystemNamespaces[name] && !seenDel[name] {
			seenDel[name] = true
			nsToDelete = append(nsToDelete, name)
		}
	}
	for _, name := range discoveredNS {
		if !schema.SystemNamespaces[name] && !seenDel[name] {
			seenDel[name] = true
			nsToDelete = append(nsToDelete, name)
		}
	}
	for _, name := range nsToDelete {
		if dErr := client.DeleteObj(ctx, "v1", "Namespace", "", name, true); dErr != nil && out != nil {
			fmt.Fprintf(out, "WARNING: failed deleting scenario namespace '%s': %v\n", name, dErr)
		}
	}
	if out != nil {
		fmt.Fprintln(out, "==> Scenario workload & queue cleanup complete.")
	}
	return nil
}
