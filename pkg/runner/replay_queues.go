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

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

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
	prereqAndQueueDocs []map[string]any,
	opts ApplyScenarioQueuesOptions,
) (time.Time, error) {
	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = 60 * time.Second
	}
	out := opts.Out

	cqNames := make(map[string]bool)
	lqKeys := make(map[[2]string]bool)
	var nsDocs, otherPrereqDocs, cqLQDocs []map[string]any
	for _, d := range prereqAndQueueDocs {
		kind := asString(d["kind"])
		meta := asMap(d["metadata"])
		name := asString(meta["name"])
		switch kind {
		case "Namespace":
			nsDocs = append(nsDocs, d)
		case "ClusterQueue":
			cqNames[name] = true
			cqLQDocs = append(cqLQDocs, d)
		case "LocalQueue":
			ns := asString(meta["namespace"])
			if ns == "" {
				ns = "default"
			}
			lqKeys[[2]string{ns, name}] = true
			cqLQDocs = append(cqLQDocs, d)
		default:
			otherPrereqDocs = append(otherPrereqDocs, d)
		}
	}

	if err := client.ApplyManifestsParallel(ctx, nsDocs, 16, ""); err != nil {
		return time.Time{}, err
	}
	if err := client.ApplyManifestsParallel(ctx, otherPrereqDocs, 16, ""); err != nil {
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
				if !p.IsInfinite {
					ensureMap(ensureMap(bootstrapManifests[i], "metadata"), "annotations")[FiniteT0HoldAnnotation] = "true"
				}
			}
		}
		opts.HoldState.Set(heldPodKeys, opts.HoldFiniteT0Pods && len(heldPodKeys) > 0)
		if err := client.ApplyManifestsParallel(ctx, bootstrapManifests, 16, ""); err != nil {
			return time.Time{}, err
		}
		podKeys := make([][2]string, 0, len(allBootstrapPods))
		hasFinite := false
		for _, p := range allBootstrapPods {
			pn := asString(asMap(p.Manifest["metadata"])["name"])
			if pn == "" {
				pn = p.Name
			}
			podKeys = append(podKeys, [2]string{p.Namespace, pn})
			if !p.IsInfinite {
				hasFinite = true
			}
		}
		if err := client.WaitForPodsRunning(ctx, podKeys, 120*time.Second, false); err != nil {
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

	if err := client.ApplyManifestsParallel(ctx, cqLQDocs, 16, ""); err != nil {
		return t0PodsStarted, err
	}
	if len(cqNames) == 0 && len(lqKeys) == 0 {
		return t0PodsStarted, nil
	}

	waitStart := time.Now()
	deadline := waitStart.Add(timeout)
	for time.Now().Before(deadline) {
		cqs, cqErr := client.ListItems(ctx, "/apis/kueue.x-k8s.io/v1beta2/clusterqueues", k8sclient.DefaultRequestOptions())
		lqs, lqErr := client.ListItems(ctx, "/apis/kueue.x-k8s.io/v1beta2/localqueues", k8sclient.DefaultRequestOptions())
		if cqErr == nil && lqErr == nil {
			activeCQs := make(map[string]bool)
			for _, it := range cqs {
				if hasConditionTrue(it, "Active") {
					activeCQs[asString(asMap(it["metadata"])["name"])] = true
				}
			}
			activeLQs := make(map[[2]string]bool)
			for _, it := range lqs {
				if hasConditionTrue(it, "Active") {
					meta := asMap(it["metadata"])
					ns := asString(meta["namespace"])
					if ns == "" {
						ns = "default"
					}
					activeLQs[[2]string{ns, asString(meta["name"])}] = true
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
		time.Sleep(sleepD)
	}

	var diagParts []string
	if cqs, err := client.ListItems(ctx, "/apis/kueue.x-k8s.io/v1beta2/clusterqueues", k8sclient.DefaultRequestOptions()); err == nil {
		cqByN := make(map[string]map[string]any, len(cqs))
		for _, it := range cqs {
			cqByN[asString(asMap(it["metadata"])["name"])] = it
		}
		for _, cqN := range sortedMapKeys(cqNames) {
			obj := cqByN[cqN]
			cond := findCondition(obj, "Active")
			if cond == nil || asString(cond["status"]) != "True" {
				if cond != nil {
					diagParts = append(diagParts, fmt.Sprintf("ClusterQueue/%s: status=%s, reason=%s, message=%s", cqN, asString(cond["status"]), asString(cond["reason"]), asString(cond["message"])))
				} else if obj == nil {
					diagParts = append(diagParts, fmt.Sprintf("ClusterQueue/%s: missing", cqN))
				} else {
					diagParts = append(diagParts, fmt.Sprintf("ClusterQueue/%s: Active condition unset", cqN))
				}
			}
		}
	}
	if acs, err := client.ListItems(ctx, "/apis/kueue.x-k8s.io/v1beta2/admissionchecks", k8sclient.DefaultRequestOptions()); err == nil {
		for _, acIt := range acs {
			acN := asString(asMap(acIt["metadata"])["name"])
			cond := findCondition(acIt, "Active")
			if cond == nil || asString(cond["status"]) != "True" {
				if cond != nil {
					diagParts = append(diagParts, fmt.Sprintf("AdmissionCheck/%s: status=%s, reason=%s, message=%s", acN, asString(cond["status"]), asString(cond["reason"]), asString(cond["message"])))
				} else {
					diagParts = append(diagParts, fmt.Sprintf("AdmissionCheck/%s: Active condition unset", acN))
				}
			}
		}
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
	client *k8sclient.ChamberClient,
	chamberNamespace string,
	workloadNamespaces []string,
	infraPodsNamespace string,
	waitTimeout time.Duration,
	errOut io.Writer,
) {
	if waitTimeout <= 0 {
		waitTimeout = 60 * time.Second
	}
	var targetNS []string
	seenNS := make(map[string]bool)
	addNS := func(ns string) {
		if ns != "" && !seenNS[ns] && !(schema.SystemNamespaces[ns] && ns != "default") {
			seenNS[ns] = true
			targetNS = append(targetNS, ns)
		}
	}
	for _, ns := range workloadNamespaces {
		addNS(ns)
	}
	if infraPodsNamespace != "" {
		addNS(infraPodsNamespace)
	}
	if liveNS, err := client.ListItems(ctx, "/api/v1/namespaces", k8sclient.DefaultRequestOptions()); err == nil {
		for _, item := range liveNS {
			addNS(asString(asMap(item["metadata"])["name"]))
		}
	}

	var waitPaths []string
	for _, ns := range targetNS {
		for _, path := range []string{
			fmt.Sprintf("/apis/apps/v1/namespaces/%s/deployments", ns),
			fmt.Sprintf("/apis/apps/v1/namespaces/%s/statefulsets", ns),
			fmt.Sprintf("/apis/apps/v1/namespaces/%s/replicasets", ns),
			fmt.Sprintf("/apis/jobset.x-k8s.io/v1alpha2/namespaces/%s/jobsets", ns),
			fmt.Sprintf("/apis/batch/v1/namespaces/%s/jobs", ns),
			fmt.Sprintf("/apis/kueue.x-k8s.io/v1beta2/namespaces/%s/workloads", ns),
			fmt.Sprintf("/api/v1/namespaces/%s/pods", ns),
			fmt.Sprintf("/apis/kueue.x-k8s.io/v1beta2/namespaces/%s/localqueues", ns),
		} {
			_ = client.DeleteCollection(ctx, path, false)
		}
		waitPaths = append(waitPaths, fmt.Sprintf("/apis/kueue.x-k8s.io/v1beta2/namespaces/%s/localqueues", ns))
	}
	finalizedClusterPaths := []string{
		"/apis/kueue.x-k8s.io/v1beta2/clusterqueues",
		"/apis/kueue.x-k8s.io/v1beta2/resourceflavors",
		"/apis/kueue.x-k8s.io/v1beta2/topologies",
		"/apis/kueue.x-k8s.io/v1beta2/cohorts",
	}
	for _, cp := range append(append([]string(nil), finalizedClusterPaths...), "/apis/kueue.x-k8s.io/v1beta2/workloadpriorityclasses") {
		_ = client.DeleteCollection(ctx, cp, false)
	}
	waitPaths = append(waitPaths, finalizedClusterPaths...)

	deadline := time.Now().Add(waitTimeout)
	pending := waitPaths
	for len(pending) > 0 {
		var still []string
		for _, path := range pending {
			items, err := client.ListItems(ctx, path, k8sclient.DefaultRequestOptions())
			if err != nil || len(items) > 0 {
				still = append(still, path)
			}
		}
		if len(still) == 0 {
			break
		}
		rem := time.Until(deadline)
		if rem <= 0 {
			if errOut != nil {
				fmt.Fprintf(
					errOut,
					"    WARNING: Timed out after %.1fs waiting for deleted Kueue resources to clear in chamber '%s': %s\n",
					waitTimeout.Seconds(), chamberNamespace, strings.Join(still, ", "),
				)
			}
			break
		}
		time.Sleep(min(500*time.Millisecond, rem))
		pending = still
	}
}

// CleanupScenarioWorkloads deletes scenario workloads, pods, queues, flavors, topologies, and namespaces via API.
func CleanupScenarioWorkloads(ctx context.Context, mgr *chamber.ChamberManager, bundle *ScenarioBundle, out io.Writer) error {
	client, err := mgr.EnsureKWOKConnection(ctx, false)
	if err != nil {
		return err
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
	if items, listErr := client.ListItems(ctx, "/api/v1/namespaces", k8sclient.DefaultRequestOptions()); listErr == nil {
		for _, it := range items {
			rawNS := asString(asMap(it["metadata"])["name"])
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
	if out != nil {
		fmt.Fprintf(
			out,
			"==> Cleaning up scenario workloads and queues in KWOK cluster (chamber: '%s', namespaces: %s)...\n",
			mgr.ChamberNamespace, strings.Join(cleanupNS, ", "),
		)
	}
	for _, ns := range cleanupNS {
		for _, path := range []string{
			fmt.Sprintf("/apis/jobset.x-k8s.io/v1alpha2/namespaces/%s/jobsets", ns),
			fmt.Sprintf("/apis/batch/v1/namespaces/%s/jobs", ns),
			fmt.Sprintf("/apis/apps/v1/namespaces/%s/deployments", ns),
			fmt.Sprintf("/apis/apps/v1/namespaces/%s/statefulsets", ns),
			fmt.Sprintf("/api/v1/namespaces/%s/pods", ns),
			fmt.Sprintf("/apis/kueue.x-k8s.io/v1beta2/namespaces/%s/workloads", ns),
			fmt.Sprintf("/apis/kueue.x-k8s.io/v1beta2/namespaces/%s/localqueues", ns),
		} {
			_ = client.DeleteCollection(ctx, path, false)
		}
	}
	for _, cp := range []string{
		"/apis/kueue.x-k8s.io/v1beta2/clusterqueues",
		"/apis/kueue.x-k8s.io/v1beta2/resourceflavors",
		"/apis/kueue.x-k8s.io/v1beta2/topologies",
		"/apis/kueue.x-k8s.io/v1beta2/cohorts",
		"/apis/kueue.x-k8s.io/v1beta2/workloadpriorityclasses",
		"/apis/kueue.x-k8s.io/v1beta2/admissionchecks",
		"/apis/kueue.x-k8s.io/v1beta2/multikueueconfigs",
		"/apis/kueue.x-k8s.io/v1beta2/multikueueclusters",
		"/apis/node.k8s.io/v1/runtimeclasses",
	} {
		_ = client.DeleteCollection(ctx, cp, false)
	}

	seenDel := make(map[string]bool)
	var nsToDelete []string
	for _, nsDoc := range bundle.Namespaces {
		name, err := schema.ValidateDNSLabel(asString(asMap(nsDoc["metadata"])["name"]), "scenario namespace")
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
		_ = client.DeleteObj(ctx, "v1", "Namespace", "", name, true)
	}
	if out != nil {
		fmt.Fprintln(out, "==> Scenario workload & queue cleanup complete.")
	}
	return nil
}

func findCondition(obj map[string]any, condType string) map[string]any {
	if obj == nil {
		return nil
	}
	for _, rawC := range asSlice(asMap(obj["status"])["conditions"]) {
		if c := asMap(rawC); c != nil && asString(c["type"]) == condType {
			return c
		}
	}
	return nil
}

func hasConditionTrue(obj map[string]any, condType string) bool {
	c := findCondition(obj, condType)
	return c != nil && asString(c["status"]) == "True"
}
