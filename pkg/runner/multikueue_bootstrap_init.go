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
	"time"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// waitDeploymentReady polls a host deployment until chamber.IsDeploymentReady returns true or stopCheck/timeout triggers.
func waitDeploymentReady(
	ctx context.Context,
	host *k8sclient.HostClient,
	ns, name string,
	timeout time.Duration,
	stopCheck func() bool,
) error {
	deadline := time.Now().Add(timeout)
	for {
		if stopCheck != nil && stopCheck() {
			return nil
		}
		if ctx != nil && ctx.Err() != nil {
			return ctx.Err()
		}
		dep, err := host.GetDeployment(ctx, ns, name)
		if err == nil && chamber.IsDeploymentReady(dep) {
			return nil
		}
		if time.Now().After(deadline) {
			if err != nil {
				return fmt.Errorf("timed out waiting for %s/deployment/%s rollout: %w", ns, name, err)
			}
			return fmt.Errorf("timed out waiting for %s/deployment/%s rollout", ns, name)
		}
		time.Sleep(250 * time.Millisecond)
	}
}

// EnsureWorkerAPIServerRunningIfScaledDown restores a worker's kwok-kube-apiserver to 1 replica if left at 0.
func EnsureWorkerAPIServerRunningIfScaledDown(ctx context.Context, mgr *chamber.ChamberManager, out io.Writer) error {
	host, err := mgr.EnsureHostClient()
	if err != nil {
		return nil
	}
	dep, err := host.GetDeployment(ctx, mgr.ChamberNamespace, "kwok-kube-apiserver")
	if err != nil || dep == nil || dep.Spec.Replicas == nil || *dep.Spec.Replicas != 0 {
		return nil
	}
	if out != nil {
		fmt.Fprintf(out, "    -> Restoring scaled-to-0 worker API server in chamber '%s'...\n", mgr.ChamberNamespace)
	}
	if _, err := host.ScaleDeployment(ctx, mgr.ChamberNamespace, "kwok-kube-apiserver", 1); err != nil {
		return err
	}
	return waitDeploymentReady(ctx, host, mgr.ChamberNamespace, "kwok-kube-apiserver", 90*time.Second, nil)
}

func clearChamberObjectsHTTPS(ctx context.Context, mgr *chamber.ChamberManager, extraNamespaces []string, isManager bool, knownSecretNames []string) error {
	return chamber.CleanupChamberKueueResourcesViaAPI(ctx, mgr, chamber.CleanupChamberKueueResourcesOptions{
		WorkloadNamespace:       "",
		ExtraNamespaces:         extraNamespaces,
		IsManager:               isManager,
		DeleteAllQueues:         true,
		WorkerSecretNames:       knownSecretNames,
		DeleteNamespace:         false,
		BackgroundPropagation:   true,
		IncludeDefaultNamespace: true,
		WaitTimeout:             15 * time.Second,
	})
}

func initMultiKueueChamber(
	ctx context.Context,
	mgr *chamber.ChamberManager,
	bundle *ScenarioBundle,
	isManager bool,
	timeout time.Duration,
	knownSecretNames []string,
	skipDeploy bool,
	out io.Writer,
) error {
	if skipDeploy && !isManager {
		if err := EnsureWorkerAPIServerRunningIfScaledDown(ctx, mgr, out); err != nil {
			return err
		}
	}
	client, err := mgr.EnsureKWOKConnection(ctx, false)
	if err != nil {
		return err
	}
	crds := append([]string(nil), schema.RequiredKWOKCRDs...)
	if isManager {
		crds = append(crds, schema.MultiKueueCRDs...)
	}
	if err := client.WaitForCRDs(ctx, crds, timeout); err != nil {
		return err
	}
	if err := mgr.ApplyKWOKStages(ctx); err != nil {
		return err
	}
	if err := client.EnsureKueueWebhookNamespaceExclusions(ctx, []string{bundle.InfraPodsNamespace}); err != nil {
		return err
	}
	if err := mgr.SyncKueueConfigurationToKWOKAPIServer(ctx); err != nil {
		return err
	}
	if skipDeploy {
		extra := append(append([]string(nil), bundle.WorkloadNamespaces...), bundle.InfraPodsNamespace)
		if err := clearChamberObjectsHTTPS(ctx, mgr, extra, isManager, knownSecretNames); err != nil {
			return err
		}
	} else {
		for idx, ns := range bundle.WorkloadNamespaces {
			mgr.WorkloadNamespace = ns
			client.SetWorkloadNamespace(ns)
			if err := client.ClearWorkloadNamespace(ctx, ns, idx == 0); err != nil {
				return err
			}
		}
		if isManager {
			if err := chamber.ClearManagerMultiKueueCRs(ctx, mgr, chamber.ClearManagerMultiKueueCRsOptions{
				KnownSecretNames:         knownSecretNames,
				DeleteAllQueues:          true,
				WaitTimeout:              15 * time.Second,
				DeleteClusterQueuesFirst: true,
			}); err != nil {
				return err
			}
		}
	}
	mgr.WorkloadNamespace = bundle.PrimaryWorkloadNamespace
	client.SetWorkloadNamespace(bundle.PrimaryWorkloadNamespace)
	if len(bundle.Nodes) > 0 {
		if err := client.SyncKWOKNodes(ctx, bundle.Nodes, true, timeout); err != nil {
			return err
		}
	}
	return nil
}

func waitForFederationActive(
	ctx context.Context,
	mgr *chamber.ChamberManager,
	clusters, admissionChecks, clusterQueues map[string]bool,
	localQueues map[[2]string]bool,
	timeout time.Duration,
) error {
	if timeout <= 0 {
		timeout = 120 * time.Second
	}
	client := mgr.ChamberClient()
	inspectNames := func(resource string, wanted map[string]bool) map[string]string {
		if len(wanted) == 0 {
			return nil
		}
		byName := make(map[string]map[string]any)
		if items, err := client.ListItems(ctx, kueueAPI+"/"+resource, k8sclient.DefaultRequestOptions()); err == nil {
			for _, obj := range items {
				if n := metaName(obj); n != "" {
					byName[n] = obj
				}
			}
		}
		details := make(map[string]string)
		for _, key := range sortedMapKeys(wanted) {
			obj := byName[key]
			if obj == nil {
				details[key] = "not found"
				continue
			}
			if hasConditionTrue(obj, "Active") {
				continue
			}
			if cond := findCondition(obj, "Active"); cond != nil {
				msg := asString(cond["message"])
				if len(msg) > 200 {
					msg = msg[:200]
				}
				details[key] = fmt.Sprintf("status=%q, reason=%q, message=%q", asString(cond["status"]), asString(cond["reason"]), msg)
			} else {
				details[key] = "Active condition not yet reported"
			}
		}
		if len(details) == 0 {
			return nil
		}
		return details
	}
	inspectLQs := func(wanted map[[2]string]bool) map[string]string {
		if len(wanted) == 0 {
			return nil
		}
		byKey := make(map[[2]string]map[string]any)
		if items, err := client.ListItems(ctx, kueueAPI+"/localqueues", k8sclient.DefaultRequestOptions()); err == nil {
			for _, obj := range items {
				meta := asMap(obj["metadata"])
				ns := asString(meta["namespace"])
				if ns == "" {
					ns = "default"
				}
				if n := asString(meta["name"]); n != "" {
					byKey[[2]string{ns, n}] = obj
				}
			}
		}
		details := make(map[string]string)
		for k := range wanted {
			lbl := k[0] + "/" + k[1]
			obj := byKey[k]
			if obj == nil {
				details[lbl] = "not found"
				continue
			}
			if hasConditionTrue(obj, "Active") {
				continue
			}
			if cond := findCondition(obj, "Active"); cond != nil {
				msg := asString(cond["message"])
				if len(msg) > 200 {
					msg = msg[:200]
				}
				details[lbl] = fmt.Sprintf("status=%q, reason=%q, message=%q", asString(cond["status"]), asString(cond["reason"]), msg)
			} else {
				details[lbl] = "Active condition not yet reported"
			}
		}
		if len(details) == 0 {
			return nil
		}
		return details
	}

	deadline := time.Now().Add(timeout)
	for {
		missing := make(map[string]map[string]string)
		if m := inspectNames("multikueueclusters", clusters); len(m) > 0 {
			missing["multikueueclusters"] = m
		}
		if m := inspectNames("admissionchecks", admissionChecks); len(m) > 0 {
			missing["admissionchecks"] = m
		}
		if m := inspectNames("clusterqueues", clusterQueues); len(m) > 0 {
			missing["clusterqueues"] = m
		}
		if m := inspectLQs(localQueues); len(m) > 0 {
			missing["localqueues"] = m
		}
		if len(missing) == 0 {
			return nil
		}
		if time.Now().After(deadline) {
			raw, _ := json.Marshal(missing)
			return fmt.Errorf("timed out waiting for MultiKueue federation readiness on manager '%s'; not Active: %s", mgr.ChamberNamespace, string(raw))
		}
		time.Sleep(350 * time.Millisecond)
	}
}
