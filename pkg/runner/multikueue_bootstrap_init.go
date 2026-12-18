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

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// pollUntil repeatedly invokes check until it returns true, stopCheck fires, ctx cancels, or timeout expires.
func pollUntil(
	ctx context.Context,
	timeout, interval time.Duration,
	stopCheck func() bool,
	check func(pollCtx context.Context) (bool, error),
	onTimeout func(lastErr error) error,
) error {
	baseCtx := ensureContext(ctx)
	deadlineCtx, cancel := context.WithTimeout(baseCtx, timeout)
	defer cancel()
	for {
		if stopCheck != nil && stopCheck() {
			return nil
		}
		if baseCtx.Err() != nil {
			return baseCtx.Err()
		}
		done, err := check(deadlineCtx)
		if done {
			return nil
		}
		if stopCheck != nil && stopCheck() {
			return nil
		}
		if baseCtx.Err() != nil {
			return baseCtx.Err()
		}
		if deadlineCtx.Err() != nil {
			return onTimeout(err)
		}
		if sleepErr := schema.SleepContext(deadlineCtx, interval); sleepErr != nil {
			if stopCheck != nil && stopCheck() {
				return nil
			}
			if baseCtx.Err() != nil {
				return baseCtx.Err()
			}
			return onTimeout(err)
		}
	}
}

// boundedHostCallContext derives a per-call timeout context from pollCtx capped at maxRunnerPollAttemptTimeout.
func boundedHostCallContext(pollCtx context.Context) (context.Context, context.CancelFunc) {
	perCall := maxRunnerPollAttemptTimeout
	if dl, ok := pollCtx.Deadline(); ok {
		if rem := time.Until(dl); rem > 0 && rem < perCall {
			perCall = rem
		}
	}
	return context.WithTimeout(pollCtx, perCall)
}

// waitDeploymentReady polls a host deployment until chamber.IsDeploymentReady returns true or stopCheck/timeout triggers.
func waitDeploymentReady(
	ctx context.Context,
	host *k8sclient.HostClient,
	ns, name string,
	timeout time.Duration,
	stopCheck func() bool,
) error {
	return pollUntil(ctx, timeout, 250*time.Millisecond, stopCheck,
		func(pollCtx context.Context) (bool, error) {
			reqCtx, reqCancel := boundedHostCallContext(pollCtx)
			dep, err := host.GetDeployment(reqCtx, ns, name)
			reqCancel()
			return err == nil && chamber.IsDeploymentReady(dep), err
		},
		func(lastErr error) error {
			if lastErr != nil {
				return fmt.Errorf("timed out waiting for %s/deployment/%s rollout: %w", ns, name, lastErr)
			}
			return fmt.Errorf("timed out waiting for %s/deployment/%s rollout", ns, name)
		},
	)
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

func inspectActiveObjects[T any, K comparable](
	wanted map[K]bool,
	items []T,
	keyOf func(*T) (K, bool),
	condsOf func(*T) []metav1.Condition,
	labelOf func(K) string,
) map[string]string {
	if len(wanted) == 0 {
		return nil
	}
	byKey := make(map[K]*T, len(items))
	for i := range items {
		if k, ok := keyOf(&items[i]); ok {
			byKey[k] = &items[i]
		}
	}
	details := make(map[string]string)
	for k := range wanted {
		lbl := labelOf(k)
		obj := byKey[k]
		if obj == nil {
			details[lbl] = "not found"
			continue
		}
		conds := condsOf(obj)
		if schema.HasMetaConditionTrue(conds, "Active") {
			continue
		}
		if cond := schema.FindLastMetaCondition(conds, "Active"); cond != nil {
			msg := cond.Message
			if len(msg) > 200 {
				msg = msg[:200]
			}
			details[lbl] = fmt.Sprintf("status=%q, reason=%q, message=%q", string(cond.Status), cond.Reason, msg)
		} else {
			details[lbl] = "Active condition not yet reported"
		}
	}
	if len(details) == 0 {
		return nil
	}
	return details
}

func waitForFederationActive(
	ctx context.Context,
	mgr *chamber.ChamberManager,
	clusters, admissionChecks, clusterQueues map[string]bool,
	localQueues map[[2]string]bool,
	timeout time.Duration,
) error {
	if mgr == nil {
		return fmt.Errorf("chamber manager is nil")
	}
	client := mgr.ChamberClient()
	if client == nil || client.Kueue() == nil {
		return fmt.Errorf("chamber kueue client is nil for manager '%s'", mgr.ChamberNamespace)
	}
	if timeout <= 0 {
		timeout = 120 * time.Second
	}
	kueueClient := client.Kueue().KueueV1beta2()
	idLabel := func(s string) string { return s }
	lqLabel := func(k [2]string) string { return k[0] + "/" + k[1] }

	var lastMissing map[string]map[string]string
	return pollUntil(ctx, timeout, 350*time.Millisecond, nil,
		func(pollCtx context.Context) (bool, error) {
			reqCtx := pollCtx
			if dl, ok := pollCtx.Deadline(); ok {
				if rem := time.Until(dl); rem > 0 {
					reqCtx = k8sclient.WithAttemptTimeout(pollCtx, min(rem, maxRunnerPollAttemptTimeout))
				}
			}
			missing := make(map[string]map[string]string)
			if len(clusters) > 0 {
				var items []kueuev1beta2.MultiKueueCluster
				if list, err := kueueClient.MultiKueueClusters().List(reqCtx, metav1.ListOptions{}); err == nil && list != nil {
					items = list.Items
				}
				if m := inspectActiveObjects(
					clusters, items,
					func(o *kueuev1beta2.MultiKueueCluster) (string, bool) { return o.Name, o.Name != "" },
					func(o *kueuev1beta2.MultiKueueCluster) []metav1.Condition { return o.Status.Conditions },
					idLabel,
				); len(m) > 0 {
					missing["multikueueclusters"] = m
				}
			}
			if len(admissionChecks) > 0 {
				var items []kueuev1beta2.AdmissionCheck
				if list, err := kueueClient.AdmissionChecks().List(reqCtx, metav1.ListOptions{}); err == nil && list != nil {
					items = list.Items
				}
				if m := inspectActiveObjects(
					admissionChecks, items,
					func(o *kueuev1beta2.AdmissionCheck) (string, bool) { return o.Name, o.Name != "" },
					func(o *kueuev1beta2.AdmissionCheck) []metav1.Condition { return o.Status.Conditions },
					idLabel,
				); len(m) > 0 {
					missing["admissionchecks"] = m
				}
			}
			if len(clusterQueues) > 0 {
				var items []kueuev1beta2.ClusterQueue
				if list, err := kueueClient.ClusterQueues().List(reqCtx, metav1.ListOptions{}); err == nil && list != nil {
					items = list.Items
				}
				if m := inspectActiveObjects(
					clusterQueues, items,
					func(o *kueuev1beta2.ClusterQueue) (string, bool) { return o.Name, o.Name != "" },
					func(o *kueuev1beta2.ClusterQueue) []metav1.Condition { return o.Status.Conditions },
					idLabel,
				); len(m) > 0 {
					missing["clusterqueues"] = m
				}
			}
			if len(localQueues) > 0 {
				var items []kueuev1beta2.LocalQueue
				if list, err := kueueClient.LocalQueues(metav1.NamespaceAll).List(reqCtx, metav1.ListOptions{}); err == nil && list != nil {
					items = list.Items
				}
				if m := inspectActiveObjects(
					localQueues, items,
					func(o *kueuev1beta2.LocalQueue) ([2]string, bool) {
						if o.Name == "" {
							return [2]string{}, false
						}
						ns := o.Namespace
						if ns == "" {
							ns = "default"
						}
						return [2]string{ns, o.Name}, true
					},
					func(o *kueuev1beta2.LocalQueue) []metav1.Condition { return o.Status.Conditions },
					lqLabel,
				); len(m) > 0 {
					missing["localqueues"] = m
				}
			}
			lastMissing = missing
			return len(missing) == 0, nil
		},
		func(_ error) error {
			raw, _ := json.Marshal(lastMissing)
			return fmt.Errorf("timed out waiting for MultiKueue federation readiness on manager '%s'; not Active: %s", mgr.ChamberNamespace, string(raw))
		},
	)
}
