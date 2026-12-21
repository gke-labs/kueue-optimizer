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
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// PreAdmittedWorkload pairs a typed Kueue Workload object with its /status payload.
type PreAdmittedWorkload struct {
	Workload *kueuev1beta2.Workload
	Status   kueuev1beta2.WorkloadStatus
}

// WaitForPodsRunning polls until all specified [namespace, podName] pairs reach Running
// (and Ready=True when requireReady is true) or Succeeded, failing fast if any target Pod enters Failed.
func (c *ChamberClient) WaitForPodsRunning(
	ctx context.Context,
	podKeys [][2]string,
	timeout time.Duration,
	requireReady bool,
) error {
	if len(podKeys) == 0 {
		return nil
	}
	if timeout <= 0 {
		timeout = 90 * time.Second
	}

	target := make(map[[2]string]struct{}, len(podKeys))
	uniqueNS := make(map[string]struct{})
	for _, k := range podKeys {
		ns := strings.TrimSpace(k[0])
		if ns == "" {
			ns = schema.DefaultNamespace
		}
		target[[2]string{ns, k[1]}] = struct{}{}
		uniqueNS[ns] = struct{}{}
	}

	listNS := metav1.NamespaceAll
	if len(uniqueNS) == 1 {
		for ns := range uniqueNS {
			listNS = ns
		}
	}

	deadline := time.Now().Add(timeout)
	step := c.effectivePollInterval(250 * time.Millisecond)
	lastReady := make(map[[2]string]struct{})
	seen := make(map[[2]string]bool, len(target))
	missingPolls := make(map[[2]string]int, len(target))

	for {
		reqCtx, cancel, ok := pollRequestContext(ctx, deadline)
		if !ok {
			if ctx != nil && ctx.Err() != nil {
				return ctx.Err()
			}
			break
		}
		podList, err := c.clientset.CoreV1().Pods(listNS).List(reqCtx, metav1.ListOptions{})
		cancel()
		if err == nil {
			readyKeys := make(map[[2]string]struct{}, len(target))
			present := make(map[[2]string]bool, len(target))
			var failedPods []string
			for i := range podList.Items {
				pod := &podList.Items[i]
				ns := pod.Namespace
				if ns == "" {
					ns = schema.DefaultNamespace
				}
				pKey := [2]string{ns, pod.Name}
				if _, wanted := target[pKey]; !wanted {
					continue
				}
				present[pKey] = true
				switch pod.Status.Phase {
				case corev1.PodFailed:
					reason := pod.Status.Reason
					msg := pod.Status.Message
					detail := ""
					if reason != "" || msg != "" {
						detail = fmt.Sprintf(" (%s: %s)", reason, msg)
					}
					failedPods = append(failedPods, fmt.Sprintf("%s/%s%s", pKey[0], pKey[1], detail))
				case corev1.PodSucceeded:
					readyKeys[pKey] = struct{}{}
				case corev1.PodRunning:
					if !requireReady || schema.HasPodConditionTrue(pod.Status.Conditions, corev1.PodReady) {
						readyKeys[pKey] = struct{}{}
					}
				}
			}

			if len(failedPods) > 0 {
				sort.Strings(failedPods)
				sample := failedPods
				if len(sample) > 5 {
					sample = sample[:5]
				}
				return fmt.Errorf(
					"%d/%d initial pod(s) entered Failed phase on KWOK nodes while waiting for startup (%s)",
					len(failedPods), len(target), strings.Join(sample, ", "),
				)
			}

			var missingPods []string
			for k := range target {
				if present[k] {
					seen[k] = true
					missingPolls[k] = 0
					continue
				}
				missingPolls[k]++
				if seen[k] || missingPolls[k] >= 2 {
					missingPods = append(missingPods, fmt.Sprintf("%s/%s", k[0], k[1]))
				}
			}
			if len(missingPods) > 0 {
				sort.Strings(missingPods)
				sample := missingPods
				ellipsis := ""
				if len(sample) > 5 {
					sample = sample[:5]
					ellipsis = "..."
				}
				return fmt.Errorf(
					"%d/%d initial pod(s) are missing from the cluster while waiting for startup (possible Kueue eviction or pod deletion): %s%s",
					len(missingPods), len(target), strings.Join(sample, ", "), ellipsis,
				)
			}

			lastReady = readyKeys
			if isSubsetPair(target, readyKeys) {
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

	stateDesc := "Running phase"
	if requireReady {
		stateDesc = "Running and Ready"
	}
	var remaining []string
	for k := range target {
		if _, ok := lastReady[k]; !ok {
			remaining = append(remaining, fmt.Sprintf("%s/%s", k[0], k[1]))
		}
	}
	sort.Strings(remaining)
	sample := remaining
	ellipsis := ""
	if len(sample) > 5 {
		sample = sample[:5]
		ellipsis = "..."
	}
	return fmt.Errorf(
		"timed out waiting for %d/%d initial pod(s) to reach %s on KWOK nodes (%s%s)",
		len(remaining), len(target), stateDesc, strings.Join(sample, ", "), ellipsis,
	)
}

// ApplyPreAdmittedWorkload SSA-applies a Kueue Workload object and immediately
// Server-Side Applies its /status subresource under fieldManager "kueue-admission".
func (c *ChamberClient) ApplyPreAdmittedWorkload(ctx context.Context, wl *kueuev1beta2.Workload, status kueuev1beta2.WorkloadStatus) error {
	if wl == nil {
		return errors.New("workload must not be nil")
	}
	apiVersion := strings.TrimSpace(wl.APIVersion)
	if apiVersion == "" {
		apiVersion = kueuev1beta2.SchemeGroupVersion.String()
	}
	kind := strings.TrimSpace(wl.Kind)
	if kind == "" {
		kind = "Workload"
	}
	wlToApply := wl
	if wl.APIVersion != apiVersion || wl.Kind != kind {
		wlCopy := *wl
		wlCopy.APIVersion = apiVersion
		wlCopy.Kind = kind
		wlToApply = &wlCopy
	}
	if err := c.SSAApply(ctx, wlToApply, ""); err != nil {
		return err
	}
	ns := strings.TrimSpace(wl.Namespace)
	if ns == "" {
		ns = c.WorkloadNamespace()
	}
	name := strings.TrimSpace(wl.Name)
	statusObj := &kueuev1beta2.Workload{
		TypeMeta: metav1.TypeMeta{
			APIVersion: apiVersion,
			Kind:       "Workload",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: ns,
		},
		Status: status,
	}
	return c.SSAPatchStatus(ctx, statusObj, kueueAdmissionManager)
}

// ApplyPreAdmittedWorkloadsParallel concurrently applies multiple pre-admitted Kueue Workloads and their /status.
func (c *ChamberClient) ApplyPreAdmittedWorkloadsParallel(ctx context.Context, items []PreAdmittedWorkload, maxWorkers int) error {
	if len(items) == 0 {
		return nil
	}
	limit := maxWorkers
	if limit <= 0 {
		limit = defaultChamberParallelWorkers
	}
	return schema.RunBounded(ctx, items, limit, func(ctx context.Context, it PreAdmittedWorkload) error {
		return c.ApplyPreAdmittedWorkload(ctx, it.Workload, it.Status)
	})
}

func isSubset(sub, sup map[string]struct{}) bool {
	for k := range sub {
		if _, ok := sup[k]; !ok {
			return false
		}
	}
	return true
}

func isSubsetPair(sub, sup map[[2]string]struct{}) bool {
	for k := range sub {
		if _, ok := sup[k]; !ok {
			return false
		}
	}
	return true
}

func sortedPairKeysMap[V any](m map[[2]string]V) [][2]string {
	out := make([][2]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i][0] != out[j][0] {
			return out[i][0] < out[j][0]
		}
		return out[i][1] < out[j][1]
	})
	return out
}
