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
	"maps"
	"sort"
	"strings"
	"sync"
	"time"
)

// PreAdmittedWorkload pairs a Kueue Workload object manifest with its /status payload.
type PreAdmittedWorkload struct {
	Workload map[string]any
	Status   map[string]any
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
			ns = "default"
		}
		target[[2]string{ns, k[1]}] = struct{}{}
		uniqueNS[ns] = struct{}{}
	}

	podsPath := "/api/v1/pods"
	if len(uniqueNS) == 1 {
		for ns := range uniqueNS {
			podsPath = fmt.Sprintf("/api/v1/namespaces/%s/pods", ns)
		}
	}

	deadline := time.Now().Add(timeout)
	step := c.effectivePollInterval(250 * time.Millisecond)
	lastReady := make(map[[2]string]struct{})

	for {
		items, err := c.ListItems(ctx, podsPath, DefaultRequestOptions())
		if err == nil {
			readyKeys := make(map[[2]string]struct{}, len(target))
			var failedPods []string
			for _, it := range items {
				meta, _ := it["metadata"].(map[string]any)
				ns := stringFromAny(meta["namespace"])
				if ns == "" {
					ns = "default"
				}
				pKey := [2]string{ns, stringFromAny(meta["name"])}
				if _, wanted := target[pKey]; !wanted {
					continue
				}
				st := mapOrNil(it["status"])
				phase := stringFromAny(st["phase"])
				switch phase {
				case "Failed":
					reason := stringFromAny(st["reason"])
					msg := stringFromAny(st["message"])
					detail := ""
					if reason != "" || msg != "" {
						detail = fmt.Sprintf(" (%s: %s)", reason, msg)
					}
					failedPods = append(failedPods, fmt.Sprintf("%s/%s%s", pKey[0], pKey[1], detail))
				case "Succeeded":
					readyKeys[pKey] = struct{}{}
				case "Running":
					if !requireReady || hasConditionStatus(it, "Ready", "True") {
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

			lastReady = readyKeys
			if isSubsetPair(target, readyKeys) {
				return nil
			}
		}

		if time.Now().After(deadline) {
			break
		}
		if err := sleepWithContext(ctx, step); err != nil {
			return err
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
func (c *ChamberClient) ApplyPreAdmittedWorkload(ctx context.Context, wlDoc, statusObj map[string]any) error {
	if err := c.SSAApplyDoc(ctx, wlDoc, ""); err != nil {
		return err
	}
	meta, _ := wlDoc["metadata"].(map[string]any)
	ns := strings.TrimSpace(stringFromAny(meta["namespace"]))
	if ns == "" {
		ns = c.WorkloadNamespace()
	}
	name := strings.TrimSpace(stringFromAny(meta["name"]))
	apiVersion := strings.TrimSpace(stringFromAny(wlDoc["apiVersion"]))
	if apiVersion == "" {
		apiVersion = "kueue.x-k8s.io/v1beta2"
	}
	ssaStatusDoc := map[string]any{
		"apiVersion": apiVersion,
		"kind":       "Workload",
		"metadata": map[string]any{
			"name":      name,
			"namespace": ns,
		},
		"status": statusObj,
	}
	return c.SSAPatchStatus(ctx, ssaStatusDoc, kueueAdmissionManager)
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
	return runBounded(ctx, items, limit, func(it PreAdmittedWorkload) error {
		return c.ApplyPreAdmittedWorkload(ctx, it.Workload, it.Status)
	})
}

func mapOrNil(v any) map[string]any {
	m, _ := v.(map[string]any)
	return m
}

func cloneMapOrEmpty(v any) map[string]any {
	if m, ok := v.(map[string]any); ok && m != nil {
		return maps.Clone(m)
	}
	return map[string]any{}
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

func sortedMapKeys(m map[string]struct{}) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func sortedPairKeys(m map[[2]string]struct{}) [][2]string {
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

func runBounded[T any](ctx context.Context, items []T, maxWorkers int, fn func(T) error) error {
	if len(items) == 0 {
		return nil
	}
	if maxWorkers <= 1 || len(items) == 1 {
		var errs []error
		for _, item := range items {
			if err := ctx.Err(); err != nil {
				errs = append(errs, err)
				break
			}
			if err := fn(item); err != nil {
				errs = append(errs, err)
			}
		}
		return errors.Join(errs...)
	}
	workers := maxWorkers
	if workers > len(items) {
		workers = len(items)
	}
	ch := make(chan T, len(items))
	for _, item := range items {
		ch <- item
	}
	close(ch)

	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		errs []error
	)
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for item := range ch {
				if err := ctx.Err(); err != nil {
					mu.Lock()
					errs = append(errs, err)
					mu.Unlock()
					return
				}
				if err := fn(item); err != nil {
					mu.Lock()
					errs = append(errs, err)
					mu.Unlock()
				}
			}
		}()
	}
	wg.Wait()
	return errors.Join(errs...)
}
