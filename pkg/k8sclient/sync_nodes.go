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
	"time"

	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// SyncKWOKNodes applies simulated KWOK nodes concurrently, preserves immutable podCIDR/podCIDRs,
// stamps t0-NotReady nodes with taint + Ready=False status, optionally removes stale KWOK nodes,
// waits until readiness matches, and reconciles differing/stale allocatable and capacity keys.
func (c *ChamberClient) SyncKWOKNodes(
	ctx context.Context,
	nodes []map[string]any,
	removeStale bool,
	timeout time.Duration,
) error {
	if timeout <= 0 {
		timeout = 180 * time.Second
	}

	existingByName := make(map[string]map[string]any)
	existingItems, err := c.ListItems(ctx, "/api/v1/nodes", DefaultRequestOptions())
	if err != nil {
		return fmt.Errorf("list existing KWOK nodes before sync: %w", err)
	}
	for _, item := range existingItems {
		if name := schema.MetaName(item); name != "" {
			existingByName[name] = item
		}
	}

	nodesByName := make(map[string]map[string]any, len(nodes))
	unhealthyT0 := make(map[string]struct{})
	prepared := make([]map[string]any, 0, len(nodes))

	for _, rawNode := range nodes {
		nd, nname, isUnhealthy, err := prepareKWOKNodeForSync(rawNode, existingByName)
		if err != nil {
			return err
		}
		if isUnhealthy {
			unhealthyT0[nname] = struct{}{}
		}
		nodesByName[nname] = nd
		prepared = append(prepared, nd)
	}

	healthyCountTarget := len(nodesByName) - len(unhealthyT0)
	if err := c.ApplyManifestsParallel(ctx, prepared, defaultChamberParallelWorkers, ""); err != nil {
		return err
	}

	// Immediately stamp Ready=False + full allocatable/capacity onto t0-NotReady nodes.
	if len(unhealthyT0) > 0 {
		nowISO := time.Now().UTC().Format(time.RFC3339)
		sortedUnhealthy := schema.SortedKeys(unhealthyT0)
		errStamp := schema.RunBounded(ctx, sortedUnhealthy, defaultChamberParallelWorkers, func(ctx context.Context, uName string) error {
			statusPatch := buildT0NotReadyStatusPatch(nodesByName[uName], existingByName[uName], nowISO)
			return c.MergePatchStatus(ctx, "v1", "Node", "", uName, statusPatch)
		})
		if errStamp != nil {
			return errStamp
		}
	}

	type statusPatchTask struct {
		node       map[string]any
		staleAlloc []string
		staleCap   []string
	}

	staleDeleted := !removeStale
	deadline := time.Now().Add(timeout)
	step := c.effectivePollInterval(500 * time.Millisecond)
	var needsStatusPatch []statusPatchTask
	synced := false

	for {
		reqCtx, cancel, opts, ok := pollRequestContextAndOpts(ctx, deadline)
		if !ok {
			if ctx != nil && ctx.Err() != nil {
				return ctx.Err()
			}
			break
		}
		items, err := c.ListItems(reqCtx, "/api/v1/nodes", opts)
		if err == nil {
			if !staleDeleted {
				staleNames := findStaleKWOKNodes(items, nodesByName)
				if len(staleNames) > 0 {
					errDel := schema.RunBounded(reqCtx, staleNames, defaultChamberParallelWorkers, func(delCtx context.Context, name string) error {
						return c.DeleteObj(delCtx, "v1", "Node", "", name, true)
					})
					if errDel != nil {
						cancel()
						if ctx != nil && ctx.Err() != nil {
							return ctx.Err()
						}
						if errors.Is(errDel, context.DeadlineExceeded) && !time.Now().Before(deadline) {
							break
						}
						return errDel
					}
				}
				staleDeleted = true
			}

			readyHealthy := 0
			presentUnhealthy := 0
			needsStatusPatch = needsStatusPatch[:0]

			for _, item := range items {
				name := schema.MetaName(item)
				targetDoc, tracked := nodesByName[name]
				if !tracked {
					continue
				}
				staleAlloc, staleCap, differs := diffNodeResourceStatus(item, targetDoc)
				if _, isUnhealthy := unhealthyT0[name]; isUnhealthy {
					if schema.HasConditionStatus(item, "Ready", "False") {
						presentUnhealthy++
						if differs {
							needsStatusPatch = append(needsStatusPatch, statusPatchTask{targetDoc, staleAlloc, staleCap})
						}
					}
				} else if schema.HasConditionTrue(item, "Ready") {
					readyHealthy++
					if differs {
						needsStatusPatch = append(needsStatusPatch, statusPatchTask{targetDoc, staleAlloc, staleCap})
					}
				}
			}

			if readyHealthy >= healthyCountTarget && presentUnhealthy >= len(unhealthyT0) {
				cancel()
				synced = true
				break
			}
		}
		cancel()

		done, sleepErr := sleepPollStep(ctx, step, deadline)
		if sleepErr != nil {
			return sleepErr
		}
		if done {
			break
		}
	}

	if !synced {
		return fmt.Errorf(
			"timed out waiting for %d healthy KWOK node(s) to become Ready (and %d t0-NotReady node(s) to sync)",
			healthyCountTarget, len(unhealthyT0),
		)
	}

	if len(needsStatusPatch) > 0 {
		return schema.RunBounded(ctx, needsStatusPatch, defaultChamberParallelWorkers, func(ctx context.Context, t statusPatchTask) error {
			return c.SSAApplyNodeStatus(ctx, t.node, t.staleAlloc, t.staleCap)
		})
	}
	return nil
}

func prepareKWOKNodeForSync(
	rawNode map[string]any,
	existingByName map[string]map[string]any,
) (prepared map[string]any, name string, isUnhealthy bool, err error) {
	nd := maps.Clone(rawNode)
	origMeta, _ := rawNode["metadata"].(map[string]any)
	meta := maps.Clone(origMeta)
	if meta == nil {
		meta = map[string]any{}
	}
	nd["metadata"] = meta
	nname := strings.TrimSpace(schema.AsString(meta["name"]))
	if nname == "" {
		return nil, "", false, errors.New("KWOK node manifest missing metadata.name")
	}
	anns, _ := meta["annotations"].(map[string]any)

	var specBlk map[string]any
	if rawSpec, ok := rawNode["spec"].(map[string]any); ok && rawSpec != nil {
		specBlk = maps.Clone(rawSpec)
	}

	if exNode, exists := existingByName[nname]; exists {
		exSpec := schema.AsMap(exNode["spec"])
		exCIDR := schema.AsString(exSpec["podCIDR"])
		exCIDRs := schema.AsSlice(exSpec["podCIDRs"])
		if exCIDR != "" || len(exCIDRs) > 0 {
			if specBlk == nil {
				specBlk = map[string]any{}
			}
			if exCIDR != "" {
				specBlk["podCIDR"] = exCIDR
			} else {
				delete(specBlk, "podCIDR")
			}
			if len(exCIDRs) > 0 {
				cp := make([]any, len(exCIDRs))
				copy(cp, exCIDRs)
				specBlk["podCIDRs"] = cp
			} else {
				delete(specBlk, "podCIDRs")
			}
		}
	}

	if strings.EqualFold(schema.AnyToString(anns[nodeFailedAnnotationKey]), "true") {
		isUnhealthy = true
		if specBlk == nil {
			specBlk = map[string]any{}
		}
		existingTaints := schema.AsSlice(specBlk["taints"])
		taints := make([]any, len(existingTaints))
		copy(taints, existingTaints)
		hasNotReadyTaint := false
		for _, rawT := range taints {
			if tm, ok := rawT.(map[string]any); ok && schema.AsString(tm["key"]) == "node.kubernetes.io/not-ready" {
				hasNotReadyTaint = true
				break
			}
		}
		if !hasNotReadyTaint {
			taints = append(taints, map[string]any{
				"key":    "node.kubernetes.io/not-ready",
				"effect": "NoSchedule",
			})
		}
		specBlk["taints"] = taints
	}

	if specBlk != nil {
		if len(specBlk) > 0 {
			nd["spec"] = specBlk
		} else {
			delete(nd, "spec")
		}
	}
	return nd, nname, isUnhealthy, nil
}

func buildT0NotReadyStatusPatch(uDoc, exNode map[string]any, nowISO string) map[string]any {
	uSt := schema.AsMap(uDoc["status"])
	expAlloc := cloneMapOrEmpty(uSt["allocatable"])
	expCap := cloneMapOrEmpty(uSt["capacity"])
	if len(expCap) == 0 {
		expCap = maps.Clone(expAlloc)
	}
	exSt := schema.AsMap(exNode["status"])
	allocPatch := maps.Clone(expAlloc)
	for _, sk := range staleResourceKeys(schema.AsMap(exSt["allocatable"]), expAlloc) {
		allocPatch[sk] = nil
	}
	capPatch := maps.Clone(expCap)
	for _, sk := range staleResourceKeys(schema.AsMap(exSt["capacity"]), expCap) {
		capPatch[sk] = nil
	}
	return map[string]any{
		"status": map[string]any{
			"allocatable": allocPatch,
			"capacity":    capPatch,
			"nodeInfo":    cloneMapOrEmpty(uSt["nodeInfo"]),
			"phase":       "Running",
			"conditions": []any{
				map[string]any{
					"type":               "Ready",
					"status":             "False",
					"reason":             "KubeletNotReady",
					"message":            "Node was NotReady at scenario start (t0)",
					"lastHeartbeatTime":  nowISO,
					"lastTransitionTime": nowISO,
				},
			},
		},
	}
}

func findStaleKWOKNodes(items []map[string]any, keepByName map[string]map[string]any) []string {
	var staleNames []string
	for _, item := range items {
		name := schema.MetaName(item)
		if _, keep := keepByName[name]; keep || name == "" {
			continue
		}
		lbls := schema.MetaLabels(item)
		anns := schema.MetaAnnotations(item)
		if schema.AsString(lbls["type"]) == "kwok" || schema.AsString(anns[kwokNodeAnnotationKey]) == "fake" {
			staleNames = append(staleNames, name)
		}
	}
	return staleNames
}

func diffNodeResourceStatus(actualItem, targetDoc map[string]any) (staleAlloc, staleCap []string, differs bool) {
	actualSt := schema.AsMap(actualItem["status"])
	expectedSt := schema.AsMap(targetDoc["status"])
	expectedAlloc := schema.AsMap(expectedSt["allocatable"])
	expectedCap := schema.AsMap(expectedSt["capacity"])
	if len(expectedCap) == 0 {
		expectedCap = expectedAlloc
	}
	actualAlloc := schema.AsMap(actualSt["allocatable"])
	actualCap := schema.AsMap(actualSt["capacity"])

	staleAlloc = staleResourceKeys(actualAlloc, expectedAlloc)
	if len(actualCap) > 0 {
		staleCap = staleResourceKeys(actualCap, expectedCap)
	}
	differs = len(staleAlloc) > 0 ||
		len(staleCap) > 0 ||
		resourceValuesDiffer(actualAlloc, expectedAlloc) ||
		(len(actualCap) > 0 && resourceValuesDiffer(actualCap, expectedCap))
	return staleAlloc, staleCap, differs
}

func staleResourceKeys(actual, expected map[string]any) []string {
	var stale []string
	for k := range actual {
		if k == "ephemeral-storage" {
			continue
		}
		if _, ok := expected[k]; !ok {
			stale = append(stale, k)
		}
	}
	sort.Strings(stale)
	return stale
}

func resourceValuesDiffer(actual, expected map[string]any) bool {
	for k, expVal := range expected {
		if !resourceQuantitiesEqual(actual[k], expVal) {
			return true
		}
	}
	return false
}

func resourceQuantitiesEqual(actualVal, expectedVal any) bool {
	if actualVal == nil && expectedVal == nil {
		return true
	}
	if actualVal == nil || expectedVal == nil {
		return false
	}
	actualStr := strings.TrimSpace(schema.AnyToString(actualVal))
	expectedStr := strings.TrimSpace(schema.AnyToString(expectedVal))
	if actualStr == expectedStr {
		return true
	}
	aq, aErr := resource.ParseQuantity(actualStr)
	eq, eErr := resource.ParseQuantity(expectedStr)
	if aErr == nil && eErr == nil {
		return aq.Cmp(eq) == 0
	}
	return false
}
