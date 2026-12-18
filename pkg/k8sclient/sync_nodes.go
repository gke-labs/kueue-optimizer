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
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// NodeSystemInfoPatch mirrors corev1.NodeSystemInfo's string fields with omitempty tags
// so RFC 7396 JSON merge-patches never emit empty strings that clobber live Node fields.
type NodeSystemInfoPatch struct {
	MachineID               string `json:"machineID,omitempty"`
	SystemUUID              string `json:"systemUUID,omitempty"`
	BootID                  string `json:"bootID,omitempty"`
	KernelVersion           string `json:"kernelVersion,omitempty"`
	OSImage                 string `json:"osImage,omitempty"`
	ContainerRuntimeVersion string `json:"containerRuntimeVersion,omitempty"`
	KubeletVersion          string `json:"kubeletVersion,omitempty"`
	KubeProxyVersion        string `json:"kubeProxyVersion,omitempty"`
	OperatingSystem         string `json:"operatingSystem,omitempty"`
	Architecture            string `json:"architecture,omitempty"`
}

// NewNodeSystemInfoPatch converts info into a NodeSystemInfoPatch, returning nil when all
// 10 string fields are empty so callers using json:"nodeInfo,omitempty" omit nodeInfo entirely.
func NewNodeSystemInfoPatch(info corev1.NodeSystemInfo) *NodeSystemInfoPatch {
	p := NodeSystemInfoPatch{
		MachineID:               info.MachineID,
		SystemUUID:              info.SystemUUID,
		BootID:                  info.BootID,
		KernelVersion:           info.KernelVersion,
		OSImage:                 info.OSImage,
		ContainerRuntimeVersion: info.ContainerRuntimeVersion,
		KubeletVersion:          info.KubeletVersion,
		KubeProxyVersion:        info.KubeProxyVersion,
		OperatingSystem:         info.OperatingSystem,
		Architecture:            info.Architecture,
	}
	if p == (NodeSystemInfoPatch{}) {
		return nil
	}
	return &p
}

type nodeStatusMergePatchBody struct {
	Allocatable map[corev1.ResourceName]*resource.Quantity `json:"allocatable"`
	Capacity    map[corev1.ResourceName]*resource.Quantity `json:"capacity"`
	NodeInfo    *NodeSystemInfoPatch                       `json:"nodeInfo,omitempty"`
	Phase       corev1.NodePhase                           `json:"phase"`
	Conditions  []corev1.NodeCondition                     `json:"conditions"`
}

type nodeStatusMergePatch struct {
	Status nodeStatusMergePatchBody `json:"status"`
}

// SyncKWOKNodes applies simulated KWOK nodes concurrently, preserves immutable podCIDR/podCIDRs,
// stamps t0-NotReady nodes with taint + Ready=False status, optionally removes stale KWOK nodes,
// waits until readiness matches, and reconciles differing/stale allocatable and capacity keys.
func (c *ChamberClient) SyncKWOKNodes(
	ctx context.Context,
	nodes []*corev1.Node,
	removeStale bool,
	timeout time.Duration,
) error {
	if timeout <= 0 {
		timeout = 180 * time.Second
	}
	baseCtx := ensureContext(ctx)

	existingList, err := c.clientset.CoreV1().Nodes().List(baseCtx, metav1.ListOptions{})
	if err != nil {
		return fmt.Errorf("list existing KWOK nodes before sync: %w", err)
	}
	existingByName := make(map[string]*corev1.Node, len(existingList.Items))
	for i := range existingList.Items {
		if name := existingList.Items[i].Name; name != "" {
			existingByName[name] = &existingList.Items[i]
		}
	}

	nodesByName := make(map[string]*corev1.Node, len(nodes))
	unhealthyT0 := make(map[string]struct{})
	prepared := make([]*corev1.Node, 0, len(nodes))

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
	if err := ApplySliceParallel(baseCtx, c, prepared, defaultChamberParallelWorkers, ""); err != nil {
		return err
	}

	// Immediately stamp Ready=False + full allocatable/capacity onto t0-NotReady nodes.
	if len(unhealthyT0) > 0 {
		now := metav1.NewTime(time.Now().UTC().Truncate(time.Second))
		sortedUnhealthy := schema.SortedKeys(unhealthyT0)
		errStamp := schema.RunBounded(baseCtx, sortedUnhealthy, defaultChamberParallelWorkers, func(patchCtx context.Context, uName string) error {
			statusPatch := buildT0NotReadyStatusPatch(nodesByName[uName], existingByName[uName], now)
			nodePath, pErr := buildAPIPath(NodesV1GVR, false, "", uName, "")
			if pErr != nil {
				return pErr
			}
			statusPath := nodePath + "/status"
			payload, mErr := json.Marshal(statusPatch)
			if mErr != nil {
				return fmt.Errorf("marshal status merge patch %s: %w", statusPath, mErr)
			}
			_, err := c.clientset.CoreV1().Nodes().Patch(patchCtx, uName, types.MergePatchType, payload, metav1.PatchOptions{}, "status")
			return c.wrapDynamicError("MERGE PATCH", statusPath, err, statusPatch)
		})
		if errStamp != nil {
			return errStamp
		}
	}

	type statusPatchTask struct {
		node       *corev1.Node
		staleAlloc []string
		staleCap   []string
	}

	staleDeleted := !removeStale
	deadline := time.Now().Add(timeout)
	step := c.effectivePollInterval(500 * time.Millisecond)
	var needsStatusPatch []statusPatchTask
	synced := false

	for {
		reqCtx, cancel, ok := pollRequestContext(baseCtx, deadline)
		if !ok {
			if baseCtx.Err() != nil {
				return baseCtx.Err()
			}
			break
		}
		list, err := c.clientset.CoreV1().Nodes().List(reqCtx, metav1.ListOptions{})
		cancel()
		if err == nil {
			if !staleDeleted {
				staleNames := findStaleKWOKNodes(list.Items, nodesByName)
				if len(staleNames) > 0 {
					rem := time.Until(deadline)
					if rem <= 0 {
						if baseCtx.Err() != nil {
							return baseCtx.Err()
						}
						break
					}
					delBatchCtx, delBatchCancel := context.WithDeadline(baseCtx, deadline)
					errDel := schema.RunBounded(delBatchCtx, staleNames, defaultChamberParallelWorkers, func(delCtx context.Context, name string) error {
						dErr := c.clientset.CoreV1().Nodes().Delete(delCtx, name, metav1.DeleteOptions{})
						if apierrors.IsNotFound(dErr) {
							return nil
						}
						nodePath, _ := buildAPIPath(NodesV1GVR, false, "", name, "")
						return c.wrapDynamicError("DELETE", nodePath, dErr, nil)
					})
					delBatchCancel()
					if errDel != nil {
						if baseCtx.Err() != nil {
							return baseCtx.Err()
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

			for i := range list.Items {
				item := &list.Items[i]
				targetNode, tracked := nodesByName[item.Name]
				if !tracked {
					continue
				}
				staleAlloc, staleCap, differs := diffNodeResourceStatus(item, targetNode)
				if _, isUnhealthy := unhealthyT0[item.Name]; isUnhealthy {
					if schema.HasNodeConditionStatus(item.Status.Conditions, corev1.NodeReady, corev1.ConditionFalse) {
						presentUnhealthy++
						if differs {
							needsStatusPatch = append(needsStatusPatch, statusPatchTask{targetNode, staleAlloc, staleCap})
						}
					}
				} else if schema.HasNodeConditionStatus(item.Status.Conditions, corev1.NodeReady, corev1.ConditionTrue) {
					readyHealthy++
					if differs {
						needsStatusPatch = append(needsStatusPatch, statusPatchTask{targetNode, staleAlloc, staleCap})
					}
				}
			}

			if readyHealthy >= healthyCountTarget && presentUnhealthy >= len(unhealthyT0) {
				synced = true
				break
			}
		}

		done, sleepErr := sleepPollStep(baseCtx, step, deadline)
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
		return schema.RunBounded(baseCtx, needsStatusPatch, defaultChamberParallelWorkers, func(patchCtx context.Context, t statusPatchTask) error {
			return c.SSAApplyNodeStatus(patchCtx, t.node, t.staleAlloc, t.staleCap)
		})
	}
	return nil
}

func prepareKWOKNodeForSync(
	rawNode *corev1.Node,
	existingByName map[string]*corev1.Node,
) (prepared *corev1.Node, name string, isUnhealthy bool, err error) {
	if rawNode == nil {
		return nil, "", false, errors.New("KWOK node manifest must not be nil")
	}
	nname := strings.TrimSpace(rawNode.Name)
	if nname == "" {
		return nil, "", false, errors.New("KWOK node manifest missing metadata.name")
	}
	nd := rawNode.DeepCopy()
	if nd.APIVersion == "" {
		nd.APIVersion = corev1.SchemeGroupVersion.String()
	}
	if nd.Kind == "" {
		nd.Kind = "Node"
	}

	if exNode, exists := existingByName[nname]; exists {
		if exNode.Spec.PodCIDR != "" || len(exNode.Spec.PodCIDRs) > 0 {
			nd.Spec.PodCIDR = exNode.Spec.PodCIDR
			nd.Spec.PodCIDRs = slices.Clone(exNode.Spec.PodCIDRs)
		}
	}

	if strings.EqualFold(nd.Annotations[nodeFailedAnnotationKey], "true") {
		isUnhealthy = true
		hasNotReadyTaint := false
		for _, t := range nd.Spec.Taints {
			if t.Key == corev1.TaintNodeNotReady {
				hasNotReadyTaint = true
				break
			}
		}
		if !hasNotReadyTaint {
			nd.Spec.Taints = append(nd.Spec.Taints, corev1.Taint{
				Key:    corev1.TaintNodeNotReady,
				Effect: corev1.TaintEffectNoSchedule,
			})
		}
	}

	return nd, nname, isUnhealthy, nil
}

func buildResourceMergePatch(expected, actual corev1.ResourceList) map[corev1.ResourceName]*resource.Quantity {
	stale := staleResourceKeys(actual, expected)
	patch := make(map[corev1.ResourceName]*resource.Quantity, len(expected)+len(stale))
	for k, qty := range expected {
		qCopy := qty.DeepCopy()
		patch[k] = &qCopy
	}
	for _, sk := range stale {
		patch[corev1.ResourceName(sk)] = nil
	}
	return patch
}

func buildT0NotReadyStatusPatch(targetNode, existingNode *corev1.Node, now metav1.Time) nodeStatusMergePatch {
	expAlloc := targetNode.Status.Allocatable
	expCap := targetNode.Status.Capacity
	if len(expCap) == 0 {
		expCap = expAlloc
	}
	var exAlloc, exCap corev1.ResourceList
	if existingNode != nil {
		exAlloc = existingNode.Status.Allocatable
		exCap = existingNode.Status.Capacity
	}
	return nodeStatusMergePatch{
		Status: nodeStatusMergePatchBody{
			Allocatable: buildResourceMergePatch(expAlloc, exAlloc),
			Capacity:    buildResourceMergePatch(expCap, exCap),
			NodeInfo:    NewNodeSystemInfoPatch(targetNode.Status.NodeInfo),
			Phase:       corev1.NodeRunning,
			Conditions: []corev1.NodeCondition{
				{
					Type:               corev1.NodeReady,
					Status:             corev1.ConditionFalse,
					Reason:             "KubeletNotReady",
					Message:            "Node was NotReady at scenario start (t0)",
					LastHeartbeatTime:  now,
					LastTransitionTime: now,
				},
			},
		},
	}
}

func findStaleKWOKNodes(items []corev1.Node, keepByName map[string]*corev1.Node) []string {
	var staleNames []string
	for i := range items {
		item := &items[i]
		if item.Name == "" {
			continue
		}
		if _, keep := keepByName[item.Name]; keep {
			continue
		}
		if item.Labels["type"] == "kwok" || item.Annotations[kwokNodeAnnotationKey] == "fake" {
			staleNames = append(staleNames, item.Name)
		}
	}
	return staleNames
}

func diffNodeResourceStatus(actualNode, targetNode *corev1.Node) (staleAlloc, staleCap []string, differs bool) {
	expectedAlloc := targetNode.Status.Allocatable
	expectedCap := targetNode.Status.Capacity
	if len(expectedCap) == 0 {
		expectedCap = expectedAlloc
	}
	actualAlloc := actualNode.Status.Allocatable
	actualCap := actualNode.Status.Capacity

	staleAlloc = staleResourceKeys(actualAlloc, expectedAlloc)
	if len(actualCap) > 0 {
		staleCap = staleResourceKeys(actualCap, expectedCap)
	}
	differs = len(staleAlloc) > 0 ||
		len(staleCap) > 0 ||
		resourceValuesDiffer(actualAlloc, expectedAlloc) ||
		(len(expectedCap) > 0 && resourceValuesDiffer(actualCap, expectedCap))
	return staleAlloc, staleCap, differs
}

func staleResourceKeys(actual, expected corev1.ResourceList) []string {
	var stale []string
	for k := range actual {
		if k == corev1.ResourceEphemeralStorage {
			continue
		}
		if _, ok := expected[k]; !ok {
			stale = append(stale, string(k))
		}
	}
	sort.Strings(stale)
	return stale
}

func resourceValuesDiffer(actual, expected corev1.ResourceList) bool {
	for k, eq := range expected {
		aq, ok := actual[k]
		if !ok || aq.Cmp(eq) != 0 {
			return true
		}
	}
	return false
}
