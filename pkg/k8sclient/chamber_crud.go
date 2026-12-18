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
	"net/http"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	k8sschema "k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	corev1apply "k8s.io/client-go/applyconfigurations/core/v1"
	"k8s.io/client-go/dynamic"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func (c *ChamberClient) dynamicResourceClient(
	ctx context.Context,
	apiVersion, kind, ns, name string,
) (dynamic.ResourceInterface, string, error) {
	cleanName := strings.TrimSpace(name)
	if cleanName == "" {
		return nil, "", fmt.Errorf("resource name must be non-empty for kind %q", kind)
	}
	gvr, namespaced, _ := c.gvrResolver.Resolve(ctx, apiVersion, kind)
	path, err := BuildAPIPath(gvr, namespaced, ns, cleanName, c.WorkloadNamespace())
	if err != nil {
		return nil, "", err
	}
	if !namespaced {
		return c.dynamic.Resource(gvr), path, nil
	}
	effNS := strings.TrimSpace(ns)
	if effNS == "" {
		effNS = c.WorkloadNamespace()
	}
	return c.dynamic.Resource(gvr).Namespace(effNS), path, nil
}

func (c *ChamberClient) wrapDynamicError(op, path string, err error, obj any) error {
	if err == nil {
		return nil
	}
	var statusErr *apierrors.StatusError
	if errors.As(err, &statusErr) {
		code := int(statusErr.Status().Code)
		if code == 0 {
			code = http.StatusInternalServerError
		}
		rawBody, _ := json.Marshal(statusErr.Status())
		return &APIError{
			Operation:  op,
			Path:       path,
			StatusCode: code,
			RawBody:    rawBody,
			Message:    FormatAPIError(op, path, code, rawBody, obj, nil),
			Err:        err,
		}
	}
	if obj != nil {
		return fmt.Errorf("%s %s failed: %w\n\n--- Object YAML that caused the issue (%s %s) ---\n%s\n---",
			op, path, err, op, path, formatRedactedObjAsYAML(RedactObjForLogging(obj, path, false)))
	}
	return fmt.Errorf("%s %s failed: %w", op, path, err)
}

func (c *ChamberClient) withDefaultTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	if _, hasDeadline := ctx.Deadline(); hasDeadline {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, defaultChamberRequestTimeout)
}

// SSAApply Server-Side Applies a single Kubernetes runtime.Object via client-go dynamic.Interface.
func (c *ChamberClient) SSAApply(ctx context.Context, obj runtime.Object, fieldManager string) error {
	u, err := schema.ObjectToUnstructuredForSSA(obj, false)
	if err != nil {
		return err
	}
	if u == nil || u.Object == nil {
		return errors.New("manifest object must not be nil")
	}
	fm := strings.TrimSpace(fieldManager)
	if fm == "" {
		fm = defaultChamberFieldManager
	}
	name := strings.TrimSpace(u.GetName())
	resClient, path, err := c.dynamicResourceClient(ctx, u.GetAPIVersion(), u.GetKind(), u.GetNamespace(), name)
	if err != nil {
		return err
	}
	payload, err := json.Marshal(u.Object)
	if err != nil {
		return fmt.Errorf("marshal SSA document %s: %w", path, err)
	}
	reqCtx, cancel := c.withDefaultTimeout(ctx)
	defer cancel()
	_, err = resClient.Patch(reqCtx, name, types.ApplyPatchType, payload, metav1.PatchOptions{
		FieldManager: fm,
		Force:        ptr.To(true),
	})
	return c.wrapDynamicError("SSA PATCH", path, err, u)
}

// SSAPatchStatus Server-Side Applies the /status subresource of a Kubernetes runtime.Object
// via client-go dynamic.Interface. For typed Go structs, any zero-valued top-level spec field
// (such as kueuev1beta2.Workload.Spec, whose JSON tag omits omitempty) is stripped so /status
// SSA requests never emit empty spec payloads.
func (c *ChamberClient) SSAPatchStatus(ctx context.Context, obj runtime.Object, fieldManager string) error {
	u, err := schema.ObjectToUnstructuredForSSA(obj, true)
	if err != nil {
		return err
	}
	if u == nil || u.Object == nil {
		return errors.New("manifest object must not be nil")
	}
	if _, isUnstructured := obj.(*unstructured.Unstructured); !isUnstructured {
		delete(u.Object, "spec")
	}
	fm := strings.TrimSpace(fieldManager)
	if fm == "" {
		fm = defaultChamberFieldManager
	}
	name := strings.TrimSpace(u.GetName())
	resClient, basePath, err := c.dynamicResourceClient(ctx, u.GetAPIVersion(), u.GetKind(), u.GetNamespace(), name)
	if err != nil {
		return err
	}
	payload, err := json.Marshal(u.Object)
	if err != nil {
		return fmt.Errorf("marshal SSA status document %s/status: %w", basePath, err)
	}
	reqCtx, cancel := c.withDefaultTimeout(ctx)
	defer cancel()
	_, err = resClient.Patch(reqCtx, name, types.ApplyPatchType, payload, metav1.PatchOptions{
		FieldManager: fm,
		Force:        ptr.To(true),
	}, "status")
	return c.wrapDynamicError("SSA PATCH", basePath+"/status", err, u)
}

type nodeStatusNullPatchBody struct {
	Allocatable map[string]*string `json:"allocatable,omitempty"`
	Capacity    map[string]*string `json:"capacity,omitempty"`
}

type nodeStatusNullPatch struct {
	Status nodeStatusNullPatchBody `json:"status"`
}

// SSAApplyNodeStatus ensures a Node's .status.allocatable and .status.capacity match node,
// first clearing any stale resource keys via RFC 7396 JSON merge-patch.
func (c *ChamberClient) SSAApplyNodeStatus(
	ctx context.Context,
	node *corev1.Node,
	staleAllocKeys, staleCapKeys []string,
) error {
	if node == nil || strings.TrimSpace(node.Name) == "" {
		return errors.New("node metadata.name must be non-empty")
	}
	name := strings.TrimSpace(node.Name)
	nodePath, err := BuildAPIPath(NodesV1GVR, false, "", name, "")
	if err != nil {
		return err
	}
	statusPath := nodePath + "/status"

	var rmBody nodeStatusNullPatchBody
	for _, k := range staleAllocKeys {
		if k == "" {
			continue
		}
		if rmBody.Allocatable == nil {
			rmBody.Allocatable = make(map[string]*string, len(staleAllocKeys))
		}
		rmBody.Allocatable[k] = nil
	}
	for _, k := range staleCapKeys {
		if k == "" {
			continue
		}
		if rmBody.Capacity == nil {
			rmBody.Capacity = make(map[string]*string, len(staleCapKeys))
		}
		rmBody.Capacity[k] = nil
	}
	if len(rmBody.Allocatable) > 0 || len(rmBody.Capacity) > 0 {
		patch := nodeStatusNullPatch{Status: rmBody}
		payload, mErr := json.Marshal(patch)
		if mErr != nil {
			return fmt.Errorf("marshal status merge patch %s: %w", statusPath, mErr)
		}
		reqCtx, cancel := c.withDefaultTimeout(ctx)
		_, pErr := c.clientset.CoreV1().Nodes().Patch(reqCtx, name, types.MergePatchType, payload, metav1.PatchOptions{}, "status")
		cancel()
		if pErr != nil {
			return c.wrapDynamicError("MERGE PATCH", statusPath, pErr, patch)
		}
	}

	alloc := node.Status.Allocatable
	if alloc == nil {
		alloc = corev1.ResourceList{}
	}
	capList := node.Status.Capacity
	if capList == nil {
		capList = alloc
	}
	applyCfg := corev1apply.Node(name).WithStatus(
		corev1apply.NodeStatus().
			WithAllocatable(alloc).
			WithCapacity(capList),
	)
	reqCtx, cancel := c.withDefaultTimeout(ctx)
	defer cancel()
	_, err = c.clientset.CoreV1().Nodes().ApplyStatus(reqCtx, applyCfg, metav1.ApplyOptions{
		FieldManager: defaultChamberFieldManager,
		Force:        true,
	})
	return c.wrapDynamicError("SSA PATCH", statusPath, err, applyCfg)
}

// PatchObj applies a patch of patchType to the target Kubernetes object (or optional subresources)
// via client-go dynamic.Interface. If patch is a []byte it is sent verbatim; otherwise it is JSON-marshaled.
func (c *ChamberClient) PatchObj(
	ctx context.Context,
	apiVersion, kind, ns, name string,
	patchType types.PatchType,
	patch any,
	subresources ...string,
) error {
	resClient, basePath, err := c.dynamicResourceClient(ctx, apiVersion, kind, ns, name)
	if err != nil {
		return err
	}
	path := basePath
	for _, sr := range subresources {
		if sr != "" {
			path += "/" + sr
		}
	}
	var payload []byte
	if raw, ok := patch.([]byte); ok {
		payload = raw
	} else {
		payload, err = json.Marshal(patch)
		if err != nil {
			return fmt.Errorf("marshal patch %s: %w", path, err)
		}
	}
	reqCtx, cancel := c.withDefaultTimeout(ctx)
	defer cancel()
	_, err = resClient.Patch(reqCtx, strings.TrimSpace(name), patchType, payload, metav1.PatchOptions{}, subresources...)
	op := "PATCH"
	switch patchType {
	case types.MergePatchType:
		op = "MERGE PATCH"
	case types.ApplyPatchType:
		op = "SSA PATCH"
	}
	return c.wrapDynamicError(op, path, err, patch)
}

// MergePatchStatus applies a JSON merge-patch to the target object's /status subresource
// via client-go dynamic.Interface.
func (c *ChamberClient) MergePatchStatus(ctx context.Context, apiVersion, kind, ns, name string, patch any) error {
	return c.PatchObj(ctx, apiVersion, kind, ns, name, types.MergePatchType, patch, "status")
}

// GetUnstructured fetches a single Kubernetes object via client-go dynamic.Interface.
func (c *ChamberClient) GetUnstructured(ctx context.Context, apiVersion, kind, ns, name string) (*unstructured.Unstructured, error) {
	resClient, path, err := c.dynamicResourceClient(ctx, apiVersion, kind, ns, name)
	if err != nil {
		return nil, err
	}
	reqCtx, cancel := c.withDefaultTimeout(ctx)
	defer cancel()
	u, err := resClient.Get(reqCtx, strings.TrimSpace(name), metav1.GetOptions{})
	if err != nil {
		return nil, c.wrapDynamicError("GET", path, err, nil)
	}
	if u == nil {
		return &unstructured.Unstructured{}, nil
	}
	return u, nil
}

// ListUnstructured lists objects for gvr (scoped to namespace when non-empty) via client-go dynamic.Interface.
func (c *ChamberClient) ListUnstructured(
	ctx context.Context,
	gvr k8sschema.GroupVersionResource,
	namespace string,
	opts metav1.ListOptions,
) ([]*unstructured.Unstructured, error) {
	ns := strings.TrimSpace(namespace)
	var resClient dynamic.ResourceInterface = c.dynamic.Resource(gvr)
	if ns != "" {
		resClient = c.dynamic.Resource(gvr).Namespace(ns)
	}
	path := buildCollectionAPIPath(gvr, ns)
	reqCtx, cancel := c.withDefaultTimeout(ctx)
	defer cancel()
	list, err := resClient.List(reqCtx, opts)
	if err != nil {
		return nil, c.wrapDynamicError("GET", path, err, nil)
	}
	if list == nil || len(list.Items) == 0 {
		return []*unstructured.Unstructured{}, nil
	}
	out := make([]*unstructured.Unstructured, len(list.Items))
	for i := range list.Items {
		item := list.Items[i]
		out[i] = &item
	}
	return out, nil
}

// DeleteObj deletes a single Kubernetes object via client-go dynamic.Interface, optionally ignoring HTTP 404.
func (c *ChamberClient) DeleteObj(ctx context.Context, apiVersion, kind, ns, name string, ignoreNotFound bool) error {
	return c.DeleteObjWithOptions(ctx, apiVersion, kind, ns, name, metav1.DeleteOptions{}, ignoreNotFound)
}

// DeleteObjWithOptions deletes a single Kubernetes object with explicit DeleteOptions
// via client-go dynamic.Interface, optionally ignoring HTTP 404.
func (c *ChamberClient) DeleteObjWithOptions(
	ctx context.Context,
	apiVersion, kind, ns, name string,
	opts metav1.DeleteOptions,
	ignoreNotFound bool,
) error {
	resClient, path, err := c.dynamicResourceClient(ctx, apiVersion, kind, ns, name)
	if err != nil {
		return err
	}
	reqCtx, cancel := c.withDefaultTimeout(ctx)
	defer cancel()
	err = resClient.Delete(reqCtx, strings.TrimSpace(name), opts)
	if ignoreNotFound && apierrors.IsNotFound(err) {
		return nil
	}
	return c.wrapDynamicError("DELETE", path, err, nil)
}

// DeleteCollectionByGVR deletes all objects matching gvr (scoped to namespace when non-empty)
// via client-go dynamic.Interface, ignoring HTTP 404 and optionally requesting Background propagation.
func (c *ChamberClient) DeleteCollectionByGVR(
	ctx context.Context,
	gvr k8sschema.GroupVersionResource,
	namespace string,
	background bool,
) error {
	ns := strings.TrimSpace(namespace)
	var resClient dynamic.ResourceInterface = c.dynamic.Resource(gvr)
	if ns != "" {
		resClient = c.dynamic.Resource(gvr).Namespace(ns)
	}
	path := buildCollectionAPIPath(gvr, ns)
	var delOpts metav1.DeleteOptions
	if background {
		delOpts.PropagationPolicy = ptr.To(metav1.DeletePropagationBackground)
	}
	reqCtx, cancel := c.withDefaultTimeout(ctx)
	defer cancel()
	err := resClient.DeleteCollection(reqCtx, delOpts, metav1.ListOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	return c.wrapDynamicError("DELETE", path, err, nil)
}

// ApplyObjectsParallel Server-Side Applies objs concurrently using a bounded worker pool,
// failing fast on errors and capping joined error output.
func (c *ChamberClient) ApplyObjectsParallel(
	ctx context.Context,
	objs []runtime.Object,
	maxWorkers int,
	fieldManager string,
) error {
	if len(objs) == 0 {
		return nil
	}
	limit := maxWorkers
	if limit <= 0 {
		limit = defaultChamberParallelWorkers
	}
	return schema.RunBounded(ctx, objs, limit, func(ctx context.Context, obj runtime.Object) error {
		return c.SSAApply(ctx, obj, fieldManager)
	})
}

// ApplySliceParallel Server-Side Applies a typed slice of runtime.Object values concurrently
// using a bounded worker pool, failing fast on errors and capping joined error output.
func ApplySliceParallel[T runtime.Object](
	ctx context.Context,
	c *ChamberClient,
	objs []T,
	maxWorkers int,
	fieldManager string,
) error {
	if len(objs) == 0 {
		return nil
	}
	limit := maxWorkers
	if limit <= 0 {
		limit = defaultChamberParallelWorkers
	}
	return schema.RunBounded(ctx, objs, limit, func(ctx context.Context, obj T) error {
		return c.SSAApply(ctx, obj, fieldManager)
	})
}
