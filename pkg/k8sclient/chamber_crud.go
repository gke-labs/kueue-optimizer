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
	"net/url"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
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
		safeObj := RedactObjForLogging(obj, path, false)
		return fmt.Errorf("%s %s failed: %w\n\n--- Object YAML that caused the issue (%s %s) ---\n%s\n---",
			op, path, err, op, path, FormatObjAsYAML(safeObj))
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

// SSAApplyDoc Server-Side Applies a single Kubernetes manifest document via client-go dynamic.Interface.
func (c *ChamberClient) SSAApplyDoc(ctx context.Context, doc map[string]any, fieldManager string) error {
	if doc == nil {
		return errors.New("manifest document must not be nil")
	}
	fm := strings.TrimSpace(fieldManager)
	if fm == "" {
		fm = defaultChamberFieldManager
	}
	apiVersion := schema.AsString(doc["apiVersion"])
	kind := schema.AsString(doc["kind"])
	name := strings.TrimSpace(schema.MetaName(doc))
	resClient, path, err := c.dynamicResourceClient(ctx, apiVersion, kind, schema.MetaNamespace(doc), name)
	if err != nil {
		return err
	}
	payload, err := json.Marshal(doc)
	if err != nil {
		return fmt.Errorf("marshal SSA document %s: %w", path, err)
	}
	reqCtx, cancel := c.withDefaultTimeout(ctx)
	defer cancel()
	_, err = resClient.Patch(reqCtx, name, types.ApplyPatchType, payload, metav1.PatchOptions{
		FieldManager: fm,
		Force:        ptr.To(true),
	})
	return c.wrapDynamicError("SSA PATCH", path, err, doc)
}

// SSAPatchStatus Server-Side Applies the /status subresource of a Kubernetes object via client-go dynamic.Interface.
func (c *ChamberClient) SSAPatchStatus(ctx context.Context, doc map[string]any, fieldManager string) error {
	if doc == nil {
		return errors.New("manifest document must not be nil")
	}
	fm := strings.TrimSpace(fieldManager)
	if fm == "" {
		fm = defaultChamberFieldManager
	}
	apiVersion := schema.AsString(doc["apiVersion"])
	kind := schema.AsString(doc["kind"])
	name := strings.TrimSpace(schema.MetaName(doc))
	resClient, basePath, err := c.dynamicResourceClient(ctx, apiVersion, kind, schema.MetaNamespace(doc), name)
	if err != nil {
		return err
	}
	payload, err := json.Marshal(doc)
	if err != nil {
		return fmt.Errorf("marshal SSA status document %s/status: %w", basePath, err)
	}
	reqCtx, cancel := c.withDefaultTimeout(ctx)
	defer cancel()
	_, err = resClient.Patch(reqCtx, name, types.ApplyPatchType, payload, metav1.PatchOptions{
		FieldManager: fm,
		Force:        ptr.To(true),
	}, "status")
	return c.wrapDynamicError("SSA PATCH", basePath+"/status", err, doc)
}

// SSAApplyNodeStatus ensures a Node's .status.allocatable and .status.capacity match nodeDoc,
// first clearing any stale resource keys via JSON merge-patch.
func (c *ChamberClient) SSAApplyNodeStatus(
	ctx context.Context,
	nodeDoc map[string]any,
	staleAllocKeys, staleCapKeys []string,
) error {
	name := strings.TrimSpace(schema.MetaName(nodeDoc))
	if name == "" {
		return errors.New("node metadata.name must be non-empty")
	}

	var cleanAlloc, cleanCap []string
	for _, k := range staleAllocKeys {
		if k != "" {
			cleanAlloc = append(cleanAlloc, k)
		}
	}
	for _, k := range staleCapKeys {
		if k != "" {
			cleanCap = append(cleanCap, k)
		}
	}
	if len(cleanAlloc) > 0 || len(cleanCap) > 0 {
		rmStatus := make(map[string]any)
		if len(cleanAlloc) > 0 {
			m := make(map[string]any, len(cleanAlloc))
			for _, k := range cleanAlloc {
				m[k] = nil
			}
			rmStatus["allocatable"] = m
		}
		if len(cleanCap) > 0 {
			m := make(map[string]any, len(cleanCap))
			for _, k := range cleanCap {
				m[k] = nil
			}
			rmStatus["capacity"] = m
		}
		if err := c.MergePatchStatus(ctx, "v1", "Node", "", name, map[string]any{"status": rmStatus}); err != nil {
			return err
		}
	}

	nodeSt, _ := nodeDoc["status"].(map[string]any)
	alloc, _ := nodeSt["allocatable"].(map[string]any)
	if alloc == nil {
		alloc = map[string]any{}
	}
	capMap, _ := nodeSt["capacity"].(map[string]any)
	if capMap == nil {
		capMap = alloc
	}
	statusDoc := map[string]any{
		"apiVersion": "v1",
		"kind":       "Node",
		"metadata":   map[string]any{"name": name},
		"status": map[string]any{
			"allocatable": alloc,
			"capacity":    capMap,
		},
	}
	return c.SSAPatchStatus(ctx, statusDoc, defaultChamberFieldManager)
}

// MergePatch applies a JSON merge-patch to the target Kubernetes object via client-go dynamic.Interface.
func (c *ChamberClient) MergePatch(ctx context.Context, apiVersion, kind, ns, name string, patch map[string]any) error {
	resClient, path, err := c.dynamicResourceClient(ctx, apiVersion, kind, ns, name)
	if err != nil {
		return err
	}
	payload, err := json.Marshal(patch)
	if err != nil {
		return fmt.Errorf("marshal merge patch %s: %w", path, err)
	}
	reqCtx, cancel := c.withDefaultTimeout(ctx)
	defer cancel()
	_, err = resClient.Patch(reqCtx, strings.TrimSpace(name), types.MergePatchType, payload, metav1.PatchOptions{})
	return c.wrapDynamicError("MERGE PATCH", path, err, patch)
}

// MergePatchStatus applies a JSON merge-patch to the target object's /status subresource via client-go dynamic.Interface.
func (c *ChamberClient) MergePatchStatus(ctx context.Context, apiVersion, kind, ns, name string, patch map[string]any) error {
	resClient, basePath, err := c.dynamicResourceClient(ctx, apiVersion, kind, ns, name)
	if err != nil {
		return err
	}
	payload, err := json.Marshal(patch)
	if err != nil {
		return fmt.Errorf("marshal status merge patch %s/status: %w", basePath, err)
	}
	reqCtx, cancel := c.withDefaultTimeout(ctx)
	defer cancel()
	_, err = resClient.Patch(reqCtx, strings.TrimSpace(name), types.MergePatchType, payload, metav1.PatchOptions{}, "status")
	return c.wrapDynamicError("MERGE PATCH", basePath+"/status", err, patch)
}

// GetObj fetches a single Kubernetes object via client-go dynamic.Interface.
func (c *ChamberClient) GetObj(ctx context.Context, apiVersion, kind, ns, name string) (map[string]any, error) {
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
		return map[string]any{}, nil
	}
	return u.Object, nil
}

// ListItems fetches a Kubernetes list endpoint and returns its decoded `items` slice.
func (c *ChamberClient) ListItems(ctx context.Context, path string, opts RequestOptions) ([]map[string]any, error) {
	status, data, err := c.APIRequest(ctx, http.MethodGet, path, nil, "", opts)
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK || len(data) == 0 {
		return nil, &APIError{
			Operation:  "GET",
			Path:       path,
			StatusCode: status,
			RawBody:    data,
			Message:    FormatAPIError("GET", path, status, data, nil, nil),
		}
	}
	var parsed struct {
		Items []map[string]any `json:"items"`
	}
	if err := json.Unmarshal(data, &parsed); err != nil {
		return nil, fmt.Errorf("decode list response from %s: %w", path, err)
	}
	if parsed.Items == nil {
		return []map[string]any{}, nil
	}
	return parsed.Items, nil
}

// DeleteObj deletes a single Kubernetes object via client-go dynamic.Interface, optionally ignoring HTTP 404.
func (c *ChamberClient) DeleteObj(ctx context.Context, apiVersion, kind, ns, name string, ignoreNotFound bool) error {
	resClient, path, err := c.dynamicResourceClient(ctx, apiVersion, kind, ns, name)
	if err != nil {
		return err
	}
	reqCtx, cancel := c.withDefaultTimeout(ctx)
	defer cancel()
	err = resClient.Delete(reqCtx, strings.TrimSpace(name), metav1.DeleteOptions{})
	if ignoreNotFound && apierrors.IsNotFound(err) {
		return nil
	}
	return c.wrapDynamicError("DELETE", path, err, nil)
}

// DeleteCollection issues a DELETE against a Kubernetes collection endpoint,
// ignoring HTTP 404 and optionally requesting Background propagation.
func (c *ChamberClient) DeleteCollection(ctx context.Context, path string, background bool) error {
	targetPath := path
	if background {
		q := url.Values{}
		q.Set("propagationPolicy", "Background")
		sep := "?"
		if strings.Contains(targetPath, "?") {
			sep = "&"
		}
		targetPath += sep + q.Encode()
	}
	status, data, err := c.APIRequest(ctx, http.MethodDelete, targetPath, nil, "", DefaultRequestOptions())
	if err != nil {
		return err
	}
	if status == http.StatusNotFound {
		return nil
	}
	if status < 200 || status >= 300 {
		return c.buildAPIError("DELETE", targetPath, status, data, nil)
	}
	return nil
}

// ApplyManifestsParallel Server-Side Applies docs concurrently using a bounded worker pool,
// failing fast on errors and capping joined error output.
func (c *ChamberClient) ApplyManifestsParallel(
	ctx context.Context,
	docs []map[string]any,
	maxWorkers int,
	fieldManager string,
) error {
	if len(docs) == 0 {
		return nil
	}
	limit := maxWorkers
	if limit <= 0 {
		limit = defaultChamberParallelWorkers
	}
	return schema.RunBounded(ctx, docs, limit, func(ctx context.Context, doc map[string]any) error {
		return c.SSAApplyDoc(ctx, doc, fieldManager)
	})
}

func (c *ChamberClient) buildAPIError(op, path string, status int, data []byte, obj any) error {
	return &APIError{
		Operation:  op,
		Path:       path,
		StatusCode: status,
		RawBody:    data,
		Message:    FormatAPIError(op, path, status, data, obj, nil),
	}
}
