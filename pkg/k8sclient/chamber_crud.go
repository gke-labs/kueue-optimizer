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
	"time"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func ssaQueryParams(fieldManager string) string {
	q := url.Values{}
	q.Set("fieldManager", fieldManager)
	q.Set("force", "true")
	return q.Encode()
}

// SSAApplyDoc Server-Side Applies a single Kubernetes manifest document.
func (c *ChamberClient) SSAApplyDoc(ctx context.Context, doc map[string]any, fieldManager string) error {
	fm := strings.TrimSpace(fieldManager)
	if fm == "" {
		fm = defaultChamberFieldManager
	}
	basePath, err := c.docRESTPath(ctx, doc)
	if err != nil {
		return err
	}
	path := basePath + "?" + ssaQueryParams(fm)
	status, data, err := c.APIRequest(ctx, http.MethodPatch, path, doc, contentTypeApplyPatchYAML, DefaultRequestOptions())
	if err != nil {
		return err
	}
	if status < 200 || status >= 300 {
		return c.buildAPIError(ctx, "SSA PATCH", path, status, data, doc)
	}
	return nil
}

// SSAPatchStatus Server-Side Applies the /status subresource of a Kubernetes object document.
func (c *ChamberClient) SSAPatchStatus(ctx context.Context, doc map[string]any, fieldManager string) error {
	fm := strings.TrimSpace(fieldManager)
	if fm == "" {
		fm = defaultChamberFieldManager
	}
	basePath, err := c.docRESTPath(ctx, doc)
	if err != nil {
		return err
	}
	path := basePath + "/status?" + ssaQueryParams(fm)
	status, data, err := c.APIRequest(ctx, http.MethodPatch, path, doc, contentTypeApplyPatchYAML, DefaultRequestOptions())
	if err != nil {
		return err
	}
	if status < 200 || status >= 300 {
		return c.buildAPIError(ctx, "SSA PATCH", path, status, data, doc)
	}
	return nil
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

// MergePatch applies a JSON merge-patch to the target Kubernetes object.
func (c *ChamberClient) MergePatch(ctx context.Context, apiVersion, kind, ns, name string, patch map[string]any) error {
	path, err := c.restPathFor(ctx, apiVersion, kind, ns, name)
	if err != nil {
		return err
	}
	status, data, err := c.APIRequest(ctx, http.MethodPatch, path, patch, contentTypeMergePatchJSON, DefaultRequestOptions())
	if err != nil {
		return err
	}
	if status < 200 || status >= 300 {
		return c.buildAPIError(ctx, "MERGE PATCH", path, status, data, patch)
	}
	return nil
}

// MergePatchStatus applies a JSON merge-patch to the target object's /status subresource.
func (c *ChamberClient) MergePatchStatus(ctx context.Context, apiVersion, kind, ns, name string, patch map[string]any) error {
	basePath, err := c.restPathFor(ctx, apiVersion, kind, ns, name)
	if err != nil {
		return err
	}
	path := basePath + "/status"
	status, data, err := c.APIRequest(ctx, http.MethodPatch, path, patch, contentTypeMergePatchJSON, DefaultRequestOptions())
	if err != nil {
		return err
	}
	if status < 200 || status >= 300 {
		return c.buildAPIError(ctx, "MERGE PATCH", path, status, data, patch)
	}
	return nil
}

// GetObj fetches a single Kubernetes object as a decoded JSON map.
func (c *ChamberClient) GetObj(ctx context.Context, apiVersion, kind, ns, name string) (map[string]any, error) {
	path, err := c.restPathFor(ctx, apiVersion, kind, ns, name)
	if err != nil {
		return nil, err
	}
	status, data, err := c.APIRequest(ctx, http.MethodGet, path, nil, "", DefaultRequestOptions())
	if err != nil {
		return nil, err
	}
	if status < 200 || status >= 300 {
		return nil, c.buildAPIError(ctx, "GET", path, status, data, nil)
	}
	var out map[string]any
	if err := json.Unmarshal(data, &out); err != nil {
		return nil, fmt.Errorf("decode GET %s response: %w", path, err)
	}
	return out, nil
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

// DeleteObj deletes a single Kubernetes object, optionally ignoring HTTP 404.
func (c *ChamberClient) DeleteObj(ctx context.Context, apiVersion, kind, ns, name string, ignoreNotFound bool) error {
	path, err := c.restPathFor(ctx, apiVersion, kind, ns, name)
	if err != nil {
		return err
	}
	status, data, err := c.APIRequest(ctx, http.MethodDelete, path, nil, "", DefaultRequestOptions())
	if err != nil {
		return err
	}
	if ignoreNotFound && status == http.StatusNotFound {
		return nil
	}
	if status < 200 || status >= 300 {
		return c.buildAPIError(ctx, "DELETE", path, status, data, nil)
	}
	return nil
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
		return c.buildAPIError(ctx, "DELETE", targetPath, status, data, nil)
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

func (c *ChamberClient) restPathFor(ctx context.Context, apiVersion, kind, ns, name string) (string, error) {
	cleanName := strings.TrimSpace(name)
	if cleanName == "" {
		return "", fmt.Errorf("resource name must be non-empty for kind %q", kind)
	}
	gvr, namespaced, _ := c.gvrResolver.Resolve(ctx, apiVersion, kind)
	return BuildAPIPath(gvr, namespaced, ns, cleanName, c.WorkloadNamespace())
}

func (c *ChamberClient) docRESTPath(ctx context.Context, doc map[string]any) (string, error) {
	if doc == nil {
		return "", errors.New("manifest document must not be nil")
	}
	apiVersion := schema.AsString(doc["apiVersion"])
	kind := schema.AsString(doc["kind"])
	return c.restPathFor(ctx, apiVersion, kind, schema.MetaNamespace(doc), schema.MetaName(doc))
}

func (c *ChamberClient) fetchExistingObjectForError(ctx context.Context, path string) any {
	if ctx != nil && ctx.Err() != nil {
		return nil
	}
	cleanPath := strings.SplitN(path, "?", 2)[0]
	cleanPath = strings.TrimSuffix(cleanPath, "/status")
	status, raw, err := c.APIRequest(ctx, http.MethodGet, cleanPath, nil, "", FastFailRequestOptions(5*time.Second))
	if err != nil || status < 200 || status >= 300 || len(raw) == 0 {
		return nil
	}
	var parsed map[string]any
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil
	}
	if schema.AsString(parsed["kind"]) == "Status" {
		return nil
	}
	if items := schema.AsSlice(parsed["items"]); items != nil {
		var out []any
		secPath := IsSecretPath(cleanPath)
		for _, it := range items {
			if m, ok := it.(map[string]any); ok {
				out = append(out, redactSecretMap(m, secPath))
			}
		}
		return out
	}
	return redactSecretMap(parsed, IsSecretPath(cleanPath))
}

func (c *ChamberClient) buildAPIError(ctx context.Context, op, path string, status int, data []byte, obj any) error {
	var serverObj any
	if op != "GET" {
		serverObj = c.fetchExistingObjectForError(ctx, path)
	}
	return &APIError{
		Operation:  op,
		Path:       path,
		StatusCode: status,
		RawBody:    data,
		Message:    FormatAPIError(op, path, status, data, obj, serverObj),
	}
}
