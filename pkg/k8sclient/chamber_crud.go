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
	"sync"
	"time"
)

// SSAApplyDoc Server-Side Applies a single Kubernetes manifest document.
func (c *ChamberClient) SSAApplyDoc(ctx context.Context, doc map[string]any, fieldManager string) error {
	fm := strings.TrimSpace(fieldManager)
	if fm == "" {
		fm = defaultChamberFieldManager
	}
	basePath, err := c.docRESTPath(doc)
	if err != nil {
		return err
	}
	path := fmt.Sprintf("%s?fieldManager=%s&force=true", basePath, url.QueryEscape(fm))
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
	basePath, err := c.docRESTPath(doc)
	if err != nil {
		return err
	}
	path := fmt.Sprintf("%s/status?fieldManager=%s&force=true", basePath, url.QueryEscape(fm))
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
	meta, _ := nodeDoc["metadata"].(map[string]any)
	name := strings.TrimSpace(stringFromAny(meta["name"]))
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
	path, err := ResourceRESTPathWithDefaultNS(apiVersion, kind, ns, name, c.WorkloadNamespace())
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
	basePath, err := ResourceRESTPathWithDefaultNS(apiVersion, kind, ns, name, c.WorkloadNamespace())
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
	path, err := ResourceRESTPathWithDefaultNS(apiVersion, kind, ns, name, c.WorkloadNamespace())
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
	path, err := ResourceRESTPathWithDefaultNS(apiVersion, kind, ns, name, c.WorkloadNamespace())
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
		sep := "?"
		if strings.Contains(targetPath, "?") {
			sep = "&"
		}
		targetPath += sep + "propagationPolicy=Background"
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

// ApplyManifestsParallel Server-Side Applies docs concurrently using a bounded worker pool
// and aggregates all errors via errors.Join.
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
	if len(docs) == 1 || limit == 1 {
		var errs []error
		for _, doc := range docs {
			if err := c.SSAApplyDoc(ctx, doc, fieldManager); err != nil {
				errs = append(errs, err)
			}
		}
		return errors.Join(errs...)
	}

	if limit > len(docs) {
		limit = len(docs)
	}
	jobs := make(chan map[string]any, len(docs))
	for _, doc := range docs {
		jobs <- doc
	}
	close(jobs)

	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		errs []error
	)
	wg.Add(limit)
	for range limit {
		go func() {
			defer wg.Done()
			for doc := range jobs {
				if err := c.SSAApplyDoc(ctx, doc, fieldManager); err != nil {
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

func (c *ChamberClient) docRESTPath(doc map[string]any) (string, error) {
	if doc == nil {
		return "", errors.New("manifest document must not be nil")
	}
	apiVersion := stringFromAny(doc["apiVersion"])
	kind := stringFromAny(doc["kind"])
	meta, _ := doc["metadata"].(map[string]any)
	name := stringFromAny(meta["name"])
	ns := stringFromAny(meta["namespace"])
	return ResourceRESTPathWithDefaultNS(apiVersion, kind, ns, name, c.WorkloadNamespace())
}

func (c *ChamberClient) fetchExistingObjectForError(ctx context.Context, path string) any {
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
	if stringFromAny(parsed["kind"]) == "Status" {
		return nil
	}
	if items, ok := asAnySlice(parsed["items"]); ok {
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
