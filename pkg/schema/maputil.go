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

package schema

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// AsMap converts v to a map[string]any when v is a map[string]any, map[string]string,
// OrderedObj, or *OrderedObj. Returns nil for nil or unsupported types.
// When v is already a map[string]any, it is returned directly without copying.
func AsMap(v any) map[string]any {
	switch m := v.(type) {
	case map[string]any:
		return m
	case map[string]string:
		if m == nil {
			return nil
		}
		out := make(map[string]any, len(m))
		for k, val := range m {
			out[k] = val
		}
		return out
	case OrderedObj:
		if m == nil {
			return nil
		}
		out := make(map[string]any, len(m))
		for _, kv := range m {
			out[kv.Key] = kv.Value
		}
		return out
	case *OrderedObj:
		if m == nil {
			return nil
		}
		out := make(map[string]any, len(*m))
		for _, kv := range *m {
			out[kv.Key] = kv.Value
		}
		return out
	default:
		return nil
	}
}

// AsSlice converts v to []any when v is []any, []map[string]any, or []string.
// Returns nil for nil or unsupported types.
func AsSlice(v any) []any {
	switch s := v.(type) {
	case []any:
		return s
	case []map[string]any:
		if s == nil {
			return nil
		}
		out := make([]any, len(s))
		for i, item := range s {
			out[i] = item
		}
		return out
	case []string:
		if s == nil {
			return nil
		}
		out := make([]any, len(s))
		for i, item := range s {
			out[i] = item
		}
		return out
	default:
		return nil
	}
}

// AsString returns v when it is a string, or "" for nil and non-string values.
func AsString(v any) string {
	s, _ := v.(string)
	return s
}

// AnyToString returns "" for nil, s for string values, and fmt.Sprint(v) for other non-nil values.
func AnyToString(v any) string {
	if v == nil {
		return ""
	}
	if s, ok := v.(string); ok {
		return s
	}
	return fmt.Sprint(v)
}

// AsInt64 extracts an int64 from numeric types (int*, uint*, float32, float64, PyFloat)
// and json.Number. Booleans, strings, NaN, Inf, and out-of-range values return (0, false).
func AsInt64(v any) (int64, bool) {
	switch x := v.(type) {
	case nil, bool:
		return 0, false
	case int:
		return int64(x), true
	case int8:
		return int64(x), true
	case int16:
		return int64(x), true
	case int32:
		return int64(x), true
	case int64:
		return x, true
	case uint:
		if uint64(x) > math.MaxInt64 {
			return 0, false
		}
		return int64(x), true
	case uint8:
		return int64(x), true
	case uint16:
		return int64(x), true
	case uint32:
		return int64(x), true
	case uint64:
		if x > math.MaxInt64 {
			return 0, false
		}
		return int64(x), true
	case float32:
		f := float64(x)
		if math.IsNaN(f) || math.IsInf(f, 0) || f < float64(math.MinInt64) || f >= float64(math.MaxInt64) {
			return 0, false
		}
		return int64(f), true
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) || x < float64(math.MinInt64) || x >= float64(math.MaxInt64) {
			return 0, false
		}
		return int64(x), true
	case PyFloat:
		f := float64(x)
		if math.IsNaN(f) || math.IsInf(f, 0) || f < float64(math.MinInt64) || f >= float64(math.MaxInt64) {
			return 0, false
		}
		return int64(f), true
	case json.Number:
		if n, err := x.Int64(); err == nil {
			return n, true
		}
		if f, err := x.Float64(); err == nil && !math.IsNaN(f) && !math.IsInf(f, 0) &&
			f >= float64(math.MinInt64) && f < float64(math.MaxInt64) {
			return int64(f), true
		}
		return 0, false
	default:
		return 0, false
	}
}

// AsInt extracts an int from numeric types and json.Number, rejecting booleans, strings,
// non-finite floats, and values outside [math.MinInt, math.MaxInt].
func AsInt(v any) (int, bool) {
	n, ok := AsInt64(v)
	if !ok || n < math.MinInt || n > math.MaxInt {
		return 0, false
	}
	return int(n), true
}

// AsFloat64 extracts a finite float64 from numeric types (int*, uint*, float*, PyFloat)
// and json.Number. Booleans, strings, NaN, and Inf return (0, false).
func AsFloat64(v any) (float64, bool) {
	if v == nil {
		return 0, false
	}
	if _, isBool := v.(bool); isBool {
		return 0, false
	}
	f, ok := rawNumericToFloat(v)
	if !ok || math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, false
	}
	return f, true
}

// AsFloat64Finite extracts a finite float64 from numeric types and json.Number,
// rejecting booleans, NaN, and Inf.
func AsFloat64Finite(v any) (float64, bool) {
	return AsFloat64(v)
}

// AsBool returns v when it is a bool, or (false, false) otherwise.
func AsBool(v any) (bool, bool) {
	b, ok := v.(bool)
	return b, ok
}

// SliceOfMaps extracts non-nil map[string]any elements from []map[string]any, []any, or []OrderedObj.
// Returns nil when v is nil or not a supported slice type.
func SliceOfMaps(v any) []map[string]any {
	switch s := v.(type) {
	case []map[string]any:
		if s == nil {
			return nil
		}
		out := make([]map[string]any, 0, len(s))
		for _, item := range s {
			if item != nil {
				out = append(out, item)
			}
		}
		return out
	case []any:
		if s == nil {
			return nil
		}
		out := make([]map[string]any, 0, len(s))
		for _, item := range s {
			if m := AsMap(item); m != nil {
				out = append(out, m)
			}
		}
		return out
	case []OrderedObj:
		if s == nil {
			return nil
		}
		out := make([]map[string]any, 0, len(s))
		for _, item := range s {
			if m := AsMap(item); m != nil {
				out = append(out, m)
			}
		}
		return out
	default:
		return nil
	}
}

// StringMap converts map[string]string, map[string]any, or OrderedObj into a freshly allocated
// map[string]string, skipping nil values and stringifying non-string scalar values.
// Returns nil when v is nil or not a supported map type.
func StringMap(v any) map[string]string {
	if v == nil {
		return nil
	}
	if ms, ok := v.(map[string]string); ok {
		return maps.Clone(ms)
	}
	m := AsMap(v)
	if m == nil {
		return nil
	}
	out := make(map[string]string, len(m))
	for k, val := range m {
		if val == nil {
			continue
		}
		if s, ok := val.(string); ok {
			out[k] = s
		} else {
			out[k] = fmt.Sprint(val)
		}
	}
	return out
}

// EnsureMap returns parent[key] if it is a non-nil map[string]any, or allocates,
// stores, and returns a new empty map[string]any under parent[key].
func EnsureMap(parent map[string]any, key string) map[string]any {
	if m, ok := parent[key].(map[string]any); ok && m != nil {
		return m
	}
	m := map[string]any{}
	parent[key] = m
	return m
}

// MetaName returns metadata.name from an unstructured Kubernetes object map, or "".
func MetaName(obj map[string]any) string {
	if obj == nil {
		return ""
	}
	return AsString(AsMap(obj["metadata"])["name"])
}

// MetaNamespace returns metadata.namespace from an unstructured Kubernetes object map, or "".
func MetaNamespace(obj map[string]any) string {
	if obj == nil {
		return ""
	}
	return AsString(AsMap(obj["metadata"])["namespace"])
}

// MetaLabels returns metadata.labels from an unstructured Kubernetes object map, or nil.
func MetaLabels(obj map[string]any) map[string]any {
	if obj == nil {
		return nil
	}
	return AsMap(AsMap(obj["metadata"])["labels"])
}

// MetaAnnotations returns metadata.annotations from an unstructured Kubernetes object map, or nil.
func MetaAnnotations(obj map[string]any) map[string]any {
	if obj == nil {
		return nil
	}
	return AsMap(AsMap(obj["metadata"])["annotations"])
}

// DeepCopy recursively copies unstructured maps, slices, OrderedObj values, and typed scalar collections.
func DeepCopy(v any) any {
	switch tv := v.(type) {
	case nil:
		return nil
	case map[string]any:
		return DeepCopyMap(tv)
	case []any:
		return DeepCopySlice(tv)
	case []map[string]any:
		if tv == nil {
			return ([]map[string]any)(nil)
		}
		out := make([]map[string]any, len(tv))
		for i, item := range tv {
			out[i] = DeepCopyMap(item)
		}
		return out
	case map[string]string:
		return maps.Clone(tv)
	case map[string]float64:
		return maps.Clone(tv)
	case map[string]bool:
		return maps.Clone(tv)
	case []string:
		return slices.Clone(tv)
	case []byte:
		return slices.Clone(tv)
	case OrderedObj:
		return tv.DeepClone()
	case *OrderedObj:
		if tv == nil {
			return (*OrderedObj)(nil)
		}
		c := tv.DeepClone()
		return &c
	case []OrderedObj:
		if tv == nil {
			return ([]OrderedObj)(nil)
		}
		out := make([]OrderedObj, len(tv))
		for i := range tv {
			out[i] = tv[i].DeepClone()
		}
		return out
	case []*OrderedObj:
		if tv == nil {
			return ([]*OrderedObj)(nil)
		}
		out := make([]*OrderedObj, len(tv))
		for i, item := range tv {
			if item != nil {
				c := item.DeepClone()
				out[i] = &c
			}
		}
		return out
	default:
		return v
	}
}

// DeepCopyMap returns a recursive deep copy of m, preserving nil.
func DeepCopyMap(m map[string]any) map[string]any {
	if m == nil {
		return nil
	}
	out := make(map[string]any, len(m))
	for k, val := range m {
		out[k] = DeepCopy(val)
	}
	return out
}

// DeepCopySlice returns a recursive deep copy of s, preserving nil.
func DeepCopySlice(s []any) []any {
	if s == nil {
		return nil
	}
	out := make([]any, len(s))
	for i, item := range s {
		out[i] = DeepCopy(item)
	}
	return out
}

// SortedKeys returns the keys of m in ascending lexicographical order.
func SortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

const maxBoundedJoinedErrors = 5

// RunBounded executes fn over items with at most maxWorkers concurrent goroutines,
// cancelling remaining workers on the first error and capping joined error output
// in deterministic input order.
func RunBounded[T any](ctx context.Context, items []T, maxWorkers int, fn func(context.Context, T) error) error {
	if len(items) == 0 {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if maxWorkers <= 1 || len(items) == 1 {
		for _, item := range items {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := fn(ctx, item); err != nil {
				return err
			}
		}
		return nil
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	workers := min(maxWorkers, len(items))
	errs := make([]error, len(items))
	var (
		next       atomic.Int64
		hasItemErr atomic.Bool
		wg         sync.WaitGroup
	)
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for {
				if runCtx.Err() != nil {
					return
				}
				idx := int(next.Add(1) - 1)
				if idx >= len(items) {
					return
				}
				if err := fn(runCtx, items[idx]); err != nil {
					errs[idx] = err
					hasItemErr.Store(true)
					cancel()
					return
				}
			}
		}()
	}
	wg.Wait()

	if !hasItemErr.Load() {
		return ctx.Err()
	}

	callerCancelled := ctx.Err() != nil
	var collected []error
	var fallbackCanceled []error
	for _, err := range errs {
		if err == nil {
			continue
		}
		if !callerCancelled && errors.Is(err, context.Canceled) {
			fallbackCanceled = append(fallbackCanceled, err)
			continue
		}
		collected = append(collected, err)
	}
	if len(collected) == 0 {
		collected = fallbackCanceled
	}
	if len(collected) == 0 {
		return ctx.Err()
	}
	if len(collected) == 1 {
		return collected[0]
	}
	if len(collected) > maxBoundedJoinedErrors {
		omitted := len(collected) - maxBoundedJoinedErrors
		capped := make([]error, 0, maxBoundedJoinedErrors+1)
		capped = append(capped, collected[:maxBoundedJoinedErrors]...)
		capped = append(capped, fmt.Errorf("... and %d more error(s)", omitted))
		return errors.Join(capped...)
	}
	return errors.Join(collected...)
}

// SleepContext sleeps for duration d or returns early with ctx.Err() if ctx is cancelled.
func SleepContext(ctx context.Context, d time.Duration) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// ComputeMedian returns the median of vals without mutating the input slice, or 0 if empty.
func ComputeMedian(vals []float64) float64 {
	if len(vals) == 0 {
		return 0
	}
	cp := make([]float64, len(vals))
	copy(cp, vals)
	slices.Sort(cp)
	return ComputePercentile(cp, 0.50, 0.0)
}
