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
	"io"
	"maps"
	"math"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// AsMap converts v to a map[string]any when v is a map[string]any or map[string]string.
// Returns nil for nil or unsupported types.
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

func formatFloatScalar(f float64, bitSize int) string {
	if math.Trunc(f) == f && !math.IsInf(f, 0) && !math.IsNaN(f) && math.Abs(f) < 1e15 {
		return strconv.FormatInt(int64(f), 10)
	}
	return strconv.FormatFloat(f, 'f', -1, bitSize)
}

// FormatScalar formats scalar values compactly: nil becomes "", strings are returned unchanged,
// signed/unsigned integers use base-10, finite integral floats with |f| < 1e15 omit fractional
// digits (other floats use decimal 'f' format), booleans become "true"/"false", json.Number
// preserves its raw text, and all other values fall back to fmt.Sprint.
func FormatScalar(v any) string {
	if v == nil {
		return ""
	}
	switch s := v.(type) {
	case string:
		return s
	case int:
		return strconv.Itoa(s)
	case int8:
		return strconv.FormatInt(int64(s), 10)
	case int16:
		return strconv.FormatInt(int64(s), 10)
	case int32:
		return strconv.FormatInt(int64(s), 10)
	case int64:
		return strconv.FormatInt(s, 10)
	case uint:
		return strconv.FormatUint(uint64(s), 10)
	case uint8:
		return strconv.FormatUint(uint64(s), 10)
	case uint16:
		return strconv.FormatUint(uint64(s), 10)
	case uint32:
		return strconv.FormatUint(uint64(s), 10)
	case uint64:
		return strconv.FormatUint(s, 10)
	case float32:
		return formatFloatScalar(float64(s), 32)
	case float64:
		return formatFloatScalar(s, 64)
	case bool:
		return strconv.FormatBool(s)
	case json.Number:
		return s.String()
	default:
		return fmt.Sprint(v)
	}
}

// asInt64 extracts an int64 from numeric types (int*, uint*, float32, float64)
// and json.Number. Booleans, strings, NaN, Inf, and out-of-range values return (0, false).
func asInt64(v any) (int64, bool) {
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
	n, ok := asInt64(v)
	if !ok || n < math.MinInt || n > math.MaxInt {
		return 0, false
	}
	return int(n), true
}

// AsFloat64 extracts a finite float64 from numeric types (int*, uint*, float*)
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

// ParseInt parses everything AsInt accepts (including truncating finite floats within int range)
// plus trimmed base-10 integer strings. Booleans, nil, and non-integer strings return (0, false).
func ParseInt(v any) (int, bool) {
	if n, ok := AsInt(v); ok {
		return n, true
	}
	if s, ok := v.(string); ok {
		if n, err := strconv.Atoi(strings.TrimSpace(s)); err == nil {
			return n, true
		}
	}
	return 0, false
}

// ParseIntOr returns ParseInt(v) when ok, or def otherwise.
func ParseIntOr(v any, def int) int {
	if n, ok := ParseInt(v); ok {
		return n
	}
	return def
}

// AsIntExact extracts an exact integer from numeric types (int*, uint*, float32, float64)
// and json.Number, rejecting nil, booleans, strings, non-finite or non-integral values,
// and values outside [math.MinInt, math.MaxInt].
func AsIntExact(v any) (int, bool) {
	switch n := v.(type) {
	case nil, bool:
		return 0, false
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return AsInt(n)
	case float32:
		f := float64(n)
		if math.IsNaN(f) || math.IsInf(f, 0) || math.Trunc(f) != f {
			return 0, false
		}
		return AsInt(f)
	case float64:
		if math.IsNaN(n) || math.IsInf(n, 0) || math.Trunc(n) != n {
			return 0, false
		}
		return AsInt(n)
	case json.Number:
		if iv, err := n.Int64(); err == nil {
			return AsInt(iv)
		}
		if isDecimalIntString(n.String()) {
			return 0, false
		}
		if fv, err := n.Float64(); err == nil && !math.IsNaN(fv) && !math.IsInf(fv, 0) && math.Trunc(fv) == fv {
			return AsInt(fv)
		}
		return 0, false
	default:
		return 0, false
	}
}

// ParseFloat64 parses everything AsFloat64 accepts plus trimmed finite float strings.
// Booleans, nil, NaN, and Inf return (0, false).
func ParseFloat64(v any) (float64, bool) {
	if f, ok := AsFloat64(v); ok {
		return f, true
	}
	if s, ok := v.(string); ok {
		if f, err := strconv.ParseFloat(strings.TrimSpace(s), 64); err == nil && !math.IsNaN(f) && !math.IsInf(f, 0) {
			return f, true
		}
	}
	return 0, false
}

// AsBool returns v when it is a bool, or (false, false) otherwise.
func AsBool(v any) (bool, bool) {
	b, ok := v.(bool)
	return b, ok
}

// SliceOfMaps extracts non-nil map[string]any elements from []map[string]any or []any.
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
	default:
		return nil
	}
}

// EnsureMap returns parent[key] if it is a non-nil map[string]any, promotes a
// map[string]string in place to map[string]any preserving all entries, or
// allocates, stores, and returns a new empty map[string]any under parent[key].
func EnsureMap(parent map[string]any, key string) map[string]any {
	if m, ok := parent[key].(map[string]any); ok && m != nil {
		return m
	}
	if sm, ok := parent[key].(map[string]string); ok {
		m := make(map[string]any, len(sm))
		for k, v := range sm {
			m[k] = v
		}
		parent[key] = m
		return m
	}
	m := map[string]any{}
	parent[key] = m
	return m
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

// DeepCopy recursively copies unstructured maps, slices, and typed scalar collections.
func DeepCopy(v any) any {
	switch tv := v.(type) {
	case nil:
		return nil
	case map[string]any:
		return DeepCopyMap(tv)
	case []any:
		return deepCopySlice(tv)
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

// deepCopySlice returns a recursive deep copy of s, preserving nil.
func deepCopySlice(s []any) []any {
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

type syncWriter struct {
	mu sync.Mutex
	w  io.Writer
}

func (s *syncWriter) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.w.Write(p)
}

func unwrapSyncWriter(w io.Writer) io.Writer {
	for {
		sw, ok := w.(*syncWriter)
		if !ok || sw == nil {
			return w
		}
		w = sw.w
	}
}

// NewSyncWriter wraps w so concurrent Write calls from multiple goroutines are serialized.
// Returns nil when w is nil, and returns w unchanged if already wrapped.
func NewSyncWriter(w io.Writer) io.Writer {
	if w == nil {
		return nil
	}
	if _, ok := w.(*syncWriter); ok {
		return w
	}
	return &syncWriter{w: w}
}

// NewSyncWriterPair wraps a and b so concurrent Write calls are serialized, sharing a single
// mutex when both alias the same underlying io.Writer (including when either or both are already
// wrapped by NewSyncWriter). Nil writers remain nil, and uncomparable writers are wrapped
// separately without panicking.
func NewSyncWriterPair(a, b io.Writer) (io.Writer, io.Writer) {
	if a == nil {
		return nil, NewSyncWriter(b)
	}
	if b == nil {
		return NewSyncWriter(a), nil
	}
	ua, ub := unwrapSyncWriter(a), unwrapSyncWriter(b)
	if ua != nil && ub != nil {
		ta, tb := reflect.TypeOf(ua), reflect.TypeOf(ub)
		va, vb := reflect.ValueOf(ua), reflect.ValueOf(ub)
		if ta == tb && va.Comparable() && vb.Comparable() && ua == ub {
			if _, ok := a.(*syncWriter); ok {
				return a, a
			}
			if _, ok := b.(*syncWriter); ok {
				return b, b
			}
			sw := NewSyncWriter(a)
			return sw, sw
		}
	}
	return NewSyncWriter(a), NewSyncWriter(b)
}
