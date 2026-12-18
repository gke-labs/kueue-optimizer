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

package runner

import (
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func deepCopyMap(m map[string]any) map[string]any { return schema.DeepCopyMap(m) }

func asMap(v any) map[string]any { return schema.AsMap(v) }

func nonEmptyMap(v any) map[string]any {
	m := asMap(v)
	if len(m) == 0 {
		return nil
	}
	return m
}

func asSlice(v any) []any { return schema.AsSlice(v) }

// asString formats scalar values compactly (integral float64 < 1e15 without ".0").
func asString(v any) string {
	if v == nil {
		return ""
	}
	switch s := v.(type) {
	case string:
		return s
	case int:
		return strconv.Itoa(s)
	case int64:
		return strconv.FormatInt(s, 10)
	case float64:
		if math.Trunc(s) == s && !math.IsInf(s, 0) && !math.IsNaN(s) && math.Abs(s) < 1e15 {
			return strconv.FormatInt(int64(s), 10)
		}
		return strconv.FormatFloat(s, 'f', -1, 64)
	case bool:
		return strconv.FormatBool(s)
	default:
		return fmt.Sprintf("%v", v)
	}
}

func fmtCompactFloat(v float64) string {
	return strconv.FormatFloat(v, 'g', 6, 64)
}

// canonicalResourceProfile returns a deterministic sorted resource signature string
// used to group pods with identical non-ephemeral resource requests into PodSets.
func canonicalResourceProfile(reqs map[string]string) string {
	parsed := schema.ParseResourceQuantityMap(strMapToAnyMap(reqs))
	var parts []string
	for _, rk := range sortedMapKeys(parsed) {
		if rk == "pods" || rk == "ephemeral-storage" {
			continue
		}
		val := roundTo(parsed[rk], 6)
		if val > 0 {
			parts = append(parts, rk+"="+strconv.FormatFloat(val, 'g', -1, 64))
		}
	}
	return strings.Join(parts, ",")
}

// parseIntAny parses numeric values and base-10 integer strings, rejecting booleans and nil.
func parseIntAny(v any) (int, bool) {
	if n, ok := schema.AsInt(v); ok {
		return n, true
	}
	if s, ok := v.(string); ok {
		if iv, err := strconv.Atoi(strings.TrimSpace(s)); err == nil {
			return iv, true
		}
	}
	return 0, false
}

func asInt(v any, def int) int {
	if n, ok := parseIntAny(v); ok {
		return n
	}
	return def
}

func asIntExact(v any) (int, bool) {
	switch n := v.(type) {
	case nil, bool:
		return 0, false
	case int, int32, int64:
		return schema.AsInt(n)
	case float64:
		if math.IsNaN(n) || math.IsInf(n, 0) || math.Trunc(n) != n {
			return 0, false
		}
		return int(n), true
	case json.Number:
		if iv, err := n.Int64(); err == nil {
			return int(iv), true
		}
		if fv, err := n.Float64(); err == nil && !math.IsNaN(fv) && !math.IsInf(fv, 0) && math.Trunc(fv) == fv {
			return int(fv), true
		}
		return 0, false
	default:
		return 0, false
	}
}

// resolveCleanPath resolves p to an absolute path and dereferences existing symlinks.
func resolveCleanPath(p string) (string, error) {
	abs, err := filepath.Abs(p)
	if err != nil {
		return "", err
	}
	if eval, err := filepath.EvalSymlinks(abs); err == nil {
		return eval, nil
	}
	return abs, nil
}

func asBool(v any) bool {
	b, _ := schema.AsBool(v)
	return b
}

func copyStringAnyMap(m map[string]any) map[string]any {
	if len(m) == 0 {
		return map[string]any{}
	}
	return maps.Clone(m)
}

func copyStringMap(m map[string]string) map[string]string {
	if len(m) == 0 {
		return map[string]string{}
	}
	return maps.Clone(m)
}

func ensureMap(parent map[string]any, key string) map[string]any {
	return schema.EnsureMap(parent, key)
}

func sortedMapKeys[V any](m map[string]V) []string { return schema.SortedKeys(m) }

func sortedMapValues[V any](m map[string]V) []V {
	if len(m) == 0 {
		return nil
	}
	keys := schema.SortedKeys(m)
	out := make([]V, 0, len(keys))
	for _, k := range keys {
		out = append(out, m[k])
	}
	return out
}

func sortedNSNameKeys[V any](m map[schema.NamespaceNameKey]V) []schema.NamespaceNameKey {
	keys := make([]schema.NamespaceNameKey, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.SortFunc(keys, func(a, b schema.NamespaceNameKey) int {
		if c := strings.Compare(a.Namespace, b.Namespace); c != 0 {
			return c
		}
		return strings.Compare(a.Name, b.Name)
	})
	return keys
}

func roundTo(val float64, decimals int) float64 {
	pow := math.Pow(10, float64(decimals))
	return math.Round(val*pow) / pow
}

func strMapToAnyMap(m map[string]string) map[string]any {
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}
