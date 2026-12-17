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

// asString preserves runner's compact formatting for integral float64 values (<1e15 without ".0").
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

// pyFloatStr formats v like Python's str(float) / repr(float).
func pyFloatStr(v float64) string {
	if math.IsNaN(v) {
		return "nan"
	}
	if math.IsInf(v, 1) {
		return "inf"
	}
	if math.IsInf(v, -1) {
		return "-inf"
	}
	if v == 0 {
		if math.Signbit(v) {
			return "-0.0"
		}
		return "0.0"
	}
	absV := math.Abs(v)
	if absV < 1e-4 || absV >= 1e16 {
		return strconv.FormatFloat(v, 'e', -1, 64)
	}
	s := strconv.FormatFloat(v, 'f', -1, 64)
	if !strings.Contains(s, ".") {
		s += ".0"
	}
	return s
}

// pyG formats v like Python's f"{v:g}" (6 significant digits).
func pyG(v float64) string {
	return strconv.FormatFloat(v, 'g', 6, 64)
}

// pyStr formats v consistently with Python's str(v) for hash/key compatibility.
func pyStr(v any) string {
	switch x := v.(type) {
	case nil:
		return "None"
	case string:
		return x
	case bool:
		if x {
			return "True"
		}
		return "False"
	case int:
		return strconv.Itoa(x)
	case int32:
		return strconv.FormatInt(int64(x), 10)
	case int64:
		return strconv.FormatInt(x, 10)
	case float32:
		return pyFloatStr(float64(x))
	case float64:
		return pyFloatStr(x)
	case json.Number:
		return x.String()
	default:
		return fmt.Sprintf("%v", v)
	}
}

func pyReprStr(s string) string {
	if !strings.ContainsRune(s, '\'') && !strings.ContainsRune(s, '\\') && !strings.ContainsAny(s, "\n\r\t") {
		return "'" + s + "'"
	}
	escaped := strings.ReplaceAll(s, "\\", "\\\\")
	escaped = strings.ReplaceAll(escaped, "'", "\\'")
	escaped = strings.ReplaceAll(escaped, "\n", "\\n")
	escaped = strings.ReplaceAll(escaped, "\r", "\\r")
	escaped = strings.ReplaceAll(escaped, "\t", "\\t")
	return "'" + escaped + "'"
}

// pyReprResourceProfile reproduces Python's repr(tuple((k, round(v, 6)) for ...))
// so synthetic t0 PodSet role-hashes match the Python implementation identically.
func pyReprResourceProfile(reqs map[string]string) string {
	parsed := schema.ParseResourceQuantityMap(strMapToAnyMap(reqs))
	type pair struct {
		key string
		val float64
	}
	var items []pair
	for _, rk := range sortedMapKeys(parsed) {
		if rk == "pods" || rk == "ephemeral-storage" {
			continue
		}
		val := roundTo(parsed[rk], 6)
		if val > 0 {
			items = append(items, pair{key: rk, val: val})
		}
	}
	if len(items) == 0 {
		return "()"
	}
	var b strings.Builder
	b.WriteByte('(')
	for i, it := range items {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteByte('(')
		b.WriteString(pyReprStr(it.key))
		b.WriteString(", ")
		b.WriteString(pyFloatStr(it.val))
		b.WriteByte(')')
	}
	if len(items) == 1 {
		b.WriteByte(',')
	}
	b.WriteByte(')')
	return b.String()
}

// pyInt coerces numeric values and base-10 integer strings like Python's int(),
// truncating finite floats and rejecting booleans, nil, and non-finite floats.
func pyInt(v any) (int, bool) {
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
	if n, ok := pyInt(v); ok {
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

// resolveRealPath resolves p to an absolute path and dereferences existing symlinks,
// matching Python's Path.resolve() semantics even when the leaf does not exist yet.
func resolveRealPath(p string) (string, error) {
	abs, err := filepath.Abs(p)
	if err != nil {
		return "", err
	}
	if eval, err := filepath.EvalSymlinks(abs); err == nil {
		return eval, nil
	}
	var tail []string
	cur := abs
	for {
		parent := filepath.Dir(cur)
		if parent == cur {
			break
		}
		tail = append(tail, filepath.Base(cur))
		cur = parent
		if eval, err := filepath.EvalSymlinks(cur); err == nil {
			for i := len(tail) - 1; i >= 0; i-- {
				eval = filepath.Join(eval, tail[i])
			}
			return eval, nil
		}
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
