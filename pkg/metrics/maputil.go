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

package metrics

import (
	"math"
	"strconv"
	"strings"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func defaultNamespace(ns string) string {
	if ns == "" {
		return schema.DefaultNamespace
	}
	return ns
}

func nonNilVal(m map[string]any, key string) (any, bool) {
	if m == nil {
		return nil, false
	}
	v, ok := m[key]
	if !ok || v == nil {
		return nil, false
	}
	return v, true
}

func isTrueString(v any) bool {
	return strings.EqualFold(strings.TrimSpace(schema.AnyToString(v)), "true")
}

func parseFloatAny(v any) (float64, bool) {
	if f, ok := schema.AsFloat64(v); ok {
		return f, true
	}
	if s, ok := v.(string); ok {
		if f, err := strconv.ParseFloat(strings.TrimSpace(s), 64); err == nil && !math.IsNaN(f) && !math.IsInf(f, 0) {
			return f, true
		}
	}
	return 0, false
}

func asIntVal(v any) (int, bool) {
	if n, ok := schema.AsInt(v); ok {
		return n, true
	}
	if s, ok := v.(string); ok {
		s = strings.TrimSpace(s)
		if i, err := strconv.Atoi(s); err == nil {
			return i, true
		}
		if f, err := strconv.ParseFloat(s, 64); err == nil && !math.IsNaN(f) && !math.IsInf(f, 0) {
			return int(f), true
		}
	}
	return 0, false
}

func parseRFC3339Opt(v any) (float64, bool) {
	s := schema.AnyToString(v)
	if s == "" {
		return 0, false
	}
	ep, ok, err := schema.ParseRFC3339Epoch(s, false)
	if err != nil || !ok {
		return 0, false
	}
	return ep, true
}
