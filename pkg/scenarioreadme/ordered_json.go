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

package scenarioreadme

import (
	"cmp"
	"encoding/json"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func cmpNamespaceNameKey(a, b schema.NamespaceNameKey) int {
	return cmp.Or(cmp.Compare(a.Namespace, b.Namespace), cmp.Compare(a.Name, b.Name))
}

// pyFloatStr formats a float64 matching Python str(float) semantics:
// integral floats include ".0" (including "-0.0"), and values with |x| >= 1e16
// or 0 < |x| < 1e-4 use scientific notation.
func pyFloatStr(v float64) string {
	switch {
	case math.IsNaN(v):
		return "nan"
	case math.IsInf(v, 1):
		return "inf"
	case math.IsInf(v, -1):
		return "-inf"
	}
	absV := math.Abs(v)
	if absV != 0 && (absV < 1e-4 || absV >= 1e16) {
		return strconv.FormatFloat(v, 'e', -1, 64)
	}
	s := strconv.FormatFloat(v, 'f', -1, 64)
	if !strings.ContainsRune(s, '.') {
		s += ".0"
	}
	return s
}

// pyStr formats any value using Python str() semantics for scalars (nil -> "None", bool -> "True"/"False").
func pyStr(v any) string {
	if v == nil {
		return "None"
	}
	switch x := v.(type) {
	case string:
		return x
	case bool:
		if x {
			return "True"
		}
		return "False"
	case int:
		return strconv.Itoa(x)
	case int64:
		return strconv.FormatInt(x, 10)
	case float64:
		return pyFloatStr(x)
	case float32:
		return pyFloatStr(float64(x))
	case schema.PyFloat:
		return pyFloatStr(float64(x))
	case json.Number:
		return x.String()
	default:
		return fmt.Sprint(v)
	}
}

// pyStrOrEmpty mirrors Python's `str(val or "")`.
func pyStrOrEmpty(v any) string {
	if !isTruthy(v) {
		return ""
	}
	return pyStr(v)
}

func mapStrOr(m map[string]any, key, def string) string {
	if v, ok := m[key]; ok {
		return pyStr(v)
	}
	return def
}

func isTruthy(v any) bool {
	if v == nil {
		return false
	}
	switch x := v.(type) {
	case bool:
		return x
	case string:
		return x != ""
	case int:
		return x != 0
	case int64:
		return x != 0
	case float64:
		return x != 0
	case float32:
		return x != 0
	case schema.PyFloat:
		return x != 0
	case json.Number:
		s := strings.TrimSpace(x.String())
		return s != "" && s != "0" && s != "-0" && s != "0.0" && s != "-0.0"
	case map[string]any:
		return len(x) > 0
	case schema.OrderedObj:
		return len(x) > 0
	case []any:
		return len(x) > 0
	default:
		return true
	}
}

func firstTruthyStr(vals ...any) string {
	for _, v := range vals {
		if isTruthy(v) {
			return pyStr(v)
		}
	}
	return ""
}

func asInt(v any) (int, bool) {
	if n, ok := schema.AsInt(v); ok {
		return n, true
	}
	switch x := v.(type) {
	case bool:
		if x {
			return 1, true
		}
		return 0, true
	case string:
		if n, err := strconv.Atoi(strings.TrimSpace(x)); err == nil {
			return n, true
		}
	}
	return 0, false
}

func asFloat(v any) (float64, bool) {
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

var rfc3339SubMicroRe = regexp.MustCompile(`^(\d{4}-\d{2}-\d{2}[Tt ]\d{2}:\d{2}:\d{2})\.(\d{7,})(Z|z|[+-]\d{2}:\d{2})$`)

func parseEpoch(v any) *float64 {
	if v == nil {
		return nil
	}
	s := strings.TrimSpace(pyStrOrEmpty(v))
	if s == "" {
		return nil
	}
	// Match Python datetime.fromisoformat() microsecond truncation so sub-microsecond
	// nanoseconds do not skew short-window arrival spans (e.g. testscenarios/demo).
	if m := rfc3339SubMicroRe.FindStringSubmatch(s); m != nil {
		s = m[1] + "." + m[2][:6] + m[3]
	}
	ep, ok, err := schema.ParseRFC3339Epoch(s, false)
	if err != nil || !ok {
		return nil
	}
	return &ep
}
