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
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"regexp"
	"strconv"
	"strings"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

var shlexUnsafeRe = regexp.MustCompile(`[^A-Za-z0-9_@%+=:,./-]`)

// shlexQuote mirrors Python's shlex.quote for ASCII shell strings.
func shlexQuote(s string) string {
	if s == "" {
		return "''"
	}
	if !shlexUnsafeRe.MatchString(s) {
		return s
	}
	return "'" + strings.ReplaceAll(s, "'", `'"'"'`) + "'"
}

// shlexJoin mirrors Python's shlex.join.
func shlexJoin(parts []string) string {
	quoted := make([]string, len(parts))
	for i, p := range parts {
		quoted[i] = shlexQuote(p)
	}
	return strings.Join(quoted, " ")
}

func formatCommaDigits(intPart string) string {
	if len(intPart) <= 3 {
		return intPart
	}
	var b strings.Builder
	rem := len(intPart) % 3
	if rem == 0 {
		rem = 3
	}
	b.WriteString(intPart[:rem])
	for i := rem; i < len(intPart); i += 3 {
		b.WriteByte(',')
		b.WriteString(intPart[i : i+3])
	}
	return b.String()
}

func formatCommaInt(n int64) string {
	s := strconv.FormatInt(n, 10)
	if n < 0 {
		return "-" + formatCommaDigits(s[1:])
	}
	return formatCommaDigits(s)
}

func formatCommaFloat(v float64, prec int) string {
	raw := strconv.FormatFloat(v, 'f', prec, 64)
	neg := strings.HasPrefix(raw, "-")
	if neg {
		raw = raw[1:]
	}
	intPart, fracPart, hasDot := strings.Cut(raw, ".")
	out := formatCommaDigits(intPart)
	if hasDot {
		out += "." + fracPart
	}
	if neg {
		return "-" + out
	}
	return out
}

func decodeOrderedValue(dec *json.Decoder) (any, error) {
	tok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	return decodeOrderedFromToken(dec, tok)
}

func decodeOrderedFromToken(dec *json.Decoder, tok json.Token) (any, error) {
	switch v := tok.(type) {
	case json.Delim:
		switch v {
		case '{':
			obj := make(schema.OrderedObj, 0)
			for dec.More() {
				kTok, err := dec.Token()
				if err != nil {
					return nil, err
				}
				key, ok := kTok.(string)
				if !ok {
					return nil, fmt.Errorf("expected JSON object key string, got %T", kTok)
				}
				val, err := decodeOrderedValue(dec)
				if err != nil {
					return nil, err
				}
				obj.Set(key, val)
			}
			endTok, err := dec.Token()
			if err != nil {
				return nil, err
			}
			if d, ok := endTok.(json.Delim); !ok || d != '}' {
				return nil, fmt.Errorf("expected closing '}' in JSON object, got %v", endTok)
			}
			return obj, nil
		case '[':
			arr := make([]any, 0)
			for dec.More() {
				val, err := decodeOrderedValue(dec)
				if err != nil {
					return nil, err
				}
				arr = append(arr, val)
			}
			endTok, err := dec.Token()
			if err != nil {
				return nil, err
			}
			if d, ok := endTok.(json.Delim); !ok || d != ']' {
				return nil, fmt.Errorf("expected closing ']' in JSON array, got %v", endTok)
			}
			return arr, nil
		default:
			return nil, fmt.Errorf("unexpected JSON delimiter %q", v)
		}
	case json.Number:
		s := v.String()
		if !strings.ContainsAny(s, ".eE") {
			if n, err := strconv.ParseInt(s, 10, 64); err == nil {
				return n, nil
			}
		}
		if f, err := strconv.ParseFloat(s, 64); err == nil {
			return f, nil
		}
		return s, nil
	default:
		return tok, nil
	}
}

func decodeOrderedJSON(data []byte) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	val, err := decodeOrderedValue(dec)
	if err != nil {
		return nil, err
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, fmt.Errorf("unexpected trailing JSON content")
	}
	return val, nil
}

func orderedToPlain(v any) any {
	switch x := v.(type) {
	case schema.OrderedObj:
		m := make(map[string]any, len(x))
		for _, kv := range x {
			m[kv.Key] = orderedToPlain(kv.Value)
		}
		return m
	case *schema.OrderedObj:
		if x == nil {
			return nil
		}
		return orderedToPlain(*x)
	case []any:
		out := make([]any, len(x))
		for i, item := range x {
			out[i] = orderedToPlain(item)
		}
		return out
	default:
		return v
	}
}

func loadOrderedJSONLEvents(path string, missingOK bool) ([]schema.OrderedObj, []map[string]any, error) {
	f, err := os.Open(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			if missingOK {
				return []schema.OrderedObj{}, []map[string]any{}, nil
			}
			return nil, nil, fmt.Errorf("scenario file not found: %s: %w", path, err)
		}
		return nil, nil, err
	}
	defer f.Close()

	reader := bufio.NewReaderSize(f, 64*1024)
	orderedEvents := []schema.OrderedObj{}
	plainEvents := []map[string]any{}
	checkedFirst := false
	for {
		line, readErr := reader.ReadBytes('\n')
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			return nil, nil, fmt.Errorf("reading %s: %w", path, readErr)
		}
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) > 0 {
			if !checkedFirst {
				checkedFirst = true
				if trimmed[0] == '[' {
					if _, seekErr := f.Seek(0, io.SeekStart); seekErr != nil {
						return nil, nil, fmt.Errorf("seeking %s: %w", path, seekErr)
					}
					allBytes, err := io.ReadAll(f)
					if err != nil {
						return nil, nil, fmt.Errorf("reading %s: %w", path, err)
					}
					parsed, err := decodeOrderedJSON(allBytes)
					if err != nil {
						return nil, nil, fmt.Errorf("parsing JSON array %s: %w", path, err)
					}
					arr, ok := parsed.([]any)
					if !ok {
						if missingOK {
							return []schema.OrderedObj{}, []map[string]any{}, nil
						}
						return nil, nil, fmt.Errorf("unexpected JSON root in %s", path)
					}
					for i, elem := range arr {
						obj, ok := elem.(schema.OrderedObj)
						if !ok {
							return nil, nil, fmt.Errorf("expected JSON object at %s[%d], got %T", path, i, elem)
						}
						orderedEvents = append(orderedEvents, obj)
						plainEvents = append(plainEvents, orderedToPlain(obj).(map[string]any))
					}
					return orderedEvents, plainEvents, nil
				}
			}
			parsed, err := decodeOrderedJSON(trimmed)
			if err != nil {
				return nil, nil, fmt.Errorf("parsing NDJSON line in %s: %w", path, err)
			}
			obj, ok := parsed.(schema.OrderedObj)
			if !ok {
				return nil, nil, fmt.Errorf("expected JSON object line in %s, got %T", path, parsed)
			}
			orderedEvents = append(orderedEvents, obj)
			plainEvents = append(plainEvents, orderedToPlain(obj).(map[string]any))
		}
		if errors.Is(readErr, io.EOF) {
			break
		}
	}
	return orderedEvents, plainEvents, nil
}

func cloneOrderedObj(o schema.OrderedObj) schema.OrderedObj {
	if o == nil {
		return nil
	}
	cp := make(schema.OrderedObj, len(o))
	copy(cp, o)
	return cp
}

func asOrderedObj(v any) (schema.OrderedObj, bool) {
	switch o := v.(type) {
	case schema.OrderedObj:
		return o, true
	case *schema.OrderedObj:
		if o == nil {
			return nil, false
		}
		return *o, true
	default:
		return nil, false
	}
}

func mergeOrderedNodeUpdate(existing, update schema.OrderedObj) schema.OrderedObj {
	merged := cloneOrderedObj(existing)
	for _, kv := range update {
		if kv.Key != "metadata" && kv.Key != "spec" && kv.Key != "status" && kv.Value != nil {
			merged.Set(kv.Key, kv.Value)
		}
	}

	oldMetaRaw, _ := existing.Get("metadata")
	newMetaRaw, _ := update.Get("metadata")
	oldMeta, _ := asOrderedObj(oldMetaRaw)
	newMeta, _ := asOrderedObj(newMetaRaw)
	if len(oldMeta) > 0 || len(newMeta) > 0 {
		mergedMeta := cloneOrderedObj(oldMeta)
		for _, kv := range newMeta {
			if kv.Key == "labels" || kv.Key == "annotations" {
				if mv, ok := asOrderedObj(kv.Value); ok && len(mv) > 0 {
					oldSubRaw, _ := oldMeta.Get(kv.Key)
					oldSub, _ := asOrderedObj(oldSubRaw)
					mergedSub := cloneOrderedObj(oldSub)
					for _, skv := range mv {
						mergedSub.Set(skv.Key, skv.Value)
					}
					mergedMeta.Set(kv.Key, mergedSub)
				}
			} else if kv.Value != nil {
				mergedMeta.Set(kv.Key, kv.Value)
			}
		}
		merged.Set("metadata", mergedMeta)
	}

	oldSpecRaw, _ := existing.Get("spec")
	newSpecRaw, _ := update.Get("spec")
	oldSpec, _ := asOrderedObj(oldSpecRaw)
	newSpec, _ := asOrderedObj(newSpecRaw)
	if len(oldSpec) > 0 || len(newSpec) > 0 {
		mergedSpec := cloneOrderedObj(oldSpec)
		for _, kv := range newSpec {
			if kv.Value != nil {
				mergedSpec.Set(kv.Key, kv.Value)
			}
		}
		merged.Set("spec", mergedSpec)
	}

	oldStatusRaw, _ := existing.Get("status")
	newStatusRaw, _ := update.Get("status")
	oldStatus, _ := asOrderedObj(oldStatusRaw)
	newStatus, _ := asOrderedObj(newStatusRaw)
	if len(oldStatus) > 0 || len(newStatus) > 0 {
		mergedStatus := cloneOrderedObj(oldStatus)
		for _, kv := range newStatus {
			if kv.Key == "capacity" || kv.Key == "allocatable" {
				if stv, ok := asOrderedObj(kv.Value); ok && len(stv) > 0 {
					mergedStatus.Set(kv.Key, cloneOrderedObj(stv))
				}
			} else if kv.Value != nil {
				mergedStatus.Set(kv.Key, kv.Value)
			}
		}
		merged.Set("status", mergedStatus)
	}

	return merged
}

func asMap(v any) map[string]any {
	if v == nil {
		return nil
	}
	if m, ok := v.(map[string]any); ok {
		return m
	}
	if ms, ok := v.(map[string]string); ok {
		out := make(map[string]any, len(ms))
		for k, val := range ms {
			out[k] = val
		}
		return out
	}
	return nil
}

func asSlice(v any) []any {
	if v == nil {
		return nil
	}
	if s, ok := v.([]any); ok {
		return s
	}
	return nil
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
		return strconv.FormatFloat(x, 'g', -1, 64)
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
	case map[string]any:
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
	if v == nil {
		return 0, false
	}
	switch x := v.(type) {
	case bool:
		if x {
			return 1, true
		}
		return 0, true
	case int:
		return x, true
	case int64:
		return int(x), true
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return 0, false
		}
		return int(x), true
	case string:
		if n, err := strconv.Atoi(strings.TrimSpace(x)); err == nil {
			return n, true
		}
	}
	return 0, false
}

func asFloat(v any) (float64, bool) {
	if v == nil {
		return 0, false
	}
	switch x := v.(type) {
	case bool:
		return 0, false
	case int:
		return float64(x), true
	case int64:
		return float64(x), true
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return 0, false
		}
		return x, true
	case string:
		if f, err := strconv.ParseFloat(strings.TrimSpace(x), 64); err == nil && !math.IsNaN(f) && !math.IsInf(f, 0) {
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
