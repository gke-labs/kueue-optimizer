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
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"strconv"
	"strings"
)

// PyFloat is a float64 that marshals to JSON using Python json.dumps formatting
// (preserving a ".0" suffix for integer-valued floats and scientific notation at <1e-4 or >=1e16).
type PyFloat float64

func formatPythonFloat(v float64) string {
	absV := math.Abs(v)
	if absV != 0 && (absV < 1e-4 || absV >= 1e16) {
		return strconv.FormatFloat(v, 'e', -1, 64)
	}
	s := strconv.FormatFloat(v, 'f', -1, 64)
	if !strings.Contains(s, ".") {
		s += ".0"
	}
	return s
}

// MarshalJSON formats PyFloat identically to Python's json.dumps for finite floats.
func (f PyFloat) MarshalJSON() ([]byte, error) {
	v := float64(f)
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return nil, fmt.Errorf("cannot marshal non-finite PyFloat %v to JSON", v)
	}
	return []byte(formatPythonFloat(v)), nil
}

// KV is a single ordered key/value entry inside an OrderedObj.
type KV struct {
	Key   string
	Value any
}

// OrderedObj is an insertion-ordered JSON object matching Python dict key-order semantics.
type OrderedObj []KV

// K creates a KV entry for constructing OrderedObj values.
func K(key string, val any) KV {
	return KV{Key: key, Value: val}
}

// Obj allocates an *OrderedObj from kvs in insertion order.
func Obj(kvs ...KV) *OrderedObj {
	out := make(OrderedObj, len(kvs))
	copy(out, kvs)
	return &out
}

// Set updates key in place if present, or appends a new entry preserving insertion order.
func (o *OrderedObj) Set(key string, value any) {
	for i := range *o {
		if (*o)[i].Key == key {
			(*o)[i].Value = value
			return
		}
	}
	*o = append(*o, KV{Key: key, Value: value})
}

// Get looks up key in o and returns its value and whether it was found.
func (o OrderedObj) Get(key string) (any, bool) {
	for _, kv := range o {
		if kv.Key == key {
			return kv.Value, true
		}
	}
	return nil, false
}

// Has reports whether key is present in o.
func (o OrderedObj) Has(key string) bool {
	_, ok := o.Get(key)
	return ok
}

// GetString returns the string value stored under key, or "" if absent or not a string.
func (o OrderedObj) GetString(key string) string {
	v, ok := o.Get(key)
	if !ok {
		return ""
	}
	return AsString(v)
}

// GetInt returns the integer value stored under key, or (0, false) if absent or not numeric.
func (o OrderedObj) GetInt(key string) (int, bool) {
	v, ok := o.Get(key)
	if !ok {
		return 0, false
	}
	return AsInt(v)
}

// GetObj returns the nested OrderedObj stored under key.
func (o OrderedObj) GetObj(key string) (OrderedObj, bool) {
	v, ok := o.Get(key)
	if !ok {
		return nil, false
	}
	return AsOrderedObj(v)
}

// AsOrderedObj extracts an OrderedObj from an OrderedObj or *OrderedObj value.
func AsOrderedObj(v any) (OrderedObj, bool) {
	switch x := v.(type) {
	case OrderedObj:
		return x, true
	case *OrderedObj:
		if x == nil {
			return nil, false
		}
		return *x, true
	default:
		return nil, false
	}
}

// Delete removes key from o if present, returning whether it existed.
func (o *OrderedObj) Delete(key string) bool {
	for i := range *o {
		if (*o)[i].Key == key {
			*o = append((*o)[:i], (*o)[i+1:]...)
			return true
		}
	}
	return false
}

// Merge applies other onto o using Python dict.update() semantics: existing keys
// are updated in place and new keys are appended in order.
func (o *OrderedObj) Merge(other OrderedObj) *OrderedObj {
	for _, kv := range other {
		o.Set(kv.Key, kv.Value)
	}
	return o
}

// Clone returns a shallow copy of o, preserving nil.
func (o OrderedObj) Clone() OrderedObj {
	if o == nil {
		return nil
	}
	out := make(OrderedObj, len(o))
	copy(out, o)
	return out
}

// DeepClone returns a recursive deep copy of o, preserving nil.
func (o OrderedObj) DeepClone() OrderedObj {
	if o == nil {
		return nil
	}
	out := make(OrderedObj, len(o))
	for i, kv := range o {
		out[i] = KV{Key: kv.Key, Value: DeepCopy(kv.Value)}
	}
	return out
}

// ToPlainMap recursively converts o into a plain map[string]any for validators or YAML callers.
func (o OrderedObj) ToPlainMap() map[string]any {
	out := make(map[string]any, len(o))
	for _, kv := range o {
		out[kv.Key] = OrderedToPlain(kv.Value)
	}
	return out
}

// OrderedToPlain recursively converts OrderedObj, *OrderedObj, slices, and PyFloat into
// plain Go maps, slices, and float64 scalars.
func OrderedToPlain(v any) any {
	switch x := v.(type) {
	case OrderedObj:
		return x.ToPlainMap()
	case *OrderedObj:
		if x == nil {
			return nil
		}
		return x.ToPlainMap()
	case []OrderedObj:
		out := make([]any, len(x))
		for i := range x {
			out[i] = x[i].ToPlainMap()
		}
		return out
	case []*OrderedObj:
		out := make([]any, len(x))
		for i, item := range x {
			if item != nil {
				out[i] = item.ToPlainMap()
			}
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, item := range x {
			out[i] = OrderedToPlain(item)
		}
		return out
	case []string:
		out := make([]any, len(x))
		for i, s := range x {
			out[i] = s
		}
		return out
	case PyFloat:
		return float64(x)
	default:
		return v
	}
}

// EqualOrderedObj reports whether two OrderedObj values serialize to identical JSON.
func EqualOrderedObj(a, b OrderedObj) bool {
	if len(a) != len(b) {
		return false
	}
	ba, errA := a.MarshalJSON()
	bb, errB := b.MarshalJSON()
	if errA != nil || errB != nil {
		return false
	}
	return bytes.Equal(ba, bb)
}

// MarshalJSONNoEscape encodes v as compact JSON without escaping HTML characters (<, >, &).
func MarshalJSONNoEscape(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	b := buf.Bytes()
	if len(b) > 0 && b[len(b)-1] == '\n' {
		b = b[:len(b)-1]
	}
	return b, nil
}

// MarshalJSON encodes OrderedObj preserving exact key insertion order.
func (o OrderedObj) MarshalJSON() ([]byte, error) {
	var buf bytes.Buffer
	buf.WriteByte('{')
	for i, kv := range o {
		if i > 0 {
			buf.WriteByte(',')
		}
		kb, err := MarshalJSONNoEscape(kv.Key)
		if err != nil {
			return nil, err
		}
		vb, err := MarshalJSONNoEscape(kv.Value)
		if err != nil {
			return nil, err
		}
		buf.Write(kb)
		buf.WriteByte(':')
		buf.Write(vb)
	}
	buf.WriteByte('}')
	return buf.Bytes(), nil
}

func isDecimalIntString(s string) bool {
	if len(s) == 0 {
		return false
	}
	i := 0
	if s[0] == '-' {
		if len(s) == 1 {
			return false
		}
		i = 1
	}
	for ; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func parseJSONNumber(num json.Number) any {
	s := num.String()
	if !strings.ContainsAny(s, ".eE") {
		if n, err := strconv.ParseInt(s, 10, 64); err == nil {
			return n
		}
		// Keep exact json.Number text for integers outside [math.MinInt64, math.MaxInt64]
		// so YAML serialization and downstream callers do not overflow int64 or lose digits.
		if isDecimalIntString(s) {
			return num
		}
	}
	if f, err := strconv.ParseFloat(s, 64); err == nil {
		if !math.IsNaN(f) && !math.IsInf(f, 0) {
			return f
		}
		return num
	} else if errors.Is(err, strconv.ErrRange) {
		return num
	}
	return s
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
			obj := make(OrderedObj, 0)
			indexByKey := make(map[string]int)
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
				if idx, exists := indexByKey[key]; exists {
					obj[idx].Value = val
				} else {
					indexByKey[key] = len(obj)
					obj = append(obj, KV{Key: key, Value: val})
				}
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
		return parseJSONNumber(v), nil
	default:
		return tok, nil
	}
}

// DecodeOrderedJSON recursively decodes JSON into OrderedObj (for objects), []any (for arrays),
// int64 (for integer numbers), float64 (for floating-point numbers), string, bool, or nil,
// preserving exact key insertion order at every nesting level.
func DecodeOrderedJSON(data []byte) (any, error) {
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

// UnmarshalJSON recursively decodes a JSON object into OrderedObj preserving key order.
func (o *OrderedObj) UnmarshalJSON(data []byte) error {
	val, err := DecodeOrderedJSON(data)
	if err != nil {
		return err
	}
	if val == nil {
		*o = nil
		return nil
	}
	obj, ok := val.(OrderedObj)
	if !ok {
		return fmt.Errorf("expected JSON object for OrderedObj, got %T", val)
	}
	*o = obj
	return nil
}

func normalizeJSONValue(v any) any {
	switch x := v.(type) {
	case json.Number:
		return parseJSONNumber(x)
	case map[string]any:
		for k, val := range x {
			x[k] = normalizeJSONValue(val)
		}
		return x
	case []any:
		for i, val := range x {
			x[i] = normalizeJSONValue(val)
		}
		return x
	default:
		return v
	}
}

func decodeNormalizedJSON(data []byte) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return nil, fmt.Errorf("unexpected trailing JSON content")
	}
	return normalizeJSONValue(v), nil
}

func loadJSONLItems[T any](
	path string,
	missingOK bool,
	decodeFn func([]byte) (any, error),
	convertElem func(any) (T, bool),
) ([]T, error) {
	f, err := os.Open(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			if missingOK {
				return []T{}, nil
			}
			return nil, fmt.Errorf("scenario file not found: %s: %w", path, err)
		}
		return nil, err
	}
	defer f.Close()

	reader := bufio.NewReaderSize(f, 64*1024)
	items := []T{}
	checkedFirst := false
	for {
		line, readErr := reader.ReadBytes('\n')
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			return nil, fmt.Errorf("reading %s: %w", path, readErr)
		}
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) > 0 {
			if !checkedFirst {
				checkedFirst = true
				if trimmed[0] == '[' {
					if _, seekErr := f.Seek(0, io.SeekStart); seekErr != nil {
						return nil, fmt.Errorf("seeking %s: %w", path, seekErr)
					}
					allBytes, err := io.ReadAll(f)
					if err != nil {
						return nil, fmt.Errorf("reading %s: %w", path, err)
					}
					parsed, err := decodeFn(allBytes)
					if err != nil {
						return nil, fmt.Errorf("parsing JSON array %s: %w", path, err)
					}
					arr, ok := parsed.([]any)
					if !ok {
						if missingOK {
							return []T{}, nil
						}
						return nil, fmt.Errorf("unexpected JSON root in %s", path)
					}
					out := make([]T, 0, len(arr))
					for i, elem := range arr {
						conv, ok := convertElem(elem)
						if !ok {
							return nil, fmt.Errorf("expected JSON object at %s[%d], got %T", path, i, elem)
						}
						out = append(out, conv)
					}
					return out, nil
				}
			}
			parsed, err := decodeFn(trimmed)
			if err != nil {
				return nil, fmt.Errorf("parsing NDJSON line in %s: %w", path, err)
			}
			conv, ok := convertElem(parsed)
			if !ok {
				return nil, fmt.Errorf("expected JSON object line in %s, got %T", path, parsed)
			}
			items = append(items, conv)
		}
		if errors.Is(readErr, io.EOF) {
			break
		}
	}
	return items, nil
}

// LoadJSONLEvents reads an NDJSON file one line at a time, also supporting legacy JSON array files.
// Integer JSON numbers are preserved as int64 and floating-point numbers as float64.
func LoadJSONLEvents(path string, missingOK bool) ([]map[string]any, error) {
	return loadJSONLItems(path, missingOK, decodeNormalizedJSON, func(v any) (map[string]any, bool) {
		m, ok := v.(map[string]any)
		return m, ok
	})
}

// LoadJSONLOrdered reads an NDJSON file (or legacy JSON array file) into recursively key-ordered
// *OrderedObj values, preserving integer numbers as int64 and floating-point numbers as float64.
func LoadJSONLOrdered(path string, missingOK bool) ([]*OrderedObj, error) {
	return loadJSONLItems(path, missingOK, DecodeOrderedJSON, func(v any) (*OrderedObj, bool) {
		obj, ok := v.(OrderedObj)
		if !ok {
			return nil, false
		}
		return &obj, true
	})
}
