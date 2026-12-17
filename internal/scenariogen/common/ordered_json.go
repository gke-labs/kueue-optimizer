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

// Package common provides shared deterministic builders, insertion-ordered JSON
// serialization, and an exact CPython 3.x MT19937 PRNG for scenario generators.
package common

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"unicode/utf16"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// KV is a single ordered key/value pair inside an OrderedObj.
type KV = schema.KV

// PyFloat formats floating-point values identically to Python's json.dumps
// (retaining a ".0" suffix for integral floats).
type PyFloat = schema.PyFloat

// OrderedObj is an insertion-ordered JSON object matching Python dict key-order
// and dict.update() semantics.
type OrderedObj []KV

// K creates a KV entry for constructing OrderedObj literals.
func K(key string, val any) KV {
	return KV{Key: key, Value: val}
}

// Obj creates an OrderedObj from the given key/value entries in insertion order.
func Obj(kvs ...KV) OrderedObj {
	if len(kvs) == 0 {
		return OrderedObj{}
	}
	out := make(OrderedObj, len(kvs))
	copy(out, kvs)
	return out
}

// Set updates key in place if it already exists, or appends it at the end.
func (o *OrderedObj) Set(key string, val any) *OrderedObj {
	for i := range *o {
		if (*o)[i].Key == key {
			(*o)[i].Value = val
			return o
		}
	}
	*o = append(*o, KV{Key: key, Value: val})
	return o
}

// Get returns the value stored under key and whether key was present.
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

// GetString returns the string value for key, or "" if absent or not a string.
func (o OrderedObj) GetString(key string) string {
	v, ok := o.Get(key)
	if !ok {
		return ""
	}
	s, _ := v.(string)
	return s
}

// GetInt returns the int value for key if present and an integer type.
func (o OrderedObj) GetInt(key string) (int, bool) {
	v, ok := o.Get(key)
	if !ok {
		return 0, false
	}
	switch x := v.(type) {
	case int:
		return x, true
	case int64:
		return int(x), true
	case int32:
		return int(x), true
	default:
		return 0, false
	}
}

// GetObj returns the nested OrderedObj stored under key.
func (o OrderedObj) GetObj(key string) (OrderedObj, bool) {
	v, ok := o.Get(key)
	if !ok {
		return nil, false
	}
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

// Delete removes key from o if present and reports whether it existed.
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
// are updated in their original position and new keys are appended in order.
func (o *OrderedObj) Merge(other OrderedObj) *OrderedObj {
	for _, kv := range other {
		o.Set(kv.Key, kv.Value)
	}
	return o
}

// Clone returns a shallow copy of o (matching Python dict(d)).
func (o OrderedObj) Clone() OrderedObj {
	if o == nil {
		return nil
	}
	out := make(OrderedObj, len(o))
	copy(out, o)
	return out
}

// DeepClone returns a recursive deep copy of o (matching Python copy.deepcopy(d)).
func (o OrderedObj) DeepClone() OrderedObj {
	if o == nil {
		return nil
	}
	out := make(OrderedObj, len(o))
	for i, kv := range o {
		out[i] = KV{Key: kv.Key, Value: deepCloneValue(kv.Value)}
	}
	return out
}

func deepCloneValue(v any) any {
	switch x := v.(type) {
	case OrderedObj:
		return x.DeepClone()
	case *OrderedObj:
		if x == nil {
			return (*OrderedObj)(nil)
		}
		c := x.DeepClone()
		return &c
	case []OrderedObj:
		if x == nil {
			return ([]OrderedObj)(nil)
		}
		out := make([]OrderedObj, len(x))
		for i := range x {
			out[i] = x[i].DeepClone()
		}
		return out
	case []any:
		if x == nil {
			return ([]any)(nil)
		}
		out := make([]any, len(x))
		for i := range x {
			out[i] = deepCloneValue(x[i])
		}
		return out
	case []string:
		if x == nil {
			return ([]string)(nil)
		}
		out := make([]string, len(x))
		copy(out, x)
		return out
	case map[string]string:
		if x == nil {
			return (map[string]string)(nil)
		}
		out := make(map[string]string, len(x))
		for k, val := range x {
			out[k] = val
		}
		return out
	case map[string]any:
		if x == nil {
			return (map[string]any)(nil)
		}
		out := make(map[string]any, len(x))
		for k, val := range x {
			out[k] = deepCloneValue(val)
		}
		return out
	default:
		return v
	}
}

// ToSchema converts o to schema.OrderedObj sharing the underlying slice.
func (o OrderedObj) ToSchema() schema.OrderedObj {
	return schema.OrderedObj(o)
}

// ToMap recursively converts o into a plain map[string]any for validators or YAML callers.
func (o OrderedObj) ToMap() map[string]any {
	out := make(map[string]any, len(o))
	for _, kv := range o {
		out[kv.Key] = toPlainValue(kv.Value)
	}
	return out
}

func toPlainValue(v any) any {
	switch x := v.(type) {
	case OrderedObj:
		return x.ToMap()
	case *OrderedObj:
		if x == nil {
			return nil
		}
		return x.ToMap()
	case []OrderedObj:
		out := make([]any, len(x))
		for i := range x {
			out[i] = x[i].ToMap()
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i := range x {
			out[i] = toPlainValue(x[i])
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

// MarshalJSON encodes o as compact JSON preserving exact key insertion order
// without HTML escaping, matching Python json.dumps(obj, separators=(",", ":")).
func (o OrderedObj) MarshalJSON() ([]byte, error) {
	var buf bytes.Buffer
	if err := appendOrderedObj(&buf, o); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func appendOrderedObj(buf *bytes.Buffer, o OrderedObj) error {
	buf.WriteByte('{')
	for i, kv := range o {
		if i > 0 {
			buf.WriteByte(',')
		}
		appendPyJSONString(buf, kv.Key)
		buf.WriteByte(':')
		if err := appendJSONValue(buf, kv.Value); err != nil {
			return err
		}
	}
	buf.WriteByte('}')
	return nil
}

func appendJSONValue(buf *bytes.Buffer, v any) error {
	switch x := v.(type) {
	case nil:
		buf.WriteString("null")
		return nil
	case OrderedObj:
		return appendOrderedObj(buf, x)
	case *OrderedObj:
		if x == nil {
			buf.WriteString("null")
			return nil
		}
		return appendOrderedObj(buf, *x)
	case schema.OrderedObj:
		return appendOrderedObj(buf, OrderedObj(x))
	case string:
		appendPyJSONString(buf, x)
		return nil
	case bool:
		if x {
			buf.WriteString("true")
		} else {
			buf.WriteString("false")
		}
		return nil
	case int:
		buf.WriteString(strconv.Itoa(x))
		return nil
	case int64:
		buf.WriteString(strconv.FormatInt(x, 10))
		return nil
	case int32:
		buf.WriteString(strconv.FormatInt(int64(x), 10))
		return nil
	case uint:
		buf.WriteString(strconv.FormatUint(uint64(x), 10))
		return nil
	case uint64:
		buf.WriteString(strconv.FormatUint(x, 10))
		return nil
	case PyFloat:
		b, err := x.MarshalJSON()
		if err != nil {
			return err
		}
		buf.Write(b)
		return nil
	case float64:
		b, err := PyFloat(x).MarshalJSON()
		if err != nil {
			return err
		}
		buf.Write(b)
		return nil
	case []string:
		if x == nil {
			buf.WriteString("null")
			return nil
		}
		buf.WriteByte('[')
		for i, s := range x {
			if i > 0 {
				buf.WriteByte(',')
			}
			appendPyJSONString(buf, s)
		}
		buf.WriteByte(']')
		return nil
	case []OrderedObj:
		if x == nil {
			buf.WriteString("null")
			return nil
		}
		buf.WriteByte('[')
		for i := range x {
			if i > 0 {
				buf.WriteByte(',')
			}
			if err := appendOrderedObj(buf, x[i]); err != nil {
				return err
			}
		}
		buf.WriteByte(']')
		return nil
	case []any:
		if x == nil {
			buf.WriteString("null")
			return nil
		}
		buf.WriteByte('[')
		for i := range x {
			if i > 0 {
				buf.WriteByte(',')
			}
			if err := appendJSONValue(buf, x[i]); err != nil {
				return err
			}
		}
		buf.WriteByte(']')
		return nil
	default:
		if m, ok := v.(json.Marshaler); ok {
			b, err := m.MarshalJSON()
			if err != nil {
				return err
			}
			buf.Write(b)
			return nil
		}
		b, err := schema.MarshalJSONNoEscape(v)
		if err != nil {
			return err
		}
		buf.Write(b)
		return nil
	}
}

const hexDigits = "0123456789abcdef"

// appendPyJSONString encodes s identically to Python's json.dumps(s, ensure_ascii=True).
func appendPyJSONString(buf *bytes.Buffer, s string) {
	buf.WriteByte('"')
	for _, r := range s {
		switch r {
		case '"':
			buf.WriteString(`\"`)
		case '\\':
			buf.WriteString(`\\`)
		case '\b':
			buf.WriteString(`\b`)
		case '\f':
			buf.WriteString(`\f`)
		case '\n':
			buf.WriteString(`\n`)
		case '\r':
			buf.WriteString(`\r`)
		case '\t':
			buf.WriteString(`\t`)
		default:
			if r < 0x20 {
				appendUnicodeEscape(buf, uint16(r))
			} else if r < 0x80 {
				buf.WriteByte(byte(r))
			} else if r <= 0xFFFF {
				appendUnicodeEscape(buf, uint16(r))
			} else {
				r1, r2 := utf16.EncodeRune(r)
				appendUnicodeEscape(buf, uint16(r1))
				appendUnicodeEscape(buf, uint16(r2))
			}
		}
	}
	buf.WriteByte('"')
}

func appendUnicodeEscape(buf *bytes.Buffer, u uint16) {
	buf.WriteString(`\u`)
	buf.WriteByte(hexDigits[(u>>12)&0xF])
	buf.WriteByte(hexDigits[(u>>8)&0xF])
	buf.WriteByte(hexDigits[(u>>4)&0xF])
	buf.WriteByte(hexDigits[u&0xF])
}

// FormatJSONL serializes records into compact newline-terminated JSON Lines.
// An empty slice produces an empty string (0 bytes), matching scenario_gen_common.format_jsonl.
func FormatJSONL(records []OrderedObj) (string, error) {
	if len(records) == 0 {
		return "", nil
	}
	var buf bytes.Buffer
	buf.Grow(len(records) * 256)
	for _, rec := range records {
		if err := appendOrderedObj(&buf, rec); err != nil {
			return "", err
		}
		buf.WriteByte('\n')
	}
	return buf.String(), nil
}

// WriteTextIfChanged writes content to path only when the file is missing or its
// bytes differ, returning true if written.
func WriteTextIfChanged(path string, content string) (bool, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return false, fmt.Errorf("creating parent directory for %s: %w", path, err)
	}
	info, err := os.Stat(path)
	if err == nil && info.Mode().IsRegular() {
		existing, readErr := os.ReadFile(path)
		if readErr != nil {
			return false, fmt.Errorf("reading %s: %w", path, readErr)
		}
		if string(existing) == content {
			return false, nil
		}
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		return false, fmt.Errorf("stating %s: %w", path, err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		return false, fmt.Errorf("writing %s: %w", path, err)
	}
	return true, nil
}

// IntPtr returns a pointer to v.
func IntPtr(v int) *int { return &v }

// BoolPtr returns a pointer to v.
func BoolPtr(v bool) *bool { return &v }

// StrPtr returns a pointer to v.
func StrPtr(v string) *string { return &v }

// Float64Ptr returns a pointer to v.
func Float64Ptr(v float64) *float64 { return &v }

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
