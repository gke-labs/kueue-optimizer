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
	"slices"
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
type OrderedObj = schema.OrderedObj

// K creates a KV entry for constructing OrderedObj literals.
func K(key string, val any) KV {
	return schema.K(key, val)
}

// Obj creates an OrderedObj value from the given key/value entries in insertion order.
func Obj(kvs ...KV) OrderedObj {
	if len(kvs) == 0 {
		return OrderedObj{}
	}
	out := make(OrderedObj, len(kvs))
	copy(out, kvs)
	return out
}

// EqualOrderedObj reports whether two OrderedObj values serialize to identical JSON.
func EqualOrderedObj(a, b OrderedObj) bool {
	return schema.EqualOrderedObj(a, b)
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

// FormatJSONL serializes records into compact newline-terminated JSON Lines using
// Python json.dumps(..., ensure_ascii=True, separators=(",", ":")) semantics.
// An empty slice produces an empty string (0 bytes).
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

// PyFormatG formats v with 6 significant digits matching Python's "{:g}" format specifier.
func PyFormatG(v float64) string {
	return strconv.FormatFloat(v, 'g', 6, 64)
}

// WriteTextIfChanged writes content to path only when the file is missing or its
// bytes differ, returning true if written. Writes are staged via a temporary file
// in the target directory and atomically renamed into place.
func WriteTextIfChanged(path string, content string) (bool, error) {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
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
	tmpFile, err := os.CreateTemp(dir, ".tmp-*")
	if err != nil {
		return false, fmt.Errorf("creating temp file for %s: %w", path, err)
	}
	tmpName := tmpFile.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()
	if _, err := tmpFile.WriteString(content); err != nil {
		_ = tmpFile.Close()
		return false, fmt.Errorf("writing temp file for %s: %w", path, err)
	}
	if err := tmpFile.Chmod(0o644); err != nil {
		_ = tmpFile.Close()
		return false, fmt.Errorf("setting permissions on temp file for %s: %w", path, err)
	}
	if err := tmpFile.Close(); err != nil {
		return false, fmt.Errorf("closing temp file for %s: %w", path, err)
	}
	if err := os.Rename(tmpName, path); err != nil {
		return false, fmt.Errorf("renaming temp file to %s: %w", path, err)
	}
	cleanup = false
	return true, nil
}

// WriteFilesSorted writes a relative-POSIX-path -> content map into baseDir in
// deterministic sorted path order, returning the number of created or updated files.
func WriteFilesSorted(baseDir string, files map[string]string) (int, error) {
	keys := make([]string, 0, len(files))
	for k := range files {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	written := 0
	for _, rel := range keys {
		fullPath := filepath.Join(baseDir, filepath.FromSlash(rel))
		changed, err := WriteTextIfChanged(fullPath, files[rel])
		if err != nil {
			return written, fmt.Errorf("write %s: %w", fullPath, err)
		}
		if changed {
			written++
		}
	}
	return written, nil
}

// IntPtr returns a pointer to v.
func IntPtr(v int) *int { return &v }

// BoolPtr returns a pointer to v.
func BoolPtr(v bool) *bool { return &v }

// StrPtr returns a pointer to v.
func StrPtr(v string) *string { return &v }

// Float64Ptr returns a pointer to v.
func Float64Ptr(v float64) *float64 { return &v }
