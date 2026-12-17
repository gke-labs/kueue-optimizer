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

// UnmarshalJSON decodes a JSON object into OrderedObj preserving key order.
func (o *OrderedObj) UnmarshalJSON(data []byte) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	if tok == nil {
		*o = nil
		return nil
	}
	delim, ok := tok.(json.Delim)
	if !ok || delim != '{' {
		return fmt.Errorf("expected JSON object for OrderedObj, got %v", tok)
	}
	var res OrderedObj
	for dec.More() {
		kTok, err := dec.Token()
		if err != nil {
			return err
		}
		key, ok := kTok.(string)
		if !ok {
			return fmt.Errorf("expected string key in OrderedObj, got %T", kTok)
		}
		var val any
		if err := dec.Decode(&val); err != nil {
			return err
		}
		res.Set(key, normalizeJSONValue(val))
	}
	if _, err := dec.Token(); err != nil {
		return err
	}
	*o = res
	return nil
}

func normalizeJSONValue(v any) any {
	switch x := v.(type) {
	case json.Number:
		s := x.String()
		if !strings.ContainsAny(s, ".eE") {
			if n, err := strconv.ParseInt(s, 10, 64); err == nil {
				return n
			}
		}
		if f, err := strconv.ParseFloat(s, 64); err == nil {
			return f
		}
		return s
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

// LoadJSONLEvents reads an NDJSON file one line at a time, also supporting legacy JSON array files.
// Integer JSON numbers are preserved as int64 and floating-point numbers as float64.
func LoadJSONLEvents(path string, missingOK bool) ([]map[string]any, error) {
	f, err := os.Open(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			if missingOK {
				return []map[string]any{}, nil
			}
			return nil, fmt.Errorf("scenario file not found: %s: %w", path, err)
		}
		return nil, err
	}
	defer f.Close()

	reader := bufio.NewReaderSize(f, 64*1024)
	events := []map[string]any{}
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
					parsed, err := decodeNormalizedJSON(allBytes)
					if err != nil {
						return nil, fmt.Errorf("parsing JSON array %s: %w", path, err)
					}
					arr, ok := parsed.([]any)
					if !ok {
						if missingOK {
							return []map[string]any{}, nil
						}
						return nil, fmt.Errorf("unexpected JSON root in %s", path)
					}
					out := make([]map[string]any, 0, len(arr))
					for i, elem := range arr {
						m, ok := elem.(map[string]any)
						if !ok {
							return nil, fmt.Errorf("expected JSON object at %s[%d], got %T", path, i, elem)
						}
						out = append(out, m)
					}
					return out, nil
				}
			}
			parsed, err := decodeNormalizedJSON(trimmed)
			if err != nil {
				return nil, fmt.Errorf("parsing NDJSON line in %s: %w", path, err)
			}
			m, ok := parsed.(map[string]any)
			if !ok {
				return nil, fmt.Errorf("expected JSON object line in %s, got %T", path, parsed)
			}
			events = append(events, m)
		}
		if errors.Is(readErr, io.EOF) {
			break
		}
	}
	return events, nil
}
