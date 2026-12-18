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
	items := []map[string]any{}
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
			items = append(items, m)
		}
		if errors.Is(readErr, io.EOF) {
			break
		}
	}
	return items, nil
}
