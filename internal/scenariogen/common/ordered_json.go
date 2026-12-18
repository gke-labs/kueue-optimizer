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

// Package common provides shared deterministic builders and JSON Lines helpers
// for scenario generators.
package common

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// KV is a single key/value pair used to construct JSONObj values concisely.
type KV struct {
	Key   string
	Value any
}

// JSONObj is a JSON object backed by map[string]any with convenience accessors.
// Standard encoding/json serializes map keys in deterministic sorted order.
type JSONObj map[string]any

// OrderedObj is an alias for JSONObj retained for generator call sites.
type OrderedObj = JSONObj

// K creates a KV entry for constructing JSONObj literals.
func K(key string, val any) KV {
	return KV{Key: key, Value: val}
}

// Obj creates a JSONObj from the given key/value entries.
func Obj(kvs ...KV) JSONObj {
	out := make(JSONObj, len(kvs))
	for _, kv := range kvs {
		out[kv.Key] = kv.Value
	}
	return out
}

// Set stores value under key, initializing the map if nil.
func (o *JSONObj) Set(key string, value any) {
	if *o == nil {
		*o = make(JSONObj)
	}
	(*o)[key] = value
}

// Get looks up key in o and returns its value and whether it was found.
func (o JSONObj) Get(key string) (any, bool) {
	v, ok := o[key]
	return v, ok
}

// Has reports whether key is present in o.
func (o JSONObj) Has(key string) bool {
	_, ok := o[key]
	return ok
}

// GetString returns the string value stored under key, or "" if absent or not a string.
func (o JSONObj) GetString(key string) string {
	return schema.AsString(o[key])
}

// GetInt returns the integer value stored under key, or (0, false) if absent or not numeric.
func (o JSONObj) GetInt(key string) (int, bool) {
	v, ok := o[key]
	if !ok {
		return 0, false
	}
	return schema.AsInt(v)
}

// GetObj returns the nested JSONObj stored under key.
func (o JSONObj) GetObj(key string) (JSONObj, bool) {
	v, ok := o[key]
	if !ok {
		return nil, false
	}
	switch x := v.(type) {
	case JSONObj:
		return x, x != nil
	case *JSONObj:
		if x == nil {
			return nil, false
		}
		return *x, *x != nil
	case map[string]any:
		if x == nil {
			return nil, false
		}
		return JSONObj(x), true
	default:
		return nil, false
	}
}

// Delete removes key from o if present, returning whether it existed.
func (o *JSONObj) Delete(key string) bool {
	if o == nil || *o == nil {
		return false
	}
	if _, ok := (*o)[key]; !ok {
		return false
	}
	delete(*o, key)
	return true
}

// Merge copies all key/value pairs from other into o, initializing o if nil.
func (o *JSONObj) Merge(other JSONObj) *JSONObj {
	if len(other) == 0 {
		return o
	}
	if *o == nil {
		*o = make(JSONObj, len(other))
	}
	maps.Copy(*o, other)
	return o
}

// Clone returns a shallow copy of o, preserving nil.
func (o JSONObj) Clone() JSONObj {
	if o == nil {
		return nil
	}
	return maps.Clone(o)
}

// DeepClone returns a recursive deep copy of o, preserving nil.
func (o JSONObj) DeepClone() JSONObj {
	if o == nil {
		return nil
	}
	out := make(JSONObj, len(o))
	for k, v := range o {
		out[k] = deepCopyValue(v)
	}
	return out
}

func deepCopyValue(v any) any {
	switch x := v.(type) {
	case JSONObj:
		return x.DeepClone()
	case *JSONObj:
		if x == nil {
			return (*JSONObj)(nil)
		}
		cp := x.DeepClone()
		return &cp
	case []JSONObj:
		if x == nil {
			return ([]JSONObj)(nil)
		}
		out := make([]JSONObj, len(x))
		for i := range x {
			out[i] = x[i].DeepClone()
		}
		return out
	case []*JSONObj:
		if x == nil {
			return ([]*JSONObj)(nil)
		}
		out := make([]*JSONObj, len(x))
		for i, item := range x {
			if item != nil {
				cp := item.DeepClone()
				out[i] = &cp
			}
		}
		return out
	case map[string]any:
		if x == nil {
			return (map[string]any)(nil)
		}
		out := make(map[string]any, len(x))
		for k, val := range x {
			out[k] = deepCopyValue(val)
		}
		return out
	case []any:
		if x == nil {
			return ([]any)(nil)
		}
		out := make([]any, len(x))
		for i, item := range x {
			out[i] = deepCopyValue(item)
		}
		return out
	case []map[string]any:
		if x == nil {
			return ([]map[string]any)(nil)
		}
		out := make([]map[string]any, len(x))
		for i, item := range x {
			if item != nil {
				out[i] = deepCopyValue(item).(map[string]any)
			}
		}
		return out
	default:
		return schema.DeepCopy(v)
	}
}

// ToPlainMap recursively converts o into a plain map[string]any for validators or YAML callers.
func (o JSONObj) ToPlainMap() map[string]any {
	out := make(map[string]any, len(o))
	for k, v := range o {
		out[k] = toPlainValue(v)
	}
	return out
}

func toPlainValue(v any) any {
	switch x := v.(type) {
	case JSONObj:
		if x == nil {
			return nil
		}
		return x.ToPlainMap()
	case *JSONObj:
		if x == nil || *x == nil {
			return nil
		}
		return x.ToPlainMap()
	case []JSONObj:
		if x == nil {
			return nil
		}
		out := make([]any, len(x))
		for i := range x {
			if x[i] != nil {
				out[i] = x[i].ToPlainMap()
			}
		}
		return out
	case []*JSONObj:
		if x == nil {
			return nil
		}
		out := make([]any, len(x))
		for i, item := range x {
			if item != nil && *item != nil {
				out[i] = item.ToPlainMap()
			}
		}
		return out
	case map[string]any:
		if x == nil {
			return nil
		}
		out := make(map[string]any, len(x))
		for k, val := range x {
			out[k] = toPlainValue(val)
		}
		return out
	case []any:
		if x == nil {
			return nil
		}
		out := make([]any, len(x))
		for i, item := range x {
			out[i] = toPlainValue(item)
		}
		return out
	case []string:
		if x == nil {
			return nil
		}
		out := make([]any, len(x))
		for i, s := range x {
			out[i] = s
		}
		return out
	default:
		return v
	}
}

// EqualOrderedObj reports whether two JSONObj values serialize to identical JSON.
func EqualOrderedObj(a, b JSONObj) bool {
	if len(a) != len(b) {
		return false
	}
	ba, errA := schema.MarshalJSONNoEscape(a)
	bb, errB := schema.MarshalJSONNoEscape(b)
	if errA != nil || errB != nil {
		return false
	}
	return bytes.Equal(ba, bb)
}

// FormatJSONL serializes records into compact newline-terminated JSON Lines using
// standard Go encoding/json (deterministic sorted map keys, HTML unescaped).
// An empty slice produces an empty string (0 bytes).
func FormatJSONL(records []JSONObj) (string, error) {
	if len(records) == 0 {
		return "", nil
	}
	var buf bytes.Buffer
	buf.Grow(len(records) * 256)
	for _, rec := range records {
		b, err := schema.MarshalJSONNoEscape(rec)
		if err != nil {
			return "", err
		}
		buf.Write(b)
		buf.WriteByte('\n')
	}
	return buf.String(), nil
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
