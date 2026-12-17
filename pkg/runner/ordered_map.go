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
	"maps"
	"slices"
)

// orderedMap preserves insertion order with Python dict semantics:
// updating an existing key preserves its position, while deleting a key removes
// it from the order slice so a subsequent re-insertion appends it at the end.
type orderedMap[K comparable, V any] struct {
	vals  map[K]V
	order []K
}

func newOrderedMap[K comparable, V any]() *orderedMap[K, V] {
	return &orderedMap[K, V]{
		vals: make(map[K]V),
	}
}

func (m *orderedMap[K, V]) Set(k K, v V) {
	if m.vals == nil {
		m.vals = make(map[K]V)
	}
	if _, exists := m.vals[k]; !exists {
		m.order = append(m.order, k)
	}
	m.vals[k] = v
}

func (m *orderedMap[K, V]) Delete(k K) {
	if m == nil || m.vals == nil {
		return
	}
	if _, exists := m.vals[k]; !exists {
		return
	}
	delete(m.vals, k)
	m.order = slices.DeleteFunc(m.order, func(cur K) bool { return cur == k })
}

func (m *orderedMap[K, V]) Get(k K) V {
	if m == nil || m.vals == nil {
		var zero V
		return zero
	}
	return m.vals[k]
}

func (m *orderedMap[K, V]) Lookup(k K) (V, bool) {
	if m == nil || m.vals == nil {
		var zero V
		return zero, false
	}
	v, ok := m.vals[k]
	return v, ok
}

func (m *orderedMap[K, V]) Has(k K) bool {
	if m == nil || m.vals == nil {
		return false
	}
	_, ok := m.vals[k]
	return ok
}

func (m *orderedMap[K, V]) Len() int {
	if m == nil {
		return 0
	}
	return len(m.vals)
}

func (m *orderedMap[K, V]) Keys() []K {
	if m == nil || len(m.order) == 0 {
		return nil
	}
	return append([]K(nil), m.order...)
}

func (m *orderedMap[K, V]) Values() []V {
	if m == nil || len(m.order) == 0 {
		return nil
	}
	out := make([]V, 0, len(m.order))
	for _, k := range m.order {
		if v, ok := m.vals[k]; ok {
			out = append(out, v)
		}
	}
	return out
}

// RawMap returns the underlying map for read-only consumers (e.g. topology builders).
func (m *orderedMap[K, V]) RawMap() map[K]V {
	if m == nil || m.vals == nil {
		return map[K]V{}
	}
	return m.vals
}

// CloneMap returns a shallow copy of the key-value entries as a plain map.
func (m *orderedMap[K, V]) CloneMap() map[K]V {
	if m == nil || len(m.vals) == 0 {
		return map[K]V{}
	}
	out := make(map[K]V, len(m.vals))
	maps.Copy(out, m.vals)
	return out
}
