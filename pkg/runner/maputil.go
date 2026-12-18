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
	"math"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func copyUnstructured(u *unstructured.Unstructured) *unstructured.Unstructured {
	if u == nil {
		return nil
	}
	return &unstructured.Unstructured{Object: schema.DeepCopyMap(u.Object)}
}

func fmtCompactFloat(v float64) string {
	return strconv.FormatFloat(v, 'g', 6, 64)
}

// canonicalResourceProfile returns a deterministic sorted resource signature string
// used to group pods with identical non-ephemeral resource requests into PodSets.
func canonicalResourceProfile(reqs map[string]string) string {
	parsed := schema.ParseResourceStringMap(reqs)
	var parts []string
	for _, rk := range sortedMapKeys(parsed) {
		if rk == "pods" || rk == "ephemeral-storage" {
			continue
		}
		val := roundTo(parsed[rk], 6)
		if val > 0 {
			parts = append(parts, rk+"="+strconv.FormatFloat(val, 'g', -1, 64))
		}
	}
	return strings.Join(parts, ",")
}

// resolveCleanPath resolves p to an absolute path and dereferences existing symlinks.
func resolveCleanPath(p string) (string, error) {
	abs, err := filepath.Abs(p)
	if err != nil {
		return "", err
	}
	if eval, err := filepath.EvalSymlinks(abs); err == nil {
		return eval, nil
	}
	return abs, nil
}

func copyStringMap(m map[string]string) map[string]string {
	if len(m) == 0 {
		return map[string]string{}
	}
	return maps.Clone(m)
}

func sortedMapKeys[V any](m map[string]V) []string { return schema.SortedKeys(m) }

func sortedMapValues[V any](m map[string]V) []V {
	if len(m) == 0 {
		return nil
	}
	keys := schema.SortedKeys(m)
	out := make([]V, 0, len(keys))
	for _, k := range keys {
		out = append(out, m[k])
	}
	return out
}

func sortedNSNameKeys[V any](m map[schema.NamespaceNameKey]V) []schema.NamespaceNameKey {
	keys := make([]schema.NamespaceNameKey, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.SortFunc(keys, func(a, b schema.NamespaceNameKey) int {
		if c := strings.Compare(a.Namespace, b.Namespace); c != 0 {
			return c
		}
		return strings.Compare(a.Name, b.Name)
	})
	return keys
}

func roundTo(val float64, decimals int) float64 {
	pow := math.Pow(10, float64(decimals))
	return math.Round(val*pow) / pow
}
