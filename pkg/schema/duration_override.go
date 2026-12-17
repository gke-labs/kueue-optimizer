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
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

// NamespaceNameKey uniquely keys a namespaced object or workload.
type NamespaceNameKey struct {
	Namespace string
	Name      string
}

// OwnerKindNameKey uniquely keys a namespaced object by (namespace, kind, name).
type OwnerKindNameKey struct {
	Namespace string
	Kind      string
	Name      string
}

// InterruptedDurationOverride holds explicit true-length overrides for workloads
// that only recorded PartialExecution events.
type InterruptedDurationOverride struct {
	GlobalDurationSec *float64
	ByKey             map[string]float64
}

// Lookup resolves the highest-priority override matching (namespace, ownerKind, ownerName, workloadName).
func (o *InterruptedDurationOverride) Lookup(namespace, ownerKind, ownerName, workloadName string) (float64, bool) {
	if o == nil {
		return 0, false
	}
	candidates := make([]string, 0, 5)
	if ownerKind != "" && namespace != "" && ownerName != "" {
		candidates = append(candidates, ownerKind+"/"+namespace+"/"+ownerName)
	}
	if namespace != "" && ownerName != "" {
		candidates = append(candidates, namespace+"/"+ownerName)
	}
	if ownerName != "" {
		candidates = append(candidates, ownerName)
	}
	if namespace != "" && workloadName != "" {
		candidates = append(candidates, namespace+"/"+workloadName)
	}
	if workloadName != "" {
		candidates = append(candidates, workloadName)
	}
	for _, cand := range candidates {
		if val, ok := o.ByKey[cand]; ok {
			return val, true
		}
	}
	if val, ok := o.ByKey["*"]; ok {
		return val, true
	}
	if o.GlobalDurationSec != nil {
		return *o.GlobalDurationSec, true
	}
	return 0, false
}

// ParseInterruptedDurationOverride parses --interrupted-duration-override from a scalar duration,
// key=duration pairs, an inline JSON object, a JSON file (@path.json / *.json / existing file), or a map.
func ParseInterruptedDurationOverride(raw any) (*InterruptedDurationOverride, error) {
	if raw == nil {
		return nil, nil
	}
	switch v := raw.(type) {
	case *InterruptedDurationOverride:
		return v, nil
	case InterruptedDurationOverride:
		cp := v
		return &cp, nil
	case bool:
		return nil, fmt.Errorf("--interrupted-duration-override must be a duration, not boolean %v", v)
	case map[string]any:
		parsedMap := make(map[string]float64, len(v))
		for k, val := range v {
			kClean := strings.TrimSpace(k)
			if kClean == "" {
				return nil, fmt.Errorf("empty workload key in --interrupted-duration-override: %v", v)
			}
			if _, isBool := val.(bool); isBool {
				return nil, fmt.Errorf("invalid boolean duration override for %q: %v", k, val)
			}
			dur, ok, err := ParseDurationSeconds(val)
			if err != nil || !ok || math.IsNaN(dur) || math.IsInf(dur, 0) || dur <= 0 {
				return nil, fmt.Errorf("invalid duration override for %q: %v", k, val)
			}
			parsedMap[kClean] = dur
		}
		return &InterruptedDurationOverride{ByKey: parsedMap}, nil
	case map[string]float64:
		m := make(map[string]any, len(v))
		for k, val := range v {
			m[k] = val
		}
		return ParseInterruptedDurationOverride(m)
	case map[string]string:
		m := make(map[string]any, len(v))
		for k, val := range v {
			m[k] = val
		}
		return ParseInterruptedDurationOverride(m)
	}
	if val, ok := rawNumericToFloat(raw); ok {
		if math.IsNaN(val) || math.IsInf(val, 0) || val <= 0 {
			return nil, fmt.Errorf("--interrupted-duration-override must be a finite duration > 0 (got %v)", raw)
		}
		return &InterruptedDurationOverride{GlobalDurationSec: &val}, nil
	}

	text := strings.TrimSpace(fmt.Sprint(raw))
	if text == "" {
		return nil, nil
	}
	candPath := text
	if strings.HasPrefix(text, "@") {
		candPath = strings.TrimSpace(text[1:])
	}
	fi, statErr := os.Stat(candPath)
	isFile := statErr == nil && !fi.IsDir()
	if strings.HasPrefix(text, "@") || strings.EqualFold(filepath.Ext(candPath), ".json") || isFile {
		if !isFile {
			return nil, fmt.Errorf("interrupted duration override file not found: %s", candPath)
		}
		data, err := os.ReadFile(candPath)
		if err != nil {
			return nil, fmt.Errorf("reading interrupted duration override file %s: %w", candPath, err)
		}
		loaded, err := decodeNormalizedJSON(data)
		if err != nil {
			return nil, fmt.Errorf("parsing interrupted duration override JSON file %s: %w", candPath, err)
		}
		obj, ok := loaded.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("interrupted duration override JSON file %s must contain a JSON object", candPath)
		}
		return ParseInterruptedDurationOverride(obj)
	}

	if strings.HasPrefix(text, "{") {
		loaded, err := decodeNormalizedJSON([]byte(text))
		if err != nil {
			return nil, fmt.Errorf("parsing inline --interrupted-duration-override JSON: %w", err)
		}
		obj, ok := loaded.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("inline --interrupted-duration-override JSON must be an object")
		}
		return ParseInterruptedDurationOverride(obj)
	}

	if strings.Contains(text, "=") {
		parsedPairs := make(map[string]float64)
		for _, part := range strings.Split(text, ",") {
			tok := strings.TrimSpace(part)
			if tok == "" {
				continue
			}
			k, v, ok := strings.Cut(tok, "=")
			if !ok {
				return nil, fmt.Errorf("invalid key=duration entry in --interrupted-duration-override: %q", tok)
			}
			kClean := strings.TrimSpace(k)
			if kClean == "" {
				return nil, fmt.Errorf("empty workload key in --interrupted-duration-override: %q", tok)
			}
			dur, hasDur, err := ParseDurationSeconds(strings.TrimSpace(v))
			if err != nil || !hasDur || math.IsNaN(dur) || math.IsInf(dur, 0) || dur <= 0 {
				return nil, fmt.Errorf("invalid duration for %q in --interrupted-duration-override: %q", kClean, v)
			}
			parsedPairs[kClean] = dur
		}
		return &InterruptedDurationOverride{ByKey: parsedPairs}, nil
	}

	scalar, hasScalar, err := ParseDurationSeconds(text)
	if err != nil || !hasScalar || math.IsNaN(scalar) || math.IsInf(scalar, 0) || scalar <= 0 {
		return nil, fmt.Errorf("invalid --interrupted-duration-override value: %q", raw)
	}
	return &InterruptedDurationOverride{GlobalDurationSec: &scalar}, nil
}

// ResolveDurationOptions configures precedence overrides for interrupted-only workloads.
type ResolveDurationOptions struct {
	InterruptedDurationMultiplier *float64
	InterruptedDurationOverride   *InterruptedDurationOverride
	WorkflowTrueDurationSec       *float64
	WorkflowMissingMultiplier     *float64
}

// ResolvedDurationSec resolves the workload's execution duration in seconds using the 5-tier precedence chain.
func (w *WorkloadExecutionInfo) ResolvedDurationSec(defaultSec float64, opts *ResolveDurationOptions) (float64, error) {
	if w.FullDurationSec != nil && *w.FullDurationSec >= 0 {
		return *w.FullDurationSec, nil
	}
	if len(w.PartialDurationsSec) == 0 {
		return defaultSec, nil
	}
	observedPartial := slices.Max(w.PartialDurationsSec)
	basePartial := observedPartial
	if basePartial <= 0 {
		basePartial = defaultSec
	}
	displayName := w.OwnerName
	if displayName == "" {
		displayName = w.WorkloadName
	}

	if opts != nil && opts.InterruptedDurationOverride != nil {
		if ov, ok := opts.InterruptedDurationOverride.Lookup(w.Namespace, w.OwnerKind, w.OwnerName, w.WorkloadName); ok {
			if ov <= observedPartial {
				return 0, fmt.Errorf(
					"interrupted duration override (%.2fs) for workload %s/%s must be strictly longer than its interrupted recording (%.2fs).",
					ov, w.Namespace, displayName, observedPartial,
				)
			}
			return ov, nil
		}
	}

	candTrue := w.TrueDurationSec
	if opts != nil && opts.WorkflowTrueDurationSec != nil && *opts.WorkflowTrueDurationSec > 0 {
		candTrue = opts.WorkflowTrueDurationSec
	}
	if candTrue != nil && *candTrue > 0 {
		if *candTrue <= observedPartial {
			return 0, fmt.Errorf(
				"trueDurationSeconds (%.2fs) for workload %s/%s must be strictly longer than its interrupted recording (%.2fs).",
				*candTrue, w.Namespace, displayName, observedPartial,
			)
		}
		return *candTrue, nil
	}

	var effMult float64
	switch {
	case opts != nil && opts.InterruptedDurationMultiplier != nil:
		if *opts.InterruptedDurationMultiplier <= 1.0 {
			return 0, fmt.Errorf(
				"--interrupted-duration-multiplier must be > 1.0 so interrupted workloads replay longer than their interrupted recording (got %v).",
				*opts.InterruptedDurationMultiplier,
			)
		}
		effMult = *opts.InterruptedDurationMultiplier
	case opts != nil && opts.WorkflowMissingMultiplier != nil && *opts.WorkflowMissingMultiplier > 1.0:
		effMult = *opts.WorkflowMissingMultiplier
	case w.MissingDurationMultiplier != nil && *w.MissingDurationMultiplier > 1.0:
		effMult = *w.MissingDurationMultiplier
	case w.HasExternalInterruption():
		effMult = DefaultInterruptedDurationMultiplier
	default:
		effMult = 1.0
	}
	return basePartial * effMult, nil
}

func asMap(v any) map[string]any {
	switch m := v.(type) {
	case map[string]any:
		return m
	case map[string]string:
		if m == nil {
			return nil
		}
		out := make(map[string]any, len(m))
		for k, val := range m {
			out[k] = val
		}
		return out
	case OrderedObj:
		out := make(map[string]any, len(m))
		for _, kv := range m {
			out[kv.Key] = kv.Value
		}
		return out
	case *OrderedObj:
		if m == nil {
			return nil
		}
		out := make(map[string]any, len(*m))
		for _, kv := range *m {
			out[kv.Key] = kv.Value
		}
		return out
	default:
		return nil
	}
}

func asAnySlice(v any) ([]any, bool) {
	switch s := v.(type) {
	case []any:
		return s, true
	case []map[string]any:
		out := make([]any, len(s))
		for i, item := range s {
			out[i] = item
		}
		return out, true
	case []string:
		out := make([]any, len(s))
		for i, item := range s {
			out[i] = item
		}
		return out, true
	default:
		return nil, false
	}
}

func asString(v any) string {
	if v == nil {
		return ""
	}
	if s, ok := v.(string); ok {
		return s
	}
	if b, ok := v.(bool); ok && !b {
		return ""
	}
	return fmt.Sprint(v)
}

func asInt(v any) (int, bool) {
	if v == nil {
		return 0, false
	}
	if _, isBool := v.(bool); isBool {
		return 0, false
	}
	if f, ok := rawNumericToFloat(v); ok && !math.IsNaN(f) && !math.IsInf(f, 0) {
		return int(f), true
	}
	if s, ok := v.(string); ok {
		if n, err := strconv.Atoi(strings.TrimSpace(s)); err == nil {
			return n, true
		}
	}
	return 0, false
}

func asFloat(v any) (float64, bool) {
	if v == nil {
		return 0, false
	}
	if _, isBool := v.(bool); isBool {
		return 0, false
	}
	if f, ok := rawNumericToFloat(v); ok && !math.IsNaN(f) && !math.IsInf(f, 0) {
		return f, true
	}
	if s, ok := v.(string); ok {
		if f, err := strconv.ParseFloat(strings.TrimSpace(s), 64); err == nil && !math.IsNaN(f) && !math.IsInf(f, 0) {
			return f, true
		}
	}
	return 0, false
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
	default:
		if f, ok := rawNumericToFloat(v); ok {
			return f != 0
		}
		return true
	}
}
