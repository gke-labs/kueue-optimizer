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
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

var (
	// DNSLabelRe matches strict RFC 1123 DNS labels (1..63 lowercase [a-z0-9-]).
	DNSLabelRe = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$`)
	// DNSSubdomainRe matches Kubernetes RFC 1123 DNS subdomains (up to 253 chars).
	DNSSubdomainRe = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`)

	nonK8sNameRe       = regexp.MustCompile(`[^a-z0-9-]+`)
	digitsOnlyRe       = regexp.MustCompile(`^\d+$`)
	durationBareRe     = regexp.MustCompile(`^\+?(?:\d+(?:\.\d*)?|\.\d+)$`)
	durationTokenRe    = regexp.MustCompile(`(\d+(?:\.\d*)?|\.\d+)\s*(secs|sec|mins|min|hrs|hr|days|day|ms|ns|us|µs|μs|s|m|h|d)`)
	durationCompoundRe = regexp.MustCompile(`^\+?(?:(?:\d+(?:\.\d*)?|\.\d+)\s*(?:secs|sec|mins|min|hrs|hr|days|day|ms|ns|us|µs|μs|s|m|h|d)\s*)+$`)
	rfc3339FracRe      = regexp.MustCompile(`^(\d{4}-\d{2}-\d{2})[Tt ](\d{2}:\d{2}:\d{2})(?:\.(\d+))?(Z|z|[+-]\d{2}:\d{2})$`)
)

var durationUnitSeconds = map[string]float64{
	"ns":   1e-9,
	"us":   1e-6,
	"µs":   1e-6,
	"μs":   1e-6,
	"ms":   1e-3,
	"s":    1.0,
	"sec":  1.0,
	"secs": 1.0,
	"m":    60.0,
	"min":  60.0,
	"mins": 60.0,
	"h":    3600.0,
	"hr":   3600.0,
	"hrs":  3600.0,
	"d":    86400.0,
	"day":  86400.0,
	"days": 86400.0,
}

// EnvStr returns the trimmed value of environment variable name, or def when unset/blank.
func EnvStr(name, def string) string {
	val, ok := os.LookupEnv(name)
	if !ok {
		return def
	}
	if stripped := strings.TrimSpace(val); stripped != "" {
		return stripped
	}
	return def
}

// EnvInt parses an integer from environment variable name, returning def when unset/blank.
func EnvInt(name string, def int) (int, error) {
	val, ok := os.LookupEnv(name)
	if !ok || strings.TrimSpace(val) == "" {
		return def, nil
	}
	n, err := strconv.Atoi(strings.TrimSpace(val))
	if err != nil {
		return 0, fmt.Errorf("invalid integer for %s=%q: %w", name, val, err)
	}
	return n, nil
}

// EnvBool parses a boolean from environment variable name (1/true/yes/y/on), returning def when unset/blank.
func EnvBool(name string, def bool) bool {
	val, ok := os.LookupEnv(name)
	if !ok || strings.TrimSpace(val) == "" {
		return def
	}
	switch strings.ToLower(strings.TrimSpace(val)) {
	case "1", "true", "yes", "y", "on":
		return true
	default:
		return false
	}
}

// SplitCSVArg splits a comma-separated string into trimmed non-empty tokens, returning nil if empty.
func SplitCSVArg(val string) []string {
	if val == "" {
		return nil
	}
	var parts []string
	for _, p := range strings.Split(val, ",") {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			parts = append(parts, trimmed)
		}
	}
	if len(parts) == 0 {
		return nil
	}
	return parts
}

// ResolveFairSharingSetting resolves effective Fair Sharing (CLI > FAIR_SHARING env > scenarioDefault > true).
func ResolveFairSharingSetting(cliFairSharing *bool, skipChamberDeploy bool, scenarioDefault *bool) (bool, error) {
	envFS, hasKey := os.LookupEnv("FAIR_SHARING")
	hasEnvFS := hasKey && strings.TrimSpace(envFS) != ""
	if skipChamberDeploy && (cliFairSharing != nil || hasEnvFS) {
		return false, fmt.Errorf(
			"--fair-sharing / --no-fair-sharing (and FAIR_SHARING env var) cannot be combined with " +
				"--skip-chamber-deploy because Kueue's controller configuration is only applied when deploying a chamber.",
		)
	}
	if cliFairSharing != nil {
		return *cliFairSharing, nil
	}
	if hasEnvFS {
		return EnvBool("FAIR_SHARING", true), nil
	}
	if scenarioDefault != nil {
		return *scenarioDefault, nil
	}
	return true, nil
}

// ValidateDNSLabel validates that value is a strict RFC 1123 DNS label (1..63 lowercase [a-z0-9-]).
func ValidateDNSLabel(value, fieldDesc string) (string, error) {
	if fieldDesc == "" {
		fieldDesc = "Kubernetes name"
	}
	s := strings.TrimSpace(value)
	if s == "" || len(s) > 63 || !DNSLabelRe.MatchString(s) {
		return "", fmt.Errorf(
			"invalid %s %q: must be a valid RFC 1123 DNS label "+
				"(1..63 lowercase alphanumeric characters or '-', starting and ending with [a-z0-9]).",
			fieldDesc, value,
		)
	}
	return s, nil
}

// ValidateDNSSubdomain validates that value is a Kubernetes RFC 1123 DNS subdomain (1..253 chars).
func ValidateDNSSubdomain(value, fieldDesc string) (string, error) {
	if fieldDesc == "" {
		fieldDesc = "Kubernetes name"
	}
	s := strings.TrimSpace(value)
	if s == "" || len(s) > 253 || !DNSSubdomainRe.MatchString(s) {
		return "", fmt.Errorf(
			"invalid %s %q: must be a valid RFC 1123 DNS subdomain "+
				"(1..253 lowercase alphanumeric characters, '-' or '.', with each dot-separated segment "+
				"starting and ending with [a-z0-9]).",
			fieldDesc, value,
		)
	}
	return s, nil
}

// ValidateTCPPort validates that port is within 1..65535.
func ValidateTCPPort(port int, desc string) (int, error) {
	if port < 1 || port > 65535 {
		return 0, fmt.Errorf("%s port %d is outside valid TCP range (1..65535).", desc, port)
	}
	return port, nil
}

// SanitizeK8sName lowercases and sanitizes name into a Kubernetes-safe label truncated to maxLen (default 52).
func SanitizeK8sName(name string, maxLen int) string {
	if maxLen <= 0 {
		maxLen = 52
	}
	s := strings.Trim(nonK8sNameRe.ReplaceAllString(strings.ToLower(name), "-"), "-")
	if s == "" {
		s = "job"
	}
	if len(s) > maxLen {
		s = strings.TrimRight(s[:maxLen], "-")
	}
	return s
}

func rawNumericToFloat(raw any) (float64, bool) {
	switch v := raw.(type) {
	case int:
		return float64(v), true
	case int8:
		return float64(v), true
	case int16:
		return float64(v), true
	case int32:
		return float64(v), true
	case int64:
		return float64(v), true
	case uint:
		return float64(v), true
	case uint8:
		return float64(v), true
	case uint16:
		return float64(v), true
	case uint32:
		return float64(v), true
	case uint64:
		return float64(v), true
	case float32:
		return float64(v), true
	case float64:
		return v, true
	case PyFloat:
		return float64(v), true
	case json.Number:
		if f, err := v.Float64(); err == nil {
			return f, true
		}
	}
	return 0, false
}

// ParseDurationSeconds parses a non-negative duration (number or Go/human compound string like
// "300", "45s", "1m30s", "1h2m3.5s", "500ms", "2d12h") into seconds.
// Returns (0, false, nil) for nil or empty/whitespace strings.
func ParseDurationSeconds(raw any) (float64, bool, error) {
	if raw == nil {
		return 0, false, nil
	}
	if _, isBool := raw.(bool); isBool {
		return 0, false, fmt.Errorf("invalid duration '%v'. Expected non-negative seconds or duration string (e.g. 30s, 1m30s, 1h).", raw)
	}
	if val, ok := rawNumericToFloat(raw); ok {
		if math.IsNaN(val) || math.IsInf(val, 0) || val < 0.0 {
			return 0, false, fmt.Errorf("invalid duration '%v'. Expected finite non-negative seconds (e.g. 120) or duration string.", raw)
		}
		return val, true, nil
	}
	rawStr, ok := raw.(string)
	if !ok {
		rawStr = fmt.Sprint(raw)
	}
	s := strings.ToLower(strings.TrimSpace(rawStr))
	if s == "" {
		return 0, false, nil
	}
	if durationBareRe.MatchString(s) {
		val, err := strconv.ParseFloat(s, 64)
		if err != nil || math.IsNaN(val) || math.IsInf(val, 0) {
			return 0, false, fmt.Errorf("invalid duration '%v'. Expected finite non-negative seconds (e.g. 120) or duration string.", raw)
		}
		return val, true, nil
	}
	if !durationCompoundRe.MatchString(s) {
		return 0, false, fmt.Errorf("invalid duration '%v'. Expected seconds (e.g. 120) or unit-suffixed duration (e.g. 30s, 1m30s, 1h).", raw)
	}
	total := 0.0
	for _, m := range durationTokenRe.FindAllStringSubmatch(s, -1) {
		num, err := strconv.ParseFloat(m[1], 64)
		if err != nil {
			return 0, false, fmt.Errorf("invalid duration '%v'. Expected finite non-negative seconds (e.g. 120) or duration string.", raw)
		}
		total += num * durationUnitSeconds[m[2]]
	}
	if math.IsNaN(total) || math.IsInf(total, 0) {
		return 0, false, fmt.Errorf("invalid duration '%v'. Expected finite non-negative seconds (e.g. 120) or duration string.", raw)
	}
	return total, true, nil
}

// ParseRFC3339Epoch parses an RFC3339/RFC3339Nano timestamp into Unix epoch seconds.
// Empty input returns (0, false, nil). Invalid input returns an error iff strict is true.
func ParseRFC3339Epoch(ts string, strict bool) (float64, bool, error) {
	s := strings.TrimSpace(ts)
	if s == "" {
		return 0, false, nil
	}
	norm := s
	if m := rfc3339FracRe.FindStringSubmatch(s); m != nil {
		tz := m[4]
		if tz == "z" {
			tz = "Z"
		}
		frac := m[3]
		if len(frac) > 9 {
			frac = frac[:9]
		}
		if frac != "" {
			norm = m[1] + "T" + m[2] + "." + frac + tz
		} else {
			norm = m[1] + "T" + m[2] + tz
		}
	}
	t, err := time.Parse(time.RFC3339Nano, norm)
	if err != nil {
		if strict {
			return 0, false, fmt.Errorf("invalid RFC3339 timestamp %q: %w", ts, err)
		}
		return 0, false, nil
	}
	return float64(t.Unix()) + float64(t.Nanosecond())/1e9, true, nil
}

// ParsePositiveDurationAnnotation returns the first present positive duration from anns among keys.
func ParsePositiveDurationAnnotation(anns map[string]any, keys ...string) (float64, bool) {
	if anns == nil {
		return 0, false
	}
	for _, key := range keys {
		raw, ok := anns[key]
		if !ok || raw == nil {
			continue
		}
		val, ok, err := ParseDurationSeconds(raw)
		if err != nil || !ok {
			continue
		}
		if !math.IsNaN(val) && !math.IsInf(val, 0) && val > 0.0 {
			return val, true
		}
	}
	return 0, false
}

// NormalizeScrapeInterval returns DefaultScrapeInterval if blank, appends "s" to bare integers, else raw trimmed.
func NormalizeScrapeInterval(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return DefaultScrapeInterval
	}
	if digitsOnlyRe.MatchString(s) {
		return s + "s"
	}
	return s
}

// NormalizeQueueingStrategy normalizes StrictFIFO / BestEffortFIFO aliases.
func NormalizeQueueingStrategy(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "strictfifo", "strict-fifo", "strict_fifo", "strict", "fifo":
		return "StrictFIFO", nil
	case "besteffortfifo", "best-effort-fifo", "best_effort_fifo", "best-effort", "best_effort", "besteffort":
		return "BestEffortFIFO", nil
	default:
		return "", fmt.Errorf("invalid queueing mode '%s'. Supported values: StrictFIFO (strict-fifo) or BestEffortFIFO (best-effort).", raw)
	}
}

// NormalizeResourceProfile validates and normalizes a chamber resource profile ("default" or "small").
func NormalizeResourceProfile(value string) (string, error) {
	norm := strings.ToLower(strings.TrimSpace(value))
	if norm == "" {
		return DefaultResourceProfile, nil
	}
	if slices.Contains(ValidResourceProfiles, norm) {
		return norm, nil
	}
	return "", fmt.Errorf("invalid chamber resource profile %q: expected one of 'default', 'small'.", value)
}

// ParseImageRef parses an OCI/Docker image reference into (registryHost, repoPath, tagOrDigest).
func ParseImageRef(imageRef string) (string, string, string, error) {
	ref := strings.TrimSpace(imageRef)
	if ref == "" {
		return "", "", "", fmt.Errorf("image reference cannot be empty.")
	}
	var digestPart string
	if idx := strings.IndexByte(ref, '@'); idx >= 0 {
		digestPart = ref[idx+1:]
		ref = ref[:idx]
	}
	lastSlash := strings.LastIndexByte(ref, '/')
	afterSlash := ref[lastSlash+1:]
	var namePart, tagPart string
	if colonRel := strings.LastIndexByte(afterSlash, ':'); colonRel >= 0 {
		colonIdx := lastSlash + 1 + colonRel
		namePart = ref[:colonIdx]
		tagPart = ref[colonIdx+1:]
	} else {
		namePart = ref
	}
	var registryHost, repoPath string
	if slashIdx := strings.IndexByte(namePart, '/'); slashIdx >= 0 {
		firstSeg := namePart[:slashIdx]
		rest := namePart[slashIdx+1:]
		if strings.ContainsAny(firstSeg, ".:") || firstSeg == "localhost" {
			registryHost = firstSeg
			repoPath = rest
		} else {
			repoPath = namePart
		}
	} else {
		repoPath = namePart
	}
	qualifier := digestPart
	if qualifier == "" {
		if tagPart != "" {
			qualifier = tagPart
		} else {
			qualifier = "latest"
		}
	}
	return registryHost, repoPath, qualifier, nil
}

// DerivePerChamberKubeconfigPath derives `<stem>-<chamberNamespace><suffix>` unless already scoped.
func DerivePerChamberKubeconfigPath(basePath, chamberNamespace string) string {
	dir := filepath.Dir(basePath)
	base := filepath.Base(basePath)
	suffix := filepath.Ext(base)
	if suffix == base {
		suffix = ""
	}
	stem := strings.TrimSuffix(base, suffix)
	if stem == chamberNamespace || strings.HasSuffix(stem, "-"+chamberNamespace) {
		return basePath
	}
	scoped := stem + "-" + chamberNamespace + suffix
	if dir == "." && !strings.ContainsRune(basePath, filepath.Separator) {
		return scoped
	}
	return filepath.Join(dir, scoped)
}

// ResolveKubeconfigPath resolves explicitPath > KUBECONFIG_OUT env > `<rootDir>/kwok-<ns>.kubeconfig`.
func ResolveKubeconfigPath(chamberNamespace, explicitPath, rootDir string, scopeEnvByNamespace bool) string {
	if explicitPath != "" {
		return explicitPath
	}
	if envKC := strings.TrimSpace(os.Getenv("KUBECONFIG_OUT")); envKC != "" {
		if scopeEnvByNamespace {
			return DerivePerChamberKubeconfigPath(envKC, chamberNamespace)
		}
		return envKC
	}
	name := fmt.Sprintf("kwok-%s.kubeconfig", chamberNamespace)
	if rootDir != "" {
		return filepath.Join(rootDir, name)
	}
	return name
}

func euclideanMod(x, m int) int {
	r := x % m
	if r < 0 {
		r += m
	}
	return r
}

// ComputePrometheusPort computes the local Prometheus port from apiserverPort or explicit/env overrides.
func ComputePrometheusPort(apiserverPort int, explicitPromPort *int) (int, error) {
	if explicitPromPort != nil {
		return *explicitPromPort, nil
	}
	if envPort := strings.TrimSpace(os.Getenv("LOCAL_PROMETHEUS_PORT")); envPort != "" && apiserverPort == DefaultAPIServerPort {
		p, err := strconv.Atoi(envPort)
		if err != nil {
			return 0, fmt.Errorf("invalid LOCAL_PROMETHEUS_PORT=%q: %w", envPort, err)
		}
		return p, nil
	}
	candidate := DefaultPrometheusBasePort + apiserverPort - DefaultAPIServerPort
	if candidate >= 1024 && candidate <= 65535 {
		return candidate, nil
	}
	const span = 65535 - 1024 + 1
	return 1024 + euclideanMod(candidate-1024, span), nil
}

// ComputeRegistryPort computes a deterministic Kubernetes NodePort (30000..32767) for the per-chamber registry.
func ComputeRegistryPort(apiserverPort int, explicitRegistryPort *int) (int, error) {
	if explicitRegistryPort != nil {
		port := *explicitRegistryPort
		if port < NodePortMin || port > NodePortMax {
			return 0, fmt.Errorf("registry NodePort %d out of valid Kubernetes NodePort range (%d..%d).", port, NodePortMin, NodePortMax)
		}
		return port, nil
	}
	if envPort := strings.TrimSpace(os.Getenv("LOCAL_REGISTRY_PORT")); envPort != "" && apiserverPort == DefaultAPIServerPort {
		port, err := strconv.Atoi(envPort)
		if err != nil {
			return 0, fmt.Errorf("invalid LOCAL_REGISTRY_PORT=%q: %w", envPort, err)
		}
		if port < NodePortMin || port > NodePortMax {
			return 0, fmt.Errorf("LOCAL_REGISTRY_PORT=%d out of valid Kubernetes NodePort range (%d..%d).", port, NodePortMin, NodePortMax)
		}
		return port, nil
	}
	candidate := DefaultRegistryBasePort + apiserverPort - DefaultAPIServerPort
	if candidate >= NodePortMin && candidate <= NodePortMax {
		return candidate, nil
	}
	const span = NodePortMax - NodePortMin + 1
	return NodePortMin + euclideanMod(candidate-NodePortMin, span), nil
}
