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

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

const applyOptionUsageHeader = `kueue-optimizer apply-option — Merge staged option YAML manifests onto a baseline infra.json

Usage:
  kueue-optimizer apply-option --base-infra <path> --option-dir <dir> --output <path>`

type k8sObjKey struct {
	kind      string
	namespace string
	name      string
}

func extractObjKey(doc map[string]any) (k8sObjKey, error) {
	kind := schema.AsString(doc["kind"])
	if strings.TrimSpace(kind) == "" {
		return k8sObjKey{}, fmt.Errorf("document missing required 'kind' field")
	}
	meta := schema.AsMap(doc["metadata"])
	return k8sObjKey{
		kind:      kind,
		namespace: schema.AsString(meta["namespace"]),
		name:      schema.AsString(meta["name"]),
	}, nil
}

func runApplyOptionCmd(_ context.Context, args []string, stdout, stderr io.Writer) int {
	baseInfra := ""
	optionDir := ""
	outputPath := ""

	fs := newFlagSet("apply-option", io.Discard)
	fs.StringVar(&baseInfra, "base-infra", "", "Path to baseline infra.json (required)")
	fs.StringVar(&optionDir, "option-dir", "", "Path to option or arm YAML directory (required)")
	fs.StringVar(&outputPath, "output", "", "Destination infra.json path (required)")

	if done, code := parseFlagsStrict(fs, args, stdout, stderr, applyOptionUsageHeader, 0,
		"base-infra", "option-dir", "output"); done {
		return code
	}

	if err := applyOptionToInfra(baseInfra, optionDir, outputPath, stdout); err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}
	return 0
}

func applyOptionToInfra(baseInfra, optionDir, outputPath string, stdout io.Writer) error {
	yamlFiles, err := filepath.Glob(filepath.Join(optionDir, "*.yaml"))
	if err != nil {
		return fmt.Errorf("list *.yaml in %s: %w", optionDir, err)
	}
	sort.Strings(yamlFiles)
	if len(yamlFiles) == 0 {
		return fmt.Errorf("no *.yaml files found in %s", optionDir)
	}

	overrides := make(map[k8sObjKey]map[string]any)
	var configOverride map[string]any

	for _, yml := range yamlFiles {
		raw, rErr := os.ReadFile(yml)
		if rErr != nil {
			return fmt.Errorf("read %s: %w", yml, rErr)
		}
		docs, pErr := k8sclient.ParseYAMLDocuments(string(raw))
		if pErr != nil {
			return fmt.Errorf("parse %s: %w", yml, pErr)
		}
		for _, doc := range docs {
			if len(doc) == 0 {
				continue
			}
			key, kErr := extractObjKey(doc)
			if kErr != nil {
				return fmt.Errorf("%s: %w", yml, kErr)
			}
			if key.kind == "Configuration" {
				if configOverride != nil {
					return fmt.Errorf("duplicate Configuration override in %s", yml)
				}
				configOverride = doc
			} else {
				if _, exists := overrides[key]; exists {
					return fmt.Errorf("duplicate override for (%s, %s, %s) in %s", key.kind, key.namespace, key.name, yml)
				}
				overrides[key] = doc
			}
		}
	}

	baseBytes, err := os.ReadFile(baseInfra)
	if err != nil {
		return fmt.Errorf("read %s: %w", baseInfra, err)
	}

	matchedKeys := make(map[k8sObjKey]bool)
	matchedConfig := false
	var outLines []string

	for lineNo, line := range strings.Split(string(baseBytes), "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			continue
		}
		var ev map[string]any
		dec := json.NewDecoder(strings.NewReader(trimmed))
		dec.UseNumber()
		if err := dec.Decode(&ev); err != nil {
			return fmt.Errorf("%s:%d: decode JSON: %w", baseInfra, lineNo+1, err)
		}
		payload := schema.AsMap(ev["payload"])
		if payload == nil {
			return fmt.Errorf("%s:%d: event missing object 'payload'", baseInfra, lineNo+1)
		}
		key, kErr := extractObjKey(payload)
		if kErr != nil {
			return fmt.Errorf("%s:%d: %w", baseInfra, lineNo+1, kErr)
		}
		if key.kind == "Configuration" && configOverride != nil {
			ev["payload"] = configOverride
			matchedConfig = true
		} else if ov, exists := overrides[key]; exists {
			replacement := schema.DeepCopyMap(ov)
			if origMeta := schema.AsMap(payload["metadata"]); origMeta != nil {
				if uid, hasUID := origMeta["uid"]; hasUID {
					schema.EnsureMap(replacement, "metadata")["uid"] = uid
				}
			}
			ev["payload"] = replacement
			matchedKeys[key] = true
		}

		encoded, mErr := schema.MarshalJSONNoEscape(ev)
		if mErr != nil {
			return fmt.Errorf("%s:%d: encode JSON: %w", baseInfra, lineNo+1, mErr)
		}
		outLines = append(outLines, string(encoded))
	}

	var unmatched []string
	if configOverride != nil && !matchedConfig {
		unmatched = append(unmatched, "Configuration")
	}
	unmatchedKeys := make([]k8sObjKey, 0)
	for k := range overrides {
		if !matchedKeys[k] {
			unmatchedKeys = append(unmatchedKeys, k)
		}
	}
	sort.Slice(unmatchedKeys, func(i, j int) bool {
		if unmatchedKeys[i].kind != unmatchedKeys[j].kind {
			return unmatchedKeys[i].kind < unmatchedKeys[j].kind
		}
		if unmatchedKeys[i].namespace != unmatchedKeys[j].namespace {
			return unmatchedKeys[i].namespace < unmatchedKeys[j].namespace
		}
		return unmatchedKeys[i].name < unmatchedKeys[j].name
	})
	for _, k := range unmatchedKeys {
		if k.namespace != "" {
			unmatched = append(unmatched, fmt.Sprintf("%s/%s/%s", k.kind, k.namespace, k.name))
		} else {
			unmatched = append(unmatched, fmt.Sprintf("%s/%s", k.kind, k.name))
		}
	}
	if len(unmatched) > 0 {
		return fmt.Errorf(
			"%d override object(s) in %s did not match any entry in %s: %s",
			len(unmatched), optionDir, baseInfra, strings.Join(unmatched, ", "),
		)
	}

	if dir := filepath.Dir(outputPath); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return fmt.Errorf("create output directory %s: %w", dir, err)
		}
	}
	content := ""
	if len(outLines) > 0 {
		content = strings.Join(outLines, "\n") + "\n"
	}
	if err := os.WriteFile(outputPath, []byte(content), 0o644); err != nil {
		return fmt.Errorf("write %s: %w", outputPath, err)
	}
	if stdout != nil {
		fmt.Fprintf(stdout, "Wrote %s (%d events) from %s\n", outputPath, len(outLines), optionDir)
	}
	return nil
}
