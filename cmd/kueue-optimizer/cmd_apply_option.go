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
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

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

func extractObjKey(doc *unstructured.Unstructured) (k8sObjKey, error) {
	if doc == nil {
		return k8sObjKey{}, fmt.Errorf("document missing required 'kind' field")
	}
	kind := doc.GetKind()
	if strings.TrimSpace(kind) == "" {
		return k8sObjKey{}, fmt.Errorf("document missing required 'kind' field")
	}
	return k8sObjKey{
		kind:      kind,
		namespace: doc.GetNamespace(),
		name:      doc.GetName(),
	}, nil
}

func runApplyOptionCmd(_ context.Context, args []string, stdout, stderr io.Writer) int {
	baseInfra := ""
	optionDir := ""
	outputPath := ""

	fs := newFlagSet("apply-option")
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

	overrides := make(map[k8sObjKey]*unstructured.Unstructured)
	var configOverride *unstructured.Unstructured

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
			if doc == nil || len(doc.Object) == 0 {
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

	inFile, err := os.Open(baseInfra)
	if err != nil {
		return fmt.Errorf("open %s: %w", baseInfra, err)
	}
	defer inFile.Close()

	outDir := filepath.Dir(outputPath)
	if outDir != "" && outDir != "." {
		if err := os.MkdirAll(outDir, 0o755); err != nil {
			return fmt.Errorf("create output directory %s: %w", outDir, err)
		}
	}
	tmpFile, err := os.CreateTemp(outDir, ".apply-option-*.tmp")
	if err != nil {
		return fmt.Errorf("create temporary output file in %s: %w", outDir, err)
	}
	tmpPath := tmpFile.Name()
	renamed := false
	defer func() {
		if !renamed {
			_ = tmpFile.Close()
			_ = os.Remove(tmpPath)
		}
	}()

	matchedKeys := make(map[k8sObjKey]bool)
	matchedConfig := false
	eventCount := 0

	reader := bufio.NewReaderSize(inFile, 256*1024)
	writer := bufio.NewWriterSize(tmpFile, 256*1024)
	lineNo := 0
	for {
		rawLine, readErr := reader.ReadBytes('\n')
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			return fmt.Errorf("read %s:%d: %w", baseInfra, lineNo+1, readErr)
		}
		if len(rawLine) > 0 {
			lineNo++
			trimmed := bytes.TrimSpace(rawLine)
			if len(trimmed) > 0 {
				var ev map[string]json.RawMessage
				dec := json.NewDecoder(bytes.NewReader(trimmed))
				if err := dec.Decode(&ev); err != nil {
					return fmt.Errorf("%s:%d: decode JSON: %w", baseInfra, lineNo, err)
				}
				rawPayload := bytes.TrimSpace(ev["payload"])
				if len(rawPayload) == 0 || rawPayload[0] != '{' {
					return fmt.Errorf("%s:%d: event missing object 'payload'", baseInfra, lineNo)
				}
				var payload unstructured.Unstructured
				pDec := json.NewDecoder(bytes.NewReader(rawPayload))
				pDec.UseNumber()
				if err := pDec.Decode(&payload.Object); err != nil {
					return fmt.Errorf("%s:%d: decode JSON: %w", baseInfra, lineNo, err)
				}
				key, kErr := extractObjKey(&payload)
				if kErr != nil {
					return fmt.Errorf("%s:%d: %w", baseInfra, lineNo, kErr)
				}
				var replacement *unstructured.Unstructured
				if key.kind == "Configuration" && configOverride != nil {
					replacement = configOverride
					matchedConfig = true
				} else if ov, exists := overrides[key]; exists {
					replacement = schema.CloneUnstructured(ov)
					if uid, hasUID, _ := unstructured.NestedFieldNoCopy(payload.Object, "metadata", "uid"); hasUID {
						schema.EnsureMap(replacement.Object, "metadata")["uid"] = uid
					}
					matchedKeys[key] = true
				}
				if replacement != nil {
					rawReplacement, mErr := schema.MarshalJSONNoEscape(replacement.Object)
					if mErr != nil {
						return fmt.Errorf("%s:%d: encode JSON: %w", baseInfra, lineNo, mErr)
					}
					ev["payload"] = rawReplacement
				}

				encoded, mErr := schema.MarshalJSONNoEscape(ev)
				if mErr != nil {
					return fmt.Errorf("%s:%d: encode JSON: %w", baseInfra, lineNo, mErr)
				}
				if _, wErr := writer.Write(encoded); wErr != nil {
					return fmt.Errorf("write %s: %w", tmpPath, wErr)
				}
				if wErr := writer.WriteByte('\n'); wErr != nil {
					return fmt.Errorf("write %s: %w", tmpPath, wErr)
				}
				eventCount++
			}
		}
		if errors.Is(readErr, io.EOF) {
			break
		}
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

	if err := writer.Flush(); err != nil {
		return fmt.Errorf("flush %s: %w", tmpPath, err)
	}
	if err := tmpFile.Chmod(0o644); err != nil {
		return fmt.Errorf("chmod %s: %w", tmpPath, err)
	}
	if err := tmpFile.Sync(); err != nil {
		return fmt.Errorf("sync %s: %w", tmpPath, err)
	}
	if err := tmpFile.Close(); err != nil {
		return fmt.Errorf("close %s: %w", tmpPath, err)
	}
	if err := os.Rename(tmpPath, outputPath); err != nil {
		return fmt.Errorf("rename %s -> %s: %w", tmpPath, outputPath, err)
	}
	renamed = true
	if stdout != nil {
		fmt.Fprintf(stdout, "Wrote %s (%d events) from %s\n", outputPath, eventCount, optionDir)
	}
	return nil
}
