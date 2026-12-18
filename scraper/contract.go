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
	_ "embed"
	"encoding/json"
	"fmt"
	"strings"
)

//go:embed contract.json
var schemaContractJSON []byte

// SchemaContract defines the shared scraper/runner schema contract loaded from
// scraper/contract.json for NDJSON enums, system namespaces, and leaked
// `kueue-optimizer` chamber runtime annotations.
type SchemaContract struct {
	EventTypes               []string `json:"eventTypes"`
	ExecutionEventTypes      []string `json:"executionEventTypes"`
	WorkloadStates           []string `json:"workloadStates"`
	InterruptionReasons      []string `json:"interruptionReasons"`
	CoreSystemNamespaces     []string `json:"coreSystemNamespaces"`
	DefaultNamespace         string   `json:"defaultNamespace"`
	ChamberInfraNamespace    string   `json:"chamberInfraNamespace"`
	LeakedRuntimeAnnotations []string `json:"leakedRuntimeAnnotations"`
}

// schemaContract is parsed once during package initialization from embedded contract.json.
var schemaContract = mustLoadSchemaContract(schemaContractJSON)

func mustLoadSchemaContract(raw []byte) SchemaContract {
	var c SchemaContract
	if err := json.Unmarshal(raw, &c); err != nil {
		panic(fmt.Sprintf("failed to parse embedded scraper/contract.json: %v", err))
	}
	return c
}

// PreservedSystemNamespaces returns the set of built-in Kubernetes, controller, and
// `kueue-optimizer` chamber system namespaces kept plaintext under --full-anonymization.
func (c SchemaContract) PreservedSystemNamespaces() map[string]bool {
	ns := make(map[string]bool, len(c.CoreSystemNamespaces)+2)
	for _, name := range c.CoreSystemNamespaces {
		if name != "" {
			ns[name] = true
		}
	}
	if c.DefaultNamespace != "" {
		ns[c.DefaultNamespace] = true
	}
	if c.ChamberInfraNamespace != "" {
		ns[c.ChamberInfraNamespace] = true
	}
	return ns
}

// SystemNamespacesWithoutDefault returns the built-in system and `kueue-optimizer`
// chamber namespaces (excluding defaultNamespace) skipped by manageJobsWithoutQueueName.
func (c SchemaContract) SystemNamespacesWithoutDefault() map[string]bool {
	ns := make(map[string]bool, len(c.CoreSystemNamespaces)+1)
	for _, name := range c.CoreSystemNamespaces {
		if name != "" && name != c.DefaultNamespace {
			ns[name] = true
		}
	}
	if c.ChamberInfraNamespace != "" && c.ChamberInfraNamespace != c.DefaultNamespace {
		ns[c.ChamberInfraNamespace] = true
	}
	return ns
}

// LeakedRuntimeAnnotationKeys returns the lowercase set of `kueue-optimizer` chamber
// runtime annotation keys that must always be stripped from scraped manifests.
func (c SchemaContract) LeakedRuntimeAnnotationKeys() map[string]bool {
	keys := make(map[string]bool, len(c.LeakedRuntimeAnnotations))
	for _, key := range c.LeakedRuntimeAnnotations {
		if lower := strings.ToLower(strings.TrimSpace(key)); lower != "" {
			keys[lower] = true
		}
	}
	return keys
}
