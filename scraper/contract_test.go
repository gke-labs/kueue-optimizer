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
	"bytes"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestSchemaContractParity(t *testing.T) {
	t.Run("enum_constants", func(t *testing.T) {
		wantEventTypes := []string{
			string(EventNew),
			string(EventUpdate),
			string(EventDeleted),
		}
		if !slices.Equal(schemaContract.EventTypes, wantEventTypes) {
			t.Errorf("contract eventTypes = %v, want %v", schemaContract.EventTypes, wantEventTypes)
		}

		wantExecutionEventTypes := []string{
			string(ExecutionEventAdmitted),
			string(ExecutionEventPartial),
			string(ExecutionEventFull),
		}
		if !slices.Equal(schemaContract.ExecutionEventTypes, wantExecutionEventTypes) {
			t.Errorf("contract executionEventTypes = %v, want %v", schemaContract.ExecutionEventTypes, wantExecutionEventTypes)
		}

		wantWorkloadStates := []string{
			string(WorkloadStateNotAdmitted),
			string(WorkloadStateAdmissionInProgress),
			string(WorkloadStateAdmitted),
		}
		if !slices.Equal(schemaContract.WorkloadStates, wantWorkloadStates) {
			t.Errorf("contract workloadStates = %v, want %v", schemaContract.WorkloadStates, wantWorkloadStates)
		}

		wantInterruptionReasons := []string{
			InterruptionReasonPreempted,
			InterruptionReasonNodeFailure,
			InterruptionReasonPodsReadyTimeout,
			InterruptionReasonEvicted,
			InterruptionReasonFailed,
			InterruptionReasonDeleted,
			InterruptionReasonSliceReplaced,
			InterruptionReasonScrapeEnded,
		}
		if !slices.Equal(schemaContract.InterruptionReasons, wantInterruptionReasons) {
			t.Errorf("contract interruptionReasons = %v, want %v", schemaContract.InterruptionReasons, wantInterruptionReasons)
		}
	})

	t.Run("preserved_system_namespaces", func(t *testing.T) {
		expected := make(map[string]bool, len(schemaContract.CoreSystemNamespaces)+2)
		for _, ns := range schemaContract.CoreSystemNamespaces {
			expected[ns] = true
		}
		expected[schemaContract.DefaultNamespace] = true
		expected[schemaContract.ChamberInfraNamespace] = true

		if len(expected) != 7 {
			t.Fatalf("expected 7 preserved system namespaces from contract, got %d: %v", len(expected), expected)
		}
		if !maps.Equal(preservedSystemNamespaces, expected) {
			t.Errorf("preservedSystemNamespaces = %v, want %v", preservedSystemNamespaces, expected)
		}
		if !IsPreservedSystemNamespace("") {
			t.Errorf("IsPreservedSystemNamespace(\"\") = false, want true")
		}
		for ns := range expected {
			if !IsPreservedSystemNamespace(ns) {
				t.Errorf("IsPreservedSystemNamespace(%q) = false, want true", ns)
			}
		}
		for _, tenantNS := range []string{"team-a", "ai-lab", "custom-ns"} {
			if IsPreservedSystemNamespace(tenantNS) {
				t.Errorf("IsPreservedSystemNamespace(%q) = true, want false", tenantNS)
			}
		}

		if isSystemNamespaceName(schemaContract.DefaultNamespace) {
			t.Errorf("isSystemNamespaceName(%q) = true, want false (default must remain queue-eligible)", schemaContract.DefaultNamespace)
		}
		for _, sysNS := range schemaContract.CoreSystemNamespaces {
			if !isSystemNamespaceName(sysNS) {
				t.Errorf("isSystemNamespaceName(%q) = false, want true", sysNS)
			}
		}
		if !isSystemNamespaceName(schemaContract.ChamberInfraNamespace) {
			t.Errorf("isSystemNamespaceName(%q) = false, want true", schemaContract.ChamberInfraNamespace)
		}
	})

	t.Run("leaked_runtime_annotations_stripped", func(t *testing.T) {
		if len(schemaContract.LeakedRuntimeAnnotations) != 11 {
			t.Fatalf("expected 11 leakedRuntimeAnnotations in contract, got %d: %v",
				len(schemaContract.LeakedRuntimeAnnotations), schemaContract.LeakedRuntimeAnnotations)
		}

		requiredDriftedKeys := []string{
			"kueue-optimizer.gke.io/hold-pod-completion",
			"kueue-optimizer.gke.io/bootstrap-lag-compensation-sec",
			"kueue-optimizer.gke.io/original-owner-name",
			"kueue-optimizer.gke.io/original-owner-kind",
		}
		for _, key := range requiredDriftedKeys {
			if !slices.Contains(schemaContract.LeakedRuntimeAnnotations, key) {
				t.Errorf("contract leakedRuntimeAnnotations missing %q", key)
			}
		}

		input := make(map[string]string, len(schemaContract.LeakedRuntimeAnnotations)+1)
		for _, key := range schemaContract.LeakedRuntimeAnnotations {
			if key != strings.ToLower(key) {
				t.Errorf("contract leakedRuntimeAnnotations key %q must be lowercase", key)
			}
			input[key] = "true"
		}
		input[KueuePodSetRequiredTopologyAnnot] = "rack"
		input["kueue.x-k8s.io/admission-gated-by"] = "acme.io/quota-approval,corp.example.com/gate"

		filtered := FilterAnnotations(input, NewNoopHasher())
		for _, key := range schemaContract.LeakedRuntimeAnnotations {
			if _, ok := filtered[key]; ok {
				t.Errorf("FilterAnnotations failed to strip leaked runtime annotation %q", key)
			}
		}
		if _, ok := filtered["kueue.x-k8s.io/admission-gated-by"]; ok {
			t.Errorf("FilterAnnotations failed to strip kueue.x-k8s.io/admission-gated-by")
		}
		if got := filtered[KueuePodSetRequiredTopologyAnnot]; got != "rack" {
			t.Errorf("FilterAnnotations dropped benign annotation %q: got %q, want %q",
				KueuePodSetRequiredTopologyAnnot, got, "rack")
		}
	})

	t.Run("malformed_contract_panics", func(t *testing.T) {
		defer func() {
			if r := recover(); r == nil {
				t.Errorf("expected mustLoadSchemaContract to panic on malformed JSON")
			}
		}()
		_ = mustLoadSchemaContract([]byte("{invalid-json"))
	})

	t.Run("parity_with_pkg_schema_contract", func(t *testing.T) {
		pkgSchemaPath := filepath.Join("..", "pkg", "schema", "contract.json")
		pkgContract, err := os.ReadFile(pkgSchemaPath)
		if err != nil {
			if os.IsNotExist(err) {
				t.Skipf("parent %s not present (standalone scraper module build)", pkgSchemaPath)
			}
			t.Fatalf("failed to read %s: %v", pkgSchemaPath, err)
		}
		if !bytes.Equal(schemaContractJSON, pkgContract) {
			t.Fatalf("scraper/contract.json differs from %s; keep both copies byte-identical", pkgSchemaPath)
		}
	})
}
