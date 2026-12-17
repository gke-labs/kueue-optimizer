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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	kubefake "k8s.io/client-go/kubernetes/fake"
	jobsetfake "sigs.k8s.io/jobset/client-go/clientset/versioned/fake"
	kueueclientset "sigs.k8s.io/kueue/client-go/clientset/versioned"
	kueuefake "sigs.k8s.io/kueue/client-go/clientset/versioned/fake"
)

// Predefined sensitive sentinel constants reused across sanitization test fixtures (annotations,
// labels, raw resource names, cloud/system IDs, container images, commands/args, env vars, volumes,
// and IPs/CIDRs). Always reuse these constants when adding test cases so testForbiddenSubstrings
// stays small, consistent, and easy to follow.
const (
	testSecretValue      = "SENSITIVE_SECRET_VALUE"
	testSecretImage      = "registry.internal/SENSITIVE_SECRET_IMAGE:v1"
	testSecretEmail      = "owner@sensitive-client.internal"
	testSecretIP         = "10.128.99.42"
	testSecretCIDR       = "10.244.99.0/24"
	testSecretNamePrefix = "secret-name-"
)

var testForbiddenSubstrings = []string{
	testSecretValue,
	testSecretImage,
	testSecretEmail,
	testSecretIP,
	testSecretCIDR,
	testSecretNamePrefix,
}

func readJSONLines[T any](t *testing.T, raw []byte) []T {
	t.Helper()
	var results []T
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	if len(lines) == 1 && lines[0] == "" {
		return nil
	}
	for i, line := range lines {
		if !strings.HasPrefix(line, "{") || !strings.HasSuffix(line, "}") {
			t.Fatalf("line %d is not a single-line JSON object: %q", i+1, line)
		}
		var item T
		if err := json.Unmarshal([]byte(line), &item); err != nil {
			t.Fatalf("unmarshal line %d: %v\nline:\n%s", i+1, err, line)
		}
		results = append(results, item)
	}
	return results
}

func newTestScraper(
	t *testing.T,
	cfg Config,
	kubeClient kubernetes.Interface,
	kueueClient kueueclientset.Interface,
	dynamicClient dynamic.Interface,
) *Scraper {
	t.Helper()
	tmpDir := t.TempDir()
	if cfg.Interval == 0 {
		cfg.Interval = 60 * time.Second
	}
	if cfg.PauseImage == "" {
		cfg.PauseImage = DefaultPauseImage
	}
	if cfg.InfraFile == "" {
		cfg.InfraFile = filepath.Join(tmpDir, "infra.json")
	}
	if cfg.WorkflowsFile == "" {
		cfg.WorkflowsFile = filepath.Join(tmpDir, "workflows.json")
	}
	if cfg.ExecutionTimeFile == "" {
		cfg.ExecutionTimeFile = filepath.Join(tmpDir, "execution-time.json")
	}
	if kubeClient == nil {
		kubeClient = kubefake.NewSimpleClientset()
	}
	if kueueClient == nil {
		kueueClient = kueuefake.NewSimpleClientset()
	}

	infraLog, err := NewJSONEventLog(cfg.InfraFile)
	if err != nil {
		t.Fatalf("create infraLog: %v", err)
	}
	t.Cleanup(func() { _ = infraLog.Close() })

	workflowsLog, err := NewJSONEventLog(cfg.WorkflowsFile)
	if err != nil {
		t.Fatalf("create workflowsLog: %v", err)
	}
	t.Cleanup(func() { _ = workflowsLog.Close() })

	execTimeLog, err := NewJSONEventLog(cfg.ExecutionTimeFile)
	if err != nil {
		t.Fatalf("create execTimeLog: %v", err)
	}
	t.Cleanup(func() { _ = execTimeLog.Close() })

	return NewScraper(
		cfg,
		kubeClient,
		kueueClient,
		jobsetfake.NewSimpleClientset(),
		dynamicClient,
		infraLog,
		workflowsLog,
		execTimeLog,
	)
}

type customTestHasher struct {
	prefix string
}

func (c customTestHasher) IsEnabled() bool { return true }

func (c customTestHasher) HashName(val string) string {
	if val == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(c.prefix + ":" + val))
	return "h-" + hex.EncodeToString(sum[:16])
}

func (c customTestHasher) HashPodSetName(val string) string {
	sum := sha256.Sum256([]byte(c.prefix + ":ps:" + val))
	return "r-" + hex.EncodeToString(sum[:4])
}

func (c customTestHasher) HashNameForKind(kind, name string) string { return c.HashName(name) }

func (c customTestHasher) ShouldHashLabel(string) bool { return false }

func (c customTestHasher) ShouldHashWorkloadLabel(string) bool { return false }

func mustReadFile(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("os.ReadFile(%q): %v", path, err)
	}
	return b
}
