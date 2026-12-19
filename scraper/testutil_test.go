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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	kubefake "k8s.io/client-go/kubernetes/fake"
	jobsetclientset "sigs.k8s.io/jobset/client-go/clientset/versioned"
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
	return newTestScraperWithJobSet(t, cfg, kubeClient, kueueClient, nil, dynamicClient)
}

func newTestScraperWithJobSet(
	t *testing.T,
	cfg Config,
	kubeClient kubernetes.Interface,
	kueueClient kueueclientset.Interface,
	jobsetClient jobsetclientset.Interface,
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
	if jobsetClient == nil {
		jobsetClient = jobsetfake.NewSimpleClientset()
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
		jobsetClient,
		dynamicClient,
		infraLog,
		workflowsLog,
		execTimeLog,
	)
}

func startScraperAndWaitReady(t *testing.T, s *Scraper) func() error {
	t.Helper()
	if s.cfg.ReadyFile == "" {
		s.cfg.ReadyFile = filepath.Join(t.TempDir(), "ready.json")
	}
	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- s.Run(ctx) }()

	var (
		stopOnce sync.Once
		runErr   error
	)
	stop := func() error {
		stopOnce.Do(func() {
			cancel()
			runErr = <-runDone
		})
		return runErr
	}
	t.Cleanup(func() { _ = stop() })

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(s.cfg.ReadyFile); err == nil {
			return stop
		}
		select {
		case err := <-runDone:
			stopOnce.Do(func() {
				cancel()
				runErr = err
			})
			t.Fatalf("Scraper.Run exited before writing ready file %s: %v", s.cfg.ReadyFile, err)
		case <-time.After(10 * time.Millisecond):
		}
	}
	_ = stop()
	t.Fatalf("timed out waiting for ready file %s", s.cfg.ReadyFile)
	return stop
}

func runScraperUntilReadyAndStop(t *testing.T, s *Scraper) {
	t.Helper()
	stop := startScraperAndWaitReady(t, s)
	if err := stop(); err != nil {
		t.Fatalf("Scraper.Run returned error: %v", err)
	}
}

// scrapeOnceForTest exercises the real production initial-infra scrape path
// (collectInitialStartupPhaseA + scrapeInitialInfraAt + syncLogs) at the current time.
func scrapeOnceForTest(ctx context.Context, s *Scraper) map[string]string {
	return scrapeOnceAtForTest(ctx, s, time.Now().UTC())
}

// scrapeOnceAtForTest exercises the real production initial-infra scrape path
// (collectInitialStartupPhaseA + scrapeInitialInfraAt + syncLogs) at now.
func scrapeOnceAtForTest(ctx context.Context, s *Scraper, now time.Time) map[string]string {
	snap := s.collectInitialStartupPhaseA(ctx)
	rVs := s.scrapeInitialInfraAt(ctx, now, snap)
	_ = s.syncLogs()
	return rVs
}

func waitFor(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func readInfraEvents(t *testing.T, s *Scraper) []InfraEvent {
	t.Helper()
	return readJSONLines[InfraEvent](t, mustReadFile(t, s.cfg.InfraFile))
}

func readInfraMaps(t *testing.T, s *Scraper) []map[string]any {
	t.Helper()
	return readJSONLines[map[string]any](t, mustReadFile(t, s.cfg.InfraFile))
}

func readWorkflowEvents(t *testing.T, s *Scraper) []WorkflowEvent {
	t.Helper()
	return readJSONLines[WorkflowEvent](t, mustReadFile(t, s.cfg.WorkflowsFile))
}

func readWorkflowMaps(t *testing.T, s *Scraper) []map[string]any {
	t.Helper()
	return readJSONLines[map[string]any](t, mustReadFile(t, s.cfg.WorkflowsFile))
}

func readExecEvents(t *testing.T, s *Scraper) []ExecutionTimeEvent {
	t.Helper()
	return readJSONLines[ExecutionTimeEvent](t, mustReadFile(t, s.cfg.ExecutionTimeFile))
}

func dumpEvents(t *testing.T, v any) string {
	t.Helper()
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return fmt.Sprintf("%+v", v)
	}
	return string(b)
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
