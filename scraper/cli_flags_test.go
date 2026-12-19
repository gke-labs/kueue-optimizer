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
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	kubefake "k8s.io/client-go/kubernetes/fake"
)

func TestStartupBanner(t *testing.T) {
	var buf bytes.Buffer
	cfg := Config{
		Interval:            60 * time.Second,
		HashNames:           true,
		UsingSharedHashSalt: true,
		HashSalt:            []byte("super-secret-salt-value-1234567890"),
		PauseImage:          DefaultPauseImage,
		InfraFile:           "infra.json",
		WorkflowsFile:       "workflows.json",
		ExecutionTimeFile:   "execution-time.json",
	}
	PrintStartupBanner(&buf, cfg)
	out := buf.String()

	requiredSubstrings := []string{
		"Periodic Scrape Interval : 1m0s",
		"infra.json",
		"workflows.json",
		"execution-time.json",
		"Nodes (v1/Node)                                        : Sanitized scheduling-relevant spec & status (watch)",
		"Namespaces (v1/Namespace)                              : Sanitized object information without status (watch)",
		"RuntimeClasses (node.k8s.io/v1)                        : Sanitized object information without status (periodic)",
		"PriorityClasses (scheduling.k8s.io/v1)                 : Sanitized object information without description/status (periodic)",
		"Kueue Configuration (config.kueue.x-k8s.io/v1beta2)    : Scheduling policy only (including MultiKueue dispatcher/origin/timeouts; periodic)",
		"ClusterQueues (kueue.x-k8s.io/v1beta2)                 : Sanitized object information without status (watch)",
		"Cohorts (kueue.x-k8s.io/v1beta2)                       : Sanitized object information without status (watch)",
		"LocalQueues (kueue.x-k8s.io/v1beta2)                   : Sanitized object information without status (watch)",
		"ResourceFlavors (kueue.x-k8s.io/v1beta2)               : Sanitized object information without status (watch)",
		"Topologies (kueue.x-k8s.io/v1beta2)                    : Sanitized object information without status (watch)",
		"WorkloadPriorityClasses (kueue.x-k8s.io/v1beta2)       : Sanitized object information without status (watch)",
		"AdmissionChecks (kueue.x-k8s.io/v1beta2)",
		"MultiKueueConfigs (kueue.x-k8s.io/v1beta2)             : Worker cluster list without status (watch)",
		"MultiKueueClusters (kueue.x-k8s.io/v1beta2)",
		"ClusterProfile",
		"Scheduled & Running Pods (v1/Pod)",
		"Information Omitted / Sanitized",
		"SHA-256 Name Replacement",
		"Enabled                            : true",
		"Hash Salt Source                   : shared (KUEUE_OPTIMIZER_HASH_SALT)",
		"Workloads, Pods, Jobs, JobSets, LeaderWorkerSets, Deployments, RayJobs, RayClusters",
		"Namespaces, Nodes, ClusterQueues, Cohorts, LocalQueues, ResourceFlavors, Topologies, WorkloadPriorityClasses, RuntimeClasses, PriorityClasses, AdmissionChecks, MultiKueueConfigs, MultiKueueClusters",
		"cloud.google.com/gke-nodepool",
		"topology.kubernetes.io/{region,zone}",
	}
	for _, sub := range requiredSubstrings {
		if !strings.Contains(out, sub) {
			t.Errorf("startup banner missing expected text %q:\n%s", sub, out)
		}
	}
	if strings.Contains(out, "super-secret-salt-value") {
		t.Errorf("startup banner leaked raw hash salt:\n%s", out)
	}

	var disabledBuf bytes.Buffer
	PrintStartupBanner(&disabledBuf, Config{
		Interval:           30 * time.Second,
		DisableKueueConfig: true,
		PauseImage:         DefaultPauseImage,
		InfraFile:          "infra.json",
		WorkflowsFile:      "workflows.json",
		ExecutionTimeFile:  "execution-time.json",
	})
	if !strings.Contains(disabledBuf.String(), "Kueue Configuration Read : disabled") {
		t.Errorf("expected disabled Kueue Configuration Read line in banner:\n%s", disabledBuf.String())
	}
}

func TestStartupBannerDoesNotLeakHashSalt(t *testing.T) {
	customSalt := []byte("super-secret-salt-must-not-print")
	var banner bytes.Buffer
	PrintStartupBanner(&banner, Config{
		Interval:        60 * time.Second,
		HashNames:       true,
		PauseImage:      DefaultPauseImage,
		ExtraHashLabels: []string{"corp.io/team"},
		HashSalt:        customSalt,
	})
	bannerStr := banner.String()
	if strings.Contains(bannerStr, string(customSalt)) || strings.Contains(bannerStr, hex.EncodeToString(customSalt)) {
		t.Errorf("startup banner leaked HashSalt:\n%s", bannerStr)
	}
}

func TestParseFlags(t *testing.T) {
	var errBuf bytes.Buffer
	cfg, qps, burst, err := parseFlags("cluster-scraper", []string{
		"--output-dir", "./traces/run-basic-dev",
		"--kubeconfig", "/tmp/test-kubeconfig",
		"-n", "15",
		"--duration", "5m",
		"--sha256-names",
		"--extra-hash-labels", "Corp.IO/Custom-Hashed, billing-code",
		"--extra-hash-labels", "extra-tag",
		"--qps", "150",
		"--burst", "300",
	}, &errBuf)
	if err != nil {
		t.Fatalf("parseFlags returned unexpected error: %v", err)
	}
	if !slices.Equal(cfg.ExtraHashLabels, []string{"corp.io/custom-hashed", "billing-code", "extra-tag"}) {
		t.Errorf("unexpected ExtraHashLabels: %v", cfg.ExtraHashLabels)
	}
	if cfg.Kubeconfig != "/tmp/test-kubeconfig" {
		t.Errorf("expected Kubeconfig=/tmp/test-kubeconfig, got %q", cfg.Kubeconfig)
	}
	if cfg.Interval != 15*time.Second {
		t.Errorf("expected Interval=15s, got %s", cfg.Interval)
	}
	if cfg.Duration != 5*time.Minute {
		t.Errorf("expected Duration=5m, got %s", cfg.Duration)
	}
	if !cfg.HashNames {
		t.Errorf("expected HashNames=true when --sha256-names is set")
	}
	if cfg.InfraFile != filepath.Join("traces", "run-basic-dev", "infra.json") {
		t.Errorf("unexpected InfraFile: %q", cfg.InfraFile)
	}
	if cfg.WorkflowsFile != filepath.Join("traces", "run-basic-dev", "workflows.json") {
		t.Errorf("unexpected WorkflowsFile: %q", cfg.WorkflowsFile)
	}
	if cfg.ExecutionTimeFile != filepath.Join("traces", "run-basic-dev", "execution-time.json") {
		t.Errorf("unexpected ExecutionTimeFile: %q", cfg.ExecutionTimeFile)
	}
	if qps != 150.0 || burst != 300 {
		t.Errorf("expected qps=150, burst=300; got qps=%v, burst=%d", qps, burst)
	}

	// Verify --extra-hash-labels without --hash-names returns an error.
	errBuf.Reset()
	_, _, _, err = parseFlags("cluster-scraper", []string{"--extra-hash-labels", "corp.io/team"}, &errBuf)
	if err == nil {
		t.Errorf("expected error when --extra-hash-labels is set without --hash-names")
	}

	// Verify --help returns flag.ErrHelp cleanly without panicking.
	errBuf.Reset()
	_, _, _, err = parseFlags("cluster-scraper", []string{"--help"}, &errBuf)
	if !errors.Is(err, flag.ErrHelp) {
		t.Errorf("expected flag.ErrHelp on --help, got %v", err)
	}

	// Verify invalid interval returns an error and writes message to errOut.
	errBuf.Reset()
	_, _, _, err = parseFlags("cluster-scraper", []string{"--interval", "-5s"}, &errBuf)
	if err == nil {
		t.Errorf("expected error for negative interval, got nil")
	}
}

func TestScraperUsesNoopHasherWhenHashNamesDisabled(t *testing.T) {
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "ai-lab",
			Labels: map[string]string{"team": "research-alpha"},
		},
	}
	scraper := newTestScraper(t, Config{HashNames: false}, kubefake.NewSimpleClientset(ns), nil, nil)
	scrapeOnceForTest(context.Background(), scraper)

	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "plain-job-name",
			Namespace: "ai-lab",
			Labels: map[string]string{
				KueueQueueLabel: "team-a-lq",
				"team":          "research-alpha",
				"app":           "plain-job-name",
			},
		},
		Spec: batchv1.JobSpec{
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: "main", Image: testSecretImage}},
				},
			},
		},
	}
	scraper.handleJobWatchEvent(watch.Added, job)

	rawInfra, _ := os.ReadFile(scraper.cfg.InfraFile)
	if !strings.Contains(string(rawInfra), `"team":"research-alpha"`) {
		t.Errorf("expected plain label value in infra.json when HashNames=false, got:\n%s", string(rawInfra))
	}
	rawWf, _ := os.ReadFile(scraper.cfg.WorkflowsFile)
	for _, want := range []string{`"name":"plain-job-name"`, `"team":"research-alpha"`, `"app":"plain-job-name"`} {
		if !strings.Contains(string(rawWf), want) {
			t.Errorf("expected %s in workflows.json when HashNames=false, got:\n%s", want, string(rawWf))
		}
	}
	if strings.Contains(string(rawWf), testSecretImage) {
		t.Errorf("container image must still be replaced with pause image even when HashNames=false")
	}
}

func TestParseFlagsClusterNameAndBackwardCompat(t *testing.T) {
	cfg, _, _, err := parseFlags("cluster-scraper", []string{"--cluster-name", " management "}, nil)
	if err != nil {
		t.Fatalf("parseFlags failed: %v", err)
	}
	if cfg.ClusterName != "management" {
		t.Fatalf("expected ClusterName='management', got %q", cfg.ClusterName)
	}

	evOmitted, err := json.Marshal(InfraEvent{
		Timestamp: time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC),
		EventType: EventNew,
		Payload:   map[string]any{"kind": "Node"},
	})
	if err != nil {
		t.Fatalf("marshal InfraEvent: %v", err)
	}
	if strings.Contains(string(evOmitted), "clusterName") {
		t.Errorf("expected clusterName to be omitted when unset for backward compatibility, got %s", evOmitted)
	}
}

func TestPR28CLIFlagsEnvConfigAndEnvelopeOnlyClusterName(t *testing.T) {
	// 1. parseIntervalArg rejects NaN, +Inf, -Inf, sub-1ns floats, 0, and negative values.
	for _, bad := range []string{"NaN", "+Inf", "-Inf", "Inf", "1e-10", "0", "-5", "-5s", "abc"} {
		if d, err := parseIntervalArg(bad); err == nil {
			t.Errorf("parseIntervalArg(%q) = %v, want error", bad, d)
		}
	}
	for raw, want := range map[string]time.Duration{"30s": 30 * time.Second, "60": 60 * time.Second, "1.5": 1500 * time.Millisecond} {
		if got, err := parseIntervalArg(raw); err != nil || got != want {
			t.Errorf("parseIntervalArg(%q) = (%v, %v), want (%v, nil)", raw, got, err, want)
		}
	}

	// 2. parseFlags rejects negative --duration and preserves explicit "" for --kueue-namespace / --kueue-configmap.
	var errBuf bytes.Buffer
	if _, _, _, err := parseFlags("cluster-scraper", []string{"--duration", "-10s"}, &errBuf); err == nil {
		t.Errorf("expected error for negative --duration")
	}
	cfgNS, _, _, err := parseFlags("cluster-scraper", []string{"--kueue-namespace", ""}, &errBuf)
	if err != nil || !cfgNS.DisableKueueConfig {
		t.Errorf("expected --kueue-namespace \"\" to set DisableKueueConfig=true, got cfg=%+v err=%v", cfgNS, err)
	}
	cfgCM, _, _, err := parseFlags("cluster-scraper", []string{"--kueue-configmap", ""}, &errBuf)
	if err != nil || !cfgCM.DisableKueueConfig {
		t.Errorf("expected --kueue-configmap \"\" to set DisableKueueConfig=true, got cfg=%+v err=%v", cfgCM, err)
	}

	// 3. applyEnvConfig validates KUEUE_OPTIMIZER_HASH_SALT & KUEUE_OPTIMIZER_READY_FILE.
	envFrom := func(m map[string]string) func(string) string {
		return func(k string) string { return m[k] }
	}
	// Rejects whitespace-only and short (<16 char) salts when --hash-names=true.
	for _, badSalt := range []string{"   \t  ", "dev", "too-short-15chr"} {
		c := Config{HashNames: true}
		if err := applyEnvConfig(&c, envFrom(map[string]string{EnvHashSalt: badSalt}), &errBuf); err == nil {
			t.Errorf("expected applyEnvConfig to reject weak/blank salt %q", badSalt)
		}
	}
	// Accepts valid >=16 char salt (trimmed, normalized to deterministic 32-byte key) and ready file.
	cOK := Config{HashNames: true}
	if err := applyEnvConfig(&cOK, envFrom(map[string]string{
		EnvHashSalt:  "  0123456789abcdef0123456789abcdef  ",
		EnvReadyFile: "  /tmp/ready.json  ",
	}), &errBuf); err != nil {
		t.Fatalf("unexpected error for valid env config: %v", err)
	}
	wantKey := sha256.Sum256([]byte("0123456789abcdef0123456789abcdef"))
	if !cOK.UsingSharedHashSalt || !bytes.Equal(cOK.HashSalt, wantKey[:]) || cOK.ReadyFile != "/tmp/ready.json" {
		t.Errorf("unexpected applied env config: %+v", cOK)
	}
	// Warns and ignores KUEUE_OPTIMIZER_HASH_SALT when --hash-names=false.
	var warnBuf bytes.Buffer
	cNoHash := Config{HashNames: false}
	if err := applyEnvConfig(&cNoHash, envFrom(map[string]string{EnvHashSalt: "0123456789abcdef"}), &warnBuf); err != nil {
		t.Fatalf("expected warning (not error) when --hash-names=false: %v", err)
	}
	if cNoHash.UsingSharedHashSalt || len(cNoHash.HashSalt) != 0 || !strings.Contains(warnBuf.String(), "WARN") {
		t.Errorf("expected salt ignored with WARN when --hash-names=false, got cfg=%+v warn=%q", cNoHash, warnBuf.String())
	}
}

func TestPrintStartupBannerIncludesPriorityClassesAndKueueConfig(t *testing.T) {
	var buf bytes.Buffer
	PrintStartupBanner(&buf, Config{
		InfraFile:         "infra.json",
		WorkflowsFile:     "workflows.json",
		ExecutionTimeFile: "execution-time.json",
	})
	banner := buf.String()
	for _, want := range []string{
		"Namespace Scope",
		"managedJobsNamespaceSelector",
		"PriorityClasses (scheduling.k8s.io/v1)",
		"Kueue Configuration (config.kueue.x-k8s.io/v1beta2)",
	} {
		if !strings.Contains(banner, want) {
			t.Fatalf("expected startup banner to contain %q, got:\n%s", want, banner)
		}
	}
}

func TestParseFlagsAndEnvFullAnonymizationAndDictionary(t *testing.T) {
	workDir := t.TempDir()
	outDir := t.TempDir()
	t.Chdir(workDir)

	// 1. --full-anonymization implies HashNames=true and resolves relative --dictionary-file against cwd (outside --output-dir).
	var stderr bytes.Buffer
	cfg, _, _, err := parseFlags("cluster-scraper", []string{
		"--full-anonymization",
		"--output-dir", outDir,
		"--dictionary-file", "mapping.dict",
	}, &stderr)
	if err != nil {
		t.Fatalf("parseFlags failed: %v (stderr=%s)", err, stderr.String())
	}
	if !cfg.HashNames || !cfg.FullAnonymization {
		t.Fatalf("expected HashNames=true and FullAnonymization=true, got %+v", cfg)
	}
	if cfg.DictionaryFile != "mapping.dict" {
		t.Fatalf("expected DictionaryFile=%q (cwd-relative), got %q", "mapping.dict", cfg.DictionaryFile)
	}

	// Shared salt env var works when only --full-anonymization was passed.
	const sharedSalt = "full-anonymization-shared-salt-0123456789"
	if err := applyEnvConfig(&cfg, func(k string) string {
		if k == EnvHashSalt {
			return sharedSalt
		}
		return ""
	}, &stderr); err != nil {
		t.Fatalf("applyEnvConfig failed: %v", err)
	}
	if !cfg.UsingSharedHashSalt || len(cfg.HashSalt) != 32 {
		t.Fatalf("expected UsingSharedHashSalt=true and 32-byte salt, got %+v", cfg)
	}

	var bannerBuf bytes.Buffer
	PrintStartupBanner(&bannerBuf, cfg)
	banner := bannerBuf.String()
	for _, want := range []string{
		"Enabled                            : true",
		"Full Anonymization                 : true",
		"ClusterQueues, Cohorts, LocalQueues, ResourceFlavors, Nodes, Topologies, and non-system Namespaces",
		"Objects NEVER hashed (plain names) : WorkloadPriorityClasses",
		"Plaintext topology/infra fields    : topology.kubernetes.io/{region,zone} and MultiKueueCluster.metadata.name stay plaintext",
		"Deanonymization Dictionary         : mapping.dict",
	} {
		if !strings.Contains(banner, want) {
			t.Errorf("expected startup banner to contain %q, got:\n%s", want, banner)
		}
	}
	if strings.Contains(banner, "Objects NEVER hashed (plain names) : Nodes, Topologies") {
		t.Errorf("full-anonymization banner must not list Nodes/Topologies as NEVER hashed:\n%s", banner)
	}
	if strings.Contains(banner, sharedSalt) {
		t.Fatalf("startup banner leaked hash salt!")
	}

	// 2. Absolute --dictionary-file outside --output-dir is preserved.
	absDict := filepath.Join(t.TempDir(), "abs.dict")
	cfgAbs, _, _, err := parseFlags("cluster-scraper", []string{
		"--hash-names",
		"--output-dir", outDir,
		"--dictionary-file", absDict,
	}, &stderr)
	if err != nil {
		t.Fatalf("parseFlags with --hash-names and absolute --dictionary-file failed: %v", err)
	}
	if cfgAbs.FullAnonymization || !cfgAbs.HashNames || cfgAbs.DictionaryFile != absDict {
		t.Fatalf("unexpected config for --hash-names + abs --dictionary-file: %+v", cfgAbs)
	}

	// 3. --dictionary-file without hashing is rejected.
	stderr.Reset()
	if _, _, _, err := parseFlags("cluster-scraper", []string{
		"--dictionary-file", "dict.txt",
	}, &stderr); err == nil {
		t.Fatalf("expected error when --dictionary-file is set without --hash-names or --full-anonymization")
	}

	// 4. --dictionary-file inside --output-dir or trace output directories is rejected.
	customTraceDir := filepath.Join(t.TempDir(), "traces")
	badCases := []struct {
		name string
		args []string
	}{
		{
			name: "inside output-dir directly",
			args: []string{"--full-anonymization", "--output-dir", outDir, "--dictionary-file", filepath.Join(outDir, "mapping.dict")},
		},
		{
			name: "nested inside output-dir",
			args: []string{"--full-anonymization", "--output-dir", outDir, "--dictionary-file", filepath.Join(outDir, "sub", "mapping.dict")},
		},
		{
			name: "same path as output-dir",
			args: []string{"--full-anonymization", "--output-dir", outDir, "--dictionary-file", outDir},
		},
		{
			name: "relative dict in default dot output-dir",
			args: []string{"--full-anonymization", "--dictionary-file", "mapping.dict"},
		},
		{
			name: "inside custom infra-file directory",
			args: []string{
				"--full-anonymization",
				"--output-dir", outDir,
				"--infra-file", filepath.Join(customTraceDir, "infra.json"),
				"--dictionary-file", filepath.Join(customTraceDir, "mapping.dict"),
			},
		},
	}
	for _, tc := range badCases {
		stderr.Reset()
		if _, _, _, err := parseFlags("cluster-scraper", tc.args, &stderr); err == nil {
			t.Errorf("%s: expected error when --dictionary-file resides inside output directory", tc.name)
		}
	}
}

func TestParseFlagsKueueNamespaceValidation(t *testing.T) {
	tests := []struct {
		name        string
		kueueNS     string
		wantDisable bool
		wantErr     bool
	}{
		{name: "valid default name", kueueNS: "kueue-system"},
		{name: "valid custom DNS label", kueueNS: "my-kueue-1"},
		{name: "empty disables config scraping", kueueNS: "", wantDisable: true},
		{name: "invalid slash", kueueNS: "bad/ns", wantErr: true},
		{name: "invalid uppercase", kueueNS: "UPPER", wantErr: true},
		{name: "invalid leading dash", kueueNS: "-leading-dash", wantErr: true},
		{name: "too long (>63 chars)", kueueNS: strings.Repeat("a", 64), wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var stderr bytes.Buffer
			cfg, _, _, err := parseFlags("cluster-scraper", []string{
				"--output-dir", t.TempDir(),
				"--kueue-namespace", tc.kueueNS,
			}, &stderr)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected parseFlags error for %q, got nil", tc.kueueNS)
				}
				if !strings.Contains(err.Error(), "--kueue-namespace") || !strings.Contains(stderr.String(), "--kueue-namespace") {
					t.Errorf("expected error/stderr to mention --kueue-namespace, err=%v stderr=%q", err, stderr.String())
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected parseFlags error for %q: %v (stderr=%s)", tc.kueueNS, err, stderr.String())
			}
			if cfg.DisableKueueConfig != tc.wantDisable {
				t.Errorf("DisableKueueConfig = %v, want %v", cfg.DisableKueueConfig, tc.wantDisable)
			}
		})
	}
}

func TestNewScraperInvalidKueueNamespaceFallsBackWithoutPanic(t *testing.T) {
	s := newTestScraper(t, Config{KueueNamespace: "bad/ns"}, nil, nil, nil)
	if s.cfg.KueueNamespace != DefaultKueueNamespace {
		t.Fatalf("expected cfg.KueueNamespace fallback to %q, got %q", DefaultKueueNamespace, s.cfg.KueueNamespace)
	}
	s.mu.Lock()
	inKubeSys := s.isNamespaceInScopeLocked("kube-system")
	inKueueSys := s.isNamespaceInScopeLocked("kueue-system")
	inTeam := s.isNamespaceInScopeLocked("team-a")
	s.mu.Unlock()
	if inKubeSys || inKueueSys || !inTeam {
		t.Fatalf("expected fallback default selector excluding kube-system and kueue-system and including team-a, got kube-system=%v kueue-system=%v team-a=%v",
			inKubeSys, inKueueSys, inTeam)
	}
}

func TestParseFlagsDictionaryFilePathValidation(t *testing.T) {
	outDir := t.TempDir()
	existingDir := t.TempDir()
	missingParent := filepath.Join(t.TempDir(), "dicts")

	invalidPaths := []struct {
		name string
		path string
	}{
		{name: "trailing separator on existing dir", path: existingDir + string(os.PathSeparator)},
		{name: "trailing separator on nonexistent dir", path: missingParent + string(os.PathSeparator)},
		{name: "existing directory without trailing slash", path: existingDir},
		{name: "dot", path: "."},
		{name: "dotdot", path: ".."},
		{name: "root slash", path: "/"},
		{name: "trailing dot segment", path: filepath.Join(missingParent, "sub") + "/."},
		{name: "trailing dotdot segment", path: filepath.Join(missingParent, "sub") + "/.."},
	}
	for _, tc := range invalidPaths {
		t.Run(tc.name, func(t *testing.T) {
			var stderr bytes.Buffer
			_, _, _, err := parseFlags("cluster-scraper", []string{
				"--hash-names",
				"--output-dir", outDir,
				"--dictionary-file", tc.path,
			}, &stderr)
			if err == nil {
				t.Fatalf("expected parseFlags to reject --dictionary-file=%q", tc.path)
			}
			if !strings.Contains(err.Error(), "not a directory") || !strings.Contains(stderr.String(), "--dictionary-file") {
				t.Errorf("expected clear directory error, err=%v stderr=%q", err, stderr.String())
			}
		})
	}
}
