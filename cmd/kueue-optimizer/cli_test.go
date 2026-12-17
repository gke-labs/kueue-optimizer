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
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
)

func runCLI(t *testing.T, args ...string) (int, string, string) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	code := run(context.Background(), args, &stdout, &stderr)
	return code, stdout.String(), stderr.String()
}

func repoRootForTest(t *testing.T) string {
	t.Helper()
	_, root := chamber.ResolveDeployDir()
	if _, err := os.Stat(filepath.Join(root, "deploy", "base", "kustomization.yaml")); err != nil {
		t.Fatalf("failed to resolve repo root (got %q): %v", root, err)
	}
	return root
}

func TestHelpRootAndAllSubcommands(t *testing.T) {
	cases := [][]string{
		{"--help"},
		{"-h"},
		{"help"},
		{"help", "testrunner"},
		{"testrunner", "--help"},
		{"chamber", "--help"},
		{"chamber", "render", "--help"},
		{"chamber", "apply", "--help"},
		{"chamber", "delete", "--help"},
		{"chamber", "cleanup", "--help"},
		{"chamber", "local-kubeconfig", "--help"},
		{"registry", "--help"},
		{"registry", "status", "--help"},
		{"registry", "stage", "--help"},
		{"registry", "push", "--help"},
		{"registry", "build-kueue", "--help"},
		{"registry", "delete", "--help"},
		{"registry", "gc", "--help"},
		{"registry", "port-forward", "--help"},
		{"metrics", "--help"},
		{"multikueue-metrics", "--help"},
		{"demo", "--help"},
		{"multikueue-demo", "--help"},
		{"scenario-readme", "--help"},
		{"upstream-manifests", "--help"},
		{"upstream-manifests", "set-namespace", "--help"},
		{"upstream-manifests", "patch-kwok-config", "--help"},
		{"upstream-manifests", "render-kwok-nodes", "--help"},
		{"upstream-manifests", "update-kwok-heartbeat", "--help"},
		{"upstream-manifests", "transform-kueue", "--help"},
		{"upstream-manifests", "transform-jobset", "--help"},
		{"gen-scenarios", "--help"},
		{"gen-scenarios", "sample-scrape", "--help"},
		{"gen-scenarios", "self-tests", "--help"},
		{"gen-scenarios", "self-tests-multikueue", "--help"},
		{"apply-option", "--help"},
		{"verify", "--help"},
		{"verify", "kustomize", "--help"},
		{"verify", "scraper-manifests", "--help"},
		{"verify", "e2e-st02", "--help"},
		{"verify", "e2e-st96", "--help"},
		{"verify", "e2e-ext-st96", "--help"},
		{"verify", "e2e-mk01", "--help"},
	}

	for _, args := range cases {
		name := strings.Join(args, "_")
		t.Run(name, func(t *testing.T) {
			code, out, errOut := runCLI(t, args...)
			if code != 0 {
				t.Fatalf("args %v: expected exit 0, got %d (stderr=%q)", args, code, errOut)
			}
			if !strings.Contains(out, "Usage:") {
				t.Fatalf("args %v: expected Usage: on stdout, got %q", args, out)
			}
			if errOut != "" {
				t.Fatalf("args %v: expected empty stderr, got %q", args, errOut)
			}
		})
	}

	// Unknown subcommand must return exit code 2.
	code, _, errOut := runCLI(t, "nonexistent-subcommand")
	if code != 2 || !strings.Contains(errOut, "unknown subcommand") {
		t.Fatalf("expected exit 2 + unknown subcommand error, got code=%d stderr=%q", code, errOut)
	}
}

func TestPairedBoolFlagsAndAliases(t *testing.T) {
	t.Run("last_flag_wins_and_explicit_bool_values", func(t *testing.T) {
		opts, _, _, err := parseTestrunnerArgs([]string{
			"--no-fair-sharing", "--fair-sharing",
			"--admission-fair-sharing", "--no-admission-fair-sharing",
			"--wait-for-pods-ready=false",
			"--wait-for-pods-ready-block-admission=true",
			"--no-wait-for-pods-ready-cap-to-duration",
			"--no-skip-initial-offset",
			"--no-watch",
			"--no-metrics-report",
		})
		if err != nil {
			t.Fatalf("parseTestrunnerArgs: %v", err)
		}
		if opts.FairSharing == nil || !*opts.FairSharing {
			t.Fatalf("expected FairSharing=true (last flag wins), got %v", opts.FairSharing)
		}
		if opts.AdmissionFairSharing == nil || *opts.AdmissionFairSharing {
			t.Fatalf("expected AdmissionFairSharing=false, got %v", opts.AdmissionFairSharing)
		}
		if opts.WaitForPodsReady == nil || *opts.WaitForPodsReady {
			t.Fatalf("expected WaitForPodsReady=false, got %v", opts.WaitForPodsReady)
		}
		if opts.WaitForPodsReadyBlockAdmission == nil || !*opts.WaitForPodsReadyBlockAdmission {
			t.Fatalf("expected WaitForPodsReadyBlockAdmission=true, got %v", opts.WaitForPodsReadyBlockAdmission)
		}
		if opts.WaitForPodsReadyCapToDuration == nil || *opts.WaitForPodsReadyCapToDuration {
			t.Fatalf("expected WaitForPodsReadyCapToDuration=false, got %v", opts.WaitForPodsReadyCapToDuration)
		}
		if opts.SkipInitialOffset {
			t.Fatalf("expected SkipInitialOffset=false")
		}
		if opts.WaitForCompletion {
			t.Fatalf("expected WaitForCompletion=false via --no-watch")
		}
		if opts.MetricsReport {
			t.Fatalf("expected MetricsReport=false via --no-metrics-report")
		}
	})

	t.Run("reverse_order_and_zero_first_offset_and_fair_sharing_false", func(t *testing.T) {
		opts, _, _, err := parseTestrunnerArgs([]string{
			"--fair-sharing", "--no-fair-sharing",
			"--no-zero-first-offset", "--zero-first-offset",
			"--no-wait-for-completion", "--watch",
			"--fair-sharing=true", "--fair-sharing=false",
		})
		if err != nil {
			t.Fatalf("parseTestrunnerArgs: %v", err)
		}
		if opts.FairSharing == nil || *opts.FairSharing {
			t.Fatalf("expected FairSharing=false, got %v", opts.FairSharing)
		}
		if !opts.SkipInitialOffset {
			t.Fatalf("expected SkipInitialOffset=true via --zero-first-offset")
		}
		if !opts.WaitForCompletion {
			t.Fatalf("expected WaitForCompletion=true via --watch")
		}
	})

	t.Run("aliases_and_interspersed_positional_args", func(t *testing.T) {
		opts, _, _, err := parseTestrunnerArgs([]string{
			"--test-dir", "ignored-dir",
			"--time-compression", "12.5",
			"my/scenario/path",
			"--best-effort-fifo",
			"--run-duration", "45s",
			"--reuse-chamber",
			"--clean",
			"--clean-workloads",
			"--keep",
			"--partial-duration-multiplier", "2.25",
			"--true-duration-override", "90s",
			"--override-cq-fair-sharing-preemption",
			"--extension", "ext-a.yaml",
			"--extension", "ext-b.yaml",
			"--extension-image", "dep=img:1,2",
		})
		if err != nil {
			t.Fatalf("parseTestrunnerArgs: %v", err)
		}
		if opts.ScenarioDir != "my/scenario/path" {
			t.Fatalf("positional should override --test-dir, got %q", opts.ScenarioDir)
		}
		if opts.Speedup != 12.5 {
			t.Fatalf("expected Speedup=12.5, got %v", opts.Speedup)
		}
		if opts.QueueingMode != "BestEffortFIFO" {
			t.Fatalf("expected BestEffortFIFO, got %q", opts.QueueingMode)
		}
		if opts.Duration != "45s" {
			t.Fatalf("expected Duration=45s, got %q", opts.Duration)
		}
		if !opts.SkipChamberDeploy || !opts.Cleanup || !opts.CleanupWorkloads || !opts.NoCleanup || !opts.NoCleanupExplicit {
			t.Fatalf("expected alias booleans true: skip=%v clean=%v cw=%v nc=%v nce=%v",
				opts.SkipChamberDeploy, opts.Cleanup, opts.CleanupWorkloads, opts.NoCleanup, opts.NoCleanupExplicit)
		}
		if opts.InterruptedDurationMultiplier == nil || *opts.InterruptedDurationMultiplier != 2.25 {
			t.Fatalf("expected InterruptedDurationMultiplier=2.25, got %v", opts.InterruptedDurationMultiplier)
		}
		if opts.InterruptedDurationOverride != "90s" {
			t.Fatalf("expected InterruptedDurationOverride=90s, got %q", opts.InterruptedDurationOverride)
		}
		if !opts.CQFairSharingPreemption {
			t.Fatalf("expected CQFairSharingPreemption=true")
		}
		if len(opts.Extensions) != 2 || opts.Extensions[0] != "ext-a.yaml" || opts.Extensions[1] != "ext-b.yaml" {
			t.Fatalf("unexpected Extensions: %v", opts.Extensions)
		}
		if len(opts.ExtensionImages) != 1 || opts.ExtensionImages[0] != "dep=img:1,2" {
			t.Fatalf("StringArrayVar must preserve commas, got %v", opts.ExtensionImages)
		}
	})

	t.Run("cleanup_after_overrides_env_NO_CLEANUP", func(t *testing.T) {
		t.Setenv("NO_CLEANUP", "true")
		opts, _, _, err := parseTestrunnerArgs([]string{"--cleanup-after"})
		if err != nil {
			t.Fatalf("parseTestrunnerArgs: %v", err)
		}
		if opts.NoCleanup || opts.NoCleanupExplicit {
			t.Fatalf("expected --cleanup-after to clear env NO_CLEANUP, got NoCleanup=%v Explicit=%v", opts.NoCleanup, opts.NoCleanupExplicit)
		}
	})

	t.Run("preprocess_paired_bool_flags", func(t *testing.T) {
		got := preprocessPairedBoolFlags(
			[]string{"--namespace", "--no-fair-sharing", "--no-fair-sharing", "--no-watch=false", "--", "--no-watch"},
			map[string]bool{"fair-sharing": true, "watch": true},
			map[string]bool{"--namespace": true},
		)
		want := []string{"--namespace", "--no-fair-sharing", "--fair-sharing=false", "--watch=true", "--", "--no-watch"}
		if strings.Join(got, "|") != strings.Join(want, "|") {
			t.Fatalf("got %v, want %v", got, want)
		}
	})

	t.Run("validate_testrunner_cli_args", func(t *testing.T) {
		if err := ValidateTestrunnerCLIArgs([]string{"--speedup", "2", "--duration", "30s", "--no-fair-sharing"}); err != nil {
			t.Fatalf("expected valid args, got %v", err)
		}
		if err := ValidateTestrunnerCLIArgs([]string{"--definitely-not-a-real-flag"}); err == nil {
			t.Fatalf("expected unknown flag error")
		}
		if err := ValidateTestrunnerCLIArgs([]string{"--missing-duration-policy", "invalid"}); err == nil {
			t.Fatalf("expected invalid choice error")
		}
	})
}

func TestTestrunnerDryRun(t *testing.T) {
	root := repoRootForTest(t)
	demoDir := filepath.Join(root, "testscenarios", "demo")
	code, out, errOut := runCLI(t, "testrunner", "--speedup", "2", demoDir, "--dry-run")
	if code != 0 {
		t.Fatalf("testrunner --dry-run failed (code=%d): stderr=%s", code, errOut)
	}
	if !strings.Contains(out, "KUEUE-OPTIMIZER TESTRUNNER") && !strings.Contains(out, "Scenario") {
		t.Fatalf("expected scenario outline on stdout, got:\n%s", out)
	}
}

func TestDemoAndMultiKueueDemoDryRun(t *testing.T) {
	code, out, errOut := runCLI(t, "demo", "best-effort", "--dry-run", "--nodes", "4", "--jobsets", "3")
	if code != 0 {
		t.Fatalf("demo --dry-run failed (code=%d): stderr=%s", code, errOut)
	}
	if !strings.Contains(out, "BestEffortFIFO") {
		t.Fatalf("expected BestEffortFIFO in demo dry-run output, got:\n%s", out)
	}

	code, out, errOut = runCLI(t, "multikueue-demo", "--dry-run", "--workers", "2", "--nodes", "4", "--jobsets", "4")
	if code != 0 {
		t.Fatalf("multikueue-demo --dry-run failed (code=%d): stderr=%s", code, errOut)
	}
	if !strings.Contains(out, "worker-01") || !strings.Contains(out, "worker-02") {
		t.Fatalf("expected worker-01 and worker-02 in multikueue-demo dry-run output, got:\n%s", out)
	}
}

func TestChamberRenderAdhocOnly(t *testing.T) {
	code, out, errOut := runCLI(t, "chamber", "render", "--adhoc-only", "--namespace", "kueue-optimizer-cli-test")
	if code != 0 {
		t.Fatalf("chamber render --adhoc-only failed (code=%d): stderr=%s", code, errOut)
	}
	if strings.Contains(out, "Note:") {
		t.Fatalf("unexpected Note: line on stdout of chamber render")
	}
	docs, err := k8sclient.ParseYAMLDocuments(out)
	if err != nil {
		t.Fatalf("ParseYAMLDocuments failed: %v", err)
	}
	if len(docs) < 20 {
		t.Fatalf("expected >= 20 rendered YAML docs, got %d", len(docs))
	}
}

func TestVerifyKustomizeAndScraperManifests(t *testing.T) {
	code, out, errOut := runCLI(t, "verify", "kustomize")
	if code != 0 {
		t.Fatalf("verify kustomize failed (code=%d): stdout=%s stderr=%s", code, out, errOut)
	}
	if !strings.Contains(out, "OK: build rendered") || !strings.Contains(out, "OK: build-base rendered") {
		t.Fatalf("unexpected verify kustomize stdout:\n%s", out)
	}

	code, out, errOut = runCLI(t, "verify", "scraper-manifests")
	if code != 0 {
		t.Fatalf("verify scraper-manifests failed (code=%d): stdout=%s stderr=%s", code, out, errOut)
	}
	if !strings.Contains(out, "OK: scraper/deploy/copy-pod.yaml validated.") {
		t.Fatalf("unexpected verify scraper-manifests stdout:\n%s", out)
	}
}

func TestScenarioReadmeAllCheck(t *testing.T) {
	root := repoRootForTest(t)
	code, out, errOut := runCLI(t, "scenario-readme", "--all", "--root", filepath.Join(root, "testscenarios"), "--repo-root", root, "--check")
	if code != 0 {
		t.Fatalf("scenario-readme --all --check failed (code=%d): stdout=%s stderr=%s", code, out, errOut)
	}
	if !strings.Contains(out, "OK: All") {
		t.Fatalf("expected OK summary on stdout, got:\n%s", out)
	}
}

func TestGenScenariosCheck(t *testing.T) {
	t.Run("sample-scrape", func(t *testing.T) {
		code, out, errOut := runCLI(t, "gen-scenarios", "sample-scrape", "--check")
		if code != 0 {
			t.Fatalf("gen-scenarios sample-scrape --check failed (code=%d): stdout=%s stderr=%s", code, out, errOut)
		}
		if !strings.Contains(out, "OK:") {
			t.Fatalf("expected OK on stdout, got:\n%s", out)
		}
	})

	t.Run("self-tests", func(t *testing.T) {
		code, out, errOut := runCLI(t, "gen-scenarios", "self-tests", "--check", "--skip-readmes")
		if code != 0 {
			t.Fatalf("gen-scenarios self-tests --check --skip-readmes failed (code=%d): stdout=%s stderr=%s", code, out, errOut)
		}
		if !strings.Contains(out, "OK:") {
			t.Fatalf("expected OK on stdout, got:\n%s", out)
		}
	})

	t.Run("self-tests-multikueue", func(t *testing.T) {
		code, out, errOut := runCLI(t, "gen-scenarios", "self-tests-multikueue", "--check", "--skip-readmes")
		if code != 0 {
			t.Fatalf("gen-scenarios self-tests-multikueue --check --skip-readmes failed (code=%d): stdout=%s stderr=%s", code, out, errOut)
		}
		if !strings.Contains(out, "Successfully verified with zero drift") {
			t.Fatalf("expected verification message on stdout, got:\n%s", out)
		}
	})
}

func TestApplyOptionToInfra(t *testing.T) {
	tmp := t.TempDir()
	baseInfra := filepath.Join(tmp, "infra.json")
	optionDir := filepath.Join(tmp, "option")
	outInfra := filepath.Join(tmp, "out", "infra.json")
	if err := os.MkdirAll(optionDir, 0o755); err != nil {
		t.Fatal(err)
	}

	baseContent := strings.Join([]string{
		`{"timestamp":"2026-06-01T00:00:00Z","eventType":"New","payload":{"apiVersion":"config.kueue.x-k8s.io/v1beta2","kind":"Configuration","fairSharing":{"preemptionStrategies":["LessThanInitialShare"]}}}`,
		`{"timestamp":"2026-06-01T00:00:00Z","eventType":"New","payload":{"apiVersion":"kueue.x-k8s.io/v1beta2","kind":"ClusterQueue","metadata":{"name":"cq-a","uid":"uid-cq-a"},"spec":{"queueingStrategy":"StrictFIFO"}}}`,
		`{"timestamp":"2026-06-01T00:00:00Z","eventType":"New","payload":{"apiVersion":"kueue.x-k8s.io/v1beta2","kind":"LocalQueue","metadata":{"name":"lq-1","namespace":"ns-1","uid":"uid-lq-1"},"spec":{"clusterQueue":"cq-a"}}}`,
		`{"timestamp":"2026-06-01T00:00:00Z","eventType":"New","payload":{"apiVersion":"kueue.x-k8s.io/v1beta2","kind":"LocalQueue","metadata":{"name":"lq-1","namespace":"ns-2","uid":"uid-lq-2"},"spec":{"clusterQueue":"cq-a"}}}`,
	}, "\n") + "\n"
	if err := os.WriteFile(baseInfra, []byte(baseContent), 0o644); err != nil {
		t.Fatal(err)
	}

	overrideYAML := `apiVersion: config.kueue.x-k8s.io/v1beta2
kind: Configuration
fairSharing:
  preemptionStrategies:
    - LessThanOrEqualToFinalShare
---
apiVersion: kueue.x-k8s.io/v1beta2
kind: ClusterQueue
metadata:
  name: cq-a
spec:
  queueingStrategy: BestEffortFIFO
---
apiVersion: kueue.x-k8s.io/v1beta2
kind: LocalQueue
metadata:
  name: lq-1
  namespace: ns-2
spec:
  clusterQueue: cq-b
`
	if err := os.WriteFile(filepath.Join(optionDir, "01-overrides.yaml"), []byte(overrideYAML), 0o644); err != nil {
		t.Fatal(err)
	}

	code, out, errOut := runCLI(t, "apply-option", "--base-infra", baseInfra, "--option-dir", optionDir, "--output", outInfra)
	if code != 0 {
		t.Fatalf("apply-option failed (code=%d): stderr=%s", code, errOut)
	}
	if !strings.Contains(out, "(4 events)") {
		t.Fatalf("expected '(4 events)' on stdout, got %q", out)
	}

	mergedRaw, err := os.ReadFile(outInfra)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(mergedRaw)), "\n")
	if len(lines) != 4 {
		t.Fatalf("expected 4 output JSONL lines, got %d", len(lines))
	}
	var events []map[string]any
	for _, ln := range lines {
		var ev map[string]any
		if err := json.Unmarshal([]byte(ln), &ev); err != nil {
			t.Fatalf("invalid output JSON %q: %v", ln, err)
		}
		events = append(events, ev)
	}

	// Verify Configuration override applied.
	cfgFS := events[0]["payload"].(map[string]any)["fairSharing"].(map[string]any)["preemptionStrategies"].([]any)
	if cfgFS[0] != "LessThanOrEqualToFinalShare" {
		t.Fatalf("expected updated Configuration fairSharing, got %v", cfgFS)
	}
	// Verify ClusterQueue spec updated AND original uid preserved.
	cqPayload := events[1]["payload"].(map[string]any)
	if cqPayload["spec"].(map[string]any)["queueingStrategy"] != "BestEffortFIFO" {
		t.Fatalf("expected BestEffortFIFO on cq-a, got %v", cqPayload["spec"])
	}
	if cqPayload["metadata"].(map[string]any)["uid"] != "uid-cq-a" {
		t.Fatalf("expected uid-cq-a preserved, got %v", cqPayload["metadata"])
	}
	// Verify ns-1 LocalQueue untouched while ns-2 LocalQueue updated with uid preserved.
	lq1 := events[2]["payload"].(map[string]any)
	lq2 := events[3]["payload"].(map[string]any)
	if lq1["spec"].(map[string]any)["clusterQueue"] != "cq-a" {
		t.Fatalf("expected ns-1/lq-1 untouched, got %v", lq1)
	}
	if lq2["spec"].(map[string]any)["clusterQueue"] != "cq-b" || lq2["metadata"].(map[string]any)["uid"] != "uid-lq-2" {
		t.Fatalf("expected ns-2/lq-1 updated with uid-lq-2, got %v", lq2)
	}

	// Unmatched override must fail with exit code 1.
	badDir := filepath.Join(tmp, "bad-option")
	if err := os.MkdirAll(badDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(badDir, "extra.yaml"), []byte("apiVersion: kueue.x-k8s.io/v1beta2\nkind: ClusterQueue\nmetadata:\n  name: does-not-exist\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	code, _, errOut = runCLI(t, "apply-option", "--base-infra", baseInfra, "--option-dir", badDir, "--output", outInfra)
	if code != 1 || !strings.Contains(errOut, "ClusterQueue/does-not-exist") {
		t.Fatalf("expected exit 1 with unmatched ClusterQueue/does-not-exist, got code=%d stderr=%q", code, errOut)
	}
}

func TestUpstreamManifestsRenderKWOKNodes(t *testing.T) {
	code, out, errOut := runCLI(t, "upstream-manifests", "render-kwok-nodes", "--node-count", "2", "--node-cpu", "4", "--node-memory-gb", "16")
	if code != 0 {
		t.Fatalf("render-kwok-nodes failed (code=%d): stderr=%s", code, errOut)
	}
	docs, err := k8sclient.ParseYAMLDocuments(out)
	if err != nil {
		t.Fatalf("ParseYAMLDocuments: %v", err)
	}
	if len(docs) != 2 || docs[0]["kind"] != "Node" || docs[1]["kind"] != "Node" {
		t.Fatalf("expected 2 Node docs, got %d", len(docs))
	}
}

func TestVerifyE2ESubcommands(t *testing.T) {
	t.Run("e2e-st02", func(t *testing.T) {
		tmp := t.TempDir()
		logPath := filepath.Join(tmp, "st02.log")
		scrapeDir := filepath.Join(tmp, "scrape")
		if err := os.MkdirAll(scrapeDir, 0o755); err != nil {
			t.Fatal(err)
		}
		validLog := strings.Join([]string{
			"  Workflows Submitted     : 8/8 (8 total pods)",
			"  Workloads: finished=8",
			"  Pods: succeeded=8, failed=0",
			"Total Evictions | kueue_evicted_workloads_total | 0",
			"=== 5.4 Effective Uninterrupted Cluster Saturation ===",
		}, "\n")
		if err := os.WriteFile(logPath, []byte(validLog), 0o644); err != nil {
			t.Fatal(err)
		}
		var infraLines []string
		for i := 0; i < 8; i++ {
			infraLines = append(infraLines, `{"eventType":"New","payload":{"kind":"Node"}}`)
		}
		infraLines = append(infraLines, `{"eventType":"New","payload":{"kind":"ClusterQueue"}}`)
		if err := os.WriteFile(filepath.Join(scrapeDir, "infra.json"), []byte(strings.Join(infraLines, "\n")+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(scrapeDir, "workflows.json"), []byte(`{"eventType":"New","payload":{"objectKind":"JobSet"}}`+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		var execLines []string
		for i := 0; i < 8; i++ {
			execLines = append(execLines, `{"eventType":"FullExecution","payload":{}}`)
		}
		if err := os.WriteFile(filepath.Join(scrapeDir, "execution-time.json"), []byte(strings.Join(execLines, "\n")+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(scrapeDir, "README.md"), []byte("# Scenario\n## 1. Scenario Overview\n"), 0o644); err != nil {
			t.Fatal(err)
		}

		code, out, errOut := runCLI(t, "verify", "e2e-st02", "--log", logPath, "--scrape-dir", scrapeDir, "--check-namespaces=false")
		if code != 0 || !strings.Contains(out, "OK: st02 verified (infra=9, workflows=1, full_exec=8).") {
			t.Fatalf("expected e2e-st02 pass, got code=%d stdout=%q stderr=%q", code, out, errOut)
		}

		// Non-zero eviction must fail.
		badLog := strings.ReplaceAll(validLog, "| 0", "| 1")
		if err := os.WriteFile(logPath, []byte(badLog), 0o644); err != nil {
			t.Fatal(err)
		}
		code, _, errOut = runCLI(t, "verify", "e2e-st02", "--log", logPath, "--scrape-dir", scrapeDir, "--check-namespaces=false")
		if code != 1 || !strings.Contains(errOut, "expected 0 evictions") {
			t.Fatalf("expected e2e-st02 eviction failure, got code=%d stderr=%q", code, errOut)
		}
	})

	t.Run("e2e-st96", func(t *testing.T) {
		tmp := t.TempDir()
		logPath := filepath.Join(tmp, "st96.log")
		scrapeDir := filepath.Join(tmp, "scrape")
		dictPath := filepath.Join(tmp, "dict.txt")
		if err := os.MkdirAll(scrapeDir, 0o755); err != nil {
			t.Fatal(err)
		}
		validLog := strings.Join([]string{
			"  Workflows Submitted     : 12/12",
			"  Workloads: finished=12, failed=0",
			"Total Evictions | kueue_evicted_workloads_total | 2",
			"Total Reclaims  | kueue_preempted_workloads_total | 2",
		}, "\n")
		if err := os.WriteFile(logPath, []byte(validLog), 0o644); err != nil {
			t.Fatal(err)
		}
		for _, fn := range []string{"infra.json", "workflows.json", "execution-time.json"} {
			if err := os.WriteFile(filepath.Join(scrapeDir, fn), []byte(`{"eventType":"New","payload":{"name":"anon-001"}}`+"\n"), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		if err := os.WriteFile(filepath.Join(scrapeDir, "README.md"), []byte("## 1. Scenario Overview\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		dictContent := "cohort-enterprise-ai -> c-1\ncq-research-gpu -> cq-1\ncq-ads-serving -> cq-2\norg-ml-research -> ns-1\nkwok-node-0 -> n-0\n"
		if err := os.WriteFile(dictPath, []byte(dictContent), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(dictPath, 0o600); err != nil {
			t.Fatal(err)
		}

		code, out, errOut := runCLI(t, "verify", "e2e-st96", "--log", logPath, "--scrape-dir", scrapeDir, "--dict-file", dictPath, "--check-namespaces=false")
		if code != 0 || !strings.Contains(out, "OK: st96 verified (evictions=2, zero leaks, dictionary mode 0600).") {
			t.Fatalf("expected e2e-st96 pass, got code=%d stdout=%q stderr=%q", code, out, errOut)
		}

		// Plaintext leak into anonymized file must fail.
		if err := os.WriteFile(filepath.Join(scrapeDir, "workflows.json"), []byte(`{"payload":{"user":"alice"}}`+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		code, _, errOut = runCLI(t, "verify", "e2e-st96", "--log", logPath, "--scrape-dir", scrapeDir, "--dict-file", dictPath, "--check-namespaces=false")
		if code != 1 || !strings.Contains(errOut, `plaintext token "alice" leaked`) {
			t.Fatalf("expected e2e-st96 leak failure, got code=%d stderr=%q", code, errOut)
		}

		// Non-0600 dict permissions must fail.
		if err := os.WriteFile(filepath.Join(scrapeDir, "workflows.json"), []byte(`{"eventType":"New"}`+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(dictPath, 0o644); err != nil {
			t.Fatal(err)
		}
		code, _, errOut = runCLI(t, "verify", "e2e-st96", "--log", logPath, "--scrape-dir", scrapeDir, "--dict-file", dictPath, "--check-namespaces=false")
		if code != 1 || !strings.Contains(errOut, "expected dictionary mode 0600") {
			t.Fatalf("expected e2e-st96 mode failure, got code=%d stderr=%q", code, errOut)
		}
	})

	t.Run("e2e-ext-st96", func(t *testing.T) {
		tmp := t.TempDir()
		logPath := filepath.Join(tmp, "ext-st96.log")
		validLog := strings.Join([]string{
			"  Chamber Extensions      : mock-admission-check",
			"  Workflows Submitted     : 12/12",
			"  Workloads: finished=12, failed=0",
			"Total Evictions | kueue_evicted_workloads_total | 1",
			"Total Reclaims  | kueue_preempted_workloads_total | 1",
			"kueue_admission_checks_wait_time_seconds (checks_wait_p50=0.5s)",
			"=== 4. Catalog Metrics Not Emitted in This Run ===",
			"other_unused_metric",
		}, "\n")
		if err := os.WriteFile(logPath, []byte(validLog), 0o644); err != nil {
			t.Fatal(err)
		}
		code, out, errOut := runCLI(t, "verify", "e2e-ext-st96", "--log", logPath, "--check-namespaces=false")
		if code != 0 || !strings.Contains(out, "OK: ext-st96 verified (evictions=1, reclaims=1).") {
			t.Fatalf("expected e2e-ext-st96 pass, got code=%d stdout=%q stderr=%q", code, out, errOut)
		}

		// Metric appearing in Section 4 (not emitted) must fail.
		badLog := validLog + "\nkueue_admission_checks_wait_time_seconds\n"
		if err := os.WriteFile(logPath, []byte(badLog), 0o644); err != nil {
			t.Fatal(err)
		}
		code, _, errOut = runCLI(t, "verify", "e2e-ext-st96", "--log", logPath, "--check-namespaces=false")
		if code != 1 || !strings.Contains(errOut, "kueue_admission_checks_wait_time_seconds") {
			t.Fatalf("expected e2e-ext-st96 section 4 failure, got code=%d stderr=%q", code, errOut)
		}
	})

	t.Run("e2e-mk01", func(t *testing.T) {
		tmp := t.TempDir()
		metricsPath := filepath.Join(tmp, "mk01-metrics.json")
		validJSON := `{"metadata":{"workerCount":2,"jobsetCount":12,"collectionWarnings":[]},"dispatchSummary":{"totalNodes":8,"totalWorkerFinished":12,"totalEvicted":0,"minWorkerAdmitted":5}}`
		if err := os.WriteFile(metricsPath, []byte(validJSON), 0o644); err != nil {
			t.Fatal(err)
		}
		code, out, errOut := runCLI(t, "verify", "e2e-mk01", "--metrics-json", metricsPath, "--check-namespaces=false")
		if code != 0 || !strings.Contains(out, "OK: mk01 verified (workers=2, finished=12, min_worker_adm=5, evicted=0).") {
			t.Fatalf("expected e2e-mk01 pass, got code=%d stdout=%q stderr=%q", code, out, errOut)
		}

		// Non-empty collectionWarnings must fail.
		warnJSON := `{"metadata":{"workerCount":2,"jobsetCount":12,"collectionWarnings":["prom timeout"]},"dispatchSummary":{"totalNodes":8,"totalWorkerFinished":12,"totalEvicted":0,"minWorkerAdmitted":5}}`
		if err := os.WriteFile(metricsPath, []byte(warnJSON), 0o644); err != nil {
			t.Fatal(err)
		}
		code, _, errOut = runCLI(t, "verify", "e2e-mk01", "--metrics-json", metricsPath, "--check-namespaces=false")
		if code != 1 || !strings.Contains(errOut, "unexpected collectionWarnings") {
			t.Fatalf("expected e2e-mk01 warnings failure, got code=%d stderr=%q", code, errOut)
		}
	})
}
