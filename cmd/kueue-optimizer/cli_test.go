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
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func runCLI(t *testing.T, args ...string) (int, string, string) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	code := run(context.Background(), args, &stdout, &stderr)
	return code, stdout.String(), stderr.String()
}

func mustWriteFile(t *testing.T, path, content string, perm os.FileMode) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), perm); err != nil {
		t.Fatal(err)
	}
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
		{"chamber", "help", "render"},
		{"chamber", "render", "--help"},
		{"chamber", "apply", "--help"},
		{"chamber", "delete", "--help"},
		{"chamber", "cleanup", "--help"},
		{"chamber", "local-kubeconfig", "--help"},
		{"registry", "--help"},
		{"registry", "help", "status"},
		{"registry", "status", "--help"},
		{"registry", "stage", "--help"},
		{"registry", "push", "--help"},
		{"registry", "build-kueue", "--help"},
		{"registry", "delete", "--help"},
		{"registry", "gc", "--help"},
		{"registry", "port-forward", "--help"},
		{"metrics", "--help"},
		{"multikueue-metrics", "--help"},
		{"scenario-readme", "--help"},
		{"upstream-manifests", "--help"},
		{"upstream-manifests", "help", "render-kwok-nodes"},
		{"upstream-manifests", "set-namespace", "--help"},
		{"upstream-manifests", "patch-kwok-config", "--help"},
		{"upstream-manifests", "render-kwok-nodes", "--help"},
		{"upstream-manifests", "update-kwok-heartbeat", "--help"},
		{"upstream-manifests", "transform-kueue", "--help"},
		{"upstream-manifests", "transform-jobset", "--help"},
		{"gen-scenarios", "--help"},
		{"gen-scenarios", "help", "self-tests"},
		{"gen-scenarios", "sample-scrape", "--help"},
		{"gen-scenarios", "self-tests", "--help"},
		{"gen-scenarios", "self-tests-multikueue", "--help"},
		{"apply-option", "--help"},
		{"verify", "--help"},
		{"verify", "help", "kustomize"},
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

	// Unknown (and removed) subcommands must return exit code 2.
	for _, unknown := range []string{"nonexistent-subcommand", "demo", "multikueue-demo"} {
		code, _, errOut := runCLI(t, unknown)
		if code != 2 || !strings.Contains(errOut, "unknown subcommand") {
			t.Fatalf("subcommand %q: expected exit 2 + unknown subcommand error, got code=%d stderr=%q", unknown, code, errOut)
		}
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

	t.Run("explicit_false_on_negated_bool_flags", func(t *testing.T) {
		opts, _, _, err := parseTestrunnerArgs([]string{
			"--no-fair-sharing=false",
			"--no-watch", "--no-watch=false",
		})
		if err != nil {
			t.Fatalf("parseTestrunnerArgs: %v", err)
		}
		if opts.FairSharing == nil || !*opts.FairSharing {
			t.Fatalf("expected FairSharing=true via --no-fair-sharing=false, got %v", opts.FairSharing)
		}
		if !opts.WaitForCompletion {
			t.Fatalf("expected WaitForCompletion=true via --no-watch=false")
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

	t.Run("validate_testrunner_cli_args", func(t *testing.T) {
		if err := validateTestrunnerCLIArgs([]string{"--speedup", "2", "--duration", "30s", "--no-fair-sharing"}); err != nil {
			t.Fatalf("expected valid args, got %v", err)
		}
		if err := validateTestrunnerCLIArgs([]string{"--definitely-not-a-real-flag"}); err == nil {
			t.Fatalf("expected unknown flag error")
		}
		if err := validateTestrunnerCLIArgs([]string{"--missing-duration-policy", "invalid"}); err == nil {
			t.Fatalf("expected invalid choice error")
		}
	})

	t.Run("incluster_runner_flags", func(t *testing.T) {
		opts, _, _, err := parseTestrunnerArgsWithEnv([]string{"--runner-image=busybox:test"}, false)
		if err != nil {
			t.Fatalf("--runner-image parse failed: %v", err)
		}
		if opts.RunnerImage != "busybox:test" {
			t.Fatalf("unexpected runner image: %q", opts.RunnerImage)
		}
		if _, _, _, err := parseTestrunnerArgsWithEnv([]string{"--local"}, false); err == nil {
			t.Fatalf("expected error for removed --local flag")
		}
		if _, _, _, err := parseTestrunnerArgsWithEnv([]string{"--execution-mode=local"}, false); err == nil {
			t.Fatalf("expected error for removed --execution-mode flag")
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

func TestChamberRenderAdhocOnly(t *testing.T) {
	code, out, errOut := runCLI(t, "chamber", "render", "--adhoc-only", "--namespace", "kueue-optimizer-cli-test")
	if code != 0 {
		t.Fatalf("chamber render --adhoc-only failed (code=%d): stderr=%s", code, errOut)
	}
	if strings.Contains(out, "Note:") {
		t.Fatalf("unexpected Note: line on stdout of chamber render")
	}
	docs, err := schema.ParseYAMLUnstructured(out)
	if err != nil {
		t.Fatalf("ParseYAMLUnstructured failed: %v", err)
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
	mustWriteFile(t, baseInfra, baseContent, 0o644)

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
	mustWriteFile(t, filepath.Join(optionDir, "01-overrides.yaml"), overrideYAML, 0o644)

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
	mustWriteFile(t, filepath.Join(badDir, "extra.yaml"),
		"apiVersion: kueue.x-k8s.io/v1beta2\nkind: ClusterQueue\nmetadata:\n  name: does-not-exist\n", 0o644)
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
	docs, err := schema.ParseYAMLUnstructured(out)
	if err != nil {
		t.Fatalf("ParseYAMLUnstructured: %v", err)
	}
	if len(docs) != 2 || docs[0] == nil || docs[0].GetKind() != "Node" || docs[1] == nil || docs[1].GetKind() != "Node" {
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
		mustWriteFile(t, logPath, validLog, 0o644)
		var infraLines []string
		for i := 0; i < 8; i++ {
			infraLines = append(infraLines, `{"eventType":"New","payload":{"kind":"Node"}}`)
		}
		infraLines = append(infraLines, `{"eventType":"New","payload":{"kind":"ClusterQueue"}}`)
		mustWriteFile(t, filepath.Join(scrapeDir, "infra.json"), strings.Join(infraLines, "\n")+"\n", 0o644)
		mustWriteFile(t, filepath.Join(scrapeDir, "workflows.json"), `{"eventType":"New","payload":{"objectKind":"JobSet"}}`+"\n", 0o644)
		var execLines []string
		for i := 0; i < 8; i++ {
			execLines = append(execLines, `{"eventType":"FullExecution","payload":{}}`)
		}
		mustWriteFile(t, filepath.Join(scrapeDir, "execution-time.json"), strings.Join(execLines, "\n")+"\n", 0o644)
		mustWriteFile(t, filepath.Join(scrapeDir, "README.md"), "# Scenario\n## 1. Scenario Overview\n", 0o644)

		code, out, errOut := runCLI(t, "verify", "e2e-st02", "--log", logPath, "--scrape-dir", scrapeDir, "--check-namespaces=false")
		if code != 0 || !strings.Contains(out, "OK: st02 verified (infra=9, workflows=1, full_exec=8).") {
			t.Fatalf("expected e2e-st02 pass, got code=%d stdout=%q stderr=%q", code, out, errOut)
		}

		// Non-zero eviction must fail.
		mustWriteFile(t, logPath, strings.ReplaceAll(validLog, "| 0", "| 1"), 0o644)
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
		mustWriteFile(t, logPath, validLog, 0o644)
		for _, fn := range []string{"infra.json", "workflows.json", "execution-time.json"} {
			mustWriteFile(t, filepath.Join(scrapeDir, fn), `{"eventType":"New","payload":{"name":"anon-001"}}`+"\n", 0o644)
		}
		mustWriteFile(t, filepath.Join(scrapeDir, "README.md"), "## 1. Scenario Overview\n", 0o644)
		dictContent := "cohort-enterprise-ai -> c-1\ncq-research-gpu -> cq-1\ncq-ads-serving -> cq-2\norg-ml-research -> ns-1\nkwok-node-0 -> n-0\n"
		mustWriteFile(t, dictPath, dictContent, 0o600)
		if err := os.Chmod(dictPath, 0o600); err != nil {
			t.Fatal(err)
		}

		code, out, errOut := runCLI(t, "verify", "e2e-st96", "--log", logPath, "--scrape-dir", scrapeDir, "--dict-file", dictPath, "--check-namespaces=false")
		if code != 0 || !strings.Contains(out, "OK: st96 verified (evictions=2, zero leaks, dictionary mode 0600).") {
			t.Fatalf("expected e2e-st96 pass, got code=%d stdout=%q stderr=%q", code, out, errOut)
		}

		// Plaintext leak into anonymized file must fail.
		mustWriteFile(t, filepath.Join(scrapeDir, "workflows.json"), `{"payload":{"user":"alice"}}`+"\n", 0o644)
		code, _, errOut = runCLI(t, "verify", "e2e-st96", "--log", logPath, "--scrape-dir", scrapeDir, "--dict-file", dictPath, "--check-namespaces=false")
		if code != 1 || !strings.Contains(errOut, `plaintext token "alice" leaked`) {
			t.Fatalf("expected e2e-st96 leak failure, got code=%d stderr=%q", code, errOut)
		}

		// Non-0600 dict permissions must fail.
		mustWriteFile(t, filepath.Join(scrapeDir, "workflows.json"), `{"eventType":"New"}`+"\n", 0o644)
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
		mustWriteFile(t, logPath, validLog, 0o644)
		code, out, errOut := runCLI(t, "verify", "e2e-ext-st96", "--log", logPath, "--check-namespaces=false")
		if code != 0 || !strings.Contains(out, "OK: ext-st96 verified (evictions=1, reclaims=1).") {
			t.Fatalf("expected e2e-ext-st96 pass, got code=%d stdout=%q stderr=%q", code, out, errOut)
		}

		// Metric appearing in Section 4 (not emitted) must fail.
		mustWriteFile(t, logPath, validLog+"\nkueue_admission_checks_wait_time_seconds\n", 0o644)
		code, _, errOut = runCLI(t, "verify", "e2e-ext-st96", "--log", logPath, "--check-namespaces=false")
		if code != 1 || !strings.Contains(errOut, "kueue_admission_checks_wait_time_seconds") {
			t.Fatalf("expected e2e-ext-st96 section 4 failure, got code=%d stderr=%q", code, errOut)
		}
	})

	t.Run("e2e-mk01", func(t *testing.T) {
		tmp := t.TempDir()
		metricsPath := filepath.Join(tmp, "mk01-metrics.json")
		validJSON := `{"metadata":{"workerCount":2,"jobsetCount":12,"collectionWarnings":[]},"dispatchSummary":{"totalNodes":8,"totalWorkerFinished":12,"totalEvicted":0,"minWorkerAdmitted":5}}`
		mustWriteFile(t, metricsPath, validJSON, 0o644)
		code, out, errOut := runCLI(t, "verify", "e2e-mk01", "--metrics-json", metricsPath, "--check-namespaces=false")
		if code != 0 || !strings.Contains(out, "OK: mk01 verified (workers=2, finished=12, min_worker_adm=5, evicted=0).") {
			t.Fatalf("expected e2e-mk01 pass, got code=%d stdout=%q stderr=%q", code, out, errOut)
		}

		// Non-empty collectionWarnings must fail.
		warnJSON := `{"metadata":{"workerCount":2,"jobsetCount":12,"collectionWarnings":["prom timeout"]},"dispatchSummary":{"totalNodes":8,"totalWorkerFinished":12,"totalEvicted":0,"minWorkerAdmitted":5}}`
		mustWriteFile(t, metricsPath, warnJSON, 0o644)
		code, _, errOut = runCLI(t, "verify", "e2e-mk01", "--metrics-json", metricsPath, "--check-namespaces=false")
		if code != 1 || !strings.Contains(errOut, "unexpected collectionWarnings") {
			t.Fatalf("expected e2e-mk01 warnings failure, got code=%d stderr=%q", code, errOut)
		}
	})
}

func TestNewScaleDiagnosticsAndStrictFlags(t *testing.T) {
	opts, _, _, err := parseTestrunnerArgs([]string{
		"testscenarios/demo",
		"--apiserver-resource-profile", "xlarge",
		"--etcd-resource-profile", "large",
		"--kueue-resource-profile", "small",
		"--strict-feature-gates",
		"--pprof-dir", "/tmp/pprof-out",
		"--pprof-duration", "45s",
		"--pprof-delay", "10s",
		"--scrape-output-dir", "/tmp/scrape-out",
		"--scrape-strict-anonymization",
		"--scrape-leak-report-file", "/tmp/leak.txt",
	})
	if err != nil {
		t.Fatalf("parseTestrunnerArgs: %v", err)
	}
	if opts.APIServerResourceProfile != "xlarge" || opts.EtcdResourceProfile != "large" || opts.KueueResourceProfile != "small" {
		t.Fatalf("unexpected component resource profiles: api=%q etcd=%q kueue=%q",
			opts.APIServerResourceProfile, opts.EtcdResourceProfile, opts.KueueResourceProfile)
	}
	if !opts.StrictFeatureGates {
		t.Fatal("expected StrictFeatureGates=true")
	}
	if opts.PprofDir != "/tmp/pprof-out" || opts.PprofDuration != "45s" || opts.PprofDelay != "10s" {
		t.Fatalf("unexpected pprof opts: dir=%q dur=%q delay=%q", opts.PprofDir, opts.PprofDuration, opts.PprofDelay)
	}
	if !opts.ScrapeStrictAnonymization || opts.ScrapeLeakReportFile != "/tmp/leak.txt" {
		t.Fatalf("unexpected scrape strict opts: strict=%v leak=%q", opts.ScrapeStrictAnonymization, opts.ScrapeLeakReportFile)
	}

	// Verify chamber render wires component resource profiles, pprof, autoscaler eviction protection, and strict feature gates.
	code, out, errOut := runCLI(t, "chamber", "render",
		"--adhoc-only",
		"--namespace", "test-render-ns",
		"--apiserver-resource-profile", "large",
		"--etcd-resource-profile", "xlarge",
		"--kueue-resource-profile", "small",
		"--enable-pprof",
		"--strict-feature-gates",
	)
	if code != 0 {
		t.Fatalf("chamber render failed: code=%d stderr=%s", code, errOut)
	}
	for _, want := range []string{
		"name: pprof",
		"containerPort: 6060",
		"port: 6060",
		"pprofBindAddress: :6060",
		"podAntiAffinity:",
		"kube-apiserver-metrics",
		`cluster-autoscaler.kubernetes.io/safe-to-evict: "false"`,
	} {
		if !strings.Contains(out, want) {
			t.Errorf("chamber render output missing %q", want)
		}
	}
	if gotCount := strings.Count(out, `cluster-autoscaler.kubernetes.io/safe-to-evict: "false"`); gotCount != 9 {
		t.Errorf("expected all 9 chamber base Deployments to carry cluster-autoscaler.kubernetes.io/safe-to-evict=false, got %d", gotCount)
	}

	// Verify chamber render --strict-feature-gates fails fast on an unrecognized feature gate.
	code, _, errOut = runCLI(t, "chamber", "render",
		"--adhoc-only",
		"--namespace", "test-render-ns",
		"--kueue-feature-gates", "NonExistentTestGate=true",
		"--strict-feature-gates",
	)
	if code == 0 || !strings.Contains(errOut, "strict feature gate") {
		t.Fatalf("expected chamber render --strict-feature-gates to fail on unknown gate, got code=%d stderr=%q", code, errOut)
	}
}

func TestVerifySelfTestCLI(t *testing.T) {
	t.Run("list", func(t *testing.T) {
		code, out, errOut := runCLI(t, "verify", "self-test", "--list")
		if code != 0 {
			t.Fatalf("verify self-test --list failed: code=%d stderr=%q", code, errOut)
		}
		for _, want := range []string{
			"Single-cluster self-tests (101):",
			"MultiKueue self-tests (30):",
			"Registered A/B pairs (25):",
			"131/131 scenarios",
			"st01",
			"st101",
			"mk01",
			"mk30",
			"st06:st07",
			"mk16:mk17",
		} {
			if !strings.Contains(out, want) {
				t.Errorf("verify self-test --list output missing %q", want)
			}
		}
	})

	t.Run("single-pair-and-results-dir", func(t *testing.T) {
		tmp := t.TempDir()
		st06Path := filepath.Join(tmp, "st06-metrics.json")
		st07Path := filepath.Join(tmp, "st07-metrics.json")
		mustWriteFile(t, st06Path, `{
			"quotaRows": [["ClusterQueue Quotas (All)", "google.com/tpu", "52.00%", "100.00%", "100.00%", "53.00%", "100.00%", "17 / 32"]],
			"waitTimeByPriority": [["ALL", "35.0s", "44.0s", "45.0s", "35.5s", "8"]],
			"evictionsSummary": [["Total Evictions", "kueue_evicted_workloads_total", "0", ""]],
			"saturationSubtitle": "Qualifying Workloads: 8 (completed=8) | Excluded: 0 | Unadmitted: 0",
			"saturationRows": [["google.com/tpu", "32", "52.00%", "52.00%", "0.00%", "52.00%", "52 / 100"]]
		}`, 0o644)
		mustWriteFile(t, st07Path, `{
			"quotaRows": [["ClusterQueue Quotas (All)", "google.com/tpu", "70.00%", "100.00%", "100.00%", "71.00%", "100.00%", "23 / 32"]],
			"waitTimeByPriority": [["ALL", "1.1s", "28.0s", "29.0s", "4.8s", "8"]],
			"evictionsSummary": [["Total Evictions", "kueue_evicted_workloads_total", "0", ""]],
			"saturationSubtitle": "Qualifying Workloads: 8 (completed=8) | Excluded: 0 | Unadmitted: 0",
			"saturationRows": [["google.com/tpu", "32", "70.00%", "70.00%", "0.00%", "70.00%", "70 / 100"]]
		}`, 0o644)

		code, out, errOut := runCLI(t, "verify", "self-test", "--scenario", "st06", "--metrics-json", st06Path)
		if code != 0 || !strings.Contains(out, "OK: st06 verified") {
			t.Fatalf("verify self-test st06 failed: code=%d stdout=%q stderr=%q", code, out, errOut)
		}

		code, out, errOut = runCLI(t, "verify", "self-test-pair", "--pair", "st06:st07", "--a-metrics", st06Path, "--b-metrics", st07Path)
		if code != 0 || !strings.Contains(out, "OK: st06:st07 verified") {
			t.Fatalf("verify self-test-pair st06:st07 failed: code=%d stdout=%q stderr=%q", code, out, errOut)
		}

		code, out, errOut = runCLI(t, "verify", "self-test", "--results-dir", tmp)
		if code != 0 || !strings.Contains(out, "OK: all 3 self-test target(s) passed verification.") {
			t.Fatalf("verify self-test --results-dir failed: code=%d stdout=%q stderr=%q", code, out, errOut)
		}

		// Unknown pair returns exit 2.
		code, _, errOut = runCLI(t, "verify", "self-test-pair", "--pair", "st01:st99", "--a-metrics", st06Path, "--b-metrics", st07Path)
		if code != 2 || !strings.Contains(errOut, "unknown self-test pair") {
			t.Fatalf("expected exit 2 on unknown pair, got code=%d stderr=%q", code, errOut)
		}
	})
}
