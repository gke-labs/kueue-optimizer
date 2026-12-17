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
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	kubefake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	jobsetfake "sigs.k8s.io/jobset/client-go/clientset/versioned/fake"
	kueuefake "sigs.k8s.io/kueue/client-go/clientset/versioned/fake"
)

func TestParseAndValidateAllowPlainLabels(t *testing.T) {
	validCases := []struct {
		pattern string
		match   []string
		noMatch []string
	}{
		{
			pattern: "pool",
			match:   []string{"pool", "POOL"},
			noMatch: []string{"corp.io/pool", "pool-2"},
		},
		{
			pattern: "topology.kubernetes.io/zone",
			match:   []string{"topology.kubernetes.io/zone"},
			noMatch: []string{"topology.kubernetes.io/region", "sub.topology.kubernetes.io/zone"},
		},
		{
			pattern: "corp.io/MyMixedKey",
			match:   []string{"corp.io/mymixedkey", "corp.io/MyMixedKey"},
			noMatch: []string{"corp.io/other", "sub.corp.io/MyMixedKey"},
		},
		{
			// Exact domain wildcard MUST NOT match subdomains (Issue #66 HNC requirement).
			pattern: "hnc.x-k8s.io/*",
			match:   []string{"hnc.x-k8s.io/included-namespace", "hnc.x-k8s.io/depth"},
			noMatch: []string{"team-a.tree.hnc.x-k8s.io/depth", "tree.hnc.x-k8s.io/depth", "included-namespace"},
		},
		{
			// Explicit subdomain wildcard MUST match subdomains ONLY, never the apex domain.
			pattern: "*.tree.hnc.x-k8s.io/*",
			match:   []string{"team-a.tree.hnc.x-k8s.io/depth", "a.b.tree.hnc.x-k8s.io/other"},
			noMatch: []string{"tree.hnc.x-k8s.io/depth", "hnc.x-k8s.io/depth", "not-tree.hnc.x-k8s.io/depth"},
		},
		{
			// Explicit subdomain + exact name matches only that name on subdomains.
			pattern: "*.tree.hnc.x-k8s.io/depth",
			match:   []string{"team-a.tree.hnc.x-k8s.io/depth", "a.b.tree.hnc.x-k8s.io/depth"},
			noMatch: []string{"team-a.tree.hnc.x-k8s.io/other", "tree.hnc.x-k8s.io/depth"},
		},
	}

	for _, tc := range validCases {
		pat, err := parseLabelAllowlistPattern(tc.pattern)
		if err != nil {
			t.Fatalf("parseLabelAllowlistPattern(%q) unexpected error: %v", tc.pattern, err)
		}
		if err := ValidateAllowPlainLabels([]string{tc.pattern}); err != nil {
			t.Fatalf("ValidateAllowPlainLabels(%q) unexpected error: %v", tc.pattern, err)
		}
		for _, k := range tc.match {
			if !pat.matches(strings.ToLower(k)) {
				t.Errorf("pattern %q expected to match %q, did not", tc.pattern, k)
			}
		}
		for _, k := range tc.noMatch {
			if pat.matches(strings.ToLower(k)) {
				t.Errorf("pattern %q expected NOT to match %q, matched", tc.pattern, k)
			}
		}
	}

	invalidPatterns := []string{
		"*",
		"*/*",
		"*/depth",
		"*.",
		"*.example.com",
		"*.example.com/foo*",
		"hnc.x-k8s.io/foo*",
		"a.*.example.com/*",
		"Corp.IO/key",
		"corp.io/a/b",
		"corp..io/*",
		"*.corp..io/*",
		"/name",
		"corp.io/",
		"bad key",
	}
	for _, raw := range invalidPatterns {
		if _, err := parseLabelAllowlistPattern(raw); err == nil {
			t.Errorf("parseLabelAllowlistPattern(%q) expected error, got nil", raw)
		}
		if err := ValidateAllowPlainLabels([]string{raw}); err == nil {
			t.Errorf("ValidateAllowPlainLabels(%q) expected error, got nil", raw)
		}
	}
}

func TestParseFlagsLabelAllowlistAndKeyHashing(t *testing.T) {
	var stderr bytes.Buffer

	cfg, _, _, err := parseFlags("cluster-scraper", []string{
		"--hash-names",
		"--allow-plain-labels", "hnc.x-k8s.io/*,topology.kubernetes.io/zone",
		"--allow-plain-labels", "*.public.example.com/*",
	}, &stderr)
	if err != nil {
		t.Fatalf("parseFlags allowlist valid failed: %v (stderr=%s)", err, stderr.String())
	}
	if !cfg.HashNames || !cfg.HashAllLabels || cfg.HashLabelKeys {
		t.Fatalf("unexpected cfg flags: HashNames=%v HashAllLabels=%v HashLabelKeys=%v", cfg.HashNames, cfg.HashAllLabels, cfg.HashLabelKeys)
	}
	if len(cfg.AllowPlainLabels) != 3 {
		t.Fatalf("expected 3 allow-plain-labels entries, got %v", cfg.AllowPlainLabels)
	}

	// Empty --allow-plain-labels="" still activates allowlist mode.
	stderr.Reset()
	cfgEmpty, _, _, err := parseFlags("cluster-scraper", []string{
		"--hash-names",
		"--allow-plain-labels", "",
	}, &stderr)
	if err != nil {
		t.Fatalf("parseFlags empty allow-plain-labels failed: %v", err)
	}
	if !cfgEmpty.HashAllLabels || len(cfgEmpty.AllowPlainLabels) != 0 {
		t.Fatalf("expected HashAllLabels=true with empty allowlist, got %+v", cfgEmpty)
	}

	// --hash-label-keys implies --hash-all-labels.
	stderr.Reset()
	cfgKeys, _, _, err := parseFlags("cluster-scraper", []string{
		"--full-anonymization",
		"--hash-label-keys",
	}, &stderr)
	if err != nil {
		t.Fatalf("parseFlags --hash-label-keys failed: %v", err)
	}
	if !cfgKeys.FullAnonymization || !cfgKeys.HashAllLabels || !cfgKeys.HashLabelKeys {
		t.Fatalf("expected FullAnonymization+HashAllLabels+HashLabelKeys, got %+v", cfgKeys)
	}

	// Banner mentions allowlist mode and key hashing.
	var banner bytes.Buffer
	PrintStartupBanner(&banner, cfgKeys)
	bannerStr := banner.String()
	for _, want := range []string{
		"Label Anonymization Mode",
		"Hash Label Keys",
		"k-<32-hex>",
		"<built-in control labels only>",
	} {
		if !strings.Contains(bannerStr, want) {
			t.Errorf("PrintStartupBanner missing %q:\n%s", want, bannerStr)
		}
	}

	// Invalid flag combinations must fail.
	badInvocations := [][]string{
		{"--hash-all-labels"},
		{"--allow-plain-labels", "hnc.x-k8s.io/*"},
		{"--hash-label-keys"},
		{"--hash-names", "--extra-hash-labels", "foo", "--hash-all-labels"},
		{"--hash-names", "--extra-hash-labels", "foo", "--allow-plain-labels", "bar"},
		{"--full-anonymization", "--extra-hash-labels", "foo", "--hash-label-keys"},
		{"--hash-names", "--allow-plain-labels", "*"},
		{"--hash-names", "--allow-plain-labels", "hnc.x-k8s.io/foo*"},
	}
	for _, args := range badInvocations {
		stderr.Reset()
		if _, _, _, err := parseFlags("cluster-scraper", args, &stderr); err == nil {
			t.Errorf("parseFlags(%v) expected error, got nil", args)
		}
	}
}

func TestLabelAllowlistNoBlanketDomainExemption(t *testing.T) {
	salt := []byte("unit-test-allowlist-salt-1234567890")
	h := NewSensitiveDataHasherWithOptions(HasherOptions{
		LabelAllowlistMode: true,
		AllowPlainLabels:   []string{"hnc.x-k8s.io/*"},
		Salt:               salt,
	})

	// Labels across kubernetes.io, k8s.io, x-k8s.io, custom domains, and unprefixed keys MUST all be hashed.
	mustHash := []string{
		"topology.kubernetes.io/zone",
		"topology.kubernetes.io/region",
		"node.kubernetes.io/instance-type",
		"kubernetes.io/os",
		"kubernetes.io/arch",
		"kubernetes.io/hostname",
		"beta.kubernetes.io/os",
		"app.kubernetes.io/name",
		"custom.k8s.io/secret",
		"custom.x-k8s.io/secret",
		"team-a.tree.hnc.x-k8s.io/depth",
		"sub.kueue-optimizer.gke.io/secret",
		"pool",
		"type",
		"cloud.google.com/gke-nodepool",
	}
	for _, k := range mustHash {
		if !h.ShouldHashLabel(k) {
			t.Errorf("ShouldHashLabel(%q) = false, want true in allowlist mode", k)
		}
		if !h.ShouldHashWorkloadLabel(k) {
			t.Errorf("ShouldHashWorkloadLabel(%q) = false, want true in allowlist mode", k)
		}
	}

	// Minimal built-in control labels + user allowlist stay plain.
	mustStayPlain := []string{
		"hnc.x-k8s.io/included-namespace",
		KueuePriorityClassLabel,
		KueueManagedLabel,
		"kueue.x-k8s.io/exclude",
		KueueMultiKueueOriginLabel,
		KueueMultiKueueWorkerPodLabel,
		"kueue.x-k8s.io/pod-group-total-count",
		"kueue.x-k8s.io/pod-group-fast-admission",
		KueuePodGroupPodIndexLabel,
		"kueue.x-k8s.io/max-exec-time-seconds",
		"kwok.x-k8s.io/node",
		"node.kubernetes.io/not-ready",
		"node.kubernetes.io/unschedulable",
		"batch.kubernetes.io/job-completion-index",
		"kueue-optimizer.gke.io/long-running-pod",
	}
	for _, k := range mustStayPlain {
		if h.ShouldHashLabel(k) {
			t.Errorf("ShouldHashLabel(%q) = true, want false", k)
		}
	}

	// Without --full-anonymization, entity-ref labels (queue-name, kubernetes.io/metadata.name) must match
	// plain LocalQueue/Namespace names instead of being hashed to h-....
	podLabels := SanitizeLabels(map[string]string{
		KueueQueueLabel:                   "team-lq",
		"kubernetes.io/metadata.name":     "team-ns",
		"hnc.x-k8s.io/included-namespace": "true",
		"team-a.tree.hnc.x-k8s.io/depth":  "1",
		"topology.kubernetes.io/zone":     "us-central1-a",
	}, h)
	if podLabels[KueueQueueLabel] != "team-lq" {
		t.Errorf("queue-name = %q, want plain 'team-lq' without --full-anonymization", podLabels[KueueQueueLabel])
	}
	if podLabels["kubernetes.io/metadata.name"] != "team-ns" {
		t.Errorf("metadata.name = %q, want plain 'team-ns' without --full-anonymization", podLabels["kubernetes.io/metadata.name"])
	}
	if podLabels["hnc.x-k8s.io/included-namespace"] != "true" {
		t.Errorf("hnc.x-k8s.io/included-namespace = %q, want 'true'", podLabels["hnc.x-k8s.io/included-namespace"])
	}
	if !strings.HasPrefix(podLabels["team-a.tree.hnc.x-k8s.io/depth"], "h-") {
		t.Errorf("team-a.tree.hnc.x-k8s.io/depth = %q, want hashed h-...", podLabels["team-a.tree.hnc.x-k8s.io/depth"])
	}
	if !strings.HasPrefix(podLabels["topology.kubernetes.io/zone"], "h-") {
		t.Errorf("topology.kubernetes.io/zone = %q, want hashed h-...", podLabels["topology.kubernetes.io/zone"])
	}

	// Under --full-anonymization + allowlist: user-allowlisted cloud.google.com/gke-nodepool stays plain,
	// while kubernetes.io/hostname is always hashed to match anonymized Node.metadata.name.
	hFull := NewSensitiveDataHasherWithOptions(HasherOptions{
		FullAnonymization:  true,
		LabelAllowlistMode: true,
		AllowPlainLabels:   []string{"cloud.google.com/gke-nodepool", "kubernetes.io/hostname"},
		Salt:               salt,
	})
	if hFull.ShouldHashLabel("cloud.google.com/gke-nodepool") {
		t.Errorf("explicitly allowlisted cloud.google.com/gke-nodepool should stay plain under allowlist mode")
	}
	if !hFull.ShouldHashLabel("kubernetes.io/hostname") {
		t.Errorf("kubernetes.io/hostname must stay hashed under --full-anonymization to match anonymized Node names")
	}
}

func TestNodeAffinityGtLtValidationAndScraperRunFailure(t *testing.T) {
	salt := []byte("unit-test-gt-lt-validation-salt-12345")

	// 1. Unit check: Required and Preferred Gt/Lt fail when key is not allowlisted.
	for _, tc := range []struct {
		name string
		aff  *corev1.Affinity
	}{
		{
			name: "required-Gt",
			aff: &corev1.Affinity{
				NodeAffinity: &corev1.NodeAffinity{
					RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
						NodeSelectorTerms: []corev1.NodeSelectorTerm{{
							MatchExpressions: []corev1.NodeSelectorRequirement{{
								Key: "hw.example.com/gpu-gen", Operator: corev1.NodeSelectorOpGt, Values: []string{"7"},
							}},
						}},
					},
				},
			},
		},
		{
			name: "preferred-Lt",
			aff: &corev1.Affinity{
				NodeAffinity: &corev1.NodeAffinity{
					PreferredDuringSchedulingIgnoredDuringExecution: []corev1.PreferredSchedulingTerm{{
						Weight: 50,
						Preference: corev1.NodeSelectorTerm{
							MatchExpressions: []corev1.NodeSelectorRequirement{{
								Key: "hw.example.com/rack-power-kw", Operator: corev1.NodeSelectorOpLt, Values: []string{"120"},
							}},
						},
					}},
				},
			},
		},
	} {
		hFail := NewSensitiveDataHasherWithOptions(HasherOptions{
			FullAnonymization:  true,
			LabelAllowlistMode: true,
			HashLabelKeys:      true,
			Salt:               salt,
		})
		if err := ValidateNodeAffinity(tc.aff, hFail); err == nil {
			t.Fatalf("%s: expected ValidateNodeAffinity error, got nil", tc.name)
		}
		_ = SanitizeAffinity(tc.aff, hFail)
		if err := SanitizeError(hFail); err == nil {
			t.Fatalf("%s: expected SanitizeError after SanitizeAffinity, got nil", tc.name)
		}

		// With the key allowlisted, numeric Gt/Lt values MUST stay plain integers even if a protected Cohort has the same string!
		hOK := NewSensitiveDataHasherWithOptions(HasherOptions{
			FullAnonymization:  true,
			LabelAllowlistMode: true,
			HashLabelKeys:      true,
			AllowPlainLabels:   []string{"hw.example.com/*"},
			Salt:               salt,
		})
		registerProtectedName(hOK, "Cohort", "7")
		registerProtectedName(hOK, "Cohort", "120")
		if err := ValidateNodeAffinity(tc.aff, hOK); err != nil {
			t.Fatalf("%s: unexpected ValidateNodeAffinity error with allowlist: %v", tc.name, err)
		}
		out := SanitizeAffinity(tc.aff, hOK)
		if err := SanitizeError(hOK); err != nil {
			t.Fatalf("%s: unexpected SanitizeError with allowlist: %v", tc.name, err)
		}
		rawOut, _ := json.Marshal(out)
		if !strings.Contains(string(rawOut), `"7"`) && !strings.Contains(string(rawOut), `"120"`) {
			t.Errorf("%s: expected plain numeric Gt/Lt value to be preserved, got %s", tc.name, string(rawOut))
		}
	}

	makeGtJob := func(name, key string, op corev1.NodeSelectorOperator, val string) *batchv1.Job {
		return &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: "default",
				Labels:    map[string]string{KueueQueueLabel: "lq-main"},
			},
			Spec: batchv1.JobSpec{
				Template: corev1.PodTemplateSpec{
					Spec: corev1.PodSpec{
						Affinity: &corev1.Affinity{
							NodeAffinity: &corev1.NodeAffinity{
								RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
									NodeSelectorTerms: []corev1.NodeSelectorTerm{{
										MatchExpressions: []corev1.NodeSelectorRequirement{{
											Key: key, Operator: op, Values: []string{val},
										}},
									}},
								},
							},
						},
						Containers: []corev1.Container{{Name: "c", Image: DefaultPauseImage}},
					},
				},
			},
		}
	}

	// 2. End-to-end Scraper.Run at t0: MUST fail before writing ReadyFile or emitting offending job.
	t.Run("scraper-fails-at-t0-on-non-allowlisted-Gt", func(t *testing.T) {
		tmp := t.TempDir()
		readyFile := filepath.Join(t.TempDir(), "ready.json")
		infraLog, _ := NewJSONEventLog(filepath.Join(tmp, "infra.json"))
		wfLog, _ := NewJSONEventLog(filepath.Join(tmp, "workflows.json"))
		execLog, _ := NewJSONEventLog(filepath.Join(tmp, "execution-time.json"))
		defer func() {
			_ = infraLog.Close()
			_ = wfLog.Close()
			_ = execLog.Close()
		}()

		kube := kubefake.NewSimpleClientset(makeGtJob("gt-job-t0", "hw.example.com/gpu-gen", corev1.NodeSelectorOpGt, "7"))
		s := NewScraper(Config{
			Interval:           5 * time.Second,
			HashNames:          true,
			FullAnonymization:  true,
			HashAllLabels:      true,
			HashLabelKeys:      true,
			HashSalt:           salt,
			DisableKueueConfig: true,
			ReadyFile:          readyFile,
			InfraFile:          filepath.Join(tmp, "infra.json"),
			WorkflowsFile:      filepath.Join(tmp, "workflows.json"),
			ExecutionTimeFile:  filepath.Join(tmp, "execution-time.json"),
		}, kube, kueuefake.NewSimpleClientset(), jobsetfake.NewSimpleClientset(), nil, infraLog, wfLog, execLog)

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		err := s.Run(ctx)
		if err == nil || !strings.Contains(err.Error(), "hw.example.com/gpu-gen") || !strings.Contains(err.Error(), "Gt") {
			t.Fatalf("expected Gt allowlist error from Scraper.Run, got: %v", err)
		}
		if _, statErr := os.Stat(readyFile); !os.IsNotExist(statErr) {
			t.Errorf("ReadyFile should not exist when t0 fails Gt/Lt validation")
		}
		if wfLog.Count() != 0 {
			t.Errorf("expected 0 workflow events written on failed Gt job, got %d", wfLog.Count())
		}
	})

	// 3. End-to-end Scraper.Run during watch (post-t0): MUST cancel runCtx and return Lt error immediately.
	t.Run("scraper-fails-during-watch-on-non-allowlisted-Lt", func(t *testing.T) {
		tmp := t.TempDir()
		infraLog, _ := NewJSONEventLog(filepath.Join(tmp, "infra.json"))
		wfLog, _ := NewJSONEventLog(filepath.Join(tmp, "workflows.json"))
		execLog, _ := NewJSONEventLog(filepath.Join(tmp, "execution-time.json"))
		defer func() {
			_ = infraLog.Close()
			_ = wfLog.Close()
			_ = execLog.Close()
		}()

		kube := kubefake.NewSimpleClientset()
		jobWatcher := watch.NewFake()
		kube.PrependWatchReactor("jobs", k8stesting.DefaultWatchReactor(jobWatcher, nil))

		s := NewScraper(Config{
			Interval:           30 * time.Second,
			HashNames:          true,
			FullAnonymization:  true,
			HashAllLabels:      true,
			HashLabelKeys:      true,
			HashSalt:           salt,
			DisableKueueConfig: true,
			InfraFile:          filepath.Join(tmp, "infra.json"),
			WorkflowsFile:      filepath.Join(tmp, "workflows.json"),
			ExecutionTimeFile:  filepath.Join(tmp, "execution-time.json"),
		}, kube, kueuefake.NewSimpleClientset(), jobsetfake.NewSimpleClientset(), nil, infraLog, wfLog, execLog)

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		errCh := make(chan error, 1)
		go func() {
			errCh <- s.Run(ctx)
		}()

		// Send post-t0 Job with Lt on non-allowlisted key.
		time.Sleep(150 * time.Millisecond)
		jobWatcher.Add(makeGtJob("lt-job-watch", "hw.example.com/rack-power-kw", corev1.NodeSelectorOpLt, "120"))

		select {
		case err := <-errCh:
			if err == nil || !strings.Contains(err.Error(), "hw.example.com/rack-power-kw") || !strings.Contains(err.Error(), "Lt") {
				t.Fatalf("expected Lt allowlist error from watch, got: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for Scraper.Run to fail on post-t0 Lt Job")
		}
	})

	// 4. Positive end-to-end Scraper.Run with allowlisted Gt key succeeds cleanly.
	t.Run("scraper-succeeds-when-Gt-key-allowlisted", func(t *testing.T) {
		tmp := t.TempDir()
		infraLog, _ := NewJSONEventLog(filepath.Join(tmp, "infra.json"))
		wfLog, _ := NewJSONEventLog(filepath.Join(tmp, "workflows.json"))
		execLog, _ := NewJSONEventLog(filepath.Join(tmp, "execution-time.json"))
		defer func() {
			_ = infraLog.Close()
			_ = wfLog.Close()
			_ = execLog.Close()
		}()

		kube := kubefake.NewSimpleClientset(makeGtJob("gt-job-ok", "hw.example.com/gpu-gen", corev1.NodeSelectorOpGt, "7"))
		s := NewScraper(Config{
			Interval:           5 * time.Second,
			HashNames:          true,
			FullAnonymization:  true,
			HashAllLabels:      true,
			HashLabelKeys:      true,
			AllowPlainLabels:   []string{"hw.example.com/gpu-gen"},
			HashSalt:           salt,
			DisableKueueConfig: true,
			InfraFile:          filepath.Join(tmp, "infra.json"),
			WorkflowsFile:      filepath.Join(tmp, "workflows.json"),
			ExecutionTimeFile:  filepath.Join(tmp, "execution-time.json"),
		}, kube, kueuefake.NewSimpleClientset(), jobsetfake.NewSimpleClientset(), nil, infraLog, wfLog, execLog)

		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		if err := s.Run(ctx); err != nil {
			t.Fatalf("Scraper.Run with allowlisted Gt key failed: %v", err)
		}
		if wfLog.Count() != 1 {
			t.Fatalf("expected 1 workflow event written, got %d", wfLog.Count())
		}
	})
}
