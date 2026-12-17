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
	"regexp"
	"strconv"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
)

const chamberNamespaceLabelSelector = "kueue-optimizer.gke.io/chamber=true"

var (
	reTotalEvictions = regexp.MustCompile(`Total Evictions\s*\|\s*kueue_evicted_workloads_total\s*\|\s*(\d+)`)
	reTotalReclaims  = regexp.MustCompile(`Total Reclaims\s*\|\s*kueue_preempted_workloads_total\s*\|\s*(\d+)`)
)

var st96ForbiddenTokens = []string{
	"cohort-enterprise-ai",
	"cq-research-gpu",
	"cq-ads-serving",
	"org-ml-research",
	"org-ads-ranking",
	"lq-research-main",
	"lq-ads-prod",
	"rf-v7x-shared",
	"res-pretrain",
	"ads-eval",
	"rj-pretrain-worker",
	"rj-ads-eval",
	"kwok-node-",
	"alice",
	"bob",
	"llm-pretrain-secret",
	"ctr-ranker-secret",
	"cc-4201",
	"cc-7100",
	"research",
	"ads-ranking",
	"ai-research",
	"monetization",
}

var st96ExpectedDictTokens = []string{
	"cohort-enterprise-ai",
	"cq-research-gpu",
	"cq-ads-serving",
	"org-ml-research",
	"kwok-node-0",
}

func runVerifyE2EST02(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	logPath := ""
	scrapeDir := ""
	checkNamespaces := true

	fs := newFlagSet("verify e2e-st02", io.Discard)
	fs.StringVar(&logPath, "log", "", "Path to captured st02 testrunner log file (required)")
	fs.StringVar(&scrapeDir, "scrape-dir", "", "Path to st02 scraped scenario output directory (required)")
	fs.BoolVar(&checkNamespaces, "check-namespaces", true, "Verify no leftover chamber namespaces exist on the host cluster")

	const usage = "Usage:\n  kueue-optimizer verify e2e-st02 --log <path> --scrape-dir <dir> [--check-namespaces]"
	if done, code := parseFlags(fs, args, stdout, stderr, usage); done {
		return code
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "ERROR: unexpected positional arguments: %v\n", fs.Args())
		return 2
	}
	if err := checkRequiredFlags(fs, "log", "scrape-dir"); err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 2
	}

	if err := verifyE2EST02(ctx, logPath, scrapeDir, checkNamespaces, stdout); err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}
	return 0
}

func verifyE2EST02(ctx context.Context, logPath, scrapeDir string, checkNamespaces bool, stdout io.Writer) error {
	rawLog, err := os.ReadFile(logPath)
	if err != nil {
		return fmt.Errorf("read st02 log %q: %w", logPath, err)
	}
	logText := string(rawLog)

	if !strings.Contains(logText, "Workflows Submitted     : 8/8") {
		return fmt.Errorf("expected 8/8 submitted workflows in st02")
	}
	if !strings.Contains(logText, "finished=8") {
		return fmt.Errorf("expected finished=8 workloads in st02")
	}
	if !strings.Contains(logText, "succeeded=8, failed=0") {
		return fmt.Errorf("expected succeeded=8, failed=0 pods in st02")
	}
	if strings.Contains(logText, "Control Plane Health") {
		return fmt.Errorf("unexpected control plane health issue in st02")
	}
	if !strings.Contains(logText, "=== 5.4 Effective Uninterrupted Cluster Saturation ===") {
		return fmt.Errorf("expected Section 5.4 metrics report heading in st02")
	}
	evictions, ok := extractMetricCounter(reTotalEvictions, logText)
	if !ok || evictions != 0 {
		return fmt.Errorf("expected 0 evictions in st02, matched=%v value=%d", ok, evictions)
	}

	infra, err := readJSONLObjects(filepath.Join(scrapeDir, "infra.json"))
	if err != nil {
		return fmt.Errorf("st02 infra.json: %w", err)
	}
	wfs, err := readJSONLObjects(filepath.Join(scrapeDir, "workflows.json"))
	if err != nil {
		return fmt.Errorf("st02 workflows.json: %w", err)
	}
	execs, err := readJSONLObjects(filepath.Join(scrapeDir, "execution-time.json"))
	if err != nil {
		return fmt.Errorf("st02 execution-time.json: %w", err)
	}

	nodeCount := 0
	hasClusterQueue := false
	for _, ev := range infra {
		payload, _ := ev["payload"].(map[string]any)
		kind, _ := payload["kind"].(string)
		evType, _ := ev["eventType"].(string)
		if kind == "Node" && evType == "New" {
			nodeCount++
		}
		if kind == "ClusterQueue" {
			hasClusterQueue = true
		}
	}
	if nodeCount != 8 {
		return fmt.Errorf("expected 8 scraped Nodes, got %d", nodeCount)
	}
	if !hasClusterQueue {
		return fmt.Errorf("expected scraped ClusterQueue")
	}

	hasJobSet := false
	for _, ev := range wfs {
		payload, _ := ev["payload"].(map[string]any)
		if objKind, _ := payload["objectKind"].(string); objKind == "JobSet" {
			hasJobSet = true
			break
		}
	}
	if !hasJobSet {
		return fmt.Errorf("expected scraped JobSets")
	}

	fullExecCount := 0
	for _, ev := range execs {
		if evType, _ := ev["eventType"].(string); evType == "FullExecution" {
			fullExecCount++
		}
	}
	if fullExecCount < 8 {
		return fmt.Errorf("expected >=8 FullExecution entries, got %d", fullExecCount)
	}

	if err := verifyScenarioReadmeExists(scrapeDir); err != nil {
		return err
	}
	if checkNamespaces {
		if err := verifyNoLeftoverChamberNamespaces(ctx, "st02"); err != nil {
			return err
		}
	}

	fmt.Fprintf(stdout, "OK: st02 verified (infra=%d, workflows=%d, full_exec=%d).\n", len(infra), len(wfs), fullExecCount)
	return nil
}

func runVerifyE2EST96(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	logPath := ""
	scrapeDir := ""
	dictFile := ""
	checkNamespaces := true

	fs := newFlagSet("verify e2e-st96", io.Discard)
	fs.StringVar(&logPath, "log", "", "Path to captured st96 testrunner log file (required)")
	fs.StringVar(&scrapeDir, "scrape-dir", "", "Path to st96 anonymized scrape directory (required)")
	fs.StringVar(&dictFile, "dict-file", "", "Path to st96 deanonymization dictionary file (required)")
	fs.BoolVar(&checkNamespaces, "check-namespaces", true, "Verify no leftover chamber namespaces exist on the host cluster")

	const usage = "Usage:\n  kueue-optimizer verify e2e-st96 --log <path> --scrape-dir <dir> --dict-file <path> [--check-namespaces]"
	if done, code := parseFlags(fs, args, stdout, stderr, usage); done {
		return code
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "ERROR: unexpected positional arguments: %v\n", fs.Args())
		return 2
	}
	if err := checkRequiredFlags(fs, "log", "scrape-dir", "dict-file"); err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 2
	}

	if err := verifyE2EST96(ctx, logPath, scrapeDir, dictFile, checkNamespaces, stdout); err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}
	return 0
}

func verifyE2EST96(ctx context.Context, logPath, scrapeDir, dictFile string, checkNamespaces bool, stdout io.Writer) error {
	rawLog, err := os.ReadFile(logPath)
	if err != nil {
		return fmt.Errorf("read st96 log %q: %w", logPath, err)
	}
	logText := string(rawLog)

	if !strings.Contains(logText, "Workflows Submitted     : 12/12") {
		return fmt.Errorf("expected 12/12 submitted workflows in st96")
	}
	if !strings.Contains(logText, "finished=12") {
		return fmt.Errorf("expected finished=12 workloads in st96")
	}
	if !strings.Contains(logText, "failed=0") {
		return fmt.Errorf("expected failed=0 pods in st96")
	}
	if strings.Contains(logText, "Control Plane Health") {
		return fmt.Errorf("unexpected control plane health issue in st96")
	}
	evictions, okEv := extractMetricCounter(reTotalEvictions, logText)
	if !okEv || evictions < 1 {
		return fmt.Errorf("expected Cohort reclaim eviction(s) in st96, matched=%v value=%d", okEv, evictions)
	}
	reclaims, okRec := extractMetricCounter(reTotalReclaims, logText)
	if !okRec || reclaims < 1 {
		return fmt.Errorf("expected >=1 Cohort reclaim in st96, matched=%v value=%d", okRec, reclaims)
	}

	for _, fname := range []string{"infra.json", "workflows.json", "execution-time.json"} {
		fullPath := filepath.Join(scrapeDir, fname)
		rawBytes, err := os.ReadFile(fullPath)
		if err != nil {
			return fmt.Errorf("read %s: %w", fullPath, err)
		}
		raw := string(rawBytes)
		nonEmpty := 0
		for i, line := range strings.Split(raw, "\n") {
			trimmed := strings.TrimSpace(line)
			if trimmed == "" {
				continue
			}
			nonEmpty++
			var parsed any
			if err := json.Unmarshal([]byte(trimmed), &parsed); err != nil {
				return fmt.Errorf("invalid JSON in %s line %d: %w", fname, i+1, err)
			}
		}
		if nonEmpty == 0 {
			return fmt.Errorf("expected non-empty %s", fname)
		}
		for _, tok := range st96ForbiddenTokens {
			if strings.Contains(raw, tok) {
				return fmt.Errorf("plaintext token %q leaked into anonymized %s", tok, fname)
			}
		}
	}

	if err := verifyScenarioReadmeExists(scrapeDir); err != nil {
		return err
	}

	dictInfo, err := os.Stat(dictFile)
	if err != nil || !dictInfo.Mode().IsRegular() {
		return fmt.Errorf("expected dictionary file %q to be created", dictFile)
	}
	modeBits := dictInfo.Mode() & (os.ModePerm | os.ModeSetuid | os.ModeSetgid | os.ModeSticky)
	if modeBits != 0o600 {
		return fmt.Errorf("expected dictionary mode 0600, got %#o", modeBits)
	}
	dictBytes, err := os.ReadFile(dictFile)
	if err != nil {
		return fmt.Errorf("read dictionary file %q: %w", dictFile, err)
	}
	dictText := string(dictBytes)
	for _, expectedOrig := range st96ExpectedDictTokens {
		if !strings.Contains(dictText, expectedOrig) {
			return fmt.Errorf("expected %q mapping in dictionary", expectedOrig)
		}
	}

	if checkNamespaces {
		if err := verifyNoLeftoverChamberNamespaces(ctx, "st96"); err != nil {
			return err
		}
	}

	fmt.Fprintf(stdout, "OK: st96 verified (evictions=%d, zero leaks, dictionary mode 0600).\n", evictions)
	return nil
}

func runVerifyE2EExtST96(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	logPath := ""
	checkNamespaces := true

	fs := newFlagSet("verify e2e-ext-st96", io.Discard)
	fs.StringVar(&logPath, "log", "", "Path to captured ext-st96 testrunner log file (required)")
	fs.BoolVar(&checkNamespaces, "check-namespaces", true, "Verify no leftover chamber namespaces exist on the host cluster")

	const usage = "Usage:\n  kueue-optimizer verify e2e-ext-st96 --log <path> [--check-namespaces]"
	if done, code := parseFlags(fs, args, stdout, stderr, usage); done {
		return code
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "ERROR: unexpected positional arguments: %v\n", fs.Args())
		return 2
	}
	if err := checkRequiredFlags(fs, "log"); err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 2
	}

	if err := verifyE2EExtST96(ctx, logPath, checkNamespaces, stdout); err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}
	return 0
}

func verifyE2EExtST96(ctx context.Context, logPath string, checkNamespaces bool, stdout io.Writer) error {
	rawLog, err := os.ReadFile(logPath)
	if err != nil {
		return fmt.Errorf("read ext-st96 log %q: %w", logPath, err)
	}
	logText := string(rawLog)

	if !strings.Contains(logText, "Chamber Extensions      : mock-admission-check") {
		return fmt.Errorf("expected Chamber Extensions summary line")
	}
	if !strings.Contains(logText, "Workflows Submitted     : 12/12") {
		return fmt.Errorf("expected 12/12 submitted workflows in ext-st96")
	}
	if !strings.Contains(logText, "finished=12") {
		return fmt.Errorf("expected finished=12 workloads in ext-st96")
	}
	if !strings.Contains(logText, "failed=0") {
		return fmt.Errorf("expected failed=0 pods in ext-st96")
	}
	if strings.Contains(logText, "Control Plane Health") {
		return fmt.Errorf("unexpected control plane health issue in ext-st96")
	}
	evictions, okEv := extractMetricCounter(reTotalEvictions, logText)
	if !okEv || evictions < 1 {
		return fmt.Errorf("expected Cohort reclaim eviction(s) in ext-st96, matched=%v value=%d", okEv, evictions)
	}
	reclaims, okRec := extractMetricCounter(reTotalReclaims, logText)
	if !okRec || reclaims < 1 {
		return fmt.Errorf("expected >=1 Cohort reclaim in ext-st96, matched=%v value=%d", okRec, reclaims)
	}

	sec3, sec4, _ := strings.Cut(logText, "=== 4. Catalog Metrics Not Emitted")
	if !strings.Contains(sec3, "checks_wait_") || strings.Contains(sec4, "kueue_admission_checks_wait_time_seconds") {
		return fmt.Errorf("expected kueue_admission_checks_wait_time_seconds to be emitted in Section 3")
	}

	if checkNamespaces {
		if err := verifyNoLeftoverChamberNamespaces(ctx, "ext-st96"); err != nil {
			return err
		}
	}

	fmt.Fprintf(stdout, "OK: ext-st96 verified (evictions=%d, reclaims=%d).\n", evictions, reclaims)
	return nil
}

func runVerifyE2EMK01(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	metricsJSONPath := ""
	checkNamespaces := true

	fs := newFlagSet("verify e2e-mk01", io.Discard)
	fs.StringVar(&metricsJSONPath, "metrics-json", "", "Path to mk01 MultiKueue metrics JSON report (required)")
	fs.BoolVar(&checkNamespaces, "check-namespaces", true, "Verify no leftover chamber namespaces exist on the host cluster")

	const usage = "Usage:\n  kueue-optimizer verify e2e-mk01 --metrics-json <path> [--check-namespaces]"
	if done, code := parseFlags(fs, args, stdout, stderr, usage); done {
		return code
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "ERROR: unexpected positional arguments: %v\n", fs.Args())
		return 2
	}
	if err := checkRequiredFlags(fs, "metrics-json"); err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 2
	}

	if err := verifyE2EMK01(ctx, metricsJSONPath, checkNamespaces, stdout); err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}
	return 0
}

type e2eMK01Report struct {
	Metadata *struct {
		WorkerCount        *int     `json:"workerCount"`
		JobSetCount        *int     `json:"jobsetCount"`
		CollectionWarnings []string `json:"collectionWarnings"`
	} `json:"metadata"`
	DispatchSummary *struct {
		TotalNodes          *int `json:"totalNodes"`
		TotalWorkerFinished *int `json:"totalWorkerFinished"`
		TotalEvicted        *int `json:"totalEvicted"`
		MinWorkerAdmitted   *int `json:"minWorkerAdmitted"`
	} `json:"dispatchSummary"`
}

func verifyE2EMK01(ctx context.Context, metricsJSONPath string, checkNamespaces bool, stdout io.Writer) error {
	raw, err := os.ReadFile(metricsJSONPath)
	if err != nil {
		return fmt.Errorf("read mk01 metrics json %q: %w", metricsJSONPath, err)
	}
	var report e2eMK01Report
	if err := json.Unmarshal(raw, &report); err != nil {
		return fmt.Errorf("parse mk01 metrics json %q: %w", metricsJSONPath, err)
	}
	if report.Metadata == nil {
		return fmt.Errorf("missing metadata section in %q", metricsJSONPath)
	}
	if report.DispatchSummary == nil {
		return fmt.Errorf("missing dispatchSummary section in %q", metricsJSONPath)
	}
	meta := report.Metadata
	dispatch := report.DispatchSummary

	if meta.WorkerCount == nil || *meta.WorkerCount != 2 {
		return fmt.Errorf("expected 2 workers, got %v", intPtrStr(meta.WorkerCount))
	}
	if meta.JobSetCount == nil || *meta.JobSetCount != 12 {
		return fmt.Errorf("expected 12 JobSets, got %v", intPtrStr(meta.JobSetCount))
	}
	if len(meta.CollectionWarnings) > 0 {
		return fmt.Errorf("unexpected collectionWarnings: %v", meta.CollectionWarnings)
	}
	if dispatch.TotalNodes == nil || *dispatch.TotalNodes != 8 {
		return fmt.Errorf("expected 8 total simulated worker nodes, got %v", intPtrStr(dispatch.TotalNodes))
	}
	if dispatch.TotalWorkerFinished == nil || *dispatch.TotalWorkerFinished != 12 {
		return fmt.Errorf("expected 12 finished on workers, got %v", intPtrStr(dispatch.TotalWorkerFinished))
	}
	if dispatch.TotalEvicted == nil || *dispatch.TotalEvicted != 0 {
		return fmt.Errorf("expected 0 worker evictions, got %v", intPtrStr(dispatch.TotalEvicted))
	}
	if dispatch.MinWorkerAdmitted == nil || *dispatch.MinWorkerAdmitted < 1 {
		return fmt.Errorf("expected both workers to receive admissions, got minWorkerAdmitted=%v", intPtrStr(dispatch.MinWorkerAdmitted))
	}

	if checkNamespaces {
		if err := verifyNoLeftoverChamberNamespaces(ctx, "mk01"); err != nil {
			return err
		}
	}

	fmt.Fprintf(
		stdout,
		"OK: mk01 verified (workers=%d, finished=%d, min_worker_adm=%d, evicted=%d).\n",
		*meta.WorkerCount,
		*dispatch.TotalWorkerFinished,
		*dispatch.MinWorkerAdmitted,
		*dispatch.TotalEvicted,
	)
	return nil
}

func extractMetricCounter(re *regexp.Regexp, text string) (int, bool) {
	m := re.FindStringSubmatch(text)
	if len(m) < 2 {
		return 0, false
	}
	v, err := strconv.Atoi(m[1])
	if err != nil {
		return 0, false
	}
	return v, true
}

func readJSONLObjects(path string) ([]map[string]any, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read %q: %w", path, err)
	}
	var out []map[string]any
	for i, line := range strings.Split(string(raw), "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			continue
		}
		var obj map[string]any
		if err := json.Unmarshal([]byte(trimmed), &obj); err != nil {
			return nil, fmt.Errorf("parse %q line %d: %w", path, i+1, err)
		}
		out = append(out, obj)
	}
	return out, nil
}

func verifyScenarioReadmeExists(scrapeDir string) error {
	readmePath := filepath.Join(scrapeDir, "README.md")
	info, err := os.Stat(readmePath)
	if err != nil || !info.Mode().IsRegular() {
		return fmt.Errorf("expected generated README.md at %q", readmePath)
	}
	raw, err := os.ReadFile(readmePath)
	if err != nil {
		return fmt.Errorf("read %q: %w", readmePath, err)
	}
	if !strings.Contains(string(raw), "## 1. Scenario Overview") {
		return fmt.Errorf("expected '## 1. Scenario Overview' heading in %q", readmePath)
	}
	return nil
}

func verifyNoLeftoverChamberNamespaces(ctx context.Context, label string) error {
	host, err := k8sclient.NewHostClient("")
	if err != nil {
		return fmt.Errorf("connect host cluster for chamber namespace check after %s: %w", label, err)
	}
	list, err := host.Clientset().CoreV1().Namespaces().List(ctx, metav1.ListOptions{
		LabelSelector: chamberNamespaceLabelSelector,
	})
	if err != nil {
		return fmt.Errorf("list chamber namespaces after %s: %w", label, err)
	}
	if len(list.Items) > 0 {
		names := make([]string, 0, len(list.Items))
		for _, item := range list.Items {
			names = append(names, "namespace/"+item.Name)
		}
		return fmt.Errorf("leftover chamber namespace(s) after %s: %s", label, strings.Join(names, ", "))
	}
	return nil
}

func intPtrStr(p *int) string {
	if p == nil {
		return "<missing>"
	}
	return strconv.Itoa(*p)
}
