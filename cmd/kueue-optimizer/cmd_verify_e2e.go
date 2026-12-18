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
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

const chamberNamespaceLabelSelector = schema.ChamberNamespaceLabelKey + "=" + schema.ChamberNamespaceLabelValue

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

func runVerifyE2ECmd(
	ctx context.Context,
	name, label, usage string,
	args []string,
	stdout, stderr io.Writer,
	bindFlags func(fs *cliFlagSet),
	required []string,
	checkFn func() (string, error),
) int {
	checkNamespaces := true
	fs := newFlagSet("verify " + name)
	bindFlags(fs)
	fs.BoolVar(&checkNamespaces, "check-namespaces", true, "Verify no leftover chamber namespaces exist on the host cluster")
	if done, code := parseFlagsStrict(fs, args, stdout, stderr, usage, 0, required...); done {
		return code
	}
	okMsg, err := checkFn()
	if err == nil && checkNamespaces {
		err = verifyNoLeftoverChamberNamespaces(ctx, label)
	}
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}
	fmt.Fprintln(stdout, okMsg)
	return 0
}

type logAssertion struct {
	substr string
	forbid bool
	errMsg string
}

func assertLogSubstrings(logText string, checks []logAssertion) error {
	for _, c := range checks {
		has := strings.Contains(logText, c.substr)
		if (c.forbid && has) || (!c.forbid && !has) {
			return fmt.Errorf("%s", c.errMsg)
		}
	}
	return nil
}

func verifyST96CommonLog(logText, label string) (evictions, reclaims int, err error) {
	if err := assertLogSubstrings(logText, []logAssertion{
		{substr: "Workflows Submitted     : 12/12", errMsg: fmt.Sprintf("expected 12/12 submitted workflows in %s", label)},
		{substr: "finished=12", errMsg: fmt.Sprintf("expected finished=12 workloads in %s", label)},
		{substr: "failed=0", errMsg: fmt.Sprintf("expected failed=0 pods in %s", label)},
		{substr: "Control Plane Health", forbid: true, errMsg: fmt.Sprintf("unexpected control plane health issue in %s", label)},
	}); err != nil {
		return 0, 0, err
	}
	var okEv, okRec bool
	evictions, okEv = extractMetricCounter(reTotalEvictions, logText)
	if !okEv || evictions < 1 {
		return 0, 0, fmt.Errorf("expected Cohort reclaim eviction(s) in %s, matched=%v value=%d", label, okEv, evictions)
	}
	reclaims, okRec = extractMetricCounter(reTotalReclaims, logText)
	if !okRec || reclaims < 1 {
		return 0, 0, fmt.Errorf("expected >=1 Cohort reclaim in %s, matched=%v value=%d", label, okRec, reclaims)
	}
	return evictions, reclaims, nil
}

func runVerifyE2EST02(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	logPath, scrapeDir := "", ""
	const usage = "Usage:\n  kueue-optimizer verify e2e-st02 --log <path> --scrape-dir <dir> [--check-namespaces]"
	return runVerifyE2ECmd(ctx, "e2e-st02", "st02", usage, args, stdout, stderr,
		func(fs *cliFlagSet) {
			fs.StringVar(&logPath, "log", "", "Path to captured st02 testrunner log file (required)")
			fs.StringVar(&scrapeDir, "scrape-dir", "", "Path to st02 scraped scenario output directory (required)")
		},
		[]string{"log", "scrape-dir"},
		func() (string, error) { return verifyE2EST02(logPath, scrapeDir) },
	)
}

func verifyE2EST02(logPath, scrapeDir string) (string, error) {
	rawLog, err := os.ReadFile(logPath)
	if err != nil {
		return "", fmt.Errorf("read st02 log %q: %w", logPath, err)
	}
	logText := string(rawLog)

	if err := assertLogSubstrings(logText, []logAssertion{
		{substr: "Workflows Submitted     : 8/8", errMsg: "expected 8/8 submitted workflows in st02"},
		{substr: "finished=8", errMsg: "expected finished=8 workloads in st02"},
		{substr: "succeeded=8, failed=0", errMsg: "expected succeeded=8, failed=0 pods in st02"},
		{substr: "Control Plane Health", forbid: true, errMsg: "unexpected control plane health issue in st02"},
		{substr: "=== 5.4 Effective Uninterrupted Cluster Saturation ===", errMsg: "expected Section 5.4 metrics report heading in st02"},
	}); err != nil {
		return "", err
	}
	evictions, ok := extractMetricCounter(reTotalEvictions, logText)
	if !ok || evictions != 0 {
		return "", fmt.Errorf("expected 0 evictions in st02, matched=%v value=%d", ok, evictions)
	}

	infra, err := schema.LoadInfraEvents(filepath.Join(scrapeDir, "infra.json"), false)
	if err != nil {
		return "", fmt.Errorf("st02 infra.json: %w", err)
	}
	wfs, err := schema.LoadWorkflowEvents(filepath.Join(scrapeDir, "workflows.json"), false)
	if err != nil {
		return "", fmt.Errorf("st02 workflows.json: %w", err)
	}
	execIdx, err := schema.IndexExecutionTimes(filepath.Join(scrapeDir, "execution-time.json"), false, false)
	if err != nil {
		return "", fmt.Errorf("st02 execution-time.json: %w", err)
	}

	nodeCount, hasClusterQueue := 0, false
	for _, ev := range infra {
		if ev.Payload == nil {
			continue
		}
		kind := ev.Payload.GetKind()
		if kind == "Node" && ev.EventType == "New" {
			nodeCount++
		}
		if kind == "ClusterQueue" {
			hasClusterQueue = true
		}
	}
	if nodeCount != 8 {
		return "", fmt.Errorf("expected 8 scraped Nodes, got %d", nodeCount)
	}
	if !hasClusterQueue {
		return "", fmt.Errorf("expected scraped ClusterQueue")
	}

	hasJobSet := false
	for _, ev := range wfs {
		if ev.HasPayload && ev.Payload.ObjectKind == "JobSet" {
			hasJobSet = true
			break
		}
	}
	if !hasJobSet {
		return "", fmt.Errorf("expected scraped JobSets")
	}

	fullExecCount := execIdx.FullEvents
	if fullExecCount < 8 {
		return "", fmt.Errorf("expected >=8 FullExecution entries, got %d", fullExecCount)
	}

	if err := verifyScenarioReadmeExists(scrapeDir); err != nil {
		return "", err
	}
	return fmt.Sprintf("OK: st02 verified (infra=%d, workflows=%d, full_exec=%d).", len(infra), len(wfs), fullExecCount), nil
}

func runVerifyE2EST96(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	logPath, scrapeDir, dictFile := "", "", ""
	const usage = "Usage:\n  kueue-optimizer verify e2e-st96 --log <path> --scrape-dir <dir> --dict-file <path> [--check-namespaces]"
	return runVerifyE2ECmd(ctx, "e2e-st96", "st96", usage, args, stdout, stderr,
		func(fs *cliFlagSet) {
			fs.StringVar(&logPath, "log", "", "Path to captured st96 testrunner log file (required)")
			fs.StringVar(&scrapeDir, "scrape-dir", "", "Path to st96 anonymized scrape directory (required)")
			fs.StringVar(&dictFile, "dict-file", "", "Path to st96 deanonymization dictionary file (required)")
		},
		[]string{"log", "scrape-dir", "dict-file"},
		func() (string, error) { return verifyE2EST96(logPath, scrapeDir, dictFile) },
	)
}

func countScenarioEvents(fname, fullPath string) (int, error) {
	switch fname {
	case "infra.json":
		evs, err := schema.LoadInfraEvents(fullPath, false)
		return len(evs), err
	case "workflows.json":
		evs, err := schema.LoadWorkflowEvents(fullPath, false)
		return len(evs), err
	case "execution-time.json":
		idx, err := schema.IndexExecutionTimes(fullPath, false, false)
		if err != nil {
			return 0, err
		}
		return idx.TotalEvents, nil
	default:
		return 0, fmt.Errorf("unsupported scenario file %q", fname)
	}
}

func verifyE2EST96(logPath, scrapeDir, dictFile string) (string, error) {
	rawLog, err := os.ReadFile(logPath)
	if err != nil {
		return "", fmt.Errorf("read st96 log %q: %w", logPath, err)
	}
	evictions, _, err := verifyST96CommonLog(string(rawLog), "st96")
	if err != nil {
		return "", err
	}

	for _, fname := range []string{"infra.json", "workflows.json", "execution-time.json"} {
		fullPath := filepath.Join(scrapeDir, fname)
		eventCount, err := countScenarioEvents(fname, fullPath)
		if err != nil {
			return "", fmt.Errorf("validate %s: %w", fname, err)
		}
		if eventCount == 0 {
			return "", fmt.Errorf("expected non-empty %s", fname)
		}
		rawBytes, err := os.ReadFile(fullPath)
		if err != nil {
			return "", fmt.Errorf("read %s: %w", fullPath, err)
		}
		raw := string(rawBytes)
		for _, tok := range st96ForbiddenTokens {
			if strings.Contains(raw, tok) {
				return "", fmt.Errorf("plaintext token %q leaked into anonymized %s", tok, fname)
			}
		}
	}

	if err := verifyScenarioReadmeExists(scrapeDir); err != nil {
		return "", err
	}

	dictInfo, err := os.Stat(dictFile)
	if err != nil || !dictInfo.Mode().IsRegular() {
		return "", fmt.Errorf("expected dictionary file %q to be created", dictFile)
	}
	modeBits := dictInfo.Mode() & (os.ModePerm | os.ModeSetuid | os.ModeSetgid | os.ModeSticky)
	if modeBits != 0o600 {
		return "", fmt.Errorf("expected dictionary mode 0600, got %#o", modeBits)
	}
	dictBytes, err := os.ReadFile(dictFile)
	if err != nil {
		return "", fmt.Errorf("read dictionary file %q: %w", dictFile, err)
	}
	dictText := string(dictBytes)
	for _, expectedOrig := range st96ExpectedDictTokens {
		if !strings.Contains(dictText, expectedOrig) {
			return "", fmt.Errorf("expected %q mapping in dictionary", expectedOrig)
		}
	}
	return fmt.Sprintf("OK: st96 verified (evictions=%d, zero leaks, dictionary mode 0600).", evictions), nil
}

func runVerifyE2EExtST96(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	logPath := ""
	const usage = "Usage:\n  kueue-optimizer verify e2e-ext-st96 --log <path> [--check-namespaces]"
	return runVerifyE2ECmd(ctx, "e2e-ext-st96", "ext-st96", usage, args, stdout, stderr,
		func(fs *cliFlagSet) {
			fs.StringVar(&logPath, "log", "", "Path to captured ext-st96 testrunner log file (required)")
		},
		[]string{"log"},
		func() (string, error) { return verifyE2EExtST96(logPath) },
	)
}

func verifyE2EExtST96(logPath string) (string, error) {
	rawLog, err := os.ReadFile(logPath)
	if err != nil {
		return "", fmt.Errorf("read ext-st96 log %q: %w", logPath, err)
	}
	logText := string(rawLog)

	if !strings.Contains(logText, "Chamber Extensions      : mock-admission-check") {
		return "", fmt.Errorf("expected Chamber Extensions summary line")
	}
	evictions, reclaims, err := verifyST96CommonLog(logText, "ext-st96")
	if err != nil {
		return "", err
	}

	sec3, sec4, _ := strings.Cut(logText, "=== 4. Catalog Metrics Not Emitted")
	if !strings.Contains(sec3, "checks_wait_") || strings.Contains(sec4, "kueue_admission_checks_wait_time_seconds") {
		return "", fmt.Errorf("expected kueue_admission_checks_wait_time_seconds to be emitted in Section 3")
	}
	return fmt.Sprintf("OK: ext-st96 verified (evictions=%d, reclaims=%d).", evictions, reclaims), nil
}

func runVerifyE2EMK01(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	metricsJSONPath := ""
	const usage = "Usage:\n  kueue-optimizer verify e2e-mk01 --metrics-json <path> [--check-namespaces]"
	return runVerifyE2ECmd(ctx, "e2e-mk01", "mk01", usage, args, stdout, stderr,
		func(fs *cliFlagSet) {
			fs.StringVar(&metricsJSONPath, "metrics-json", "", "Path to mk01 MultiKueue metrics JSON report (required)")
		},
		[]string{"metrics-json"},
		func() (string, error) { return verifyE2EMK01(metricsJSONPath) },
	)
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

func expectIntPtrEq(p *int, want int, desc string) error {
	if p == nil || *p != want {
		return fmt.Errorf("expected %d %s, got %v", want, desc, intPtrStr(p))
	}
	return nil
}

func verifyE2EMK01(metricsJSONPath string) (string, error) {
	raw, err := os.ReadFile(metricsJSONPath)
	if err != nil {
		return "", fmt.Errorf("read mk01 metrics json %q: %w", metricsJSONPath, err)
	}
	var report e2eMK01Report
	if err := json.Unmarshal(raw, &report); err != nil {
		return "", fmt.Errorf("parse mk01 metrics json %q: %w", metricsJSONPath, err)
	}
	if report.Metadata == nil {
		return "", fmt.Errorf("missing metadata section in %q", metricsJSONPath)
	}
	if report.DispatchSummary == nil {
		return "", fmt.Errorf("missing dispatchSummary section in %q", metricsJSONPath)
	}
	meta, dispatch := report.Metadata, report.DispatchSummary
	for _, check := range []error{
		expectIntPtrEq(meta.WorkerCount, 2, "workers"),
		expectIntPtrEq(meta.JobSetCount, 12, "JobSets"),
	} {
		if check != nil {
			return "", check
		}
	}
	if len(meta.CollectionWarnings) > 0 {
		return "", fmt.Errorf("unexpected collectionWarnings: %v", meta.CollectionWarnings)
	}
	for _, check := range []error{
		expectIntPtrEq(dispatch.TotalNodes, 8, "total simulated worker nodes"),
		expectIntPtrEq(dispatch.TotalWorkerFinished, 12, "finished on workers"),
		expectIntPtrEq(dispatch.TotalEvicted, 0, "worker evictions"),
	} {
		if check != nil {
			return "", check
		}
	}
	if dispatch.MinWorkerAdmitted == nil || *dispatch.MinWorkerAdmitted < 1 {
		return "", fmt.Errorf("expected both workers to receive admissions, got minWorkerAdmitted=%v", intPtrStr(dispatch.MinWorkerAdmitted))
	}
	return fmt.Sprintf(
		"OK: mk01 verified (workers=%d, finished=%d, min_worker_adm=%d, evicted=%d).",
		*meta.WorkerCount, *dispatch.TotalWorkerFinished, *dispatch.MinWorkerAdmitted, *dispatch.TotalEvicted,
	), nil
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
