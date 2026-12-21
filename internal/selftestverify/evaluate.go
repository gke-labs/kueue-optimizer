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

package selftestverify

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/gke-labs/kueue-optimizer/pkg/metrics"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

var (
	reCompleted        = regexp.MustCompile(`completed=(\d+)`)
	reActiveAtEnd      = regexp.MustCompile(`active_at_end=(\d+)`)
	reExcluded         = regexp.MustCompile(`Excluded[^:]*:\s*(\d+)`)
	reUnadmitted       = regexp.MustCompile(`Unadmitted:\s*(\d+)`)
	reInitialInfraPods = regexp.MustCompile(`Initial Infra Pods:\s*(\d+)`)
	reUniqueEvicted    = regexp.MustCompile(`Unique workloads evicted once:\s*(\d+)`)
	reNamedKV          = regexp.MustCompile(`([A-Za-z0-9_]+)=(\d+)`)
	rePodsFailed       = regexp.MustCompile(`KWOK Pods Status:.*failed=(\d+)`)
)

// ParsePct parses a percentage cell such as "96.50%" or "~96.5%".
func ParsePct(raw string) (float64, bool) {
	s := strings.TrimSpace(raw)
	s = strings.TrimPrefix(s, "~")
	if !strings.HasSuffix(s, "%") {
		return 0, false
	}
	v, err := strconv.ParseFloat(strings.TrimSpace(strings.TrimSuffix(s, "%")), 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, false
	}
	return v, true
}

// ParseDurationCell parses a formatted duration cell such as "12.34s", "1.50m", "250ms", "0.50h".
func ParseDurationCell(raw string) (float64, bool) {
	s := strings.TrimSpace(raw)
	if s == "" || s == "-" || s == "N/A" || s == "n/a" || s == "—" {
		return 0, false
	}
	s = strings.TrimPrefix(s, "<=")
	s = strings.TrimPrefix(s, "<")
	s = strings.TrimPrefix(s, "~")
	s = strings.TrimSpace(s)
	switch {
	case strings.HasSuffix(s, "ms"):
		v, err := strconv.ParseFloat(strings.TrimSpace(strings.TrimSuffix(s, "ms")), 64)
		return v / 1000.0, err == nil
	case strings.HasSuffix(s, "s"):
		v, err := strconv.ParseFloat(strings.TrimSpace(strings.TrimSuffix(s, "s")), 64)
		return v, err == nil
	case strings.HasSuffix(s, "m"):
		v, err := strconv.ParseFloat(strings.TrimSpace(strings.TrimSuffix(s, "m")), 64)
		return v * 60.0, err == nil
	case strings.HasSuffix(s, "h"):
		v, err := strconv.ParseFloat(strings.TrimSpace(strings.TrimSuffix(s, "h")), 64)
		return v * 3600.0, err == nil
	default:
		v, err := strconv.ParseFloat(s, 64)
		return v, err == nil
	}
}

type parsedSubtitle struct {
	Completed        *int
	ActiveAtEnd      *int
	Excluded         *int
	Unadmitted       *int
	InitialInfraPods *int
}

func extractIntMatch(re *regexp.Regexp, s string) *int {
	m := re.FindStringSubmatch(s)
	if len(m) < 2 {
		return nil
	}
	v, err := strconv.Atoi(m[1])
	if err != nil {
		return nil
	}
	return &v
}

func parseSubtitleCounts(sub string) parsedSubtitle {
	return parsedSubtitle{
		Completed:        extractIntMatch(reCompleted, sub),
		ActiveAtEnd:      extractIntMatch(reActiveAtEnd, sub),
		Excluded:         extractIntMatch(reExcluded, sub),
		Unadmitted:       extractIntMatch(reUnadmitted, sub),
		InitialInfraPods: extractIntMatch(reInitialInfraPods, sub),
	}
}

type parsedEvictions struct {
	Total          int
	Unique         int
	Reclaims       int
	InClusterQueue int
	FairSharing    int
	ByReason       map[string]int
	ByPriority     map[string]int
	HasSummary     bool
}

func parseEvictions(summaryRows, breakdownRows [][]string) parsedEvictions {
	out := parsedEvictions{
		ByReason:   make(map[string]int),
		ByPriority: make(map[string]int),
	}
	for _, row := range summaryRows {
		if len(row) < 3 {
			continue
		}
		out.HasSummary = true
		label := strings.TrimSpace(row[0])
		val, _ := strconv.Atoi(strings.TrimSpace(row[2]))
		detail := ""
		if len(row) >= 4 {
			detail = row[3]
		}
		switch label {
		case "Total Evictions", "Fleet Total Evictions", "Manager Total Evictions":
			out.Total = val
			if u := extractIntMatch(reUniqueEvicted, detail); u != nil {
				out.Unique = *u
			}
		case "Total Reclaims", "Fleet Total Reclaims", "Manager Total Reclaims":
			out.Reclaims = val
			for _, m := range reNamedKV.FindAllStringSubmatch(detail, -1) {
				if n, err := strconv.Atoi(m[2]); err == nil && n > 0 {
					out.ByReason[m[1]] += n
				}
			}
		case "Total Preemptions", "Fleet Total Preemptions", "Manager Total Preemptions":
			for _, m := range reNamedKV.FindAllStringSubmatch(detail, -1) {
				n, err := strconv.Atoi(m[2])
				if err != nil {
					continue
				}
				switch m[1] {
				case "InClusterQueue":
					out.InClusterQueue = n
				case "FairSharing":
					out.FairSharing = n
				}
				if n > 0 {
					out.ByReason[m[1]] += n
				}
			}
		}
	}
	for _, row := range breakdownRows {
		if len(row) < 4 {
			continue
		}
		reason := strings.TrimSpace(row[0])
		cause := strings.TrimSpace(row[1])
		prio := strings.TrimSpace(row[2])
		cnt, err := strconv.Atoi(strings.TrimSpace(row[3]))
		if err != nil || cnt <= 0 {
			continue
		}
		if reason != "" && reason != "<none>" {
			out.ByReason[reason] += cnt
		}
		if cause != "" && cause != "<none>" {
			out.ByReason[cause] += cnt
		}
		if prio != "" {
			out.ByPriority[prio] += cnt
		}
	}
	return out
}

type parsedWait struct {
	P50Sec     float64
	P90Sec     float64
	AvgSec     float64
	Admissions int
	HasP50     bool
	HasP90     bool
	HasAvg     bool
}

func normalizePriorityKey(p string) string {
	s := strings.TrimSpace(p)
	if strings.HasPrefix(s, "ALL") {
		return "ALL"
	}
	return s
}

func extractWaitMap(rows [][]string, exact *metrics.ExactWorkloadWaitSummary) map[string]parsedWait {
	out := make(map[string]parsedWait)
	for _, row := range rows {
		if len(row) < 6 {
			continue
		}
		key := normalizePriorityKey(row[0])
		pw := parsedWait{}
		if v, ok := ParseDurationCell(row[1]); ok {
			pw.P50Sec, pw.HasP50 = v, true
		}
		if v, ok := ParseDurationCell(row[2]); ok {
			pw.P90Sec, pw.HasP90 = v, true
		}
		if v, ok := ParseDurationCell(row[4]); ok {
			pw.AvgSec, pw.HasAvg = v, true
		}
		if n, err := strconv.Atoi(strings.TrimSpace(row[5])); err == nil {
			pw.Admissions = n
		}
		out[key] = pw
	}
	// Backfill missing priorities from exactWaitTimes (e.g. when Prometheus histogram buckets were empty).
	if exact != nil {
		if exact.Overall != nil {
			if _, ok := out["ALL"]; !ok {
				out["ALL"] = parsedWait{
					P50Sec: exact.Overall.P50Sec, HasP50: true,
					P90Sec: exact.Overall.P90Sec, HasP90: true,
					AvgSec: exact.Overall.AvgSec, HasAvg: true,
					Admissions: exact.Overall.Count,
				}
			}
		}
		for _, p := range exact.ByPriority {
			key := normalizePriorityKey(p.PriorityClass)
			if _, ok := out[key]; !ok {
				out[key] = parsedWait{
					P50Sec: p.P50Sec, HasP50: true,
					P90Sec: p.P90Sec, HasP90: true,
					AvgSec: p.AvgSec, HasAvg: true,
					Admissions: p.Count,
				}
			}
		}
	}
	return out
}

func findQuotaRow(rows [][]string, entity, resource string) ([]string, bool) {
	if entity == "" {
		entity = "ClusterQueue Quotas (All)"
	}
	if resource == "" {
		resource = "google.com/tpu"
	}
	for _, r := range rows {
		if len(r) < 7 {
			continue
		}
		if strings.TrimSpace(r[0]) == entity && strings.TrimSpace(r[1]) == resource {
			return r, true
		}
	}
	// Prefix match for "Cohort: ..." when entity is just "Cohort"
	if entity == "Cohort" {
		for _, r := range rows {
			if len(r) >= 7 && strings.HasPrefix(strings.TrimSpace(r[0]), "Cohort:") && strings.TrimSpace(r[1]) == resource {
				return r, true
			}
		}
	}
	return nil, false
}

func findSaturationRow(rows [][]string, resource string) ([]string, bool) {
	if resource == "" {
		resource = "google.com/tpu"
	}
	for _, r := range rows {
		if len(r) >= 6 && strings.TrimSpace(r[0]) == resource {
			return r, true
		}
	}
	return nil, false
}

func loadSingleClusterReport(path string) (*metrics.SingleChamberReport, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read metrics JSON %q: %w", path, err)
	}
	var rep metrics.SingleChamberReport
	if err := json.Unmarshal(raw, &rep); err != nil {
		return nil, fmt.Errorf("parse single-cluster metrics JSON %q: %w", path, err)
	}
	return &rep, nil
}

func loadMultiKueueReport(path string) (*metrics.MultiKueueReport, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read MultiKueue metrics JSON %q: %w", path, err)
	}
	var rep metrics.MultiKueueReport
	if err := json.Unmarshal(raw, &rep); err != nil {
		return nil, fmt.Errorf("parse MultiKueue metrics JSON %q: %w", path, err)
	}
	return &rep, nil
}

func checkSaturationRows(res *VerifyResult, rows [][]string, checks []SaturationCheck, lowerSlack float64) {
	for _, sc := range checks {
		rName := sc.Resource
		if rName == "" {
			rName = "google.com/tpu"
		}
		row, ok := findSaturationRow(rows, rName)
		if !ok {
			res.record(false, fmt.Sprintf("Sec 5.4 [%s]", rName), "resource row missing from saturationRows")
			continue
		}
		checkCell := func(col int, label string, rng *FloatRange, slack float64) {
			if rng == nil {
				return
			}
			v, pok := ParsePct(row[col])
			if !pok {
				res.record(false, fmt.Sprintf("Sec 5.4 [%s] %s", rName, label), fmt.Sprintf("unparseable value %q", row[col]))
				return
			}
			ok, detail := rng.check(v, slack)
			res.record(ok, fmt.Sprintf("Sec 5.4 [%s] %s", rName, label), detail)
		}
		checkCell(2, "EFFECTIVE SAT", sc.EffectiveSat, lowerSlack)
		checkCell(3, "COMPLETED ONLY", sc.CompletedOnly, lowerSlack)
		checkCell(4, "ACTIVE AT END", sc.ActiveAtEnd, 0)
		checkCell(5, "FULL-DUR SAT", sc.FullDurSat, lowerSlack)
	}
}

func checkWaits(res *VerifyResult, waits map[string]parsedWait, checks []WaitCheck, speedup float64) {
	scale := 1.0
	if speedup > 0 {
		scale = speedup
	}
	for _, wc := range checks {
		key := normalizePriorityKey(wc.Priority)
		if key == "" {
			key = "ALL"
		}
		pw, ok := waits[key]
		if !ok {
			res.record(false, fmt.Sprintf("Sec 5.2 [%s]", key), "priority row missing from wait metrics")
			continue
		}
		if wc.P50Sec != nil {
			if !pw.HasP50 {
				res.record(false, fmt.Sprintf("Sec 5.2 [%s] P50", key), "missing P50 value")
			} else {
				ok, detail := wc.P50Sec.check(pw.P50Sec*scale, 0)
				res.record(ok, fmt.Sprintf("Sec 5.2 [%s] P50 (scenario-s)", key), detail)
			}
		}
		if wc.P90Sec != nil {
			if !pw.HasP90 {
				res.record(false, fmt.Sprintf("Sec 5.2 [%s] P90", key), "missing P90 value")
			} else {
				ok, detail := wc.P90Sec.check(pw.P90Sec*scale, 0)
				res.record(ok, fmt.Sprintf("Sec 5.2 [%s] P90 (scenario-s)", key), detail)
			}
		}
		if wc.AvgSec != nil {
			if !pw.HasAvg {
				res.record(false, fmt.Sprintf("Sec 5.2 [%s] AVG", key), "missing AVG value")
			} else {
				ok, detail := wc.AvgSec.check(pw.AvgSec*scale, 0)
				res.record(ok, fmt.Sprintf("Sec 5.2 [%s] AVG (scenario-s)", key), detail)
			}
		}
		if wc.Admissions != nil {
			ok, detail := wc.Admissions.check(pw.Admissions)
			res.record(ok, fmt.Sprintf("Sec 5.2 [%s] ADMISSIONS", key), detail)
		}
	}
}

func checkLogFile(res *VerifyResult, logPath string, allowFailedPods bool, mustContain, mustNotContain []string) {
	if strings.TrimSpace(logPath) == "" {
		return
	}
	raw, err := os.ReadFile(logPath)
	if err != nil {
		res.record(false, "log file", fmt.Sprintf("read %q: %v", logPath, err))
		return
	}
	text := string(raw)
	if strings.Contains(text, "Control Plane Health") {
		res.record(false, "log control-plane health", "found unexpected Control Plane Health warning")
	} else {
		res.Passed++
	}
	if !allowFailedPods {
		if m := rePodsFailed.FindStringSubmatch(text); len(m) >= 2 {
			if n, err := strconv.Atoi(m[1]); err == nil && n > 0 {
				res.record(false, "log KWOK failed pods", fmt.Sprintf("got failed=%d, want 0", n))
			} else {
				res.Passed++
			}
		}
	}
	for _, s := range mustContain {
		res.record(strings.Contains(text, s), fmt.Sprintf("log contains %q", s), "substring not found")
	}
	for _, s := range mustNotContain {
		res.record(!strings.Contains(text, s), fmt.Sprintf("log forbids %q", s), "forbidden substring present")
	}
}

func checkScrapeDir(res *VerifyResult, exp *ScrapeExpectation, scrapeDir, dictFile string) {
	if exp == nil || strings.TrimSpace(scrapeDir) == "" {
		return
	}
	infra, err := schema.LoadInfraEvents(filepath.Join(scrapeDir, "infra.json"), false)
	res.record(err == nil && len(infra) > 0, "scrape infra.json", fmt.Sprintf("err=%v count=%d", err, len(infra)))
	wfs, err := schema.LoadWorkflowEvents(filepath.Join(scrapeDir, "workflows.json"), false)
	res.record(err == nil && len(wfs) > 0, "scrape workflows.json", fmt.Sprintf("err=%v count=%d", err, len(wfs)))
	execIdx, err := schema.IndexExecutionTimes(filepath.Join(scrapeDir, "execution-time.json"), false, false)
	res.record(err == nil && execIdx != nil && execIdx.TotalEvents > 0, "scrape execution-time.json", fmt.Sprintf("err=%v", err))

	if exp.MinNodes > 0 {
		nodes := 0
		for _, ev := range infra {
			if ev.Payload != nil && ev.Payload.GetKind() == "Node" && ev.EventType == "New" {
				nodes++
			}
		}
		res.record(nodes >= exp.MinNodes, "scrape node count", fmt.Sprintf("got %d, want >= %d", nodes, exp.MinNodes))
	}
	if exp.MinFullExec > 0 && execIdx != nil {
		res.record(execIdx.FullEvents >= exp.MinFullExec, "scrape FullExecution count", fmt.Sprintf("got %d, want >= %d", execIdx.FullEvents, exp.MinFullExec))
	}
	if exp.RequireTopology {
		hasTopo := false
		for _, ev := range infra {
			if ev.Payload != nil && ev.Payload.GetKind() == "Topology" {
				hasTopo = true
				break
			}
		}
		res.record(hasTopo, "scrape Topology CR", "no Topology object found in infra.json")
	}

	var combined strings.Builder
	for _, fname := range []string{"infra.json", "workflows.json", "execution-time.json"} {
		if b, rErr := os.ReadFile(filepath.Join(scrapeDir, fname)); rErr == nil {
			combined.Write(b)
			combined.WriteByte('\n')
		}
	}
	allText := combined.String()
	for _, tok := range exp.ForbiddenTokens {
		res.record(!strings.Contains(allText, tok), fmt.Sprintf("scrape zero leak %q", tok), "plaintext token leaked into anonymized trace")
	}
	for _, req := range exp.RequiredSubstrings {
		res.record(strings.Contains(allText, req), fmt.Sprintf("scrape contains %q", req), "required substring missing")
	}
	if exp.RequireReadme {
		rmPath := filepath.Join(scrapeDir, "README.md")
		info, sErr := os.Stat(rmPath)
		res.record(sErr == nil && info.Mode().IsRegular() && info.Size() > 0, "scrape README.md", fmt.Sprintf("missing or empty %q", rmPath))
	}

	if strings.TrimSpace(dictFile) != "" && (exp.DictMode0600 || len(exp.RequiredDictTokens) > 0 || len(exp.ForbiddenDictTokens) > 0) {
		info, sErr := os.Stat(dictFile)
		if sErr != nil {
			res.record(false, "dictionary file", fmt.Sprintf("stat %q: %v", dictFile, sErr))
			return
		}
		if exp.DictMode0600 {
			mode := info.Mode() & (os.ModePerm | os.ModeSetuid | os.ModeSetgid | os.ModeSticky)
			res.record(mode == 0o600, "dictionary mode 0600", fmt.Sprintf("got %#o", mode))
		}
		rawDict, rErr := os.ReadFile(dictFile)
		if rErr != nil {
			res.record(false, "dictionary read", fmt.Sprintf("read %q: %v", dictFile, rErr))
			return
		}
		dictText := string(rawDict)
		for _, tok := range exp.RequiredDictTokens {
			res.record(strings.Contains(dictText, tok), fmt.Sprintf("dictionary contains %q", tok), "missing expected mapping")
		}
		for _, tok := range exp.ForbiddenDictTokens {
			res.record(!strings.Contains(dictText, tok), fmt.Sprintf("dictionary forbids %q", tok), "unexpected mapping present")
		}
	}
}

func checkEvictionDetail(res *VerifyResult, prefix string, ec *EvictionCheck, summaryRows, breakdownRows [][]string) {
	if ec == nil {
		return
	}
	ev := parseEvictions(summaryRows, breakdownRows)
	if ec.Total != nil {
		ok, d := ec.Total.check(ev.Total)
		res.record(ok, prefix+" Total Evictions", d)
	}
	if ec.Unique != nil {
		ok, d := ec.Unique.check(ev.Unique)
		res.record(ok, prefix+" Unique Evicted", d)
	}
	if ec.Reclaims != nil {
		ok, d := ec.Reclaims.check(ev.Reclaims)
		res.record(ok, prefix+" Total Reclaims", d)
	}
	if ec.InClusterQueue != nil {
		ok, d := ec.InClusterQueue.check(ev.InClusterQueue)
		res.record(ok, prefix+" InClusterQueue", d)
	}
	if ec.FairSharing != nil {
		ok, d := ec.FairSharing.check(ev.FairSharing)
		res.record(ok, prefix+" FairSharing", d)
	}
	for _, r := range ec.RequiredReasons {
		res.record(ev.ByReason[r] > 0, fmt.Sprintf("%s reason %q present", prefix, r), fmt.Sprintf("count=%d, reasons=%v", ev.ByReason[r], ev.ByReason))
	}
	for _, r := range ec.ForbiddenReasons {
		res.record(ev.ByReason[r] == 0, fmt.Sprintf("%s reason %q forbidden", prefix, r), fmt.Sprintf("got count=%d", ev.ByReason[r]))
	}
	for _, p := range ec.ForbiddenPriorities {
		res.record(ev.ByPriority[p] == 0, fmt.Sprintf("%s priority %q 0 evictions", prefix, p), fmt.Sprintf("got count=%d", ev.ByPriority[p]))
	}
}

// VerifySingleCluster evaluates a single-cluster scenario's structured metrics report (and optional log/scrape).
func VerifySingleCluster(exp SingleClusterExpectation, opts VerifyInputOptions) (*VerifyResult, error) {
	rep, err := loadSingleClusterReport(opts.MetricsJSONPath)
	if err != nil {
		return nil, err
	}
	res := &VerifyResult{Target: exp.ID}

	if !exp.AllowWarnings {
		res.record(len(rep.Warnings) == 0, "report warnings", fmt.Sprintf("unexpected warnings: %v", rep.Warnings))
	}

	lowerSlack := 0.0
	if !opts.StrictLongChamber && exp.ShortChamberSlackPct > 0 {
		lowerSlack = exp.ShortChamberSlackPct
		res.Notes = append(res.Notes, fmt.Sprintf("applied %.1fpp short-chamber lower tolerance (pass --strict-long-chamber for converged bounds)", lowerSlack))
	}

	// Section 5.1 Quota checks
	for _, qc := range exp.Quota {
		ent := qc.Entity
		if ent == "" {
			ent = "ClusterQueue Quotas (All)"
		}
		rName := qc.Resource
		if rName == "" {
			rName = "google.com/tpu"
		}
		row, ok := findQuotaRow(rep.QuotaRows, ent, rName)
		if !ok {
			res.record(false, fmt.Sprintf("Sec 5.1 [%s / %s]", ent, rName), "quota row missing")
			continue
		}
		checkQ := func(col int, label string, rng *FloatRange, slack float64) {
			if rng == nil {
				return
			}
			v, pok := ParsePct(row[col])
			if !pok {
				res.record(false, fmt.Sprintf("Sec 5.1 [%s / %s] %s", ent, rName, label), fmt.Sprintf("unparseable %q", row[col]))
				return
			}
			ok, detail := rng.check(v, slack)
			res.record(ok, fmt.Sprintf("Sec 5.1 [%s / %s] %s", ent, rName, label), detail)
		}
		checkQ(2, "P50", qc.P50, lowerSlack)
		checkQ(3, "P90", qc.P90, 0)
		checkQ(4, "P99", qc.P99, 0)
		checkQ(5, "AVG", qc.Avg, lowerSlack)
		checkQ(6, "MAX", qc.Max, 0)
	}

	// Section 5.2 Wait checks & priority ordering checks
	waits := extractWaitMap(rep.WaitTimeByPriority, rep.ExactWaitTimes)
	speedup := opts.Speedup
	if speedup <= 0 {
		speedup = 1.0
	}
	checkWaits(res, waits, exp.Waits, speedup)
	for _, wo := range exp.WaitOrders {
		fW, fOK := waits[normalizePriorityKey(wo.FasterPriority)]
		sW, sOK := waits[normalizePriorityKey(wo.SlowerPriority)]
		desc := fmt.Sprintf("Sec 5.2 wait order %s < %s", wo.FasterPriority, wo.SlowerPriority)
		if !fOK || !sOK || !fW.HasAvg || !sW.HasAvg {
			res.record(false, desc, fmt.Sprintf("missing priority row(s): %s=%v %s=%v", wo.FasterPriority, fOK, wo.SlowerPriority, sOK))
			continue
		}
		diff := (sW.AvgSec - fW.AvgSec) * speedup
		res.record(diff >= wo.MinMarginSec, desc, fmt.Sprintf("%s=%.2fs vs %s=%.2fs (diff=%.2fs, want >= %.2fs)", wo.FasterPriority, fW.AvgSec*speedup, wo.SlowerPriority, sW.AvgSec*speedup, diff, wo.MinMarginSec))
	}

	// Section 5.3 Eviction checks
	if ec := exp.Evictions; ec != nil {
		checkEvictionDetail(res, "Sec 5.3", ec, rep.EvictionsSummary, rep.EvictionsBreakdown)
	}

	// Section 5.4 Saturation & Workload counts
	checkSaturationRows(res, rep.SaturationRows, exp.Saturation, lowerSlack)
	if wc := exp.Workloads; wc != nil {
		sub := parseSubtitleCounts(rep.SaturationSubtitle)
		checkOptInt := func(val *int, rng *IntRange, label string) {
			if rng == nil {
				return
			}
			if val == nil {
				res.record(false, label, "count missing from saturationSubtitle")
				return
			}
			ok, d := rng.check(*val)
			res.record(ok, label, d)
		}
		checkOptInt(sub.Completed, wc.Completed, "Sec 5.4 completed workloads")
		checkOptInt(sub.ActiveAtEnd, wc.ActiveAtEnd, "Sec 5.4 active_at_end workloads")
		checkOptInt(sub.Excluded, wc.Excluded, "Sec 5.4 excluded workloads")
		unadm := sub.Unadmitted
		if unadm == nil && rep.Starvation != nil {
			v := rep.Starvation.UnadmittedCount
			unadm = &v
		}
		checkOptInt(unadm, wc.Unadmitted, "Sec 5.4 unadmitted workloads")
		checkOptInt(sub.InitialInfraPods, wc.InitialInfraPods, "Sec 5.4 initial infra pods")
	}

	checkLogFile(res, opts.LogPath, exp.AllowFailedPods, exp.LogMustContain, exp.LogMustNotContain)
	checkScrapeDir(res, exp.Scrape, opts.ScrapeDir, opts.DictFile)

	return res, nil
}

// VerifyMultiKueue evaluates a MultiKueue scenario's structured metrics report (and optional log).
func VerifyMultiKueue(exp MultiKueueExpectation, opts VerifyInputOptions) (*VerifyResult, error) {
	rep, err := loadMultiKueueReport(opts.MetricsJSONPath)
	if err != nil {
		return nil, err
	}
	res := &VerifyResult{Target: exp.ID}

	res.record(rep.Metadata.WorkerCount == exp.WorkerCount, "metadata.workerCount", fmt.Sprintf("got %d, want %d", rep.Metadata.WorkerCount, exp.WorkerCount))
	res.record(rep.DispatchSummary.TotalNodes == exp.TotalNodes, "dispatchSummary.totalNodes", fmt.Sprintf("got %d, want %d", rep.DispatchSummary.TotalNodes, exp.TotalNodes))
	if exp.JobSetCount != nil {
		ok, d := exp.JobSetCount.check(rep.Metadata.JobSetCount)
		res.record(ok, "metadata.jobsetCount", d)
	}
	if !exp.AllowCollectionWarnings {
		res.record(len(rep.Metadata.CollectionWarnings) == 0, "metadata.collectionWarnings", fmt.Sprintf("unexpected warnings: %v", rep.Metadata.CollectionWarnings))
	}
	if exp.TotalFinished != nil {
		ok, d := exp.TotalFinished.check(rep.DispatchSummary.TotalWorkerFinished)
		res.record(ok, "dispatchSummary.totalWorkerFinished", d)
	}
	if exp.TotalManagerAdmitted != nil {
		ok, d := exp.TotalManagerAdmitted.check(rep.DispatchSummary.TotalManagerAdmitted)
		res.record(ok, "dispatchSummary.totalManagerAdmitted", d)
	}
	if exp.MinWorkerAdmitted != nil {
		ok, d := exp.MinWorkerAdmitted.check(rep.DispatchSummary.MinWorkerAdmitted)
		res.record(ok, "dispatchSummary.minWorkerAdmitted", d)
	}
	if exp.WorkerEvictions != nil {
		ok, d := exp.WorkerEvictions.check(rep.DispatchSummary.TotalEvicted)
		res.record(ok, "dispatchSummary.totalEvicted (worker evictions)", d)
	}
	if exp.WorkerEvictionDetail != nil {
		checkEvictionDetail(res, "Worker Sec 4", exp.WorkerEvictionDetail, rep.EvictionsSummary, rep.EvictionsBreakdown)
	}
	if exp.ManagerEvictions != nil {
		mgrEv := parseEvictions(rep.ManagerEvictionsSummary, rep.ManagerEvictionsBreakdown)
		ok, d := exp.ManagerEvictions.check(mgrEv.Total)
		res.record(ok, "managerEvictionsSummary total", d)
	}
	if exp.ManagerEvictionDetail != nil {
		checkEvictionDetail(res, "Manager Sec 4b", exp.ManagerEvictionDetail, rep.ManagerEvictionsSummary, rep.ManagerEvictionsBreakdown)
	}

	if len(exp.Workers) > 0 || len(exp.WorkerGroups) > 0 {
		byName := make(map[string]metrics.WorkerDispatchStat, len(rep.DispatchSummary.Workers))
		for _, w := range rep.DispatchSummary.Workers {
			byName[w.Worker] = w
		}
		for _, wc := range exp.Workers {
			stat, ok := byName[wc.Name]
			if !ok {
				res.record(false, fmt.Sprintf("worker %q present", wc.Name), "missing from dispatchSummary.workers")
				continue
			}
			if wc.Offline != nil {
				res.record(stat.Offline == *wc.Offline, fmt.Sprintf("worker %q offline", wc.Name), fmt.Sprintf("got %v, want %v", stat.Offline, *wc.Offline))
			}
			if wc.Admitted != nil {
				val := 0
				if stat.WorkerAdmitted != nil {
					val = *stat.WorkerAdmitted
				} else if stat.MgrAdmitted != nil {
					val = *stat.MgrAdmitted
				}
				ok, d := wc.Admitted.check(val)
				res.record(ok, fmt.Sprintf("worker %q admitted", wc.Name), d)
			}
			if wc.Finished != nil {
				val := 0
				if stat.WorkerFinished != nil {
					val = *stat.WorkerFinished
				}
				ok, d := wc.Finished.check(val)
				res.record(ok, fmt.Sprintf("worker %q finished", wc.Name), d)
			}
			if wc.Evicted != nil {
				val := 0
				if stat.Evicted != nil {
					val = *stat.Evicted
				}
				ok, d := wc.Evicted.check(val)
				res.record(ok, fmt.Sprintf("worker %q evicted", wc.Name), d)
			}
		}
		for _, wg := range exp.WorkerGroups {
			sumAdm, sumFin := 0, 0
			missing := false
			for _, wName := range wg.Workers {
				stat, ok := byName[wName]
				if !ok {
					res.record(false, fmt.Sprintf("worker group %q member %q", wg.Label, wName), "missing from dispatchSummary.workers")
					missing = true
					continue
				}
				if stat.WorkerAdmitted != nil {
					sumAdm += *stat.WorkerAdmitted
				} else if stat.MgrAdmitted != nil {
					sumAdm += *stat.MgrAdmitted
				}
				if stat.WorkerFinished != nil {
					sumFin += *stat.WorkerFinished
				}
			}
			if missing {
				continue
			}
			if wg.Admitted != nil {
				ok, d := wg.Admitted.check(sumAdm)
				res.record(ok, fmt.Sprintf("worker group %q admitted", wg.Label), d)
			}
			if wg.Finished != nil {
				ok, d := wg.Finished.check(sumFin)
				res.record(ok, fmt.Sprintf("worker group %q finished", wg.Label), d)
			}
		}
	}

	checkSaturationRows(res, rep.Saturation.FleetRows, exp.FleetSaturation, 0)
	if len(exp.ManagerWaits) > 0 || len(exp.ManagerWaitOrders) > 0 {
		mgrWaits := extractWaitMap(rep.Latencies.ManagerAdmissionWait, nil)
		checkWaits(res, mgrWaits, exp.ManagerWaits, opts.Speedup)
		speedup := opts.Speedup
		if speedup <= 0 {
			speedup = 1.0
		}
		for _, wo := range exp.ManagerWaitOrders {
			fW, fOK := mgrWaits[normalizePriorityKey(wo.FasterPriority)]
			sW, sOK := mgrWaits[normalizePriorityKey(wo.SlowerPriority)]
			desc := fmt.Sprintf("Manager Sec 3d wait order %s < %s", wo.FasterPriority, wo.SlowerPriority)
			if !fOK || !sOK || !fW.HasAvg || !sW.HasAvg {
				res.record(false, desc, fmt.Sprintf("missing priority row(s): %s=%v %s=%v", wo.FasterPriority, fOK, wo.SlowerPriority, sOK))
				continue
			}
			diff := (sW.AvgSec - fW.AvgSec) * speedup
			res.record(diff >= wo.MinMarginSec, desc, fmt.Sprintf("%s=%.2fs vs %s=%.2fs (diff=%.2fs, want >= %.2fs)", wo.FasterPriority, fW.AvgSec*speedup, wo.SlowerPriority, sW.AvgSec*speedup, diff, wo.MinMarginSec))
		}
	}
	checkLogFile(res, opts.LogPath, false, exp.LogMustContain, exp.LogMustNotContain)
	return res, nil
}

// VerifyPair evaluates both individual scenario expectations and their cross-scenario A/B delta checks.
func VerifyPair(pair PairExpectation, optsA, optsB VerifyInputOptions) (*VerifyResult, error) {
	res := &VerifyResult{Target: pair.ID}
	if pair.IsMultiKueue {
		expA, okA := MultiKueueExpectations()[pair.ScenarioA]
		expB, okB := MultiKueueExpectations()[pair.ScenarioB]
		if !okA || !okB {
			return nil, fmt.Errorf("unknown MultiKueue scenario in pair %q", pair.ID)
		}
		rA, err := VerifyMultiKueue(expA, optsA)
		if err != nil {
			return nil, err
		}
		rB, err := VerifyMultiKueue(expB, optsB)
		if err != nil {
			return nil, err
		}
		res.Passed += rA.Passed + rB.Passed
		for _, f := range rA.Failures {
			res.Failures = append(res.Failures, fmt.Sprintf("[%s] %s", pair.ScenarioA, f))
		}
		for _, f := range rB.Failures {
			res.Failures = append(res.Failures, fmt.Sprintf("[%s] %s", pair.ScenarioB, f))
		}
		repA, err := loadMultiKueueReport(optsA.MetricsJSONPath)
		if err != nil {
			return nil, err
		}
		repB, err := loadMultiKueueReport(optsB.MetricsJSONPath)
		if err != nil {
			return nil, err
		}
		evalMultiKueuePairDeltas(res, pair, repA, repB, optsA.Speedup, optsB.Speedup)
		return res, nil
	}

	expA, okA := SingleClusterExpectations()[pair.ScenarioA]
	expB, okB := SingleClusterExpectations()[pair.ScenarioB]
	if !okA || !okB {
		return nil, fmt.Errorf("unknown single-cluster scenario in pair %q", pair.ID)
	}
	rA, err := VerifySingleCluster(expA, optsA)
	if err != nil {
		return nil, err
	}
	rB, err := VerifySingleCluster(expB, optsB)
	if err != nil {
		return nil, err
	}
	res.Passed += rA.Passed + rB.Passed
	for _, f := range rA.Failures {
		res.Failures = append(res.Failures, fmt.Sprintf("[%s] %s", pair.ScenarioA, f))
	}
	for _, f := range rB.Failures {
		res.Failures = append(res.Failures, fmt.Sprintf("[%s] %s", pair.ScenarioB, f))
	}
	repA, err := loadSingleClusterReport(optsA.MetricsJSONPath)
	if err != nil {
		return nil, err
	}
	repB, err := loadSingleClusterReport(optsB.MetricsJSONPath)
	if err != nil {
		return nil, err
	}
	evalSinglePairDeltas(res, pair, repA, repB, optsA.Speedup, optsB.Speedup)
	return res, nil
}

func evalSinglePairDeltas(res *VerifyResult, pair PairExpectation, repA, repB *metrics.SingleChamberReport, speedupA, speedupB float64) {
	if speedupA <= 0 {
		speedupA = 1.0
	}
	if speedupB <= 0 {
		speedupB = 1.0
	}
	evA := parseEvictions(repA.EvictionsSummary, repA.EvictionsBreakdown)
	evB := parseEvictions(repB.EvictionsSummary, repB.EvictionsBreakdown)
	wA := extractWaitMap(repA.WaitTimeByPriority, repA.ExactWaitTimes)
	wB := extractWaitMap(repB.WaitTimeByPriority, repB.ExactWaitTimes)

	for _, d := range pair.Deltas {
		label := d.Desc
		if label == "" {
			label = d.Kind
		}
		rName := d.Resource
		if rName == "" {
			rName = "google.com/tpu"
		}
		switch d.Kind {
		case "sat_eff_b_minus_a", "sat_eff_ratio_b_over_a", "sat_eff_parity":
			rowA, okA := findSaturationRow(repA.SaturationRows, rName)
			rowB, okB := findSaturationRow(repB.SaturationRows, rName)
			if !okA || !okB {
				res.record(false, label, fmt.Sprintf("missing saturation row for %s", rName))
				continue
			}
			vA, pA := ParsePct(rowA[2])
			vB, pB := ParsePct(rowB[2])
			if !pA || !pB {
				res.record(false, label, "unparseable saturation percent")
				continue
			}
			var val float64
			switch d.Kind {
			case "sat_eff_b_minus_a":
				val = vB - vA
			case "sat_eff_ratio_b_over_a":
				if vA <= 0 {
					res.record(false, label, fmt.Sprintf("non-positive baseline saturation %.2f", vA))
					continue
				}
				val = vB / vA
			case "sat_eff_parity":
				val = math.Abs(vB - vA)
			}
			ok, detail := d.Range.check(val, 0)
			res.record(ok, label, fmt.Sprintf("%s (A=%.2f%%, B=%.2f%%)", detail, vA, vB))
		case "evictions_b_minus_a":
			val := float64(evB.Total - evA.Total)
			ok, detail := d.Range.check(val, 0)
			res.record(ok, label, fmt.Sprintf("%s (A=%d, B=%d)", detail, evA.Total, evB.Total))
		case "wait_avg_a_minus_b", "wait_p50_a_minus_b":
			prio := normalizePriorityKey(d.Priority)
			if prio == "" {
				prio = "ALL"
			}
			pA, okA := wA[prio]
			pB, okB := wB[prio]
			if !okA || !okB {
				res.record(false, label, fmt.Sprintf("missing wait row for %q (A=%v B=%v)", prio, okA, okB))
				continue
			}
			var vA, vB float64
			if d.Kind == "wait_p50_a_minus_b" {
				if !pA.HasP50 || !pB.HasP50 {
					res.record(false, label, fmt.Sprintf("unparseable P50 wait for %q (A=%v B=%v)", prio, pA.HasP50, pB.HasP50))
					continue
				}
				vA, vB = pA.P50Sec*speedupA, pB.P50Sec*speedupB
			} else {
				if !pA.HasAvg || !pB.HasAvg {
					res.record(false, label, fmt.Sprintf("unparseable AVG wait for %q (A=%v B=%v)", prio, pA.HasAvg, pB.HasAvg))
					continue
				}
				vA, vB = pA.AvgSec*speedupA, pB.AvgSec*speedupB
			}
			ok, detail := d.Range.check(vA-vB, 0)
			res.record(ok, label, fmt.Sprintf("%s (A=%.2fs, B=%.2fs)", detail, vA, vB))
		case "quota_max_b_minus_a":
			rowA, okA := findQuotaRow(repA.QuotaRows, d.Entity, rName)
			rowB, okB := findQuotaRow(repB.QuotaRows, d.Entity, rName)
			if !okA || !okB {
				res.record(false, label, fmt.Sprintf("missing quota row (%s / %s)", d.Entity, rName))
				continue
			}
			vA, pA := ParsePct(rowA[6])
			vB, pB := ParsePct(rowB[6])
			if !pA || !pB {
				res.record(false, label, "unparseable quota max percent")
				continue
			}
			ok, detail := d.Range.check(vB-vA, 0)
			res.record(ok, label, fmt.Sprintf("%s (A=%.2f%%, B=%.2f%%)", detail, vA, vB))
		}
	}
}

func evalMultiKueuePairDeltas(res *VerifyResult, pair PairExpectation, repA, repB *metrics.MultiKueueReport, speedupA, speedupB float64) {
	if speedupA <= 0 {
		speedupA = 1.0
	}
	if speedupB <= 0 {
		speedupB = 1.0
	}
	mgrEvA := parseEvictions(repA.ManagerEvictionsSummary, repA.ManagerEvictionsBreakdown)
	mgrEvB := parseEvictions(repB.ManagerEvictionsSummary, repB.ManagerEvictionsBreakdown)
	wA := extractWaitMap(repA.Latencies.ManagerAdmissionWait, nil)
	wB := extractWaitMap(repB.Latencies.ManagerAdmissionWait, nil)

	for _, d := range pair.Deltas {
		label := d.Desc
		if label == "" {
			label = d.Kind
		}
		rName := d.Resource
		if rName == "" {
			rName = "google.com/tpu"
		}
		switch d.Kind {
		case "sat_eff_b_minus_a", "sat_eff_ratio_b_over_a", "sat_eff_parity":
			rowA, okA := findSaturationRow(repA.Saturation.FleetRows, rName)
			rowB, okB := findSaturationRow(repB.Saturation.FleetRows, rName)
			if !okA || !okB {
				res.record(false, label, fmt.Sprintf("missing fleet saturation row for %s", rName))
				continue
			}
			vA, pA := ParsePct(rowA[2])
			vB, pB := ParsePct(rowB[2])
			if !pA || !pB {
				res.record(false, label, "unparseable fleet saturation percent")
				continue
			}
			var val float64
			switch d.Kind {
			case "sat_eff_b_minus_a":
				val = vB - vA
			case "sat_eff_ratio_b_over_a":
				if vA <= 0 {
					res.record(false, label, fmt.Sprintf("non-positive baseline fleet saturation %.2f", vA))
					continue
				}
				val = vB / vA
			case "sat_eff_parity":
				val = math.Abs(vB - vA)
			}
			ok, detail := d.Range.check(val, 0)
			res.record(ok, label, fmt.Sprintf("%s (A=%.2f%%, B=%.2f%%)", detail, vA, vB))
		case "worker_evictions_b_minus_a":
			val := float64(repB.DispatchSummary.TotalEvicted - repA.DispatchSummary.TotalEvicted)
			ok, detail := d.Range.check(val, 0)
			res.record(ok, label, fmt.Sprintf("%s (A=%d, B=%d)", detail, repA.DispatchSummary.TotalEvicted, repB.DispatchSummary.TotalEvicted))
		case "mgr_evictions_b_minus_a":
			val := float64(mgrEvB.Total - mgrEvA.Total)
			ok, detail := d.Range.check(val, 0)
			res.record(ok, label, fmt.Sprintf("%s (A=%d, B=%d)", detail, mgrEvA.Total, mgrEvB.Total))
		case "wait_avg_a_minus_b":
			prio := normalizePriorityKey(d.Priority)
			if prio == "" {
				prio = "ALL"
			}
			pA, okA := wA[prio]
			pB, okB := wB[prio]
			if !okA || !okB {
				res.record(false, label, fmt.Sprintf("missing manager wait row for %q (A=%v B=%v)", prio, okA, okB))
				continue
			}
			if !pA.HasAvg || !pB.HasAvg {
				res.record(false, label, fmt.Sprintf("unparseable manager AVG wait for %q (A=%v B=%v)", prio, pA.HasAvg, pB.HasAvg))
				continue
			}
			vA, vB := pA.AvgSec*speedupA, pB.AvgSec*speedupB
			ok, detail := d.Range.check(vA-vB, 0)
			res.record(ok, label, fmt.Sprintf("%s (A=%.2fs, B=%.2fs)", detail, vA, vB))
		}
	}
}

// VerifyScenarioByID dispatches verification for any st01-st101 or mk01-mk30 scenario ID.
func VerifyScenarioByID(id string, opts VerifyInputOptions) (*VerifyResult, error) {
	norm := NormalizeScenarioID(id)
	if exp, ok := SingleClusterExpectations()[norm]; ok {
		return VerifySingleCluster(exp, opts)
	}
	if exp, ok := MultiKueueExpectations()[norm]; ok {
		return VerifyMultiKueue(exp, opts)
	}
	return nil, fmt.Errorf("unknown self-test scenario ID %q (expected st01-st101 or mk01-mk30)", id)
}

// NormalizeScenarioID accepts either a bare ID ("st01", "MK01") or a directory name/path ("st01-50pct-...").
func NormalizeScenarioID(raw string) string {
	s := strings.TrimSpace(raw)
	s = strings.TrimRight(s, "/")
	if idx := strings.LastIndex(s, "/"); idx >= 0 {
		s = s[idx+1:]
	}
	if idx := strings.Index(s, "-"); idx > 0 {
		s = s[:idx]
	}
	return strings.ToLower(s)
}

// VerifyResultsDir discovers metrics JSON files named <id>.json or <id>-metrics.json inside dir,
// verifies every discovered scenario, and runs all registered pair checks whose both sides exist.
func VerifyResultsDir(dir string, strictLongChamber bool) ([]*VerifyResult, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("read results dir %q: %w", dir, err)
	}
	singleMap := SingleClusterExpectations()
	mkMap := MultiKueueExpectations()

	foundOpts := make(map[string]VerifyInputOptions)
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		base := strings.TrimSuffix(e.Name(), ".json")
		base = strings.TrimSuffix(base, "-metrics")
		id := NormalizeScenarioID(base)
		if _, ok := singleMap[id]; !ok {
			if _, okMK := mkMap[id]; !okMK {
				continue
			}
		}
		opt := VerifyInputOptions{
			MetricsJSONPath:   filepath.Join(dir, e.Name()),
			StrictLongChamber: strictLongChamber,
		}
		for _, logCand := range []string{id + ".log", base + ".log"} {
			p := filepath.Join(dir, logCand)
			if st, sErr := os.Stat(p); sErr == nil && st.Mode().IsRegular() {
				opt.LogPath = p
				break
			}
		}
		for _, scrapeCand := range []string{id + "-scrape", id + "-anon", base + "-scrape"} {
			p := filepath.Join(dir, scrapeCand)
			if st, sErr := os.Stat(p); sErr == nil && st.IsDir() {
				opt.ScrapeDir = p
				break
			}
		}
		for _, dictCand := range []string{id + "-dict.txt", base + "-dict.txt"} {
			p := filepath.Join(dir, dictCand)
			if st, sErr := os.Stat(p); sErr == nil && st.Mode().IsRegular() {
				opt.DictFile = p
				break
			}
		}
		foundOpts[id] = opt
	}

	if len(foundOpts) == 0 {
		return nil, fmt.Errorf("no self-test metrics JSON files (<stXX|mkXX>.json or <stXX|mkXX>-metrics.json) found in %q", dir)
	}

	ids := make([]string, 0, len(foundOpts))
	for id := range foundOpts {
		ids = append(ids, id)
	}
	slices.Sort(ids)

	results := make([]*VerifyResult, 0, len(ids))
	for _, id := range ids {
		r, err := VerifyScenarioByID(id, foundOpts[id])
		if err != nil {
			return nil, err
		}
		results = append(results, r)
	}

	for _, pair := range PairExpectations() {
		optA, okA := foundOpts[pair.ScenarioA]
		optB, okB := foundOpts[pair.ScenarioB]
		if okA && okB {
			r, err := VerifyPair(pair, optA, optB)
			if err != nil {
				return nil, err
			}
			results = append(results, r)
		}
	}
	return results, nil
}
