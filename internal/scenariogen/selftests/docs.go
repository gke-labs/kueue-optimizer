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

package selftests

import (
	"fmt"
	"sort"
	"strings"
)

// RenderOptions parameterizes Markdown command templates rendered into suite docs.
type RenderOptions struct {
	// TestrunnerCmd overrides the base command prefix emitted in scenario AGENTS.md and README.md.
	// Defaults to DefaultTestrunnerCmd ("./bin/kueue-optimizer testrunner").
	TestrunnerCmd string
}

func effectiveTestrunnerCmd(opts *RenderOptions) string {
	if opts != nil && opts.TestrunnerCmd != "" {
		return opts.TestrunnerCmd
	}
	return DefaultTestrunnerCmd
}

func documentedTargetForSection(sc *ScenarioSpec, section string) (string, error) {
	switch section {
	case "5.1":
		return sc.Sec51Target, nil
	case "5.2":
		return sc.Sec52Target, nil
	case "5.3":
		return sc.Sec53Target, nil
	case "5.4":
		return sc.Sec54Target, nil
	default:
		return "", fmt.Errorf("%s: unknown report section %q in shortChamberFindings", sc.ScenarioID, section)
	}
}

func chamberLengthWarningLines(sc *ScenarioSpec, testrunnerCmd string) ([]string, error) {
	info, ok := shortChamberFindings[sc.ScenarioID]
	if !ok {
		return nil, nil
	}
	longerCmd := fmt.Sprintf(
		"%s testscenarios/self-tests/%s %s --namespace %s --port %d",
		testrunnerCmd, sc.DirName(), info.LongerFlags, sc.ChamberNamespace(), sc.APIServerPort(),
	)
	lines := []string{
		ChamberLengthWarningBegin,
		"> [!WARNING]",
		fmt.Sprintf(
			"> **Not reliable in a ~1 min chamber.** The documented command runs for about `%s`. "+
				"In live validation the result(s) below fell outside or at the edge of the documented band at that "+
				"length and landed inside (or within timing jitter of) the documented band when the chamber ran for about `%s`:",
			info.ShortWall, info.LongerWall,
		),
		">",
		"> | Report section | Documented | Documented length | Longer chamber |",
		"> | :--- | :--- | :--- | :--- |",
	}
	hasSec52 := false
	for _, f := range info.Findings {
		if f.Section == "5.2" {
			hasSec52 = true
		}
		documented, err := documentedTargetForSection(sc, f.Section)
		if err != nil {
			return nil, err
		}
		lines = append(lines, fmt.Sprintf("> | `Section %s` | `%s` | `%s` | `%s` |", f.Section, documented, f.ShortVal, f.LongerVal))
	}
	causes := make([]string, len(info.Causes))
	for i, c := range info.Causes {
		causes[i] = chamberLengthCauses[c]
	}
	countsNote := info.CountsNote
	if countsNote == "" {
		countsNote = "> Eviction counts (`Section 5.3`) and workload completion counts did not depend on the chamber " +
			"length in validation."
	}
	lines = append(lines,
		">",
		"> Cause: "+strings.Join(causes, "; ")+".",
	)
	if hasSec52 {
		lines = append(lines,
			">",
			"> Wait times in the table are scenario seconds. The report of a slowed-down run prints wall-clock "+
				"seconds, which are `1 / --speedup` times larger, so divide them by that factor before comparing.",
		)
	}
	lines = append(lines,
		">",
		"> When you check these sections, run the longer command in its own isolated chamber instead:",
		fmt.Sprintf("> `%s`", longerCmd),
		">",
		countsNote,
		ChamberLengthWarningEnd,
		"",
	)
	return lines, nil
}

func chamberLengthOverviewLines(scenarios []*ScenarioSpec, linkFile string) []string {
	var flagged []*ScenarioSpec
	for _, sc := range scenarios {
		if _, ok := shortChamberFindings[sc.ScenarioID]; ok {
			flagged = append(flagged, sc)
		}
	}
	lines := []string{
		"## Chamber Length: Scenarios That Are Not Reliable in a ~1 min Chamber",
		"",
		"Most documented commands replay at native `1.0x` speed, which gives chambers of about `20s`–`90s` " +
			"(`st67` uses `--speedup 5`, and `st68`/`st70` run `~20s`). Some wall-clock costs do not shrink with " +
			"the run: about `2s` of control-plane latency per admission wave, the `Job` controller's `10s` " +
			"pod-failure back-off, the spacing of Prometheus samples, and apiserver load with about `1,000` " +
			"workloads.",
		"",
		fmt.Sprintf(
			"For the **%d** scenario(s) below, live validation measured at least one report section "+
				"outside (or at the edge of) its documented band at the documented length and inside (or within timing "+
				"jitter of) the band in a longer chamber. Each of them repeats the measured values and the exact longer "+
				"command in a warning block at the top of its `AGENTS.md` and `README.md`. Check the listed sections "+
				"with the longer command, each run in its own isolated chamber.",
			len(flagged),
		),
		"",
		"| Scenario | Sections affected | Documented length | Validated longer length | Cause |",
		"| :--- | :--- | :--- | :--- | :--- |",
	}
	for _, sc := range flagged {
		info := shortChamberFindings[sc.ScenarioID]
		secParts := make([]string, len(info.Findings))
		for i, f := range info.Findings {
			secParts[i] = fmt.Sprintf("`%s`", f.Section)
		}
		causeParts := make([]string, len(info.Causes))
		for i, c := range info.Causes {
			causeParts[i] = chamberLengthCauseLabels[c]
		}
		lines = append(lines, fmt.Sprintf(
			"| [`%s`](%s/%s) | %s | `%s` | `%s` | %s |",
			sc.DirName(), sc.DirName(), linkFile, strings.Join(secParts, ", "),
			info.ShortWall, info.LongerWall, strings.Join(causeParts, "; "),
		))
	}
	lines = append(lines,
		"",
		"Additional validation notes and coverage status:",
		"",
		"- **Short-chamber `Excluded` accounting flakes (`st47`–`st49`, `st56`–`st58`)**: At the documented "+
			"chamber length, `1`–`4` of the `>1,000` workloads were occasionally reported as `Excluded` in "+
			"`Section 5.4` even though every workload finished; this did not occur in `15 min` slowed-down runs "+
			"(see each scenario's `AGENTS.md`).",
		"- **Known-failing / recalibrated scenarios (`st59`, `st67`, `st73`, `st75`)**: `st59`, `st67`, and "+
			"`st73` exhibited open validation issues in the prior sweep and remain tracked separately; `st75`'s "+
			"`Section 5.4` band has been recalibrated to `~46%–55%` against its `58.9%` theoretical ceiling "+
			"(`1,168 / 1,984` TPU-s; live GKE run measured `49.52%`).",
		"- **Scenarios not yet covered by the chamber-length sweep (`st80`–`st101`)**: Categories 17–21 "+
			"(`Deployment` lifecycle, `--hash-names` anonymization, `--full-anonymization` round-trips, and "+
			"label allowlist / key hashing) and `st80` have not yet been swept at "+
			"multiple chamber lengths (in particular, `st91`/`st92` retain `95%–100%` targets pending live "+
			"chamber-length verification).",
		"",
		"Two limits apply to every scenario, listed or not:",
		"",
		"- `Section 5.1` repeats the last Prometheus sample between two scrapes. `kueue-optimizer testrunner` scrapes every "+
			"`2s` when the replay is planned to last at most `120s` (every documented command of this suite) and "+
			"every `10s` otherwise, so `Section 5.1 AVG` of a short run can be low by about `2s / run length`. A "+
			"short run made with `--scrape-interval 10s`, or in a chamber reused through `--skip-chamber-deploy`, "+
			"can hold an empty first sample for a full `10s`: in validation this reported `100%` as `73%` in a "+
			"`37s` run.",
		"- `Section 5.2` `P50`/`P90`/`P99` are interpolated from histogram buckets and can be off by one "+
			"bucket; `AVG` is exact.",
		"",
	)
	return lines
}

func generateScenarioAgentsMD(sc *ScenarioSpec, byID map[string]*ScenarioSpec, pairings map[string][]scenarioPairing, testrunnerCmd string) (string, error) {
	pairs := pairings[sc.ScenarioID]
	var pairBadgesParts []string
	for _, p := range pairs {
		if peer, ok := byID[p.PeerID]; ok {
			d := peer.DirName()
			pairBadgesParts = append(pairBadgesParts, fmt.Sprintf("[`%s`](../%s/AGENTS.md)", d, d))
		}
	}
	pairBadges := "None"
	if len(pairBadgesParts) > 0 {
		pairBadges = strings.Join(pairBadgesParts, ", ")
	}

	ordered := make([]*ScenarioSpec, 0, len(byID))
	for _, s := range byID {
		ordered = append(ordered, s)
	}
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].ScenarioNum() < ordered[j].ScenarioNum() })
	totalScenarios := len(ordered)
	firstSC := ordered[0]
	lastSC := ordered[len(ordered)-1]

	warnLines, err := chamberLengthWarningLines(sc, testrunnerCmd)
	if err != nil {
		return "", err
	}

	lines := []string{
		fmt.Sprintf("# Agent Execution & Cross-Examination Guide — `%s`", sc.DirName()),
		"",
		"> **AUTO-GENERATED FILE — DO NOT HAND-EDIT.**",
		"> This file is generated via `make self-tests` from [`internal/scenariogen/selftests/`](../../../internal/scenariogen/selftests/).",
		"> If you change any scenario definition, pairing rule, or expected metric band, update `internal/scenariogen/selftests/` and run:",
		"> ```bash",
		"> make self-tests",
		"> make self-tests-check",
		"> ```",
		"",
	}
	lines = append(lines, warnLines...)
	lines = append(lines,
		"## 1. Scenario Identity & Dedicated Chamber Isolation",
		"",
		fmt.Sprintf("- **Scenario ID / Directory**: `%s`", sc.DirName()),
		fmt.Sprintf("- **Category**: %s", sc.Category),
		fmt.Sprintf("- **Title**: %s", sc.Title),
		fmt.Sprintf("- **Primary Verification Target**: %s", sc.FeatureFocus),
		fmt.Sprintf("- **Dedicated `kueue-optimizer` Chamber Namespace**: `%s` (`--namespace %s`)", sc.ChamberNamespace(), sc.ChamberNamespace()),
		fmt.Sprintf("- **Dedicated Local Port Allocation**: KWOK API `--port %d` | Prometheus `%d` (collision-free across all %d scenarios `%s`–`%s`)", sc.APIServerPort(), sc.PrometheusPort(), totalScenarios, firstSC.ScenarioID, lastSC.ScenarioID),
		fmt.Sprintf("- **Mandatory Paired Counterpart(s)**: %s", pairBadges),
		"- **Suite Master Protocol**: See [`../AGENTS.md`](../AGENTS.md) and [`../README.md`](../README.md); auto-generated static stats in [`README.md`](README.md).",
		"",
		"---",
		"",
		"## 2. How to Fire This Test (Strict Separate-Chamber Isolation)",
		"",
		"**CRITICAL METRIC-ISOLATION RULE**: Never run paired scenarios in the same `kueue-optimizer` chamber with `--skip-chamber-deploy`. Kueue Prometheus counters (`kueue_admitted_workloads_total`, `kueue_evicted_workloads_total`), cumulative histogram buckets (`kueue_admission_wait_time_seconds_bucket`, `kueue_pods_ready_to_evicted_time_seconds_bucket`), and chamber Prometheus TSDB series persist inside a running chamber and will contaminate subsequent runs. **Always fire each scenario in its own dedicated `kueue-optimizer` chamber namespace (`--namespace kueue-optimizer-chamber-stXX --port 164XX`)** so every run starts with a brand-new `etcd`, `kueue-controller-manager`, and `prometheus` instance at exact zero baseline.",
		"",
		"### Option A: Parallel Side-by-Side Execution in Separate `kueue-optimizer` Chambers",
		"",
		fmt.Sprintf("Because every scenario in `testscenarios/self-tests/` has its own unique `kueue-optimizer` chamber namespace (`%s` .. `%s`) and non-overlapping port pair (`%d/%d` .. `%d/%d`), you can fire this scenario and its paired counterpart(s) **concurrently in separate chambers** with zero cross-contamination:",
			firstSC.ChamberNamespace(), lastSC.ChamberNamespace(),
			firstSC.APIServerPort(), firstSC.PrometheusPort(),
			lastSC.APIServerPort(), lastSC.PrometheusPort(),
		),
		"",
		"```bash",
		fmt.Sprintf("# Launch %s in dedicated kueue-optimizer chamber '%s' (API port %d, Prom port %d):", strings.ToUpper(sc.ScenarioID), sc.ChamberNamespace(), sc.APIServerPort(), sc.PrometheusPort()),
		fmt.Sprintf("%s > /tmp/%s.log 2>&1 &", sc.IsolatedCmd(testrunnerCmd), sc.ScenarioID),
		fmt.Sprintf("PID_%s=$!", strings.ToUpper(sc.ScenarioID)),
		"",
	)

	waitVars := []string{fmt.Sprintf(`"$PID_%s"`, strings.ToUpper(sc.ScenarioID))}
	for _, p := range pairs {
		peer := byID[p.PeerID]
		waitVars = append(waitVars, fmt.Sprintf(`"$PID_%s"`, strings.ToUpper(peer.ScenarioID)))
		lines = append(lines,
			fmt.Sprintf("# Simultaneously launch paired %s in its own separate kueue-optimizer chamber '%s' (API port %d, Prom port %d):", strings.ToUpper(peer.ScenarioID), peer.ChamberNamespace(), peer.APIServerPort(), peer.PrometheusPort()),
			fmt.Sprintf("%s > /tmp/%s.log 2>&1 &", peer.IsolatedCmd(testrunnerCmd), peer.ScenarioID),
			fmt.Sprintf("PID_%s=$!", strings.ToUpper(peer.ScenarioID)),
			"",
		)
	}

	lines = append(lines,
		"# Wait for all isolated kueue-optimizer chambers to finish and tear down cleanly:",
		fmt.Sprintf("wait %s", strings.Join(waitVars, " ")),
		"```",
		"",
		"### Option B: Sequential Execution in Separate Fresh `kueue-optimizer` Chambers",
		"",
		"Run from the repository root:",
		"",
		"```bash",
		fmt.Sprintf("# 1. Run %s in its own isolated kueue-optimizer chamber '%s' (auto-deployed & auto-cleaned):", strings.ToUpper(sc.ScenarioID), sc.ChamberNamespace()),
		fmt.Sprintf("%s | tee /tmp/%s.log", sc.IsolatedCmd(testrunnerCmd), sc.ScenarioID),
		"",
	)

	for idx, p := range pairs {
		peer := byID[p.PeerID]
		lines = append(lines,
			fmt.Sprintf("# %d. Run paired %s in its own separate fresh kueue-optimizer chamber '%s':", idx+2, strings.ToUpper(peer.ScenarioID), peer.ChamberNamespace()),
			fmt.Sprintf("%s | tee /tmp/%s.log", peer.IsolatedCmd(testrunnerCmd), peer.ScenarioID),
			"",
		)
	}

	lines = append(lines,
		"# Fast offline manifest & timeline sanity check (<1s, no cluster required):",
		fmt.Sprintf("%s testscenarios/self-tests/%s --dry-run", testrunnerCmd, sc.DirName()),
		"```",
		"",
		"---",
		"",
		"## 3. Mandatory Side-by-Side Paired Cross-Examination Protocol",
		"",
		"Never evaluate this scenario in isolation when validating scheduler behavior or `pkg/metrics` changes. Always execute it in its dedicated `kueue-optimizer` chamber (`"+
			sc.ChamberNamespace()+
			"`) alongside its paired counterpart(s) in their dedicated chamber(s) below and verify every cross-scenario delta:",
		"",
	)

	for _, p := range pairs {
		peer := byID[p.PeerID]
		lines = append(lines,
			fmt.Sprintf("### Pair: `%s` (`%s`) ↔ [`%s`](../%s/AGENTS.md) (`%s`) — %s", sc.DirName(), sc.ChamberNamespace(), peer.DirName(), peer.DirName(), peer.ChamberNamespace(), p.Relationship),
			"",
			fmt.Sprintf("- **Controlled Variable Changed**: %s", p.KnobChanged),
			fmt.Sprintf("- **Isolated Peer Command**: `%s`", peer.IsolatedCmd(testrunnerCmd)),
			fmt.Sprintf("- **Cross-Examination Assertion**: %s", p.CrossCheck),
			"- **Expected Target Shift**:",
			fmt.Sprintf("  - `Sec 5.1 Quota Util`: `%s` (`%s`) vs. `%s` (`%s`)", sc.Sec51Target, sc.ScenarioID, peer.Sec51Target, peer.ScenarioID),
			fmt.Sprintf("  - `Sec 5.2 Wait Time`: `%s` (`%s`) vs. `%s` (`%s`)", sc.Sec52Target, sc.ScenarioID, peer.Sec52Target, peer.ScenarioID),
			fmt.Sprintf("  - `Sec 5.3 Evictions`: `%s` (`%s`) vs. `%s` (`%s`)", sc.Sec53Target, sc.ScenarioID, peer.Sec53Target, peer.ScenarioID),
			fmt.Sprintf("  - `Sec 5.4 Effective Sat`: `%s` (`%s`) vs. `%s` (`%s`)", sc.Sec54Target, sc.ScenarioID, peer.Sec54Target, peer.ScenarioID),
			"",
		)
	}

	lines = append(lines,
		"---",
		"",
		"## 4. Scenario Mechanics & Expected Live Metrics",
		"",
		fmt.Sprintf("- **Setup**: %s", sc.SetupSummary),
		fmt.Sprintf("- **Expected Runtime Behavior**: %s", sc.ExpectedBehavior),
		"",
		"### Target Metric Scorecard",
		"",
		"| Report Section | Expected Healthy Band |",
		"| :--- | :--- |",
		fmt.Sprintf("| **Section `5.1` Quota Utilization** | `%s` |", sc.Sec51Target),
		fmt.Sprintf("| **Section `5.2` Queue Wait Time** | `%s` |", sc.Sec52Target),
		fmt.Sprintf("| **Section `5.3` Evictions & Reclaims** | `%s` |", sc.Sec53Target),
		fmt.Sprintf("| **Section `5.4` Effective Saturation** | `%s` |", sc.Sec54Target),
		"",
		"### Detailed Metric Checkpoints",
		"",
	)
	for _, m := range sc.ExpectedMetrics {
		lines = append(lines, "- "+m)
	}
	lines = append(lines,
		"",
		"### Hard Failure Invariants (What Definitely MUST NOT Happen)",
		"",
	)
	for _, bad := range sc.MustNotHappen {
		lines = append(lines, "- ❌ "+bad)
	}

	if extra := strings.TrimSpace(sc.ExtraAgentsSection); extra != "" {
		if testrunnerCmd != DefaultTestrunnerCmd {
			extra = strings.ReplaceAll(extra, DefaultTestrunnerCmd, testrunnerCmd)
		}
		lines = append(lines, "", extra)
	}

	lines = append(lines,
		"",
		"---",
		"",
		"## 5. Synchronization & Anti-Drift Rule",
		"",
		"If `infra.json`, `workflows.json`, `execution-time.json`, `README.md`, or this `AGENTS.md` gets out of sync with `internal/scenariogen/selftests/` or `cmd/kueue-optimizer`, immediately synchronize all artifacts and verify zero drift:",
		"",
		"```bash",
		"make self-tests",
		"make self-tests-check",
		"```",
		"",
	)
	return strings.Join(lines, "\n"), nil
}

func generateSuiteAgentsMD(scenarios []*ScenarioSpec, byID map[string]*ScenarioSpec, pairings map[string][]scenarioPairing, testrunnerCmd string) string {
	lines := []string{
		"# Agent Instructions — `kueue-optimizer` 101-Scenario Self-Test Suite (`testscenarios/self-tests/`)",
		"",
		"> **AUTO-GENERATED FILE — DO NOT HAND-EDIT.**",
		"> Generated by [`internal/scenariogen/selftests/`](../../internal/scenariogen/selftests/). All 101 scenario directories (`st01`–`st101`) are deterministically generated via `make self-tests`. Always update `internal/scenariogen/selftests/` first and run `make self-tests && make self-tests-check` so all generated scenarios and top-level docs stay 100% synchronized.",
		"",
		"---",
		"",
		"## Mandatory Rule 1: Fire Paired Scenarios in Separate Isolated `kueue-optimizer` Chambers (Zero Metric Cross-Talk)",
		"",
		"Every scenario in `testscenarios/self-tests/` (`st01`–`st101`) is paired with one or more controlled A/B counterpart scenarios (including `st31`–`st45` dedicated to `t0` initial workloads, `st46`–`st60` dedicated to `>100`-node, `>1,000`-workload scale, `st61`–`st75` dedicated to node failures, TAS placement hot-swap, `waitForPodsReady` scaling, and interrupted-workload replay, `st76`–`st80` dedicated to declarative Kueue `Configuration` statements for `FairSharing` and `AdmissionFairSharing`, `st81`–`st90` dedicated to `Deployment` scraping and replaying across scale-up, scale-down, rolling upgrades, pauses, `t0` readiness status, and deletion/re-creation, `st91`–`st95` dedicated to `--hash-names` anonymization and sensitive-data hashing, `st96`–`st98` dedicated to `--full-anonymization` + `--dictionary-file` round-trips, and `st99`–`st101` dedicated to allowlist label anonymization, `--hash-label-keys`, and `nodeAffinity` `Gt`/`Lt` validation).",
		"",
		"Whenever an agent runs, debugs, or evaluates ANY test scenario in this directory (or modifies `cmd/kueue-optimizer/`, `pkg/runner/`, `pkg/chamber/`, `pkg/metrics/`, or `scraper/`):",
		"",
		"1. **NEVER Share or Reuse a Chamber Across Scenarios (`--skip-chamber-deploy` Forbidden Across Pairs)**:",
		"   - Inside a live `kueue-optimizer` chamber, `kueue-controller-manager` accumulates monotonic counters (`kueue_admitted_workloads_total`, `kueue_evicted_workloads_total`) and cumulative histogram buckets (`kueue_admission_wait_time_seconds_bucket`, `kueue_pods_ready_to_evicted_time_seconds_bucket`), while the chamber's `prometheus` instance retains historical TSDB series and stale queue/cohort labels.",
		"   - Reusing the same chamber across two runs contaminates Run B's Sections `1–4` and `5.1–5.3` with Run A's metric state.",
		"   - **Every scenario `stXX` MUST run in its own dedicated `kueue-optimizer` chamber namespace (`--namespace kueue-optimizer-chamber-stXX`) with its own non-overlapping local port (`--port 16400 + XX`, which automatically binds Prometheus to `19047 + XX` and `kwok-registry` NodePort to `30457 + XX`)** so every run starts from a completely clean `etcd`, `kwok-kube-apiserver`, `kueue-controller-manager`, and `prometheus` at exact zero baseline.",
		"2. **Read the Scenario's Local `AGENTS.md` & Launch Up to 8 Isolated Chambers in Parallel**:",
		"   - Open `testscenarios/self-tests/<scenario>/AGENTS.md` for copy-paste parallel launch commands (`--namespace kueue-optimizer-chamber-stXX --port <PORT> > /tmp/stXX.log 2>&1 &`) and exact CLI flags (`--duration`, `--no-skip-initial-offset`, `--no-fair-sharing`, `--wait-for-pods-ready-*`, `--interrupted-duration-*`, `--scrape-output-dir`).",
		"3. **Cross-Examine the Paired Outputs Explicitly**:",
		"   - Never declare a scenario healthy from a single metric in isolation. Compare `Execution Summary` (including `Initial Kueue Workloads` and `Initial Infra Pods`), `Section 5.1` (Quota Utilization), `Section 5.2` (Wait Time by Priority), `Section 5.3` (Total Evictions & Unique Evicted), and `Section 5.4` (Effective Uninterrupted Cluster Saturation) side-by-side across the isolated `kueue-optimizer` chambers.",
		"",
		"---",
		"",
		"## Mandatory Rule 2: Complete 101-Scenario Isolated-Chamber Pairing & Launch Matrix",
		"",
		"| ID | Scenario (`AGENTS.md`) | Dedicated Chamber (`API/Prom Port`) | Mandatory Pair(s) | Isolated Launch Command | Core Cross-Examination Check |",
		"| :--- | :--- | :--- | :--- | :--- | :--- |",
	}

	for _, sc := range scenarios {
		pairs := pairings[sc.ScenarioID]
		var peerLinks []string
		for _, p := range pairs {
			if peer, ok := byID[p.PeerID]; ok {
				peerLinks = append(peerLinks, fmt.Sprintf("[`%s`](%s/AGENTS.md)", p.PeerID, peer.DirName()))
			}
		}
		primaryCheck := sc.FeatureFocus
		if len(pairs) > 0 {
			primaryCheck = pairs[0].CrossCheck
		}
		lines = append(lines, fmt.Sprintf(
			"| **%s** | [`%s`](%s/AGENTS.md) | `%s` (`%d/%d`) | %s | `%s` | %s |",
			strings.ToUpper(sc.ScenarioID), sc.DirName(), sc.DirName(),
			sc.ChamberNamespace(), sc.APIServerPort(), sc.PrometheusPort(),
			strings.Join(peerLinks, ", "), sc.IsolatedCmd(testrunnerCmd), primaryCheck,
		))
	}

	lines = append(lines, "", "---", "")
	lines = append(lines, chamberLengthOverviewLines(scenarios, "AGENTS.md")...)
	lines = append(lines,
		"---",
		"",
		"## Mandatory Rule 3: Zero-Drift Synchronization & Full Auto-Regeneration",
		"",
		"All **507 generated artifacts** inside `testscenarios/self-tests/` derive from [`internal/scenariogen/selftests/`](../../internal/scenariogen/selftests/) plus [`cmd/kueue-optimizer`](../../cmd/kueue-optimizer) (`pkg/scenarioreadme`):",
		"",
		"- `101 × 3 = 303` scenario trace files (`stXX-.../{infra,workflows,execution-time}.json`)",
		"- `101` per-scenario agent guides (`stXX-.../AGENTS.md`)",
		"- `101` per-scenario statistical summaries (`stXX-.../README.md`)",
		"- `1` top-level master reference (`testscenarios/self-tests/README.md`)",
		"- `1` top-level agent governance file (`testscenarios/self-tests/AGENTS.md`)",
		"",
		"### Whenever ANY Definition, Metric Formula, Pairing Rule, or Doc Changes (or Drift Is Suspected)",
		"",
		"Execute the complete 4-step synchronization sequence from the repository root and commit all updated files together:",
		"",
		"```bash",
		"# Step 1: Regenerate all 101 scenario JSON triplets, all 101 stXX/AGENTS.md files,",
		"#         top-level testscenarios/self-tests/AGENTS.md, and master README.md:",
		"./bin/kueue-optimizer gen-scenarios self-tests",
		"",
		"# Step 2: Regenerate all per-scenario README.md summaries across the repo:",
		"./bin/kueue-optimizer scenario-readme --all",
		"",
		"# Step 3: Verify byte-for-byte zero drift across all generated suite files:",
		"./bin/kueue-optimizer gen-scenarios self-tests --check",
		"",
		"# Step 4: Run the unit test suites:",
		"make test",
		"```",
		"",
		"**Never** hand-edit an individual `stXX-.../infra.json`, `stXX-.../workflows.json`, `stXX-.../execution-time.json`, `stXX-.../AGENTS.md`, `stXX-.../README.md`, `testscenarios/self-tests/README.md`, or `testscenarios/self-tests/AGENTS.md` without updating the generator and re-running the commands above.",
		"",
	)
	return strings.Join(lines, "\n")
}

func generateMasterReadme(scenarios []*ScenarioSpec, byID map[string]*ScenarioSpec, pairings map[string][]scenarioPairing, testrunnerCmd string) string {
	lines := []string{
		"# `kueue-optimizer` Live Self-Test Suite (`testscenarios/self-tests/`)",
		"",
		"> **Regeneration & Drift Check (`make self-tests`)**: All 101 scenario directories (`st01-*`–`st101-*`, containing `infra.json`, `workflows.json`, `execution-time.json`, `README.md`, and `AGENTS.md`) are deterministically generated. Regenerate them with `make self-tests` and verify zero drift with `make self-tests-check`.",
		"",
		"This directory contains **101 purpose-built, mathematically closed-form live test scenarios** (`st01`–`st101`) generated by [`internal/scenariogen/selftests/`](../../internal/scenariogen/selftests/) (with agent pairing & separate-chamber isolation rules in [`AGENTS.md`](AGENTS.md)) to verify end-to-end correctness of:",
		"",
		"1. **Kueue live scheduling, `t0` initial-workload bootstrapping (`PodGroup` + `infra-pods`), queueing, preemption, cohort borrowing/reclaiming, fair sharing, Topology-Aware Scheduling (TAS), failed-node hot-swap, `waitForPodsReady` timeout scaling, and interrupted-workload replay** inside isolated **`kueue-optimizer` evaluation chambers** (from 4–16 node micro-benchmarks up to **256-node, 1,200-workload** scale).",
		"2. **Live `cluster-scraper` fidelity** across both vanilla Kubernetes deployments/APIs (`JobSet`, `Job`, native `PodGroup`, `Deployment`, standalone `Pod`, unmanaged `infra-pods`), real-time `Node` failure/recovery/deletion watching, and interrupted/cutoff `PartialExecution` recording (`Preempted`, `NodeFailure`, `PodsReadyTimeout`, `ScrapeEnded`).",
		"3. **Prometheus metric scraping & catalog coverage** in [`pkg/metrics/`](../../pkg/metrics/) (Sections `1`–`4`).",
		"4. **All four high-level aggregations** in `AGGREGATED KUEUE METRICS SUMMARY`:",
		"   - **Section `5.1`**: ClusterQueue & Cohort Quota Utilization per Resource Type (`P50`, `P90`, `P99`, `AVG`, `AVG USED / QUOTA`)",
		"   - **Section `5.2`**: Wait Time Across All ClusterQueues per Workload Priority (`P50`, `P90`, `P99`, `AVG`, `ADMISSIONS`)",
		"   - **Section `5.3`**: Total Evictions and Reclaims (`Total Evictions`, `Unique workloads evicted once`, breakdown by reason & priority)",
		"   - **Section `5.4`**: Effective Uninterrupted Cluster Saturation (`COMPLETED ONLY`, `ACTIVE AT END`, `EFFECTIVE SAT`, `FULL-DUR SAT`, `Initial Infra Pods`, and exclusion of preempted/unadmitted work)",
		"",
		"---",
		"",
		"## 1. How the 101 Test Cases Were Designed (19 Categories × 5 Scenarios + Categories 20–21 × 3 Scenarios)",
		"",
		"Every scenario in `testscenarios/self-tests/` uses power-of-two/multiple-of-16 integer capacities (`4`–`16` simulated KWOK nodes for `st01`–`st45` & `st61`–`st101`; **`128`–`256` nodes and `1,048`–`1,200` workloads** for `st46`–`st60`), fast native wall-clock execution, and collision-free per-scenario chamber namespaces (`kueue-optimizer-chamber-st01` .. `kueue-optimizer-chamber-st101`, ports `16401` .. `16501`):",
		"",
		"- **Category 1 (`st01`–`st05`)**: Baseline saturation levels (`25%`, `50%` quota-capped, `100%`), multi-pod per-pod resource scaling (`2×4` + `4×4` TPUs), and additive `COMPLETED ONLY + ACTIVE AT END` decomposition.",
		"- **Category 2 (`st06`–`st10`)**: Queueing discipline (`StrictFIFO` HoL blocking vs. `BestEffortFIFO` backfill), 4-wave backlog wait-time staircase, non-preemptive priority ordering, and 7-level TAS binary-tree cube packing.",
		"- **Category 3 (`st11`–`st15`)**: Intra-ClusterQueue preemption policies (`Never`, `LowerPriority`, `LowerOrNewerEqualPriority`), 4-tier cascading preemptions, and adversarial late-preemption badput collapse.",
		"- **Category 4 (`st16`–`st20`)**: Multi-CQ quota isolation vs. Cohort borrowing (`200%` of nominal quota), instant Cohort reclaim (`reclaimWithinCohort: Any` vs. `Never`), and explicit `borrowingLimit` / `lendingLimit` ceilings (`150%`).",
		"- **Category 5 (`st21`–`st25`)**: Fair-sharing spectrum from Fair-Sharing-disabled monopolization (`st21`, `--no-fair-sharing`) to symmetric `1:1` DRF (`st22`), asymmetric `7:1` DRF (`st23`), 6-CQ geometric hierarchy `1..32` (`st24`), and Classical `borrowWithinCohort.maxPriorityThreshold` gating (`st25`).",
		"- **Category 6 (`st26`–`st30`)**: Real-world Kubernetes/Kueue accounting edge cases — pre-existing `t0` unmanaged pods in `infra-pods` (`st26`), host CPU/RAM bottleneck inversion (`st27`), `initContainers` high-water mark + `spec.overhead` (`st28`), multi-role heterogeneous `JobSet` PodSets (`st29`), and permanently `inadmissible` oversized jobs (`st30`).",
		"- **Category 7 (`st31`–`st35`) — Initial `t0` Workloads: Handling & Accounting**: Pre-admitted `t0` Kueue `PodGroup` quota occupancy & offset-jump remaining duration (`st31`), hybrid `t0` Kueue `PodGroup`s + non-Kueue `infra-pods` separation (`st32`), legacy `--hash-names` Tier-3 matching + Tier-4 missing-pod synthesis (`st33`), multi-role heterogeneous `t0` `PodGroup` divisibility (`st34`), and infinite-duration `t0` `PodGroup` `ACTIVE AT END` / `FULL-DUR SAT` non-inflation (`st35`).",
		"- **Category 8 (`st36`–`st40`) — Initial `t0` Workloads: Preemption & TAS**: Non-preemptive `t0` protection (`st36`) vs. active `LowerPriority` preemption + dynamic parent `JobSet` resubmission without `Workload` name collisions (`st37`), `LowerOrNewerEqualPriority` `t0` seniority protection (`st38`), adversarial `t0` late-preemption badput exclusion (`st39`), and `t0` 7-level TAS topology domain occupancy (`st40`).",
		"- **Category 9 (`st41`–`st45`) — Initial `t0` Workloads: Reclaims, Limits & Fair Sharing**: Cohort reclamation against `200%` `t0` borrowers (`st41` `Any` vs. `st42` `Never`), asymmetric `borrowingLimit: 12` / `lendingLimit: 8` enforced on top of `t0` nominal load (`st43`), and `1:1` Cohort Fair-Sharing preemption evicting exact `4` of `8` `t0` monopolizer `PodGroup`s (`st44`) vs. `reclaimWithinCohort: Never` control (`st45`).",
		"- **Category 10 (`st46`–`st50`) — Large-Scale Quota-Only Admission (`>100` Nodes, `>1,000` Workloads, No TAS)**: `128`-node `1,056`-workload full saturation (`st46`), `128`-node `1,080`-workload intra-CQ preemption & `64`-job `t0` resubmit (`st47`), `144`-node `1,116`-workload Cohort `200%` borrowing & `72`-job reclaim (`st48`), `160`-node `1,160`-workload 4-CQ Fair Sharing (`st49`), and `128`-node `1,064`-workload multi-API (`JobSet`, `Job`, `PodGroup`, infinite `Deployment`) + `16` `infra-pods` parity (`st50`).",
		"- **Category 11 (`st51`–`st55`) — Large-Scale TAS Packing, Slices & Multi-Pool (`>100` Nodes, `>1,000` Workloads)**: `128`-node `1,088`-workload 7-level TAS packing (`st51`), `160`-node `1,120`-workload `4`/`2`/`1`-node mixed TAS slices (`st52`), `128`-node `1,056`-workload rack-fragmentation blocking & `BestEffortFIFO` backfill (`st53`), `144`-node `1,104`-workload partial vanilla-K8s `t0` TAS binding + `required`/`preferred`/`unconstrained` modes (`st54`), and `256`-node (`2,048`-TPU) `1,200`-workload dual-`ResourceFlavor` TAS stress (`st55`).",
		"- **Category 12 (`st56`–`st60`) — Large-Scale TAS Preemption, Reclaim, Fair Sharing & Hybrid (`>100` Nodes, `>1,000` Workloads)**: `128`-node `1,060`-workload `2x2x2-id` TAS preemption (`st56`), `128`-node `1,088`-workload TAS Cohort `200%` borrowing & `64`-job reclaim (`st57`), `160`-node `1,140`-workload 4-CQ TAS Fair Sharing (`st58`), `128`-node `1,048`-workload TAS `borrowingLimit: 256` (`150%`) cap (`st59`), and `144`-node `1,080`-workload hybrid multi-API TAS + `16` `infra-pods` + `16` infinite `Deployment`s scraper stress (`st60`).",
		"- **Category 13 (`st61`–`st65`) — Mid-Scenario Node Failures & Placement Hot-Swap**: TAS single-node `NotReady` in-place hot-swap (`st61`), TAS `Node` deletion hot-swap + post-`t0` `Node` `New` scale-up (`st62`), TAS `0`-spare `FailFast` `NodeFailures` eviction & recovery (`st63`), sequential dual-node failure (`st64`), and non-TAS `NoExecute` pod rescheduling + `LowerPriority` preemption + recovery (`st65`).",
		"- **Category 14 (`st66`–`st70`) — `waitForPodsReady` Timeout Scaling (`--speedup` & `--duration`)**: Native `1.0x` `8s` timeout eviction (`st66`), exact `5.0x` `--speedup` scaled `40s -> 8s` twin (`st67`), `10m` timeout auto-clamped to `50%` of `--duration 24s` (`12s`, `st68`), post-node-failure `recoveryTimeout` eviction (`st69`), and `blockAdmission` startup gating (`st70`).",
		"- **Category 15 (`st71`–`st75`) — Interrupted-Workload Recording, Multiplier & True-Length Replay**: Preemption-interrupted `PartialExecution` replay with `--interrupted-duration-multiplier 2.5` (`8s -> 20s`, `st71`), schema `trueDurationSeconds` + CLI `--interrupted-duration-override` (`st72`), `NodeFailure` `missingDurationMultiplier: 2.5` alongside untouched `FullExecution` peers (`st73`), interrupted `t0` `PodGroup` extension + `ScrapeEnded` shutdown flush (`st74`), and combined multi-fault TAS hot-swap + `t0` preemption + `waitForPodsReady` stress (`st75`).",
		"- **Category 16 (`st76`–`st80`) — Declarative Kueue Controller `Configuration` (`FairSharing` & `AdmissionFairSharing`)**: Global Fair Sharing enabled via `infra.json` `Configuration` (`[LessThanOrEqualToFinalShare, LessThanInitialShare]`, `st76`), global Fair Sharing disabled (`fairSharing` omitted -> Classical Preemption, `st77`), Fair Sharing rules restricted to `[LessThanOrEqualToFinalShare]` only (`st78`), Admission-Based Fair Sharing enabled (`admissionFairSharing` `usageHalfLifeTime` / `usageSamplingInterval` / `resourceWeights`, `st79`), and Admission-Based Fair Sharing omitted/disabled (`st80`).",
		"- **Category 17 (`st81`–`st85`) — `Deployment` Scaling & Rolling Upgrades**: `Deployment` `ScaleUp 2 -> 6` with full `ClusterQueue` headroom (`st81`) vs. `8`-TPU `ClusterQueue` quota ceiling (`4` running + `2` gated, `st82`), `ScaleDown 8 -> 4 -> 0` unblocking `2` queued batch `Job`s and scaling to zero (`st83`) vs. unscaled `8`-replica blocker (`st84`), and privacy-preserving `templateHash` rolling `Upgrade` with `maxUnavailable: 1, maxSurge: 0` (`st85`).",
		"- **Category 18 (`st86`–`st90`) — `Deployment` Pauses, `t0` Status & Lifecycle**: Rolling `Upgrade` surge quota deadlock (`maxUnavailable: 0, maxSurge: 2`, `st86`), `Paused` (`spec.paused: true`) deferring a `1 -> 4` TPU/pod `Upgrade` until `Resumed` (`st87`) vs. unpaused immediate rollout (`st88`), `t0` full (`2/2`) + partial (`4/6`) readiness status & `LowerPriority` preemption + `ReplicaSet` self-healing (`st89`), and `t0` `Deployment` deletion, same-name incarnation-`1` re-creation, and `canary` creation/deletion (`st90`).",
		"- **Category 19 (`st91`–`st95`) — Anonymization & Sensitive-Data Hashing (`--hash-names`)**: Anonymized HMAC-SHA256 `h-<32hex>` batch `JobSet` replay with independent hashed `workloadName`s and hashed sensitive labels (`st91`) vs. exact plaintext control & live `--scrape-hash-names` target (`st92`), hashed `t0` hybrid `JobSet` + unmanaged `infra-pods` separation (`st93`), hashed `Deployment` salted `th-<16hex>` `templateHash` rolling `Upgrade` + `ScaleDown -> 0` + hashed batch `Job` (`st94`), and hashed 7-level TAS + annotation-only `t0` `PodGroup` + `LowerPriority` preemption (`st95`).",
		"- **Category 20 (`st96`–`st98`) — Full Infrastructure & Queue Anonymization (`--full-anonymization`)**: Live `--scrape-full-anonymization` + `--scrape-dictionary-file` round-trip targets covering multi-namespace `Cohort` borrowing & reclaim (`st96`), dual-flavor 7-level TAS `t0` `PodGroup` + preserved plaintext `infra-pods` (`st97`), and `ClusterQueue.spec.namespaceSelector` (`matchLabels` + `matchExpressions`) + `Deployment` rolling `Upgrade` / `ScaleDown` + cross-namespace batch `Job` (`st98`).",
		"- **Category 21 (`st99`–`st101`) — Enhanced Label Allowlist & Key Anonymization (`--hash-all-labels` / `--hash-label-keys`)**: Live allowlist + label-key hashing (`k-<32-hex>`) round-trip and fail-fast targets covering HNC exact-domain vs. subdomain allowlisting, `kubernetes.io`/`k8s.io`/`corp.internal` label/taint/selector/spread key hashing (`st99`), custom TAS `Topology` level keys + `t0` `PodGroup` `TopologyAssignment` + explicit subdomain allowlisting `*.public.example.com/*` (`st100`), and fail-fast `nodeAffinity` `Gt`/`Lt` rejection vs. allowlisted numeric replay (`st101`).",
		"",
		"---",
		"",
		"## 2. Master Overview Matrix of All 101 Scenarios (`st01`–`st101`)",
		"",
		"| ID | Scenario Directory (`README` / `AGENTS`) | Chamber (`Port`) | Paired With | Sec `5.1` Quota Util | Sec `5.2` Wait Time | Sec `5.3` Evictions | Sec `5.4` Effective Sat |",
		"| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |",
	}

	for _, sc := range scenarios {
		pairs := pairings[sc.ScenarioID]
		var peerParts []string
		for _, p := range pairs {
			if peer, ok := byID[p.PeerID]; ok {
				peerParts = append(peerParts, fmt.Sprintf("[`%s`](%s/AGENTS.md)", p.PeerID, peer.DirName()))
			}
		}
		lines = append(lines, fmt.Sprintf(
			"| **%s** | [`%s`](%s/README.md) ([`AGENTS`](%s/AGENTS.md)) | `%s` (`%d`) | %s | %s | %s | %s | %s |",
			strings.ToUpper(sc.ScenarioID), sc.DirName(), sc.DirName(), sc.DirName(),
			sc.ChamberNamespace(), sc.APIServerPort(), strings.Join(peerParts, ", "),
			sc.Sec51Target, sc.Sec52Target, sc.Sec53Target, sc.Sec54Target,
		))
	}

	lines = append(lines, "", "---", "")
	lines = append(lines, chamberLengthOverviewLines(scenarios, "README.md")...)
	lines = append(lines,
		"---",
		"",
		"## 3. Detailed Per-Scenario Reference (`st01` through `st101`)",
		"",
	)

	currentCat := ""
	for _, sc := range scenarios {
		if sc.Category != currentCat {
			currentCat = sc.Category
			lines = append(lines, fmt.Sprintf("### Category %s", currentCat), "")
		}
		pairs := pairings[sc.ScenarioID]
		var peerLinks []string
		for _, p := range pairs {
			if peer, ok := byID[p.PeerID]; ok {
				d := peer.DirName()
				peerLinks = append(peerLinks, fmt.Sprintf("[`%s`](%s/AGENTS.md)", d, d))
			}
		}
		lines = append(lines,
			fmt.Sprintf("#### `%s` — %s", sc.DirName(), sc.Title),
			"",
			fmt.Sprintf("- **Feature Focus**: %s", sc.FeatureFocus),
			fmt.Sprintf("- **Isolated Run Command**: `%s` (Guides: [`%s/AGENTS.md`](%s/AGENTS.md) | [`%s/README.md`](%s/README.md))", sc.IsolatedCmd(testrunnerCmd), sc.DirName(), sc.DirName(), sc.DirName(), sc.DirName()),
			fmt.Sprintf("- **Side-by-Side Pair(s)**: %s", strings.Join(peerLinks, ", ")),
			fmt.Sprintf("- **Scenario Setup**: %s", sc.SetupSummary),
			fmt.Sprintf("- **Expected Live Behavior**: %s", sc.ExpectedBehavior),
			"- **What MUST Be Visible in the Metrics**:",
		)
		for _, m := range sc.ExpectedMetrics {
			lines = append(lines, "  - "+m)
		}
		lines = append(lines, "- **What Definitely MUST NOT Happen (Red Flags / Regression Bugs)**:")
		for _, bad := range sc.MustNotHappen {
			lines = append(lines, "  - ❌ "+bad)
		}
		lines = append(lines, "")
	}

	lines = append(lines,
		"---",
		"",
		"## 4. How to Run, Validate & Regenerate the Suite",
		"",
		"### Regenerate All 101 Scenarios, All `AGENTS.md` Guides & All `README.md` Summaries",
		"",
		"```bash",
		"make self-tests",
		"make self-tests-check",
		"```",
		"",
		"### Dry-Run Structural Validation of All 101 Scenarios (Offline, `< 10s`)",
		"",
		"```bash",
		"for d in testscenarios/self-tests/st*/; do",
		fmt.Sprintf(`  %s "$d" --dry-run > /dev/null || exit 1`, testrunnerCmd),
		"done",
		`echo "All 101 scenarios passed dry-run validation."`,
		"```",
		"",
		"### Live Parallel Execution Across Separate `kueue-optimizer` Chambers (Up to 8 Concurrent Chambers)",
		"",
		"Always fire scenarios in **separate `kueue-optimizer` chambers** (`--namespace kueue-optimizer-chamber-stXX --port 164XX`):",
		"",
		"```bash",
		"# Example: Fire t0 Intra-CQ Preemption Never (st36) vs. LowerPriority (st37) concurrently:",
		fmt.Sprintf("%s testscenarios/self-tests/st36-t0-preempt-within-cq-never \\", testrunnerCmd),
		"  --no-skip-initial-offset --namespace kueue-optimizer-chamber-st36 --port 16436 > /tmp/st36.log 2>&1 &",
		"PID_ST36=$!",
		"",
		fmt.Sprintf("%s testscenarios/self-tests/st37-t0-preempt-within-cq-lower-priority-resubmit \\", testrunnerCmd),
		"  --no-skip-initial-offset --namespace kueue-optimizer-chamber-st37 --port 16437 > /tmp/st37.log 2>&1 &",
		"PID_ST37=$!",
		"",
		`wait "$PID_ST36" "$PID_ST37"`,
		"```",
		"",
		"---",
		"",
		"## 5. Scope Boundaries & Limitations",
		"",
		"1. **Simulated Pod Execution Physics**: KWOK simulates pod state transitions (`Pending -> Running -> Succeeded`) via timer annotations (`kueue-optimizer.gke.io/pod-execution-time-seconds` and `kueue-optimizer.gke.io/pod-startup-delay-seconds`) rather than real XLA compilation or HBM/ICI hardware faults.",
		"2. **Deterministic Trace-Driven Node Events**: Scenarios `st01`–`st60` use a static `t0` node inventory, while `st61`–`st75` replay deterministic post-`t0` `Node` `NotReady`/`NoExecute`/`Deleted`/`New` events without live cloud-provider `ProvisioningRequest` autoscaler loops.",
		"3. **Fixed Pod Resource Requests**: Elastic in-place vertical pod resizing mid-execution is not exercised.",
		"4. **Single-Cluster Cohorts**: MultiKueue multi-cluster federation and deep multi-level `Cohort` trees are outside the scope of these single-chamber scenarios.",
		"",
	)
	return strings.Join(lines, "\n")
}
