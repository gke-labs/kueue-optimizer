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

func escapeMDTableCell(s string) string {
	return strings.ReplaceAll(s, "|", `\|`)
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
	causeLabels := make([]string, len(info.Causes))
	for i, c := range info.Causes {
		causeLabels[i] = chamberLengthCauseLabels[c]
	}

	lines := []string{
		ChamberLengthWarningBegin,
		"> [!WARNING]",
		fmt.Sprintf(
			"> **Short-chamber caveat (`~%s` vs. `~%s`, cause: %s — see [`../AGENTS.md`](../AGENTS.md#2-chamber-length-reliability)):**",
			info.ShortWall, info.LongerWall, strings.Join(causeLabels, "; "),
		),
	}
	for _, f := range info.Findings {
		documented, err := documentedTargetForSection(sc, f.Section)
		if err != nil {
			return nil, err
		}
		secNote := ""
		if f.Section == "5.2" {
			secNote = " (scenario seconds)"
		}
		lines = append(lines, fmt.Sprintf(
			"> - `Section %s`%s: `%s` (`~%s`) -> `%s` (`~%s`; target: `%s`)",
			f.Section, secNote, f.ShortVal, info.ShortWall, f.LongerVal, info.LongerWall, documented,
		))
	}
	lines = append(lines, fmt.Sprintf("> - Longer command: `%s`", longerCmd))
	if info.CountsNote != "" {
		lines = append(lines, "> - "+info.CountsNote)
	}
	lines = append(lines, ChamberLengthWarningEnd, "")
	return lines, nil
}

func chamberLengthSectionLines(scenarios []*ScenarioSpec) []string {
	var flagged []*ScenarioSpec
	for _, sc := range scenarios {
		if _, ok := shortChamberFindings[sc.ScenarioID]; ok {
			flagged = append(flagged, sc)
		}
	}
	causeOrder := []string{"wave", "scrape", "backoff", "load"}

	lines := []string{
		"## 2. Chamber Length Reliability",
		"",
		"Most documented commands replay at native `1.0x` speed (`~20s`–`90s` wall clock; `st67` uses `--speedup 5`, and `st68`/`st70` run `~20s`). Fixed wall-clock overheads do not shrink with the run:",
		"",
	}
	for _, key := range causeOrder {
		lines = append(lines, fmt.Sprintf("- **%s**: %s.", chamberLengthCauseLabels[key], chamberLengthCauses[key]))
	}
	lines = append(lines,
		"",
		fmt.Sprintf(
			"For the **%d** scenarios below, live validation measured at least one section outside (or at the edge of) its documented band at the default length and inside (or within timing jitter of) the band in a longer chamber. Each flagged scenario carries a compact warning block at the top of its `AGENTS.md` and `README.md` with its exact longer command (run in its own isolated chamber). Unless noted otherwise (`st64`), eviction counts (`Section 5.3`) and workload completion counts did not depend on chamber length; `Section 5.2` values in warning blocks are scenario seconds (divide slowed-down report wall-clock seconds by `1 / --speedup` before comparing).",
			len(flagged),
		),
		"",
		"| Scenario | Sections | Default | Longer | Cause |",
		"| :--- | :--- | :--- | :--- | :--- |",
	)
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
			"| [`%s`](%s/AGENTS.md) | %s | `%s` | `%s` | %s |",
			sc.DirName(), sc.DirName(), strings.Join(secParts, ", "),
			info.ShortWall, info.LongerWall, strings.Join(causeParts, "; "),
		))
	}
	lines = append(lines,
		"",
		"Additional validation notes and universal short-chamber limits:",
		"",
		"- **Short-chamber `Excluded` accounting flakes (`st47`–`st49`, `st56`–`st58`)**: At the documented length, `1`–`4` of the `>1,000` workloads were occasionally reported as `Excluded` in `Section 5.4` despite finishing; this did not occur in `15 min` slowed-down runs.",
		"- **Known-failing / recalibrated scenarios (`st59`, `st67`, `st73`, `st75`)**: `st59`, `st67`, and `st73` exhibited open validation issues in the prior sweep and remain tracked separately; `st75`'s `Section 5.4` band is recalibrated to `~46%–55%` against its `58.9%` theoretical ceiling (`1,168 / 1,984` TPU-s; live GKE run measured `49.52%`).",
		"- **Not yet covered by the chamber-length sweep (`st80`–`st101`)**: Categories 17–21 and `st80` have not yet been swept at multiple lengths (`st91`/`st92` retain `95%–100%` targets pending live verification).",
		"- **Prometheus sampling (`Section 5.1`)**: Repeats the last sample between scrapes (`2s` for planned replays `<= 120s`, `10s` otherwise), so `Section 5.1 AVG` on a short run can read low by `~2s / run_length` (or much lower under `--scrape-interval 10s` / `--skip-chamber-deploy`).",
		"- **Histogram quantization (`Section 5.2`)**: `P50`/`P90`/`P99` are interpolated from histogram buckets and can be off by one bucket; `AVG` is exact.",
		"",
	)
	return lines
}

func generateScenarioAgentsMD(sc *ScenarioSpec, byID map[string]*ScenarioSpec, pairings map[string][]scenarioPairing, testrunnerCmd string) (string, error) {
	pairs := pairings[sc.ScenarioID]
	warnLines, err := chamberLengthWarningLines(sc, testrunnerCmd)
	if err != nil {
		return "", err
	}

	lines := []string{
		fmt.Sprintf("# `%s` — %s", sc.DirName(), sc.Title),
		"",
		"> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).",
		"",
	}
	lines = append(lines, warnLines...)
	lines = append(lines,
		fmt.Sprintf("- **Category**: %s", sc.Category),
		fmt.Sprintf("- **Focus**: %s", sc.FeatureFocus),
		fmt.Sprintf("- **Run** (chamber `%s`, API port `%d`, Prom `%d`):", sc.ChamberNamespace(), sc.APIServerPort(), sc.PrometheusPort()),
		"  ```bash",
		"  "+sc.IsolatedCmd(testrunnerCmd),
		"  ```",
		"",
	)

	if len(pairs) > 0 {
		lines = append(lines,
			"## Paired Cross-Examination",
			"",
			"| Peer | Controlled Variable | Cross-Check |",
			"| :--- | :--- | :--- |",
		)
		for _, p := range pairs {
			peer := byID[p.PeerID]
			peerCol := fmt.Sprintf("[`%s`](../%s/AGENTS.md) *(%s)*", peer.DirName(), peer.DirName(), escapeMDTableCell(p.Relationship))
			lines = append(lines, fmt.Sprintf(
				"| %s | %s | %s |",
				peerCol, escapeMDTableCell(p.KnobChanged), escapeMDTableCell(p.CrossCheck),
			))
		}
		lines = append(lines, "")
	}

	lines = append(lines,
		"## Mechanics & Expected Metrics",
		"",
		fmt.Sprintf("- **Setup**: %s", sc.SetupSummary),
		fmt.Sprintf("- **Expected Behavior**: %s", sc.ExpectedBehavior),
		"",
		"| Section | Expected Healthy Band |",
		"| :--- | :--- |",
		fmt.Sprintf("| `5.1` Quota Utilization | `%s` |", escapeMDTableCell(sc.Sec51Target)),
		fmt.Sprintf("| `5.2` Queue Wait Time | `%s` |", escapeMDTableCell(sc.Sec52Target)),
		fmt.Sprintf("| `5.3` Evictions & Reclaims | `%s` |", escapeMDTableCell(sc.Sec53Target)),
		fmt.Sprintf("| `5.4` Effective Saturation | `%s` |", escapeMDTableCell(sc.Sec54Target)),
		"",
		"**Checkpoints:**",
	)
	for _, m := range sc.ExpectedMetrics {
		lines = append(lines, "- "+m)
	}
	lines = append(lines,
		"",
		"**Must Not Happen:**",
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

	lines = append(lines, "")
	return strings.Join(lines, "\n"), nil
}

func generateSuiteAgentsMD(scenarios []*ScenarioSpec, byID map[string]*ScenarioSpec, pairings map[string][]scenarioPairing, testrunnerCmd string) string {
	firstSC := scenarios[0]
	lastSC := scenarios[len(scenarios)-1]

	lines := []string{
		"# Agent Instructions — `kueue-optimizer` 101-Scenario Self-Test Suite (`testscenarios/self-tests/`)",
		"",
		"> **AUTO-GENERATED FILE — DO NOT HAND-EDIT.** Generated via `make self-tests` from [`internal/scenariogen/selftests/`](../../internal/scenariogen/selftests/). See [`README.md`](README.md) for the suite catalog and target scorecards.",
		"",
		"## 1. Chamber Isolation & Run Protocol",
		"",
		"Every scenario (`st01`–`st101`) is paired with one or more controlled A/B counterparts. Whenever running or debugging scenarios in this suite:",
		"",
		"1. **Never reuse a chamber across paired scenarios (`--skip-chamber-deploy` forbidden across pairs)**: Live `kueue-controller-manager` counters (`kueue_admitted_workloads_total`, `kueue_evicted_workloads_total`), cumulative histogram buckets (`kueue_admission_wait_time_seconds_bucket`, `kueue_pods_ready_to_evicted_time_seconds_bucket`), and Prometheus TSDB series persist inside a chamber and contaminate subsequent runs. Always fire each scenario in its own fresh isolated `kueue-optimizer` chamber so `etcd`, Kueue, and Prometheus start at zero baseline.",
		fmt.Sprintf("2. **Deterministic namespace & port allocation (`%s`–`%s`)**: Scenario `stXX` uses `--namespace kueue-optimizer-chamber-stXX` and `--port $((16400 + XX))` (`%d`..`%d`), which binds Prometheus to `19047 + XX` (`%d`..`%d`) and `kwok-registry` NodePort to `30457 + XX`. Keep at most **`8` concurrent active chambers** within host cluster capacity (see [`DETAILS.md#prerequisites`](../../DETAILS.md#prerequisites)).",
			firstSC.ScenarioID, lastSC.ScenarioID,
			firstSC.APIServerPort(), lastSC.APIServerPort(),
			firstSC.PrometheusPort(), lastSC.PrometheusPort(),
		),
		"3. **Cross-examine paired outputs programmatically via `verify self-test` / `verify self-test-pair`**: Always pass `--metrics-json-out /tmp/results/stXX-metrics.json` to `testrunner` and validate single runs, controlled A/B pairs, or an entire results directory automatically using `./bin/kueue-optimizer verify self-test` (covering all `101` single-cluster scenarios, `30` MultiKueue scenarios, and `25` A/B pairs in `internal/selftestverify/`) rather than eyeballing text tables.",
		"",
		"### Execution & Automated Verification Templates",
		"",
		"```bash",
		"# List all 131 automated scenario checks and 25 registered A/B pairs:",
		"./bin/kueue-optimizer verify self-test --list",
		"",
		"# Parallel side-by-side execution in separate isolated chambers (replace stAA/stBB & extra flags from the scenario AGENTS.md):",
		"mkdir -p /tmp/selftest-results",
		fmt.Sprintf("%s testscenarios/self-tests/<stAA-dir> [EXTRA_FLAGS] --namespace kueue-optimizer-chamber-stAA --port 164AA --metrics-json-out /tmp/selftest-results/stAA-metrics.json > /tmp/selftest-results/stAA.log 2>&1 &", testrunnerCmd),
		"PID_A=$!",
		fmt.Sprintf("%s testscenarios/self-tests/<stBB-dir> [EXTRA_FLAGS] --namespace kueue-optimizer-chamber-stBB --port 164BB --metrics-json-out /tmp/selftest-results/stBB-metrics.json > /tmp/selftest-results/stBB.log 2>&1 &", testrunnerCmd),
		"PID_B=$!",
		`wait "$PID_A" "$PID_B"`,
		"",
		"# Automated single-scenario, A/B pair, or batch-directory verification:",
		"./bin/kueue-optimizer verify self-test --scenario stAA --metrics-json /tmp/selftest-results/stAA-metrics.json --log /tmp/selftest-results/stAA.log",
		"./bin/kueue-optimizer verify self-test-pair --pair stAA:stBB --a-metrics /tmp/selftest-results/stAA-metrics.json --b-metrics /tmp/selftest-results/stBB-metrics.json",
		"./bin/kueue-optimizer verify self-test --results-dir /tmp/selftest-results",
		"",
		"# Sequential execution (each chamber auto-deploys and auto-cleans on exit):",
		fmt.Sprintf("%s testscenarios/self-tests/<stXX-dir> [EXTRA_FLAGS] --namespace kueue-optimizer-chamber-stXX --port 164XX --metrics-json-out /tmp/selftest-results/stXX-metrics.json | tee /tmp/selftest-results/stXX.log", testrunnerCmd),
		"",
		"# Fast offline manifest & timeline check (<1s, no cluster required):",
		fmt.Sprintf("%s testscenarios/self-tests/<stXX-dir> --dry-run", testrunnerCmd),
		"```",
		"",
	}

	lines = append(lines, chamberLengthSectionLines(scenarios)...)

	lines = append(lines,
		"## 3. Anonymization Round-Trip Protocol (`st96`–`st101`)",
		"",
		"Scenarios `st96`–`st101` validate `--scrape-full-anonymization` (and `--scrape-hash-label-keys` / `--scrape-allow-plain-labels` on `st99`–`st101`) using a standard 4-step workflow:",
		"",
		"1. **Chamber A (Scrape)**: Run the scenario with `--scrape-output-dir /tmp/<id>-anon --scrape-full-anonymization --scrape-dictionary-file /tmp/<id>-dict.txt` (plus any scenario-specific flags in `<id>/AGENTS.md`).",
		"2. **Leak & Dictionary Verification**: Run the scenario-specific check snippet in `<id>/AGENTS.md` to confirm zero plaintext leaks, expected allowlisted/hashed keys, and `0600` dictionary permissions.",
		"3. **Chamber B (Replay)**: Validate `/tmp/<id>-anon` with `--dry-run`, replay it in a fresh isolated chamber (`--namespace kueue-optimizer-chamber-<id>-anon --port <portA+100>`), and verify parity with Chamber A across Sections `5.1`–`5.4`.",
		"4. **Cleanup Check**: Confirm zero leftover chambers with `kubectl get ns -l kueue-optimizer.gke.io/chamber=true`.",
		"",
		"## 4. Complete 101-Scenario Pairing Matrix",
		"",
		"Every row uses the deterministic `--namespace kueue-optimizer-chamber-stXX --port $((16400 + XX))` allocation from Section 1 plus any `Extra Flags` listed below:",
		"",
		"| ID | Scenario (`AGENTS.md`) | Extra Flags | Mandatory Pair(s) | Core Cross-Examination Check |",
		"| :--- | :--- | :--- | :--- | :--- |",
	)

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
		extraFlags := "—"
		if sc.CmdFlags != "" {
			extraFlags = fmt.Sprintf("`%s`", escapeMDTableCell(sc.CmdFlags))
		}
		lines = append(lines, fmt.Sprintf(
			"| **%s** | [`%s`](%s/AGENTS.md) | %s | %s | %s |",
			strings.ToUpper(sc.ScenarioID), sc.DirName(), sc.DirName(),
			extraFlags, strings.Join(peerLinks, ", "), escapeMDTableCell(primaryCheck),
		))
	}

	lines = append(lines,
		"",
		"## 5. Zero-Drift Regeneration",
		"",
		"All **507 generated files** under `testscenarios/self-tests/` (`303` JSONL traces, `101` `stXX/AGENTS.md`, `101` `stXX/README.md`, suite `AGENTS.md`, and suite `README.md`) derive from [`internal/scenariogen/selftests/`](../../internal/scenariogen/selftests/) and `pkg/scenarioreadme`. Never hand-edit generated files; after any generator, pairing, or metric-band change run:",
		"",
		"```bash",
		"make self-tests",
		"make self-tests-check",
		"make test",
		"```",
		"",
	)
	return strings.Join(lines, "\n")
}

func generateMasterReadme(scenarios []*ScenarioSpec, byID map[string]*ScenarioSpec, pairings map[string][]scenarioPairing, testrunnerCmd string) string {
	lines := []string{
		"# `kueue-optimizer` Live Self-Test Suite (`testscenarios/self-tests/`)",
		"",
		"> **Auto-generated suite (`make self-tests` / `make self-tests-check`).** See [`AGENTS.md`](AGENTS.md) for chamber isolation rules, parallel/sequential run templates, [chamber-length reliability caveats](AGENTS.md#2-chamber-length-reliability), and zero-drift regeneration. Open each scenario's `AGENTS.md` for detailed mechanics, checkpoints, and failure invariants, and its `README.md` for static trace statistics.",
		"",
		"This directory contains **101 deterministic, closed-form live test scenarios** (`st01`–`st101`) generated from [`internal/scenariogen/selftests/`](../../internal/scenariogen/selftests/) to verify end-to-end correctness of Kueue scheduling/preemption/borrowing/fair-sharing/TAS/`t0`/Deployment/failure replay, live `cluster-scraper` & anonymization round-trips, Prometheus metric scraping (`pkg/metrics/`), and Sections `5.1`–`5.4` aggregations.",
		"",
		"## 1. Suite Design (21 Categories)",
		"",
		"Scenarios `st01`–`st45` & `st61`–`st101` use `4`–`16` simulated KWOK nodes; `st46`–`st60` scale to **`128`–`256` nodes and `1,048`–`1,200` workloads**:",
		"",
		"- **Cat 1 (`st01`–`st05`)**: Baseline saturation (`25%`, `50%` quota-capped, `100%`), multi-pod scaling, and `COMPLETED ONLY + ACTIVE AT END` decomposition.",
		"- **Cat 2 (`st06`–`st10`)**: `StrictFIFO` HoL blocking vs. `BestEffortFIFO` backfill, 4-wave wait staircase, non-preemptive priority ordering, and 7-level TAS cube packing.",
		"- **Cat 3 (`st11`–`st15`)**: Intra-CQ preemption (`Never`, `LowerPriority`, `LowerOrNewerEqualPriority`), 4-tier cascades, and late-preemption badput collapse.",
		"- **Cat 4 (`st16`–`st20`)**: Multi-CQ isolation vs. Cohort `200%` borrowing, Cohort reclaim (`Any` vs. `Never`), and `borrowingLimit` / `lendingLimit` ceilings (`150%`).",
		"- **Cat 5 (`st21`–`st25`)**: Fair-sharing spectrum (`--no-fair-sharing`, `1:1` DRF, `7:1` DRF, 6-CQ geometric `1..32`, and Classical `borrowWithinCohort.maxPriorityThreshold`).",
		"- **Cat 6 (`st26`–`st30`)**: Edge cases — `t0` unmanaged `infra-pods`, CPU/RAM bottleneck inversion, `initContainers` + `spec.overhead`, heterogeneous multi-role `JobSet`, and permanently inadmissible jobs.",
		"- **Cat 7 (`st31`–`st35`)**: `t0` initial workloads — `PodGroup` quota occupancy, hybrid `PodGroup` + `infra-pods`, legacy unlinked/Tier-4 pod synthesis, multi-role `t0`, and infinite `t0` non-inflation.",
		"- **Cat 8 (`st36`–`st40`)**: `t0` preemption & TAS — `Never` vs. `LowerPriority` resubmit, `LowerOrNewerEqualPriority` seniority, `t0` late-preemption badput, and `t0` 7-level TAS occupancy.",
		"- **Cat 9 (`st41`–`st45`)**: `t0` Cohort reclaim (`Any` vs. `Never`), `borrowingLimit`/`lendingLimit` over `t0`, and `1:1` Fair-Sharing preemption over `t0` monopolizers.",
		"- **Cat 10 (`st46`–`st50`)**: Large-scale quota-only (`128`–`160` nodes, `1,056`–`1,160` WLs) — saturation, preemption/resubmit, Cohort reclaim, 4-CQ Fair Sharing, and multi-API + `infra-pods`.",
		"- **Cat 11 (`st51`–`st55`)**: Large-scale TAS (`128`–`256` nodes, `1,056`–`1,200` WLs) — 7-level packing, mixed slices, rack-fragmentation backfill, partial `t0` synthesis, and dual-flavor stress.",
		"- **Cat 12 (`st56`–`st60`)**: Large-scale TAS preemption, Cohort reclaim, 4-CQ Fair Sharing, `borrowingLimit` cap, and hybrid multi-API + `infra-pods` + infinite `Deployment` scraper stress.",
		"- **Cat 13 (`st61`–`st65`)**: Mid-scenario node failures — TAS `NotReady` / `Deleted` hot-swap + scale-up, `0`-spare `FailFast` eviction, dual-node failure, and non-TAS `NoExecute` + preemption.",
		"- **Cat 14 (`st66`–`st70`)**: `waitForPodsReady` timeout scaling (`1x` vs. `5x` `--speedup`, `50%` `--duration` clamp, `recoveryTimeout`, and `blockAdmission`).",
		"- **Cat 15 (`st71`–`st75`)**: Interrupted-workload `PartialExecution` replay (`--interrupted-duration-multiplier`, `trueDurationSeconds` / `--interrupted-duration-override`, `NodeFailure`, `t0` + `ScrapeEnded`, and multi-fault stress).",
		"- **Cat 16 (`st76`–`st80`)**: Declarative Kueue `Configuration` statements (`fairSharing` enabled/disabled/restricted and `admissionFairSharing` enabled/disabled).",
		"- **Cat 17 (`st81`–`st85`)**: `Deployment` `ScaleUp` (headroom vs. quota cap), `ScaleDown -> 0` unblocking batch `Job`s, and salted `templateHash` rolling `Upgrade`.",
		"- **Cat 18 (`st86`–`st90`)**: `Deployment` surge quota deadlock, `Paused`/`Resumed` rollout, `t0` full/partial readiness + preemption self-healing, and delete/re-create lifecycle.",
		"- **Cat 19 (`st91`–`st95`)**: `--hash-names` anonymization vs. plaintext control, `t0` + `infra-pods`, salted `Deployment` upgrade, and 7-level TAS `t0` preemption.",
		"- **Cat 20 (`st96`–`st98`)**: `--full-anonymization` + `--dictionary-file` round-trips (multi-NS Cohort reclaim, dual-flavor TAS `t0` + `infra-pods`, and `namespaceSelector` + `Deployment` upgrade).",
		"- **Cat 21 (`st99`–`st101`)**: `--hash-all-labels` / `--allow-plain-labels` / `--hash-label-keys` round-trips (HNC exact vs. subdomain + selectors/taints, custom TAS `Topology` keys, and `nodeAffinity` `Gt`/`Lt` fail-fast).",
		"",
		"## 2. Master Overview Matrix (`st01`–`st101`)",
		"",
		"Each scenario `stXX` uses `--namespace kueue-optimizer-chamber-stXX --port $((16400 + XX))` (see [`AGENTS.md`](AGENTS.md#1-chamber-isolation--run-protocol); scenarios with short-chamber caveats are listed in [`AGENTS.md#2-chamber-length-reliability`](AGENTS.md#2-chamber-length-reliability)):",
		"",
		"| ID | Scenario (`README` / `AGENTS`) | Extra Flags | Paired With | Sec `5.1` Quota Util | Sec `5.2` Wait Time | Sec `5.3` Evictions | Sec `5.4` Effective Sat |",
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
		extraFlags := "—"
		if sc.CmdFlags != "" {
			extraFlags = fmt.Sprintf("`%s`", escapeMDTableCell(sc.CmdFlags))
		}
		lines = append(lines, fmt.Sprintf(
			"| **%s** | [`%s`](%s/README.md) ([`AGENTS`](%s/AGENTS.md)) | %s | %s | %s | %s | %s | %s |",
			strings.ToUpper(sc.ScenarioID), sc.DirName(), sc.DirName(), sc.DirName(),
			extraFlags, strings.Join(peerParts, ", "),
			escapeMDTableCell(sc.Sec51Target), escapeMDTableCell(sc.Sec52Target),
			escapeMDTableCell(sc.Sec53Target), escapeMDTableCell(sc.Sec54Target),
		))
	}

	lines = append(lines,
		"",
		"## 3. Quick Commands & Scope",
		"",
		"```bash",
		"# Regenerate and drift-check all 101 scenarios, AGENTS.md guides, and README.md summaries:",
		"make self-tests && make self-tests-check",
		"",
		"# Offline dry-run structural validation of all 101 scenarios (<10s, no cluster needed):",
		"for d in testscenarios/self-tests/st*/; do",
		fmt.Sprintf(`  %s "$d" --dry-run > /dev/null || exit 1`, testrunnerCmd),
		"done",
		"```",
		"",
		"**Scope boundaries:** KWOK simulates pod lifecycle via timer annotations rather than real accelerator execution; `st01`–`st60` use static `t0` nodes while `st61`–`st75` replay deterministic node events without autoscaler loops; in-place vertical pod resizing is not exercised; MultiKueue multi-cluster federations live in [`../self-test-multikueue/`](../self-test-multikueue/README.md).",
		"",
	)
	return strings.Join(lines, "\n")
}
