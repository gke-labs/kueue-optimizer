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

// chamberLengthCauses explains fixed wall-clock overheads that affect short chambers.
var chamberLengthCauses = map[string]string{
	"wave": "each admission wave costs about `2s` of fixed control-plane latency (pod completion -> `Job` -> " +
		"`JobSet` -> Kueue quota release -> next admission -> pod start), which is a larger share of a short run",
	"scrape": "`Section 5.1` repeats the last Prometheus sample between two scrapes; the documented command scrapes " +
		"every `2s`, so the first one or two samples of the run (`2s`-`4s`, taken before Kueue has published " +
		"the first admissions) are counted as empty, and a state that lasts less than `2s` may not be sampled " +
		"at all",
	"backoff": "the Kubernetes `Job` controller waits a fixed `10s` before it replaces a failed pod (`20s` after a " +
		"second failure), and that delay is not compressed by `--speedup`",
	"load": "with about `1,000` workloads the control plane needs several seconds per admission wave, and that " +
		"time also varies with how busy the host cluster is",
}

// chamberLengthCauseLabels maps cause keys to short table labels for suite overviews.
var chamberLengthCauseLabels = map[string]string{
	"wave":    "admission-wave latency",
	"scrape":  "Prometheus sampling",
	"backoff": "`Job` pod-failure back-off",
	"load":    "control-plane load",
}

// shortChamberFindings records live-validated scenarios that need longer chambers for some sections.
var shortChamberFindings = map[string]shortChamberFinding{
	"st01": {
		ShortWall:   "45s",
		LongerWall:  "85s",
		LongerFlags: "--speedup 0.5",
		Causes:      []string{"wave"},
		Findings:    []findingRow{{"5.4", "45.5%", "47.6%"}},
	},
	"st08": {
		ShortWall:   "55s",
		LongerWall:  "105s",
		LongerFlags: "--speedup 0.5",
		Causes:      []string{"wave"},
		Findings: []findingRow{
			{"5.2", "AVG 21.7s", "AVG 19.8s"},
			{"5.4", "85.0%", "91.8%"},
		},
	},
	"st09": {
		ShortWall:   "60s",
		LongerWall:  "110s",
		LongerFlags: "--speedup 0.5",
		Causes:      []string{"wave"},
		Findings:    []findingRow{{"5.4", "85.8%", "92.2%"}},
	},
	"st11": {
		ShortWall:   "55s",
		LongerWall:  "105s",
		LongerFlags: "--speedup 0.5",
		Causes:      []string{"wave"},
		Findings:    []findingRow{{"5.4", "73.5%", "77.0%"}},
	},
	"st16": {
		ShortWall:   "45s",
		LongerWall:  "85s",
		LongerFlags: "--speedup 0.5",
		Causes:      []string{"wave"},
		Findings:    []findingRow{{"5.4", "45.5%", "47.4%"}},
	},
	"st19": {
		ShortWall:   "55s",
		LongerWall:  "105s",
		LongerFlags: "--speedup 0.5",
		Causes:      []string{"wave"},
		Findings:    []findingRow{{"5.4", "74.1%", "77.0%"}},
	},
	"st20": {
		ShortWall:   "50s",
		LongerWall:  "90s",
		LongerFlags: "--speedup 0.5",
		Causes:      []string{"wave"},
		Findings:    []findingRow{{"5.4", "45.7%", "47.6%"}},
	},
	"st21": {
		ShortWall:   "50s",
		LongerWall:  "95s",
		LongerFlags: "--speedup 0.5",
		Causes:      []string{"wave"},
		Findings:    []findingRow{{"5.4", "73.3%", "76.9%"}},
	},
	"st22": {
		ShortWall:   "55s",
		LongerWall:  "100s",
		LongerFlags: "--speedup 0.5",
		Causes:      []string{"wave"},
		Findings:    []findingRow{{"5.4", "87.4%", "93.9%"}},
	},
	"st23": {
		ShortWall:   "55s",
		LongerWall:  "105s",
		LongerFlags: "--speedup 0.5",
		Causes:      []string{"wave"},
		Findings:    []findingRow{{"5.4", "73.4%", "78.0%"}},
	},
	"st24": {
		ShortWall:   "50s",
		LongerWall:  "95s",
		LongerFlags: "--speedup 0.5",
		Causes:      []string{"wave"},
		Findings:    []findingRow{{"5.4", "65.3%", "70.0%"}},
	},
	"st25": {
		ShortWall:   "60s",
		LongerWall:  "115s",
		LongerFlags: "--no-fair-sharing --speedup 0.5",
		Causes:      []string{"wave"},
		Findings:    []findingRow{{"5.2", "AVG p-vip 1.4s, p-high 19.3s", "AVG p-vip 0.7s, p-high 17.7s"}},
	},
	"st32": {
		ShortWall:   "30s",
		LongerWall:  "60s",
		LongerFlags: "--speedup 0.5",
		Causes:      []string{"wave"},
		Findings:    []findingRow{{"5.4", "87.1%", "91.3%"}},
	},
	"st41": {
		ShortWall:   "55s",
		LongerWall:  "105s",
		LongerFlags: "--no-skip-initial-offset --speedup 0.5",
		Causes:      []string{"wave"},
		Findings:    []findingRow{{"5.4", "67.2%", "69.5%"}},
	},
	"st46": {
		ShortWall:   "60s",
		LongerWall:  "105s",
		LongerFlags: "--no-skip-initial-offset --speedup 0.5",
		Causes:      []string{"load"},
		Findings:    []findingRow{{"5.4", "62.8%", "73.6%"}},
	},
	"st51": {
		ShortWall:   "70s",
		LongerWall:  "115s",
		LongerFlags: "--no-skip-initial-offset --speedup 0.5",
		Causes:      []string{"load"},
		Findings:    []findingRow{{"5.4", "61.6%", "71.8%"}},
	},
	"st52": {
		ShortWall:   "70s",
		LongerWall:  "105s",
		LongerFlags: "--no-skip-initial-offset --speedup 0.5",
		Causes:      []string{"load"},
		Findings:    []findingRow{{"5.4", "49.2%", "69.2%"}},
	},
	"st53": {
		ShortWall:   "70s",
		LongerWall:  "11 min",
		LongerFlags: "--no-skip-initial-offset --speedup 0.08",
		Causes:      []string{"load"},
		Findings:    []findingRow{{"5.4", "53.5%", "72.1%"}},
	},
	"st54": {
		ShortWall:   "60s",
		LongerWall:  "90s",
		LongerFlags: "--no-skip-initial-offset --speedup 0.5",
		Causes:      []string{"load"},
		Findings:    []findingRow{{"5.4", "56.3%", "73.6%"}},
	},
	"st55": {
		ShortWall:   "50s",
		LongerWall:  "75s",
		LongerFlags: "--no-skip-initial-offset --speedup 0.5",
		Causes:      []string{"load"},
		Findings:    []findingRow{{"5.4", "47.2%", "66.6%"}},
	},
	"st61": {
		ShortWall:   "35s",
		LongerWall:  "3 min",
		LongerFlags: "--speedup 0.125 --scrape-interval 2s",
		Causes:      []string{"backoff"},
		Findings: []findingRow{
			{"5.1", "AVG 43.1%", "AVG 55.6%"},
			{"5.4", "34.3%", "50.9%"},
		},
	},
	"st62": {
		ShortWall:   "45s",
		LongerWall:  "4 min",
		LongerFlags: "--speedup 0.125 --scrape-interval 2s",
		Causes:      []string{"backoff"},
		Findings: []findingRow{
			{"5.1", "AVG 70.0%", "AVG 75.2%"},
			{"5.4", "46.7%", "67.9%"},
		},
	},
	"st63": {
		ShortWall:   "35s",
		LongerWall:  "4 min",
		LongerFlags: "--speedup 0.125",
		Causes:      []string{"backoff"},
		Findings: []findingRow{
			{"5.2", "AVG 2.8s", "AVG 2.4s"},
			{"5.4", "42.5%", "50.7%"},
		},
	},
	"st64": {
		ShortWall:   "30s",
		LongerWall:  "3 min",
		LongerFlags: "--speedup 0.125",
		Causes:      []string{"backoff"},
		Findings:    []findingRow{{"5.4", "21.7%", "27.3%"}},
		CountsNote: "> Workload completion counts (`1/1`) did not depend on the chamber length in validation. " +
			"Note on `Section 5.3`: slowing `st64` to `--speedup 0.125` stretches the `4s` gap between the " +
			"`st-node-00` and `st-node-01` failures to `32s >> 10s` `Job` pod-failure back-off, so the first " +
			"hot-swap completes before the second fault arrives and the longer run takes the `0`-eviction path " +
			"(within the documented `0–1 evictions` range).",
	},
	"st65": {
		ShortWall:   "35s",
		LongerWall:  "13 min",
		LongerFlags: "--speedup 0.04",
		Causes:      []string{"backoff"},
		Findings:    []findingRow{{"5.4", "48.7%", "54.4%"}},
	},
	"st68": {
		ShortWall:   "20s",
		LongerWall:  "40s",
		LongerFlags: "--duration 48s --wait-for-pods-ready-timeout 10m --wait-for-pods-ready-backoff-limit 0 --speedup 0.5",
		Causes:      []string{"scrape"},
		Findings:    []findingRow{{"5.1", "AVG 81.0%", "AVG 100.0%"}},
	},
	"st70": {
		ShortWall:   "20s",
		LongerWall:  "12 min",
		LongerFlags: "--wait-for-pods-ready-timeout 25s --wait-for-pods-ready-block-admission --speedup 0.025",
		Causes:      []string{"wave"},
		Findings:    []findingRow{{"5.4", "34.1%", "41.4%"}},
	},
}
