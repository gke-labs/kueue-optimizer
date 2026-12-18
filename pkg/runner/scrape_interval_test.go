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

package runner

import (
	"math"
	"testing"
)

func TestPlannedActiveRawSpanSecAndReplaySeconds(t *testing.T) {
	bEmpty := &ScenarioBundle{T0Epoch: 1000, EffectiveStartEpoch: 1000, TEndEpoch: 1000}
	if got := PlannedActiveRawSpanSec(bEmpty, 10.0); got != 0 {
		t.Fatalf("empty bundle expected 0, got %v", got)
	}

	bFiniteT0Only := &ScenarioBundle{
		T0Epoch:             1000,
		EffectiveStartEpoch: 1000,
		TEndEpoch:           1000,
		InitialWorkloads: []InitialWorkloadPodGroup{
			{
				WorkloadName: "t0pg-1",
				Pods: []InitialPodSpec{
					{Name: "p1", RemainingDurationSec: 5.0, IsInfinite: false},
					{Name: "p2", RemainingDurationSec: 9999.0, IsInfinite: true},
				},
			},
		},
	}
	// 5.0s compressed * 10x speedup = 50s raw span -> 5.0s replay
	if got := PlannedActiveRawSpanSec(bFiniteT0Only, 10.0); math.Abs(got-50.0) > 1e-6 {
		t.Fatalf("finite t0-only raw span expected 50.0, got %v", got)
	}
	if got := PlannedReplaySeconds(bFiniteT0Only, 10.0, nil); math.Abs(got-5.0) > 1e-6 {
		t.Fatalf("finite t0-only replay seconds expected 5.0, got %v", got)
	}

	capSec := 2.0
	if got := PlannedReplaySeconds(bFiniteT0Only, 10.0, &capSec); math.Abs(got-2.0) > 1e-6 {
		t.Fatalf("capped replay seconds expected 2.0, got %v", got)
	}

	bSched := &ScenarioBundle{
		T0Epoch:             1000,
		EffectiveStartEpoch: 1000,
		TEndEpoch:           1100,
		ScheduledWorkflows: []ScheduledWorkflow{
			{RawOffsetSec: 20, ExecutionDurationSec: 180},
		},
	}
	if got := PlannedMultiKueueReplaySeconds([]*ScenarioBundle{bEmpty, bSched}, 10.0, nil); math.Abs(got-20.0) > 1e-6 {
		t.Fatalf("multikueue planned replay seconds expected 20.0, got %v", got)
	}
}

func TestScrapeIntervalExplicitlySetAndDefault(t *testing.T) {
	if ScrapeIntervalExplicitlySet([]string{"testrunner", "--speedup", "10"}, map[string]string{}) {
		t.Fatalf("expected false when unset")
	}
	if !ScrapeIntervalExplicitlySet([]string{"testrunner", "--scrape-interval", "5s"}, map[string]string{}) {
		t.Fatalf("expected true for --scrape-interval 5s")
	}
	if !ScrapeIntervalExplicitlySet([]string{"testrunner", "--scrape-interval=3s"}, map[string]string{}) {
		t.Fatalf("expected true for --scrape-interval=3s")
	}
	// Must stop scanning at `--`
	if ScrapeIntervalExplicitlySet([]string{"testrunner", "--", "--scrape-interval=3s"}, map[string]string{}) {
		t.Fatalf("expected false when --scrape-interval appears after --")
	}
	if !ScrapeIntervalExplicitlySet([]string{"testrunner"}, map[string]string{"PROMETHEUS_SCRAPE_INTERVAL": "4s"}) {
		t.Fatalf("expected true when PROMETHEUS_SCRAPE_INTERVAL env is non-empty")
	}
	if ScrapeIntervalExplicitlySet([]string{"testrunner"}, map[string]string{"PROMETHEUS_SCRAPE_INTERVAL": "   "}) {
		t.Fatalf("expected false when PROMETHEUS_SCRAPE_INTERVAL is whitespace-only")
	}

	if got := DefaultScrapeInterval(120.0, "5s"); got != ShortRunScrapeInterval {
		t.Fatalf("<=120s expected %q, got %q", ShortRunScrapeInterval, got)
	}
	if got := DefaultScrapeInterval(120.1, "5s"); got != "5s" {
		t.Fatalf(">120s expected fallback '5s', got %q", got)
	}
	if got := DefaultScrapeInterval(0.0, "5s"); got != "5s" {
		t.Fatalf("0s planned expected fallback '5s', got %q", got)
	}
}
