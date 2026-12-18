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
	"os"
	"strings"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// Auto-selection constants for Prometheus scrape interval on short replays.
const (
	ShortRunMaxPlannedSec  = 120.0
	ShortRunScrapeInterval = "2s"
	ScrapeIntervalFlag     = "--scrape-interval"
	ScrapeIntervalEnv      = "PROMETHEUS_SCRAPE_INTERVAL"
)

// PlannedActiveRawSpanSec computes raw trace seconds from replay start to the last recorded event
// or workload / finite t0 pod completion.
func PlannedActiveRawSpanSec(bundle *ScenarioBundle, speedup float64) float64 {
	if bundle == nil {
		return 0
	}
	best := max(0.0, bundle.TEndEpoch-bundle.EffectiveStartEpoch)
	if bundle.ExecIndex != nil && bundle.ExecIndex.LastEventEpoch != nil {
		best = max(best, max(0.0, *bundle.ExecIndex.LastEventEpoch-bundle.EffectiveStartEpoch))
	}
	for _, w := range bundle.ScheduledWorkflows {
		dur := max(0.0, w.ExecutionDurationSec)
		if w.ObjectKind == "Deployment" {
			dur = 0
		}
		best = max(best, max(0.0, w.RawOffsetSec+dur))
	}
	for _, ev := range bundle.ScheduledInfraEvents {
		best = max(best, max(0.0, ev.RawOffsetSec))
	}
	for _, ev := range bundle.ScheduledWorkflowUpdates {
		best = max(best, max(0.0, ev.RawOffsetSec))
	}
	for _, ev := range bundle.ScheduledWorkflowDeletions {
		best = max(best, max(0.0, ev.RawOffsetSec))
	}
	effSpeedup := max(1e-6, speedup)
	if speedup == 0 {
		effSpeedup = 1.0
	}
	for _, pod := range bundle.InitialPods {
		if !pod.IsInfinite {
			best = max(best, max(0.0, pod.RemainingDurationSec)*effSpeedup)
		}
	}
	for _, iwl := range bundle.InitialWorkloads {
		for _, pod := range iwl.Pods {
			if !pod.IsInfinite {
				best = max(best, max(0.0, pod.RemainingDurationSec)*effSpeedup)
			}
		}
	}
	return best
}

func clampPlannedReplaySeconds(rawSpanSec, speedup float64, maxRunSeconds *float64) float64 {
	effSpeedup := max(1e-6, speedup)
	planned := max(0.0, rawSpanSec) / effSpeedup
	if maxRunSeconds != nil && *maxRunSeconds > 0 {
		if planned > 0 {
			planned = min(planned, *maxRunSeconds)
		} else {
			planned = *maxRunSeconds
		}
	}
	return planned
}

// PlannedReplaySeconds returns the planned wall-clock length of a single-cluster replay.
func PlannedReplaySeconds(bundle *ScenarioBundle, speedup float64, maxRunSeconds *float64) float64 {
	return clampPlannedReplaySeconds(PlannedActiveRawSpanSec(bundle, speedup), speedup, maxRunSeconds)
}

// PlannedMultiKueueReplaySeconds returns the planned wall-clock length across management and worker bundles.
func PlannedMultiKueueReplaySeconds(bundles []*ScenarioBundle, speedup float64, maxRunSeconds *float64) float64 {
	rawSpan := 0.0
	for _, b := range bundles {
		rawSpan = max(rawSpan, PlannedActiveRawSpanSec(b, speedup))
	}
	return clampPlannedReplaySeconds(rawSpan, speedup, maxRunSeconds)
}

// ScrapeIntervalExplicitlySet returns true when the caller chose a scrape interval via CLI flag
// (before "--") or the PROMETHEUS_SCRAPE_INTERVAL environment variable.
func ScrapeIntervalExplicitlySet(argv []string, environ map[string]string) bool {
	if environ == nil {
		if strings.TrimSpace(os.Getenv(ScrapeIntervalEnv)) != "" {
			return true
		}
	} else if strings.TrimSpace(environ[ScrapeIntervalEnv]) != "" {
		return true
	}
	for _, a := range argv {
		if a == "--" {
			break
		}
		if a == ScrapeIntervalFlag || strings.HasPrefix(a, ScrapeIntervalFlag+"=") {
			return true
		}
	}
	return false
}

// DefaultScrapeInterval returns "2s" for planned runs in (0, 120s], else normalized chamberDefault.
func DefaultScrapeInterval(plannedReplaySec float64, chamberDefault string) string {
	if plannedReplaySec > 0.0 && plannedReplaySec <= ShortRunMaxPlannedSec {
		return ShortRunScrapeInterval
	}
	return schema.NormalizeScrapeInterval(chamberDefault)
}
