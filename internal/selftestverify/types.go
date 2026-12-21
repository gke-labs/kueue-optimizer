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

// Package selftestverify provides deterministic, machine-checkable verification
// expectations for all 131 self-test scenarios (st01-st101 single-cluster and
// mk01-mk30 MultiKueue) plus controlled A/B paired cross-examination checks.
package selftestverify

import "fmt"

// FloatRange defines optional inclusive [Min, Max] bounds for a float64 metric.
type FloatRange struct {
	Min *float64
	Max *float64
}

// AtLeast returns a FloatRange with an inclusive lower bound.
func AtLeast(v float64) *FloatRange { return &FloatRange{Min: &v} }

// AtMost returns a FloatRange with an inclusive upper bound.
func AtMost(v float64) *FloatRange { return &FloatRange{Max: &v} }

// Between returns a FloatRange with inclusive [lo, hi] bounds.
func Between(lo, hi float64) *FloatRange { return &FloatRange{Min: &lo, Max: &hi} }

func (r *FloatRange) check(val float64, lowerSlack float64) (bool, string) {
	if r == nil {
		return true, ""
	}
	if r.Min != nil {
		minVal := *r.Min - lowerSlack
		if val < minVal {
			return false, fmt.Sprintf("got %.2f, want >= %.2f", val, minVal)
		}
	}
	if r.Max != nil && val > *r.Max {
		return false, fmt.Sprintf("got %.2f, want <= %.2f", val, *r.Max)
	}
	return true, ""
}

// IntRange defines optional inclusive [Min, Max] bounds for an integer counter.
type IntRange struct {
	Min *int
	Max *int
}

// IntEq returns an IntRange requiring exact equality.
func IntEq(v int) *IntRange { return &IntRange{Min: &v, Max: &v} }

// IntAtLeast returns an IntRange with an inclusive lower bound.
func IntAtLeast(v int) *IntRange { return &IntRange{Min: &v} }

// IntAtMost returns an IntRange with an inclusive upper bound.
func IntAtMost(v int) *IntRange { return &IntRange{Max: &v} }

// IntBetween returns an IntRange with inclusive [lo, hi] bounds.
func IntBetween(lo, hi int) *IntRange { return &IntRange{Min: &lo, Max: &hi} }

func (r *IntRange) check(val int) (bool, string) {
	if r == nil {
		return true, ""
	}
	if r.Min != nil && val < *r.Min {
		return false, fmt.Sprintf("got %d, want >= %d", val, *r.Min)
	}
	if r.Max != nil && val > *r.Max {
		return false, fmt.Sprintf("got %d, want <= %d", val, *r.Max)
	}
	return true, ""
}

// QuotaCheck validates one row of Section 5.1 (quotaRows).
type QuotaCheck struct {
	// Entity matches quotaRows[i][0] exactly (e.g. "ClusterQueue Quotas (All)",
	// "ClusterQueue: cq-alpha", "Cohort: cohort-main"). Empty defaults to
	// "ClusterQueue Quotas (All)".
	Entity string
	// Resource matches quotaRows[i][1] (defaults to "google.com/tpu").
	Resource string
	P50      *FloatRange
	P90      *FloatRange
	P99      *FloatRange
	Avg      *FloatRange
	Max      *FloatRange
}

// WaitCheck validates admission wait times for a priority class (or "ALL").
type WaitCheck struct {
	// Priority matches priority name (e.g. "ALL", "p-high", "<default>").
	Priority   string
	P50Sec     *FloatRange
	P90Sec     *FloatRange
	AvgSec     *FloatRange
	Admissions *IntRange
}

// WaitOrderCheck asserts that FasterPriority has strictly lower AVG wait than SlowerPriority.
type WaitOrderCheck struct {
	FasterPriority string
	SlowerPriority string
	MinMarginSec   float64
}

// EvictionCheck validates Section 5.3 eviction and preemption counters.
type EvictionCheck struct {
	Total               *IntRange
	Unique              *IntRange
	Reclaims            *IntRange
	InClusterQueue      *IntRange
	FairSharing         *IntRange
	RequiredReasons     []string
	ForbiddenReasons    []string
	ForbiddenPriorities []string
}

// SaturationCheck validates one resource row of Section 5.4 / Fleet Section 5.
type SaturationCheck struct {
	Resource      string // defaults to "google.com/tpu"
	EffectiveSat  *FloatRange
	CompletedOnly *FloatRange
	ActiveAtEnd   *FloatRange
	FullDurSat    *FloatRange
}

// WorkloadCountCheck validates Qualifying/Excluded/Unadmitted/InitialInfraPods counts.
type WorkloadCountCheck struct {
	Completed        *IntRange
	ActiveAtEnd      *IntRange
	Excluded         *IntRange
	Unadmitted       *IntRange
	InitialInfraPods *IntRange
}

// ScrapeExpectation validates optional --scrape-dir and --dict-file outputs.
type ScrapeExpectation struct {
	MinNodes            int
	MinFullExec         int
	RequireTopology     bool
	ForbiddenTokens     []string
	RequiredSubstrings  []string
	RequiredDictTokens  []string
	ForbiddenDictTokens []string
	DictMode0600        bool
	RequireReadme       bool
}

// SingleClusterExpectation defines automated checks for one st01-st101 scenario.
type SingleClusterExpectation struct {
	ID                   string
	Description          string
	AllowWarnings        bool
	AllowFailedPods      bool
	ShortChamberSlackPct float64 // extra downward tolerance on Sat/Quota lower bounds unless --strict-long-chamber
	Quota                []QuotaCheck
	Waits                []WaitCheck
	WaitOrders           []WaitOrderCheck
	Evictions            *EvictionCheck
	Saturation           []SaturationCheck
	Workloads            *WorkloadCountCheck
	LogMustContain       []string
	LogMustNotContain    []string
	Scrape               *ScrapeExpectation
}

// WorkerCheck validates one worker entry in MultiKueue DispatchSummary / PerWorkerEvictions.
type WorkerCheck struct {
	Name     string
	Offline  *bool
	Admitted *IntRange
	Finished *IntRange
	Evicted  *IntRange
}

// WorkerGroupCheck validates the sum of admitted/finished counts across a group of workers (e.g. pool isolation).
type WorkerGroupCheck struct {
	Label    string
	Workers  []string
	Finished *IntRange
	Admitted *IntRange
}

// MultiKueueExpectation defines automated checks for one mk01-mk30 scenario.
type MultiKueueExpectation struct {
	ID                      string
	Description             string
	WorkerCount             int
	TotalNodes              int
	JobSetCount             *IntRange
	AllowCollectionWarnings bool
	TotalFinished           *IntRange
	TotalManagerAdmitted    *IntRange
	MinWorkerAdmitted       *IntRange
	WorkerEvictions         *IntRange
	WorkerEvictionDetail    *EvictionCheck
	ManagerEvictions        *IntRange
	ManagerEvictionDetail   *EvictionCheck
	Workers                 []WorkerCheck
	WorkerGroups            []WorkerGroupCheck
	FleetSaturation         []SaturationCheck
	ManagerWaits            []WaitCheck
	ManagerWaitOrders       []WaitOrderCheck
	LogMustContain          []string
	LogMustNotContain       []string
}

// PairDeltaCheck compares a numeric metric between scenario A and scenario B.
type PairDeltaCheck struct {
	Kind     string // "sat_eff_b_minus_a", "sat_eff_ratio_b_over_a", "sat_eff_parity", "evictions_b_minus_a", "mgr_evictions_b_minus_a", "worker_evictions_b_minus_a", "wait_avg_a_minus_b", "wait_p50_a_minus_b", "quota_max_b_minus_a"
	Resource string // optional, defaults to "google.com/tpu"
	Entity   string // optional, for quota checks
	Priority string // optional, for wait checks ("ALL" default)
	Range    *FloatRange
	Desc     string
}

// PairExpectation defines automated cross-examination checks for a paired A/B scenario couple.
type PairExpectation struct {
	ID           string // canonical "<idA>:<idB>"
	ScenarioA    string
	ScenarioB    string
	IsMultiKueue bool
	Description  string
	Deltas       []PairDeltaCheck
}

// VerifyInputOptions provides file paths and runtime context for verifying one scenario run.
type VerifyInputOptions struct {
	MetricsJSONPath   string
	LogPath           string
	ScrapeDir         string
	DictFile          string
	Speedup           float64 // >0 scales wait expectations by 1/Speedup (default 1.0)
	StrictLongChamber bool
}

// VerifyResult records all checks evaluated and any failures found.
type VerifyResult struct {
	Target   string
	Passed   int
	Failures []string
	Notes    []string
}

// OK reports whether all checks passed.
func (r *VerifyResult) OK() bool {
	return r != nil && len(r.Failures) == 0
}

func (r *VerifyResult) record(ok bool, desc, detail string) {
	if ok {
		r.Passed++
		return
	}
	r.Failures = append(r.Failures, fmt.Sprintf("%s: %s", desc, detail))
}
