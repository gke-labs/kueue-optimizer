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

// Package scenarioreadme implements scenario trace analysis, ASCII histograms,
// chamber-length warning extraction, and Markdown README.md generation for
// kueue-optimizer test scenarios.
package scenarioreadme

import (
	"cmp"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

const (
	// DefaultSixHourSec is the 6-hour reference window (21,600s) used in saturation tables.
	DefaultSixHourSec = 21600.0
	// MaxK8sNameLen mirrors schema.MaxK8sNameLen (< 63 chars).
	MaxK8sNameLen = schema.MaxK8sNameLen

	// ChamberLengthWarningBegin marks the start of an AGENTS.md chamber-length warning block.
	ChamberLengthWarningBegin = schema.ChamberLengthWarningBegin
	// ChamberLengthWarningEnd marks the end of an AGENTS.md chamber-length warning block.
	ChamberLengthWarningEnd = schema.ChamberLengthWarningEnd

	// DefaultGeneratorRef is the default generator reference rendered in README headers.
	DefaultGeneratorRef = "cmd/kueue-optimizer"
	// DefaultTestrunnerCmd is the default testrunner command rendered in Section 7.0 bash blocks.
	DefaultTestrunnerCmd = "./bin/kueue-optimizer testrunner"
	// DefaultTestrunnerLabel is the default testrunner label rendered in Section 5.0 / 7.0 headings.
	DefaultTestrunnerLabel = "kueue-optimizer testrunner"
)

// UniqueNodeLabelKeys contains per-node unique label keys excluded when fingerprinting node groups.
var UniqueNodeLabelKeys = map[string]bool{
	"kubernetes.io/hostname":                 true,
	"topology.kubernetes.io/zone":            true,
	"failure-domain.beta.kubernetes.io/zone": true,
}

// UniqueNodeLabelSubstrings contains case-insensitive label key substrings excluded from node grouping.
var UniqueNodeLabelSubstrings = []string{
	"partition-",
	"topology-block",
	"rack",
	"island",
	"cube",
	"host-id",
	"node-id",
	"pod-network",
	"switch",
	"subblock",
	"rail",
	"spine",
	"leaf",
	"tor-",
}

// CommonTopologyLabelCandidates lists well-known placement/topology node labels surfaced in Section 3.
var CommonTopologyLabelCandidates = []string{
	"cloud.google.com/gce-topology-block",
	"cloud.google.com/gce-topology-subblock",
	"cloud.google.com/gce-topology-host",
	"cloud.google.com/gke-tpu-partition-4x4x4-id",
	"cloud.google.com/gke-tpu-partition-2x4x4-id",
	"cloud.google.com/gke-tpu-partition-2x2x4-id",
	"cloud.google.com/gke-tpu-partition-2x2x2-id",
	"cloud.google.com/gke-tpu-partition-2x2x1-id",
	"topology.kubernetes.io/region",
	"topology.kubernetes.io/zone",
	"kubernetes.io/hostname",
}

func cmpNamespaceNameKey(a, b schema.NamespaceNameKey) int {
	return cmp.Or(cmp.Compare(a.Namespace, b.Namespace), cmp.Compare(a.Name, b.Name))
}

func firstNonEmpty(vals ...any) string {
	for _, v := range vals {
		if s := schema.AnyToString(v); s != "" {
			return s
		}
	}
	return ""
}

func mapStringOr(m map[string]any, key, def string) string {
	if s := schema.AnyToString(m[key]); s != "" {
		return s
	}
	return def
}

func parseEpoch(v any) *float64 {
	s := schema.AsString(v)
	if s == "" {
		return nil
	}
	ep, ok, err := schema.ParseRFC3339Epoch(s, false)
	if err != nil || !ok {
		return nil
	}
	return &ep
}

// PostT0NodeEvent records a Node infra event occurring after the initial t0 window.
type PostT0NodeEvent struct {
	EventType string
	Name      string
	Epoch     *float64
}

// DeploymentUpdateEvent records a non-StateTransition Update event for a surviving managed Deployment.
type DeploymentUpdateEvent struct {
	Namespace    string
	Name         string
	Epoch        *float64
	UpdateTypes  []string
	PrevReplicas *int
	NewReplicas  *int
}

// ParsedWorkload represents a deduplicated workflow incarnation extracted from workflows.json.
type ParsedWorkload struct {
	Name                   string
	Namespace              string
	Kind                   string
	WorkloadState          string // "NotAdmitted" | "Admitted"
	ArrivalEpoch           float64
	LocalQueue             string
	PriorityClass          string
	PriorityValue          int
	PriorityKind           string // "WPC" | "PriorityClass" | ""
	PriorityExplicit       bool
	TotalPods              int
	TotalRequests          map[string]float64
	PerPodRequests         map[string]float64
	DurationSec            float64
	FoundDuration          bool
	Annotations            map[string]any
	Labels                 map[string]any
	ReadyReplicas          *int
	DesiredReplicas        *int
	IncarnationIndex       int
	PodSetShapes           []schema.PodSetShape
	CreationEpoch          *float64
	DeletedEpoch           *float64
	ExecInfo               *schema.WorkloadExecutionInfo
	HasKueueSignal         bool
	PGTotalCount           *int
	ExplicitAnnDurationSec *float64
	PeakReplicas           *int
}

// TargetWindowPlan holds recommended speedup/duration settings for 100% saturation over a target window.
type TargetWindowPlan struct {
	TargetSec       float64
	TargetLabel     string
	T100Sec         float64
	Speedup         float64
	SpeedupStr      string
	CompArrivalSec  float64
	RecDurationFlag string
	Note            string
}

// AnalyzeOptions configures optional path resolution during AnalyzeScenarioWithOptions.
type AnalyzeOptions struct {
	RepoRoot string
}

// RenderOptions configures README rendering attribution, replay commands, and optional warnings.
type RenderOptions struct {
	RepoRoot             string
	GeneratorRef         string
	TestrunnerCmd        string
	TestrunnerLabel      string
	ChamberLengthWarning string
	CommandRewrite       func(content, scenarioDir, relDir string) string
}

// RunOptions configures the batch/single-scenario CLI runner.
type RunOptions struct {
	Scenarios          []string
	All                bool
	Root               string
	Filename           string
	Output             string
	Check              bool
	RepoRoot           string
	GeneratorRef       string
	TestrunnerCmd      string
	TestrunnerLabel    string
	RegenCommandPrefix []string
	CommandRewrite     func(content, scenarioDir, relDir string) string
}

// ScenarioAnalysis holds the structured analysis of a scenario directory used to render README.md.
type ScenarioAnalysis struct {
	ScenarioDir         string
	RelDir              string
	ScenarioTitle       string
	InfraEventsCount    int
	WorkflowEventsCount int
	ExecIndex           *schema.ExecutionTimeIndex

	NodesByName        map[string]map[string]any
	NodeOrder          []string
	TopologiesByName   map[string]map[string]any
	FlavorsByName      map[string]map[string]any
	WPCByName          map[string]map[string]any
	K8sPCByName        map[string]map[string]any
	CohortsByName      map[string]map[string]any
	CQsByName          map[string]map[string]any
	LQsByKey           map[schema.NamespaceNameKey]map[string]any
	NamespacesByName   map[string]map[string]any
	KueueConfiguration map[string]any

	AllNodes             []map[string]any
	TotalNodeCount       int
	LabelValSets         map[string]map[string]bool
	NonUniqueLabelKeys   map[string]bool
	NodeGroups           [][]map[string]any
	ClusterCap           map[string]float64
	ClusterAlloc         map[string]float64
	AccelResources       []string
	PrimaryAccelResource string
	OrderedResKeys       []string

	PriorityValueByName map[string]int
	WPCValueByName      map[string]int
	K8sPCValueByName    map[string]int
	AdmittedAtStartWFs  []*ParsedWorkload
	UnadmittedWFs       []*ParsedWorkload
	T0Epoch             *float64
	TFirstUnadmitted    *float64
	TLastUnadmitted     *float64
	TestLengthSec       float64

	TotalInitialPods             int
	InitPodRequestsSum           map[string]float64
	InitPodLifetimes             []float64
	InitPodInfiniteCount         int
	InitNodesUsed                map[string]int
	InitNSCounts                 map[string]int
	InitPodProfiles              map[string]int
	TotalWFAccel                 float64
	PrimarySatResource           string
	PrimarySatLabel              string
	PostT0NodeEvents             []PostT0NodeEvent
	SynthesizedInitialPods       int
	AggregatedInitialNodeRecords int
	AggregatedInitialPods        int
	AggregatedInitialRequestsSum map[string]float64
	DeploymentUpdateEvents       []DeploymentUpdateEvent
}
