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
	"bytes"
	"cmp"
	"encoding/json"
	"strconv"

	corev1 "k8s.io/api/core/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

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

	// MinArrivalWindowForRateLimitsSec is the minimum arrival window (5m) before average
	// arrival-rate limits apply. Shorter bursts are not rate-limited.
	MinArrivalWindowForRateLimitsSec = 300.0
)

// SpeedupFidelityTierThreshold holds trace-content thresholds from SPEEDUP.md rules 1 and 2:
// minimum harmonic-mean and shortest compressed job duration in wall-clock seconds, and
// maximum average workload and pod creation rate per second.
type SpeedupFidelityTierThreshold struct {
	HMDurationSec   float64
	MinDurationSec  float64
	WorkloadsPerSec float64
	PodsPerSec      float64
}

// SpeedupFidelityLimits maps evaluation goal names to SPEEDUP.md trace-content limits.
var SpeedupFidelityLimits = map[string]SpeedupFidelityTierThreshold{
	"decision-grade": {HMDurationSec: 25.0, MinDurationSec: 5.0, WorkloadsPerSec: 4.5, PodsPerSec: 20.0},
	"screening":      {HMDurationSec: 15.0, MinDurationSec: 2.5, WorkloadsPerSec: 6.5, PodsPerSec: 35.0},
}

// SpeedupFidelityTierCap holds the largest --speedup for one evaluation goal and its binding limit.
type SpeedupFidelityTierCap struct {
	MaxSpeedup float64
	Binding    string
}

// TraceSpeedupFidelityLimits holds the computed trace-content speedup caps for a scenario.
type TraceSpeedupFidelityLimits struct {
	HMDurationSec   float64
	MinDurationSec  float64
	WorkloadsPerSec *float64
	PodsPerSec      *float64
	Tiers           map[string]SpeedupFidelityTierCap
}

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

func firstNonEmpty(vals ...string) string {
	for _, s := range vals {
		if s != "" {
			return s
		}
	}
	return ""
}

func stringOr(s, def string) string {
	if s != "" {
		return s
	}
	return def
}

func parseEpoch(s string) *float64 {
	if s == "" {
		return nil
	}
	ep, ok, err := schema.ParseRFC3339Epoch(s, false)
	if err != nil || !ok {
		return nil
	}
	return &ep
}

func nestedString(u *unstructured.Unstructured, fields ...string) string {
	if u == nil || u.Object == nil {
		return ""
	}
	s, _, _ := unstructured.NestedString(u.Object, fields...)
	return s
}

func nestedScalar(u *unstructured.Unstructured, fields ...string) string {
	if u == nil || u.Object == nil {
		return ""
	}
	v, ok, err := unstructured.NestedFieldNoCopy(u.Object, fields...)
	if err != nil || !ok {
		return ""
	}
	return schema.FormatScalar(v)
}

func nestedScalarMap(u *unstructured.Unstructured, fields ...string) map[string]string {
	if u == nil || u.Object == nil {
		return nil
	}
	raw := nestedMapFlexible(u.Object, fields...)
	if raw == nil {
		return nil
	}
	out := make(map[string]string, len(raw))
	for k, v := range raw {
		out[k] = schema.FormatScalar(v)
	}
	return out
}

func nestedScalarSlice(u *unstructured.Unstructured, fields ...string) []string {
	if u == nil || u.Object == nil {
		return nil
	}
	v, ok, err := unstructured.NestedFieldNoCopy(u.Object, fields...)
	if err != nil || !ok || v == nil {
		return nil
	}
	items := schema.AsSlice(v)
	if items == nil {
		return nil
	}
	out := make([]string, 0, len(items))
	for _, item := range items {
		out = append(out, schema.FormatScalar(item))
	}
	return out
}

func nestedInt(u *unstructured.Unstructured, fields ...string) (int, bool) {
	if u == nil || u.Object == nil {
		return 0, false
	}
	v, ok, err := unstructured.NestedFieldNoCopy(u.Object, fields...)
	if err != nil || !ok || v == nil {
		return 0, false
	}
	return schema.ParseInt(v)
}

// rawScalar decodes a JSON scalar while preserving exact string formatting (e.g. "0.5" or "0Gi")
// that resource.Quantity.String() would otherwise canonicalize (e.g. "500m" or "0").
type rawScalar string

func (s *rawScalar) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) || trimmed[0] == '{' || trimmed[0] == '[' {
		*s = ""
		return nil
	}
	if trimmed[0] == '"' {
		var str string
		if err := json.Unmarshal(trimmed, &str); err != nil {
			return err
		}
		*s = rawScalar(str)
		return nil
	}
	if n, err := strconv.ParseInt(string(trimmed), 10, 64); err == nil {
		*s = rawScalar(strconv.FormatInt(n, 10))
		return nil
	}
	var v any
	if err := json.Unmarshal(trimmed, &v); err != nil {
		*s = rawScalar(string(trimmed))
		return nil
	}
	*s = rawScalar(schema.FormatScalar(v))
	return nil
}

func (s *rawScalar) value() string {
	if s == nil {
		return ""
	}
	return string(*s)
}

func decodeViaJSON[T any](u *unstructured.Unstructured) (*T, error) {
	if u == nil || u.Object == nil {
		return nil, nil
	}
	raw, err := json.Marshal(u.Object)
	if err != nil {
		return nil, err
	}
	var out T
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

type rawResourceQuota struct {
	NominalQuota   *rawScalar `json:"nominalQuota"`
	BorrowingLimit *rawScalar `json:"borrowingLimit"`
	LendingLimit   *rawScalar `json:"lendingLimit"`
}

type rawFlavorQuotas struct {
	Resources []rawResourceQuota `json:"resources"`
}

type rawResourceGroup struct {
	Flavors []rawFlavorQuotas `json:"flavors"`
}

type cohortRawMeta struct {
	legacyParent   string
	rawWeight      string
	resourceGroups []rawResourceGroup
}

type cqRawMeta struct {
	legacyCohort   string
	rawWeight      string
	legacyBWC      string
	resourceGroups []rawResourceGroup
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
	Annotations            map[string]string
	Labels                 map[string]string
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

// TargetWindowPlan holds speedup/duration settings for 100% offered saturation over a target window.
type TargetWindowPlan struct {
	TargetSec       float64
	TargetLabel     string
	T100Sec         float64
	Speedup         float64
	SpeedupStr      string
	CompArrivalSec  float64
	RecDurationFlag string
	Note            string
	Fidelity        string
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

	NodesByName        map[string]*corev1.Node
	NodeOrder          []string
	TopologiesByName   map[string]*kueuev1beta2.Topology
	FlavorsByName      map[string]*kueuev1beta2.ResourceFlavor
	WPCByName          map[string]*kueuev1beta2.WorkloadPriorityClass
	K8sPCByName        map[string]*schedulingv1.PriorityClass
	CohortsByName      map[string]*kueuev1beta2.Cohort
	CQsByName          map[string]*kueuev1beta2.ClusterQueue
	LQsByKey           map[schema.NamespaceNameKey]*kueuev1beta2.LocalQueue
	NamespacesByName   map[string]*corev1.Namespace
	KueueConfiguration *unstructured.Unstructured

	rawNodes      map[*corev1.Node]*unstructured.Unstructured
	rawTopologies map[string]*unstructured.Unstructured
	rawCohorts    map[string]cohortRawMeta
	rawCQs        map[string]cqRawMeta

	AllNodes             []*corev1.Node
	TotalNodeCount       int
	LabelValSets         map[string]map[string]bool
	NonUniqueLabelKeys   map[string]bool
	NodeGroups           [][]*corev1.Node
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
