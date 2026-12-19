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

// Package runner implements the kueue-optimizer single-cluster and MultiKueue
// scenario validation, loading, timed replay, live scraping, and testrunner
// orchestration engine.
package runner

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/metrics"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// Default scenario loader & MultiKueue constants.
const (
	DefaultInfinitePodDurationSec = 864000.0 // 10 days (240h) for pods with no deletionTime
	ManagementClusterKey          = "management"
)

// StopReason identifies why a scenario replay loop exited.
type StopReason string

const (
	StopReasonCompleted             StopReason = "completed"
	StopReasonDurationReached       StopReason = "duration_reached"
	StopReasonInterrupted           StopReason = "interrupted"
	StopReasonControlPlaneUnhealthy StopReason = "control_plane_unhealthy"
)

// TestrunnerOptions configures RunTestrunner for both single-cluster and MultiKueue scenarios.
type TestrunnerOptions struct {
	// Scenario inputs
	ScenarioDir       string
	InfraFile         string
	WorkflowsFile     string
	ExecutionTimeFile string

	// Shared chamber & controller options
	Namespace                string
	WorkloadNamespace        string
	QueueingMode             string
	FairSharing              *bool
	FairSharingStrategies    string
	AdmissionFairSharing     *bool
	AFSUsageHalfLife         string
	AFSSamplingInterval      string
	AFSResourceWeights       string
	PauseImage               string
	ScrapeInterval           string
	Port                     int
	PrometheusPort           *int
	RegistryPort             *int
	RegistryMemoryLimit      string
	ResourceProfile          string
	APIServerResourceProfile string
	EtcdResourceProfile      string
	KueueResourceProfile     string
	KueueImage               string
	KueueBuildDir            string
	KueueFeatureGates        string
	StrictFeatureGates       bool
	SinglePod                bool
	SkipChamberDeploy        bool
	Cleanup                  bool
	CleanupWorkloads         bool
	DryRun                   bool

	// Replay, timing, duration, WFPR & queue rewrite options
	Speedup                            float64
	Duration                           string
	StatusInterval                     string
	DefaultExecSeconds                 string
	MissingDurationPolicy              string
	InterruptedDurationMultiplier      *float64
	InterruptedDurationOverride        string
	WaitForPodsReady                   *bool
	WaitForPodsReadyTimeout            string
	WaitForPodsReadyRecoveryTimeout    string
	WaitForPodsReadyUnscheduledTimeout string
	WaitForPodsReadyBlockAdmission     *bool
	WaitForPodsReadyRequeueTimestamp   string
	WaitForPodsReadyBackoffLimit       *int
	WaitForPodsReadyBackoffBase        string
	WaitForPodsReadyBackoffMax         string
	WaitForPodsReadyMinTimeout         string
	WaitForPodsReadyCapToDuration      *bool
	InfinitePodDuration                string
	MinPodDuration                     string
	InitialWindow                      string
	SkipInitialOffset                  bool
	WaitForCompletion                  bool
	WaitForCompletionExplicitFalse     bool
	MetricsReport                      bool
	NoCleanup                          bool
	NoCleanupExplicit                  bool
	RawArgvParsedByCLI                 bool
	CleanupAfter                       bool
	InfraPodsNamespace                 string
	CQFairSharingPreemption            bool
	DryRunLimit                        int

	// Live cluster-scraper options
	ScrapeOutputDir           string
	ScrapeIntervalSec         string
	ScrapeHashNames           bool
	ScrapeFullAnonymization   bool
	ScrapeStrictAnonymization bool
	ScrapeHashAllLabels       bool
	ScrapeAllowPlainLabels    []string
	ScrapeHashLabelKeys       bool
	ScrapeDictionaryFile      string
	ScrapeLeakReportFile      string
	ScraperBin                string

	// Per-arm Kueue pprof capture options
	PprofDir      string
	PprofDuration string
	PprofDelay    string

	// MultiKueue-only options
	NamespacePrefix      string
	BasePort             *int
	BasePrometheusPort   *int
	BaseRegistryPort     *int
	WorkerLostTimeout    string
	MultiKueueGCInterval string
	MetricsJSONOut       string

	// Single-cluster extension options
	Extensions      []string
	ExtensionImages []string

	// Raw CLI argv (used to detect explicit --scrape-interval / --no-cleanup / --wait-for-completion / --watch before "--")
	RawArgv                []string
	ScrapeIntervalExplicit bool

	// Optional overrides for repository paths and host kubeconfig
	RootDir            string
	DeployDir          string
	HostKubeconfigPath string

	// Execution mode options (default: in-cluster Pod inside the chamber namespace)
	ExecutionMode        string
	RunnerImage          string
	InClusterWorker      bool
	InClusterConfigPath  string
	DisplayScenarioDir   string
	EffectiveKueueImage  string
	HashSaltOverride     string
	PlacementWarnings    []string
	StrippedFeatureGates []string
}

// DefaultTestrunnerOptionsWithEnv returns TestrunnerOptions populated with canonical CLI defaults,
// reading environment-backed fields via lookupEnv when non-nil (using schema.EnvStr / schema.EnvBool
// trimming and boolean semantics) and resolving RootDir via chamber.ResolveDeployDir. When lookupEnv
// is nil, no environment variables are read and chamber.ResolveDeployDir is not called.
func DefaultTestrunnerOptionsWithEnv(lookupEnv func(string) (string, bool)) TestrunnerOptions {
	envStr := func(name, def string) string {
		if lookupEnv == nil {
			return def
		}
		val, ok := lookupEnv(name)
		if !ok {
			return def
		}
		if stripped := strings.TrimSpace(val); stripped != "" {
			return stripped
		}
		return def
	}
	envBool := func(name string, def bool) bool {
		if lookupEnv == nil {
			return def
		}
		val, ok := lookupEnv(name)
		if !ok || strings.TrimSpace(val) == "" {
			return def
		}
		switch strings.ToLower(strings.TrimSpace(val)) {
		case "1", "true", "yes", "y", "on":
			return true
		default:
			return false
		}
	}
	rootDir := ""
	if lookupEnv != nil {
		_, rootDir = chamber.ResolveDeployDir()
	}
	capToDur := true
	defaultScenarioDir := filepath.Join("testscenarios", "demo")
	defaultScraperBin := "cluster-scraper"
	if rootDir != "" {
		defaultScenarioDir = filepath.Join(rootDir, "testscenarios", "demo")
		defaultScraperBin = filepath.Join(rootDir, "scraper", "cluster-scraper")
	}
	return TestrunnerOptions{
		ScenarioDir:                   envStr("SCENARIO_DIR", defaultScenarioDir),
		Namespace:                     envStr("NAMESPACE", schema.DefaultChamberNamespace),
		WorkloadNamespace:             envStr("WORKLOAD_NAMESPACE", ""),
		QueueingMode:                  firstNonEmpty(envStr("QUEUEING_MODE", ""), envStr("QUEUEING_STRATEGY", "")),
		FairSharingStrategies:         envStr("FAIR_SHARING_STRATEGIES", ""),
		AFSUsageHalfLife:              envStr("AFS_USAGE_HALF_LIFE", ""),
		AFSSamplingInterval:           envStr("AFS_SAMPLING_INTERVAL", ""),
		AFSResourceWeights:            envStr("AFS_RESOURCE_WEIGHTS", ""),
		PauseImage:                    envStr("PAUSE_IMAGE", schema.DefaultPauseImage),
		ScrapeInterval:                envStr("PROMETHEUS_SCRAPE_INTERVAL", schema.DefaultScrapeInterval),
		Port:                          schema.DefaultAPIServerPort,
		RegistryMemoryLimit:           envStr("REGISTRY_MEMORY_LIMIT", schema.DefaultRegistryMemoryLimit),
		ResourceProfile:               envStr("CHAMBER_RESOURCE_PROFILE", schema.DefaultResourceProfile),
		APIServerResourceProfile:      envStr("APISERVER_RESOURCE_PROFILE", ""),
		EtcdResourceProfile:           envStr("ETCD_RESOURCE_PROFILE", ""),
		KueueResourceProfile:          envStr("KUEUE_RESOURCE_PROFILE", ""),
		KueueImage:                    envStr("KUEUE_IMAGE", ""),
		KueueBuildDir:                 envStr("KUEUE_BUILD_DIR", ""),
		KueueFeatureGates:             envStr("KUEUE_FEATURE_GATES", ""),
		StrictFeatureGates:            envBool("STRICT_FEATURE_GATES", false),
		SinglePod:                     envBool("CHAMBER_SINGLE_POD", false),
		Cleanup:                       envBool("CLEANUP", false),
		CleanupWorkloads:              envBool("CLEANUP_WORKLOADS", false),
		DryRun:                        envBool("DRY_RUN", false),
		Speedup:                       1.0,
		StatusInterval:                "3s",
		DefaultExecSeconds:            fmt.Sprintf("%g", schema.DefaultFallbackExecSec),
		MissingDurationPolicy:         "impute",
		WaitForPodsReadyMinTimeout:    fmt.Sprintf("%gs", chamber.DefaultWaitForPodsReadyMinWallSec),
		WaitForPodsReadyCapToDuration: &capToDur,
		InfinitePodDuration:           fmt.Sprintf("%d", int(DefaultInfinitePodDurationSec)),
		MinPodDuration:                "0.1s",
		InitialWindow:                 "1.0s",
		SkipInitialOffset:             true,
		WaitForCompletion:             true,
		MetricsReport:                 true,
		NoCleanup:                     envBool("NO_CLEANUP", false),
		InfraPodsNamespace:            envStr("INFRA_PODS_NAMESPACE", schema.DefaultInfraPodsNamespace),
		DryRunLimit:                   5,
		ScrapeOutputDir:               envStr("SCRAPE_OUTPUT_DIR", ""),
		ScrapeIntervalSec:             envStr("CLUSTER_SCRAPER_INTERVAL", "30s"),
		ScraperBin:                    envStr("CLUSTER_SCRAPER_BIN", defaultScraperBin),
		RootDir:                       rootDir,
		ExecutionMode:                 envStr("TESTRUNNER_EXECUTION_MODE", ExecutionModeInCluster),
		RunnerImage:                   envStr("TESTRUNNER_RUNNER_IMAGE", DefaultInClusterRunnerImage),
	}
}

// DefaultTestrunnerOptions returns TestrunnerOptions populated with canonical CLI defaults.
func DefaultTestrunnerOptions() TestrunnerOptions {
	return DefaultTestrunnerOptionsWithEnv(os.LookupEnv)
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}

// InitialPodSpec represents a Pod already running at the start of the scrape (t0).
type InitialPodSpec struct {
	Name                 string
	Namespace            string
	Placement            string
	ResourceRequest      map[string]string
	RemainingDurationSec float64
	IsInfinite           bool
	Manifest             *corev1.Pod
	AggregatedPodCount   int
}

// EffectivePodCount returns max(1, AggregatedPodCount).
func (p InitialPodSpec) EffectivePodCount() int {
	if p.AggregatedPodCount > 1 {
		return p.AggregatedPodCount
	}
	return 1
}

// ScheduledWorkflow represents a workflow object scheduled for creation at a relative timestamp offset.
type ScheduledWorkflow struct {
	TargetWallOffsetSec          float64
	Seq                          int
	RawOffsetSec                 float64
	RawOffsetFromT0Sec           float64
	EventTimestamp               string
	ObjectKind                   string
	Name                         string
	CanonicalOwnerName           string // Original owner name before multi-replica expansion (e.g. LWS)
	Namespace                    string
	LocalQueueName               string
	WorkloadState                string
	TriggerReason                string // "initial_not_admitted" | "preempted_after_initial_admission" | "post_t0_fast_admitted"
	ExecutionDurationSec         float64
	CompressedDurationSec        float64
	IndexedFromExecutionTime     bool
	PodCount                     int
	Manifest                     *unstructured.Unstructured
	CreationEpoch                float64
	IncarnationIndex             int
	HasExplicitPodExecAnnotation bool
}

// OwnerName returns CanonicalOwnerName when set (e.g. expanded LeaderWorkerSet replicas),
// otherwise Name.
func (w ScheduledWorkflow) OwnerName() string {
	if w.CanonicalOwnerName != "" {
		return w.CanonicalOwnerName
	}
	return w.Name
}

// ScheduledWorkflowUpdate represents a scheduled spec mutation of an active Deployment workflow.
type ScheduledWorkflowUpdate struct {
	TargetWallOffsetSec float64
	Seq                 int
	RawOffsetSec        float64
	RawOffsetFromT0Sec  float64
	EventTimestamp      string
	ObjectKind          string
	Name                string
	AppliedName         string
	Namespace           string
	LocalQueueName      string
	IncarnationIndex    int
	Replicas            int
	Paused              bool
	TemplateHash        string
	UpdateTypes         []string
	Manifest            *unstructured.Unstructured
}

// InitialDeploymentBootstrap represents an apps/v1 Deployment running (fully or partially admitted) at t0.
type InitialDeploymentBootstrap struct {
	Namespace                string
	Name                     string
	AppliedName              string
	LocalQueueName           string
	ClusterQueueName         string
	DesiredReplicas          int
	AdmittedReplicas         int
	Paused                   bool
	OriginalAgeSec           float64
	Placements               []string
	PerPodRequests           map[string]string
	PriorityClassName        string
	Priority                 *int
	IsTAS                    bool
	Manifest                 *appsv1.Deployment
	CQDoc                    *kueuev1beta2.ClusterQueue
	FlavorsByName            map[string]*kueuev1beta2.ResourceFlavor
	TopologiesByName         map[string]*kueuev1beta2.Topology
	NodesByName              map[string]*corev1.Node
	ScrapedPodSetAssignments []kueuev1beta2.PodSetAssignment
	IncarnationIndex         int
}

// ScheduledWorkflowDeletion represents a scheduled deletion of a workflow (or t0 PodGroup).
type ScheduledWorkflowDeletion struct {
	TargetWallOffsetSec  float64
	Seq                  int
	RawOffsetSec         float64
	RawOffsetFromT0Sec   float64
	EventTimestamp       string
	ObjectKind           string
	ManifestKind         string
	ManifestAPIVersion   string
	Name                 string
	CanonicalOwnerName   string // Original owner name when expanded (e.g. multi-replica LeaderWorkerSet).
	AppliedName          string
	Namespace            string
	DeleteReason         string // "cancelled" | "before_recreate"
	InitialWorkloadName  string
	IncarnationIndex     int
	HasLaterIncarnation  bool
	InitialWorkloadNames []string
}

// OwnerName returns CanonicalOwnerName when set, falling back to Name.
func (d ScheduledWorkflowDeletion) OwnerName() string {
	if d.CanonicalOwnerName != "" {
		return d.CanonicalOwnerName
	}
	return d.Name
}

// ScheduledInfraEvent represents a post-t0 infrastructure lifecycle event.
type ScheduledInfraEvent struct {
	TargetWallOffsetSec float64
	Seq                 int
	RawOffsetSec        float64
	RawOffsetFromT0Sec  float64
	EventTimestamp      string
	EventType           string // "New" | "Update" | "Deleted"
	ObjectKind          string
	Name                string
	Namespace           string
	ReadyStatus         string
	IsNotReady          bool
	HasNoExecuteTaint   bool
	Manifest            *unstructured.Unstructured
	HasExplicitCapacity bool
	HasExplicitLabels   bool
}

// InitialWorkloadPodGroup represents an already-admitted Kueue workload running at t0 as a pre-admitted PodGroup.
type InitialWorkloadPodGroup struct {
	WorkloadName             string
	Namespace                string
	LocalQueueName           string
	ClusterQueueName         string
	OwnerKind                string
	OwnerName                string
	PriorityClassName        string
	Priority                 *int
	IsTAS                    bool
	Pods                     []InitialPodSpec
	WorkloadManifest         *kueuev1beta2.Workload
	WorkloadStatus           kueuev1beta2.WorkloadStatus
	ResubmitItem             *ScheduledWorkflow
	OriginalAgeSec           float64
	AssignedClusterName      string
	MultiKueueOrigin         string
	MultiKueueOriginUID      string
	PrebuiltWorkloadName     string
	ScrapedWorkloadName      string
	ChunkIndex               int
	ChunkCount               int
	RawParentManifest        *unstructured.Unstructured
	ScrapedPodSetAssignments []kueuev1beta2.PodSetAssignment
	CQDoc                    *kueuev1beta2.ClusterQueue
	SplitLWSOwnerName        string
	SplitLWSReplicaIndex     int
	SplitLWSReplicaCount     int
}

// PreloadedScenarioInputs holds parsed JSONL trace files so multi-pass loaders never re-read from disk.
type PreloadedScenarioInputs struct {
	ScenarioDir         string
	InfraPath           string
	WorkflowsPath       string
	ExecutionTimePath   string
	ExecIndex           *schema.ExecutionTimeIndex
	InfraEvents         []schema.InfraEvent
	WorkflowEvents      []schema.WorkflowEvent
	InfraEventEpochs    []float64
	WorkflowEventEpochs []float64
}

// FirstEpoch returns the earliest timestamp across infra.json and workflows.json.
func (p *PreloadedScenarioInputs) FirstEpoch() (float64, bool) {
	found := false
	var best float64
	for _, ep := range p.InfraEventEpochs {
		if !found || ep < best {
			best = ep
			found = true
		}
	}
	for _, ep := range p.WorkflowEventEpochs {
		if !found || ep < best {
			best = ep
			found = true
		}
	}
	return best, found
}

// ScenarioBundle holds a parsed and prepared test scenario ready for chamber execution.
type ScenarioBundle struct {
	ScenarioDir                     string
	InfraPath                       string
	WorkflowsPath                   string
	ExecutionTimePath               string
	ExecIndex                       *schema.ExecutionTimeIndex
	T0Epoch                         float64
	T0ISO                           string
	EffectiveStartEpoch             float64
	EffectiveStartISO               string
	InitialJumpRawSec               float64
	InitialJumpWallSec              float64
	ExpiredInitialPodsCount         int
	TEndEpoch                       float64
	TEndISO                         string
	InfraEventCount                 int
	WorkflowEventCount              int
	Nodes                           []*corev1.Node
	Namespaces                      []*corev1.Namespace
	PrereqAndQueueDocs              []runtime.Object
	InitialPods                     []InitialPodSpec
	ScheduledWorkflows              []ScheduledWorkflow
	SkippedAlreadyAdmittedWorkflows [][3]string
	SkippedChildWorkflows           int
	WorkloadNamespaces              []string
	PrimaryWorkloadNamespace        string
	InfraPodsNamespace              string
	ClusterQueueNames               []string
	QueueingStrategy                string
	InitialWorkloads                []InitialWorkloadPodGroup
	InitialDeployments              []InitialDeploymentBootstrap
	ScheduledInfraEvents            []ScheduledInfraEvent
	ScheduledWorkflowUpdates        []ScheduledWorkflowUpdate
	ScheduledWorkflowDeletions      []ScheduledWorkflowDeletion
	InterruptedDurationMultiplier   *float64
	InterruptedDurationOverride     *schema.InterruptedDurationOverride
	KueueConfiguration              *chamber.ParsedKueueConfiguration
	MissingDurationWarnings         []string
	ImputedDurationCount            int
	AdmissionChecks                 map[string]*kueuev1beta2.AdmissionCheck
	MultiKueueConfigs               map[string]*kueuev1beta2.MultiKueueConfig
	MultiKueueClusters              map[string]*kueuev1beta2.MultiKueueCluster
}

// InitialWorkloadPodsCount returns total initial pods across pre-admitted PodGroups and Deployments.
func (b *ScenarioBundle) InitialWorkloadPodsCount() int {
	total := 0
	for _, w := range b.InitialWorkloads {
		total += len(w.Pods)
	}
	for _, d := range b.InitialDeployments {
		total += d.AdmittedReplicas
	}
	return total
}

// MultiKueueOutageReport holds an immutable snapshot of simulated worker outages
// and pre-outage saturation snapshots returned when a MultiKueue replay completes.
type MultiKueueOutageReport struct {
	OfflineWorkers        map[string]bool
	UnreachableWorkers    map[string]bool
	WorkerOutageEpochs    map[string]float64
	WorkerOutageIntervals map[string][]metrics.OutageInterval
	CachedSnapshots       map[string]*k8sclient.ClusterSnapshot
}

// ReplayResult captures the structured outcome of a single-cluster or MultiKueue replay.
type ReplayResult struct {
	StartEpoch              float64
	EndEpoch                float64
	SubmittedCount          int
	TotalPods               int
	StopReason              StopReason
	SignalNum               int
	BootstrapLagSec         float64
	HealthIssues            []string
	CompensatedT0Pods       int
	RetiredServingWorkloads []kueuev1beta2.Workload
	NodeCapacityTimeline    []k8sclient.NodeCapacityPoint
	OutageReport            *MultiKueueOutageReport
}

// Interrupted reports whether the replay stopped due to a termination signal or context cancellation.
func (r ReplayResult) Interrupted() bool {
	return r.StopReason == StopReasonInterrupted
}

// ControlPlaneUnhealthy reports whether the replay stopped due to unhealthy chamber deployments.
func (r ReplayResult) ControlPlaneUnhealthy() bool {
	return r.StopReason == StopReasonControlPlaneUnhealthy
}

// ExitCode returns the standard CLI exit code (0 clean, 1 unhealthy, 128+sig interrupted).
func (r ReplayResult) ExitCode() int {
	if r.Interrupted() {
		if r.SignalNum > 0 {
			return 128 + r.SignalNum
		}
		return 130
	}
	if r.ControlPlaneUnhealthy() {
		return 1
	}
	return 0
}

// ChamberAddress identifies a cluster's trace directory, host chamber namespace, and local ports.
type ChamberAddress struct {
	ClusterKey       string
	Directory        string
	ChamberNamespace string
	APIServerPort    int
	PrometheusPort   int
	RegistryPort     int
	SecretName       string
}

// MultiKueueInitialLink pairs one t0 MultiKueue Workload on management with its worker counterpart.
type MultiKueueInitialLink struct {
	ManagerIWL        InitialWorkloadPodGroup
	WorkerClusterName string
	WorkerIWL         *InitialWorkloadPodGroup
	Origin            string
}

// SourceIWL returns the worker record describing running pods, or falls back to ManagerIWL.
func (l MultiKueueInitialLink) SourceIWL() InitialWorkloadPodGroup {
	if l.WorkerIWL != nil {
		return *l.WorkerIWL
	}
	return l.ManagerIWL
}

// MultiKueueWorkerBundle holds the loaded trace bundle and placement spec for one worker cluster.
type MultiKueueWorkerBundle struct {
	ClusterName           string
	Bundle                *ScenarioBundle
	WorkerSpec            chamber.WorkerChamberSpec
	LocalInitialWorkloads []InitialWorkloadPodGroup
}

// SecretName returns the management-side kubeconfig Secret name for this worker.
func (w MultiKueueWorkerBundle) SecretName() string {
	return w.WorkerSpec.SecretName
}

// MultiKueueScenarioBundle holds the aligned scenario bundles for 1 management + N worker chambers.
type MultiKueueScenarioBundle struct {
	ScenarioDir                     string
	Management                      *ScenarioBundle
	Workers                         map[string]*MultiKueueWorkerBundle
	WorkerOrder                     []string
	Topology                        *chamber.MultiKueueTopology
	InitialLinks                    []MultiKueueInitialLink
	ManagementLocalInitialWorkloads []InitialWorkloadPodGroup
	GlobalT0Epoch                   float64
	GlobalEffectiveStartEpoch       float64
	GlobalTEndEpoch                 float64
}

// NamedScenarioBundle pairs a cluster key ("management" or worker name) with its ScenarioBundle.
type NamedScenarioBundle struct {
	ClusterKey string
	Bundle     *ScenarioBundle
}

// ClusterBundles returns management followed by every worker in deterministic WorkerOrder.
func (m *MultiKueueScenarioBundle) ClusterBundles() []NamedScenarioBundle {
	out := make([]NamedScenarioBundle, 0, 1+len(m.WorkerOrder))
	out = append(out, NamedScenarioBundle{ClusterKey: ManagementClusterKey, Bundle: m.Management})
	for _, wName := range m.WorkerOrder {
		if wb := m.Workers[wName]; wb != nil {
			out = append(out, NamedScenarioBundle{ClusterKey: wName, Bundle: wb.Bundle})
		}
	}
	return out
}

// TotalInitialWorkerLocalWorkloads returns the count of worker-local t0 workloads across all workers.
func (m *MultiKueueScenarioBundle) TotalInitialWorkerLocalWorkloads() int {
	total := 0
	for _, wName := range m.WorkerOrder {
		if wb := m.Workers[wName]; wb != nil {
			total += len(wb.LocalInitialWorkloads)
		}
	}
	return total
}

// TotalScheduledWorkflows returns total scheduled workflows across management and all workers.
func (m *MultiKueueScenarioBundle) TotalScheduledWorkflows() int {
	total := 0
	for _, nb := range m.ClusterBundles() {
		total += len(nb.Bundle.ScheduledWorkflows)
	}
	return total
}

// TotalScheduledWorkflowUpdates returns total scheduled workflow updates across all clusters.
func (m *MultiKueueScenarioBundle) TotalScheduledWorkflowUpdates() int {
	total := 0
	for _, nb := range m.ClusterBundles() {
		total += len(nb.Bundle.ScheduledWorkflowUpdates)
	}
	return total
}

// OwnerKey uniquely identifies a workflow incarnation across maps and progress tracking.
type OwnerKey struct {
	Namespace        string
	Kind             string
	Name             string
	IncarnationIndex int
}

func (w ScheduledWorkflow) offsetSeq() (float64, int)         { return w.TargetWallOffsetSec, w.Seq }
func (u ScheduledWorkflowUpdate) offsetSeq() (float64, int)   { return u.TargetWallOffsetSec, u.Seq }
func (d ScheduledWorkflowDeletion) offsetSeq() (float64, int) { return d.TargetWallOffsetSec, d.Seq }
func (e ScheduledInfraEvent) offsetSeq() (float64, int)       { return e.TargetWallOffsetSec, e.Seq }
