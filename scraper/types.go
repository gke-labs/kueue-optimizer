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

package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
)

// EventType represents the lifecycle event type recorded by the scraper.
type EventType string

const (
	EventNew     EventType = "New"
	EventUpdate  EventType = "Update"
	EventDeleted EventType = "Deleted"
)

// ExecutionEventType represents the event type recorded in execution-time.json.
type ExecutionEventType string

const (
	ExecutionEventAdmitted ExecutionEventType = "Admitted"
	ExecutionEventPartial  ExecutionEventType = "PartialExecution"
	ExecutionEventFull     ExecutionEventType = "FullExecution"
)

// WorkloadState represents the Kueue admission state of a workload (Job, JobSet, etc.).
type WorkloadState string

const (
	WorkloadStateNotAdmitted         WorkloadState = "NotAdmitted"
	WorkloadStateAdmissionInProgress WorkloadState = "AdmissionInProgress"
	WorkloadStateAdmitted            WorkloadState = "Admitted"
)

// DefaultPauseImage is the replacement container image used when stripping
// business-specific container commands and images from workflow specifications.
const DefaultPauseImage = "registry.k8s.io/pause:3.10"

// DefaultKueueNamespace and DefaultKueueConfigMapName identify the standard
// ConfigMap holding Kueue's controller_manager_config.yaml Configuration document.
const (
	DefaultKueueNamespace     = "kueue-system"
	DefaultKueueConfigMapName = "kueue-manager-config"
)

// Config holds runtime configuration for the Kubernetes and Kueue load test scraper.
type Config struct {
	Kubeconfig          string
	ClusterName         string
	Interval            time.Duration
	Duration            time.Duration
	HashNames           bool
	FullAnonymization   bool
	HashAllLabels       bool
	HashLabelKeys       bool
	AllowPlainLabels    []string
	DictionaryFile      string
	PauseImage          string
	ExtraHashLabels     []string
	HashSalt            []byte
	UsingSharedHashSalt bool
	OutputDir           string
	SessionSubdir       bool
	CheckReadyFile      string
	InfraFile           string
	WorkflowsFile       string
	ExecutionTimeFile   string
	KueueNamespace      string
	KueueConfigMapName  string
	DisableKueueConfig  bool
	ReadyFile           string
}

// InfraEvent represents a single event stored in infra.json.
// Event metadata (timestamp, eventType, and optional clusterName) is separated from the object payload.
type InfraEvent struct {
	Timestamp   time.Time `json:"timestamp"`
	EventType   EventType `json:"eventType"`
	ClusterName string    `json:"clusterName,omitempty"`
	Payload     any       `json:"payload"`
}

// ScrapedPodPayload contains strictly the allowed fields for scheduled and running pods:
// placement, resource request, scheduling time, first notice time, deletion time, and
// optional sanitized Kueue workload/owner/MultiKueue linkage metadata for startup pod-to-quota sync
// (plus apiVersion, kind, name, and namespace to identify the pod object; clusterName lives on the event envelope).
// No container information, args, commands, secrets, volumes, annotations, or labels are stored.
type ScrapedPodPayload struct {
	APIVersion       string              `json:"apiVersion"`
	Kind             string              `json:"kind"`
	Name             string              `json:"name"`
	Namespace        string              `json:"namespace"`
	Placement        string              `json:"placement"`
	ResourceRequest  corev1.ResourceList `json:"resourceRequest"`
	SchedulingTime   *metav1.Time        `json:"schedulingTime,omitempty"`
	FirstNoticeTime  metav1.Time         `json:"firstNoticeTime"`
	DeletionTime     *metav1.Time        `json:"deletionTime,omitempty"`
	WorkloadName     string              `json:"workloadName,omitempty"`
	OwnerKind        string              `json:"ownerKind,omitempty"`
	OwnerName        string              `json:"ownerName,omitempty"`
	PodSetName       string              `json:"podSetName,omitempty"`
	IsTAS            bool                `json:"isTAS,omitempty"`
	MultiKueueOrigin string              `json:"multiKueueOrigin,omitempty"`
	// AggregatedPodCount is set only on per-node aggregate records for pods in namespaces outside the Kueue-managed scope.
	AggregatedPodCount int32 `json:"aggregatedPodCount,omitempty"`
}

// WorkflowEvent represents a single event stored in workflows.json for Jobs, JobSets,
// LeaderWorkerSets, Deployments, RayJobs, RayClusters, and standalone Kueue Pods.
//
// Note: The term "Workflow" (and workflows.json) is used throughout the scraper to refer
// to these user-submitted Kubernetes compute objects so they remain distinct from Kueue's
// internal Workload CRD (kueue.x-k8s.io/v1beta2), which is tracked separately for admission
// and execution timings in execution-time.json.
//
// Event metadata (timestamp, eventType, optional clusterName, and workloadState) is separated from the workflow payload.
type WorkflowEvent struct {
	Timestamp     time.Time       `json:"timestamp"`
	EventType     EventType       `json:"eventType"`
	ClusterName   string          `json:"clusterName,omitempty"`
	WorkloadState WorkloadState   `json:"workloadState"`
	Payload       WorkflowPayload `json:"payload"`
}

// DeploymentUpdateType constants recorded in WorkflowPayload.UpdateTypes on Deployment Update events.
const (
	DeploymentUpdateScaleUp         = "ScaleUp"
	DeploymentUpdateScaleDown       = "ScaleDown"
	DeploymentUpdateUpgrade         = "Upgrade"
	DeploymentUpdatePaused          = "Paused"
	DeploymentUpdateResumed         = "Resumed"
	DeploymentUpdateStrategyChange  = "StrategyChange"
	DeploymentUpdateStateTransition = "StateTransition"
)

// WorkflowPayload holds the recorded workflow object along with its creation time, LocalQueue name,
// and optional MultiKueue / cross-cluster linkage and Deployment lifecycle metadata.
type WorkflowPayload struct {
	ObjectKind            string      `json:"objectKind"`
	Name                  string      `json:"name"`
	Namespace             string      `json:"namespace"`
	CreationTime          metav1.Time `json:"creationTime"`
	LocalQueueName        string      `json:"localQueueName"`
	WorkloadName          string      `json:"workloadName,omitempty"`
	PrebuiltWorkloadName  string      `json:"prebuiltWorkloadName,omitempty"`
	ManagedBy             string      `json:"managedBy,omitempty"`
	AssignedClusterName   string      `json:"assignedClusterName,omitempty"`
	NominatedClusterNames []string    `json:"nominatedClusterNames,omitempty"`
	MultiKueueOrigin      string      `json:"multiKueueOrigin,omitempty"`
	MultiKueueOriginUID   string      `json:"multiKueueOriginUID,omitempty"`
	Replicas              *int32      `json:"replicas,omitempty"`
	ReadyReplicas         *int32      `json:"readyReplicas,omitempty"`
	Paused                *bool       `json:"paused,omitempty"`
	TemplateHash          string      `json:"templateHash,omitempty"`
	UpdateTypes           []string    `json:"updateTypes,omitempty"`
	Object                any         `json:"object"`
}

// ExecutionTimeEvent represents an admission, partial execution (preempted), or
// full execution (finished without preemption) record in execution-time.json.
// Event metadata (timestamp, eventType, optional clusterName, and workloadState) is separated from the execution time payload.
type ExecutionTimeEvent struct {
	Timestamp     time.Time            `json:"timestamp"`
	EventType     ExecutionEventType   `json:"eventType"`
	ClusterName   string               `json:"clusterName,omitempty"`
	WorkloadState WorkloadState        `json:"workloadState"`
	Payload       ExecutionTimePayload `json:"payload"`
}

// ScrapedAdmissionCheckState records the scheduling-relevant state of a Kueue
// AdmissionCheck attached to a Workload while omitting free-form messages.
type ScrapedAdmissionCheckState struct {
	Name               string       `json:"name"`
	State              string       `json:"state"`
	LastTransitionTime *metav1.Time `json:"lastTransitionTime,omitempty"`
}

// Interruption reason constants recorded on PartialExecution events in execution-time.json.
const (
	InterruptionReasonPreempted        = "Preempted"
	InterruptionReasonNodeFailure      = "NodeFailure"
	InterruptionReasonPodsReadyTimeout = "PodsReadyTimeout"
	InterruptionReasonEvicted          = "Evicted"
	InterruptionReasonFailed           = "Failed"
	InterruptionReasonDeleted          = "Deleted"
	InterruptionReasonSliceReplaced    = "WorkloadSliceReplaced"
	InterruptionReasonScrapeEnded      = "ScrapeEnded"
)

// ExecutionTimePayload holds the Kueue Workload admission, partial execution, or full execution details,
// including optional MultiKueue scheduling/correlation metadata (clusterName lives on the event envelope).
type ExecutionTimePayload struct {
	ExecutionType             string                          `json:"executionType,omitempty"`
	WorkloadName              string                          `json:"workloadName"`
	WorkloadUID               string                          `json:"workloadUID,omitempty"`
	Namespace                 string                          `json:"namespace"`
	OwnerKind                 string                          `json:"ownerKind,omitempty"`
	OwnerName                 string                          `json:"ownerName,omitempty"`
	OwnerAPIVersion           string                          `json:"ownerAPIVersion,omitempty"`
	LocalQueueName            string                          `json:"localQueueName,omitempty"`
	ClusterQueueName          string                          `json:"clusterQueueName,omitempty"`
	AssignedClusterName       string                          `json:"assignedClusterName,omitempty"`
	NominatedClusterNames     []string                        `json:"nominatedClusterNames,omitempty"`
	MultiKueueOrigin          string                          `json:"multiKueueOrigin,omitempty"`
	MultiKueueOriginUID       string                          `json:"multiKueueOriginUID,omitempty"`
	PrebuiltWorkloadName      string                          `json:"prebuiltWorkloadName,omitempty"`
	AdmissionChecks           []ScrapedAdmissionCheckState    `json:"admissionChecks,omitempty"`
	PriorityClassName         string                          `json:"priorityClassName,omitempty"`
	Priority                  *int32                          `json:"priority,omitempty"`
	PodSetAssignments         []kueuev1beta2.PodSetAssignment `json:"podSetAssignments,omitempty"`
	UnhealthyNodes            []string                        `json:"unhealthyNodes,omitempty"`
	CreationTime              metav1.Time                     `json:"creationTime"`
	AdmittedTime              metav1.Time                     `json:"admittedTime"`
	EndTime                   *metav1.Time                    `json:"endTime,omitempty"`
	ExecutionDurationSeconds  *float64                        `json:"executionDurationSeconds,omitempty"`
	ExecutionDuration         string                          `json:"executionDuration,omitempty"`
	Preempted                 bool                            `json:"preempted"`
	PreemptionCount           int                             `json:"preemptionCount,omitempty"`
	InterruptionReason        string                          `json:"interruptionReason,omitempty"`
	InterruptionCount         int                             `json:"interruptionCount,omitempty"`
	TrueDurationSeconds       *float64                        `json:"trueDurationSeconds,omitempty"`
	MissingDurationMultiplier *float64                        `json:"missingDurationMultiplier,omitempty"`
	Reason                    string                          `json:"reason,omitempty"`
	Message                   string                          `json:"message,omitempty"`
}

// JSONEventLog writes events in JSON Lines (NDJSON) format on disk — one compact,
// single-line JSON object per line (`{"timestamp":...,"eventType":...,"payload":{...}}\n`)
// so large files can be parsed line-by-line without loading the entire file into memory.
type JSONEventLog struct {
	mu       sync.Mutex
	path     string
	file     *os.File
	count    int
	firstErr error
}

// NewJSONEventLog creates or truncates the target JSON Lines file.
func NewJSONEventLog(path string) (*JSONEventLog, error) {
	if dir := filepath.Dir(path); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, fmt.Errorf("create directory %s: %w", dir, err)
		}
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC|os.O_APPEND, 0o644)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", path, err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("sync %s: %w", path, err)
	}
	return &JSONEventLog{
		path: path,
		file: f,
	}, nil
}

func (l *JSONEventLog) recordErrLocked(err error) {
	if err != nil && l.firstErr == nil {
		l.firstErr = err
	}
}

// Err returns the first I/O error encountered while appending, syncing, or closing this log.
func (l *JSONEventLog) Err() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.firstErr
}

// Append marshals event as a single-line compact JSON object outside the mutex and appends it as one line to the file.
func (l *JSONEventLog) Append(event any) error {
	raw, err := json.Marshal(event)
	if err != nil {
		err = fmt.Errorf("marshal event for %s: %w", l.path, err)
		l.mu.Lock()
		l.recordErrLocked(err)
		l.mu.Unlock()
		return err
	}
	return l.AppendRaw(raw)
}

// AppendRaw writes a pre-marshaled compact JSON line (appending a trailing newline if absent) to the file.
func (l *JSONEventLog) AppendRaw(raw []byte) error {
	if len(raw) == 0 || raw[len(raw)-1] != '\n' {
		raw = append(raw, '\n')
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	if l.file == nil {
		err := fmt.Errorf("event log %s is closed", l.path)
		l.recordErrLocked(err)
		return err
	}
	if _, err := l.file.Write(raw); err != nil {
		err = fmt.Errorf("append event to %s: %w", l.path, err)
		l.recordErrLocked(err)
		return err
	}
	l.count++
	return nil
}

// Sync flushes buffered kernel file data to stable storage.
func (l *JSONEventLog) Sync() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.file == nil {
		return nil
	}
	if err := l.file.Sync(); err != nil {
		err = fmt.Errorf("sync %s: %w", l.path, err)
		l.recordErrLocked(err)
		return err
	}
	return nil
}

// Count returns the total number of events written so far.
func (l *JSONEventLog) Count() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.count
}

// Close flushes and closes the underlying file, returning any sync or close error.
func (l *JSONEventLog) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.file == nil {
		return nil
	}
	syncErr := l.file.Sync()
	closeErr := l.file.Close()
	l.file = nil
	var err error
	if syncErr != nil {
		err = fmt.Errorf("sync %s: %w", l.path, syncErr)
	}
	if closeErr != nil {
		cErr := fmt.Errorf("close %s: %w", l.path, closeErr)
		if err != nil {
			err = errors.Join(err, cErr)
		} else {
			err = cErr
		}
	}
	l.recordErrLocked(err)
	return err
}
