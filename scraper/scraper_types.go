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
	"context"
	"encoding/json"
	"fmt"
	"log"
	"slices"
	"sync"
	"time"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	jobsetclientset "sigs.k8s.io/jobset/client-go/clientset/versioned"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	kueueclientset "sigs.k8s.io/kueue/client-go/clientset/versioned"
	leaderworkersetv1 "sigs.k8s.io/lws/api/leaderworkerset/v1"
)

var (
	lwsGVR = schema.GroupVersionResource{
		Group:    leaderworkersetv1.GroupVersion.Group,
		Version:  leaderworkersetv1.GroupVersion.Version,
		Resource: "leaderworkersets",
	}
	rayJobGVR = schema.GroupVersionResource{
		Group:    rayv1.GroupVersion.Group,
		Version:  rayv1.GroupVersion.Version,
		Resource: "rayjobs",
	}
	rayClusterGVR = schema.GroupVersionResource{
		Group:    rayv1.GroupVersion.Group,
		Version:  rayv1.GroupVersion.Version,
		Resource: "rayclusters",
	}
)

const (
	watchInitialBackoff       = 200 * time.Millisecond
	watchMaxBackoff           = 5 * time.Second
	maxWatchBackoff           = 30 * time.Second
	watchUnavailableBackoff   = 30 * time.Second
	deletedPodUIDRetention    = 5 * time.Minute
	defaultTombstoneRetention = 10 * time.Minute
	tombstonePruneThreshold   = 4096
	maxDeletedDeploymentUID   = 10000
)

type infraTombstone struct {
	deletedAt time.Time
	rv        uint64
}

type podDeletionTombstone struct {
	uid       string
	deletedAt time.Time
	rv        uint64
}

// orderedLogWriter guarantees strict causal write ordering (e.g. New before Update/Deleted)
// across concurrent watcher goroutines while keeping JSON marshaling outside s.mu.
type orderedLogWriter struct {
	logPtr  **JSONEventLog
	path    string
	onErr   func(error)
	mu      sync.Mutex
	cond    *sync.Cond
	nextSeq uint64
}

func newOrderedLogWriter(logPtr **JSONEventLog, path string, onErr func(error)) *orderedLogWriter {
	w := &orderedLogWriter{
		logPtr: logPtr,
		path:   path,
		onErr:  onErr,
	}
	w.cond = sync.NewCond(&w.mu)
	return w
}

func (w *orderedLogWriter) commit(seq uint64, label string, rawLines [][]byte) {
	w.mu.Lock()
	for w.nextSeq != seq {
		w.cond.Wait()
	}
	var eventLog *JSONEventLog
	if w.logPtr != nil {
		eventLog = *w.logPtr
	}
	var firstErr error
	if eventLog != nil {
		for _, raw := range rawLines {
			if len(raw) == 0 {
				continue
			}
			if err := eventLog.AppendRaw(raw); err != nil {
				log.Printf("ERROR writing %s to %s: %v", label, w.path, err)
				if firstErr == nil {
					firstErr = err
				}
			}
		}
	}
	w.nextSeq++
	w.cond.Broadcast()
	w.mu.Unlock()
	if firstErr != nil && w.onErr != nil {
		w.onErr(firstErr)
	}
}

func marshalEvents[T any](events []T, label string, onErr func(error)) [][]byte {
	if len(events) == 0 {
		return nil
	}
	lines := make([][]byte, 0, len(events))
	for i := range events {
		raw, err := json.Marshal(events[i])
		if err != nil {
			log.Printf("ERROR marshaling %s: %v", label, err)
			if onErr != nil {
				onErr(fmt.Errorf("marshal %s: %w", label, err))
			}
			continue
		}
		lines = append(lines, raw)
	}
	return lines
}

type cachedObject struct {
	name            string
	namespace       string
	digest          string
	rawSig          string
	rawSigGen       uint64
	resourceVersion string
	rv              uint64
	observedAt      time.Time
	payload         any
}

type trackedPodState struct {
	uid             string
	firstNoticeTime time.Time
	lastEventTime   time.Time
	lastRV          uint64
	deletedAt       time.Time
	lastPayload     ScrapedPodPayload
	emittedNew      bool
	deleted         bool
}

// workflowLinkMeta stores strictly RAW (unhashed) MultiKueue & Workload linkage metadata.
// Hashing is applied exclusively at serialization boundaries (applyWorkflowLinkMeta).
type workflowLinkMeta struct {
	workloadName           string
	prebuiltWorkloadName   string
	managedBy              string
	assignedClusterName    string
	assignedClusterCleared bool
	nominatedClusterNames  []string
	multiKueueOrigin       string
	multiKueueOriginUID    string
}

func cloneWorkflowLinkMeta(m workflowLinkMeta) workflowLinkMeta {
	out := m
	out.nominatedClusterNames = slices.Clone(m.nominatedClusterNames)
	return out
}

func workflowLinkMetaEqual(a, b workflowLinkMeta) bool {
	return a.workloadName == b.workloadName &&
		a.prebuiltWorkloadName == b.prebuiltWorkloadName &&
		a.managedBy == b.managedBy &&
		a.assignedClusterName == b.assignedClusterName &&
		slices.Equal(a.nominatedClusterNames, b.nominatedClusterNames) &&
		a.multiKueueOrigin == b.multiKueueOrigin &&
		a.multiKueueOriginUID == b.multiKueueOriginUID
}

type durationHints struct {
	trueDurationSeconds       *float64
	missingDurationMultiplier *float64
}

type trackedWorkflowState struct {
	kind           string
	rawName        string
	name           string
	namespace      string
	rawUID         string
	podGroupName   string
	creationTime   metav1.Time
	localQueueName string
	workloadState  WorkloadState
	lastDigest     string
	lastPayload    any
	linkMeta       workflowLinkMeta
	replicas       int32
	hasReplicas    bool
	readyReplicas  int32
	paused         bool
	templateHash   string
	strategySig    string
}

type deploymentEventMeta struct {
	replicas      int32
	readyReplicas int32
	paused        bool
	templateHash  string
	strategySig   string
}

type workflowRecordParams struct {
	watchType      watch.EventType
	kind           string
	rawName        string
	displayName    string
	namespace      string
	rawUID         string
	podGroupName   string
	creationTime   metav1.Time
	localQueueName string
	workloadState  WorkloadState
	payload        any
	digest         string
	deployMeta     *deploymentEventMeta
	linkMeta       workflowLinkMeta
	now            time.Time
}

// workloadExecState holds strictly RAW (unhashed) identity/linkage fields; hashing is
// performed exclusively at serialization time in buildExecTimeEventLocked.
type workloadExecState struct {
	currentlyAdmitted                  bool
	currentAdmittedTime                time.Time
	lastAdmittedTime                   time.Time
	lastRecordedAdmittedTime           time.Time
	lastRecordedAdmittedInterruptCount int
	lastInterruptTime                  time.Time
	lastRevocationTime                 time.Time
	lastAccumulatedPastSec             int32
	sawNotAdmittedSinceInterrupt       bool
	lastAdmittedCluster                string
	preemptionCount                    int
	interruptionCount                  int
	recordedPartialKeys                map[string]bool
	recordedFull                       bool
	recordedTerminalFailure            bool
	clusterQueueName                   string
	rawWorkloadName                    string
	rawWorkloadUID                     string
	namespace                          string
	rawOwnerKind                       string
	rawOwnerName                       string
	rawOwnerAPIVersion                 string
	localQueueName                     string
	assignedClusterName                string
	nominatedClusterNames              []string
	multiKueueOrigin                   string
	rawMultiKueueOriginUID             string
	rawPrebuiltWorkloadName            string
	admissionChecks                    []ScrapedAdmissionCheckState
	priorityClassName                  string
	priority                           *int32
	podSetAssignments                  []kueuev1beta2.PodSetAssignment
	unhealthyNodes                     []string
	creationTime                       metav1.Time
	trueDurationSeconds                *float64
	missingDurationMultiplier          *float64
}

type execTimeEventParams struct {
	now             time.Time
	eventType       ExecutionEventType
	wlState         WorkloadState
	execType        string
	st              *workloadExecState
	admittedAt      time.Time
	endTime         *metav1.Time
	durSec          *float64
	durStr          string
	preempted       bool
	interruptReason string
	reason          string
	message         string
}

type workloadOwnerRef struct {
	kind       string
	name       string
	apiVersion string
	podName    string
}

type unmanagedPodUsage struct {
	node string
	uid  string
	reqs corev1.ResourceList
}

type unmanagedNodeAggState struct {
	firstNotice time.Time
	payload     ScrapedPodPayload
}

// Scraper coordinates periodic infrastructure/pod scraping and real-time watches for
// pods, workflows, and Kueue workload execution times.
type Scraper struct {
	cfg           Config
	hasher        SensitiveDataHasher
	kubeClient    kubernetes.Interface
	kueueClient   kueueclientset.Interface
	jobsetClient  jobsetclientset.Interface
	dynamicClient dynamic.Interface

	infraLog     *JSONEventLog
	workflowsLog *JSONEventLog
	execTimeLog  *JSONEventLog

	infraWriter     *orderedLogWriter
	workflowsWriter *orderedLogWriter
	execTimeWriter  *orderedLogWriter

	mu                           sync.Mutex
	nextInfraSeq                 uint64
	nextWorkflowSeq              uint64
	nextExecTimeSeq              uint64
	startupTime                  time.Time
	runCtx                       context.Context
	cancelRun                    context.CancelFunc
	ioErr                        error
	loggedUnavailable            map[string]bool
	unavailableUntil             map[string]time.Time                 // kind -> backoff deadline after 403/404
	activeWatchKinds             map[string]bool                      // kind -> true while a healthy watch stream is open
	infraCache                   map[string]map[string]cachedObject   // kind -> key -> cachedObject
	deletedInfra                 map[string]map[string]infraTombstone // kind -> key -> deletion tombstone
	podStates                    map[string]*trackedPodState          // namespace/rawName -> trackedPodState
	deletedPods                  map[string]podDeletionTombstone      // namespace/rawName -> deletion tombstone
	deletedPodUIDs               map[string]time.Time                 // podUID (or ns/name) -> deletion time (dedupes terminal+watch.Deleted)
	tombstoneRetention           time.Duration
	lastTombstonePrune           time.Time
	workflowStates               map[string]*trackedWorkflowState    // kind/namespace/rawName -> trackedWorkflowState
	podGroupToPods               map[string]map[string]struct{}      // PodGroup/namespace/rawPGName -> set of Pod/namespace/rawPodName
	ownerStates                  map[string]WorkloadState            // kind/namespace/rawName -> WorkloadState from Kueue Workload
	deploymentWlStates           map[string]map[string]WorkloadState // Deployment/namespace/rawName -> rawWorkloadName -> WorkloadState
	lwsWlStates                  map[string]map[string]WorkloadState // LeaderWorkerSet/namespace/rawName -> rawWorkloadName -> WorkloadState
	ownerToWorkload              map[string]string                   // kind/namespace/rawOwnerName -> rawWorkloadName
	workloadToOwner              map[string]workloadOwnerRef         // namespace/rawWorkloadName -> raw owner
	workloadOwnerKeys            map[string][]string                 // namespace/rawWorkloadName -> all ownerToWorkload keys registered
	prebuiltWorkloadToOwner      map[string]workloadOwnerRef         // namespace/rawPrebuiltWorkloadName -> worker workflow owner
	ownerMultiKueue              map[string]workflowLinkMeta         // kind/namespace/rawOwnerName -> RAW MultiKueue linkage metadata
	ownerUIDs                    map[string]string                   // kind/namespace/rawOwnerName -> raw object UID (non-PodGroup workflows)
	ownerDurationHints           map[string]durationHints            // kind/namespace/rawOwnerName -> pre-indexed duration annotations
	workloadOrigin               map[string]string                   // namespace/rawWorkloadName -> kueue.x-k8s.io/multikueue-origin
	workloadIsTAS                map[string]bool                     // namespace/rawWorkloadName -> uses TAS
	workloadPodSets              map[string][]string                 // namespace/rawWorkloadName -> podSet names
	jobSetQueues                 map[string]string                   // namespace/rawJobSetName -> localQueueName
	jobToJobSet                  map[string]string                   // namespace/rawJobName -> rawJobSetName
	rayClusterToRayJob           map[string]string                   // namespace/rawRayClusterName -> rawRayJobName
	deploymentUIDToKey           map[string]string                   // active deployment UID -> namespace/rawDeploymentName
	activeDeploymentUID          map[string]string                   // Deployment/namespace/rawDeploymentName -> active deployment UID
	deletedDeploymentUIDs        map[string]string                   // deleted deployment UID -> namespace/rawDeploymentName
	activeLWSUID                 map[string]string                   // LeaderWorkerSet/namespace/rawLWSName -> active LWS UID
	deletedLWSUIDs               map[string]string                   // deleted LWS UID -> namespace/rawLWSName
	replicaSetToDeployment       map[string]string                   // namespace/rawReplicaSetName -> rawDeploymentName
	replicaSetToDeploymentUID    map[string]string                   // namespace/rawReplicaSetName -> owning deployment UID
	replicaSetsByNS              map[string]map[string]struct{}      // namespace -> set of rawReplicaSetName
	nonDeploymentReplicaSets     map[string]bool                     // namespace/rawReplicaSetName -> confirmed standalone RS or 403
	podToReplicaSet              map[string]string                   // namespace/rawPodName -> rawReplicaSetName
	replicaSetToPods             map[string]map[string]struct{}      // namespace/rawReplicaSetName -> set of namespace/rawPodName
	podToDeployment              map[string]string                   // namespace/rawPodName -> rawDeploymentName
	podToDeploymentUID           map[string]string                   // namespace/rawPodName -> owning deployment UID
	nonDeploymentPods            map[string]bool                     // namespace/rawPodName -> confirmed not Deployment-owned
	workloadStates               map[string]*workloadExecState       // namespace/rawWorkloadName -> workloadExecState
	preFinishedWorkloads         map[string]string                   // namespace/rawWorkloadName -> UID of Workload already Finished=True at t0
	manageJobsWithoutQueueName   bool                                // cached from Kueue Configuration
	managedJobsNamespaceSelector labels.Selector                     // optional managedJobsNamespaceSelector from Kueue Configuration
	defaultNamespaceSelector     labels.Selector                     // Kueue default managedJobsNamespaceSelector when none is configured
	namespaceLabels              map[string]map[string]string        // namespace name -> labels (including kubernetes.io/metadata.name)
	inScopeNamespaces            map[string]bool                     // latched namespaces that matched scope at least once
	namespaceLabelFetchAt        map[string]time.Time                // namespace -> last failed lazy label lookup attempt
	namespaceLabelFetchInFlight  map[string]chan struct{}            // namespace -> active lazy label Get completion signal
	lastLoggedScopeSelector      string                              // last logged source+selector description
	unmanagedPods                map[string]unmanagedPodUsage        // out-of-scope running pods (ns/name -> usage)
	unmanagedNodeAgg             map[string]*unmanagedNodeAggState   // raw node name -> emitted per-node aggregate state

	dictMu          sync.Mutex
	lastDictCount   int
	dictWrittenOnce bool
}
