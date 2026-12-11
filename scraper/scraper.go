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
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"log"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	nodev1 "k8s.io/api/node/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/selection"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"
	jobsetclientset "sigs.k8s.io/jobset/client-go/clientset/versioned"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	kueueclientset "sigs.k8s.io/kueue/client-go/clientset/versioned"
	leaderworkersetv1 "sigs.k8s.io/lws/api/leaderworkerset/v1"
	"sigs.k8s.io/yaml"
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

// NewScraper initializes a new Scraper with the given clients and configuration.
func NewScraper(
	cfg Config,
	kubeClient kubernetes.Interface,
	kueueClient kueueclientset.Interface,
	jobsetClient jobsetclientset.Interface,
	dynamicClient dynamic.Interface,
	infraLog *JSONEventLog,
	workflowsLog *JSONEventLog,
	execTimeLog *JSONEventLog,
) *Scraper {
	if cfg.PauseImage == "" {
		cfg.PauseImage = DefaultPauseImage
	}
	if cfg.Interval <= 0 {
		cfg.Interval = 60 * time.Second
	}
	if !cfg.DisableKueueConfig {
		if cfg.KueueNamespace == "" {
			cfg.KueueNamespace = DefaultKueueNamespace
		}
		if cfg.KueueConfigMapName == "" {
			cfg.KueueConfigMapName = DefaultKueueConfigMapName
		}
	}
	var hasher SensitiveDataHasher = NoopHasher{}
	if cfg.HashNames || cfg.FullAnonymization {
		hasher = NewSensitiveDataHasherWithOptions(HasherOptions{
			ExtraLabels:        cfg.ExtraHashLabels,
			AllowPlainLabels:   cfg.AllowPlainLabels,
			LabelAllowlistMode: cfg.HashAllLabels,
			HashLabelKeys:      cfg.HashLabelKeys,
			Salt:               cfg.HashSalt,
			FullAnonymization:  cfg.FullAnonymization,
			RecordDictionary:   cfg.DictionaryFile != "",
		})
	}
	kueueNS := cfg.KueueNamespace
	if kueueNS == "" {
		kueueNS = DefaultKueueNamespace
	}
	excludedNS := []string{"kube-system"}
	if kueueNS != "kube-system" {
		excludedNS = append(excludedNS, kueueNS)
	}
	defaultNSReq, err := labels.NewRequirement("kubernetes.io/metadata.name", selection.NotIn, excludedNS)
	if err != nil {
		log.Printf("WARN invalid KueueNamespace %q for default namespace selector (%v); falling back to %q", kueueNS, err, DefaultKueueNamespace)
		if cfg.KueueNamespace != "" {
			cfg.KueueNamespace = DefaultKueueNamespace
		}
		defaultNSReq, err = labels.NewRequirement("kubernetes.io/metadata.name", selection.NotIn, []string{"kube-system", DefaultKueueNamespace})
		if err != nil {
			panic(fmt.Sprintf("invalid built-in default namespace selector: %v", err))
		}
	}
	defaultNSSel := labels.NewSelector().Add(*defaultNSReq)

	s := &Scraper{
		cfg:                         cfg,
		hasher:                      hasher,
		kubeClient:                  kubeClient,
		kueueClient:                 kueueClient,
		jobsetClient:                jobsetClient,
		dynamicClient:               dynamicClient,
		infraLog:                    infraLog,
		workflowsLog:                workflowsLog,
		execTimeLog:                 execTimeLog,
		loggedUnavailable:           make(map[string]bool),
		unavailableUntil:            make(map[string]time.Time),
		activeWatchKinds:            make(map[string]bool),
		infraCache:                  make(map[string]map[string]cachedObject),
		deletedInfra:                make(map[string]map[string]infraTombstone),
		podStates:                   make(map[string]*trackedPodState),
		deletedPods:                 make(map[string]podDeletionTombstone),
		deletedPodUIDs:              make(map[string]time.Time),
		tombstoneRetention:          defaultTombstoneRetention,
		workflowStates:              make(map[string]*trackedWorkflowState),
		podGroupToPods:              make(map[string]map[string]struct{}),
		ownerStates:                 make(map[string]WorkloadState),
		deploymentWlStates:          make(map[string]map[string]WorkloadState),
		lwsWlStates:                 make(map[string]map[string]WorkloadState),
		ownerToWorkload:             make(map[string]string),
		workloadToOwner:             make(map[string]workloadOwnerRef),
		workloadOwnerKeys:           make(map[string][]string),
		prebuiltWorkloadToOwner:     make(map[string]workloadOwnerRef),
		ownerMultiKueue:             make(map[string]workflowLinkMeta),
		ownerUIDs:                   make(map[string]string),
		ownerDurationHints:          make(map[string]durationHints),
		workloadOrigin:              make(map[string]string),
		workloadIsTAS:               make(map[string]bool),
		workloadPodSets:             make(map[string][]string),
		jobSetQueues:                make(map[string]string),
		jobToJobSet:                 make(map[string]string),
		rayClusterToRayJob:          make(map[string]string),
		deploymentUIDToKey:          make(map[string]string),
		activeDeploymentUID:         make(map[string]string),
		deletedDeploymentUIDs:       make(map[string]string),
		activeLWSUID:                make(map[string]string),
		deletedLWSUIDs:              make(map[string]string),
		replicaSetToDeployment:      make(map[string]string),
		replicaSetToDeploymentUID:   make(map[string]string),
		replicaSetsByNS:             make(map[string]map[string]struct{}),
		nonDeploymentReplicaSets:    make(map[string]bool),
		podToReplicaSet:             make(map[string]string),
		replicaSetToPods:            make(map[string]map[string]struct{}),
		podToDeployment:             make(map[string]string),
		podToDeploymentUID:          make(map[string]string),
		nonDeploymentPods:           make(map[string]bool),
		workloadStates:              make(map[string]*workloadExecState),
		preFinishedWorkloads:        make(map[string]string),
		defaultNamespaceSelector:    defaultNSSel,
		namespaceLabels:             make(map[string]map[string]string),
		inScopeNamespaces:           make(map[string]bool),
		namespaceLabelFetchAt:       make(map[string]time.Time),
		namespaceLabelFetchInFlight: make(map[string]chan struct{}),
		unmanagedPods:               make(map[string]unmanagedPodUsage),
		unmanagedNodeAgg:            make(map[string]*unmanagedNodeAggState),
	}
	s.infraWriter = newOrderedLogWriter(&s.infraLog, cfg.InfraFile, s.recordIOError)
	s.workflowsWriter = newOrderedLogWriter(&s.workflowsLog, cfg.WorkflowsFile, s.recordIOError)
	s.execTimeWriter = newOrderedLogWriter(&s.execTimeLog, cfg.ExecutionTimeFile, s.recordIOError)
	return s
}

func (s *Scraper) recordIOError(err error) {
	if err == nil {
		return
	}
	s.mu.Lock()
	if s.ioErr == nil {
		s.ioErr = err
	}
	cancel := s.cancelRun
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (s *Scraper) ioError() error {
	s.mu.Lock()
	recorded := s.ioErr
	s.mu.Unlock()
	var errs []error
	if recorded != nil {
		errs = append(errs, recorded)
	}
	if sErr := SanitizeError(s.hasher); sErr != nil && !errors.Is(recorded, sErr) {
		errs = append(errs, sErr)
	}
	for _, l := range []*JSONEventLog{s.infraLog, s.workflowsLog, s.execTimeLog} {
		if l != nil {
			if err := l.Err(); err != nil && !errors.Is(recorded, err) {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}

func (s *Scraper) baseCtx() context.Context {
	s.mu.Lock()
	ctx := s.runCtx
	s.mu.Unlock()
	if ctx != nil {
		return ctx
	}
	return context.Background()
}

func (s *Scraper) getStartupTime() time.Time {
	s.mu.Lock()
	t := s.startupTime
	s.mu.Unlock()
	return t
}

func (s *Scraper) allocInfraSeqLocked() uint64 {
	seq := s.nextInfraSeq
	s.nextInfraSeq++
	return seq
}

func (s *Scraper) allocWorkflowSeqLocked() uint64 {
	seq := s.nextWorkflowSeq
	s.nextWorkflowSeq++
	return seq
}

func (s *Scraper) allocExecTimeSeqLocked() uint64 {
	seq := s.nextExecTimeSeq
	s.nextExecTimeSeq++
	return seq
}

func (s *Scraper) commitInfraEvents(seq uint64, label string, events []InfraEvent) {
	s.infraWriter.commit(seq, label, marshalEvents(events, label, s.recordIOError))
}

func (s *Scraper) commitWorkflowEvents(seq uint64, label string, events []WorkflowEvent) {
	s.workflowsWriter.commit(seq, label, marshalEvents(events, label, s.recordIOError))
}

func (s *Scraper) commitExecTimeEvents(seq uint64, label string, events []ExecutionTimeEvent) {
	s.execTimeWriter.commit(seq, label, marshalEvents(events, label, s.recordIOError))
}

func (s *Scraper) logUnavailableOnce(kind, action string, err error) {
	s.mu.Lock()
	already := s.loggedUnavailable[kind]
	if !already {
		s.loggedUnavailable[kind] = true
	}
	s.unavailableUntil[kind] = time.Now().UTC().Add(watchUnavailableBackoff)
	s.mu.Unlock()
	if already {
		return
	}
	if apierrors.IsForbidden(err) {
		log.Printf("WARN RBAC forbidden (403) while %s %s; will retry periodically (%v)", action, kind, err)
	} else if apierrors.IsNotFound(err) {
		log.Printf("INFO resource/CRD %s not found (404) while %s; will retry periodically", kind, action)
	}
}

func (s *Scraper) clearUnavailable(kind string) {
	s.mu.Lock()
	delete(s.loggedUnavailable, kind)
	delete(s.unavailableUntil, kind)
	s.mu.Unlock()
}

func (s *Scraper) setWatchActive(kind string, active bool) {
	s.mu.Lock()
	if active {
		s.activeWatchKinds[kind] = true
	} else {
		delete(s.activeWatchKinds, kind)
	}
	s.mu.Unlock()
}

func (s *Scraper) shouldPeriodicScrapeKind(kind string) bool {
	now := time.Now().UTC()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.activeWatchKinds[kind] {
		return false
	}
	if until, ok := s.unavailableUntil[kind]; ok && now.Before(until) {
		return false
	}
	return true
}

func (s *Scraper) addPodGroupMemberLocked(ns, pgName, podName string) {
	if ns == "" || pgName == "" || podName == "" {
		return
	}
	pgKey := "PodGroup/" + ns + "/" + pgName
	podWfKey := "Pod/" + ns + "/" + podName
	members := s.podGroupToPods[pgKey]
	if members == nil {
		members = make(map[string]struct{})
		s.podGroupToPods[pgKey] = members
	}
	members[podWfKey] = struct{}{}
}

func (s *Scraper) removePodGroupMemberLocked(ns, pgName, podName string) int {
	if ns == "" || pgName == "" || podName == "" {
		return 0
	}
	pgKey := "PodGroup/" + ns + "/" + pgName
	podWfKey := "Pod/" + ns + "/" + podName
	members := s.podGroupToPods[pgKey]
	if members == nil {
		return 0
	}
	delete(members, podWfKey)
	if len(members) == 0 {
		delete(s.podGroupToPods, pgKey)
		return 0
	}
	return len(members)
}

func (s *Scraper) isDuplicateInfraDeleteLocked(delMap map[string]infraTombstone, key string, eventRV uint64, now time.Time) bool {
	if len(delMap) == 0 {
		return false
	}
	tomb, ok := delMap[key]
	if !ok {
		return false
	}
	ttl := s.tombstoneRetention
	if ttl <= 0 {
		ttl = defaultTombstoneRetention
	}
	if !tomb.deletedAt.IsZero() && now.Sub(tomb.deletedAt) > ttl {
		delete(delMap, key)
		return false
	}
	if eventRV > 0 && tomb.rv > 0 {
		return eventRV <= tomb.rv
	}
	return true
}

func (s *Scraper) setReplicaSetDeploymentLocked(rsKey, ns, rsName, depName, depUID string) {
	s.replicaSetToDeployment[rsKey] = depName
	if depUID != "" {
		s.replicaSetToDeploymentUID[rsKey] = depUID
	} else {
		delete(s.replicaSetToDeploymentUID, rsKey)
	}
	delete(s.nonDeploymentReplicaSets, rsKey)
	if ns != "" && rsName != "" {
		nsSet := s.replicaSetsByNS[ns]
		if nsSet == nil {
			nsSet = make(map[string]struct{})
			s.replicaSetsByNS[ns] = nsSet
		}
		nsSet[rsName] = struct{}{}
	}
}

func (s *Scraper) deleteReplicaSetLocked(rsKey, ns, rsName string) {
	delete(s.replicaSetToDeployment, rsKey)
	delete(s.replicaSetToDeploymentUID, rsKey)
	delete(s.nonDeploymentReplicaSets, rsKey)
	if nsSet := s.replicaSetsByNS[ns]; nsSet != nil {
		delete(nsSet, rsName)
		if len(nsSet) == 0 {
			delete(s.replicaSetsByNS, ns)
		}
	}
	if pods := s.replicaSetToPods[rsKey]; len(pods) == 0 {
		delete(s.replicaSetToPods, rsKey)
	}
}

func (s *Scraper) setPodReplicaSetLocked(podKey, ns, rsName string) {
	if prevRS := s.podToReplicaSet[podKey]; prevRS != "" && prevRS != rsName {
		prevKey := ns + "/" + prevRS
		if pods := s.replicaSetToPods[prevKey]; pods != nil {
			delete(pods, podKey)
			if len(pods) == 0 {
				delete(s.replicaSetToPods, prevKey)
			}
		}
	}
	s.podToReplicaSet[podKey] = rsName
	rsKey := ns + "/" + rsName
	pods := s.replicaSetToPods[rsKey]
	if pods == nil {
		pods = make(map[string]struct{})
		s.replicaSetToPods[rsKey] = pods
	}
	pods[podKey] = struct{}{}
}

func (s *Scraper) cleanupPodOwnershipLocked(podKey string) {
	if rsName := s.podToReplicaSet[podKey]; rsName != "" {
		if ns, _, ok := strings.Cut(podKey, "/"); ok {
			rsKey := ns + "/" + rsName
			if pods := s.replicaSetToPods[rsKey]; pods != nil {
				delete(pods, podKey)
				if len(pods) == 0 {
					delete(s.replicaSetToPods, rsKey)
				}
			}
		}
		delete(s.podToReplicaSet, podKey)
	}
	delete(s.podToDeployment, podKey)
	delete(s.podToDeploymentUID, podKey)
	delete(s.nonDeploymentPods, podKey)
}

func recordDeletedUIDLocked(dst map[string]string, uid, nsName string) {
	if dst == nil || uid == "" {
		return
	}
	if len(dst) >= maxDeletedDeploymentUID {
		// Evict oldest arbitrary chunk to keep memory bounded on long-lived clusters.
		removed := 0
		for k := range dst {
			delete(dst, k)
			removed++
			if removed >= maxDeletedDeploymentUID/4 {
				break
			}
		}
	}
	dst[uid] = nsName
}

func (s *Scraper) recordDeletedDeploymentUIDLocked(uid, depNSName string) {
	recordDeletedUIDLocked(s.deletedDeploymentUIDs, uid, depNSName)
}

func (s *Scraper) pruneDeletedPodUIDsLocked(now time.Time) {
	cutoff := now.Add(-deletedPodUIDRetention)
	for k, ts := range s.deletedPodUIDs {
		if ts.Before(cutoff) {
			delete(s.deletedPodUIDs, k)
		}
	}
}

type initialStartupSnapshot struct {
	configPayload      map[string]any
	hasConfig          bool
	nodes              []corev1.Node
	nodesStart         time.Time
	nodesRV            string
	hasNodes           bool
	namespaces         []corev1.Namespace
	namespacesStart    time.Time
	namespacesRV       uint64
	namespacesRVStr    string
	hasNamespaces      bool
	clusterQueues      []kueuev1beta2.ClusterQueue
	clusterQueuesStart time.Time
	clusterQueuesRV    string
	hasClusterQueues   bool
	cohorts            []kueuev1beta2.Cohort
	cohortsStart       time.Time
	cohortsRV          string
	hasCohorts         bool
	localQueues        []kueuev1beta2.LocalQueue
	localQueuesStart   time.Time
	localQueuesRV      string
	hasLocalQueues     bool
	resourceFlavors    []kueuev1beta2.ResourceFlavor
	resourceFlavorsAt  time.Time
	resourceFlavorsRV  string
	hasResourceFlavors bool
	topologies         []kueuev1beta2.Topology
	topologiesAt       time.Time
	topologiesRV       string
	hasTopologies      bool
	workloads          []kueuev1beta2.Workload
	workloadsRV        string
	jobSets            []jobsetv1alpha2.JobSet
	jobSetsRV          string
	jobs               []batchv1.Job
	jobsRV             string
	deployments        []appsv1.Deployment
	deploymentsRV      string
	replicaSets        []appsv1.ReplicaSet
	replicaSetsRV      string
	pods               []corev1.Pod
	podsStart          time.Time
	podsRV             string
	podsListRV         uint64
	rayJobs            []unstructured.Unstructured
	rayJobsRV          string
	lwsList            []unstructured.Unstructured
	lwsRV              string
	rayClusters        []unstructured.Unstructured
	rayClustersRV      string
}

func (s *Scraper) preindexWorkflowMetaLocked(kind, rawName, ns, apiVersion string, meta metav1.Object, managedBy string) {
	if meta == nil || rawName == "" {
		return
	}
	wfKey := kind + "/" + ns + "/" + rawName
	if meta.GetUID() != "" && kind != "PodGroup" {
		s.ownerUIDs[wfKey] = string(meta.GetUID())
	}
	prebuiltWl := ExtractPrebuiltWorkloadName(meta)
	origin := ExtractMultiKueueOrigin(meta)
	originUID := ExtractMultiKueueOriginUID(meta)

	if prebuiltWl != "" {
		pbKey := ns + "/" + prebuiltWl
		s.prebuiltWorkloadToOwner[pbKey] = workloadOwnerRef{
			kind:       kind,
			name:       rawName,
			apiVersion: apiVersion,
		}
		s.ownerToWorkload[wfKey] = prebuiltWl
	}

	mk := s.ownerMultiKueue[wfKey]
	if prebuiltWl != "" && mk.prebuiltWorkloadName == "" {
		mk.prebuiltWorkloadName = prebuiltWl
	}
	if prebuiltWl != "" && mk.workloadName == "" {
		mk.workloadName = prebuiltWl
	}
	if managedBy != "" && mk.managedBy == "" {
		mk.managedBy = managedBy
	}
	if origin != "" && mk.multiKueueOrigin == "" {
		mk.multiKueueOrigin = origin
	}
	if originUID != "" && mk.multiKueueOriginUID == "" {
		mk.multiKueueOriginUID = originUID
	} else if mk.multiKueueOriginUID == "" && meta.GetUID() != "" && managedBy == KueueMultiKueueControllerName {
		mk.multiKueueOriginUID = string(meta.GetUID())
	}
	if mk.workloadName != "" || mk.prebuiltWorkloadName != "" || mk.managedBy != "" ||
		mk.multiKueueOrigin != "" || mk.multiKueueOriginUID != "" ||
		mk.assignedClusterName != "" || len(mk.nominatedClusterNames) > 0 {
		s.ownerMultiKueue[wfKey] = mk
	}
	if origin != "" && prebuiltWl != "" && s.workloadOrigin[ns+"/"+prebuiltWl] == "" {
		s.workloadOrigin[ns+"/"+prebuiltWl] = origin
	}

	if ann := meta.GetAnnotations(); len(ann) > 0 {
		trueDur := parsePositiveFloatAnnotation(ann, "kueue-optimizer.gke.io/true-execution-time-seconds")
		missingMult := parsePositiveFloatAnnotation(ann, "kueue-optimizer.gke.io/missing-duration-multiplier")
		if trueDur != nil || missingMult != nil {
			h := s.ownerDurationHints[wfKey]
			if trueDur != nil && h.trueDurationSeconds == nil {
				h.trueDurationSeconds = trueDur
			}
			if missingMult != nil && h.missingDurationMultiplier == nil {
				h.missingDurationMultiplier = missingMult
			}
			s.ownerDurationHints[wfKey] = h
		}
	}
}

func (s *Scraper) listInitialDynamic(ctx context.Context, gvr schema.GroupVersionResource, kindName string) ([]unstructured.Unstructured, string) {
	if s.dynamicClient == nil || ctx.Err() != nil {
		return nil, ""
	}
	list, err := s.dynamicClient.Resource(gvr).Namespace(metav1.NamespaceAll).List(ctx, metav1.ListOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) || apierrors.IsForbidden(err) {
			s.logUnavailableOnce(kindName, "listing", err)
		} else {
			log.Printf("WARN failed to list %s at startup: %v", kindName, err)
		}
		return nil, ""
	}
	s.clearUnavailable(kindName)
	sort.Slice(list.Items, func(i, j int) bool {
		return compareMetaOrder(&list.Items[i], &list.Items[j])
	})
	return list.Items, listRVOrZero(list.GetResourceVersion())
}

// collectInitialStartupPhaseA lists every startup resource ONCE and warms all cross-reference
// maps (namespace labels, Deployment/ReplicaSet/Pod ownership, prebuilt workloads, parent/child
// mappings, duration hints, and MultiKueue metadata) without emitting any events yet.
func (s *Scraper) collectInitialStartupPhaseA(ctx context.Context) initialStartupSnapshot {
	var snap initialStartupSnapshot

	// 1. Fetch Kueue Configuration once (populates manageJobsWithoutQueueName & managedJobsNamespaceSelector).
	if payload, hasCfg := s.fetchKueueConfiguration(ctx); hasCfg {
		snap.configPayload = payload
		snap.hasConfig = true
	}
	s.logNamespaceScopeSelector(true)

	// 2. List Namespaces once so s.namespaceLabels is warm before t0 workflow discovery.
	if s.kubeClient != nil && ctx.Err() == nil {
		snap.namespacesStart = time.Now().UTC()
		if nsList, err := s.kubeClient.CoreV1().Namespaces().List(ctx, metav1.ListOptions{}); err == nil && nsList != nil {
			snap.namespaces = nsList.Items
			snap.namespacesRV = parseResourceVersion(nsList.ResourceVersion)
			snap.namespacesRVStr = listRVOrZero(nsList.ResourceVersion)
			snap.hasNamespaces = true
			nsLblMap := make(map[string]map[string]string, len(nsList.Items))
			for i := range nsList.Items {
				ns := &nsList.Items[i]
				lblCopy := make(map[string]string, len(ns.Labels)+1)
				for k, v := range ns.Labels {
					lblCopy[k] = v
				}
				lblCopy["kubernetes.io/metadata.name"] = ns.Name
				nsLblMap[ns.Name] = lblCopy
			}
			s.mu.Lock()
			s.namespaceLabels = nsLblMap
			s.mu.Unlock()
		} else if err != nil {
			log.Printf("WARN failed to list Namespaces at startup: %v", err)
		}

		snap.nodesStart = time.Now().UTC()
		if nodeList, err := s.kubeClient.CoreV1().Nodes().List(ctx, metav1.ListOptions{}); err == nil && nodeList != nil {
			snap.nodes = nodeList.Items
			snap.nodesRV = nodeList.ResourceVersion
			snap.hasNodes = true
		} else if err != nil {
			log.Printf("WARN failed to list Nodes at startup: %v", err)
		}
	}

	// 3. List Deployments, ReplicaSets, and Pods ONCE each and index ownership maps.
	if s.kubeClient != nil && ctx.Err() == nil {
		if depList, err := s.kubeClient.AppsV1().Deployments("").List(ctx, metav1.ListOptions{}); err == nil && depList != nil {
			sort.Slice(depList.Items, func(i, j int) bool { return compareMetaOrder(&depList.Items[i], &depList.Items[j]) })
			snap.deployments = depList.Items
			snap.deploymentsRV = listRVOrZero(depList.ResourceVersion)
		} else if err != nil {
			log.Printf("WARN failed to list Deployments at startup: %v", err)
		}

		if rsList, err := s.kubeClient.AppsV1().ReplicaSets("").List(ctx, metav1.ListOptions{}); err == nil && rsList != nil {
			snap.replicaSets = rsList.Items
			snap.replicaSetsRV = listRVOrZero(rsList.ResourceVersion)
		} else if err != nil {
			log.Printf("WARN failed to list ReplicaSets at startup: %v", err)
		}

		snap.podsStart = time.Now().UTC()
		if podList, err := s.kubeClient.CoreV1().Pods("").List(ctx, metav1.ListOptions{}); err == nil && podList != nil {
			sort.Slice(podList.Items, func(i, j int) bool { return compareMetaOrder(&podList.Items[i], &podList.Items[j]) })
			items := podList.Items
			if items == nil {
				// Distinguish a successful 0-pod list from an unpopulated/failed list so startup
				// does not issue a redundant second Pods().List().
				items = []corev1.Pod{}
			}
			snap.pods = items
			snap.podsRV = listRVOrZero(podList.ResourceVersion)
			snap.podsListRV = parseResourceVersion(podList.ResourceVersion)
		} else if err != nil {
			log.Printf("WARN failed to list Pods at startup: %v", err)
		}
	}

	// 4. List parent/child workflows and Kueue Workloads ONCE each.
	if s.jobsetClient != nil && ctx.Err() == nil {
		if list, err := s.jobsetClient.JobsetV1alpha2().JobSets("").List(ctx, metav1.ListOptions{}); err == nil && list != nil {
			s.clearUnavailable("JobSet")
			sort.Slice(list.Items, func(i, j int) bool { return compareMetaOrder(&list.Items[i], &list.Items[j]) })
			snap.jobSets = list.Items
			snap.jobSetsRV = listRVOrZero(list.ResourceVersion)
		} else if err != nil {
			if apierrors.IsNotFound(err) || apierrors.IsForbidden(err) {
				s.logUnavailableOnce("JobSet", "listing", err)
			} else {
				log.Printf("WARN failed to list JobSets at startup: %v", err)
			}
		}
	}

	if s.kubeClient != nil && ctx.Err() == nil {
		if list, err := s.kubeClient.BatchV1().Jobs("").List(ctx, metav1.ListOptions{}); err == nil && list != nil {
			sort.Slice(list.Items, func(i, j int) bool { return compareMetaOrder(&list.Items[i], &list.Items[j]) })
			snap.jobs = list.Items
			snap.jobsRV = listRVOrZero(list.ResourceVersion)
		} else if err != nil {
			log.Printf("WARN failed to list Jobs at startup: %v", err)
		}
	}

	if s.dynamicClient != nil && ctx.Err() == nil {
		snap.rayJobs, snap.rayJobsRV = s.listInitialDynamic(ctx, rayJobGVR, "RayJob")
		snap.lwsList, snap.lwsRV = s.listInitialDynamic(ctx, lwsGVR, "LeaderWorkerSet")
		snap.rayClusters, snap.rayClustersRV = s.listInitialDynamic(ctx, rayClusterGVR, "RayCluster")
	}

	if s.kueueClient != nil && ctx.Err() == nil {
		if list, err := s.kueueClient.KueueV1beta2().Workloads("").List(ctx, metav1.ListOptions{}); err == nil && list != nil {
			s.clearUnavailable("Workload")
			sort.Slice(list.Items, func(i, j int) bool { return compareMetaOrder(&list.Items[i], &list.Items[j]) })
			snap.workloads = list.Items
			snap.workloadsRV = listRVOrZero(list.ResourceVersion)
		} else if err != nil {
			if apierrors.IsNotFound(err) || apierrors.IsForbidden(err) {
				s.logUnavailableOnce("Workload", "listing", err)
			} else {
				log.Printf("WARN failed to list Kueue Workloads at startup: %v", err)
			}
		}

		// List Kueue queues/cohorts/flavors once during Phase A so protected names are registered
		// before Phase B emits any t0 events (and reuse these slices in scrapeInitialInfraAt).
		snap.clusterQueuesStart = time.Now().UTC()
		if list, err := s.kueueClient.KueueV1beta2().ClusterQueues().List(ctx, metav1.ListOptions{}); err == nil && list != nil {
			s.clearUnavailable("ClusterQueue")
			snap.clusterQueues = list.Items
			snap.clusterQueuesRV = list.ResourceVersion
			snap.hasClusterQueues = true
		} else if err != nil {
			if apierrors.IsNotFound(err) || apierrors.IsForbidden(err) {
				s.logUnavailableOnce("ClusterQueue", "listing", err)
			} else {
				log.Printf("WARN failed to list ClusterQueues at startup: %v", err)
			}
		}

		snap.cohortsStart = time.Now().UTC()
		if list, err := s.kueueClient.KueueV1beta2().Cohorts().List(ctx, metav1.ListOptions{}); err == nil && list != nil {
			s.clearUnavailable("Cohort")
			snap.cohorts = list.Items
			snap.cohortsRV = list.ResourceVersion
			snap.hasCohorts = true
		} else if err != nil {
			if apierrors.IsNotFound(err) || apierrors.IsForbidden(err) {
				s.logUnavailableOnce("Cohort", "listing", err)
			} else {
				log.Printf("WARN failed to list Cohorts at startup: %v", err)
			}
		}

		snap.localQueuesStart = time.Now().UTC()
		if list, err := s.kueueClient.KueueV1beta2().LocalQueues("").List(ctx, metav1.ListOptions{}); err == nil && list != nil {
			s.clearUnavailable("LocalQueue")
			snap.localQueues = list.Items
			snap.localQueuesRV = list.ResourceVersion
			snap.hasLocalQueues = true
		} else if err != nil {
			if apierrors.IsNotFound(err) || apierrors.IsForbidden(err) {
				s.logUnavailableOnce("LocalQueue", "listing", err)
			} else {
				log.Printf("WARN failed to list LocalQueues at startup: %v", err)
			}
		}

		snap.resourceFlavorsAt = time.Now().UTC()
		if list, err := s.kueueClient.KueueV1beta2().ResourceFlavors().List(ctx, metav1.ListOptions{}); err == nil && list != nil {
			s.clearUnavailable("ResourceFlavor")
			snap.resourceFlavors = list.Items
			snap.resourceFlavorsRV = list.ResourceVersion
			snap.hasResourceFlavors = true
		} else if err != nil {
			if apierrors.IsNotFound(err) || apierrors.IsForbidden(err) {
				s.logUnavailableOnce("ResourceFlavor", "listing", err)
			} else {
				log.Printf("WARN failed to list ResourceFlavors at startup: %v", err)
			}
		}

		snap.topologiesAt = time.Now().UTC()
		if list, err := s.kueueClient.KueueV1beta2().Topologies().List(ctx, metav1.ListOptions{}); err == nil && list != nil {
			s.clearUnavailable("Topology")
			snap.topologies = list.Items
			snap.topologiesRV = list.ResourceVersion
			snap.hasTopologies = true
		} else if err != nil {
			if apierrors.IsNotFound(err) || apierrors.IsForbidden(err) {
				s.logUnavailableOnce("Topology", "listing", err)
			} else {
				log.Printf("WARN failed to list Topologies at startup: %v", err)
			}
		}
	}

	// Exclude workflows/workloads in namespaces outside the Kueue-managed namespace scope before
	// registering protected names or pre-indexing cross-reference maps. Pods stay unfiltered in
	// snap.pods so out-of-scope running pods contribute per-node aggregate usage at t0.
	snap.deployments = filterSliceByNamespaceScope(s, snap.deployments, func(d *appsv1.Deployment) string { return d.Namespace })
	snap.replicaSets = filterSliceByNamespaceScope(s, snap.replicaSets, func(rs *appsv1.ReplicaSet) string { return rs.Namespace })
	snap.jobSets = filterSliceByNamespaceScope(s, snap.jobSets, func(js *jobsetv1alpha2.JobSet) string { return js.Namespace })
	snap.jobs = filterSliceByNamespaceScope(s, snap.jobs, func(j *batchv1.Job) string { return j.Namespace })
	snap.rayJobs = filterSliceByNamespaceScope(s, snap.rayJobs, func(u *unstructured.Unstructured) string { return u.GetNamespace() })
	snap.lwsList = filterSliceByNamespaceScope(s, snap.lwsList, func(u *unstructured.Unstructured) string { return u.GetNamespace() })
	snap.rayClusters = filterSliceByNamespaceScope(s, snap.rayClusters, func(u *unstructured.Unstructured) string { return u.GetNamespace() })
	snap.workloads = filterSliceByNamespaceScope(s, snap.workloads, func(wl *kueuev1beta2.Workload) string { return wl.Namespace })

	s.registerProtectedNamesFromStartup(&snap)

	// 5. Index all raw cross-reference metadata in memory before emitting any t0 events.
	s.mu.Lock()
	for i := range snap.deployments {
		d := &snap.deployments[i]
		if d.UID != "" {
			s.deploymentUIDToKey[string(d.UID)] = d.Namespace + "/" + d.Name
			s.activeDeploymentUID["Deployment/"+d.Namespace+"/"+d.Name] = string(d.UID)
		}
		s.preindexWorkflowMetaLocked("Deployment", d.Name, d.Namespace, "apps/v1", &d.ObjectMeta, "")
	}
	for i := range snap.replicaSets {
		rs := &snap.replicaSets[i]
		for _, ref := range rs.OwnerReferences {
			if ref.Kind == "Deployment" && ref.Name != "" {
				s.setReplicaSetDeploymentLocked(rs.Namespace+"/"+rs.Name, rs.Namespace, rs.Name, ref.Name, string(ref.UID))
				break
			}
		}
	}
	for i := range snap.pods {
		pod := &snap.pods[i]
		if !s.isNamespaceInScopeLocked(pod.Namespace) {
			continue
		}
		s.indexPodDeploymentOwnershipLocked(pod)
		if !IsTerminalPod(pod) && !hasParentWorkflowOwner(pod) {
			if pgName := ExtractPodGroupName(pod); pgName != "" {
				s.addPodGroupMemberLocked(pod.Namespace, pgName, pod.Name)
				if pod.UID != "" {
					s.ownerUIDs["Pod/"+pod.Namespace+"/"+pod.Name] = string(pod.UID)
				}
				s.preindexWorkflowMetaLocked("PodGroup", pgName, pod.Namespace, "v1", &pod.ObjectMeta, "")
			} else {
				s.preindexWorkflowMetaLocked("Pod", pod.Name, pod.Namespace, "v1", &pod.ObjectMeta, "")
			}
		}
	}
	for i := range snap.jobSets {
		js := &snap.jobSets[i]
		if isTerminalJobSet(js) {
			continue
		}
		if lq := ExtractLocalQueueName(js); lq != "" {
			s.jobSetQueues[js.Namespace+"/"+js.Name] = lq
		}
		var managedBy string
		if js.Spec.ManagedBy != nil {
			managedBy = *js.Spec.ManagedBy
		}
		s.preindexWorkflowMetaLocked("JobSet", js.Name, js.Namespace, jobsetv1alpha2.GroupVersion.String(), &js.ObjectMeta, managedBy)
	}
	for i := range snap.jobs {
		job := &snap.jobs[i]
		if isTerminalBatchJob(job) {
			continue
		}
		var parentJS string
		for _, ref := range job.OwnerReferences {
			if ref.Kind == "JobSet" {
				parentJS = ref.Name
				break
			}
		}
		if parentJS == "" && job.Labels != nil {
			parentJS = job.Labels["jobset.sigs.k8s.io/jobset-name"]
		}
		if parentJS != "" {
			s.jobToJobSet[job.Namespace+"/"+job.Name] = parentJS
		}
		var managedBy string
		if job.Spec.ManagedBy != nil {
			managedBy = *job.Spec.ManagedBy
		}
		s.preindexWorkflowMetaLocked("Job", job.Name, job.Namespace, "batch/v1", &job.ObjectMeta, managedBy)
	}
	for i := range snap.rayJobs {
		var rj rayv1.RayJob
		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(snap.rayJobs[i].Object, &rj); err != nil || isTerminalRayJob(&rj) {
			continue
		}
		var managedBy string
		if rj.Spec.ManagedBy != nil {
			managedBy = *rj.Spec.ManagedBy
		}
		s.preindexWorkflowMetaLocked("RayJob", rj.Name, rj.Namespace, rayv1.GroupVersion.String(), &rj.ObjectMeta, managedBy)
	}
	for i := range snap.lwsList {
		var lws leaderworkersetv1.LeaderWorkerSet
		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(snap.lwsList[i].Object, &lws); err != nil {
			continue
		}
		if lws.UID != "" {
			s.activeLWSUID["LeaderWorkerSet/"+lws.Namespace+"/"+lws.Name] = string(lws.UID)
		}
		s.preindexWorkflowMetaLocked("LeaderWorkerSet", lws.Name, lws.Namespace, leaderworkersetv1.GroupVersion.String(), &lws.ObjectMeta, "")
	}
	for i := range snap.rayClusters {
		var rc rayv1.RayCluster
		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(snap.rayClusters[i].Object, &rc); err != nil {
			continue
		}
		for _, ref := range rc.OwnerReferences {
			if ref.Kind == "RayJob" && ref.Name != "" {
				s.rayClusterToRayJob[rc.Namespace+"/"+rc.Name] = ref.Name
				break
			}
		}
		var managedBy string
		if rc.Spec.ManagedBy != nil {
			managedBy = *rc.Spec.ManagedBy
		}
		s.preindexWorkflowMetaLocked("RayCluster", rc.Name, rc.Namespace, rayv1.GroupVersion.String(), &rc.ObjectMeta, managedBy)
	}
	s.mu.Unlock()

	return snap
}

func registerClusterQueueProtectedNames(h SensitiveDataHasher, cq *kueuev1beta2.ClusterQueue) {
	if cq == nil || !isFullAnonymization(h) {
		return
	}
	registerProtectedName(h, "ClusterQueue", cq.Name)
	if cq.Spec.CohortName != "" {
		registerProtectedName(h, "Cohort", string(cq.Spec.CohortName))
	}
	for i := range cq.Spec.ResourceGroups {
		for j := range cq.Spec.ResourceGroups[i].Flavors {
			registerProtectedName(h, "ResourceFlavor", string(cq.Spec.ResourceGroups[i].Flavors[j].Name))
		}
	}
	if cq.Spec.AdmissionChecksStrategy != nil {
		for i := range cq.Spec.AdmissionChecksStrategy.AdmissionChecks {
			for _, flv := range cq.Spec.AdmissionChecksStrategy.AdmissionChecks[i].OnFlavors {
				if flv != "" {
					registerProtectedName(h, "ResourceFlavor", string(flv))
				}
			}
		}
	}
}

func registerCohortProtectedNames(h SensitiveDataHasher, cohort *kueuev1beta2.Cohort) {
	if cohort == nil || !isFullAnonymization(h) {
		return
	}
	registerProtectedName(h, "Cohort", cohort.Name)
	if cohort.Spec.ParentName != "" {
		registerProtectedName(h, "Cohort", string(cohort.Spec.ParentName))
	}
	for i := range cohort.Spec.ResourceGroups {
		for j := range cohort.Spec.ResourceGroups[i].Flavors {
			registerProtectedName(h, "ResourceFlavor", string(cohort.Spec.ResourceGroups[i].Flavors[j].Name))
		}
	}
}

func (s *Scraper) registerProtectedNamesFromStartup(snap *initialStartupSnapshot) {
	if snap == nil || !isFullAnonymization(s.hasher) {
		return
	}
	for i := range snap.nodes {
		registerProtectedName(s.hasher, "Node", snap.nodes[i].Name)
	}
	// Register all Namespaces and LocalQueues unconditionally (even when out of scope) so their names
	// never leak in plaintext if referenced by unmapped labels/taints/selectors on in-scope objects
	// and remain consistently hashed if a namespace enters scope mid-run.
	for i := range snap.namespaces {
		registerProtectedName(s.hasher, "Namespace", snap.namespaces[i].Name)
	}
	for i := range snap.clusterQueues {
		registerClusterQueueProtectedNames(s.hasher, &snap.clusterQueues[i])
	}
	for i := range snap.cohorts {
		registerCohortProtectedNames(s.hasher, &snap.cohorts[i])
	}
	for i := range snap.localQueues {
		lq := &snap.localQueues[i]
		registerProtectedName(s.hasher, "LocalQueue", lq.Name)
		registerProtectedName(s.hasher, "Namespace", lq.Namespace)
		if lq.Spec.ClusterQueue != "" {
			registerProtectedName(s.hasher, "ClusterQueue", string(lq.Spec.ClusterQueue))
		}
	}
	for i := range snap.resourceFlavors {
		rf := &snap.resourceFlavors[i]
		registerProtectedName(s.hasher, "ResourceFlavor", rf.Name)
		if rf.Spec.TopologyName != nil && *rf.Spec.TopologyName != "" {
			registerProtectedName(s.hasher, "Topology", string(*rf.Spec.TopologyName))
		}
	}
	for i := range snap.topologies {
		registerProtectedName(s.hasher, "Topology", snap.topologies[i].Name)
	}
}

func writeFileAtomic(path string, data []byte, perm os.FileMode) error {
	if path == "" {
		return nil
	}
	dir := filepath.Dir(path)
	if dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return fmt.Errorf("create directory for %s: %w", path, err)
		}
	} else {
		dir = "."
	}
	if info, err := os.Lstat(path); err == nil && info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("refusing to overwrite symlink %s", path)
	}
	f, err := os.CreateTemp(dir, "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return fmt.Errorf("create temp file for %s: %w", path, err)
	}
	tmpPath := f.Name()
	cleanupTmp := func() {
		_ = f.Close()
		_ = os.Remove(tmpPath)
	}
	if err := f.Chmod(perm); err != nil {
		cleanupTmp()
		return fmt.Errorf("chmod temp file %s: %w", tmpPath, err)
	}
	if _, err := f.Write(data); err != nil {
		cleanupTmp()
		return fmt.Errorf("write temp file %s: %w", tmpPath, err)
	}
	if err := f.Sync(); err != nil {
		cleanupTmp()
		return fmt.Errorf("sync temp file %s: %w", tmpPath, err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("close temp file %s: %w", tmpPath, err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("rename file %s -> %s: %w", tmpPath, path, err)
	}
	return nil
}

func writeReadyMarkerFile(path string, t0 time.Time, clusterName string) error {
	if path == "" {
		return nil
	}
	doc := struct {
		Ready       bool      `json:"ready"`
		T0          time.Time `json:"t0"`
		ClusterName string    `json:"clusterName,omitempty"`
	}{
		Ready:       true,
		T0:          t0.UTC(),
		ClusterName: clusterName,
	}
	raw, err := json.Marshal(doc)
	if err != nil {
		return fmt.Errorf("marshal ready marker: %w", err)
	}
	raw = append(raw, '\n')
	return writeFileAtomic(path, raw, 0o600)
}

// Run performs a two-phase deterministic startup barrier (Phase A: single-list metadata indexing;
// Phase B: unified-t0 event emission with all cross-reference maps warm), flushes logs, opens
// real-time watch loops resuming from the captured ResourceVersions, writes the optional
// KUEUE_OPTIMIZER_READY_FILE readiness marker once initial watchers are open, and scrapes
// periodically every cfg.Interval until ctx is canceled.
func (s *Scraper) Run(ctx context.Context) error {
	runCtx, cancelRun := context.WithCancel(ctx)
	startupTime := time.Now().UTC()
	s.mu.Lock()
	s.startupTime = startupTime
	s.runCtx = runCtx
	s.cancelRun = cancelRun
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		s.runCtx = nil
		s.cancelRun = nil
		s.mu.Unlock()
		cancelRun()
	}()

	if s.cfg.ReadyFile != "" {
		// Remove any stale readiness marker from an earlier run in the same Pod (e.g., shared /tmp emptyDir).
		if err := os.Remove(s.cfg.ReadyFile); err != nil && !os.IsNotExist(err) {
			log.Printf("WARN failed to remove stale ready marker %s: %v", s.cfg.ReadyFile, err)
		}
	}

	// Phase A: List all startup objects ONCE and warm all cross-reference maps in memory.
	snap := s.collectInitialStartupPhaseA(runCtx)

	// Phase B: Emit t0 events deterministically at startupTime with all cross-reference maps warm.
	s.emitInitialWorkloads(snap.workloads, startupTime)

	for i := range snap.jobSets {
		s.handleJobSetWatchEventAt(watch.Added, &snap.jobSets[i], startupTime, true)
	}
	for i := range snap.rayJobs {
		s.handleRayJobUnstructuredAt(watch.Added, &snap.rayJobs[i], startupTime, true)
	}
	for i := range snap.jobs {
		s.handleJobWatchEventAt(watch.Added, &snap.jobs[i], startupTime, true)
	}
	for i := range snap.deployments {
		s.handleDeploymentWatchEventAt(watch.Added, &snap.deployments[i], startupTime)
	}
	for i := range snap.lwsList {
		s.handleLeaderWorkerSetUnstructuredAt(watch.Added, &snap.lwsList[i], startupTime, true)
	}
	for i := range snap.rayClusters {
		s.handleRayClusterUnstructuredAt(watch.Added, &snap.rayClusters[i], startupTime, true)
	}
	for i := range snap.pods {
		s.handleStandalonePodWorkflowEventAt(watch.Added, &snap.pods[i], startupTime, true)
	}
	if err := s.ioError(); err != nil {
		return err
	}

	// Emit initial infrastructure + scheduled pods once at startupTime (reusing pre-listed
	// Nodes, Namespaces, pre-fetched Kueue Configuration, and pre-listed Pods).
	rVs := s.scrapeInitialInfraAt(runCtx, startupTime, snap)

	// Extract only the ResourceVersion strings needed by Phase C watchers and zero snap so
	// watcher closures never pin Phase A slices (Pods, Nodes, Jobs, Workloads, etc.) on heap.
	nodesRV := rVs["Node"]
	namespacesRV := rVs["Namespace"]
	podsRV := snap.podsRV
	jobsRV := snap.jobsRV
	deploymentsRV := snap.deploymentsRV
	replicaSetsRV := snap.replicaSetsRV
	jobSetsRV := snap.jobSetsRV
	workloadsRV := snap.workloadsRV
	lwsRV := snap.lwsRV
	rayJobsRV := snap.rayJobsRV
	rayClustersRV := snap.rayClustersRV
	snap = initialStartupSnapshot{}

	if err := s.syncLogs(); err != nil {
		return s.ioError()
	}
	if err := s.ioError(); err != nil {
		return err
	}

	var wg sync.WaitGroup
	var readyWG sync.WaitGroup
	startWatcher := func(fn func(context.Context, func())) {
		wg.Add(1)
		readyWG.Add(1)
		var once sync.Once
		markReady := func() { once.Do(readyWG.Done) }
		go func() {
			defer wg.Done()
			defer markReady()
			fn(runCtx, markReady)
		}()
	}

	// Phase C: Start real-time watchers resuming from the initial ResourceVersions captured above.
	if s.kubeClient != nil {
		startWatcher(func(ctx context.Context, onReady func()) { s.watchNodesLoop(ctx, nodesRV, onReady) })
		startWatcher(func(ctx context.Context, onReady func()) { s.watchNamespacesLoop(ctx, namespacesRV, onReady) })
		startWatcher(func(ctx context.Context, onReady func()) { s.watchPodsLoop(ctx, podsRV, onReady) })
		startWatcher(func(ctx context.Context, onReady func()) { s.watchJobsLoop(ctx, jobsRV, onReady) })
		startWatcher(func(ctx context.Context, onReady func()) { s.watchDeploymentsLoop(ctx, deploymentsRV, onReady) })
		startWatcher(func(ctx context.Context, onReady func()) { s.watchReplicaSetsLoop(ctx, replicaSetsRV, onReady) })
	}
	if s.jobsetClient != nil {
		startWatcher(func(ctx context.Context, onReady func()) { s.watchJobSetsLoop(ctx, jobSetsRV, onReady) })
	}
	if s.kueueClient != nil {
		startWatcher(func(ctx context.Context, onReady func()) { s.watchWorkloadsLoop(ctx, workloadsRV, onReady) })
		for _, binding := range s.kueueInfraBindings() {
			bindingRV := rVs[binding.kind]
			startWatcher(func(ctx context.Context, onReady func()) { binding.watch(ctx, bindingRV, onReady) })
		}
	}
	if s.dynamicClient != nil {
		startWatcher(func(ctx context.Context, onReady func()) {
			s.watchDynamicResourceLoop(ctx, lwsGVR, "LeaderWorkerSet", lwsRV, onReady, s.handleLeaderWorkerSetUnstructuredAt)
		})
		startWatcher(func(ctx context.Context, onReady func()) {
			s.watchDynamicResourceLoop(ctx, rayJobGVR, "RayJob", rayJobsRV, onReady, s.handleRayJobUnstructuredAt)
		})
		startWatcher(func(ctx context.Context, onReady func()) {
			s.watchDynamicResourceLoop(ctx, rayClusterGVR, "RayCluster", rayClustersRV, onReady, s.handleRayClusterUnstructuredAt)
		})
	}

	// Wait briefly for initial Watch() streams to open (bounded so a slow/unreachable optional CRD
	// never blocks readiness), then write the optional readiness marker.
	readyDone := make(chan struct{})
	go func() {
		readyWG.Wait()
		close(readyDone)
	}()
	readyTimer := time.NewTimer(5 * time.Second)
	select {
	case <-readyDone:
	case <-runCtx.Done():
	case <-readyTimer.C:
	}
	readyTimer.Stop()

	if s.cfg.ReadyFile != "" && runCtx.Err() == nil {
		if err := writeReadyMarkerFile(s.cfg.ReadyFile, startupTime, s.cfg.ClusterName); err != nil {
			log.Printf("WARN failed to write ready marker %s: %v", s.cfg.ReadyFile, err)
		}
	}

	ticker := time.NewTicker(s.cfg.Interval)
	defer ticker.Stop()

	for {
		select {
		case <-runCtx.Done():
			wg.Wait()
			shutdownNow := time.Now().UTC()
			s.flushInFlightWorkloadsAsPartial(shutdownNow)
			s.flushUnmanagedNodeUsage(shutdownNow)
			syncErr := s.syncLogs()
			if err := s.ioError(); err != nil {
				return err
			}
			return syncErr
		case <-ticker.C:
			if runCtx.Err() != nil {
				continue
			}
			s.scrapePeriodicOnly(runCtx, time.Now().UTC())
		}
	}
}

func formatDictionaryLines(entries []DictionaryEntry) ([]byte, error) {
	var b strings.Builder
	for _, entry := range entries {
		if entry.Anonymized == "" || entry.Original == "" ||
			!isValidDictionaryLineValue(entry.Anonymized) ||
			strings.ContainsRune(entry.Anonymized, ' ') ||
			!isValidDictionaryLineValue(entry.Original) {
			return nil, fmt.Errorf("invalid dictionary entry (%q, %q): contains whitespace or control characters", entry.Anonymized, entry.Original)
		}
		_, _ = fmt.Fprintf(&b, "%s %s\n", entry.Anonymized, entry.Original)
	}
	return []byte(b.String()), nil
}

func writeDictionaryFileAtomic(path string, entries []DictionaryEntry) error {
	if path == "" {
		return nil
	}
	data, err := formatDictionaryLines(entries)
	if err != nil {
		return err
	}
	return writeFileAtomic(path, data, 0o600)
}

func appendDictionaryEntries(path string, newEntries []DictionaryEntry) (recreated bool, err error) {
	if path == "" || len(newEntries) == 0 {
		return false, nil
	}
	info, statErr := os.Lstat(path)
	if statErr != nil {
		if os.IsNotExist(statErr) {
			return true, nil
		}
		return false, fmt.Errorf("stat dictionary file %s: %w", path, statErr)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return false, fmt.Errorf("refusing to append to symlink dictionary file %s", path)
	}
	data, err := formatDictionaryLines(newEntries)
	if err != nil {
		return false, err
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return false, fmt.Errorf("open dictionary file %s for append: %w", path, err)
	}
	fInfo, fStatErr := f.Stat()
	if fStatErr != nil {
		_ = f.Close()
		return false, fmt.Errorf("fstat dictionary file %s: %w", path, fStatErr)
	}
	if !os.SameFile(info, fInfo) || !fInfo.Mode().IsRegular() {
		_ = f.Close()
		return false, fmt.Errorf("dictionary file %s changed concurrently or is not a regular file", path)
	}
	if fInfo.Mode().Perm() != 0o600 {
		if err := f.Chmod(0o600); err != nil {
			_ = f.Close()
			return false, fmt.Errorf("chmod dictionary file %s: %w", path, err)
		}
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return false, fmt.Errorf("append dictionary file %s: %w", path, err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return false, fmt.Errorf("sync dictionary file %s: %w", path, err)
	}
	if err := f.Close(); err != nil {
		return false, fmt.Errorf("close dictionary file %s: %w", path, err)
	}
	return false, nil
}

func (s *Scraper) syncDictionary() error {
	if s.cfg.DictionaryFile == "" {
		return nil
	}
	s.dictMu.Lock()
	defer s.dictMu.Unlock()
	if !s.dictWrittenOnce {
		delta, nextCursor := DictionaryNewEntriesSince(s.hasher, 0)
		if err := writeDictionaryFileAtomic(s.cfg.DictionaryFile, delta); err != nil {
			return err
		}
		s.lastDictCount = nextCursor
		s.dictWrittenOnce = true
		return nil
	}
	delta, nextCursor := DictionaryNewEntriesSince(s.hasher, s.lastDictCount)
	if len(delta) == 0 {
		return nil
	}
	needRecreate, err := appendDictionaryEntries(s.cfg.DictionaryFile, delta)
	if err != nil {
		return err
	}
	if needRecreate {
		fullEntries, fullCursor := DictionaryNewEntriesSince(s.hasher, 0)
		if err := writeDictionaryFileAtomic(s.cfg.DictionaryFile, fullEntries); err != nil {
			return err
		}
		s.lastDictCount = fullCursor
		return nil
	}
	s.lastDictCount = nextCursor
	return nil
}

func (s *Scraper) syncLogs() error {
	var errs []error
	for _, l := range []*JSONEventLog{s.infraLog, s.workflowsLog, s.execTimeLog} {
		if l != nil {
			if err := l.Sync(); err != nil {
				log.Printf("ERROR syncing %s: %v", l.path, err)
				s.recordIOError(err)
				errs = append(errs, err)
			}
		}
	}
	if err := s.syncDictionary(); err != nil {
		log.Printf("ERROR writing dictionary %s: %v", s.cfg.DictionaryFile, err)
		s.recordIOError(err)
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

func (s *Scraper) pruneExpiredTombstonesLocked(now time.Time) {
	ttl := s.tombstoneRetention
	if ttl <= 0 {
		ttl = defaultTombstoneRetention
	}
	cutoff := now.Add(-ttl)
	for k, tomb := range s.deletedPods {
		if !tomb.deletedAt.IsZero() && tomb.deletedAt.Before(cutoff) {
			delete(s.deletedPods, k)
		}
	}
	for kind, delMap := range s.deletedInfra {
		for k, tomb := range delMap {
			if !tomb.deletedAt.IsZero() && tomb.deletedAt.Before(cutoff) {
				delete(delMap, k)
			}
		}
		if len(delMap) == 0 {
			delete(s.deletedInfra, kind)
		}
	}
	s.pruneDeletedPodUIDsLocked(now)
	for ns, fetchedAt := range s.namespaceLabelFetchAt {
		if now.Sub(fetchedAt) >= 10*time.Second {
			delete(s.namespaceLabelFetchAt, ns)
		}
	}
	s.lastTombstonePrune = now
}

func (s *Scraper) maybePruneTombstonesLocked(now time.Time, mapLen int) {
	if mapLen <= tombstonePruneThreshold {
		return
	}
	ttl := s.tombstoneRetention
	if ttl <= 0 {
		ttl = defaultTombstoneRetention
	}
	minInterval := min(ttl/4, time.Minute)
	if !s.lastTombstonePrune.IsZero() && now.Sub(s.lastTombstonePrune) < minInterval {
		return
	}
	s.pruneExpiredTombstonesLocked(now)
}

// scrapePeriodicOnly refreshes resources that do not have real-time watch loops,
// prunes expired deletion tombstones, and syncs output logs.
func (s *Scraper) scrapePeriodicOnly(ctx context.Context, now time.Time) {
	prevScopeKey := s.namespaceScopeSelectorKey()
	if s.shouldPeriodicScrapeKind("Configuration") {
		s.scrapeKueueConfiguration(ctx, now)
	}
	scopeChanged := s.namespaceScopeSelectorKey() != prevScopeKey
	if s.shouldPeriodicScrapeKind("Namespace") || scopeChanged {
		_, _ = s.scrapeNamespaces(ctx, now)
	}
	if s.shouldPeriodicScrapeKind("RuntimeClass") {
		s.scrapeRuntimeClasses(ctx, now)
	}
	if s.shouldPeriodicScrapeKind("PriorityClass") {
		s.scrapePriorityClasses(ctx, now)
	}
	s.flushUnmanagedNodeUsage(now)
	s.mu.Lock()
	s.pruneExpiredTombstonesLocked(now)
	s.mu.Unlock()
	_ = s.syncLogs()
}

// ScrapeOnce executes a single periodic scrape of Nodes, Namespaces, RuntimeClasses, PriorityClasses,
// Kueue Configuration, ClusterQueues, Cohorts, LocalQueues, ResourceFlavors, Topologies,
// WorkloadPriorityClasses, AdmissionChecks, MultiKueueConfigs, MultiKueueClusters, and Scheduled/Running Pods.
func (s *Scraper) ScrapeOnce(ctx context.Context) {
	_ = s.scrapeOnceAt(ctx, time.Now().UTC(), nil)
}

func (s *Scraper) scrapeKueueInfraAt(ctx context.Context, now time.Time, snap *initialStartupSnapshot) map[string]string {
	out := make(map[string]string)
	if s.kueueClient == nil {
		return out
	}
	for _, b := range s.kueueInfraBindings() {
		if rv, ok := b.reconcileSnap(snap, now); ok {
			out[b.kind] = rv
		} else {
			out[b.kind], _ = b.scrape(ctx, now)
		}
	}
	return out
}

func (s *Scraper) scrapeInitialInfraAt(ctx context.Context, now time.Time, snap initialStartupSnapshot) map[string]string {
	out := make(map[string]string)
	if snap.hasNodes {
		startAt := snap.nodesStart
		if startAt.IsZero() {
			startAt = snapshotStartTime(now)
		}
		out["Node"] = s.reconcileNodesList(snap.nodes, now, startAt, snap.nodesRV)
	} else {
		out["Node"], _ = s.scrapeNodes(ctx, now)
	}
	if snap.hasNamespaces {
		startAt := snap.namespacesStart
		if startAt.IsZero() {
			startAt = snapshotStartTime(now)
		}
		s.reconcileNamespacesList(snap.namespaces, now, startAt, snap.namespacesRV)
		out["Namespace"] = snap.namespacesRVStr
	} else {
		out["Namespace"], _ = s.scrapeNamespaces(ctx, now)
	}
	s.scrapeRuntimeClasses(ctx, now)
	s.scrapePriorityClasses(ctx, now)
	if snap.hasConfig && snap.configPayload != nil {
		s.reconcileInfraKind("Configuration", now, map[string]cachedObject{
			"kueue-configuration": {
				name:       "kueue-configuration",
				digest:     canonicalDigest(snap.configPayload),
				observedAt: now,
				payload:    snap.configPayload,
			},
		})
	}
	out = mergeInfraRVs(out, s.scrapeKueueInfraAt(ctx, now, &snap))
	podsStart := snap.podsStart
	if podsStart.IsZero() {
		podsStart = now
	}
	s.scrapeScheduledAndRunningPodsWithSnapshot(ctx, now, podsStart, snap.podsListRV, snap.pods)
	return out
}

func mergeInfraRVs(dst, src map[string]string) map[string]string {
	if dst == nil {
		dst = make(map[string]string, len(src))
	}
	for k, v := range src {
		if v != "" {
			dst[k] = v
		}
	}
	return dst
}

func (s *Scraper) scrapeOnceAt(ctx context.Context, now time.Time, prelistedPods []corev1.Pod) map[string]string {
	out := make(map[string]string)
	// Scrape Configuration, Namespaces, and Kueue infrastructure BEFORE Nodes so
	// --full-anonymization registers all protected Namespace/Queue/Cohort/Flavor/Topology
	// names prior to sanitizing Node labels/taints/annotations.
	if s.shouldPeriodicScrapeKind("Configuration") {
		s.scrapeKueueConfiguration(ctx, now)
	}
	if s.shouldPeriodicScrapeKind("Namespace") {
		out["Namespace"], _ = s.scrapeNamespaces(ctx, now)
	}
	if s.kueueClient != nil {
		for _, b := range s.kueueInfraBindings() {
			if s.shouldPeriodicScrapeKind(b.kind) {
				out[b.kind], _ = b.scrape(ctx, now)
			}
		}
	}
	if s.shouldPeriodicScrapeKind("Node") {
		out["Node"], _ = s.scrapeNodes(ctx, now)
	}
	if s.shouldPeriodicScrapeKind("RuntimeClass") {
		s.scrapeRuntimeClasses(ctx, now)
	}
	if s.shouldPeriodicScrapeKind("PriorityClass") {
		s.scrapePriorityClasses(ctx, now)
	}
	if prelistedPods != nil || s.shouldPeriodicScrapeKind("Pod") {
		s.scrapeScheduledAndRunningPodsWithSnapshot(ctx, now, now, 0, prelistedPods)
	}
	_ = s.syncLogs()
	return out
}

func (s *Scraper) newInfraEvent(ts time.Time, eventType EventType, payload any) InfraEvent {
	return InfraEvent{
		Timestamp:   ts,
		EventType:   eventType,
		ClusterName: s.cfg.ClusterName,
		Payload:     payload,
	}
}

func cloneMapExcluding(src map[string]any, exclude ...string) map[string]any {
	out := make(map[string]any, len(src))
	for k, v := range src {
		if slices.Contains(exclude, k) {
			continue
		}
		out[k] = v
	}
	return out
}

func normalizeMapForDigest(m map[string]any) map[string]any {
	if m == nil {
		return nil
	}
	norm := make(map[string]any, len(m))
	for k, v := range m {
		norm[k] = v
	}
	if meta, ok := norm["metadata"].(map[string]any); ok {
		norm["metadata"] = cloneMapExcluding(meta, "resourceVersion", "generation")
	}
	kind, _ := norm["kind"].(string)
	if kind == "Node" {
		if spec, ok := norm["spec"].(map[string]any); ok {
			if taints, ok := spec["taints"].([]any); ok && len(taints) > 0 {
				specCopy := cloneMapExcluding(spec)
				cleanTaints := make([]any, 0, len(taints))
				for _, item := range taints {
					if tm, ok := item.(map[string]any); ok {
						cleanTaints = append(cleanTaints, cloneMapExcluding(tm, "timeAdded"))
					} else {
						cleanTaints = append(cleanTaints, item)
					}
				}
				sort.Slice(cleanTaints, func(i, j int) bool {
					ti, _ := cleanTaints[i].(map[string]any)
					tj, _ := cleanTaints[j].(map[string]any)
					ki, _ := ti["key"].(string)
					kj, _ := tj["key"].(string)
					if ki != kj {
						return ki < kj
					}
					ei, _ := ti["effect"].(string)
					ej, _ := tj["effect"].(string)
					if ei != ej {
						return ei < ej
					}
					vi, _ := ti["value"].(string)
					vj, _ := tj["value"].(string)
					return vi < vj
				})
				specCopy["taints"] = cleanTaints
				norm["spec"] = specCopy
			}
		}
	}
	if st, ok := norm["status"].(map[string]any); ok {
		if conds, ok := st["conditions"].([]any); ok {
			stCopy := cloneMapExcluding(st)
			cleanConds := make([]any, 0, len(conds))
			for _, item := range conds {
				if cm, ok := item.(map[string]any); ok {
					cleanConds = append(cleanConds, cloneMapExcluding(cm, "lastHeartbeatTime", "lastTransitionTime"))
				} else {
					cleanConds = append(cleanConds, item)
				}
			}
			sort.Slice(cleanConds, func(i, j int) bool {
				ci, _ := cleanConds[i].(map[string]any)
				cj, _ := cleanConds[j].(map[string]any)
				ti, _ := ci["type"].(string)
				tj, _ := cj["type"].(string)
				return ti < tj
			})
			stCopy["conditions"] = cleanConds
			norm["status"] = stCopy
		}
	}
	return norm
}

func canonicalDigest(payload any) string {
	// Fast path for flat typed structs without volatile k8s metadata/conditions (ScrapedPodPayload, DeploymentStrategy).
	switch v := payload.(type) {
	case ScrapedPodPayload:
		raw, err := json.Marshal(v)
		if err != nil {
			return ""
		}
		sum := sha256.Sum256(raw)
		return hex.EncodeToString(sum[:])
	case *ScrapedPodPayload:
		if v == nil {
			return ""
		}
		raw, err := json.Marshal(v)
		if err != nil {
			return ""
		}
		sum := sha256.Sum256(raw)
		return hex.EncodeToString(sum[:])
	case map[string]any:
		raw, err := json.Marshal(normalizeMapForDigest(v))
		if err != nil {
			return ""
		}
		sum := sha256.Sum256(raw)
		return hex.EncodeToString(sum[:])
	default:
		raw, err := json.Marshal(payload)
		if err != nil {
			return ""
		}
		sum := sha256.Sum256(raw)
		return hex.EncodeToString(sum[:])
	}
}

func parseResourceVersion(rv string) uint64 {
	if rv == "" {
		return 0
	}
	v, err := strconv.ParseUint(rv, 10, 64)
	if err != nil {
		return 0
	}
	return v
}

func isOlderRV(candRV, cachedRV string) bool {
	if candRV == "" || cachedRV == "" || candRV == "0" || cachedRV == "0" {
		return false
	}
	candNum, err1 := strconv.ParseUint(candRV, 10, 64)
	cachedNum, err2 := strconv.ParseUint(cachedRV, 10, 64)
	if err1 != nil || err2 != nil {
		return false
	}
	return candNum < cachedNum
}

func extractResourceVersionFromPayload(payload any) string {
	m, ok := payload.(map[string]any)
	if !ok {
		return ""
	}
	meta, ok := m["metadata"].(map[string]any)
	if !ok {
		return ""
	}
	rv, _ := meta["resourceVersion"].(string)
	return rv
}

func isSnapshotStale(listStartedAt time.Time, listRV uint64, eventTime time.Time, eventRV uint64) bool {
	if listRV > 0 && eventRV > 0 {
		if listRV < eventRV {
			return true
		}
		if listRV > eventRV {
			return false
		}
	}
	if !listStartedAt.IsZero() && !eventTime.IsZero() && listStartedAt.Before(eventTime) {
		return true
	}
	return false
}

func snapshotStartTime(now time.Time) time.Time {
	start := now
	if before := time.Now().UTC(); before.Before(start) {
		start = before
	}
	return start
}

func (s *Scraper) reconcileInfraKind(kind string, now time.Time, current map[string]cachedObject) {
	s.reconcileInfraKindAt(kind, now, now, 0, current)
}

func (s *Scraper) reconcileInfraKindAt(kind string, now, listStartedAt time.Time, listRV uint64, current map[string]cachedObject) {
	var (
		events []InfraEvent
		seq    uint64
		hasSeq bool
	)

	s.mu.Lock()
	prevMap, ok := s.infraCache[kind]
	if !ok {
		prevMap = make(map[string]cachedObject)
		s.infraCache[kind] = prevMap
	}
	delMap, ok := s.deletedInfra[kind]
	if !ok {
		delMap = make(map[string]infraTombstone)
		s.deletedInfra[kind] = delMap
	}

	keys := make([]string, 0, len(current))
	for k := range current {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	for _, k := range keys {
		cur := current[k]
		if cur.observedAt.IsZero() {
			cur.observedAt = now
		}
		if cur.rv == 0 {
			cur.rv = parseResourceVersion(cur.resourceVersion)
		}
		if cur.rv == 0 {
			cur.rv = listRV
		}
		snapRV := listRV
		if snapRV == 0 {
			snapRV = cur.rv
		}
		prev, existed := prevMap[k]
		if !existed {
			if tomb, wasDeleted := delMap[k]; wasDeleted && isSnapshotStale(listStartedAt, snapRV, tomb.deletedAt, tomb.rv) {
				continue
			}
			delete(delMap, k)
			events = append(events, s.newInfraEvent(now, EventNew, cur.payload))
			prevMap[k] = cur
		} else {
			prevRV := prev.rv
			if prevRV == 0 {
				prevRV = parseResourceVersion(prev.resourceVersion)
			}
			if isSnapshotStale(listStartedAt, snapRV, prev.observedAt, prevRV) || isOlderRV(cur.resourceVersion, prev.resourceVersion) {
				continue
			}
			if prev.digest != cur.digest {
				events = append(events, s.newInfraEvent(now, EventUpdate, cur.payload))
				prevMap[k] = cur
			} else {
				if cur.observedAt.After(prev.observedAt) {
					prev.observedAt = cur.observedAt
				}
				if cur.rv > prev.rv {
					prev.rv = cur.rv
				}
				if cur.resourceVersion != "" && !isOlderRV(cur.resourceVersion, prev.resourceVersion) {
					prev.resourceVersion = cur.resourceVersion
				}
				if cur.rawSig != "" {
					prev.rawSig = cur.rawSig
					prev.rawSigGen = cur.rawSigGen
				}
				prevMap[k] = prev
			}
		}
	}

	var deletedKeys []string
	for k := range prevMap {
		if _, stillExists := current[k]; !stillExists {
			deletedKeys = append(deletedKeys, k)
		}
	}
	sort.Strings(deletedKeys)
	for _, k := range deletedKeys {
		prev := prevMap[k]
		prevRV := prev.rv
		if prevRV == 0 {
			prevRV = parseResourceVersion(prev.resourceVersion)
		}
		if isSnapshotStale(listStartedAt, listRV, prev.observedAt, prevRV) {
			// Object was added/updated by a real-time watch after this List() began; do not emit false Deleted.
			continue
		}
		events = append(events, s.newInfraEvent(now, EventDeleted, prev.payload))
		delete(prevMap, k)
		delMap[k] = infraTombstone{deletedAt: now, rv: max(prevRV, listRV)}
	}
	if len(deletedKeys) > 0 {
		s.maybePruneTombstonesLocked(now, len(delMap))
	}
	if len(events) > 0 {
		seq = s.allocInfraSeqLocked()
		hasSeq = true
	}
	s.mu.Unlock()

	if hasSeq {
		s.commitInfraEvents(seq, kind+" event", events)
	}
}

func scrapeInfraList[T any](
	s *Scraper,
	kind string,
	now time.Time,
	listFn func() ([]T, string, error),
	buildFn func(*T) (key, name, ns, rv string, payload map[string]any, include bool),
) (string, error) {
	return scrapeInfraListWithReconcile(
		s,
		kind,
		now,
		listFn,
		func(items []T, ts, listStartedAt time.Time, rv string) string {
			return reconcileInfraItems(s, kind, ts, listStartedAt, rv, items, nil, buildFn)
		},
	)
}

func scrapeInfraListWithReconcile[T any](
	s *Scraper,
	kind string,
	now time.Time,
	listFn func() ([]T, string, error),
	reconcileFn func(items []T, now, listStartedAt time.Time, rv string) string,
) (string, error) {
	listStartedAt := snapshotStartTime(now)
	items, rv, err := listFn()
	if err != nil {
		if apierrors.IsNotFound(err) || apierrors.IsForbidden(err) {
			s.logUnavailableOnce(kind, "listing", err)
		} else {
			log.Printf("WARN failed to list %s: %v", kind, err)
		}
		return "", err
	}
	return reconcileFn(items, now, listStartedAt, rv), nil
}

func reconcileInfraItems[T any](
	s *Scraper,
	kind string,
	now time.Time,
	listStartedAt time.Time,
	rv string,
	items []T,
	preRegisterFn func([]T),
	buildFn func(*T) (key, name, ns, rv string, payload map[string]any, include bool),
) string {
	s.clearUnavailable(kind)
	if preRegisterFn != nil {
		preRegisterFn(items)
	}
	listRV := parseResourceVersion(rv)
	current := make(map[string]cachedObject, len(items))
	for i := range items {
		key, name, ns, objRV, payload, include := buildFn(&items[i])
		if !include || key == "" || payload == nil {
			continue
		}
		current[key] = cachedObject{
			name:            name,
			namespace:       ns,
			digest:          canonicalDigest(payload),
			resourceVersion: objRV,
			rv:              parseResourceVersion(objRV),
			observedAt:      now,
			payload:         payload,
		}
	}
	s.reconcileInfraKindAt(kind, now, listStartedAt, listRV, current)
	return listRVOrZero(rv)
}

func writeHashString(h hash.Hash, s string) {
	var lenBuf [8]byte
	binary.LittleEndian.PutUint64(lenBuf[:], uint64(len(s)))
	_, _ = h.Write(lenBuf[:])
	_, _ = h.Write([]byte(s))
}

func writeHashSortedMap(h hash.Hash, m map[string]string) {
	var lenBuf [8]byte
	binary.LittleEndian.PutUint64(lenBuf[:], uint64(len(m)))
	_, _ = h.Write(lenBuf[:])
	if len(m) == 0 {
		return
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		writeHashString(h, k)
		writeHashString(h, m[k])
	}
}

func writeHashResourceList(h hash.Hash, rl corev1.ResourceList) {
	var lenBuf [8]byte
	binary.LittleEndian.PutUint64(lenBuf[:], uint64(len(rl)))
	_, _ = h.Write(lenBuf[:])
	if len(rl) == 0 {
		return
	}
	keys := make([]string, 0, len(rl))
	for k := range rl {
		keys = append(keys, string(k))
	}
	sort.Strings(keys)
	for _, k := range keys {
		writeHashString(h, k)
		q := rl[corev1.ResourceName(k)]
		writeHashString(h, q.String())
	}
}

// rawNodeSchedulingSig hashes all scheduling-relevant raw Node fields (a strict superset of
// everything SanitizeNode retains, excluding volatile resourceVersion, generation, taint timeAdded,
// condition lastHeartbeatTime/lastTransitionTime, and slice order) so unchanged kubelet status
// heartbeats skip DeepCopy, HMAC hashing, and double JSON serialization.
func rawNodeSchedulingSig(node *corev1.Node, hashEnabled bool) string {
	h := sha256.New()
	writeHashString(h, node.Name)
	writeHashString(h, node.Namespace)
	writeHashString(h, node.GenerateName)
	if !node.CreationTimestamp.IsZero() {
		writeHashString(h, node.CreationTimestamp.Time.UTC().Format(time.RFC3339Nano))
	} else {
		writeHashString(h, "")
	}
	if node.DeletionTimestamp != nil && !node.DeletionTimestamp.IsZero() {
		writeHashString(h, node.DeletionTimestamp.Time.UTC().Format(time.RFC3339Nano))
	} else {
		writeHashString(h, "")
	}
	if node.DeletionGracePeriodSeconds != nil {
		writeHashString(h, strconv.FormatInt(*node.DeletionGracePeriodSeconds, 10))
	} else {
		writeHashString(h, "")
	}
	if !hashEnabled {
		writeHashString(h, string(node.UID))
	}
	writeHashSortedMap(h, node.Labels)
	writeHashSortedMap(h, node.Annotations)

	var lenBuf [8]byte
	binary.LittleEndian.PutUint64(lenBuf[:], uint64(len(node.OwnerReferences)))
	_, _ = h.Write(lenBuf[:])
	for _, ref := range node.OwnerReferences {
		writeHashString(h, ref.APIVersion)
		writeHashString(h, ref.Kind)
		writeHashString(h, ref.Name)
		if !hashEnabled {
			writeHashString(h, string(ref.UID))
		}
		var flags byte
		if ref.Controller != nil && *ref.Controller {
			flags |= 1
		}
		if ref.BlockOwnerDeletion != nil && *ref.BlockOwnerDeletion {
			flags |= 2
		}
		_, _ = h.Write([]byte{flags})
	}

	if node.Spec.Unschedulable {
		_, _ = h.Write([]byte{1})
	} else {
		_, _ = h.Write([]byte{0})
	}

	taints := slices.Clone(node.Spec.Taints)
	sort.Slice(taints, func(i, j int) bool {
		if taints[i].Key != taints[j].Key {
			return taints[i].Key < taints[j].Key
		}
		if taints[i].Effect != taints[j].Effect {
			return taints[i].Effect < taints[j].Effect
		}
		return taints[i].Value < taints[j].Value
	})
	binary.LittleEndian.PutUint64(lenBuf[:], uint64(len(taints)))
	_, _ = h.Write(lenBuf[:])
	for _, t := range taints {
		writeHashString(h, t.Key)
		writeHashString(h, string(t.Effect))
		writeHashString(h, t.Value)
	}

	writeHashString(h, string(node.Status.Phase))
	writeHashResourceList(h, node.Status.Capacity)
	writeHashResourceList(h, node.Status.Allocatable)

	conds := slices.Clone(node.Status.Conditions)
	sort.Slice(conds, func(i, j int) bool {
		if conds[i].Type != conds[j].Type {
			return conds[i].Type < conds[j].Type
		}
		if conds[i].Status != conds[j].Status {
			return conds[i].Status < conds[j].Status
		}
		if conds[i].Reason != conds[j].Reason {
			return conds[i].Reason < conds[j].Reason
		}
		return conds[i].Message < conds[j].Message
	})
	binary.LittleEndian.PutUint64(lenBuf[:], uint64(len(conds)))
	_, _ = h.Write(lenBuf[:])
	for _, c := range conds {
		writeHashString(h, string(c.Type))
		writeHashString(h, string(c.Status))
		writeHashString(h, c.Reason)
		if !hashEnabled {
			writeHashString(h, c.Message)
		}
	}

	var sum [32]byte
	h.Sum(sum[:0])
	return hex.EncodeToString(sum[:])
}

func (s *Scraper) nodeFastPathGen() (uint64, bool) {
	return protectedValueSetGen(s.hasher), true
}

func (s *Scraper) reconcileNodesList(items []corev1.Node, now, listStartedAt time.Time, rv string) string {
	s.clearUnavailable("Node")
	if isFullAnonymization(s.hasher) {
		for i := range items {
			registerProtectedName(s.hasher, "Node", items[i].Name)
		}
	}
	listRV := parseResourceVersion(rv)
	hashEnabled := s.hasher.IsEnabled()
	sigGen, canFastPath := s.nodeFastPathGen()
	current := make(map[string]cachedObject, len(items))
	for i := range items {
		node := &items[i]
		payload := SanitizeNode(node, s.hasher)
		if node.Name == "" || payload == nil {
			continue
		}
		var rawSig string
		if canFastPath {
			rawSig = rawNodeSchedulingSig(node, hashEnabled)
		}
		current[node.Name] = cachedObject{
			name:            node.Name,
			digest:          canonicalDigest(payload),
			rawSig:          rawSig,
			rawSigGen:       sigGen,
			resourceVersion: node.ResourceVersion,
			rv:              parseResourceVersion(node.ResourceVersion),
			observedAt:      now,
			payload:         payload,
		}
	}
	s.reconcileInfraKindAt("Node", now, listStartedAt, listRV, current)
	return listRVOrZero(rv)
}

func (s *Scraper) scrapeNodes(ctx context.Context, now time.Time) (string, error) {
	if s.kubeClient == nil {
		return "", nil
	}
	return scrapeInfraListWithReconcile(
		s,
		"Node",
		now,
		func() ([]corev1.Node, string, error) {
			list, err := s.kubeClient.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
			if err != nil {
				return nil, "", err
			}
			return list.Items, list.ResourceVersion, nil
		},
		func(items []corev1.Node, ts, listStartedAt time.Time, rv string) string {
			return s.reconcileNodesList(items, ts, listStartedAt, rv)
		},
	)
}

func (s *Scraper) handleNodeWatchEventAt(eventType watch.EventType, node *corev1.Node, now time.Time) {
	if node == nil || node.Name == "" {
		return
	}
	var (
		rawSig      string
		sigGen      uint64
		canFastPath bool
	)
	if eventType == watch.Added || eventType == watch.Modified {
		sigGen, canFastPath = s.nodeFastPathGen()
		if canFastPath {
			rawSig = rawNodeSchedulingSig(node, s.hasher.IsEnabled())
			if eventType == watch.Modified {
				eventRV := parseResourceVersion(node.ResourceVersion)
				s.mu.Lock()
				if kindCache, ok := s.infraCache["Node"]; ok {
					if prev, existed := kindCache[node.Name]; existed {
						if isOlderRV(node.ResourceVersion, prev.resourceVersion) {
							s.mu.Unlock()
							return
						}
						if prev.rawSig != "" && prev.rawSig == rawSig && prev.rawSigGen == sigGen {
							if delMap, ok := s.deletedInfra["Node"]; ok {
								delete(delMap, node.Name)
							}
							if node.ResourceVersion != "" {
								prev.resourceVersion = node.ResourceVersion
							}
							if eventRV > prev.rv {
								prev.rv = eventRV
							}
							prev.observedAt = now
							kindCache[node.Name] = prev
							s.mu.Unlock()
							return
						}
					}
				}
				s.mu.Unlock()
			}
		}
	}
	payload, delPayloadFn, ok := sanitizeInfraWatchPayload(eventType, func() map[string]any {
		return SanitizeNode(node, s.hasher)
	})
	if !ok {
		return
	}
	s.handleInfraWatchEventWithRawSigAt(eventType, "Node", node.Name, node.Name, "", node.ResourceVersion, payload, delPayloadFn, rawSig, sigGen, now)
}

func (s *Scraper) hasTrackedObjectsInNamespaceLocked(nsName string) bool {
	if nsName == "" {
		return false
	}
	prefix := nsName + "/"
	for k := range s.podStates {
		if strings.HasPrefix(k, prefix) {
			return true
		}
	}
	for _, st := range s.workflowStates {
		if st != nil && st.namespace == nsName {
			return true
		}
	}
	for _, st := range s.workloadStates {
		if st != nil && st.namespace == nsName {
			return true
		}
	}
	if lqCache, ok := s.infraCache["LocalQueue"]; ok {
		for _, obj := range lqCache {
			if obj.namespace == nsName {
				return true
			}
		}
	}
	return false
}

func (s *Scraper) reconcileNamespacesList(items []corev1.Namespace, now, listStartedAt time.Time, listRV uint64) {
	nsLblMap := make(map[string]map[string]string, len(items))
	for i := range items {
		ns := &items[i]
		lblCopy := make(map[string]string, len(ns.Labels)+1)
		for k, v := range ns.Labels {
			lblCopy[k] = v
		}
		lblCopy["kubernetes.io/metadata.name"] = ns.Name
		nsLblMap[ns.Name] = lblCopy
	}
	inScope := make([]bool, len(items))
	s.mu.Lock()
	nsCache := s.infraCache["Namespace"]
	for oldNS, oldLbls := range s.namespaceLabels {
		if _, present := nsLblMap[oldNS]; !present {
			if prev, tracked := nsCache[oldNS]; tracked {
				prevRV := prev.rv
				if prevRV == 0 {
					prevRV = parseResourceVersion(prev.resourceVersion)
				}
				if isSnapshotStale(listStartedAt, listRV, prev.observedAt, prevRV) {
					// Watch added/updated this Namespace after List() started; preserve its labels.
					nsLblMap[oldNS] = oldLbls
				}
			}
		}
	}
	s.namespaceLabels = nsLblMap
	for nsName := range nsLblMap {
		delete(s.namespaceLabelFetchAt, nsName)
	}
	// Unlatch deleted namespaces that are no longer in the cluster and have no tracked objects.
	for latchedNS := range s.inScopeNamespaces {
		if _, present := nsLblMap[latchedNS]; !present && !s.hasTrackedObjectsInNamespaceLocked(latchedNS) {
			delete(s.inScopeNamespaces, latchedNS)
		}
	}
	for i := range items {
		inScope[i] = s.isNamespaceInScopeLocked(items[i].Name)
	}
	s.mu.Unlock()

	if isFullAnonymization(s.hasher) {
		for i := range items {
			registerProtectedName(s.hasher, "Namespace", items[i].Name)
		}
	}

	current := make(map[string]cachedObject, len(items))
	for i := range items {
		if !inScope[i] {
			continue
		}
		ns := &items[i]
		payload := SanitizeNamespace(ns, s.hasher)
		current[ns.Name] = cachedObject{
			name:            ns.Name,
			digest:          canonicalDigest(payload),
			resourceVersion: ns.ResourceVersion,
			rv:              parseResourceVersion(ns.ResourceVersion),
			observedAt:      now,
			payload:         payload,
		}
	}
	s.reconcileInfraKindAt("Namespace", now, listStartedAt, listRV, current)
}

func (s *Scraper) scrapeNamespaces(ctx context.Context, now time.Time) (string, error) {
	if s.kubeClient == nil {
		return "", nil
	}
	listStartedAt := snapshotStartTime(now)
	list, err := s.kubeClient.CoreV1().Namespaces().List(ctx, metav1.ListOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) || apierrors.IsForbidden(err) {
			s.logUnavailableOnce("Namespace", "listing", err)
		} else {
			log.Printf("WARN failed to list Namespaces: %v", err)
		}
		return "", err
	}
	s.clearUnavailable("Namespace")
	s.reconcileNamespacesList(list.Items, now, listStartedAt, parseResourceVersion(list.ResourceVersion))
	return listRVOrZero(list.ResourceVersion), nil
}

func (s *Scraper) handleNamespaceWatchEventAt(eventType watch.EventType, ns *corev1.Namespace, now time.Time) {
	if ns == nil || ns.Name == "" {
		return
	}
	if isFullAnonymization(s.hasher) {
		registerProtectedName(s.hasher, "Namespace", ns.Name)
	}
	switch eventType {
	case watch.Added, watch.Modified:
		lblCopy := make(map[string]string, len(ns.Labels)+1)
		for k, v := range ns.Labels {
			lblCopy[k] = v
		}
		lblCopy["kubernetes.io/metadata.name"] = ns.Name
		s.mu.Lock()
		// If a deleted Namespace is recreated (absent from namespaceLabels) and has no remaining
		// tracked objects, drop any stale scope latch before evaluating its new labels.
		if eventType == watch.Added && s.namespaceLabels[ns.Name] == nil && !s.hasTrackedObjectsInNamespaceLocked(ns.Name) {
			delete(s.inScopeNamespaces, ns.Name)
		}
		s.namespaceLabels[ns.Name] = lblCopy
		delete(s.namespaceLabelFetchAt, ns.Name)
		inScope := s.isNamespaceInScopeLocked(ns.Name)
		s.mu.Unlock()
		if !inScope {
			return
		}
		payload := SanitizeNamespace(ns, s.hasher)
		if payload == nil {
			return
		}
		s.handleInfraWatchEventAt(eventType, "Namespace", ns.Name, ns.Name, "", ns.ResourceVersion, payload, nil, now)
	case watch.Deleted:
		s.mu.Lock()
		wasInScope := s.inScopeNamespaces[ns.Name]
		_, wasTracked := s.infraCache["Namespace"][ns.Name]
		delete(s.namespaceLabels, ns.Name)
		delete(s.namespaceLabelFetchAt, ns.Name)
		if !s.hasTrackedObjectsInNamespaceLocked(ns.Name) {
			delete(s.inScopeNamespaces, ns.Name)
		}
		s.mu.Unlock()
		if !wasInScope && !wasTracked {
			return
		}
		payload, delPayloadFn, ok := sanitizeInfraWatchPayload(eventType, func() map[string]any {
			return SanitizeNamespace(ns, s.hasher)
		})
		if !ok {
			return
		}
		s.handleInfraWatchEventAt(eventType, "Namespace", ns.Name, ns.Name, "", ns.ResourceVersion, payload, delPayloadFn, now)
	}
}

func parseKueueConfigurationYAML(rawYAML string) (map[string]any, labels.Selector, bool) {
	trimmed := strings.TrimSpace(rawYAML)
	if trimmed == "" {
		return nil, nil, false
	}
	jsonBytes, err := yaml.YAMLToJSON([]byte(trimmed))
	if err != nil {
		return nil, nil, false
	}
	var raw map[string]any
	if err := json.Unmarshal(jsonBytes, &raw); err != nil {
		return nil, nil, false
	}
	kind, _ := raw["kind"].(string)
	apiVer, _ := raw["apiVersion"].(string)
	if kind != "Configuration" || !strings.HasPrefix(apiVer, "config.kueue.x-k8s.io/") {
		return nil, nil, false
	}

	var nsSel labels.Selector
	if rawSel, exists := raw["managedJobsNamespaceSelector"]; exists && rawSel != nil {
		if selBytes, err := json.Marshal(rawSel); err != nil {
			log.Printf("WARN failed to parse managedJobsNamespaceSelector in Kueue Configuration; falling back to default: %v", err)
		} else {
			var ls metav1.LabelSelector
			if err := json.Unmarshal(selBytes, &ls); err != nil {
				log.Printf("WARN failed to parse managedJobsNamespaceSelector in Kueue Configuration; falling back to default: %v", err)
			} else if sel, err := metav1.LabelSelectorAsSelector(&ls); err != nil {
				log.Printf("WARN failed to parse managedJobsNamespaceSelector in Kueue Configuration; falling back to default: %v", err)
			} else {
				nsSel = sel
			}
		}
	}

	isV1Beta1 := apiVer == "config.kueue.x-k8s.io/v1beta1"

	out := map[string]any{
		"apiVersion": "config.kueue.x-k8s.io/v1beta2",
		"kind":       "Configuration",
	}

	if fsVal, exists := raw["fairSharing"]; exists && fsVal != nil {
		if fsMap, ok := fsVal.(map[string]any); ok {
			// In v1beta1, fairSharing.enable defaulted to false when omitted; in v1beta2, presence enables it.
			enabled := !isV1Beta1
			if en, hasEn := fsMap["enable"].(bool); hasEn {
				enabled = en
			}
			if enabled {
				cleanFS := map[string]any{}
				if strats, ok := fsMap["preemptionStrategies"].([]any); ok && len(strats) > 0 {
					cleanFS["preemptionStrategies"] = strats
				} else {
					cleanFS["preemptionStrategies"] = []any{
						"LessThanOrEqualToFinalShare",
						"LessThanInitialShare",
					}
				}
				out["fairSharing"] = cleanFS
			}
		}
	}

	if afsVal, exists := raw["admissionFairSharing"]; exists && afsVal != nil {
		if afsMap, ok := afsVal.(map[string]any); ok {
			out["admissionFairSharing"] = afsMap
		}
	}

	var fgOut map[string]any
	if fgVal, exists := raw["featureGates"]; exists && fgVal != nil {
		if fgMap, ok := fgVal.(map[string]any); ok && len(fgMap) > 0 {
			fgOut = make(map[string]any, len(fgMap))
			for k, v := range fgMap {
				fgOut[k] = v
			}
		}
	}

	ensureDisableWFPR := func() {
		if fgOut == nil {
			fgOut = make(map[string]any, 1)
		}
		if _, alreadySet := fgOut["DisableWaitForPodsReady"]; !alreadySet {
			fgOut["DisableWaitForPodsReady"] = true
		}
	}

	wfprVal, hasWFPR := raw["waitForPodsReady"]
	if hasWFPR && wfprVal != nil {
		if wfprMap, ok := wfprVal.(map[string]any); ok {
			// In v1beta1, waitForPodsReady.enable defaulted to false when omitted; in v1beta2, waitForPodsReady is ON unless disabled.
			en, hasEn := wfprMap["enable"].(bool)
			wfprDisabled := (hasEn && !en) || (isV1Beta1 && !hasEn)
			if wfprDisabled {
				ensureDisableWFPR()
			} else if len(wfprMap) > 0 {
				cleanWFPR := make(map[string]any, len(wfprMap))
				for k, v := range wfprMap {
					if k == "enable" {
						continue
					}
					cleanWFPR[k] = v
				}
				if len(cleanWFPR) > 0 {
					out["waitForPodsReady"] = cleanWFPR
				}
			}
		}
	} else if isV1Beta1 {
		// In v1beta1, omitting waitForPodsReady completely also meant waitForPodsReady was disabled.
		ensureDisableWFPR()
	}

	if len(fgOut) > 0 {
		out["featureGates"] = fgOut
	}

	if resVal, exists := raw["resources"]; exists && resVal != nil {
		if resMap, ok := resVal.(map[string]any); ok && len(resMap) > 0 {
			out["resources"] = resMap
		}
	}

	if mjwqn, ok := raw["manageJobsWithoutQueueName"].(bool); ok && mjwqn {
		out["manageJobsWithoutQueueName"] = true
	}

	if mkVal, exists := raw["multiKueue"]; exists && mkVal != nil {
		if mkMap, ok := mkVal.(map[string]any); ok {
			// Retain strictly scheduling/reconciliation MultiKueue policy fields and never
			// copy clusterProfile (accessProviders/credentialsProviders/execConfig).
			cleanMK := make(map[string]any)
			for _, allowedKey := range []string{
				"gcInterval",
				"origin",
				"workerLostTimeout",
				"dispatcherName",
				"externalFrameworks",
				"incrementalDispatcherConfig",
			} {
				if v, has := mkMap[allowedKey]; has && v != nil {
					cleanMK[allowedKey] = v
				}
			}
			if len(cleanMK) > 0 {
				out["multiKueue"] = cleanMK
			}
		}
	}

	return out, nsSel, true
}

// SanitizeKueueConfigurationYAML parses a Kueue controller_manager_config.yaml document
// and retains strictly scheduler/admission policy fields (fairSharing, admissionFairSharing,
// waitForPodsReady, featureGates, resources, manageJobsWithoutQueueName, allowlisted multiKueue),
// stripping all cluster-internal networking, webhook, TLS, leader-election, and client-connection settings.
func SanitizeKueueConfigurationYAML(rawYAML string) (map[string]any, bool) {
	out, _, ok := parseKueueConfigurationYAML(rawYAML)
	return out, ok
}

func parseManagedJobsNamespaceSelectorYAML(rawYAML string) labels.Selector {
	_, sel, _ := parseKueueConfigurationYAML(rawYAML)
	return sel
}

func extractKueueDeploymentOverrides(deploy *appsv1.Deployment) (cmName string, cliFeatureGates map[string]bool) {
	if deploy == nil {
		return "", nil
	}
	mountToCM := make(map[string]string)
	for _, vol := range deploy.Spec.Template.Spec.Volumes {
		if vol.ConfigMap != nil && vol.ConfigMap.Name != "" {
			mountToCM[vol.Name] = vol.ConfigMap.Name
		}
	}
	for _, c := range deploy.Spec.Template.Spec.Containers {
		pathToCM := make(map[string]string)
		for _, vm := range c.VolumeMounts {
			if cm, ok := mountToCM[vm.Name]; ok {
				pathToCM[strings.TrimRight(vm.MountPath, "/")] = cm
			}
		}
		tokens := append(append([]string{}, c.Command...), c.Args...)
		for idx, tok := range tokens {
			var cfgPath string
			if strings.HasPrefix(tok, "--config=") {
				cfgPath = strings.TrimPrefix(tok, "--config=")
			} else if tok == "--config" && idx+1 < len(tokens) {
				cfgPath = tokens[idx+1]
			}
			if cfgPath != "" && cmName == "" {
				for mp, cm := range pathToCM {
					if mp != "" && (cfgPath == mp || strings.HasPrefix(cfgPath, mp+"/")) {
						cmName = cm
						break
					}
				}
			}
			var fgRaw string
			if strings.HasPrefix(tok, "--feature-gates=") {
				fgRaw = strings.TrimPrefix(tok, "--feature-gates=")
			} else if tok == "--feature-gates" && idx+1 < len(tokens) {
				fgRaw = tokens[idx+1]
			}
			if fgRaw != "" {
				for _, entry := range strings.Split(fgRaw, ",") {
					kv := strings.SplitN(strings.TrimSpace(entry), "=", 2)
					if len(kv) != 2 || kv[0] == "" {
						continue
					}
					val := strings.ToLower(strings.TrimSpace(kv[1]))
					if cliFeatureGates == nil {
						cliFeatureGates = make(map[string]bool)
					}
					switch val {
					case "true", "1":
						cliFeatureGates[strings.TrimSpace(kv[0])] = true
					case "false", "0":
						cliFeatureGates[strings.TrimSpace(kv[0])] = false
					}
				}
			}
		}
	}
	return cmName, cliFeatureGates
}

// fetchKueueConfiguration reads the Kueue controller Deployment/ConfigMap once, updates
// manageJobsWithoutQueueName / managedJobsNamespaceSelector in memory, and returns the
// sanitized Configuration payload (or (nil, true) on NotFound so caller reconciles deletion,
// or (nil, false) when disabled or on non-NotFound error).
func (s *Scraper) fetchKueueConfiguration(ctx context.Context) (map[string]any, bool) {
	if s.cfg.DisableKueueConfig || s.kubeClient == nil || s.cfg.KueueNamespace == "" || s.cfg.KueueConfigMapName == "" {
		return nil, false
	}
	var cliFeatureGates map[string]bool
	var discoveredCMName string
	if deploy, dErr := s.kubeClient.AppsV1().Deployments(s.cfg.KueueNamespace).Get(ctx, "kueue-controller-manager", metav1.GetOptions{}); dErr == nil {
		discoveredCMName, cliFeatureGates = extractKueueDeploymentOverrides(deploy)
	} else if dList, lErr := s.kubeClient.AppsV1().Deployments(s.cfg.KueueNamespace).List(ctx, metav1.ListOptions{}); lErr == nil {
		for i := range dList.Items {
			cmCand, fgCand := extractKueueDeploymentOverrides(&dList.Items[i])
			if discoveredCMName == "" && cmCand != "" {
				discoveredCMName = cmCand
			}
			for gk, gv := range fgCand {
				if cliFeatureGates == nil {
					cliFeatureGates = make(map[string]bool)
				}
				cliFeatureGates[gk] = gv
			}
		}
	}

	targetCM := s.cfg.KueueConfigMapName
	cm, err := s.kubeClient.CoreV1().ConfigMaps(s.cfg.KueueNamespace).Get(ctx, targetCM, metav1.GetOptions{})
	if err != nil && apierrors.IsNotFound(err) && discoveredCMName != "" && discoveredCMName != targetCM {
		cm, err = s.kubeClient.CoreV1().ConfigMaps(s.cfg.KueueNamespace).Get(ctx, discoveredCMName, metav1.GetOptions{})
	}
	if err != nil {
		if apierrors.IsNotFound(err) {
			s.clearUnavailable("Configuration")
			s.mu.Lock()
			s.manageJobsWithoutQueueName = false
			s.managedJobsNamespaceSelector = nil
			s.mu.Unlock()
			s.logNamespaceScopeSelector(true)
			if len(cliFeatureGates) > 0 {
				fgAny := make(map[string]any, len(cliFeatureGates))
				for k, v := range cliFeatureGates {
					fgAny[k] = v
				}
				return map[string]any{
					"apiVersion":   "config.kueue.x-k8s.io/v1beta2",
					"kind":         "Configuration",
					"featureGates": fgAny,
				}, true
			}
			return nil, true
		}
		if apierrors.IsForbidden(err) {
			s.logUnavailableOnce("Configuration", "getting ConfigMap "+s.cfg.KueueNamespace+"/"+targetCM+" for", err)
		} else {
			log.Printf("WARN failed to get ConfigMap %s/%s: %v", s.cfg.KueueNamespace, s.cfg.KueueConfigMapName, err)
		}
		return nil, false
	}
	s.clearUnavailable("Configuration")
	rawYAML := cm.Data["controller_manager_config.yaml"]
	if strings.TrimSpace(rawYAML) == "" {
		keys := make([]string, 0, len(cm.Data))
		for k := range cm.Data {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			if strings.HasSuffix(k, ".yaml") || strings.HasSuffix(k, ".yml") {
				rawYAML = cm.Data[k]
				break
			}
		}
	}
	payload, nsSel, ok := parseKueueConfigurationYAML(rawYAML)
	if !ok {
		if strings.TrimSpace(rawYAML) != "" {
			log.Printf("WARN ConfigMap %s/%s did not contain a valid Kueue Configuration YAML; retaining previous configuration", s.cfg.KueueNamespace, cm.Name)
		}
		return nil, false
	}
	if len(cliFeatureGates) > 0 {
		fgMap, _ := payload["featureGates"].(map[string]any)
		if fgMap == nil {
			fgMap = make(map[string]any, len(cliFeatureGates))
		}
		for k, v := range cliFeatureGates {
			fgMap[k] = v
		}
		payload["featureGates"] = fgMap
	}
	mjwqn, _ := payload["manageJobsWithoutQueueName"].(bool)
	s.mu.Lock()
	s.manageJobsWithoutQueueName = mjwqn
	s.managedJobsNamespaceSelector = nsSel
	s.mu.Unlock()
	s.logNamespaceScopeSelector(true)
	return payload, true
}

func (s *Scraper) scrapeKueueConfiguration(ctx context.Context, now time.Time) {
	payload, shouldReconcile := s.fetchKueueConfiguration(ctx)
	if !shouldReconcile {
		return
	}
	if payload == nil {
		s.reconcileInfraKind("Configuration", now, nil)
		return
	}
	s.reconcileInfraKind("Configuration", now, map[string]cachedObject{
		"kueue-configuration": {
			name:       "kueue-configuration",
			digest:     canonicalDigest(payload),
			observedAt: now,
			payload:    payload,
		},
	})
}

func sanitizeInfraWatchPayload(eventType watch.EventType, sanitize func() map[string]any) (payload any, delPayloadFn func() any, ok bool) {
	switch eventType {
	case watch.Added, watch.Modified:
		if p := sanitize(); p != nil {
			return p, nil, true
		}
		return nil, nil, false
	case watch.Deleted:
		return nil, func() any {
			if p := sanitize(); p != nil {
				return p
			}
			return nil
		}, true
	default:
		return nil, nil, false
	}
}

func (s *Scraper) handleInfraObjectWatchEventAt(
	eventType watch.EventType,
	kind string,
	cacheKey string,
	name string,
	namespace string,
	payload any,
	now time.Time,
) {
	s.handleInfraWatchEventAt(eventType, kind, cacheKey, name, namespace, extractResourceVersionFromPayload(payload), payload, nil, now)
}

func (s *Scraper) handleInfraWatchEventAt(
	eventType watch.EventType,
	kind string,
	cacheKey string,
	name string,
	namespace string,
	rv string,
	payload any,
	delPayloadFn func() any,
	now time.Time,
) {
	s.handleInfraWatchEventWithRawSigAt(eventType, kind, cacheKey, name, namespace, rv, payload, delPayloadFn, "", 0, now)
}

func (s *Scraper) handleInfraWatchEventWithRawSigAt(
	eventType watch.EventType,
	kind string,
	cacheKey string,
	name string,
	namespace string,
	rv string,
	payload any,
	delPayloadFn func() any,
	rawSig string,
	rawSigGen uint64,
	now time.Time,
) {
	if cacheKey == "" {
		return
	}
	switch eventType {
	case watch.Added, watch.Modified:
		if payload == nil {
			return
		}
	case watch.Deleted:
		if payload == nil && delPayloadFn == nil {
			return
		}
	default:
		return
	}
	// Compute digest and RV outside s.mu so other watcher goroutines never stall.
	if rv == "" && payload != nil {
		rv = extractResourceVersionFromPayload(payload)
	}
	eventRV := parseResourceVersion(rv)
	var digest string
	if eventType == watch.Added || eventType == watch.Modified {
		digest = canonicalDigest(payload)
	}

	var (
		ev           *InfraEvent
		seq          uint64
		hasSeq       bool
		needDelBuild bool
	)
	s.mu.Lock()
	kindCache, ok := s.infraCache[kind]
	if !ok {
		kindCache = make(map[string]cachedObject)
		s.infraCache[kind] = kindCache
	}
	delMap, ok := s.deletedInfra[kind]
	if !ok {
		delMap = make(map[string]infraTombstone)
		s.deletedInfra[kind] = delMap
	}
	switch eventType {
	case watch.Added, watch.Modified:
		prev, existed := kindCache[cacheKey]
		if existed && isOlderRV(rv, prev.resourceVersion) {
			s.mu.Unlock()
			return
		}
		if !existed {
			if tomb, wasDeleted := delMap[cacheKey]; wasDeleted && eventRV > 0 && tomb.rv > 0 && eventRV <= tomb.rv {
				s.mu.Unlock()
				return
			}
			delete(delMap, cacheKey)
			kindCache[cacheKey] = cachedObject{
				name:            name,
				namespace:       namespace,
				digest:          digest,
				rawSig:          rawSig,
				rawSigGen:       rawSigGen,
				resourceVersion: rv,
				rv:              eventRV,
				observedAt:      now,
				payload:         payload,
			}
			evVal := s.newInfraEvent(now, EventNew, payload)
			ev = &evVal
			seq = s.allocInfraSeqLocked()
			hasSeq = true
		} else if prev.digest != digest {
			delete(delMap, cacheKey)
			kindCache[cacheKey] = cachedObject{
				name:            name,
				namespace:       namespace,
				digest:          digest,
				rawSig:          rawSig,
				rawSigGen:       rawSigGen,
				resourceVersion: rv,
				rv:              eventRV,
				observedAt:      now,
				payload:         payload,
			}
			evVal := s.newInfraEvent(now, EventUpdate, payload)
			ev = &evVal
			seq = s.allocInfraSeqLocked()
			hasSeq = true
		} else {
			delete(delMap, cacheKey)
			if rv != "" {
				prev.resourceVersion = rv
			}
			if eventRV > prev.rv {
				prev.rv = eventRV
			}
			if rawSig != "" {
				prev.rawSig = rawSig
				prev.rawSigGen = rawSigGen
			}
			prev.observedAt = now
			kindCache[cacheKey] = prev
		}
	case watch.Deleted:
		tombRV := eventRV
		if prev, existed := kindCache[cacheKey]; existed {
			if prev.rv > tombRV {
				tombRV = prev.rv
			}
			delete(kindCache, cacheKey)
			evVal := s.newInfraEvent(now, EventDeleted, prev.payload)
			ev = &evVal
			seq = s.allocInfraSeqLocked()
			hasSeq = true
		} else if !s.isDuplicateInfraDeleteLocked(delMap, cacheKey, eventRV, now) {
			if payload != nil {
				evVal := s.newInfraEvent(now, EventDeleted, payload)
				ev = &evVal
			} else {
				needDelBuild = true
			}
			seq = s.allocInfraSeqLocked()
			hasSeq = true
		}
		if prevTomb, ok := delMap[cacheKey]; ok && prevTomb.rv > tombRV {
			tombRV = prevTomb.rv
		}
		delMap[cacheKey] = infraTombstone{deletedAt: now, rv: tombRV}
		s.maybePruneTombstonesLocked(now, len(delMap))
	}
	s.mu.Unlock()

	if needDelBuild {
		if delPayload := delPayloadFn(); delPayload != nil {
			evVal := s.newInfraEvent(now, EventDeleted, delPayload)
			ev = &evVal
		}
	}
	if hasSeq {
		var batch []InfraEvent
		if ev != nil {
			batch = []InfraEvent{*ev}
		}
		s.commitInfraEvents(seq, kind+" watch event", batch)
	}
}

func listRVOrZero(rv string) string {
	if rv != "" {
		return rv
	}
	return "0"
}

type ptrMetaObj[T any] interface {
	*T
	metav1.Object
	runtime.Object
}

type kueueInfraSpec[T any, PT ptrMetaObj[T]] struct {
	kind           string
	namespaced     bool
	list           func(context.Context) ([]T, string, error)
	watch          func(context.Context, metav1.ListOptions) (watch.Interface, error)
	inScope        func(PT) bool
	sanitize       func(PT, SensitiveDataHasher) map[string]any
	preRegister    func([]T)
	preRegisterOne func(PT)
}

type kueueInfraBinding struct {
	kind          string
	scrape        func(ctx context.Context, now time.Time) (string, error)
	reconcileSnap func(snap *initialStartupSnapshot, now time.Time) (string, bool)
	watch         func(ctx context.Context, initialRV string, onReady func())
}

func infraCacheKeyAndNS(namespaced bool, name, ns string) (cacheKey, outNS string) {
	if namespaced {
		return ns + "/" + name, ns
	}
	return name, ""
}

func reconcileInfraSpec[T any, PT ptrMetaObj[T]](
	s *Scraper,
	spec kueueInfraSpec[T, PT],
	items []T,
	now time.Time,
	listStartedAt time.Time,
	rv string,
) string {
	return reconcileInfraItems(
		s,
		spec.kind,
		now,
		listStartedAt,
		rv,
		items,
		spec.preRegister,
		func(item *T) (string, string, string, string, map[string]any, bool) {
			obj := PT(item)
			if spec.inScope != nil && !spec.inScope(obj) {
				return "", "", "", "", nil, false
			}
			name := obj.GetName()
			key, ns := infraCacheKeyAndNS(spec.namespaced, name, obj.GetNamespace())
			return key, name, ns, obj.GetResourceVersion(), spec.sanitize(obj, s.hasher), true
		},
	)
}

func scrapeInfraSpec[T any, PT ptrMetaObj[T]](
	s *Scraper,
	spec kueueInfraSpec[T, PT],
	ctx context.Context,
	now time.Time,
) (string, error) {
	return scrapeInfraListWithReconcile(
		s,
		spec.kind,
		now,
		func() ([]T, string, error) { return spec.list(ctx) },
		func(items []T, ts, listStartedAt time.Time, rv string) string {
			return reconcileInfraSpec(s, spec, items, ts, listStartedAt, rv)
		},
	)
}

func watchInfraSpec[T any, PT ptrMetaObj[T]](
	s *Scraper,
	spec kueueInfraSpec[T, PT],
	ctx context.Context,
	initialRV string,
	onReady func(),
) {
	s.runWatchLoop(
		ctx,
		spec.kind,
		initialRV,
		onReady,
		func(ctx context.Context) (string, error) { return scrapeInfraSpec(s, spec, ctx, time.Now().UTC()) },
		spec.watch,
		func(et watch.EventType, rawObj runtime.Object) {
			obj, ok := rawObj.(PT)
			if !ok || (*T)(obj) == nil {
				return
			}
			name := obj.GetName()
			if name == "" {
				return
			}
			if spec.preRegisterOne != nil {
				spec.preRegisterOne(obj)
			}
			// Check namespace scope BEFORE allocating an infraWriter sequence number or building
			// deferred delete payloads so out-of-scope watches never HOL-block infra.json.
			if spec.inScope != nil && !spec.inScope(obj) {
				return
			}
			key, ns := infraCacheKeyAndNS(spec.namespaced, name, obj.GetNamespace())
			payload, delPayloadFn, ok := sanitizeInfraWatchPayload(et, func() map[string]any {
				return spec.sanitize(obj, s.hasher)
			})
			if !ok {
				return
			}
			s.handleInfraWatchEventAt(et, spec.kind, key, name, ns, obj.GetResourceVersion(), payload, delPayloadFn, time.Now().UTC())
		},
	)
}

func newKueueInfraBinding[T any, PT ptrMetaObj[T]](
	s *Scraper,
	spec kueueInfraSpec[T, PT],
	fromSnap func(*initialStartupSnapshot) ([]T, time.Time, string, bool),
) kueueInfraBinding {
	return kueueInfraBinding{
		kind: spec.kind,
		scrape: func(ctx context.Context, now time.Time) (string, error) {
			return scrapeInfraSpec(s, spec, ctx, now)
		},
		reconcileSnap: func(snap *initialStartupSnapshot, now time.Time) (string, bool) {
			if snap == nil || fromSnap == nil {
				return "", false
			}
			items, startAt, rv, ok := fromSnap(snap)
			if !ok {
				return "", false
			}
			if startAt.IsZero() {
				startAt = snapshotStartTime(now)
			}
			return reconcileInfraSpec(s, spec, items, now, startAt, rv), true
		},
		watch: func(ctx context.Context, initialRV string, onReady func()) {
			watchInfraSpec(s, spec, ctx, initialRV, onReady)
		},
	}
}

func (s *Scraper) kueueInfraBindings() []kueueInfraBinding {
	if s.kueueClient == nil {
		return nil
	}
	kc := s.kueueClient.KueueV1beta2()
	return []kueueInfraBinding{
		newKueueInfraBinding(s, kueueInfraSpec[kueuev1beta2.ClusterQueue, *kueuev1beta2.ClusterQueue]{
			kind: "ClusterQueue",
			list: func(ctx context.Context) ([]kueuev1beta2.ClusterQueue, string, error) {
				l, err := kc.ClusterQueues().List(ctx, metav1.ListOptions{})
				if err != nil {
					return nil, "", err
				}
				return l.Items, l.ResourceVersion, nil
			},
			watch:    kc.ClusterQueues().Watch,
			sanitize: SanitizeClusterQueue,
			preRegisterOne: func(cq *kueuev1beta2.ClusterQueue) {
				registerClusterQueueProtectedNames(s.hasher, cq)
			},
			preRegister: func(list []kueuev1beta2.ClusterQueue) {
				if !isFullAnonymization(s.hasher) {
					return
				}
				for i := range list {
					registerClusterQueueProtectedNames(s.hasher, &list[i])
				}
			},
		}, func(snap *initialStartupSnapshot) ([]kueuev1beta2.ClusterQueue, time.Time, string, bool) {
			return snap.clusterQueues, snap.clusterQueuesStart, snap.clusterQueuesRV, snap.hasClusterQueues
		}),
		newKueueInfraBinding(s, kueueInfraSpec[kueuev1beta2.Cohort, *kueuev1beta2.Cohort]{
			kind: "Cohort",
			list: func(ctx context.Context) ([]kueuev1beta2.Cohort, string, error) {
				l, err := kc.Cohorts().List(ctx, metav1.ListOptions{})
				if err != nil {
					return nil, "", err
				}
				return l.Items, l.ResourceVersion, nil
			},
			watch:    kc.Cohorts().Watch,
			sanitize: SanitizeCohort,
			preRegisterOne: func(cohort *kueuev1beta2.Cohort) {
				registerCohortProtectedNames(s.hasher, cohort)
			},
			preRegister: func(list []kueuev1beta2.Cohort) {
				if !isFullAnonymization(s.hasher) {
					return
				}
				for i := range list {
					registerCohortProtectedNames(s.hasher, &list[i])
				}
			},
		}, func(snap *initialStartupSnapshot) ([]kueuev1beta2.Cohort, time.Time, string, bool) {
			return snap.cohorts, snap.cohortsStart, snap.cohortsRV, snap.hasCohorts
		}),
		newKueueInfraBinding(s, kueueInfraSpec[kueuev1beta2.LocalQueue, *kueuev1beta2.LocalQueue]{
			kind:       "LocalQueue",
			namespaced: true,
			list: func(ctx context.Context) ([]kueuev1beta2.LocalQueue, string, error) {
				l, err := kc.LocalQueues("").List(ctx, metav1.ListOptions{})
				if err != nil {
					return nil, "", err
				}
				return l.Items, l.ResourceVersion, nil
			},
			watch: kc.LocalQueues("").Watch,
			inScope: func(lq *kueuev1beta2.LocalQueue) bool {
				return lq != nil && s.namespaceInScope(lq.Namespace)
			},
			sanitize: SanitizeLocalQueue,
			preRegisterOne: func(lq *kueuev1beta2.LocalQueue) {
				if !isFullAnonymization(s.hasher) || lq == nil {
					return
				}
				registerProtectedName(s.hasher, "LocalQueue", lq.Name)
				registerProtectedName(s.hasher, "Namespace", lq.Namespace)
				if lq.Spec.ClusterQueue != "" {
					registerProtectedName(s.hasher, "ClusterQueue", string(lq.Spec.ClusterQueue))
				}
			},
			preRegister: func(list []kueuev1beta2.LocalQueue) {
				if !isFullAnonymization(s.hasher) {
					return
				}
				for i := range list {
					registerProtectedName(s.hasher, "LocalQueue", list[i].Name)
					registerProtectedName(s.hasher, "Namespace", list[i].Namespace)
					if list[i].Spec.ClusterQueue != "" {
						registerProtectedName(s.hasher, "ClusterQueue", string(list[i].Spec.ClusterQueue))
					}
				}
			},
		}, func(snap *initialStartupSnapshot) ([]kueuev1beta2.LocalQueue, time.Time, string, bool) {
			return snap.localQueues, snap.localQueuesStart, snap.localQueuesRV, snap.hasLocalQueues
		}),
		newKueueInfraBinding(s, kueueInfraSpec[kueuev1beta2.ResourceFlavor, *kueuev1beta2.ResourceFlavor]{
			kind: "ResourceFlavor",
			list: func(ctx context.Context) ([]kueuev1beta2.ResourceFlavor, string, error) {
				l, err := kc.ResourceFlavors().List(ctx, metav1.ListOptions{})
				if err != nil {
					return nil, "", err
				}
				return l.Items, l.ResourceVersion, nil
			},
			watch:    kc.ResourceFlavors().Watch,
			sanitize: SanitizeResourceFlavor,
			preRegisterOne: func(rf *kueuev1beta2.ResourceFlavor) {
				if !isFullAnonymization(s.hasher) || rf == nil {
					return
				}
				registerProtectedName(s.hasher, "ResourceFlavor", rf.Name)
				if rf.Spec.TopologyName != nil && *rf.Spec.TopologyName != "" {
					registerProtectedName(s.hasher, "Topology", string(*rf.Spec.TopologyName))
				}
			},
			preRegister: func(list []kueuev1beta2.ResourceFlavor) {
				if !isFullAnonymization(s.hasher) {
					return
				}
				for i := range list {
					registerProtectedName(s.hasher, "ResourceFlavor", list[i].Name)
					if list[i].Spec.TopologyName != nil && *list[i].Spec.TopologyName != "" {
						registerProtectedName(s.hasher, "Topology", string(*list[i].Spec.TopologyName))
					}
				}
			},
		}, func(snap *initialStartupSnapshot) ([]kueuev1beta2.ResourceFlavor, time.Time, string, bool) {
			return snap.resourceFlavors, snap.resourceFlavorsAt, snap.resourceFlavorsRV, snap.hasResourceFlavors
		}),
		newKueueInfraBinding(s, kueueInfraSpec[kueuev1beta2.Topology, *kueuev1beta2.Topology]{
			kind: "Topology",
			list: func(ctx context.Context) ([]kueuev1beta2.Topology, string, error) {
				l, err := kc.Topologies().List(ctx, metav1.ListOptions{})
				if err != nil {
					return nil, "", err
				}
				return l.Items, l.ResourceVersion, nil
			},
			watch:    kc.Topologies().Watch,
			sanitize: SanitizeTopology,
			preRegisterOne: func(topo *kueuev1beta2.Topology) {
				if !isFullAnonymization(s.hasher) || topo == nil {
					return
				}
				registerProtectedName(s.hasher, "Topology", topo.Name)
			},
			preRegister: func(list []kueuev1beta2.Topology) {
				if !isFullAnonymization(s.hasher) {
					return
				}
				for i := range list {
					registerProtectedName(s.hasher, "Topology", list[i].Name)
				}
			},
		}, func(snap *initialStartupSnapshot) ([]kueuev1beta2.Topology, time.Time, string, bool) {
			return snap.topologies, snap.topologiesAt, snap.topologiesRV, snap.hasTopologies
		}),
		newKueueInfraBinding(s, kueueInfraSpec[kueuev1beta2.WorkloadPriorityClass, *kueuev1beta2.WorkloadPriorityClass]{
			kind: "WorkloadPriorityClass",
			list: func(ctx context.Context) ([]kueuev1beta2.WorkloadPriorityClass, string, error) {
				l, err := kc.WorkloadPriorityClasses().List(ctx, metav1.ListOptions{})
				if err != nil {
					return nil, "", err
				}
				return l.Items, l.ResourceVersion, nil
			},
			watch:    kc.WorkloadPriorityClasses().Watch,
			sanitize: SanitizeWorkloadPriorityClass,
		}, nil),
		newKueueInfraBinding(s, kueueInfraSpec[kueuev1beta2.AdmissionCheck, *kueuev1beta2.AdmissionCheck]{
			kind: "AdmissionCheck",
			list: func(ctx context.Context) ([]kueuev1beta2.AdmissionCheck, string, error) {
				l, err := kc.AdmissionChecks().List(ctx, metav1.ListOptions{})
				if err != nil {
					return nil, "", err
				}
				return l.Items, l.ResourceVersion, nil
			},
			watch:    kc.AdmissionChecks().Watch,
			sanitize: SanitizeAdmissionCheck,
		}, nil),
		newKueueInfraBinding(s, kueueInfraSpec[kueuev1beta2.MultiKueueConfig, *kueuev1beta2.MultiKueueConfig]{
			kind: "MultiKueueConfig",
			list: func(ctx context.Context) ([]kueuev1beta2.MultiKueueConfig, string, error) {
				l, err := kc.MultiKueueConfigs().List(ctx, metav1.ListOptions{})
				if err != nil {
					return nil, "", err
				}
				return l.Items, l.ResourceVersion, nil
			},
			watch:    kc.MultiKueueConfigs().Watch,
			sanitize: SanitizeMultiKueueConfig,
		}, nil),
		newKueueInfraBinding(s, kueueInfraSpec[kueuev1beta2.MultiKueueCluster, *kueuev1beta2.MultiKueueCluster]{
			kind: "MultiKueueCluster",
			list: func(ctx context.Context) ([]kueuev1beta2.MultiKueueCluster, string, error) {
				l, err := kc.MultiKueueClusters().List(ctx, metav1.ListOptions{})
				if err != nil {
					return nil, "", err
				}
				return l.Items, l.ResourceVersion, nil
			},
			watch:    kc.MultiKueueClusters().Watch,
			sanitize: SanitizeMultiKueueCluster,
		}, nil),
	}
}

func (s *Scraper) scrapeRuntimeClasses(ctx context.Context, now time.Time) {
	if s.kubeClient == nil {
		return
	}
	_, _ = scrapeInfraList(
		s,
		"RuntimeClass",
		now,
		func() ([]nodev1.RuntimeClass, string, error) {
			list, err := s.kubeClient.NodeV1().RuntimeClasses().List(ctx, metav1.ListOptions{})
			if err != nil {
				return nil, "", err
			}
			return list.Items, list.ResourceVersion, nil
		},
		func(rc *nodev1.RuntimeClass) (string, string, string, string, map[string]any, bool) {
			return rc.Name, rc.Name, "", rc.ResourceVersion, SanitizeRuntimeClass(rc, s.hasher), true
		},
	)
}

func (s *Scraper) scrapePriorityClasses(ctx context.Context, now time.Time) {
	if s.kubeClient == nil {
		return
	}
	_, _ = scrapeInfraList(
		s,
		"PriorityClass",
		now,
		func() ([]schedulingv1.PriorityClass, string, error) {
			list, err := s.kubeClient.SchedulingV1().PriorityClasses().List(ctx, metav1.ListOptions{})
			if err != nil {
				return nil, "", err
			}
			return list.Items, list.ResourceVersion, nil
		},
		func(pc *schedulingv1.PriorityClass) (string, string, string, string, map[string]any, bool) {
			if pc.Name == "system-cluster-critical" || pc.Name == "system-node-critical" {
				return "", "", "", "", nil, false
			}
			return pc.Name, pc.Name, "", pc.ResourceVersion, SanitizePriorityClass(pc, s.hasher), true
		},
	)
}

func (s *Scraper) ensurePodDeploymentOwnership(ctx context.Context, pod *corev1.Pod) {
	if pod == nil || s.kubeClient == nil {
		return
	}
	if ctx == nil {
		ctx = s.baseCtx()
	}
	podKey := pod.Namespace + "/" + pod.Name
	var rsOwner, depOwner, depOwnerUID string
	for _, ref := range pod.OwnerReferences {
		switch ref.Kind {
		case "Deployment":
			depOwner = ref.Name
			depOwnerUID = string(ref.UID)
		case "ReplicaSet":
			rsOwner = ref.Name
		}
	}
	if depOwner == "" && rsOwner == "" {
		return
	}
	rsKey := pod.Namespace + "/" + rsOwner
	s.mu.Lock()
	if s.podToDeployment[podKey] != "" || s.nonDeploymentPods[podKey] {
		s.mu.Unlock()
		return
	}
	if depOwner == "" && rsOwner != "" {
		if s.nonDeploymentReplicaSets[rsKey] {
			s.setPodReplicaSetLocked(podKey, pod.Namespace, rsOwner)
			s.nonDeploymentPods[podKey] = true
			s.mu.Unlock()
			return
		}
		depOwner = s.replicaSetToDeployment[rsKey]
		depOwnerUID = s.replicaSetToDeploymentUID[rsKey]
	}
	if depOwner != "" {
		if depOwnerUID == "" || s.deletedDeploymentUIDs[depOwnerUID] == "" {
			if rsOwner != "" {
				s.setReplicaSetDeploymentLocked(rsKey, pod.Namespace, rsOwner, depOwner, depOwnerUID)
				s.setPodReplicaSetLocked(podKey, pod.Namespace, rsOwner)
			}
			s.podToDeployment[podKey] = depOwner
			if depOwnerUID != "" {
				s.podToDeploymentUID[podKey] = depOwnerUID
			}
		}
		s.mu.Unlock()
		return
	}
	s.mu.Unlock()

	getCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	rs, rsErr := s.kubeClient.AppsV1().ReplicaSets(pod.Namespace).Get(getCtx, rsOwner, metav1.GetOptions{})
	if rsErr == nil && rs != nil {
		for _, ref := range rs.OwnerReferences {
			if ref.Kind == "Deployment" && ref.Name != "" {
				depOwner = ref.Name
				depOwnerUID = string(ref.UID)
				break
			}
		}
	}
	s.mu.Lock()
	if depOwner == "" && rsOwner != "" && pod.Labels != nil {
		if pth := pod.Labels["pod-template-hash"]; pth != "" && strings.HasSuffix(rsOwner, "-"+pth) {
			candDep := strings.TrimSuffix(rsOwner, "-"+pth)
			wfKey := "Deployment/" + pod.Namespace + "/" + candDep
			if _, tracked := s.workflowStates[wfKey]; tracked || s.deploymentWlStates[wfKey] != nil {
				depOwner = candDep
				depOwnerUID = s.activeDeploymentUID[wfKey]
			}
		}
	}
	if rsOwner != "" {
		s.setPodReplicaSetLocked(podKey, pod.Namespace, rsOwner)
	}
	if depOwner != "" {
		if depOwnerUID == "" || s.deletedDeploymentUIDs[depOwnerUID] == "" {
			if rsOwner != "" {
				s.setReplicaSetDeploymentLocked(rsKey, pod.Namespace, rsOwner, depOwner, depOwnerUID)
			}
			s.podToDeployment[podKey] = depOwner
			if depOwnerUID != "" {
				s.podToDeploymentUID[podKey] = depOwnerUID
			}
		}
	} else if rsOwner == "" || rsErr == nil || apierrors.IsForbidden(rsErr) {
		if rsOwner != "" && (rsErr == nil || apierrors.IsForbidden(rsErr)) {
			s.nonDeploymentReplicaSets[rsKey] = true
		}
		s.nonDeploymentPods[podKey] = true
	}
	s.mu.Unlock()
}

func (s *Scraper) scrapeScheduledAndRunningPods(ctx context.Context, now time.Time) {
	s.scrapeScheduledAndRunningPodsWithList(ctx, now, nil)
}

type precomputedPodMetrics struct {
	reqs      corev1.ResourceList
	schedTime *metav1.Time
}

func buildScrapedPodPayloadPrecomputed(
	pod *corev1.Pod,
	pm precomputedPodMetrics,
	firstNoticeTime time.Time,
	deletionTime *time.Time,
	linkage PodWorkloadLinkage,
	hasher SensitiveDataHasher,
) ScrapedPodPayload {
	return buildScrapedPodPayloadWithMetrics(pod, pm.reqs, pm.schedTime, firstNoticeTime, deletionTime, linkage, hasher)
}

func (s *Scraper) scrapeScheduledAndRunningPodsWithList(ctx context.Context, now time.Time, prelistedPods []corev1.Pod) {
	s.scrapeScheduledAndRunningPodsWithSnapshot(ctx, now, now, 0, prelistedPods)
}

func (s *Scraper) scrapeScheduledAndRunningPodsWithSnapshot(ctx context.Context, now, listStartedAt time.Time, listRV uint64, prelistedPods []corev1.Pod) {
	if s.kubeClient == nil && prelistedPods == nil {
		return
	}
	eventNow := now
	if listStartedAt.IsZero() {
		listStartedAt = now
	}
	var items []corev1.Pod
	if prelistedPods != nil {
		items = prelistedPods
	} else {
		listStartedAt = snapshotStartTime(now)
		if wallNow := time.Now().UTC(); wallNow.After(eventNow) {
			eventNow = wallNow
		}
		list, err := s.kubeClient.CoreV1().Pods("").List(ctx, metav1.ListOptions{})
		if err != nil {
			log.Printf("WARN failed to list Pods: %v", err)
			return
		}
		listRV = parseResourceVersion(list.ResourceVersion)
		items = list.Items
	}

	inScopeItems := make([]corev1.Pod, 0, len(items))
	newUnmanaged := make(map[string]unmanagedPodUsage)
	for i := range items {
		pod := &items[i]
		if s.namespaceInScope(pod.Namespace) {
			inScopeItems = append(inScopeItems, *pod)
			continue
		}
		if IsScheduledAndRunningPod(pod) {
			newUnmanaged[pod.Namespace+"/"+pod.Name] = unmanagedPodUsage{
				node: pod.Spec.NodeName,
				uid:  string(pod.UID),
				reqs: ComputePodResourceRequest(pod),
			}
		}
	}
	s.mu.Lock()
	s.unmanagedPods = newUnmanaged
	s.mu.Unlock()
	items = inScopeItems

	presentActive := make(map[string]bool, len(items))
	terminalPods := make(map[string]*corev1.Pod)
	precomputed := make(map[string]precomputedPodMetrics, len(items))

	// Resolve RS ownership and compute Pod resource requests / scheduling time OUTSIDE s.mu.
	for i := range items {
		pod := &items[i]
		key := pod.Namespace + "/" + pod.Name
		if IsScheduledAndRunningPod(pod) {
			s.ensurePodDeploymentOwnership(ctx, pod)
			precomputed[key] = precomputedPodMetrics{
				reqs:      ComputePodResourceRequest(pod),
				schedTime: ExtractPodSchedulingTime(pod),
			}
		} else if IsTerminalPod(pod) || (pod.DeletionTimestamp != nil && !pod.DeletionTimestamp.IsZero()) {
			terminalPods[key] = pod
			precomputed[key] = precomputedPodMetrics{
				reqs:      ComputePodResourceRequest(pod),
				schedTime: ExtractPodSchedulingTime(pod),
			}
		}
	}

	var (
		events []InfraEvent
		seq    uint64
		hasSeq bool
	)

	s.mu.Lock()
	s.pruneDeletedPodUIDsLocked(eventNow)
	for i := range items {
		pod := &items[i]
		key := pod.Namespace + "/" + pod.Name
		if IsScheduledAndRunningPod(pod) {
			podUID := string(pod.UID)
			effectiveListRV := listRV
			if effectiveListRV == 0 {
				effectiveListRV = parseResourceVersion(pod.ResourceVersion)
			}
			if tomb, wasDeleted := s.deletedPods[key]; wasDeleted {
				if tomb.uid != "" && podUID == tomb.uid {
					continue
				}
				if isSnapshotStale(listStartedAt, effectiveListRV, tomb.deletedAt, tomb.rv) {
					continue
				}
				delete(s.deletedPods, key)
			}
			if st, ok := s.podStates[key]; ok {
				if st.deleted {
					if st.uid != "" && podUID == st.uid {
						continue
					}
					if isSnapshotStale(listStartedAt, effectiveListRV, st.deletedAt, st.lastRV) {
						continue
					}
					delete(s.podStates, key)
				} else if isSnapshotStale(listStartedAt, effectiveListRV, st.lastEventTime, st.lastRV) {
					presentActive[key] = true
					continue
				} else if st.emittedNew && st.uid != "" && podUID != "" && podUID != st.uid {
					// Same-name Pod was replaced by a different UID during a watch gap:
					// emit Deleted for the old incarnation before recording New for the new one.
					delPayload := st.lastPayload
					t := metav1.NewTime(now.UTC())
					delPayload.DeletionTime = &t
					events = append(events, s.newInfraEvent(now, EventDeleted, delPayload))
					delete(s.podStates, key)
					s.cleanupPodOwnershipLocked(key)
					s.indexPodDeploymentOwnershipLocked(pod)
				}
			}
			presentActive[key] = true
			if ev := s.observeScheduledRunningPodLocked(pod, precomputed[key], eventNow); ev != nil {
				events = append(events, *ev)
			}
		}
	}

	podKeys := make([]string, 0, len(s.podStates))
	for k := range s.podStates {
		podKeys = append(podKeys, k)
	}
	sort.Strings(podKeys)
	for _, k := range podKeys {
		st := s.podStates[k]
		if st.deleted {
			// Evict previously terminated pods once they are no longer present in etcd (e.g., their
			// watch.Deleted was missed during a 410 gap) while keeping a TTL-bounded tombstone.
			if !presentActive[k] {
				if _, isTerm := terminalPods[k]; !isTerm && !isSnapshotStale(listStartedAt, listRV, st.deletedAt, st.lastRV) {
					if _, hasTomb := s.deletedPods[k]; !hasTomb {
						s.deletedPods[k] = podDeletionTombstone{
							uid:       st.uid,
							deletedAt: now,
							rv:        max(st.lastRV, listRV),
						}
					}
					delete(s.podStates, k)
					s.cleanupPodOwnershipLocked(k)
				}
			}
			continue
		}
		// Guard against the stale periodic List() race: if a pod was bound by kube-scheduler and
		// observed via the real-time Pod watch *after* Pods().List() started, its absence from
		// presentActive (or an older terminated incarnation in terminalPods) is solely due to the
		// older List() snapshot—do NOT mark the live incarnation deleted!
		if !presentActive[k] {
			if termPod, isTerm := terminalPods[k]; isTerm {
				termSnapRV := max(listRV, parseResourceVersion(termPod.ResourceVersion))
				if (termPod.UID != "" && st.uid != "" && string(termPod.UID) != st.uid) ||
					isSnapshotStale(listStartedAt, termSnapRV, st.firstNoticeTime, st.lastRV) ||
					isSnapshotStale(listStartedAt, termSnapRV, st.lastEventTime, st.lastRV) {
					continue
				}
			} else if isSnapshotStale(listStartedAt, listRV, st.firstNoticeTime, st.lastRV) || isSnapshotStale(listStartedAt, listRV, st.lastEventTime, st.lastRV) {
				continue
			}
		}
		if !st.emittedNew && st.lastPayload.Placement != "" {
			st.emittedNew = true
			events = append(events, s.newInfraEvent(st.firstNoticeTime, EventNew, st.lastPayload))
		}
		if st.emittedNew && !presentActive[k] {
			delEventTime := eventNow
			if delEventTime.Before(st.firstNoticeTime) {
				delEventTime = st.firstNoticeTime
			}
			endTime := delEventTime
			var delPayload ScrapedPodPayload
			if termPod, ok := terminalPods[k]; ok {
				endTime = ExtractPodEndTime(termPod, delEventTime)
				if endTime.Before(st.firstNoticeTime) {
					endTime = st.firstNoticeTime
				}
				linkage := s.resolvePodWorkloadLinkageLocked(termPod)
				delPayload = buildScrapedPodPayloadPrecomputed(termPod, precomputed[k], st.firstNoticeTime, &endTime, linkage, s.hasher)
				if delPayload.Placement == "" && st.lastPayload.Placement != "" {
					delPayload.Placement = st.lastPayload.Placement
				}
				if delPayload.SchedulingTime == nil && st.lastPayload.SchedulingTime != nil {
					delPayload.SchedulingTime = st.lastPayload.SchedulingTime
				}
				mergePreservedPodLinkage(&delPayload, st.lastPayload)
				if termPod.UID != "" {
					st.uid = string(termPod.UID)
				}
				st.deleted = true
				st.deletedAt = delEventTime
				st.lastEventTime = delEventTime
				if termRV := parseResourceVersion(termPod.ResourceVersion); termRV > st.lastRV {
					st.lastRV = termRV
				}
				if listRV > st.lastRV {
					st.lastRV = listRV
				}
				st.lastPayload = ScrapedPodPayload{}
				s.cleanupPodOwnershipLocked(k)
			} else {
				delPayload = st.lastPayload
				t := metav1.NewTime(endTime.UTC())
				delPayload.DeletionTime = &t
				s.deletedPods[k] = podDeletionTombstone{
					uid:       st.uid,
					deletedAt: delEventTime,
					rv:        max(st.lastRV, listRV),
				}
				delete(s.podStates, k)
				s.cleanupPodOwnershipLocked(k)
			}
			if st.uid != "" {
				s.deletedPodUIDs[st.uid] = delEventTime
			} else {
				s.deletedPodUIDs[k] = delEventTime
			}
			events = append(events, s.newInfraEvent(delEventTime, EventDeleted, delPayload))
		}
	}
	s.maybePruneTombstonesLocked(now, len(s.deletedPods))
	if len(events) > 0 {
		seq = s.allocInfraSeqLocked()
		hasSeq = true
	}
	s.mu.Unlock()

	if hasSeq {
		s.commitInfraEvents(seq, "Pod event", events)
	}
	s.flushUnmanagedNodeUsage(eventNow)
}

func (s *Scraper) observeUnmanagedPod(eventType watch.EventType, pod *corev1.Pod) {
	if pod == nil || pod.Namespace == "" || pod.Name == "" {
		return
	}
	key := pod.Namespace + "/" + pod.Name
	uid := string(pod.UID)
	active := eventType != watch.Deleted && IsScheduledAndRunningPod(pod)
	var reqs corev1.ResourceList
	if active {
		reqs = ComputePodResourceRequest(pod)
	}
	s.mu.Lock()
	if active {
		s.unmanagedPods[key] = unmanagedPodUsage{
			node: pod.Spec.NodeName,
			uid:  uid,
			reqs: reqs,
		}
	} else if cur, exists := s.unmanagedPods[key]; exists {
		if cur.uid == "" || uid == "" || cur.uid == uid {
			delete(s.unmanagedPods, key)
		}
	}
	s.mu.Unlock()
}

// unmanagedPodAggregateName builds the synthetic aggregate Pod name for a node while
// ensuring it never exceeds Kubernetes' 253-character DNS-1123 subdomain limit even when
// raw node names are longer than 238 characters without --full-anonymization.
func unmanagedPodAggregateName(placement string) string {
	const (
		prefix = "unmanaged-pods-"
		maxLen = 253
	)
	full := prefix + placement
	if len(full) <= maxLen {
		return full
	}
	sum := sha256.Sum256([]byte(placement))
	suffix := "-" + hex.EncodeToString(sum[:4])
	keep := maxLen - len(prefix) - len(suffix)
	head := strings.TrimRight(placement[:keep], ".-")
	if head == "" {
		return prefix + hex.EncodeToString(sum[:8])
	}
	return prefix + head + suffix
}

func (s *Scraper) collectUnmanagedNodeUsageEventsLocked(now time.Time) []InfraEvent {
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}
	type nodeSum struct {
		count int32
		reqs  corev1.ResourceList
	}

	sums := make(map[string]*nodeSum)
	for _, u := range s.unmanagedPods {
		if u.node == "" {
			continue
		}
		ns := sums[u.node]
		if ns == nil {
			ns = &nodeSum{reqs: make(corev1.ResourceList)}
			sums[u.node] = ns
		}
		ns.count++
		for resName, qty := range u.reqs {
			if qty.IsZero() {
				continue
			}
			cur, ok := ns.reqs[resName]
			if !ok {
				ns.reqs[resName] = qty.DeepCopy()
			} else {
				cur.Add(qty)
				ns.reqs[resName] = cur
			}
		}
	}
	if len(sums) == 0 && len(s.unmanagedNodeAgg) == 0 {
		return nil
	}
	nodesMap := make(map[string]struct{}, len(sums)+len(s.unmanagedNodeAgg))
	for node := range sums {
		nodesMap[node] = struct{}{}
	}
	for node := range s.unmanagedNodeAgg {
		nodesMap[node] = struct{}{}
	}
	nodes := make([]string, 0, len(nodesMap))
	for node := range nodesMap {
		nodes = append(nodes, node)
	}
	sort.Strings(nodes)

	var events []InfraEvent
	hashedInfraNS := hashKindName(s.hasher, "Namespace", schemaContract.ChamberInfraNamespace)
	for _, node := range nodes {
		sum := sums[node]
		st, exists := s.unmanagedNodeAgg[node]
		if sum == nil {
			if exists {
				delTime := now
				if delTime.Before(st.firstNotice) {
					delTime = st.firstNotice
				}
				delPayload := st.payload
				t := metav1.NewTime(delTime)
				delPayload.DeletionTime = &t
				events = append(events, s.newInfraEvent(delTime, EventDeleted, delPayload))
				delete(s.unmanagedNodeAgg, node)
			}
			continue
		}
		hashedNode := hashKindName(s.hasher, "Node", node)
		aggName := unmanagedPodAggregateName(hashedNode)
		if !exists {
			payload := ScrapedPodPayload{
				APIVersion:         "v1",
				Kind:               "Pod",
				Name:               aggName,
				Namespace:          hashedInfraNS,
				Placement:          hashedNode,
				ResourceRequest:    sum.reqs,
				FirstNoticeTime:    metav1.NewTime(now),
				AggregatedPodCount: sum.count,
			}
			s.unmanagedNodeAgg[node] = &unmanagedNodeAggState{
				firstNotice: now,
				payload:     payload,
			}
			events = append(events, s.newInfraEvent(now, EventNew, payload))
			continue
		}
		if st.payload.AggregatedPodCount != sum.count || !resourceListEqual(st.payload.ResourceRequest, sum.reqs) {
			evTime := now
			if evTime.Before(st.firstNotice) {
				evTime = st.firstNotice
			}
			payload := ScrapedPodPayload{
				APIVersion:         "v1",
				Kind:               "Pod",
				Name:               aggName,
				Namespace:          hashedInfraNS,
				Placement:          hashedNode,
				ResourceRequest:    sum.reqs,
				FirstNoticeTime:    metav1.NewTime(st.firstNotice),
				AggregatedPodCount: sum.count,
			}
			st.payload = payload
			events = append(events, s.newInfraEvent(evTime, EventUpdate, payload))
		}
	}
	return events
}

func (s *Scraper) flushUnmanagedNodeUsage(now time.Time) {
	var (
		events []InfraEvent
		seq    uint64
		hasSeq bool
	)

	s.mu.Lock()
	events = s.collectUnmanagedNodeUsageEventsLocked(now)
	if len(events) > 0 {
		seq = s.allocInfraSeqLocked()
		hasSeq = true
	}
	s.mu.Unlock()

	if hasSeq {
		s.commitInfraEvents(seq, "Unmanaged pod aggregate event", events)
	}
}

func (s *Scraper) resolvePodWorkloadLinkageLocked(pod *corev1.Pod) PodWorkloadLinkage {
	if pod == nil {
		return PodWorkloadLinkage{}
	}
	ns := pod.Namespace
	var rawWorkloadName, ownerKind, rawOwnerName, podSetName string

	// 1. Direct Kueue Workload annotations/labels on the Pod.
	// Since Kueue v0.18, pod-group-name is read from annotations before labels.
	podGroupName := ExtractPodGroupName(pod)
	if pod.Annotations != nil {
		if wl := pod.Annotations[KueueWorkloadAnnot]; wl != "" {
			rawWorkloadName = wl
		} else if wl := pod.Annotations[KueueWorkloadSliceNameAnnot]; wl != "" {
			rawWorkloadName = wl
		}
		if rh := pod.Annotations[KueueRoleHashAnnotation]; rh != "" {
			podSetName = rh
		}
	}
	if rawWorkloadName == "" {
		if wl := ExtractPrebuiltWorkloadName(pod); wl != "" {
			rawWorkloadName = wl
		}
	}
	if rawWorkloadName == "" && podGroupName != "" {
		rawWorkloadName = podGroupName
	}

	// 2. Resolve top-level workflow owner via Pod labels and OwnerReferences.
	if pod.Labels != nil {
		if jsName := pod.Labels["jobset.sigs.k8s.io/jobset-name"]; jsName != "" {
			ownerKind = "JobSet"
			rawOwnerName = jsName
		} else if lwsName := pod.Labels["leaderworkerset.sigs.k8s.io/name"]; lwsName != "" {
			ownerKind = "LeaderWorkerSet"
			rawOwnerName = lwsName
		} else if rcName := pod.Labels["ray.io/cluster"]; rcName != "" {
			if rjName, ok := s.rayClusterToRayJob[ns+"/"+rcName]; ok && rjName != "" {
				ownerKind = "RayJob"
				rawOwnerName = rjName
			} else {
				ownerKind = "RayCluster"
				rawOwnerName = rcName
			}
		} else {
			jobName := pod.Labels["batch.kubernetes.io/job-name"]
			if jobName == "" {
				jobName = pod.Labels["job-name"]
			}
			if jobName != "" {
				if jsName, ok := s.jobToJobSet[ns+"/"+jobName]; ok && jsName != "" {
					ownerKind = "JobSet"
					rawOwnerName = jsName
				} else {
					ownerKind = "Job"
					rawOwnerName = jobName
				}
			}
		}
		if podSetName == "" {
			if rj := pod.Labels["jobset.sigs.k8s.io/replicatedjob-name"]; rj != "" {
				podSetName = rj
			} else if rg := pod.Labels["ray.io/group"]; rg != "" {
				podSetName = rg
			} else if rgType := pod.Labels["ray.io/node-type"]; rgType == "head" {
				podSetName = "head"
			}
		}
	}

	if ownerKind == "" {
		for _, ref := range pod.OwnerReferences {
			switch ref.Kind {
			case "JobSet":
				ownerKind = "JobSet"
				rawOwnerName = ref.Name
			case "Job":
				if jsName, ok := s.jobToJobSet[ns+"/"+ref.Name]; ok && jsName != "" {
					ownerKind = "JobSet"
					rawOwnerName = jsName
				} else {
					ownerKind = "Job"
					rawOwnerName = ref.Name
				}
			case "LeaderWorkerSet":
				ownerKind = "LeaderWorkerSet"
				rawOwnerName = ref.Name
			case "StatefulSet":
				ownerKind = "StatefulSet"
				rawOwnerName = ref.Name
			case "RayJob":
				ownerKind = "RayJob"
				rawOwnerName = ref.Name
			case "RayCluster":
				if rjName, ok := s.rayClusterToRayJob[ns+"/"+ref.Name]; ok && rjName != "" {
					ownerKind = "RayJob"
					rawOwnerName = rjName
				} else {
					ownerKind = "RayCluster"
					rawOwnerName = ref.Name
				}
			case "ReplicaSet":
				if depName, ok := s.replicaSetToDeployment[ns+"/"+ref.Name]; ok && depName != "" {
					ownerKind = "Deployment"
					rawOwnerName = depName
				} else if pod.Labels != nil {
					if pth := pod.Labels["pod-template-hash"]; pth != "" && strings.HasSuffix(ref.Name, "-"+pth) {
						candDep := strings.TrimSuffix(ref.Name, "-"+pth)
						wfKey := "Deployment/" + ns + "/" + candDep
						if _, tracked := s.workflowStates[wfKey]; tracked || s.deploymentWlStates[wfKey] != nil {
							s.setReplicaSetDeploymentLocked(ns+"/"+ref.Name, ns, ref.Name, candDep, s.activeDeploymentUID[wfKey])
							s.podToDeployment[ns+"/"+pod.Name] = candDep
							ownerKind = "Deployment"
							rawOwnerName = candDep
						}
					}
				}
			case "Deployment":
				if _, tracked := s.workflowStates["Deployment/"+ns+"/"+ref.Name]; tracked {
					ownerKind = "Deployment"
					rawOwnerName = ref.Name
				}
			}
			if ownerKind != "" {
				break
			}
		}
	}

	if ownerKind == "" {
		if depName, ok := s.podToDeployment[ns+"/"+pod.Name]; ok && depName != "" {
			ownerKind = "Deployment"
			rawOwnerName = depName
		}
	}

	if ownerKind == "" && s.isTrackedStandalonePodLocked(pod) {
		if podGroupName != "" {
			ownerKind = "PodGroup"
			rawOwnerName = podGroupName
		} else {
			ownerKind = "Pod"
			rawOwnerName = pod.Name
		}
	}

	// 3. Cross-link between owner and Kueue Workload maps.
	if rawWorkloadName == "" {
		if wl, ok := s.ownerToWorkload["Pod/"+ns+"/"+pod.Name]; ok {
			rawWorkloadName = wl
		}
	}
	if rawWorkloadName == "" && podGroupName != "" {
		if wl, ok := s.ownerToWorkload["PodGroup/"+ns+"/"+podGroupName]; ok {
			rawWorkloadName = wl
		}
	}
	if rawWorkloadName == "" && ownerKind != "" && rawOwnerName != "" {
		if wl, ok := s.ownerToWorkload[ownerKind+"/"+ns+"/"+rawOwnerName]; ok {
			rawWorkloadName = wl
		}
	}
	if rawWorkloadName != "" && (ownerKind == "" || rawOwnerName == "") {
		if ow, ok := s.workloadToOwner[ns+"/"+rawWorkloadName]; ok {
			ownerKind = ow.kind
			rawOwnerName = ow.name
		} else if ow, ok := s.prebuiltWorkloadToOwner[ns+"/"+rawWorkloadName]; ok {
			ownerKind = ow.kind
			rawOwnerName = ow.name
		}
	}

	// Only attach linkage if this Pod actually belongs to a Kueue-managed workflow or Workload.
	if rawWorkloadName == "" && ownerKind != "" && rawOwnerName != "" {
		wfKey := ownerKind + "/" + ns + "/" + rawOwnerName
		_, hasOwnerWl := s.ownerStates[wfKey]
		_, hasDepWl := s.deploymentWlStates[wfKey]
		_, hasLWSWl := s.lwsWlStates[wfKey]
		var hasQueue bool
		if wfSt, ok := s.workflowStates[wfKey]; ok && wfSt.localQueueName != "" {
			hasQueue = true
		}
		if !hasOwnerWl && !hasDepWl && !hasLWSWl && !hasQueue && !IsKueueManagedPod(pod) {
			ownerKind = ""
			rawOwnerName = ""
			podSetName = ""
		}
	}

	if rawWorkloadName == "" && ownerKind == "" {
		return PodWorkloadLinkage{}
	}

	if podSetName == "" && rawWorkloadName != "" {
		if psNames := s.workloadPodSets[ns+"/"+rawWorkloadName]; len(psNames) == 1 {
			podSetName = psNames[0]
		}
	}
	isTAS := IsTASPod(pod) || (rawWorkloadName != "" && s.workloadIsTAS[ns+"/"+rawWorkloadName])
	mkOrigin := ExtractMultiKueueOrigin(pod)
	if mkOrigin == "" && rawWorkloadName != "" {
		mkOrigin = s.workloadOrigin[ns+"/"+rawWorkloadName]
	}
	if mkOrigin == "" && ownerKind != "" && rawOwnerName != "" {
		mkOrigin = s.ownerMultiKueue[ownerKind+"/"+ns+"/"+rawOwnerName].multiKueueOrigin
	}
	if mkOrigin == "" && podGroupName != "" {
		mkOrigin = s.ownerMultiKueue["PodGroup/"+ns+"/"+podGroupName].multiKueueOrigin
	}

	return PodWorkloadLinkage{
		RawWorkloadName:  rawWorkloadName,
		OwnerKind:        ownerKind,
		RawOwnerName:     rawOwnerName,
		PodSetName:       podSetName,
		IsTAS:            isTAS,
		MultiKueueOrigin: mkOrigin,
	}
}

func mergePreservedPodLinkage(dst *ScrapedPodPayload, prev ScrapedPodPayload) {
	if dst.WorkloadName == "" && prev.WorkloadName != "" {
		dst.WorkloadName = prev.WorkloadName
	}
	if dst.OwnerKind == "" && prev.OwnerKind != "" {
		dst.OwnerKind = prev.OwnerKind
	}
	if dst.OwnerName == "" && prev.OwnerName != "" {
		dst.OwnerName = prev.OwnerName
	}
	if dst.PodSetName == "" && prev.PodSetName != "" {
		dst.PodSetName = prev.PodSetName
	}
	if !dst.IsTAS && prev.IsTAS {
		dst.IsTAS = true
	}
	if dst.MultiKueueOrigin == "" && prev.MultiKueueOrigin != "" {
		dst.MultiKueueOrigin = prev.MultiKueueOrigin
	}
}

func metaTimePtrEqual(a, b *metav1.Time) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Time.Equal(b.Time)
}

func resourceListEqual(a, b corev1.ResourceList) bool {
	if len(a) != len(b) {
		return false
	}
	for k, qa := range a {
		qb, ok := b[k]
		if !ok || qa.Cmp(qb) != 0 {
			return false
		}
	}
	return true
}

func scrapedPodPayloadsEqual(a, b ScrapedPodPayload) bool {
	return a.APIVersion == b.APIVersion &&
		a.Kind == b.Kind &&
		a.Name == b.Name &&
		a.Namespace == b.Namespace &&
		a.Placement == b.Placement &&
		a.WorkloadName == b.WorkloadName &&
		a.OwnerKind == b.OwnerKind &&
		a.OwnerName == b.OwnerName &&
		a.PodSetName == b.PodSetName &&
		a.IsTAS == b.IsTAS &&
		a.MultiKueueOrigin == b.MultiKueueOrigin &&
		a.FirstNoticeTime.Time.Equal(b.FirstNoticeTime.Time) &&
		metaTimePtrEqual(a.SchedulingTime, b.SchedulingTime) &&
		metaTimePtrEqual(a.DeletionTime, b.DeletionTime) &&
		resourceListEqual(a.ResourceRequest, b.ResourceRequest)
}

func (s *Scraper) observeScheduledRunningPodLocked(pod *corev1.Pod, pm precomputedPodMetrics, now time.Time) *InfraEvent {
	key := pod.Namespace + "/" + pod.Name
	podUID := string(pod.UID)
	podRV := parseResourceVersion(pod.ResourceVersion)
	st, ok := s.podStates[key]
	if ok && st.deleted {
		if st.uid != "" && podUID == st.uid {
			return nil
		}
		ok = false
	}
	if !ok || (podUID != "" && st.uid != "" && podUID != st.uid) {
		st = &trackedPodState{
			uid:             podUID,
			firstNoticeTime: now,
		}
		s.podStates[key] = st
	} else if podUID != "" && st.uid == "" {
		st.uid = podUID
	}
	st.lastEventTime = now
	if podRV > st.lastRV {
		st.lastRV = podRV
	}

	linkage := s.resolvePodWorkloadLinkageLocked(pod)
	payload := buildScrapedPodPayloadPrecomputed(pod, pm, st.firstNoticeTime, nil, linkage, s.hasher)
	if st.lastPayload.SchedulingTime != nil {
		payload.SchedulingTime = st.lastPayload.SchedulingTime
	}
	mergePreservedPodLinkage(&payload, st.lastPayload)

	if !st.emittedNew {
		st.emittedNew = true
		st.lastPayload = payload
		ev := s.newInfraEvent(now, EventNew, payload)
		return &ev
	}

	if !scrapedPodPayloadsEqual(st.lastPayload, payload) {
		st.lastPayload = payload
		ev := s.newInfraEvent(now, EventUpdate, payload)
		return &ev
	}
	return nil
}

func (s *Scraper) isTrackedStandalonePodLocked(pod *corev1.Pod) bool {
	if pod == nil || hasParentWorkflowOwner(pod) {
		return false
	}
	if IsKueueManagedPod(pod) {
		return true
	}
	wfKey := "Pod/" + pod.Namespace + "/" + pod.Name
	if _, tracked := s.workflowStates[wfKey]; tracked {
		return true
	}
	if _, hasWl := s.ownerToWorkload[wfKey]; hasWl {
		return true
	}
	if _, hasSt := s.ownerStates[wfKey]; hasSt {
		return true
	}
	if len(pod.OwnerReferences) == 0 && s.isNamespaceManagedWithoutQueueLocked(pod.Namespace) {
		return true
	}
	return false
}

func (s *Scraper) clearSimpleWorkflowIncarnationLocked(wfKey string, prevSt *trackedWorkflowState) {
	if prevSt == nil {
		return
	}
	delete(s.ownerStates, wfKey)
	delete(s.ownerToWorkload, wfKey)
	delete(s.ownerMultiKueue, wfKey)
	delete(s.ownerDurationHints, wfKey)
	delete(s.ownerUIDs, wfKey)
	if prevSt.linkMeta.prebuiltWorkloadName != "" {
		delete(s.prebuiltWorkloadToOwner, prevSt.namespace+"/"+prevSt.linkMeta.prebuiltWorkloadName)
	}
}

func (s *Scraper) handleStandalonePodWorkflowEventAt(eventType watch.EventType, pod *corev1.Pod, now time.Time, isInitialSync bool) {
	if pod == nil || hasParentWorkflowOwner(pod) || !s.namespaceInScope(pod.Namespace) {
		return
	}
	var hasAdmissionGate, hasTopologyGate bool
	for _, g := range pod.Spec.SchedulingGates {
		if g.Name == KueueAdmissionGateName {
			hasAdmissionGate = true
		} else if g.Name == KueueTopologyGateName {
			hasTopologyGate = true
		}
	}
	podGroupName := ExtractPodGroupName(pod)
	wfKey := "Pod/" + pod.Namespace + "/" + pod.Name
	rawUID := string(pod.UID)
	isTermOrDel := eventType == watch.Deleted || IsTerminalPod(pod) || (pod.DeletionTimestamp != nil && !pod.DeletionTimestamp.IsZero())

	// Pre-check eligibility under lock before expensive sanitization so non-Kueue pods do zero work.
	s.mu.Lock()
	existingWf, alreadyTracked := s.workflowStates[wfKey]
	if isInitialSync && !alreadyTracked && IsTerminalPod(pod) {
		s.mu.Unlock()
		return
	}
	if isTermOrDel && alreadyTracked && rawUID != "" && existingWf.rawUID != "" && rawUID != existingWf.rawUID {
		// A delayed Deleted, terminal, or deleting event of an older Pod incarnation must not overwrite or
		// delete the live replacement that is tracked under the same name.
		s.mu.Unlock()
		return
	}
	if !s.isTrackedStandalonePodLocked(pod) {
		s.mu.Unlock()
		return
	}
	needSanitize := eventType != watch.Deleted || alreadyTracked
	s.mu.Unlock()

	var (
		payload     any
		displayName string
		digest      string
	)
	if needSanitize {
		payload = SanitizeStandaloneKueuePod(pod, s.cfg.PauseImage, s.hasher)
		if err := SanitizeError(s.hasher); err != nil {
			s.recordIOError(err)
			return
		}
		displayName = s.hasher.HashNameForKind("Pod", pod.Name)
		digest = canonicalDigest(payload)
	}

	var (
		evs    []WorkflowEvent
		seq    uint64
		hasSeq bool
	)
	// Perform all state reads/updates and workflowStates insertion in a single atomic lock hold
	// so concurrent Workload admission/MultiKueue assignment updates can never be missed between locks.
	s.mu.Lock()
	existingWf, alreadyTracked = s.workflowStates[wfKey]
	if isInitialSync && !alreadyTracked && IsTerminalPod(pod) {
		s.mu.Unlock()
		return
	}
	if isTermOrDel && alreadyTracked && rawUID != "" && existingWf.rawUID != "" && rawUID != existingWf.rawUID {
		s.mu.Unlock()
		return
	}
	if !s.isTrackedStandalonePodLocked(pod) {
		s.mu.Unlock()
		return
	}
	if eventType != watch.Deleted && alreadyTracked && rawUID != "" && existingWf.rawUID != "" && rawUID != existingWf.rawUID {
		s.clearSimpleWorkflowIncarnationLocked(wfKey, existingWf)
	}
	var linkMeta workflowLinkMeta
	if podGroupName != "" {
		pgKey := "PodGroup/" + pod.Namespace + "/" + podGroupName
		regEventType := eventType
		if eventType == watch.Deleted {
			delete(s.ownerUIDs, wfKey)
			remaining := s.removePodGroupMemberLocked(pod.Namespace, podGroupName, pod.Name)
			if remaining > 0 {
				// Other member Pods of this PodGroup are still active; preserve PodGroup metadata.
				regEventType = watch.Modified
			}
		} else {
			s.addPodGroupMemberLocked(pod.Namespace, podGroupName, pod.Name)
			if pod.UID != "" {
				s.ownerUIDs[wfKey] = rawUID
			}
		}
		linkMeta = s.registerWorkflowMultiKueueLocked("PodGroup", podGroupName, pod.Namespace, "v1", regEventType, &pod.ObjectMeta, "")
		pgMeta := s.ownerMultiKueue[pgKey]
		if linkMeta.workloadName == "" {
			if pgWl := s.ownerToWorkload[pgKey]; pgWl != "" {
				linkMeta.workloadName = pgWl
			} else if pgMeta.workloadName != "" {
				linkMeta.workloadName = pgMeta.workloadName
			}
		}
		linkMeta = mergeWorkflowLinkMeta(linkMeta, pgMeta)
	} else {
		linkMeta = s.registerWorkflowMultiKueueLocked("Pod", pod.Name, pod.Namespace, "v1", eventType, &pod.ObjectMeta, "")
	}
	wlState := s.determinePodWorkloadStateLocked(pod.Namespace, pod.Name, podGroupName, hasAdmissionGate, hasTopologyGate)
	if payload != nil || alreadyTracked {
		if displayName == "" {
			displayName = s.hasher.HashNameForKind("Pod", pod.Name)
		}
		evs = s.recordWorkflowEventWithParamsLocked(workflowRecordParams{
			watchType:      eventType,
			kind:           "Pod",
			rawName:        pod.Name,
			displayName:    displayName,
			namespace:      pod.Namespace,
			rawUID:         rawUID,
			podGroupName:   podGroupName,
			creationTime:   pod.CreationTimestamp,
			localQueueName: ExtractLocalQueueName(pod),
			workloadState:  wlState,
			payload:        payload,
			digest:         digest,
			linkMeta:       linkMeta,
			now:            now,
		})
		if len(evs) > 0 {
			seq = s.allocWorkflowSeqLocked()
			hasSeq = true
		}
	}
	s.mu.Unlock()

	if hasSeq {
		s.commitWorkflowEvents(seq, "Pod workflow event", evs)
	}
}

func (s *Scraper) handlePodWatchEvent(eventType watch.EventType, pod *corev1.Pod) {
	s.handlePodWatchEventAt(eventType, pod, time.Now().UTC(), false)
}

func (s *Scraper) handlePodWatchEventAt(eventType watch.EventType, pod *corev1.Pod, now time.Time, isInitialSync bool) {
	if pod == nil {
		return
	}
	if !s.namespaceInScope(pod.Namespace) {
		s.observeUnmanagedPod(eventType, pod)
		return
	}

	// 1. Standalone Kueue-managed Pod workflow tracking (workflows.json).
	s.handleStandalonePodWorkflowEventAt(eventType, pod, now, isInitialSync)

	// 2. Track scheduled/running Pod lifecycle and completion/deletion time for infra.json.
	key := pod.Namespace + "/" + pod.Name
	podUID := string(pod.UID)
	podRV := parseResourceVersion(pod.ResourceVersion)
	isScheduled := IsScheduledAndRunningPod(pod)
	isTermOrDeleting := IsTerminalPod(pod) || (pod.DeletionTimestamp != nil && !pod.DeletionTimestamp.IsZero())

	if eventType != watch.Deleted && isScheduled {
		s.ensurePodDeploymentOwnership(s.baseCtx(), pod)
	}

	// Compute Pod resource requests & scheduling time OUTSIDE s.mu.
	var pm precomputedPodMetrics
	if isScheduled || isTermOrDeleting || eventType == watch.Deleted {
		pm = precomputedPodMetrics{
			reqs:      ComputePodResourceRequest(pod),
			schedTime: ExtractPodSchedulingTime(pod),
		}
	}

	var (
		infraEvents []InfraEvent
		seq         uint64
		hasSeq      bool
	)

	s.mu.Lock()
	_, wasUnmanaged := s.unmanagedPods[key]
	if wasUnmanaged {
		delete(s.unmanagedPods, key)
		// Flush the affected node aggregate atomically BEFORE emitting any promoted per-pod event
		// so infra.json never double-counts capacity across unmanaged-pods-<node> and the Pod.
		infraEvents = append(infraEvents, s.collectUnmanagedNodeUsageEventsLocked(now)...)
	}
	if eventType != watch.Deleted {
		s.indexPodDeploymentOwnershipLocked(pod)
	}
	switch eventType {
	case watch.Added, watch.Modified:
		if isScheduled {
			skipDeletedUID := false
			if tomb, wasDeleted := s.deletedPods[key]; wasDeleted {
				if tomb.uid != "" && podUID == tomb.uid {
					skipDeletedUID = true
				} else {
					delete(s.deletedPods, key)
				}
			}
			if !skipDeletedUID {
				if isInitialSync {
					st, ok := s.podStates[key]
					if ok && !st.deleted && st.emittedNew && st.uid != "" && podUID != "" && podUID != st.uid {
						delPayload := st.lastPayload
						t := metav1.NewTime(now.UTC())
						delPayload.DeletionTime = &t
						infraEvents = append(infraEvents, s.newInfraEvent(now, EventDeleted, delPayload))
						s.cleanupPodOwnershipLocked(key)
						s.indexPodDeploymentOwnershipLocked(pod)
						st = &trackedPodState{
							uid:             podUID,
							firstNoticeTime: now,
						}
						s.podStates[key] = st
					} else if !ok || (st.deleted && (st.uid == "" || podUID != st.uid)) {
						st = &trackedPodState{
							uid:             podUID,
							firstNoticeTime: now,
						}
						s.podStates[key] = st
					}
					if !st.deleted {
						if podUID != "" {
							st.uid = podUID
						}
						st.lastEventTime = now
						if podRV > st.lastRV {
							st.lastRV = podRV
						}
						prev := st.lastPayload
						linkage := s.resolvePodWorkloadLinkageLocked(pod)
						st.lastPayload = buildScrapedPodPayloadPrecomputed(pod, pm, st.firstNoticeTime, nil, linkage, s.hasher)
						if prev.SchedulingTime != nil {
							st.lastPayload.SchedulingTime = prev.SchedulingTime
						}
						mergePreservedPodLinkage(&st.lastPayload, prev)
					}
				} else {
					if st, ok := s.podStates[key]; ok && !st.deleted && st.emittedNew && st.uid != "" && podUID != "" && podUID != st.uid {
						delPayload := st.lastPayload
						t := metav1.NewTime(now.UTC())
						delPayload.DeletionTime = &t
						infraEvents = append(infraEvents, s.newInfraEvent(now, EventDeleted, delPayload))
						delete(s.podStates, key)
						s.cleanupPodOwnershipLocked(key)
						s.indexPodDeploymentOwnershipLocked(pod)
					}
					if ev := s.observeScheduledRunningPodLocked(pod, pm, now); ev != nil {
						infraEvents = append(infraEvents, *ev)
					}
				}
			}
		} else if isTermOrDeleting {
			st, ok := s.podStates[key]
			if ok && podUID != "" && st.uid != "" && st.uid != podUID {
				if len(infraEvents) > 0 {
					seq = s.allocInfraSeqLocked()
					hasSeq = true
				}
				s.mu.Unlock()
				if hasSeq {
					s.commitInfraEvents(seq, "Pod watch event", infraEvents)
				}
				return
			}
			if ok && !st.deleted && (st.emittedNew || st.lastPayload.Placement != "") {
				endTime := ExtractPodEndTime(pod, now)
				if endTime.Before(st.firstNoticeTime) {
					endTime = st.firstNoticeTime
				}
				linkage := s.resolvePodWorkloadLinkageLocked(pod)
				if !st.emittedNew {
					newPayload := st.lastPayload
					if newPayload.Name == "" {
						newPayload = buildScrapedPodPayloadPrecomputed(pod, pm, st.firstNoticeTime, nil, linkage, s.hasher)
					}
					st.emittedNew = true
					st.lastPayload = newPayload
					infraEvents = append(infraEvents, s.newInfraEvent(st.firstNoticeTime, EventNew, newPayload))
				}
				delPayload := buildScrapedPodPayloadPrecomputed(pod, pm, st.firstNoticeTime, &endTime, linkage, s.hasher)
				if delPayload.Placement == "" && st.lastPayload.Placement != "" {
					delPayload.Placement = st.lastPayload.Placement
				}
				if delPayload.SchedulingTime == nil && st.lastPayload.SchedulingTime != nil {
					delPayload.SchedulingTime = st.lastPayload.SchedulingTime
				}
				mergePreservedPodLinkage(&delPayload, st.lastPayload)
				if podUID != "" {
					st.uid = podUID
				}
				st.deleted = true
				st.deletedAt = now
				st.lastEventTime = now
				if podRV > st.lastRV {
					st.lastRV = podRV
				}
				st.lastPayload = ScrapedPodPayload{}
				s.cleanupPodOwnershipLocked(key)
				infraEvents = append(infraEvents, s.newInfraEvent(now, EventDeleted, delPayload))
			}
		}
	case watch.Deleted:
		st, ok := s.podStates[key]
		if st != nil && st.uid != "" && podUID != "" && podUID != st.uid {
			// A delayed watch.Deleted for an older Pod incarnation must never clobber a newer
			// active same-name Pod (or an already-newer terminal incarnation) or overwrite
			// s.deletedPods[key].
			if !st.deleted || (podRV > 0 && st.lastRV > 0 && podRV < st.lastRV) {
				delete(s.deletedPodUIDs, podUID)
				break
			}
		}
		alreadyDeleted := false
		if podUID != "" {
			if _, seen := s.deletedPodUIDs[podUID]; seen {
				alreadyDeleted = true
				delete(s.deletedPodUIDs, podUID)
			}
		} else if _, seen := s.deletedPodUIDs[key]; seen {
			alreadyDeleted = true
			delete(s.deletedPodUIDs, key)
		}
		if !alreadyDeleted && !ok {
			if tomb, wasDeleted := s.deletedPods[key]; wasDeleted && tomb.uid != "" && podUID == tomb.uid {
				alreadyDeleted = true
			}
		}
		if !ok && !alreadyDeleted && !wasUnmanaged && pod.Spec.NodeName != "" && !IsTerminalPod(pod) {
			st = &trackedPodState{
				uid:             podUID,
				firstNoticeTime: now,
			}
			s.podStates[key] = st
		}
		effectiveUID := podUID
		effectiveRV := podRV
		if st != nil {
			if effectiveUID == "" {
				effectiveUID = st.uid
			}
			if st.lastRV > effectiveRV {
				effectiveRV = st.lastRV
			}
		}
		if st != nil && !st.deleted && (st.emittedNew || pod.Spec.NodeName != "" || st.lastPayload.Placement != "") {
			delTime := ExtractPodEndTime(pod, now)
			if delTime.Before(st.firstNoticeTime) {
				delTime = st.firstNoticeTime
			}
			linkage := s.resolvePodWorkloadLinkageLocked(pod)
			if !st.emittedNew {
				newPayload := st.lastPayload
				if newPayload.Name == "" {
					newPayload = buildScrapedPodPayloadPrecomputed(pod, pm, st.firstNoticeTime, nil, linkage, s.hasher)
				}
				st.emittedNew = true
				st.lastPayload = newPayload
				infraEvents = append(infraEvents, s.newInfraEvent(st.firstNoticeTime, EventNew, newPayload))
			}

			delPayload := buildScrapedPodPayloadPrecomputed(pod, pm, st.firstNoticeTime, &delTime, linkage, s.hasher)
			if delPayload.Placement == "" && st.lastPayload.Placement != "" {
				delPayload.Placement = st.lastPayload.Placement
			}
			if delPayload.SchedulingTime == nil && st.lastPayload.SchedulingTime != nil {
				delPayload.SchedulingTime = st.lastPayload.SchedulingTime
			}
			mergePreservedPodLinkage(&delPayload, st.lastPayload)
			st.deleted = true
			infraEvents = append(infraEvents, s.newInfraEvent(now, EventDeleted, delPayload))
		}
		s.deletedPods[key] = podDeletionTombstone{
			uid:       effectiveUID,
			deletedAt: now,
			rv:        effectiveRV,
		}
		delete(s.podStates, key)
		s.cleanupPodOwnershipLocked(key)
		s.maybePruneTombstonesLocked(now, len(s.deletedPods))
	}
	if len(infraEvents) > 0 {
		seq = s.allocInfraSeqLocked()
		hasSeq = true
	}
	s.mu.Unlock()

	if hasSeq {
		s.commitInfraEvents(seq, "Pod watch event", infraEvents)
	}
}

func (s *Scraper) determinePodWorkloadStateLocked(namespace, rawName, podGroupName string, hasAdmissionGate, hasTopologyGate bool) WorkloadState {
	if !hasAdmissionGate && !hasTopologyGate {
		return WorkloadStateAdmitted
	}
	lookupKeys := make([]string, 0, 2)
	if podGroupName != "" {
		lookupKeys = append(lookupKeys, "PodGroup/"+namespace+"/"+podGroupName)
	}
	lookupKeys = append(lookupKeys, "Pod/"+namespace+"/"+rawName)

	if !hasAdmissionGate && hasTopologyGate {
		return WorkloadStateAdmissionInProgress
	}
	for _, key := range lookupKeys {
		if st, ok := s.ownerStates[key]; ok {
			if st == WorkloadStateAdmitted {
				// On MultiKueue management clusters, standalone Pods and PodGroups retain the
				// kueue.x-k8s.io/admission gate while executing remotely on an assigned worker.
				if s.ownerMultiKueue[key].assignedClusterName != "" {
					return WorkloadStateAdmitted
				}
				return WorkloadStateAdmissionInProgress
			}
			if st == WorkloadStateAdmissionInProgress {
				return WorkloadStateAdmissionInProgress
			}
		}
	}
	return WorkloadStateNotAdmitted
}

func (s *Scraper) determineSuspendableWorkloadStateLocked(kind, namespace, rawName string, suspended bool, parentJobSetName string) WorkloadState {
	if !suspended {
		return WorkloadStateAdmitted
	}
	if st, ok := s.ownerStates[kind+"/"+namespace+"/"+rawName]; ok && (st == WorkloadStateAdmitted || st == WorkloadStateAdmissionInProgress) {
		return WorkloadStateAdmissionInProgress
	}
	if parentJobSetName != "" {
		if st, ok := s.ownerStates["JobSet/"+namespace+"/"+parentJobSetName]; ok && (st == WorkloadStateAdmitted || st == WorkloadStateAdmissionInProgress) {
			return WorkloadStateAdmissionInProgress
		}
		if jsSt, ok := s.workflowStates["JobSet/"+namespace+"/"+parentJobSetName]; ok && (jsSt.workloadState == WorkloadStateAdmitted || jsSt.workloadState == WorkloadStateAdmissionInProgress) {
			return WorkloadStateAdmissionInProgress
		}
	}
	return WorkloadStateNotAdmitted
}

func (s *Scraper) determineGroupWorkloadStateLocked(kind, namespace, rawName string, readyReplicas, totalReplicas int32) WorkloadState {
	if st, ok := s.ownerStates[kind+"/"+namespace+"/"+rawName]; ok && st != "" {
		return st
	}
	if readyReplicas > 0 {
		return WorkloadStateAdmitted
	}
	if totalReplicas > 0 {
		return WorkloadStateAdmissionInProgress
	}
	return WorkloadStateNotAdmitted
}

// registerWorkflowMultiKueueLocked indexes raw MultiKueue metadata and returns RAW workflowLinkMeta.
func (s *Scraper) registerWorkflowMultiKueueLocked(
	kind string,
	rawName string,
	namespace string,
	apiVersion string,
	eventType watch.EventType,
	meta metav1.Object,
	managedBy string,
) workflowLinkMeta {
	wfKey := kind + "/" + namespace + "/" + rawName
	prebuiltWl := ExtractPrebuiltWorkloadName(meta)
	origin := ExtractMultiKueueOrigin(meta)
	originUID := ExtractMultiKueueOriginUID(meta)

	if eventType != watch.Deleted && meta != nil {
		if meta.GetUID() != "" && kind != "PodGroup" {
			s.ownerUIDs[wfKey] = string(meta.GetUID())
		}
		if ann := meta.GetAnnotations(); len(ann) > 0 {
			trueDur := parsePositiveFloatAnnotation(ann, "kueue-optimizer.gke.io/true-execution-time-seconds")
			missingMult := parsePositiveFloatAnnotation(ann, "kueue-optimizer.gke.io/missing-duration-multiplier")
			if trueDur != nil || missingMult != nil {
				h := s.ownerDurationHints[wfKey]
				if trueDur != nil {
					h.trueDurationSeconds = trueDur
				}
				if missingMult != nil {
					h.missingDurationMultiplier = missingMult
				}
				s.ownerDurationHints[wfKey] = h
			}
		}
	}

	if eventType != watch.Deleted && prebuiltWl != "" {
		pbKey := namespace + "/" + prebuiltWl
		s.prebuiltWorkloadToOwner[pbKey] = workloadOwnerRef{
			kind:       kind,
			name:       rawName,
			apiVersion: apiVersion,
		}
		s.ownerToWorkload[wfKey] = prebuiltWl
		if st, ok := s.workloadStates[pbKey]; ok {
			if st.rawOwnerKind == "" || st.rawOwnerName == "" {
				st.rawOwnerKind = kind
				st.rawOwnerName = rawName
				st.rawOwnerAPIVersion = apiVersion
				s.workloadToOwner[pbKey] = workloadOwnerRef{
					kind:       kind,
					name:       rawName,
					apiVersion: apiVersion,
				}
				if _, hasState := s.ownerStates[wfKey]; !hasState && st.currentlyAdmitted {
					s.ownerStates[wfKey] = WorkloadStateAdmitted
				}
			}
			if st.rawPrebuiltWorkloadName == "" {
				st.rawPrebuiltWorkloadName = prebuiltWl
			}
			if originUID != "" && st.rawMultiKueueOriginUID == "" {
				st.rawMultiKueueOriginUID = originUID
			}
			if h, hasHints := s.ownerDurationHints[wfKey]; hasHints {
				if st.trueDurationSeconds == nil && h.trueDurationSeconds != nil {
					st.trueDurationSeconds = h.trueDurationSeconds
				}
				if st.missingDurationMultiplier == nil && h.missingDurationMultiplier != nil {
					st.missingDurationMultiplier = h.missingDurationMultiplier
				}
			}
		}
	}

	rawWl := prebuiltWl
	if rawWl == "" {
		rawWl = s.ownerToWorkload[wfKey]
	}

	mkMeta := s.ownerMultiKueue[wfKey]
	if rawWl != "" {
		if wlSt, ok := s.workloadStates[namespace+"/"+rawWl]; ok {
			if mkMeta.assignedClusterName == "" && !mkMeta.assignedClusterCleared && wlSt.assignedClusterName != "" {
				mkMeta.assignedClusterName = wlSt.assignedClusterName
			}
			if len(mkMeta.nominatedClusterNames) == 0 && len(wlSt.nominatedClusterNames) > 0 {
				mkMeta.nominatedClusterNames = slices.Clone(wlSt.nominatedClusterNames)
			}
			if origin == "" && wlSt.multiKueueOrigin != "" {
				origin = wlSt.multiKueueOrigin
			}
			if originUID == "" && wlSt.rawMultiKueueOriginUID != "" {
				originUID = wlSt.rawMultiKueueOriginUID
			}
		}
		if origin == "" {
			origin = s.workloadOrigin[namespace+"/"+rawWl]
		}
	}
	if origin != "" && rawWl != "" && s.workloadOrigin[namespace+"/"+rawWl] == "" {
		s.workloadOrigin[namespace+"/"+rawWl] = origin
	}

	rawOriginUID := originUID
	if rawOriginUID == "" && mkMeta.multiKueueOriginUID != "" {
		rawOriginUID = mkMeta.multiKueueOriginUID
	}
	if rawOriginUID == "" && meta != nil && meta.GetUID() != "" &&
		(managedBy == KueueMultiKueueControllerName || mkMeta.assignedClusterName != "" || len(mkMeta.nominatedClusterNames) > 0) {
		rawOriginUID = string(meta.GetUID())
	}

	if eventType == watch.Deleted {
		if prebuiltWl != "" {
			delete(s.prebuiltWorkloadToOwner, namespace+"/"+prebuiltWl)
		}
		delete(s.ownerMultiKueue, wfKey)
		delete(s.ownerDurationHints, wfKey)
		if kind != "PodGroup" {
			delete(s.ownerUIDs, wfKey)
		}
	}

	return workflowLinkMeta{
		workloadName:           rawWl,
		prebuiltWorkloadName:   prebuiltWl,
		managedBy:              managedBy,
		assignedClusterName:    mkMeta.assignedClusterName,
		assignedClusterCleared: mkMeta.assignedClusterCleared,
		nominatedClusterNames:  slices.Clone(mkMeta.nominatedClusterNames),
		multiKueueOrigin:       origin,
		multiKueueOriginUID:    rawOriginUID,
	}
}

func (s *Scraper) enrichChildWorkflowMultiKueueLocked(
	childKind string,
	childNS string,
	childName string,
	parentKind string,
	parentName string,
	templateAnnotations map[string]string,
	eventType watch.EventType,
	linkMeta *workflowLinkMeta,
) {
	if linkMeta == nil {
		return
	}
	wfKey := childKind + "/" + childNS + "/" + childName
	parentKey := ""
	if parentKind != "" && parentName != "" {
		parentKey = parentKind + "/" + childNS + "/" + parentName
	}

	rawWl := linkMeta.workloadName
	if rawWl == "" {
		rawWl = s.ownerToWorkload[wfKey]
	}
	if rawWl == "" && parentKey != "" {
		rawWl = s.ownerToWorkload[parentKey]
	}
	if rawWl == "" && templateAnnotations != nil {
		rawWl = strings.TrimSpace(templateAnnotations[KueueWorkloadAnnot])
	}
	if rawWl != "" {
		if linkMeta.workloadName == "" {
			linkMeta.workloadName = rawWl
		}
		if eventType != watch.Deleted && s.ownerToWorkload[wfKey] == "" {
			s.ownerToWorkload[wfKey] = rawWl
		}
		if linkMeta.multiKueueOrigin == "" {
			linkMeta.multiKueueOrigin = s.workloadOrigin[childNS+"/"+rawWl]
		}
		if wlSt, ok := s.workloadStates[childNS+"/"+rawWl]; ok {
			if linkMeta.assignedClusterName == "" && !linkMeta.assignedClusterCleared && wlSt.assignedClusterName != "" {
				linkMeta.assignedClusterName = wlSt.assignedClusterName
			}
			if len(linkMeta.nominatedClusterNames) == 0 && len(wlSt.nominatedClusterNames) > 0 {
				linkMeta.nominatedClusterNames = slices.Clone(wlSt.nominatedClusterNames)
			}
			if linkMeta.multiKueueOrigin == "" && wlSt.multiKueueOrigin != "" {
				linkMeta.multiKueueOrigin = wlSt.multiKueueOrigin
			}
			if linkMeta.prebuiltWorkloadName == "" && wlSt.rawPrebuiltWorkloadName != "" {
				linkMeta.prebuiltWorkloadName = wlSt.rawPrebuiltWorkloadName
			}
			if linkMeta.multiKueueOriginUID == "" && wlSt.rawMultiKueueOriginUID != "" {
				linkMeta.multiKueueOriginUID = wlSt.rawMultiKueueOriginUID
			}
		}
	}
	if parentKey != "" {
		pMeta := s.ownerMultiKueue[parentKey]
		if wfParent, ok := s.workflowStates[parentKey]; ok {
			pMeta = mergeWorkflowLinkMeta(pMeta, wfParent.linkMeta)
		}
		if linkMeta.assignedClusterName == "" && !linkMeta.assignedClusterCleared && pMeta.assignedClusterName != "" {
			linkMeta.assignedClusterName = pMeta.assignedClusterName
		}
		if len(linkMeta.nominatedClusterNames) == 0 && len(pMeta.nominatedClusterNames) > 0 {
			linkMeta.nominatedClusterNames = slices.Clone(pMeta.nominatedClusterNames)
		}
		if linkMeta.multiKueueOrigin == "" && pMeta.multiKueueOrigin != "" {
			linkMeta.multiKueueOrigin = pMeta.multiKueueOrigin
		}
		if linkMeta.prebuiltWorkloadName == "" && pMeta.prebuiltWorkloadName != "" {
			linkMeta.prebuiltWorkloadName = pMeta.prebuiltWorkloadName
		}
		if linkMeta.multiKueueOriginUID == "" && pMeta.multiKueueOriginUID != "" {
			linkMeta.multiKueueOriginUID = pMeta.multiKueueOriginUID
		}
	}
	if eventType == watch.Deleted && parentKey != "" {
		delete(s.ownerToWorkload, wfKey)
	}
}

func (s *Scraper) recordWorkflowEventWithParams(p workflowRecordParams) {
	if p.displayName == "" {
		p.displayName = s.hasher.HashNameForKind(p.kind, p.rawName)
	}
	if p.digest == "" {
		p.digest = canonicalDigest(p.payload)
	}

	var (
		evs    []WorkflowEvent
		seq    uint64
		hasSeq bool
	)
	s.mu.Lock()
	evs = s.recordWorkflowEventWithParamsLocked(p)
	if len(evs) > 0 {
		seq = s.allocWorkflowSeqLocked()
		hasSeq = true
	}
	s.mu.Unlock()

	if hasSeq {
		s.commitWorkflowEvents(seq, p.kind+" workflow event", evs)
	}
}

// applyWorkflowLinkMeta serializes RAW workflowLinkMeta into WorkflowPayload, hashing
// workloadName, prebuiltWorkloadName, and multiKueueOriginUID at the serialization boundary.
func (s *Scraper) applyWorkflowLinkMeta(dst *WorkflowPayload, lm workflowLinkMeta) {
	dst.WorkloadName = s.hasher.HashName(lm.workloadName)
	dst.PrebuiltWorkloadName = s.hasher.HashName(lm.prebuiltWorkloadName)
	dst.ManagedBy = lm.managedBy
	dst.AssignedClusterName = lm.assignedClusterName
	dst.NominatedClusterNames = slices.Clone(lm.nominatedClusterNames)
	dst.MultiKueueOrigin = lm.multiKueueOrigin
	dst.MultiKueueOriginUID = s.hasher.HashName(lm.multiKueueOriginUID)
}

func (st *trackedWorkflowState) deployEventMeta() *deploymentEventMeta {
	if st == nil || !st.hasReplicas {
		return nil
	}
	return &deploymentEventMeta{
		replicas:      st.replicas,
		readyReplicas: st.readyReplicas,
		paused:        st.paused,
		templateHash:  st.templateHash,
		strategySig:   st.strategySig,
	}
}

func (s *Scraper) buildWorkflowPayload(
	kind string,
	displayName string,
	namespace string,
	creationTime metav1.Time,
	localQueueName string,
	object any,
	linkMeta workflowLinkMeta,
	deployMeta *deploymentEventMeta,
	updateTypes []string,
) WorkflowPayload {
	wfPayload := WorkflowPayload{
		ObjectKind:     kind,
		Name:           displayName,
		Namespace:      hashKindName(s.hasher, "Namespace", namespace),
		CreationTime:   creationTime,
		LocalQueueName: hashKindName(s.hasher, "LocalQueue", localQueueName),
		Object:         object,
	}
	s.applyWorkflowLinkMeta(&wfPayload, linkMeta)
	if deployMeta != nil {
		r := deployMeta.replicas
		rr := deployMeta.readyReplicas
		ps := deployMeta.paused
		wfPayload.Replicas = &r
		wfPayload.ReadyReplicas = &rr
		wfPayload.Paused = &ps
		wfPayload.TemplateHash = deployMeta.templateHash
		if len(updateTypes) > 0 {
			wfPayload.UpdateTypes = updateTypes
		}
	}
	return wfPayload
}

func (s *Scraper) recordWorkflowEventWithParamsLocked(p workflowRecordParams) []WorkflowEvent {
	key := p.kind + "/" + p.namespace + "/" + p.rawName
	var evs []WorkflowEvent
	st, existed := s.workflowStates[key]
	switch p.watchType {
	case watch.Added, watch.Modified:
		if existed && p.rawUID != "" && st.rawUID != "" && p.rawUID != st.rawUID {
			// Same-name workflow was deleted and recreated with a new UID across a watch gap:
			// emit Deleted for the previous incarnation and start a clean New incarnation so
			// old linkMeta and creationTime never bleed into the replacement.
			oldWlState := st.workloadState
			if oldWlState == "" {
				oldWlState = WorkloadStateNotAdmitted
			}
			oldPayload := s.buildWorkflowPayload(st.kind, st.name, st.namespace, st.creationTime, st.localQueueName, st.lastPayload, st.linkMeta, st.deployEventMeta(), nil)
			evs = append(evs, WorkflowEvent{
				Timestamp:     p.now,
				EventType:     EventDeleted,
				ClusterName:   s.cfg.ClusterName,
				WorkloadState: oldWlState,
				Payload:       oldPayload,
			})
			delete(s.workflowStates, key)
			if st.kind == "Pod" && st.podGroupName != "" && st.podGroupName != p.podGroupName {
				s.removePodGroupMemberLocked(st.namespace, st.podGroupName, st.rawName)
			}
			existed = false
			st = nil
		}
		if !existed {
			clonedLink := cloneWorkflowLinkMeta(p.linkMeta)
			newSt := &trackedWorkflowState{
				kind:           p.kind,
				rawName:        p.rawName,
				name:           p.displayName,
				namespace:      p.namespace,
				rawUID:         p.rawUID,
				podGroupName:   p.podGroupName,
				creationTime:   p.creationTime,
				localQueueName: p.localQueueName,
				workloadState:  p.workloadState,
				lastDigest:     p.digest,
				lastPayload:    p.payload,
				linkMeta:       clonedLink,
			}
			if p.deployMeta != nil {
				newSt.replicas = p.deployMeta.replicas
				newSt.hasReplicas = true
				newSt.readyReplicas = p.deployMeta.readyReplicas
				newSt.paused = p.deployMeta.paused
				newSt.templateHash = p.deployMeta.templateHash
				newSt.strategySig = p.deployMeta.strategySig
			}
			wfPayload := s.buildWorkflowPayload(p.kind, p.displayName, p.namespace, p.creationTime, p.localQueueName, p.payload, clonedLink, p.deployMeta, nil)
			s.workflowStates[key] = newSt
			if p.kind == "Pod" && p.podGroupName != "" {
				s.addPodGroupMemberLocked(p.namespace, p.podGroupName, p.rawName)
			}
			evs = append(evs, WorkflowEvent{
				Timestamp:     p.now,
				EventType:     EventNew,
				ClusterName:   s.cfg.ClusterName,
				WorkloadState: p.workloadState,
				Payload:       wfPayload,
			})
		} else {
			if p.rawUID != "" {
				st.rawUID = p.rawUID
			}
			if p.podGroupName != "" {
				st.podGroupName = p.podGroupName
				if p.kind == "Pod" {
					s.addPodGroupMemberLocked(p.namespace, p.podGroupName, p.rawName)
				}
			}
			mergedLink := mergeWorkflowLinkMeta(p.linkMeta, st.linkMeta)
			if st.lastDigest != p.digest || st.workloadState != p.workloadState || !workflowLinkMetaEqual(st.linkMeta, mergedLink) {
				lq := p.localQueueName
				if lq == "" {
					lq = st.localQueueName
				}
				var updateTypes []string
				if p.deployMeta != nil {
					if st.hasReplicas && p.deployMeta.replicas > st.replicas {
						updateTypes = append(updateTypes, DeploymentUpdateScaleUp)
					} else if st.hasReplicas && p.deployMeta.replicas < st.replicas {
						updateTypes = append(updateTypes, DeploymentUpdateScaleDown)
					}
					if st.templateHash != "" && p.deployMeta.templateHash != "" && p.deployMeta.templateHash != st.templateHash {
						updateTypes = append(updateTypes, DeploymentUpdateUpgrade)
					}
					if !st.paused && p.deployMeta.paused {
						updateTypes = append(updateTypes, DeploymentUpdatePaused)
					} else if st.paused && !p.deployMeta.paused {
						updateTypes = append(updateTypes, DeploymentUpdateResumed)
					}
					if st.strategySig != "" && p.deployMeta.strategySig != "" && p.deployMeta.strategySig != st.strategySig {
						updateTypes = append(updateTypes, DeploymentUpdateStrategyChange)
					}
					if st.workloadState != p.workloadState {
						updateTypes = append(updateTypes, DeploymentUpdateStateTransition)
					}
					st.replicas = p.deployMeta.replicas
					st.hasReplicas = true
					st.readyReplicas = p.deployMeta.readyReplicas
					st.paused = p.deployMeta.paused
					st.templateHash = p.deployMeta.templateHash
					st.strategySig = p.deployMeta.strategySig
				}
				st.lastDigest = p.digest
				st.lastPayload = p.payload
				st.localQueueName = lq
				st.workloadState = p.workloadState
				st.linkMeta = cloneWorkflowLinkMeta(mergedLink)
				wfPayload := s.buildWorkflowPayload(p.kind, p.displayName, p.namespace, p.creationTime, lq, p.payload, mergedLink, p.deployMeta, updateTypes)
				evs = append(evs, WorkflowEvent{
					Timestamp:     p.now,
					EventType:     EventUpdate,
					ClusterName:   s.cfg.ClusterName,
					WorkloadState: p.workloadState,
					Payload:       wfPayload,
				})
			} else if p.deployMeta != nil {
				st.readyReplicas = p.deployMeta.readyReplicas
			}
		}
	case watch.Deleted:
		if !existed {
			// Suppress orphan Deleted events for never-tracked workflows (e.g., pre-t0 terminal Jobs
			// skipped during startup sync that are later garbage-collected).
			return nil
		}
		if p.rawUID != "" && st.rawUID != "" && st.rawUID != p.rawUID {
			return nil
		}
		lq := p.localQueueName
		wlState := p.workloadState
		if lq == "" {
			lq = st.localQueueName
		}
		if wlState == "" {
			wlState = st.workloadState
		}
		mergedLink := mergeWorkflowLinkMeta(p.linkMeta, st.linkMeta)
		delete(s.workflowStates, key)
		if st.kind == "Pod" && st.podGroupName != "" {
			s.removePodGroupMemberLocked(st.namespace, st.podGroupName, st.rawName)
		}
		if wlState == "" {
			wlState = WorkloadStateNotAdmitted
		}
		delDeployMeta := p.deployMeta
		if delDeployMeta == nil {
			delDeployMeta = st.deployEventMeta()
		}
		wfPayload := s.buildWorkflowPayload(p.kind, p.displayName, p.namespace, p.creationTime, lq, p.payload, mergedLink, delDeployMeta, nil)
		evs = append(evs, WorkflowEvent{
			Timestamp:     p.now,
			EventType:     EventDeleted,
			ClusterName:   s.cfg.ClusterName,
			WorkloadState: wlState,
			Payload:       wfPayload,
		})
	}
	return evs
}

func mergeWorkflowLinkMeta(cur, prev workflowLinkMeta) workflowLinkMeta {
	out := cloneWorkflowLinkMeta(cur)
	if out.workloadName == "" {
		out.workloadName = prev.workloadName
	}
	if out.prebuiltWorkloadName == "" {
		out.prebuiltWorkloadName = prev.prebuiltWorkloadName
	}
	if out.managedBy == "" {
		out.managedBy = prev.managedBy
	}
	if out.assignedClusterName == "" {
		if !out.assignedClusterCleared {
			if prev.assignedClusterCleared {
				out.assignedClusterCleared = true
			} else {
				out.assignedClusterName = prev.assignedClusterName
			}
		}
	} else {
		out.assignedClusterCleared = false
	}
	// Inherit prev nominations only when cur does not explicitly report a cleared cluster: an explicit
	// clear without nominations means that Kueue withdrew them.
	if len(out.nominatedClusterNames) == 0 && len(prev.nominatedClusterNames) > 0 && !cur.assignedClusterCleared {
		out.nominatedClusterNames = slices.Clone(prev.nominatedClusterNames)
	}
	if out.multiKueueOrigin == "" {
		out.multiKueueOrigin = prev.multiKueueOrigin
	}
	if out.multiKueueOriginUID == "" {
		out.multiKueueOriginUID = prev.multiKueueOriginUID
	}
	return out
}

func isTerminalBatchJob(job *batchv1.Job) bool {
	if job == nil {
		return false
	}
	for _, c := range job.Status.Conditions {
		if (c.Type == batchv1.JobComplete || c.Type == batchv1.JobFailed) && c.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

func isTerminalJobSet(js *jobsetv1alpha2.JobSet) bool {
	if js == nil {
		return false
	}
	for _, c := range js.Status.Conditions {
		if (c.Type == string(jobsetv1alpha2.JobSetCompleted) || c.Type == string(jobsetv1alpha2.JobSetFailed)) &&
			c.Status == metav1.ConditionTrue {
			return true
		}
	}
	return false
}

func isTerminalRayJob(rj *rayv1.RayJob) bool {
	if rj == nil {
		return false
	}
	return rj.Status.JobDeploymentStatus == rayv1.JobDeploymentStatusComplete ||
		rj.Status.JobDeploymentStatus == rayv1.JobDeploymentStatusFailed
}

var managedExcludedSystemNamespaces = schemaContract.SystemNamespacesWithoutDefault()

func isSystemNamespaceName(ns string) bool {
	return managedExcludedSystemNamespaces[ns]
}

func filterSliceByNamespaceScope[T any](s *Scraper, items []T, nsFn func(*T) string) []T {
	if len(items) == 0 {
		return items
	}
	n := 0
	for i := range items {
		if s.namespaceInScope(nsFn(&items[i])) {
			items[n] = items[i]
			n++
		}
	}
	return items[:n]
}

func (s *Scraper) effectiveNamespaceSelectorLocked() (labels.Selector, string) {
	if s.managedJobsNamespaceSelector != nil {
		return s.managedJobsNamespaceSelector, "Kueue Configuration"
	}
	return s.defaultNamespaceSelector, "Kueue default"
}

func selectorNeedsNamespaceLabels(sel labels.Selector) bool {
	if sel == nil || sel.Empty() {
		return false
	}
	reqs, selectable := sel.Requirements()
	if !selectable {
		return true
	}
	for _, r := range reqs {
		if r.Key() != "kubernetes.io/metadata.name" {
			return true
		}
	}
	return false
}

func (s *Scraper) isNamespaceInScopeLocked(ns string) bool {
	if ns == "" {
		return true
	}
	if s.inScopeNamespaces[ns] {
		return true
	}
	sel, _ := s.effectiveNamespaceSelectorLocked()
	if sel == nil {
		return false
	}
	lbls := s.namespaceLabels[ns]
	if lbls == nil {
		if selectorNeedsNamespaceLabels(sel) {
			// Conservative until namespace labels are fetched/cached; do NOT latch false.
			return false
		}
		lbls = map[string]string{"kubernetes.io/metadata.name": ns}
	}
	if sel.Matches(labels.Set(lbls)) {
		s.inScopeNamespaces[ns] = true
		return true
	}
	return false
}

func (s *Scraper) ensureNamespaceLabels(ns string) {
	if ns == "" {
		return
	}
	ctx := s.baseCtx()
	for {
		now := time.Now().UTC()
		s.mu.Lock()
		if s.inScopeNamespaces[ns] || s.namespaceLabels[ns] != nil {
			s.mu.Unlock()
			return
		}
		sel, _ := s.effectiveNamespaceSelectorLocked()
		if !selectorNeedsNamespaceLabels(sel) || s.kubeClient == nil {
			s.mu.Unlock()
			return
		}
		if ch, inFlight := s.namespaceLabelFetchInFlight[ns]; inFlight {
			s.mu.Unlock()
			select {
			case <-ch:
				continue
			case <-ctx.Done():
				return
			}
		}
		if last, ok := s.namespaceLabelFetchAt[ns]; ok && now.Sub(last) < 10*time.Second {
			s.mu.Unlock()
			return
		}
		ch := make(chan struct{})
		s.namespaceLabelFetchInFlight[ns] = ch
		s.mu.Unlock()

		getCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		nsObj, err := s.kubeClient.CoreV1().Namespaces().Get(getCtx, ns, metav1.GetOptions{})
		cancel()
		var (
			emitNS     *corev1.Namespace
			shouldEmit bool
		)
		if err == nil && nsObj != nil && isFullAnonymization(s.hasher) {
			registerProtectedName(s.hasher, "Namespace", nsObj.Name)
		}
		s.mu.Lock()
		if err == nil && nsObj != nil {
			lblCopy := make(map[string]string, len(nsObj.Labels)+1)
			for k, v := range nsObj.Labels {
				lblCopy[k] = v
			}
			lblCopy["kubernetes.io/metadata.name"] = nsObj.Name
			if s.namespaceLabels[ns] == nil {
				s.namespaceLabels[ns] = lblCopy
			}
			delete(s.namespaceLabelFetchAt, ns)
			if s.isNamespaceInScopeLocked(ns) {
				if _, tracked := s.infraCache["Namespace"][nsObj.Name]; !tracked {
					emitNS = nsObj
					shouldEmit = true
				}
			}
		} else {
			s.namespaceLabelFetchAt[ns] = time.Now().UTC()
		}
		delete(s.namespaceLabelFetchInFlight, ns)
		close(ch)
		s.mu.Unlock()
		if shouldEmit && emitNS != nil {
			if payload := SanitizeNamespace(emitNS, s.hasher); payload != nil {
				s.handleInfraWatchEventAt(watch.Added, "Namespace", emitNS.Name, emitNS.Name, "", emitNS.ResourceVersion, payload, nil, time.Now().UTC())
			}
		}
		return
	}
}

func (s *Scraper) namespaceInScope(ns string) bool {
	if ns == "" {
		return true
	}
	s.mu.Lock()
	if s.inScopeNamespaces[ns] {
		s.mu.Unlock()
		return true
	}
	sel, _ := s.effectiveNamespaceSelectorLocked()
	if s.namespaceLabels[ns] != nil || !selectorNeedsNamespaceLabels(sel) || s.kubeClient == nil {
		inScope := s.isNamespaceInScopeLocked(ns)
		s.mu.Unlock()
		return inScope
	}
	s.mu.Unlock()

	s.ensureNamespaceLabels(ns)
	s.mu.Lock()
	inScope := s.isNamespaceInScopeLocked(ns)
	s.mu.Unlock()
	return inScope
}

func (s *Scraper) namespaceScopeSelectorKeyLocked() (key, desc, source string) {
	sel, source := s.effectiveNamespaceSelectorLocked()
	desc = "<none>"
	if sel != nil {
		desc = sel.String()
		if desc == "" {
			desc = "{}"
		}
	}
	return source + ":" + desc, desc, source
}

func (s *Scraper) namespaceScopeSelectorKey() string {
	s.mu.Lock()
	key, _, _ := s.namespaceScopeSelectorKeyLocked()
	s.mu.Unlock()
	return key
}

func (s *Scraper) logNamespaceScopeSelector(onlyIfChanged bool) {
	s.mu.Lock()
	key, desc, source := s.namespaceScopeSelectorKeyLocked()
	if onlyIfChanged && s.lastLoggedScopeSelector == key {
		s.mu.Unlock()
		return
	}
	s.lastLoggedScopeSelector = key
	s.mu.Unlock()
	log.Printf("INFO namespace scope selector: %s (source: %s)", desc, source)
}

func (s *Scraper) isNamespaceManagedWithoutQueueLocked(ns string) bool {
	if !s.manageJobsWithoutQueueName || isSystemNamespaceName(ns) {
		return false
	}
	return s.isNamespaceInScopeLocked(ns)
}

func hasKueueDomainEntry(m map[string]string) bool {
	for k := range m {
		if strings.HasPrefix(strings.ToLower(k), "kueue.x-k8s.io/") {
			return true
		}
	}
	return false
}

func (s *Scraper) isKueueManagedWorkflowLocked(
	kind string,
	namespace string,
	rawName string,
	lq string,
	parentManaged bool,
	meta *metav1.ObjectMeta,
	extraMaps ...map[string]string,
) bool {
	if lq != "" || parentManaged {
		return true
	}
	wfKey := kind + "/" + namespace + "/" + rawName
	if _, tracked := s.workflowStates[wfKey]; tracked {
		return true
	}
	if _, hasWl := s.ownerToWorkload[wfKey]; hasWl {
		return true
	}
	if meta != nil {
		if hasKueueDomainEntry(meta.Labels) || hasKueueDomainEntry(meta.Annotations) {
			return true
		}
	}
	for _, em := range extraMaps {
		if hasKueueDomainEntry(em) {
			return true
		}
	}
	if s.isNamespaceManagedWithoutQueueLocked(namespace) {
		return true
	}
	return false
}

func derefString(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

type simpleWorkflowEventSpec struct {
	watchType       watch.EventType
	kind            string
	apiVersion      string
	meta            *metav1.ObjectMeta
	localQueueName  string
	managedBy       string
	suspended       bool
	isInitialSync   bool
	isTerminal      bool
	extraMaps       []map[string]string
	parentKind      string
	parentName      string
	templateAnnots  map[string]string
	onLocked        func()
	resolveParent   func(lq string) (parentManaged bool, resolvedLQ string)
	adjustState     func(wlState WorkloadState) WorkloadState
	sanitizePayload func() any
	now             time.Time
}

func (s *Scraper) isStaleWorkflowDeleteLocked(wfKey, rawUID string) bool {
	if rawUID == "" {
		return false
	}
	st, ok := s.workflowStates[wfKey]
	return ok && st.rawUID != "" && st.rawUID != rawUID
}

func (s *Scraper) ingestSimpleWorkflowEvent(spec simpleWorkflowEventSpec) {
	if spec.meta == nil {
		return
	}
	ns := spec.meta.Namespace
	name := spec.meta.Name
	lq := spec.localQueueName
	wfKey := spec.kind + "/" + ns + "/" + name
	rawUID := string(spec.meta.UID)

	// Pre-check eligibility under lock before running expensive sanitization outside s.mu.
	s.mu.Lock()
	if spec.watchType == watch.Deleted && s.isStaleWorkflowDeleteLocked(wfKey, rawUID) {
		s.mu.Unlock()
		return
	}
	_, alreadyTracked := s.workflowStates[wfKey]
	if spec.isInitialSync && !alreadyTracked && spec.isTerminal {
		s.mu.Unlock()
		return
	}
	if spec.onLocked != nil {
		spec.onLocked()
	}
	parentManaged := false
	if spec.resolveParent != nil {
		parentManaged, lq = spec.resolveParent(lq)
	}
	if !s.isKueueManagedWorkflowLocked(spec.kind, ns, name, lq, parentManaged, spec.meta, spec.extraMaps...) {
		s.mu.Unlock()
		return
	}
	needSanitize := spec.watchType != watch.Deleted || alreadyTracked
	s.mu.Unlock()

	var (
		payload     any
		displayName string
		digest      string
	)
	if needSanitize {
		payload = spec.sanitizePayload()
		if err := SanitizeError(s.hasher); err != nil {
			s.recordIOError(err)
			return
		}
		displayName = s.hasher.HashNameForKind(spec.kind, name)
		digest = canonicalDigest(payload)
	}

	var (
		evs    []WorkflowEvent
		seq    uint64
		hasSeq bool
	)
	// Perform all state mutations, Workload state reads, and workflowStates updates in one atomic
	// lock hold so concurrent Workload admission/MultiKueue assignment updates cannot be dropped.
	s.mu.Lock()
	if spec.watchType == watch.Deleted && s.isStaleWorkflowDeleteLocked(wfKey, rawUID) {
		s.mu.Unlock()
		return
	}
	existingWf, alreadyTracked := s.workflowStates[wfKey]
	if spec.isInitialSync && !alreadyTracked && spec.isTerminal {
		s.mu.Unlock()
		return
	}
	lq = spec.localQueueName
	parentManaged = false
	if spec.resolveParent != nil {
		parentManaged, lq = spec.resolveParent(lq)
	}
	if !s.isKueueManagedWorkflowLocked(spec.kind, ns, name, lq, parentManaged, spec.meta, spec.extraMaps...) {
		s.mu.Unlock()
		return
	}
	if spec.watchType != watch.Deleted && alreadyTracked && rawUID != "" && existingWf.rawUID != "" && rawUID != existingWf.rawUID {
		s.clearSimpleWorkflowIncarnationLocked(wfKey, existingWf)
	}
	// Register MultiKueue / prebuilt-workload linkage BEFORE determining workloadState.
	linkMeta := s.registerWorkflowMultiKueueLocked(spec.kind, name, ns, spec.apiVersion, spec.watchType, spec.meta, spec.managedBy)
	if (spec.parentKind != "" && spec.parentName != "") || len(spec.templateAnnots) > 0 {
		s.enrichChildWorkflowMultiKueueLocked(spec.kind, ns, name, spec.parentKind, spec.parentName, spec.templateAnnots, spec.watchType, &linkMeta)
	}
	parentJobSet := ""
	if spec.parentKind == "JobSet" {
		parentJobSet = spec.parentName
	}
	wlState := s.determineSuspendableWorkloadStateLocked(spec.kind, ns, name, spec.suspended, parentJobSet)
	if spec.adjustState != nil {
		wlState = spec.adjustState(wlState)
	}
	if payload != nil || alreadyTracked {
		if displayName == "" {
			displayName = s.hasher.HashNameForKind(spec.kind, name)
		}
		evs = s.recordWorkflowEventWithParamsLocked(workflowRecordParams{
			watchType:      spec.watchType,
			kind:           spec.kind,
			rawName:        name,
			displayName:    displayName,
			namespace:      ns,
			rawUID:         rawUID,
			creationTime:   spec.meta.CreationTimestamp,
			localQueueName: lq,
			workloadState:  wlState,
			payload:        payload,
			digest:         digest,
			linkMeta:       linkMeta,
			now:            spec.now,
		})
		if len(evs) > 0 {
			seq = s.allocWorkflowSeqLocked()
			hasSeq = true
		}
	}
	s.mu.Unlock()

	if hasSeq {
		s.commitWorkflowEvents(seq, spec.kind+" workflow event", evs)
	}
}

func (s *Scraper) handleJobWatchEvent(eventType watch.EventType, job *batchv1.Job) {
	s.handleJobWatchEventAt(eventType, job, time.Now().UTC(), false)
}

func (s *Scraper) handleJobWatchEventAt(eventType watch.EventType, job *batchv1.Job, now time.Time, isInitialSync bool) {
	if job == nil || !s.namespaceInScope(job.Namespace) {
		return
	}
	var parentJobSet string
	for _, ref := range job.OwnerReferences {
		if ref.Kind == "JobSet" {
			parentJobSet = ref.Name
			break
		}
	}
	if parentJobSet == "" && job.Labels != nil {
		parentJobSet = job.Labels["jobset.sigs.k8s.io/jobset-name"]
	}
	parentKind := ""
	if parentJobSet != "" {
		parentKind = "JobSet"
	}
	s.ingestSimpleWorkflowEvent(simpleWorkflowEventSpec{
		watchType:      eventType,
		kind:           "Job",
		apiVersion:     "batch/v1",
		meta:           &job.ObjectMeta,
		localQueueName: ExtractLocalQueueName(job),
		managedBy:      derefString(job.Spec.ManagedBy),
		suspended:      job.Spec.Suspend != nil && *job.Spec.Suspend,
		isInitialSync:  isInitialSync,
		isTerminal:     isInitialSync && isTerminalBatchJob(job),
		extraMaps:      []map[string]string{job.Spec.Template.Labels, job.Spec.Template.Annotations},
		parentKind:     parentKind,
		parentName:     parentJobSet,
		templateAnnots: job.Spec.Template.Annotations,
		onLocked: func() {
			if parentJobSet != "" {
				if eventType == watch.Deleted {
					delete(s.jobToJobSet, job.Namespace+"/"+job.Name)
				} else {
					s.jobToJobSet[job.Namespace+"/"+job.Name] = parentJobSet
				}
			}
		},
		resolveParent: func(lq string) (bool, string) {
			if parentJobSet == "" {
				return false, lq
			}
			if q, ok := s.jobSetQueues[job.Namespace+"/"+parentJobSet]; ok {
				if lq == "" {
					lq = q
				}
				return true, lq
			}
			if _, parentTracked := s.workflowStates["JobSet/"+job.Namespace+"/"+parentJobSet]; parentTracked {
				return true, lq
			}
			if _, parentWl := s.ownerToWorkload["JobSet/"+job.Namespace+"/"+parentJobSet]; parentWl {
				return true, lq
			}
			return false, lq
		},
		sanitizePayload: func() any { return SanitizeJob(job, s.cfg.PauseImage, s.hasher) },
		now:             now,
	})
}

func (s *Scraper) handleJobSetWatchEvent(eventType watch.EventType, js *jobsetv1alpha2.JobSet) {
	s.handleJobSetWatchEventAt(eventType, js, time.Now().UTC(), false)
}

func (s *Scraper) handleJobSetWatchEventAt(eventType watch.EventType, js *jobsetv1alpha2.JobSet, now time.Time, isInitialSync bool) {
	if js == nil || !s.namespaceInScope(js.Namespace) {
		return
	}
	lq := ExtractLocalQueueName(js)
	var extraMaps []map[string]string
	for i := range js.Spec.ReplicatedJobs {
		rj := &js.Spec.ReplicatedJobs[i]
		extraMaps = append(extraMaps, rj.Template.Labels, rj.Template.Annotations, rj.Template.Spec.Template.Labels, rj.Template.Spec.Template.Annotations)
	}
	s.ingestSimpleWorkflowEvent(simpleWorkflowEventSpec{
		watchType:      eventType,
		kind:           "JobSet",
		apiVersion:     jobsetv1alpha2.GroupVersion.String(),
		meta:           &js.ObjectMeta,
		localQueueName: lq,
		managedBy:      derefString(js.Spec.ManagedBy),
		suspended:      js.Spec.Suspend != nil && *js.Spec.Suspend,
		isInitialSync:  isInitialSync,
		isTerminal:     isInitialSync && isTerminalJobSet(js),
		extraMaps:      extraMaps,
		onLocked: func() {
			if lq != "" {
				if eventType == watch.Deleted {
					delete(s.jobSetQueues, js.Namespace+"/"+js.Name)
				} else {
					s.jobSetQueues[js.Namespace+"/"+js.Name] = lq
				}
			}
		},
		sanitizePayload: func() any { return SanitizeJobSet(js, s.cfg.PauseImage, s.hasher) },
		now:             now,
	})
}

func (s *Scraper) shouldSkipDeployment(deploy *appsv1.Deployment) bool {
	if IsKueueManagedDeployment(deploy) {
		return false
	}
	wfKey := "Deployment/" + deploy.Namespace + "/" + deploy.Name
	s.mu.Lock()
	_, alreadyTracked := s.workflowStates[wfKey]
	_, hasOwnerState := s.ownerStates[wfKey]
	managedWithoutQueue := s.isNamespaceManagedWithoutQueueLocked(deploy.Namespace)
	s.mu.Unlock()
	if managedWithoutQueue {
		return false
	}
	return !alreadyTracked && !hasOwnerState
}

func (s *Scraper) clearCommonGroupOwnershipLocked(
	oKey, ns, name, deletedUID string,
	wlStates map[string]map[string]WorkloadState,
	activeUIDs, deletedUIDs map[string]string,
) {
	nsName := ns + "/" + name
	if deletedUID != "" {
		recordDeletedUIDLocked(deletedUIDs, deletedUID, nsName)
		if activeUIDs[oKey] == deletedUID {
			delete(activeUIDs, oKey)
		}
	} else {
		if curUID := activeUIDs[oKey]; curUID != "" {
			recordDeletedUIDLocked(deletedUIDs, curUID, nsName)
		}
		delete(activeUIDs, oKey)
	}
	delete(wlStates, oKey)
	delete(s.ownerStates, oKey)
	delete(s.ownerToWorkload, oKey)
	delete(s.ownerMultiKueue, oKey)
	delete(s.ownerDurationHints, oKey)
	delete(s.ownerUIDs, oKey)
}

func (s *Scraper) clearDeploymentOwnershipLocked(oKey, depNS, depName, deletedUID string) {
	depNSName := depNS + "/" + depName
	if deletedUID != "" {
		delete(s.deploymentUIDToKey, deletedUID)
	} else {
		for uid, v := range s.deploymentUIDToKey {
			if v == depNSName {
				s.recordDeletedDeploymentUIDLocked(uid, v)
				delete(s.deploymentUIDToKey, uid)
			}
		}
	}
	s.clearCommonGroupOwnershipLocked(oKey, depNS, depName, deletedUID, s.deploymentWlStates, s.activeDeploymentUID, s.deletedDeploymentUIDs)

	nsPrefix := depNS + "/"
	for rsKey, dn := range s.replicaSetToDeployment {
		if !strings.HasPrefix(rsKey, nsPrefix) || dn != depName {
			continue
		}
		rsUID := s.replicaSetToDeploymentUID[rsKey]
		if deletedUID == "" || rsUID == "" || rsUID == deletedUID {
			s.deleteReplicaSetLocked(rsKey, depNS, rsKey[len(nsPrefix):])
		}
	}
	for podKey, dn := range s.podToDeployment {
		if !strings.HasPrefix(podKey, nsPrefix) || dn != depName {
			continue
		}
		podUID := s.podToDeploymentUID[podKey]
		if deletedUID == "" || podUID == "" || podUID == deletedUID {
			delete(s.podToDeployment, podKey)
			delete(s.podToDeploymentUID, podKey)
		}
	}
}

func extractDeploymentTemplateHashFromPayload(payload map[string]any) string {
	spec, _ := payload["spec"].(map[string]any)
	tpl, _ := spec["template"].(map[string]any)
	meta, _ := tpl["metadata"].(map[string]any)
	ann, _ := meta["annotations"].(map[string]any)
	h, _ := ann[KueueOptimizerTemplateHashAnnot].(string)
	return h
}

type groupWorkflowEventSpec struct {
	watchType      watch.EventType
	kind           string
	apiVersion     string
	meta           *metav1.ObjectMeta
	localQueueName string
	readyReplicas  int32
	totalReplicas  int32
	payload        any
	digest         string
	deployMeta     *deploymentEventMeta
	activeUIDs     map[string]string
	onActivateUID  func(oKey, uid string)
	clearOwnership func(oKey, uid string)
}

func (s *Scraper) determineGroupWorkflowStateWithQueueOverrideLocked(kind, ns, rawName, lq string, readyReplicas, totalReplicas int32) WorkloadState {
	oKey := kind + "/" + ns + "/" + rawName
	wlState := s.determineGroupWorkloadStateLocked(kind, ns, rawName, readyReplicas, totalReplicas)
	queueManaged := lq != "" || s.isNamespaceManagedWithoutQueueLocked(ns)
	if queueManaged && wlState == WorkloadStateAdmissionInProgress && readyReplicas == 0 {
		if _, hasOwnerWl := s.ownerStates[oKey]; !hasOwnerWl {
			wlState = WorkloadStateNotAdmitted
		}
	}
	return wlState
}

func (s *Scraper) ingestGroupWorkflowEvent(spec groupWorkflowEventSpec, now time.Time) {
	if spec.meta == nil {
		return
	}
	ns := spec.meta.Namespace
	rawName := spec.meta.Name
	oKey := spec.kind + "/" + ns + "/" + rawName
	uid := string(spec.meta.UID)
	displayName := s.hasher.HashNameForKind(spec.kind, rawName)

	var (
		evs []WorkflowEvent
		seq uint64
	)
	s.mu.Lock()
	if spec.watchType == watch.Deleted && s.isStaleWorkflowDeleteLocked(oKey, uid) {
		s.mu.Unlock()
		return
	}
	if spec.watchType != watch.Deleted && uid != "" {
		if prevUID := spec.activeUIDs[oKey]; prevUID != "" && prevUID != uid {
			spec.clearOwnership(oKey, prevUID)
		}
		if spec.onActivateUID != nil {
			spec.onActivateUID(oKey, uid)
		}
		spec.activeUIDs[oKey] = uid
	}
	// Read linkMeta BEFORE clearOwnership removes ownerToWorkload on delete.
	linkMeta := s.registerWorkflowMultiKueueLocked(spec.kind, rawName, ns, spec.apiVersion, spec.watchType, spec.meta, "")
	wlState := s.determineGroupWorkflowStateWithQueueOverrideLocked(spec.kind, ns, rawName, spec.localQueueName, spec.readyReplicas, spec.totalReplicas)
	if spec.watchType == watch.Deleted {
		spec.clearOwnership(oKey, uid)
	}
	evs = s.recordWorkflowEventWithParamsLocked(workflowRecordParams{
		watchType:      spec.watchType,
		kind:           spec.kind,
		rawName:        rawName,
		displayName:    displayName,
		namespace:      ns,
		rawUID:         uid,
		creationTime:   spec.meta.CreationTimestamp,
		localQueueName: spec.localQueueName,
		workloadState:  wlState,
		payload:        spec.payload,
		digest:         spec.digest,
		deployMeta:     spec.deployMeta,
		linkMeta:       linkMeta,
		now:            now,
	})
	if len(evs) > 0 {
		seq = s.allocWorkflowSeqLocked()
	}
	s.mu.Unlock()

	if len(evs) > 0 {
		s.commitWorkflowEvents(seq, spec.kind+" workflow event", evs)
	}
}

func (s *Scraper) handleDeploymentWatchEvent(eventType watch.EventType, deploy *appsv1.Deployment) {
	s.handleDeploymentWatchEventAt(eventType, deploy, time.Now().UTC())
}

func (s *Scraper) handleDeploymentWatchEventAt(eventType watch.EventType, deploy *appsv1.Deployment, now time.Time) {
	if deploy == nil || !s.namespaceInScope(deploy.Namespace) || s.shouldSkipDeployment(deploy) {
		return
	}
	lq := ExtractDeploymentLocalQueueName(deploy)
	replicas := int32(1)
	if deploy.Spec.Replicas != nil {
		replicas = *deploy.Spec.Replicas
	}
	payload := SanitizeDeployment(deploy, s.cfg.PauseImage, s.hasher)
	if err := SanitizeError(s.hasher); err != nil {
		s.recordIOError(err)
		return
	}
	tplHash := extractDeploymentTemplateHashFromPayload(payload)
	if tplHash == "" {
		tplHash = ComputePodTemplateRevisionHash(&deploy.Spec.Template, s.hasher)
	}
	meta := &deploymentEventMeta{
		replicas:      replicas,
		readyReplicas: deploy.Status.ReadyReplicas,
		paused:        deploy.Spec.Paused,
		templateHash:  tplHash,
		strategySig:   canonicalDigest(deploy.Spec.Strategy),
	}
	s.ingestGroupWorkflowEvent(groupWorkflowEventSpec{
		watchType:      eventType,
		kind:           "Deployment",
		apiVersion:     "apps/v1",
		meta:           &deploy.ObjectMeta,
		localQueueName: lq,
		readyReplicas:  deploy.Status.ReadyReplicas,
		totalReplicas:  deploy.Status.Replicas,
		payload:        payload,
		digest:         canonicalDigest(payload),
		deployMeta:     meta,
		activeUIDs:     s.activeDeploymentUID,
		onActivateUID: func(_ string, uid string) {
			s.deploymentUIDToKey[uid] = deploy.Namespace + "/" + deploy.Name
		},
		clearOwnership: func(oKey, uid string) {
			s.clearDeploymentOwnershipLocked(oKey, deploy.Namespace, deploy.Name, uid)
		},
	}, now)
}

func (s *Scraper) handleLeaderWorkerSetWatchEvent(eventType watch.EventType, lws *leaderworkersetv1.LeaderWorkerSet) {
	s.handleLeaderWorkerSetWatchEventAt(eventType, lws, time.Now().UTC())
}

func (s *Scraper) clearLWSOwnershipLocked(oKey, lwsNS, lwsName, deletedUID string) {
	s.clearCommonGroupOwnershipLocked(oKey, lwsNS, lwsName, deletedUID, s.lwsWlStates, s.activeLWSUID, s.deletedLWSUIDs)
}

func (s *Scraper) handleLeaderWorkerSetWatchEventAt(eventType watch.EventType, lws *leaderworkersetv1.LeaderWorkerSet, now time.Time) {
	if lws == nil || !s.namespaceInScope(lws.Namespace) {
		return
	}
	lq := ExtractLocalQueueName(lws)
	if lq == "" && lws.Spec.LeaderWorkerTemplate.WorkerTemplate.Labels != nil {
		lq = lws.Spec.LeaderWorkerTemplate.WorkerTemplate.Labels[KueueQueueLabel]
	}
	var extraMaps []map[string]string
	extraMaps = append(extraMaps, lws.Spec.LeaderWorkerTemplate.WorkerTemplate.Labels, lws.Spec.LeaderWorkerTemplate.WorkerTemplate.Annotations)
	if lws.Spec.LeaderWorkerTemplate.LeaderTemplate != nil {
		extraMaps = append(extraMaps, lws.Spec.LeaderWorkerTemplate.LeaderTemplate.Labels, lws.Spec.LeaderWorkerTemplate.LeaderTemplate.Annotations)
	}
	s.mu.Lock()
	managed := s.isKueueManagedWorkflowLocked("LeaderWorkerSet", lws.Namespace, lws.Name, lq, false, &lws.ObjectMeta, extraMaps...)
	s.mu.Unlock()
	if !managed {
		return
	}
	payload := SanitizeLeaderWorkerSet(lws, s.cfg.PauseImage, s.hasher)
	if err := SanitizeError(s.hasher); err != nil {
		s.recordIOError(err)
		return
	}
	s.ingestGroupWorkflowEvent(groupWorkflowEventSpec{
		watchType:      eventType,
		kind:           "LeaderWorkerSet",
		apiVersion:     leaderworkersetv1.GroupVersion.String(),
		meta:           &lws.ObjectMeta,
		localQueueName: lq,
		readyReplicas:  lws.Status.ReadyReplicas,
		totalReplicas:  lws.Status.Replicas,
		payload:        payload,
		digest:         canonicalDigest(payload),
		activeUIDs:     s.activeLWSUID,
		clearOwnership: func(oKey, uid string) {
			s.clearLWSOwnershipLocked(oKey, lws.Namespace, lws.Name, uid)
		},
	}, now)
}

func (s *Scraper) handleRayJobWatchEvent(eventType watch.EventType, rj *rayv1.RayJob) {
	s.handleRayJobWatchEventAt(eventType, rj, time.Now().UTC(), false)
}

func (s *Scraper) handleRayJobWatchEventAt(eventType watch.EventType, rj *rayv1.RayJob, now time.Time, isInitialSync bool) {
	if rj == nil || !s.namespaceInScope(rj.Namespace) {
		return
	}
	s.ingestSimpleWorkflowEvent(simpleWorkflowEventSpec{
		watchType:       eventType,
		kind:            "RayJob",
		apiVersion:      rayv1.GroupVersion.String(),
		meta:            &rj.ObjectMeta,
		localQueueName:  ExtractLocalQueueName(rj),
		managedBy:       derefString(rj.Spec.ManagedBy),
		suspended:       rj.Spec.Suspend,
		isInitialSync:   isInitialSync,
		isTerminal:      isInitialSync && isTerminalRayJob(rj),
		sanitizePayload: func() any { return SanitizeRayJob(rj, s.cfg.PauseImage, s.hasher) },
		now:             now,
	})
}

func (s *Scraper) indexPodDeploymentOwnershipLocked(pod *corev1.Pod) {
	if pod == nil || pod.Name == "" {
		return
	}
	podKey := pod.Namespace + "/" + pod.Name
	for _, ref := range pod.OwnerReferences {
		switch ref.Kind {
		case "Deployment":
			if ref.Name != "" {
				depUID := string(ref.UID)
				if depUID != "" && s.deletedDeploymentUIDs[depUID] != "" {
					return
				}
				s.podToDeployment[podKey] = ref.Name
				if depUID != "" {
					s.podToDeploymentUID[podKey] = depUID
				}
				return
			}
		case "ReplicaSet":
			if ref.Name != "" {
				s.setPodReplicaSetLocked(podKey, pod.Namespace, ref.Name)
				rsKey := pod.Namespace + "/" + ref.Name
				if depName, ok := s.replicaSetToDeployment[rsKey]; ok && depName != "" {
					depUID := s.replicaSetToDeploymentUID[rsKey]
					if depUID == "" || s.deletedDeploymentUIDs[depUID] == "" {
						s.podToDeployment[podKey] = depName
						if depUID != "" {
							s.podToDeploymentUID[podKey] = depUID
						}
					}
				}
				return
			}
		}
	}
	if IsStandaloneKueuePod(pod) {
		s.nonDeploymentPods[podKey] = true
	}
}

func (s *Scraper) handleReplicaSetWatchEvent(eventType watch.EventType, rs *appsv1.ReplicaSet) {
	if rs == nil || !s.namespaceInScope(rs.Namespace) {
		return
	}
	var parentDeploy string
	var parentDeployUID string
	for _, ref := range rs.OwnerReferences {
		if ref.Kind == "Deployment" {
			parentDeploy = ref.Name
			parentDeployUID = string(ref.UID)
			break
		}
	}
	key := rs.Namespace + "/" + rs.Name
	s.mu.Lock()
	if eventType == watch.Deleted {
		s.deleteReplicaSetLocked(key, rs.Namespace, rs.Name)
		s.mu.Unlock()
		return
	}
	if parentDeploy == "" {
		s.nonDeploymentReplicaSets[key] = true
		s.mu.Unlock()
		return
	}
	if parentDeployUID == "" || s.deletedDeploymentUIDs[parentDeployUID] == "" {
		s.setReplicaSetDeploymentLocked(key, rs.Namespace, rs.Name, parentDeploy, parentDeployUID)
		// Update pods owned by this RS in O(pods_in_rs) via reverse index instead of scanning all pods.
		for podKey := range s.replicaSetToPods[key] {
			s.podToDeployment[podKey] = parentDeploy
			if parentDeployUID != "" {
				s.podToDeploymentUID[podKey] = parentDeployUID
			}
		}
	}
	s.mu.Unlock()
}

func (s *Scraper) handleRayClusterWatchEvent(eventType watch.EventType, rc *rayv1.RayCluster) {
	s.handleRayClusterWatchEventAt(eventType, rc, time.Now().UTC())
}

func (s *Scraper) handleRayClusterWatchEventAt(eventType watch.EventType, rc *rayv1.RayCluster, now time.Time) {
	if rc == nil || !s.namespaceInScope(rc.Namespace) {
		return
	}
	var parentRayJob string
	for _, ref := range rc.OwnerReferences {
		if ref.Kind == "RayJob" {
			parentRayJob = ref.Name
			break
		}
	}
	suspended := rc.Spec.Suspend != nil && *rc.Spec.Suspend
	parentKind := ""
	if parentRayJob != "" {
		parentKind = "RayJob"
	}
	s.ingestSimpleWorkflowEvent(simpleWorkflowEventSpec{
		watchType:      eventType,
		kind:           "RayCluster",
		apiVersion:     rayv1.GroupVersion.String(),
		meta:           &rc.ObjectMeta,
		localQueueName: ExtractLocalQueueName(rc),
		managedBy:      derefString(rc.Spec.ManagedBy),
		suspended:      suspended,
		parentKind:     parentKind,
		parentName:     parentRayJob,
		templateAnnots: rc.Spec.HeadGroupSpec.Template.Annotations,
		onLocked: func() {
			if parentRayJob != "" {
				if eventType == watch.Deleted {
					delete(s.rayClusterToRayJob, rc.Namespace+"/"+rc.Name)
				} else {
					s.rayClusterToRayJob[rc.Namespace+"/"+rc.Name] = parentRayJob
				}
			}
		},
		resolveParent: func(lq string) (bool, string) {
			if parentRayJob == "" {
				return false, lq
			}
			if pSt, pTracked := s.workflowStates["RayJob/"+rc.Namespace+"/"+parentRayJob]; pTracked {
				if lq == "" && pSt.localQueueName != "" {
					lq = pSt.localQueueName
				}
				return true, lq
			}
			if _, pWl := s.ownerToWorkload["RayJob/"+rc.Namespace+"/"+parentRayJob]; pWl {
				return true, lq
			}
			return false, lq
		},
		adjustState: func(wlState WorkloadState) WorkloadState {
			if suspended && wlState == WorkloadStateNotAdmitted && parentRayJob != "" {
				if pSt, ok := s.ownerStates["RayJob/"+rc.Namespace+"/"+parentRayJob]; ok && (pSt == WorkloadStateAdmitted || pSt == WorkloadStateAdmissionInProgress) {
					return WorkloadStateAdmissionInProgress
				}
			}
			return wlState
		},
		sanitizePayload: func() any { return SanitizeRayCluster(rc, s.cfg.PauseImage, s.hasher) },
		now:             now,
	})
}

func (s *Scraper) handleLeaderWorkerSetUnstructured(eventType watch.EventType, u *unstructured.Unstructured) {
	s.handleLeaderWorkerSetUnstructuredAt(eventType, u, time.Now().UTC(), false)
}

func (s *Scraper) handleLeaderWorkerSetUnstructuredAt(eventType watch.EventType, u *unstructured.Unstructured, now time.Time, _ bool) {
	if u == nil {
		return
	}
	var lws leaderworkersetv1.LeaderWorkerSet
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, &lws); err != nil {
		log.Printf("WARN failed to convert unstructured LeaderWorkerSet %s/%s: %v", u.GetNamespace(), u.GetName(), err)
		return
	}
	s.handleLeaderWorkerSetWatchEventAt(eventType, &lws, now)
}

func (s *Scraper) handleRayJobUnstructuredAt(eventType watch.EventType, u *unstructured.Unstructured, now time.Time, isInitialSync bool) {
	if u == nil {
		return
	}
	var rj rayv1.RayJob
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, &rj); err != nil {
		log.Printf("WARN failed to convert unstructured RayJob %s/%s: %v", u.GetNamespace(), u.GetName(), err)
		return
	}
	s.handleRayJobWatchEventAt(eventType, &rj, now, isInitialSync)
}

func (s *Scraper) handleRayClusterUnstructuredAt(eventType watch.EventType, u *unstructured.Unstructured, now time.Time, _ bool) {
	if u == nil {
		return
	}
	var rc rayv1.RayCluster
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, &rc); err != nil {
		log.Printf("WARN failed to convert unstructured RayCluster %s/%s: %v", u.GetNamespace(), u.GetName(), err)
		return
	}
	s.handleRayClusterWatchEventAt(eventType, &rc, now)
}

func parseJobOwnerGVKAnnotation(ownerGVK string) (ownerKind, ownerAPIVersion string) {
	trimmed := strings.TrimSpace(ownerGVK)
	if trimmed == "" {
		return "", ""
	}
	if gv, kindPart, ok := strings.Cut(trimmed, ", Kind="); ok {
		k := strings.TrimSpace(kindPart)
		apiVer := strings.TrimPrefix(strings.TrimSpace(gv), "/")
		return k, apiVer
	}
	parts := strings.SplitN(trimmed, ".", 3)
	ownerKind = strings.TrimSpace(parts[0])
	if len(parts) == 3 && strings.TrimSpace(parts[2]) != "" {
		ownerAPIVersion = strings.TrimSpace(parts[2]) + "/" + strings.TrimSpace(parts[1])
	} else if len(parts) == 2 && strings.TrimSpace(parts[1]) != "" {
		ownerAPIVersion = strings.TrimSpace(parts[1])
	} else {
		ownerAPIVersion = trimmed
	}
	return ownerKind, ownerAPIVersion
}

func resolveWorkloadOwner(wl *kueuev1beta2.Workload, hasher SensitiveDataHasher) (ownerKind, ownerName, ownerAPIVersion string) {
	if wl == nil {
		return "", "", ""
	}
	hasher = effectiveHasher(hasher)
	// 1. Controller OwnerReferences always take precedence.
	for _, ref := range wl.OwnerReferences {
		if ref.Controller != nil && *ref.Controller {
			return ref.Kind, hasher.HashNameForKind(ref.Kind, ref.Name), ref.APIVersion
		}
	}
	// 2. Non-Pod OwnerReferences (e.g. LeaderWorkerSet and StatefulSet) take precedence over PodGroup.
	for _, ref := range wl.OwnerReferences {
		if ref.Kind != "" && ref.Kind != "Pod" {
			return ref.Kind, hasher.HashNameForKind(ref.Kind, ref.Name), ref.APIVersion
		}
	}
	// 3. Explicit Kueue job-owner annotations (set by LWS/StatefulSet/MultiKueue controllers).
	if wl.Annotations != nil {
		annName := wl.Annotations[KueueJobOwnerNameAnnotation]
		annGVK := wl.Annotations[KueueJobOwnerGVKAnnotation]
		if annName != "" || annGVK != "" {
			ownerKind, ownerAPIVersion = parseJobOwnerGVKAnnotation(annGVK)
			if annName != "" {
				ownerName = hasher.HashNameForKind(ownerKind, annName)
			}
			if ownerKind != "" && ownerName != "" {
				return ownerKind, ownerName, ownerAPIVersion
			}
		}
	}
	// 4. Plain PodGroup Workloads.
	if wl.Annotations != nil && wl.Annotations[KueueIsGroupWorkloadAnnotation] == "true" {
		return "PodGroup", hasher.HashName(wl.Name), "v1"
	}
	// 5. Remaining OwnerReference fallback (e.g. single Pod with non-controller Pod OwnerReference).
	if len(wl.OwnerReferences) > 0 {
		ref := wl.OwnerReferences[0]
		return ref.Kind, hasher.HashNameForKind(ref.Kind, ref.Name), ref.APIVersion
	}
	return "", "", ""
}

func extractWorkloadPriorityClassName(wl *kueuev1beta2.Workload) string {
	if wl == nil {
		return ""
	}
	if wl.Spec.PriorityClassRef != nil && wl.Spec.PriorityClassRef.Name != "" {
		return wl.Spec.PriorityClassRef.Name
	}
	if wl.Labels != nil && wl.Labels[KueuePriorityClassLabel] != "" {
		return wl.Labels[KueuePriorityClassLabel]
	}
	return ""
}

func workloadUsesTAS(wl *kueuev1beta2.Workload) bool {
	if wl == nil {
		return false
	}
	for i := range wl.Spec.PodSets {
		tr := wl.Spec.PodSets[i].TopologyRequest
		if tr == nil {
			continue
		}
		if (tr.Required != nil && *tr.Required != "") ||
			(tr.Preferred != nil && *tr.Preferred != "") ||
			(tr.Unconstrained != nil && *tr.Unconstrained) ||
			(tr.PodSetSliceRequiredTopology != nil && *tr.PodSetSliceRequiredTopology != "") ||
			len(tr.PodsetSliceRequiredTopologyConstraints) > 0 {
			return true
		}
	}
	if wl.Status.Admission != nil {
		for i := range wl.Status.Admission.PodSetAssignments {
			if wl.Status.Admission.PodSetAssignments[i].TopologyAssignment != nil {
				return true
			}
		}
	}
	return false
}

func (s *Scraper) handleWorkloadWatchEvent(eventType watch.EventType, wl *kueuev1beta2.Workload) {
	s.handleWorkloadWatchEventAt(eventType, wl, time.Now().UTC())
}

func (s *Scraper) recomputeGroupOwnerStateLocked(groupMap map[string]map[string]WorkloadState, ownerKey string) {
	wlMap := groupMap[ownerKey]
	if len(wlMap) == 0 {
		delete(groupMap, ownerKey)
		delete(s.ownerStates, ownerKey)
		return
	}
	var anyInProgress bool
	for _, st := range wlMap {
		if st == WorkloadStateAdmitted {
			s.ownerStates[ownerKey] = WorkloadStateAdmitted
			return
		}
		if st == WorkloadStateAdmissionInProgress {
			anyInProgress = true
		}
	}
	if anyInProgress {
		s.ownerStates[ownerKey] = WorkloadStateAdmissionInProgress
	} else {
		s.ownerStates[ownerKey] = WorkloadStateNotAdmitted
	}
}

func (s *Scraper) recomputeDeploymentOwnerStateLocked(ownerKey string) {
	s.recomputeGroupOwnerStateLocked(s.deploymentWlStates, ownerKey)
}

func (s *Scraper) isStaleDeploymentWorkloadLocked(ownerKey, depUID string, wl *kueuev1beta2.Workload, isOwnerNotFound bool) bool {
	if depUID != "" {
		if s.deletedDeploymentUIDs[depUID] != "" {
			return true
		}
		if activeUID := s.activeDeploymentUID[ownerKey]; activeUID != "" && depUID != activeUID {
			return true
		}
	}
	if isOwnerNotFound && wl != nil {
		if wlMap := s.deploymentWlStates[ownerKey]; wlMap == nil {
			return true
		} else if _, exists := wlMap[wl.Name]; !exists {
			return true
		}
	}
	return false
}

// isStaleLWSWorkloadLocked reports whether a Workload belongs to a deleted or superseded
// LeaderWorkerSet incarnation (by UID) or is a Finished=True (OwnerNotFound) Workload not
// already tracked in lwsWlStates[ownerKey] and must not repopulate ownerStates/ownerToWorkload.
func (s *Scraper) isStaleLWSWorkloadLocked(ownerKey, lwsUID string, wl *kueuev1beta2.Workload, isOwnerNotFound bool) bool {
	if lwsUID != "" {
		if s.deletedLWSUIDs[lwsUID] != "" {
			return true
		}
		if activeUID := s.activeLWSUID[ownerKey]; activeUID != "" && lwsUID != activeUID {
			return true
		}
	}
	if isOwnerNotFound && wl != nil {
		if wlMap := s.lwsWlStates[ownerKey]; wlMap == nil {
			return true
		} else if _, exists := wlMap[wl.Name]; !exists {
			return true
		}
	}
	return false
}

func (s *Scraper) resolveDeploymentOwnerForPodWorkload(ns, rawPodName string, wl *kueuev1beta2.Workload) (string, string) {
	if ns == "" || rawPodName == "" {
		return "", ""
	}
	podKey := ns + "/" + rawPodName
	var jobUID string
	if wl != nil && wl.Labels != nil {
		jobUID = wl.Labels[KueueJobUIDLabel]
	}

	s.mu.Lock()
	// 1. Check authoritative Kueue job-uid label first (distinguishes deleted vs. recreated incarnations).
	if jobUID != "" {
		if delKey := s.deletedDeploymentUIDs[jobUID]; delKey != "" {
			if depNS, depName, ok := strings.Cut(delKey, "/"); ok && depNS == ns && depName != "" {
				s.mu.Unlock()
				return depName, jobUID
			}
		}
		if depKey := s.deploymentUIDToKey[jobUID]; depKey != "" {
			if depNS, depName, ok := strings.Cut(depKey, "/"); ok && depNS == ns && depName != "" {
				s.podToDeployment[podKey] = depName
				s.podToDeploymentUID[podKey] = jobUID
				s.mu.Unlock()
				return depName, jobUID
			}
		}
	}
	if depName := s.podToDeployment[podKey]; depName != "" {
		depUID := s.podToDeploymentUID[podKey]
		if depUID == "" && jobUID != "" {
			depUID = jobUID
		}
		s.mu.Unlock()
		return depName, depUID
	}
	if rsName := s.podToReplicaSet[podKey]; rsName != "" {
		rsKey := ns + "/" + rsName
		if depName := s.replicaSetToDeployment[rsKey]; depName != "" {
			depUID := s.replicaSetToDeploymentUID[rsKey]
			if depUID == "" && jobUID != "" {
				depUID = jobUID
			}
			if depUID == "" || s.deletedDeploymentUIDs[depUID] == "" {
				s.podToDeployment[podKey] = depName
				if depUID != "" {
					s.podToDeploymentUID[podKey] = depUID
				}
			}
			s.mu.Unlock()
			return depName, depUID
		}
		if s.nonDeploymentReplicaSets[rsKey] {
			s.nonDeploymentPods[podKey] = true
			s.mu.Unlock()
			return "", ""
		}
	}
	// 2. O(1) prefix lookup for standard <rsName>-<5char> pod names, falling back to namespace-scoped RS set.
	var matchedDeploy, matchedDeployUID string
	if idx := strings.LastIndexByte(rawPodName, '-'); idx > 0 {
		candRS := rawPodName[:idx]
		rsKey := ns + "/" + candRS
		if depName := s.replicaSetToDeployment[rsKey]; depName != "" {
			matchedDeploy = depName
			matchedDeployUID = s.replicaSetToDeploymentUID[rsKey]
		}
	}
	if matchedDeploy == "" {
		var bestRSLen int
		for rsName := range s.replicaSetsByNS[ns] {
			if strings.HasPrefix(rawPodName, rsName+"-") && len(rawPodName) > len(rsName)+1 && len(rsName) > bestRSLen {
				rsKey := ns + "/" + rsName
				if depName := s.replicaSetToDeployment[rsKey]; depName != "" {
					bestRSLen = len(rsName)
					matchedDeploy = depName
					matchedDeployUID = s.replicaSetToDeploymentUID[rsKey]
				}
			}
		}
	}
	if matchedDeploy != "" {
		if matchedDeployUID == "" && jobUID != "" {
			matchedDeployUID = jobUID
		}
		if matchedDeployUID == "" || s.deletedDeploymentUIDs[matchedDeployUID] == "" {
			s.podToDeployment[podKey] = matchedDeploy
			if matchedDeployUID != "" {
				s.podToDeploymentUID[podKey] = matchedDeployUID
			}
		}
		s.mu.Unlock()
		return matchedDeploy, matchedDeployUID
	}
	alreadyConfirmedStandalone := s.nonDeploymentPods[podKey]
	kubeClient := s.kubeClient
	s.mu.Unlock()

	if kubeClient == nil || alreadyConfirmedStandalone {
		return "", ""
	}

	getCtx, cancel := context.WithTimeout(s.baseCtx(), 2*time.Second)
	defer cancel()
	pod, err := kubeClient.CoreV1().Pods(ns).Get(getCtx, rawPodName, metav1.GetOptions{})
	if err != nil || pod == nil {
		return "", ""
	}
	var rsOwner, depOwner, depOwnerUID string
	for _, ref := range pod.OwnerReferences {
		switch ref.Kind {
		case "Deployment":
			depOwner = ref.Name
			depOwnerUID = string(ref.UID)
		case "ReplicaSet":
			rsOwner = ref.Name
		}
	}
	var rsGetErr error
	rsQueried := false
	rsNegCached := false
	if depOwner == "" && rsOwner != "" {
		rsKey := ns + "/" + rsOwner
		s.mu.Lock()
		depOwner = s.replicaSetToDeployment[rsKey]
		depOwnerUID = s.replicaSetToDeploymentUID[rsKey]
		rsNegCached = s.nonDeploymentReplicaSets[rsKey]
		s.mu.Unlock()
		if depOwner == "" && !rsNegCached {
			rsQueried = true
			var rs *appsv1.ReplicaSet
			rs, rsGetErr = kubeClient.AppsV1().ReplicaSets(ns).Get(getCtx, rsOwner, metav1.GetOptions{})
			if rsGetErr == nil && rs != nil {
				for _, ref := range rs.OwnerReferences {
					if ref.Kind == "Deployment" && ref.Name != "" {
						depOwner = ref.Name
						depOwnerUID = string(ref.UID)
						break
					}
				}
			}
		}
	}

	s.mu.Lock()
	if depOwner == "" && rsOwner != "" && pod.Labels != nil {
		if pth := pod.Labels["pod-template-hash"]; pth != "" && strings.HasSuffix(rsOwner, "-"+pth) {
			candDep := strings.TrimSuffix(rsOwner, "-"+pth)
			wfKey := "Deployment/" + ns + "/" + candDep
			activeUID := s.activeDeploymentUID[wfKey]
			uidConflict := jobUID != "" && (s.deletedDeploymentUIDs[jobUID] != "" || (activeUID != "" && jobUID != activeUID))
			if !uidConflict {
				if _, tracked := s.workflowStates[wfKey]; tracked || s.deploymentWlStates[wfKey] != nil {
					depOwner = candDep
					if jobUID != "" {
						depOwnerUID = jobUID
					} else {
						depOwnerUID = activeUID
					}
				}
			}
		}
	}
	if depOwnerUID == "" && jobUID != "" {
		depOwnerUID = jobUID
	}
	if rsOwner != "" {
		s.setPodReplicaSetLocked(podKey, ns, rsOwner)
	}
	if depOwner != "" {
		if depOwnerUID == "" || s.deletedDeploymentUIDs[depOwnerUID] == "" {
			if rsOwner != "" {
				s.setReplicaSetDeploymentLocked(ns+"/"+rsOwner, ns, rsOwner, depOwner, depOwnerUID)
			}
			s.podToDeployment[podKey] = depOwner
			if depOwnerUID != "" {
				s.podToDeploymentUID[podKey] = depOwnerUID
			}
		}
	} else if rsOwner == "" || rsNegCached || (rsQueried && (rsGetErr == nil || apierrors.IsForbidden(rsGetErr))) {
		if rsOwner != "" && rsQueried && (rsGetErr == nil || apierrors.IsForbidden(rsGetErr)) {
			s.nonDeploymentReplicaSets[ns+"/"+rsOwner] = true
		}
		s.nonDeploymentPods[podKey] = true
	}
	s.mu.Unlock()
	return depOwner, depOwnerUID
}

func sanitizeAdmissionCheckStates(in []kueuev1beta2.AdmissionCheckState) []ScrapedAdmissionCheckState {
	if len(in) == 0 {
		return nil
	}
	out := make([]ScrapedAdmissionCheckState, 0, len(in))
	for i := range in {
		ac := &in[i]
		entry := ScrapedAdmissionCheckState{
			Name:  string(ac.Name),
			State: string(ac.State),
		}
		if !ac.LastTransitionTime.IsZero() {
			t := metav1.NewTime(ac.LastTransitionTime.Time.UTC())
			entry.LastTransitionTime = &t
		}
		out = append(out, entry)
	}
	return out
}

func (s *Scraper) buildExecTimeEventLocked(p execTimeEventParams) ExecutionTimeEvent {
	st := p.st
	var podSetAssignments []kueuev1beta2.PodSetAssignment
	if len(st.podSetAssignments) > 0 {
		podSetAssignments = st.podSetAssignments
	}
	var unhealthyNodes []string
	if len(st.unhealthyNodes) > 0 {
		unhealthyNodes = slices.Clone(st.unhealthyNodes)
	}
	var nominated []string
	if len(st.nominatedClusterNames) > 0 {
		nominated = slices.Clone(st.nominatedClusterNames)
	}
	var admissionChecks []ScrapedAdmissionCheckState
	if len(st.admissionChecks) > 0 {
		admissionChecks = slices.Clone(st.admissionChecks)
	}
	return ExecutionTimeEvent{
		Timestamp:     p.now,
		EventType:     p.eventType,
		ClusterName:   s.cfg.ClusterName,
		WorkloadState: p.wlState,
		Payload: ExecutionTimePayload{
			ExecutionType:             p.execType,
			WorkloadName:              s.hasher.HashName(st.rawWorkloadName),
			WorkloadUID:               s.hasher.HashName(st.rawWorkloadUID),
			Namespace:                 hashKindName(s.hasher, "Namespace", st.namespace),
			OwnerKind:                 st.rawOwnerKind,
			OwnerName:                 s.hasher.HashNameForKind(st.rawOwnerKind, st.rawOwnerName),
			OwnerAPIVersion:           st.rawOwnerAPIVersion,
			LocalQueueName:            hashKindName(s.hasher, "LocalQueue", st.localQueueName),
			ClusterQueueName:          hashKindName(s.hasher, "ClusterQueue", st.clusterQueueName),
			AssignedClusterName:       st.assignedClusterName,
			NominatedClusterNames:     nominated,
			MultiKueueOrigin:          st.multiKueueOrigin,
			MultiKueueOriginUID:       s.hasher.HashName(st.rawMultiKueueOriginUID),
			PrebuiltWorkloadName:      s.hasher.HashName(st.rawPrebuiltWorkloadName),
			AdmissionChecks:           admissionChecks,
			PriorityClassName:         st.priorityClassName,
			Priority:                  st.priority,
			PodSetAssignments:         podSetAssignments,
			UnhealthyNodes:            unhealthyNodes,
			CreationTime:              st.creationTime,
			AdmittedTime:              metav1.NewTime(p.admittedAt),
			EndTime:                   p.endTime,
			ExecutionDurationSeconds:  p.durSec,
			ExecutionDuration:         p.durStr,
			Preempted:                 p.preempted,
			PreemptionCount:           st.preemptionCount,
			InterruptionReason:        p.interruptReason,
			InterruptionCount:         st.interruptionCount,
			TrueDurationSeconds:       st.trueDurationSeconds,
			MissingDurationMultiplier: st.missingDurationMultiplier,
			Reason:                    p.reason,
			Message:                   p.message,
		},
	}
}

func (s *Scraper) handleDeletedWorkloadKeyLocked(key string, deletionTime *metav1.Time, now time.Time) *ExecutionTimeEvent {
	ownerRef, hasOwnerRef := s.workloadToOwner[key]
	st, hasSt := s.workloadStates[key]
	memberKeys := s.workloadOwnerKeys[key]

	var delEv *ExecutionTimeEvent
	if hasSt && !st.recordedFull && !st.recordedTerminalFailure && st.currentlyAdmitted && !st.currentAdmittedTime.IsZero() {
		admittedAt := st.currentAdmittedTime
		delEnd := now
		if deletionTime != nil && !deletionTime.IsZero() {
			cand := deletionTime.Time.UTC()
			if !cand.Before(admittedAt) && !cand.After(now) {
				delEnd = cand
			}
		}
		durSec := delEnd.Sub(admittedAt).Seconds()
		if durSec < 0 {
			durSec = 0
		}
		durStr := time.Duration(durSec * float64(time.Second)).Round(time.Millisecond).String()
		endMeta := metav1.NewTime(delEnd)
		st.interruptionCount++
		st.currentlyAdmitted = false
		st.currentAdmittedTime = time.Time{}

		ev := s.buildExecTimeEventLocked(execTimeEventParams{
			now:             now,
			eventType:       ExecutionEventPartial,
			wlState:         WorkloadStateNotAdmitted,
			execType:        "Partial",
			st:              st,
			admittedAt:      admittedAt,
			endTime:         &endMeta,
			durSec:          &durSec,
			durStr:          durStr,
			preempted:       false,
			interruptReason: InterruptionReasonDeleted,
			reason:          "WorkloadDeleted",
			message:         "Workload object was deleted while admitted and executing",
		})
		delEv = &ev
	}

	delete(s.workloadStates, key)
	delete(s.workloadToOwner, key)
	delete(s.workloadOwnerKeys, key)
	delete(s.workloadOrigin, key)
	delete(s.workloadIsTAS, key)
	delete(s.workloadPodSets, key)

	ns, rawWlName, hasSlash := strings.Cut(key, "/")
	if hasOwnerRef && hasSlash && ownerRef.kind != "" && ownerRef.name != "" {
		oKey := ownerRef.kind + "/" + ns + "/" + ownerRef.name
		curWl := s.ownerToWorkload[oKey]
		ownerMatchedWl := curWl == "" || curWl == rawWlName
		if ownerRef.podName != "" {
			pKey := ns + "/" + ownerRef.podName
			if s.ownerToWorkload["Pod/"+pKey] == rawWlName {
				delete(s.ownerToWorkload, "Pod/"+pKey)
			}
			s.cleanupPodOwnershipLocked(pKey)
		}
		switch ownerRef.kind {
		case "Deployment":
			if wlMap, ok := s.deploymentWlStates[oKey]; ok {
				delete(wlMap, rawWlName)
				s.recomputeDeploymentOwnerStateLocked(oKey)
			}
			if ownerMatchedWl {
				delete(s.ownerToWorkload, oKey)
				for remWl := range s.deploymentWlStates[oKey] {
					s.ownerToWorkload[oKey] = remWl
					break
				}
			}
			if len(s.deploymentWlStates[oKey]) == 0 {
				delete(s.ownerMultiKueue, oKey)
			}
		case "LeaderWorkerSet":
			if wlMap, ok := s.lwsWlStates[oKey]; ok {
				delete(wlMap, rawWlName)
				s.recomputeGroupOwnerStateLocked(s.lwsWlStates, oKey)
			}
			if ownerMatchedWl {
				delete(s.ownerToWorkload, oKey)
				for remWl := range s.lwsWlStates[oKey] {
					s.ownerToWorkload[oKey] = remWl
					break
				}
			}
			if len(s.lwsWlStates[oKey]) == 0 {
				delete(s.ownerMultiKueue, oKey)
			}
		default:
			if ownerMatchedWl {
				delete(s.ownerToWorkload, oKey)
				delete(s.ownerStates, oKey)
				delete(s.ownerMultiKueue, oKey)
			}
		}
	}
	if hasSlash {
		for _, mk := range memberKeys {
			if s.ownerToWorkload[mk] == rawWlName {
				delete(s.ownerToWorkload, mk)
			}
		}
	}
	return delEv
}

type workloadConditionSummary struct {
	admittedCond          *metav1.Condition
	quotaReservedCond     *metav1.Condition
	finishedCond          *metav1.Condition
	isAdmitted            bool
	isEvicted             bool
	isPreempted           bool
	isFinished            bool
	isOwnerNotFound       bool
	interruptTime         time.Time
	interruptReason       string
	interruptMsg          string
	interruptionCategory  string
	evictedFromExecution  bool
	hadRevokedReservation bool
}

func classifyWorkloadConditions(wl *kueuev1beta2.Workload) workloadConditionSummary {
	admittedCond := apimeta.FindStatusCondition(wl.Status.Conditions, kueuev1beta2.WorkloadAdmitted)
	quotaReservedCond := apimeta.FindStatusCondition(wl.Status.Conditions, kueuev1beta2.WorkloadQuotaReserved)
	preemptedCond := apimeta.FindStatusCondition(wl.Status.Conditions, kueuev1beta2.WorkloadPreempted)
	evictedCond := apimeta.FindStatusCondition(wl.Status.Conditions, kueuev1beta2.WorkloadEvicted)
	finishedCond := apimeta.FindStatusCondition(wl.Status.Conditions, kueuev1beta2.WorkloadFinished)

	out := workloadConditionSummary{
		admittedCond:      admittedCond,
		quotaReservedCond: quotaReservedCond,
		finishedCond:      finishedCond,
		isAdmitted:        admittedCond != nil && admittedCond.Status == metav1.ConditionTrue,
		isEvicted:         evictedCond != nil && evictedCond.Status == metav1.ConditionTrue,
		isFinished:        finishedCond != nil && finishedCond.Status == metav1.ConditionTrue,
	}
	if out.isFinished {
		out.isOwnerNotFound = finishedCond.Reason == kueuev1beta2.WorkloadFinishedReasonOwnerNotFound
	}

	if preemptedCond != nil && preemptedCond.Status == metav1.ConditionTrue {
		out.isPreempted = true
		out.interruptTime = preemptedCond.LastTransitionTime.Time.UTC()
		out.interruptReason = preemptedCond.Reason
		out.interruptMsg = preemptedCond.Message
		out.interruptionCategory = InterruptionReasonPreempted
	} else if out.isEvicted &&
		(evictedCond.Reason == kueuev1beta2.WorkloadEvictedByPreemption || strings.Contains(evictedCond.Reason, "Preempt")) {
		out.isPreempted = true
		out.interruptTime = evictedCond.LastTransitionTime.Time.UTC()
		out.interruptReason = evictedCond.Reason
		out.interruptMsg = evictedCond.Message
		out.interruptionCategory = InterruptionReasonPreempted
	} else if out.isEvicted {
		out.interruptTime = evictedCond.LastTransitionTime.Time.UTC()
		out.interruptReason = evictedCond.Reason
		out.interruptMsg = evictedCond.Message
		switch {
		case evictedCond.Reason == kueuev1beta2.WorkloadEvictedDueToNodeFailures ||
			strings.Contains(evictedCond.Reason, "NodeFailure") ||
			strings.Contains(evictedCond.Reason, "FailedNode"):
			out.interruptionCategory = InterruptionReasonNodeFailure
		case evictedCond.Reason == kueuev1beta2.WorkloadEvictedByPodsReadyTimeout ||
			strings.Contains(evictedCond.Reason, "PodsReadyTimeout") ||
			strings.Contains(evictedCond.Reason, "RequeuingLimitExceeded"):
			out.interruptionCategory = InterruptionReasonPodsReadyTimeout
		default:
			out.interruptionCategory = InterruptionReasonEvicted
		}
	}

	out.evictedFromExecution = out.isEvicted && (evictedCond.Reason == kueuev1beta2.WorkloadEvictedDueToNodeFailures ||
		evictedCond.Reason == kueuev1beta2.WorkloadEvictedByPodsReadyTimeout ||
		evictedCond.Reason == kueuev1beta2.WorkloadEvictedByPreemption ||
		evictedCond.Reason == kueuev1beta2.WorkloadEvictedOnManagerCluster ||
		strings.Contains(evictedCond.Reason, "NodeFailure") ||
		strings.Contains(evictedCond.Reason, "FailedNode") ||
		strings.Contains(evictedCond.Reason, "PodsReadyTimeout") ||
		strings.Contains(evictedCond.Reason, "Preempt"))
	out.hadRevokedReservation = admittedCond != nil && admittedCond.Reason == kueuev1beta2.WorkloadAdmittedReasonNoReservation
	return out
}

func (s *Scraper) emitSyntheticWorkflowUpdatesLocked(ownerKey, rawOwnerKind, rawOwnerName, ns string, now time.Time) []WorkflowEvent {
	var updates []WorkflowEvent
	emitForKey := func(wfKey string, newWlState WorkloadState, mk workflowLinkMeta) {
		wfSt, tracked := s.workflowStates[wfKey]
		if !tracked || wfSt == nil {
			return
		}
		candLink := cloneWorkflowLinkMeta(mk)
		if candLink.multiKueueOriginUID == "" && wfSt.rawUID != "" &&
			(candLink.assignedClusterName != "" || len(candLink.nominatedClusterNames) > 0 || candLink.managedBy == KueueMultiKueueControllerName) {
			candLink.multiKueueOriginUID = wfSt.rawUID
		}
		mergedLink := mergeWorkflowLinkMeta(candLink, wfSt.linkMeta)
		if wfSt.workloadState == newWlState && workflowLinkMetaEqual(wfSt.linkMeta, mergedLink) {
			return
		}
		wfSt.workloadState = newWlState
		wfSt.linkMeta = cloneWorkflowLinkMeta(mergedLink)
		wfPayload := s.buildWorkflowPayload(wfSt.kind, wfSt.name, wfSt.namespace, wfSt.creationTime, wfSt.localQueueName, wfSt.lastPayload, mergedLink, nil, nil)
		updates = append(updates, WorkflowEvent{
			Timestamp:     now,
			EventType:     EventUpdate,
			ClusterName:   s.cfg.ClusterName,
			WorkloadState: newWlState,
			Payload:       wfPayload,
		})
	}

	mk := s.ownerMultiKueue[ownerKey]
	if rawOwnerKind == "LeaderWorkerSet" {
		if st, ok := s.ownerStates[ownerKey]; ok {
			emitForKey(ownerKey, st, mk)
		}
	} else if rawOwnerKind == "Pod" && (mk.assignedClusterName != "" || len(mk.nominatedClusterNames) > 0 || mk.assignedClusterCleared) {
		if st, ok := s.ownerStates[ownerKey]; ok {
			emitForKey(ownerKey, st, mk)
		}
	} else if rawOwnerKind == "PodGroup" {
		if st, ok := s.ownerStates[ownerKey]; ok {
			if members := s.podGroupToPods[ownerKey]; len(members) > 0 {
				pgPodKeys := make([]string, 0, len(members))
				for k := range members {
					if _, tracked := s.workflowStates[k]; tracked {
						pgPodKeys = append(pgPodKeys, k)
					}
				}
				sort.Strings(pgPodKeys)
				for _, pk := range pgPodKeys {
					podWlState := st
					if st == WorkloadStateAdmitted && mk.assignedClusterName == "" {
						// Local PodGroup member Pod still waiting on gate removal until Pod watch fires.
						podWlState = WorkloadStateAdmissionInProgress
					}
					emitForKey(pk, podWlState, mk)
				}
			}
		}
	}
	return updates
}

func (s *Scraper) handleWorkloadWatchEventAt(eventType watch.EventType, wl *kueuev1beta2.Workload, now time.Time) {
	s.handleWorkloadWatchEventWithInitialSyncAt(eventType, wl, now, false)
}

func (s *Scraper) handleWorkloadWatchEventWithInitialSyncAt(eventType watch.EventType, wl *kueuev1beta2.Workload, now time.Time, isInitialSync bool) {
	if wl == nil || !s.namespaceInScope(wl.Namespace) {
		return
	}
	key := wl.Namespace + "/" + wl.Name
	s.mu.Lock()
	if prevUID, skipped := s.preFinishedWorkloads[key]; skipped {
		if eventType == watch.Deleted {
			if wl.UID == "" || prevUID == "" || string(wl.UID) == prevUID {
				delete(s.preFinishedWorkloads, key)
			}
			s.mu.Unlock()
			return
		}
		if string(wl.UID) == prevUID {
			s.mu.Unlock()
			return
		}
		delete(s.preFinishedWorkloads, key)
	}
	if isInitialSync && eventType != watch.Deleted &&
		apimeta.IsStatusConditionTrue(wl.Status.Conditions, kueuev1beta2.WorkloadFinished) {
		if _, tracked := s.workloadStates[key]; !tracked {
			s.preFinishedWorkloads[key] = string(wl.UID)
			s.mu.Unlock()
			return
		}
	}
	s.mu.Unlock()

	if eventType == watch.Deleted {
		var (
			delEv  *ExecutionTimeEvent
			seq    uint64
			hasSeq bool
		)
		s.mu.Lock()
		if st, ok := s.workloadStates[key]; ok && wl.UID != "" && st.rawWorkloadUID != "" && string(wl.UID) != st.rawWorkloadUID {
			// Stale watch.Deleted for an older Workload incarnation must not clobber the replacement.
			s.mu.Unlock()
			return
		}
		delEv = s.handleDeletedWorkloadKeyLocked(key, wl.DeletionTimestamp, now)
		if delEv != nil {
			seq = s.allocExecTimeSeqLocked()
			hasSeq = true
		}
		s.mu.Unlock()
		if hasSeq {
			var batch []ExecutionTimeEvent
			if delEv != nil {
				batch = []ExecutionTimeEvent{*delEv}
			}
			s.commitExecTimeEvents(seq, "deleted workload PartialExecution event", batch)
		}
		return
	}

	multiKueueOrigin := ExtractMultiKueueOrigin(wl)
	prebuiltWl := ExtractPrebuiltWorkloadName(wl)
	originUID := ExtractMultiKueueOriginUID(wl)
	rawOwnerKind, rawOwnerName, rawOwnerAPIVersion := resolveWorkloadOwner(wl, NoopHasher{})
	if rawOwnerKind == "" || rawOwnerName == "" {
		s.mu.Lock()
		if ow, ok := s.prebuiltWorkloadToOwner[key]; ok && ow.kind != "" && ow.name != "" {
			rawOwnerKind = ow.kind
			rawOwnerName = ow.name
			rawOwnerAPIVersion = ow.apiVersion
			if prebuiltWl == "" {
				prebuiltWl = wl.Name
			}
		} else if existing, ok := s.workloadStates[key]; ok && existing.rawOwnerKind != "" && existing.rawOwnerName != "" &&
			(wl.UID == "" || existing.rawWorkloadUID == "" || string(wl.UID) == existing.rawWorkloadUID) {
			rawOwnerKind = existing.rawOwnerKind
			rawOwnerName = existing.rawOwnerName
			rawOwnerAPIVersion = existing.rawOwnerAPIVersion
		}
		s.mu.Unlock()
	}
	if (rawOwnerKind == "" || rawOwnerName == "") && multiKueueOrigin == "" {
		return
	}

	var rawPodOwnerName, rawOwnerUID string
	if rawOwnerKind == "Pod" && rawOwnerName != "" {
		rawPodOwnerName = rawOwnerName
		if depName, depUID := s.resolveDeploymentOwnerForPodWorkload(wl.Namespace, rawOwnerName, wl); depName != "" {
			rawOwnerKind = "Deployment"
			rawOwnerName = depName
			rawOwnerUID = depUID
			rawOwnerAPIVersion = "apps/v1"
		}
	} else if rawOwnerKind == "LeaderWorkerSet" {
		for _, ref := range wl.OwnerReferences {
			if ref.Kind == "LeaderWorkerSet" && ref.Name == rawOwnerName && ref.UID != "" {
				rawOwnerUID = string(ref.UID)
				break
			}
		}
		if rawOwnerUID == "" && wl.Labels != nil {
			rawOwnerUID = wl.Labels[KueueJobUIDLabel]
		}
	}

	var ownerKey string
	if rawOwnerKind != "" && rawOwnerName != "" {
		ownerKey = rawOwnerKind + "/" + wl.Namespace + "/" + rawOwnerName
	}

	localQueueName := string(wl.Spec.QueueName)
	priorityClassName := extractWorkloadPriorityClassName(wl)
	var assignedCluster string
	if wl.Status.ClusterName != nil {
		assignedCluster = *wl.Status.ClusterName
	}
	nominatedClusters := slices.Clone(wl.Status.NominatedClusterNames)
	admissionChecks := sanitizeAdmissionCheckStates(wl.Status.AdmissionChecks)
	var priorityCopy *int32
	if wl.Spec.Priority != nil {
		p := *wl.Spec.Priority
		priorityCopy = &p
	}
	var podSetAssignments []kueuev1beta2.PodSetAssignment
	if wl.Status.Admission != nil && len(wl.Status.Admission.PodSetAssignments) > 0 {
		isPodGroup := rawOwnerKind == "PodGroup" || (wl.Annotations != nil && wl.Annotations[KueueIsGroupWorkloadAnnotation] == "true")
		podSetAssignments = SanitizePodSetAssignmentsForPodGroup(wl.Status.Admission.PodSetAssignments, isPodGroup, s.hasher)
	}
	var unhealthyNodes []string
	if len(wl.Status.UnhealthyNodes) > 0 {
		unhealthyNodes = make([]string, 0, len(wl.Status.UnhealthyNodes))
		for _, un := range wl.Status.UnhealthyNodes {
			if un.Name == "" {
				continue
			}
			nName := un.Name
			// Also matched under --full-anonymization (via fullAnonymizationHashedLabelKeys).
			if s.hasher.ShouldHashLabel("kubernetes.io/hostname") {
				nName = s.hasher.HashName(nName)
			}
			unhealthyNodes = append(unhealthyNodes, nName)
		}
	}
	trueDurSec := parsePositiveFloatAnnotation(wl.Annotations, "kueue-optimizer.gke.io/true-execution-time-seconds")
	missingMult := parsePositiveFloatAnnotation(wl.Annotations, "kueue-optimizer.gke.io/missing-duration-multiplier")

	usesTAS := workloadUsesTAS(wl)
	var podSetNames []string
	if len(wl.Spec.PodSets) > 0 {
		podSetNames = make([]string, len(wl.Spec.PodSets))
		for i := range wl.Spec.PodSets {
			podSetNames[i] = string(wl.Spec.PodSets[i].Name)
		}
	}

	conds := classifyWorkloadConditions(wl)

	var (
		events     []ExecutionTimeEvent
		wfUpdates  []WorkflowEvent
		execSeq    uint64
		hasExecSeq bool
		wfSeq      uint64
		hasWfSeq   bool
	)

	isSliceReplaced := conds.isFinished && conds.finishedCond.Reason == kueuev1beta2.WorkloadSliceReplaced
	rawUID := string(wl.UID)

	s.mu.Lock()
	// If a same-name Workload was replaced with a new UID across a 410 watch gap, close out
	// the previous admitted incarnation cleanly (emitting PartialExecution(Deleted) if it was
	// still executing) BEFORE populating ownership maps for the replacement.
	if prevSt, ok := s.workloadStates[key]; ok && rawUID != "" && prevSt.rawWorkloadUID != "" && rawUID != prevSt.rawWorkloadUID {
		if delEv := s.handleDeletedWorkloadKeyLocked(key, nil, now); delEv != nil {
			events = append(events, *delEv)
		}
	}
	staleDeploymentWl := rawOwnerKind == "Deployment" && s.isStaleDeploymentWorkloadLocked(ownerKey, rawOwnerUID, wl, conds.isOwnerNotFound)
	staleLWSWl := rawOwnerKind == "LeaderWorkerSet" && s.isStaleLWSWorkloadLocked(ownerKey, rawOwnerUID, wl, conds.isOwnerNotFound)
	supersededSliceWl := ownerKey != "" && isSliceReplaced && s.ownerToWorkload[ownerKey] != "" && s.ownerToWorkload[ownerKey] != wl.Name
	if ownerKey != "" {
		if !staleDeploymentWl && !staleLWSWl && !supersededSliceWl {
			s.ownerToWorkload[ownerKey] = wl.Name
		}
		s.workloadToOwner[key] = workloadOwnerRef{kind: rawOwnerKind, name: rawOwnerName, apiVersion: rawOwnerAPIVersion, podName: rawPodOwnerName}
	}
	var memberKeys []string
	if !staleDeploymentWl && !staleLWSWl {
		for _, ref := range wl.OwnerReferences {
			if ref.Kind != "" && ref.Name != "" {
				mk := ref.Kind + "/" + wl.Namespace + "/" + ref.Name
				if !(isSliceReplaced && s.ownerToWorkload[mk] != "" && s.ownerToWorkload[mk] != wl.Name) {
					s.ownerToWorkload[mk] = wl.Name
					memberKeys = append(memberKeys, mk)
				}
			}
		}
	}
	if len(memberKeys) > 0 {
		s.workloadOwnerKeys[key] = memberKeys
	}
	s.workloadIsTAS[key] = usesTAS
	if len(podSetNames) > 0 {
		s.workloadPodSets[key] = podSetNames
	}
	if multiKueueOrigin != "" {
		s.workloadOrigin[key] = multiKueueOrigin
	}

	ownerUnsuspended := conds.isAdmitted
	var wfLinkMeta workflowLinkMeta
	if ownerKey != "" {
		if mkPre, ok := s.ownerMultiKueue[ownerKey]; ok {
			wfLinkMeta = cloneWorkflowLinkMeta(mkPre)
		}
		if wfSt, ok := s.workflowStates[ownerKey]; ok {
			wfLinkMeta = mergeWorkflowLinkMeta(wfLinkMeta, wfSt.linkMeta)
			if wfSt.workloadState != WorkloadStateAdmitted {
				ownerUnsuspended = false
			}
			if trueDurSec == nil {
				trueDurSec = extractPositiveFloatAnnotationFromPayload(wfSt.lastPayload, "kueue-optimizer.gke.io/true-execution-time-seconds")
			}
			if missingMult == nil {
				missingMult = extractPositiveFloatAnnotationFromPayload(wfSt.lastPayload, "kueue-optimizer.gke.io/missing-duration-multiplier")
			}
		}
		if hints, ok := s.ownerDurationHints[ownerKey]; ok {
			if trueDurSec == nil && hints.trueDurationSeconds != nil {
				trueDurSec = hints.trueDurationSeconds
			}
			if missingMult == nil && hints.missingDurationMultiplier != nil {
				missingMult = hints.missingDurationMultiplier
			}
		}
	}

	finishedCleanly := conds.isFinished && (conds.finishedCond.Reason == kueuev1beta2.WorkloadFinishedReasonSucceeded ||
		(ownerUnsuspended &&
			conds.finishedCond.Reason != kueuev1beta2.WorkloadFinishedReasonFailed &&
			conds.finishedCond.Reason != kueuev1beta2.WorkloadFinishedReasonOwnerNotFound &&
			conds.finishedCond.Reason != kueuev1beta2.WorkloadFinishedReasonOutOfSync &&
			conds.finishedCond.Reason != kueuev1beta2.WorkloadSliceReplaced))

	var thisWlState WorkloadState
	switch {
	case finishedCleanly:
		thisWlState = WorkloadStateAdmitted
	case conds.isPreempted || conds.isEvicted || (conds.isFinished && !finishedCleanly):
		thisWlState = WorkloadStateNotAdmitted
	case conds.isAdmitted:
		thisWlState = WorkloadStateAdmitted
	case (conds.quotaReservedCond != nil && conds.quotaReservedCond.Status == metav1.ConditionTrue) || wl.Status.Admission != nil:
		thisWlState = WorkloadStateAdmissionInProgress
	default:
		thisWlState = WorkloadStateNotAdmitted
	}
	if ownerKey != "" {
		switch rawOwnerKind {
		case "Deployment":
			if !staleDeploymentWl {
				wlMap := s.deploymentWlStates[ownerKey]
				if wlMap == nil {
					wlMap = make(map[string]WorkloadState)
					s.deploymentWlStates[ownerKey] = wlMap
				}
				wlMap[wl.Name] = thisWlState
				s.recomputeDeploymentOwnerStateLocked(ownerKey)
			}
		case "LeaderWorkerSet":
			if !staleLWSWl && !supersededSliceWl {
				wlMap := s.lwsWlStates[ownerKey]
				if wlMap == nil {
					wlMap = make(map[string]WorkloadState)
					s.lwsWlStates[ownerKey] = wlMap
				}
				wlMap[wl.Name] = thisWlState
				s.recomputeGroupOwnerStateLocked(s.lwsWlStates, ownerKey)
			}
		default:
			if !supersededSliceWl {
				s.ownerStates[ownerKey] = thisWlState
			}
		}
	}

	// Initialize workloadExecState if absent (UID replacement was already closed out above).
	st, ok := s.workloadStates[key]
	if !ok {
		st = &workloadExecState{
			recordedPartialKeys: make(map[string]bool),
		}
		s.workloadStates[key] = st
	}
	st.rawWorkloadName = wl.Name
	if rawUID != "" {
		st.rawWorkloadUID = rawUID
	}
	st.namespace = wl.Namespace
	if rawOwnerKind != "" {
		st.rawOwnerKind = rawOwnerKind
	}
	if rawOwnerName != "" {
		st.rawOwnerName = rawOwnerName
	}
	if rawOwnerAPIVersion != "" {
		st.rawOwnerAPIVersion = rawOwnerAPIVersion
	}
	if localQueueName != "" {
		st.localQueueName = localQueueName
	}
	if assignedCluster != "" {
		st.assignedClusterName = assignedCluster
	}
	if len(nominatedClusters) > 0 {
		st.nominatedClusterNames = nominatedClusters
	}
	if multiKueueOrigin != "" {
		st.multiKueueOrigin = multiKueueOrigin
	}
	if originUID != "" {
		st.rawMultiKueueOriginUID = originUID
	} else if st.rawMultiKueueOriginUID == "" && wfLinkMeta.multiKueueOriginUID != "" {
		st.rawMultiKueueOriginUID = wfLinkMeta.multiKueueOriginUID
	}
	if st.rawMultiKueueOriginUID == "" && ownerKey != "" &&
		(assignedCluster != "" || len(nominatedClusters) > 0 || wfLinkMeta.managedBy == KueueMultiKueueControllerName) {
		if wfSt, ok := s.workflowStates[ownerKey]; ok && wfSt.rawUID != "" {
			st.rawMultiKueueOriginUID = wfSt.rawUID
		} else if rawOwnerObjUID := s.ownerUIDs[ownerKey]; rawOwnerObjUID != "" {
			st.rawMultiKueueOriginUID = rawOwnerObjUID
		} else if rawOwnerKind != "PodGroup" && rawOwnerKind != "Deployment" {
			for _, ref := range wl.OwnerReferences {
				if ref.Kind == rawOwnerKind && ref.Name == rawOwnerName && ref.UID != "" {
					st.rawMultiKueueOriginUID = string(ref.UID)
					break
				}
			}
		}
	}
	if prebuiltWl != "" {
		st.rawPrebuiltWorkloadName = prebuiltWl
	} else if st.rawPrebuiltWorkloadName == "" && wfLinkMeta.prebuiltWorkloadName != "" {
		st.rawPrebuiltWorkloadName = wfLinkMeta.prebuiltWorkloadName
	}
	if len(admissionChecks) > 0 {
		st.admissionChecks = admissionChecks
	}
	if priorityClassName != "" {
		st.priorityClassName = priorityClassName
	}
	if priorityCopy != nil {
		st.priority = priorityCopy
	}
	if len(podSetAssignments) > 0 {
		st.podSetAssignments = podSetAssignments
	}
	if len(unhealthyNodes) > 0 {
		st.unhealthyNodes = unhealthyNodes
	}
	if !wl.CreationTimestamp.IsZero() {
		st.creationTime = wl.CreationTimestamp
	}
	if trueDurSec != nil {
		st.trueDurationSeconds = trueDurSec
	}
	if missingMult != nil {
		st.missingDurationMultiplier = missingMult
	}
	if wl.Status.Admission != nil && wl.Status.Admission.ClusterQueue != "" {
		st.clusterQueueName = string(wl.Status.Admission.ClusterQueue)
	}

	hasAccumulatedPast := wl.Status.AccumulatedPastExecutionTimeSeconds != nil && *wl.Status.AccumulatedPastExecutionTimeSeconds > 0
	wasEverAdmitted := conds.isAdmitted ||
		!st.currentAdmittedTime.IsZero() ||
		!st.lastAdmittedTime.IsZero() ||
		(conds.admittedCond != nil && conds.admittedCond.Status == metav1.ConditionTrue && !conds.admittedCond.LastTransitionTime.IsZero()) ||
		hasAccumulatedPast ||
		conds.isPreempted ||
		conds.evictedFromExecution ||
		conds.hadRevokedReservation

	interruptionCategory := conds.interruptionCategory
	interruptTime := conds.interruptTime
	interruptReason := conds.interruptReason
	interruptMsg := conds.interruptMsg
	isPreempted := conds.isPreempted
	finishedOverrideApplied := false
	if conds.isFinished && !finishedCleanly && wasEverAdmitted {
		overrideWithFinished := interruptionCategory == ""
		if !overrideWithFinished {
			existingTime := interruptTime
			if existingTime.IsZero() {
				existingTime = now
			}
			existingPartialKey := existingTime.Format(time.RFC3339Nano) + "/" + interruptionCategory + "/" + interruptReason
			reAdmittedAfterInterrupt := !interruptTime.IsZero() &&
				((conds.admittedCond != nil && !conds.admittedCond.LastTransitionTime.IsZero() && conds.admittedCond.LastTransitionTime.Time.After(interruptTime)) ||
					(!st.currentAdmittedTime.IsZero() && st.currentAdmittedTime.After(interruptTime)) ||
					(!st.lastAdmittedTime.IsZero() && st.lastAdmittedTime.After(interruptTime)))
			if st.recordedPartialKeys[existingPartialKey] ||
				conds.finishedCond.Reason == kueuev1beta2.WorkloadSliceReplaced ||
				reAdmittedAfterInterrupt {
				overrideWithFinished = true
			}
		}
		if overrideWithFinished {
			finishedOverrideApplied = true
			isPreempted = false
			switch conds.finishedCond.Reason {
			case kueuev1beta2.WorkloadFinishedReasonOwnerNotFound:
				interruptionCategory = InterruptionReasonDeleted
			case kueuev1beta2.WorkloadSliceReplaced:
				interruptionCategory = InterruptionReasonSliceReplaced
			default:
				interruptionCategory = InterruptionReasonFailed
			}
			interruptTime = conds.finishedCond.LastTransitionTime.Time.UTC()
			interruptReason = conds.finishedCond.Reason
			interruptMsg = conds.finishedCond.Message
		}
	}

	// 1. Check if Workload is currently Admitted.
	evictionActive := conds.isPreempted || conds.isEvicted || (conds.isFinished && !finishedCleanly)
	if conds.isAdmitted && !evictionActive && !st.recordedFull && !st.recordedTerminalFailure {
		admittedAt := conds.admittedCond.LastTransitionTime.Time.UTC()
		if admittedAt.IsZero() {
			admittedAt = now
		}
		alreadyRecorded := !st.lastRecordedAdmittedTime.IsZero() &&
			admittedAt.Equal(st.lastRecordedAdmittedTime) &&
			st.interruptionCount == st.lastRecordedAdmittedInterruptCount
		staleBeforeInterrupt := st.interruptionCount > 0 && !st.lastInterruptTime.IsZero() && admittedAt.Before(st.lastInterruptTime)
		clusterChanged := assignedCluster != "" && st.lastAdmittedCluster != "" && assignedCluster != st.lastAdmittedCluster
		alreadyConsumedByInterruption := st.interruptionCount > 0 &&
			!st.lastAdmittedTime.IsZero() &&
			admittedAt.Equal(st.lastAdmittedTime) &&
			(staleBeforeInterrupt || (!st.sawNotAdmittedSinceInterrupt && st.currentlyAdmitted && !clusterChanged))
		if !alreadyRecorded && !alreadyConsumedByInterruption {
			st.currentlyAdmitted = true
			st.currentAdmittedTime = admittedAt
			st.lastAdmittedTime = admittedAt
			st.lastRecordedAdmittedTime = admittedAt
			st.lastRecordedAdmittedInterruptCount = st.interruptionCount
			st.sawNotAdmittedSinceInterrupt = false
			st.lastAdmittedCluster = assignedCluster
			events = append(events, s.buildExecTimeEventLocked(execTimeEventParams{
				now:        now,
				eventType:  ExecutionEventAdmitted,
				wlState:    WorkloadStateAdmitted,
				st:         st,
				admittedAt: admittedAt,
				reason:     conds.admittedCond.Reason,
				message:    s.sanitizeConditionMessage(conds.admittedCond.Message),
			}))
		}
	}

	// 2. Check if Workload execution was interrupted -> record PartialExecution.
	recordedInterruption := false
	if interruptionCategory != "" && wasEverAdmitted && !finishedCleanly && !st.recordedFull && !st.recordedTerminalFailure {
		if interruptTime.IsZero() {
			interruptTime = now
		}
		admittedAt := st.currentAdmittedTime
		observedAdmittedAt := !admittedAt.IsZero()
		if !observedAdmittedAt && conds.isAdmitted && !conds.admittedCond.LastTransitionTime.IsZero() {
			cand := conds.admittedCond.LastTransitionTime.Time.UTC()
			if st.interruptionCount == 0 || !cand.Equal(st.lastAdmittedTime) {
				admittedAt = cand
				observedAdmittedAt = true
			}
		}
		if finishedOverrideApplied && st.interruptionCount > 0 && !observedAdmittedAt {
			// Workload was already evicted/interrupted and reached terminal Finished=True without
			// ever being re-admitted; latch terminal failure without emitting a phantom 0s duplicate.
			st.recordedTerminalFailure = true
			st.currentlyAdmitted = false
			st.currentAdmittedTime = time.Time{}
		} else {
			canMeasureInterruption := observedAdmittedAt || hasAccumulatedPast || conds.isFinished
			partialKey := interruptTime.Format(time.RFC3339Nano) + "/" + interruptionCategory + "/" + interruptReason
			if !st.recordedPartialKeys[partialKey] {
				st.recordedPartialKeys[partialKey] = true
				recordedInterruption = true
				if canMeasureInterruption {
					st.interruptionCount++
					st.lastInterruptTime = interruptTime
					if isPreempted {
						st.preemptionCount++
					}
					if finishedOverrideApplied {
						st.recordedTerminalFailure = true
					}
					if observedAdmittedAt && st.currentAdmittedTime.IsZero() {
						st.lastAdmittedTime = admittedAt
					}
					if !observedAdmittedAt {
						if st.interruptionCount == 1 {
							if hasAccumulatedPast {
								admittedAt = interruptTime.Add(-time.Duration(*wl.Status.AccumulatedPastExecutionTimeSeconds) * time.Second)
							} else if conds.admittedCond != nil && conds.admittedCond.Status == metav1.ConditionTrue && !conds.admittedCond.LastTransitionTime.IsZero() && !conds.admittedCond.LastTransitionTime.Time.After(interruptTime) {
								admittedAt = conds.admittedCond.LastTransitionTime.Time.UTC()
							} else if conds.isFinished && !wl.CreationTimestamp.IsZero() && !wl.CreationTimestamp.Time.After(interruptTime) {
								admittedAt = wl.CreationTimestamp.Time.UTC()
							} else {
								admittedAt = interruptTime
							}
						} else {
							admittedAt = interruptTime
						}
					}

					durSec := interruptTime.Sub(admittedAt).Seconds()
					if durSec < 0 {
						durSec = 0
					}
					if durSec == 0 && !observedAdmittedAt && st.interruptionCount == 1 && hasAccumulatedPast {
						durSec = float64(*wl.Status.AccumulatedPastExecutionTimeSeconds)
					}
					durStr := time.Duration(durSec * float64(time.Second)).Round(time.Millisecond).String()
					endMetaTime := metav1.NewTime(interruptTime)

					st.currentlyAdmitted = conds.isAdmitted
					st.currentAdmittedTime = time.Time{}

					events = append(events, s.buildExecTimeEventLocked(execTimeEventParams{
						now:             now,
						eventType:       ExecutionEventPartial,
						wlState:         WorkloadStateNotAdmitted,
						execType:        "Partial",
						st:              st,
						admittedAt:      admittedAt,
						endTime:         &endMetaTime,
						durSec:          &durSec,
						durStr:          durStr,
						preempted:       isPreempted,
						interruptReason: interruptionCategory,
						reason:          interruptReason,
						message:         s.sanitizeConditionMessage(interruptMsg),
					}))
				} else {
					st.currentlyAdmitted = conds.isAdmitted
					st.currentAdmittedTime = time.Time{}
				}
			}
		}
	}

	// 3. Check if Workload Finished cleanly -> record FullExecution.
	if conds.isFinished && finishedCleanly && !st.recordedFull {
		finishedAt := conds.finishedCond.LastTransitionTime.Time.UTC()
		if finishedAt.IsZero() {
			finishedAt = now
		}
		admittedAt := st.currentAdmittedTime
		if admittedAt.IsZero() {
			admittedAt = st.lastAdmittedTime
		}
		if admittedAt.IsZero() {
			if conds.admittedCond != nil && !conds.admittedCond.LastTransitionTime.IsZero() {
				admittedAt = conds.admittedCond.LastTransitionTime.Time.UTC()
			} else if !wl.CreationTimestamp.IsZero() {
				admittedAt = wl.CreationTimestamp.Time.UTC()
			} else {
				admittedAt = finishedAt
			}
		}
		if st.lastRecordedAdmittedTime.IsZero() {
			st.lastAdmittedTime = admittedAt
			st.lastRecordedAdmittedTime = admittedAt
			st.lastRecordedAdmittedInterruptCount = st.interruptionCount
			events = append(events, s.buildExecTimeEventLocked(execTimeEventParams{
				now:        now,
				eventType:  ExecutionEventAdmitted,
				wlState:    WorkloadStateAdmitted,
				st:         st,
				admittedAt: admittedAt,
				reason:     "Admitted",
			}))
		}

		durSec := finishedAt.Sub(admittedAt).Seconds()
		if durSec < 0 {
			durSec = 0
		}
		durStr := time.Duration(durSec * float64(time.Second)).Round(time.Millisecond).String()
		endMetaTime := metav1.NewTime(finishedAt)

		st.recordedFull = true
		st.currentlyAdmitted = conds.isAdmitted

		events = append(events, s.buildExecTimeEventLocked(execTimeEventParams{
			now:        now,
			eventType:  ExecutionEventFull,
			wlState:    WorkloadStateAdmitted,
			execType:   "Full",
			st:         st,
			admittedAt: admittedAt,
			endTime:    &endMetaTime,
			durSec:     &durSec,
			durStr:     durStr,
			reason:     conds.finishedCond.Reason,
			message:    s.sanitizeConditionMessage(conds.finishedCond.Message),
		}))
	}

	if !conds.isAdmitted && !st.recordedFull {
		st.currentlyAdmitted = false
		st.currentAdmittedTime = time.Time{}
		if st.interruptionCount > 0 {
			st.sawNotAdmittedSinceInterrupt = true
		}
	}

	// Clear stale assignedClusterName after eviction is recorded and Kueue has cleared
	// Status.ClusterName (covering both immediate eviction and graceful eviction where
	// ClusterName clears in a follow-up event after Evicted=True).
	clearedAssignedCluster := false
	if assignedCluster == "" && !st.recordedFull && (recordedInterruption || evictionActive || !conds.isAdmitted) {
		if st.assignedClusterName != "" {
			st.assignedClusterName = ""
			clearedAssignedCluster = true
		}
		if len(nominatedClusters) == 0 {
			// Kueue withdrew NominatedClusterNames: drop the stale copy kept from an earlier event.
			st.nominatedClusterNames = nil
		}
	}

	if ownerKey != "" {
		mkOwner := s.ownerMultiKueue[ownerKey]
		mkOwner.workloadName = st.rawWorkloadName
		if assignedCluster != "" {
			mkOwner.assignedClusterName = assignedCluster
			mkOwner.assignedClusterCleared = false
		} else if clearedAssignedCluster || (assignedCluster == "" && !conds.isAdmitted && !st.recordedFull && (len(nominatedClusters) > 0 || mkOwner.assignedClusterName != "")) {
			mkOwner.assignedClusterName = ""
			mkOwner.assignedClusterCleared = true
		} else if st.assignedClusterName != "" {
			mkOwner.assignedClusterName = st.assignedClusterName
			mkOwner.assignedClusterCleared = false
		}
		if len(nominatedClusters) > 0 {
			mkOwner.nominatedClusterNames = slices.Clone(nominatedClusters)
		} else if mkOwner.assignedClusterCleared {
			mkOwner.nominatedClusterNames = nil
		} else if len(st.nominatedClusterNames) > 0 {
			mkOwner.nominatedClusterNames = slices.Clone(st.nominatedClusterNames)
		}
		if st.multiKueueOrigin != "" {
			mkOwner.multiKueueOrigin = st.multiKueueOrigin
		}
		if st.rawMultiKueueOriginUID != "" {
			mkOwner.multiKueueOriginUID = st.rawMultiKueueOriginUID
		}
		if st.rawPrebuiltWorkloadName != "" {
			mkOwner.prebuiltWorkloadName = st.rawPrebuiltWorkloadName
		}
		s.ownerMultiKueue[ownerKey] = mkOwner

		// Emit proactive workflow Update for LWS / MultiKueue standalone Pod / PodGroup
		// whose parent object skips status sync on management clusters.
		wfUpdates = s.emitSyntheticWorkflowUpdatesLocked(ownerKey, rawOwnerKind, rawOwnerName, wl.Namespace, now)
	}

	if len(events) > 0 {
		execSeq = s.allocExecTimeSeqLocked()
		hasExecSeq = true
	}
	if len(wfUpdates) > 0 {
		wfSeq = s.allocWorkflowSeqLocked()
		hasWfSeq = true
	}
	s.mu.Unlock()

	if hasExecSeq {
		s.commitExecTimeEvents(execSeq, "Workload execution event", events)
	}
	if hasWfSeq {
		s.commitWorkflowEvents(wfSeq, "synthetic workflow Update event", wfUpdates)
	}
}

// sanitizeConditionMessage redacts free-form Kubernetes/Kueue condition messages completely
// when --hash-names is enabled and scrubs URLs, IPv4 addresses, and tokens even when disabled.
func (s *Scraper) sanitizeConditionMessage(msg string) string {
	return scrubConditionMessage(msg, s.hasher)
}

// parsePositiveFloat parses a positive, finite float with an optional trailing "s"; it returns nil otherwise.
func parsePositiveFloat(raw string) *float64 {
	raw = strings.TrimSuffix(strings.TrimSpace(raw), "s")
	v, err := strconv.ParseFloat(raw, 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) || v <= 0 {
		return nil
	}
	return &v
}

func parsePositiveFloatAnnotation(ann map[string]string, key string) *float64 {
	if len(ann) == 0 {
		return nil
	}
	return parsePositiveFloat(ann[key])
}

func extractPositiveFloatAnnotationFromPayload(payload any, key string) *float64 {
	m, ok := payload.(map[string]any)
	if !ok {
		return nil
	}
	meta, ok := m["metadata"].(map[string]any)
	if !ok {
		return nil
	}
	ann, ok := meta["annotations"].(map[string]any)
	if !ok {
		return nil
	}
	val, ok := ann[key]
	if !ok || val == nil {
		return nil
	}
	strVal, ok := val.(string)
	if !ok {
		return nil
	}
	return parsePositiveFloat(strVal)
}

// flushInFlightWorkloadsAsPartial emits PartialExecution (interruptionReason="ScrapeEnded")
// for any Workload that was Admitted and still running when scraping terminated, so downstream
// replay knows the observed elapsed duration up to scrape cutoff and can scale/override it.
func (s *Scraper) flushInFlightWorkloadsAsPartial(shutdownTime time.Time) {
	if s.execTimeLog == nil {
		return
	}
	now := shutdownTime.UTC()
	var (
		events []ExecutionTimeEvent
		seq    uint64
		hasSeq bool
	)

	s.mu.Lock()
	keys := make([]string, 0, len(s.workloadStates))
	for k := range s.workloadStates {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	for _, k := range keys {
		st := s.workloadStates[k]
		if st == nil || st.recordedFull || st.recordedTerminalFailure || !st.currentlyAdmitted || st.currentAdmittedTime.IsZero() {
			continue
		}
		partialKey := "ScrapeEnded/" + st.currentAdmittedTime.Format(time.RFC3339Nano)
		if st.recordedPartialKeys[partialKey] {
			continue
		}
		st.recordedPartialKeys[partialKey] = true
		st.interruptionCount++

		if ref, ok := s.workloadToOwner[k]; ok && ref.kind != "" && ref.name != "" {
			ownerKey := ref.kind + "/" + st.namespace + "/" + ref.name
			if wfSt, ok := s.workflowStates[ownerKey]; ok {
				if st.trueDurationSeconds == nil {
					st.trueDurationSeconds = extractPositiveFloatAnnotationFromPayload(wfSt.lastPayload, "kueue-optimizer.gke.io/true-execution-time-seconds")
				}
				if st.missingDurationMultiplier == nil {
					st.missingDurationMultiplier = extractPositiveFloatAnnotationFromPayload(wfSt.lastPayload, "kueue-optimizer.gke.io/missing-duration-multiplier")
				}
			}
		}

		durSec := now.Sub(st.currentAdmittedTime).Seconds()
		if durSec < 0 {
			durSec = 0
		}
		durStr := time.Duration(durSec * float64(time.Second)).Round(time.Millisecond).String()
		endMeta := metav1.NewTime(now)

		events = append(events, s.buildExecTimeEventLocked(execTimeEventParams{
			now:             now,
			eventType:       ExecutionEventPartial,
			wlState:         WorkloadStateAdmitted,
			execType:        "Partial",
			st:              st,
			admittedAt:      st.currentAdmittedTime,
			endTime:         &endMeta,
			durSec:          &durSec,
			durStr:          durStr,
			preempted:       false,
			interruptReason: InterruptionReasonScrapeEnded,
			reason:          InterruptionReasonScrapeEnded,
			message:         "Workload was still admitted and executing when cluster-scraper stopped",
		}))
	}
	if len(events) > 0 {
		seq = s.allocExecTimeSeqLocked()
		hasSeq = true
	}
	s.mu.Unlock()

	if hasSeq {
		s.commitExecTimeEvents(seq, "ScrapeEnded partial execution event", events)
	}
}

func compareMetaOrder(a, b metav1.Object) bool {
	ta := a.GetCreationTimestamp().Time
	tb := b.GetCreationTimestamp().Time
	if !ta.Equal(tb) {
		return ta.Before(tb)
	}
	if a.GetNamespace() != b.GetNamespace() {
		return a.GetNamespace() < b.GetNamespace()
	}
	return a.GetName() < b.GetName()
}

func (s *Scraper) emitInitialWorkloads(items []kueuev1beta2.Workload, now time.Time) {
	for i := range items {
		wl := &items[i]
		if apimeta.IsStatusConditionTrue(wl.Status.Conditions, kueuev1beta2.WorkloadFinished) {
			key := wl.Namespace + "/" + wl.Name
			s.mu.Lock()
			s.preFinishedWorkloads[key] = string(wl.UID)
			s.mu.Unlock()
			continue
		}
		s.handleWorkloadWatchEventAt(watch.Added, wl, now)
	}
}

func (s *Scraper) syncInitialWorkloads(ctx context.Context, now time.Time) string {
	if s.kueueClient == nil || ctx.Err() != nil {
		return ""
	}
	list, err := s.kueueClient.KueueV1beta2().Workloads("").List(ctx, metav1.ListOptions{})
	if err != nil {
		if !apierrors.IsNotFound(err) {
			log.Printf("WARN failed to list Kueue Workloads at startup: %v", err)
		}
		return ""
	}
	sort.Slice(list.Items, func(i, j int) bool {
		return compareMetaOrder(&list.Items[i], &list.Items[j])
	})
	s.emitInitialWorkloads(list.Items, now)
	return listRVOrZero(list.ResourceVersion)
}

func watchOptionsFromSentinel(rv string) metav1.ListOptions {
	if rv == "" || rv == "0" {
		return metav1.ListOptions{AllowWatchBookmarks: true}
	}
	return metav1.ListOptions{
		ResourceVersion:     rv,
		AllowWatchBookmarks: true,
	}
}

func isWatchExpiredError(err error) bool {
	return apierrors.IsResourceExpired(err) || apierrors.IsGone(err)
}

func extractWatchRVAndExpired(ev watch.Event) (string, bool, error) {
	if ev.Type == watch.Error {
		if ev.Object != nil {
			if statusErr := apierrors.FromObject(ev.Object); statusErr != nil {
				if isWatchExpiredError(statusErr) {
					return "", true, statusErr
				}
				return "", false, statusErr
			}
		}
		return "", false, fmt.Errorf("watch error event without status payload")
	}
	if metaObj, ok := ev.Object.(metav1.Object); ok && metaObj != nil {
		return metaObj.GetResourceVersion(), false, nil
	}
	return "", false, nil
}

type watchLoopConfig struct {
	name            string
	initialRV       string
	retryBackoff    time.Duration
	notFoundBackoff time.Duration
	logMissingCRD   string
	silentWatchErr  bool
	onReady         func()
	onUnavailable   func(action string, err error)
	onAvailable     func()
	onWatchState    func(active bool)
	relist          func(ctx context.Context) (string, error)
	watch           func(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error)
	handleEvent     func(ev watch.Event)
	sleep           func(ctx context.Context, d time.Duration)
}

type watchConsumeResult struct {
	nextRV   string
	expired  bool
	watchErr error
	events   int
	elapsed  time.Duration
}

func watchBackoffWithJitter(base time.Duration, attempt int) time.Duration {
	if base <= 0 {
		base = 2 * time.Second
	}
	if attempt < 1 {
		attempt = 1
	}
	shift := min(attempt-1, 4)
	d := base << shift
	if d <= 0 || d > maxWatchBackoff {
		d = maxWatchBackoff
	}
	if base > maxWatchBackoff {
		d = base
	}
	jitterFactor := 0.8 + rand.Float64()*0.4
	jittered := time.Duration(float64(d) * jitterFactor)
	if jittered <= 0 {
		return base
	}
	return jittered
}

func consumeWatch(ctx context.Context, w watch.Interface, currentRV string, handleEvent func(watch.Event)) watchConsumeResult {
	defer w.Stop()
	started := time.Now()
	rv := currentRV
	var events int
	for {
		select {
		case <-ctx.Done():
			return watchConsumeResult{nextRV: rv, events: events, elapsed: time.Since(started)}
		case ev, ok := <-w.ResultChan():
			if !ok {
				return watchConsumeResult{nextRV: rv, events: events, elapsed: time.Since(started)}
			}
			evRV, isExp, evErr := extractWatchRVAndExpired(ev)
			if isExp {
				return watchConsumeResult{expired: true, watchErr: evErr, events: events, elapsed: time.Since(started)}
			}
			if evErr != nil {
				return watchConsumeResult{nextRV: rv, watchErr: evErr, events: events, elapsed: time.Since(started)}
			}
			if evRV != "" {
				rv = evRV
			}
			events++
			if ev.Type == watch.Bookmark {
				continue
			}
			handleEvent(ev)
		}
	}
}

func runWatchLoop(ctx context.Context, cfg watchLoopConfig) {
	retryBackoff := cfg.retryBackoff
	if retryBackoff <= 0 {
		retryBackoff = 2 * time.Second
	}
	sleepFn := cfg.sleep
	if sleepFn == nil {
		sleepFn = sleepContext
	}
	signalReady := func() {
		if cfg.onReady != nil {
			cfg.onReady()
		}
	}
	loggedMissingCRD := false
	rv := cfg.initialRV
	consecutiveFailures := 0
	consecutiveFast410s := 0

	for {
		if ctx.Err() != nil {
			return
		}
		if rv == "" {
			nextRV, err := cfg.relist(ctx)
			if err != nil {
				signalReady()
				if ctx.Err() != nil {
					return
				}
				if apierrors.IsNotFound(err) || apierrors.IsForbidden(err) {
					if cfg.onUnavailable != nil {
						cfg.onUnavailable("listing", err)
					} else if apierrors.IsNotFound(err) && cfg.logMissingCRD != "" && !loggedMissingCRD {
						log.Printf("INFO CRD for %s (%s) is not installed on cluster; will retry periodically", cfg.name, cfg.logMissingCRD)
						loggedMissingCRD = true
					}
					backoff := cfg.notFoundBackoff
					if backoff <= 0 {
						backoff = retryBackoff
					}
					sleepFn(ctx, backoff)
					continue
				}
				log.Printf("WARN failed to list %s: %v", cfg.name, err)
				consecutiveFailures++
				sleepFn(ctx, watchBackoffWithJitter(retryBackoff, consecutiveFailures))
				continue
			}
			if cfg.onAvailable != nil {
				cfg.onAvailable()
			}
			if nextRV == "" {
				signalReady()
				if ctx.Err() != nil {
					return
				}
				consecutiveFailures++
				sleepFn(ctx, watchBackoffWithJitter(retryBackoff, consecutiveFailures))
				continue
			}
			loggedMissingCRD = false
			rv = nextRV
		}

		watchOpts := watchOptionsFromSentinel(rv)
		w, err := cfg.watch(ctx, watchOpts)
		if err != nil {
			signalReady()
			if ctx.Err() != nil {
				return
			}
			if isWatchExpiredError(err) {
				rv = ""
				consecutiveFast410s++
				if consecutiveFast410s >= 2 {
					sleepFn(ctx, watchBackoffWithJitter(retryBackoff, consecutiveFast410s-1))
				}
				continue
			}
			if apierrors.IsNotFound(err) || apierrors.IsForbidden(err) {
				if cfg.onUnavailable != nil {
					cfg.onUnavailable("watching", err)
				}
				backoff := cfg.notFoundBackoff
				if backoff <= 0 {
					backoff = retryBackoff
				}
				sleepFn(ctx, backoff)
				continue
			}
			if !cfg.silentWatchErr {
				log.Printf("WARN failed to watch %s: %v", cfg.name, err)
			}
			consecutiveFast410s = 0
			consecutiveFailures++
			sleepFn(ctx, watchBackoffWithJitter(retryBackoff, consecutiveFailures))
			continue
		}
		if cfg.onAvailable != nil {
			cfg.onAvailable()
		}
		if cfg.onWatchState != nil {
			cfg.onWatchState(true)
		}
		signalReady()

		res := consumeWatch(ctx, w, rv, cfg.handleEvent)
		if ctx.Err() != nil {
			return
		}
		if cfg.onWatchState != nil {
			cfg.onWatchState(false)
		}
		if res.expired {
			rv = ""
			if res.events == 0 && res.elapsed < time.Second {
				consecutiveFast410s++
				if consecutiveFast410s >= 2 {
					sleepFn(ctx, watchBackoffWithJitter(retryBackoff, consecutiveFast410s-1))
				}
			} else {
				consecutiveFast410s = 0
				consecutiveFailures = 0
			}
			continue
		}
		rv = res.nextRV
		if res.watchErr != nil {
			if apierrors.IsNotFound(res.watchErr) || apierrors.IsForbidden(res.watchErr) {
				if cfg.onUnavailable != nil {
					cfg.onUnavailable("watching", res.watchErr)
				}
				backoff := cfg.notFoundBackoff
				if backoff <= 0 {
					backoff = retryBackoff
				}
				sleepFn(ctx, backoff)
				continue
			}
			if !cfg.silentWatchErr {
				log.Printf("WARN watch %s received error: %v", cfg.name, res.watchErr)
			}
			consecutiveFast410s = 0
			consecutiveFailures++
			sleepFn(ctx, watchBackoffWithJitter(retryBackoff, consecutiveFailures))
			continue
		}
		if res.events == 0 && res.elapsed < time.Second {
			consecutiveFast410s = 0
			consecutiveFailures++
			sleepFn(ctx, watchBackoffWithJitter(retryBackoff, consecutiveFailures))
			continue
		}
		consecutiveFast410s = 0
		consecutiveFailures = 0
	}
}

func (s *Scraper) isPreT0Object(obj metav1.Object) bool {
	t0 := s.getStartupTime()
	if t0.IsZero() || obj == nil {
		return false
	}
	ct := obj.GetCreationTimestamp().Time
	// Kubernetes CreationTimestamp has 1-second resolution (RFC3339), so truncate t0
	// to seconds to avoid misclassifying workflows created in the first sub-second after t0.
	return !ct.IsZero() && ct.Before(t0.Truncate(time.Second))
}

func (s *Scraper) reconcileWorkflowDeletionsOnRelist(kind string, presentRawKeys map[string]bool, now time.Time) {
	var (
		deletedEvents []WorkflowEvent
		seq           uint64
		hasSeq        bool
	)
	s.mu.Lock()
	var keys []string
	for k, st := range s.workflowStates {
		if st.kind == kind && !presentRawKeys[k] {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	for _, k := range keys {
		st := s.workflowStates[k]
		delete(s.workflowStates, k)
		rawName := st.rawName
		if rawName == "" {
			if parts := strings.SplitN(k, "/", 3); len(parts) == 3 {
				rawName = parts[2]
			} else {
				rawName = st.name
			}
		}
		delete(s.ownerUIDs, k)
		if st.kind == "Pod" && st.podGroupName != "" {
			remaining := s.removePodGroupMemberLocked(st.namespace, st.podGroupName, rawName)
			if remaining == 0 {
				pgKey := "PodGroup/" + st.namespace + "/" + st.podGroupName
				delete(s.ownerMultiKueue, pgKey)
				delete(s.ownerDurationHints, pgKey)
				delete(s.ownerStates, pgKey)
				delete(s.ownerToWorkload, pgKey)
				if st.linkMeta.prebuiltWorkloadName != "" {
					delete(s.prebuiltWorkloadToOwner, st.namespace+"/"+st.linkMeta.prebuiltWorkloadName)
				}
			}
		} else {
			delete(s.ownerMultiKueue, k)
			delete(s.ownerDurationHints, k)
			if st.linkMeta.prebuiltWorkloadName != "" {
				delete(s.prebuiltWorkloadToOwner, st.namespace+"/"+st.linkMeta.prebuiltWorkloadName)
			}
		}
		switch st.kind {
		case "Deployment":
			s.clearDeploymentOwnershipLocked(k, st.namespace, rawName, "")
		case "Job":
			delete(s.jobToJobSet, st.namespace+"/"+rawName)
			delete(s.ownerToWorkload, k)
			delete(s.ownerStates, k)
		case "JobSet":
			delete(s.jobSetQueues, st.namespace+"/"+rawName)
			delete(s.ownerToWorkload, k)
			delete(s.ownerStates, k)
		case "RayCluster":
			delete(s.rayClusterToRayJob, st.namespace+"/"+rawName)
			delete(s.ownerToWorkload, k)
			delete(s.ownerStates, k)
		case "RayJob":
			delete(s.ownerToWorkload, k)
			delete(s.ownerStates, k)
		case "Pod":
			delete(s.ownerToWorkload, k)
			delete(s.ownerStates, k)
		case "LeaderWorkerSet":
			s.clearLWSOwnershipLocked(k, st.namespace, rawName, "")
		}

		wlState := st.workloadState
		if wlState == "" {
			wlState = WorkloadStateNotAdmitted
		}
		wfPayload := s.buildWorkflowPayload(st.kind, st.name, st.namespace, st.creationTime, st.localQueueName, st.lastPayload, st.linkMeta, st.deployEventMeta(), nil)
		deletedEvents = append(deletedEvents, WorkflowEvent{
			Timestamp:     now,
			EventType:     EventDeleted,
			ClusterName:   s.cfg.ClusterName,
			WorkloadState: wlState,
			Payload:       wfPayload,
		})
	}
	if len(deletedEvents) > 0 {
		seq = s.allocWorkflowSeqLocked()
		hasSeq = true
	}
	s.mu.Unlock()

	if hasSeq {
		s.commitWorkflowEvents(seq, "reconciled "+kind+" deletion event", deletedEvents)
	}
}

func (s *Scraper) reconcileWorkloadDeletionsOnRelist(presentRawKeys map[string]bool, now time.Time) {
	var (
		partialEvents []ExecutionTimeEvent
		seq           uint64
		hasSeq        bool
	)
	s.mu.Lock()
	var missing []string
	for k := range s.workloadStates {
		if !presentRawKeys[k] {
			missing = append(missing, k)
		}
	}
	sort.Strings(missing)
	for _, k := range missing {
		if delEv := s.handleDeletedWorkloadKeyLocked(k, nil, now); delEv != nil {
			partialEvents = append(partialEvents, *delEv)
		}
	}
	for k := range s.preFinishedWorkloads {
		if !presentRawKeys[k] {
			delete(s.preFinishedWorkloads, k)
		}
	}
	if len(partialEvents) > 0 {
		seq = s.allocExecTimeSeqLocked()
		hasSeq = true
	}
	s.mu.Unlock()

	if hasSeq {
		s.commitExecTimeEvents(seq, "reconciled deleted workload PartialExecution event", partialEvents)
	}
}

func (s *Scraper) reconcileReplicaSetDeletionsOnRelist(presentRS map[string]bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	staleKeys := make(map[string]struct{})
	for rsKey := range s.replicaSetToDeployment {
		if !presentRS[rsKey] {
			staleKeys[rsKey] = struct{}{}
		}
	}
	for rsKey := range s.nonDeploymentReplicaSets {
		if !presentRS[rsKey] {
			staleKeys[rsKey] = struct{}{}
		}
	}
	for ns, rsSet := range s.replicaSetsByNS {
		for rsName := range rsSet {
			rsKey := ns + "/" + rsName
			if !presentRS[rsKey] {
				staleKeys[rsKey] = struct{}{}
			}
		}
	}
	for rsKey := range staleKeys {
		ns, rsName, _ := strings.Cut(rsKey, "/")
		s.deleteReplicaSetLocked(rsKey, ns, rsName)
	}
}

func (s *Scraper) runWatchLoop(
	ctx context.Context,
	kind string,
	initialRV string,
	onReady func(),
	relistFn func(context.Context) (string, error),
	watchFn func(context.Context, metav1.ListOptions) (watch.Interface, error),
	handleObj func(watch.EventType, runtime.Object),
) {
	defer s.setWatchActive(kind, false)
	runWatchLoop(ctx, watchLoopConfig{
		name:            kind,
		initialRV:       initialRV,
		retryBackoff:    watchInitialBackoff,
		notFoundBackoff: watchUnavailableBackoff,
		onReady:         onReady,
		onUnavailable: func(action string, err error) {
			s.logUnavailableOnce(kind, action, err)
		},
		onAvailable: func() {
			s.clearUnavailable(kind)
		},
		onWatchState: func(active bool) {
			s.setWatchActive(kind, active)
		},
		relist: relistFn,
		watch:  watchFn,
		handleEvent: func(ev watch.Event) {
			handleObj(ev.Type, ev.Object)
		},
	})
}

func (s *Scraper) watchNodesLoop(ctx context.Context, initialRV string, onReady func()) {
	if s.kubeClient == nil {
		return
	}
	s.runWatchLoop(
		ctx,
		"Node",
		initialRV,
		onReady,
		func(ctx context.Context) (string, error) { return s.scrapeNodes(ctx, time.Now().UTC()) },
		s.kubeClient.CoreV1().Nodes().Watch,
		func(et watch.EventType, obj runtime.Object) {
			if node, ok := obj.(*corev1.Node); ok {
				s.handleNodeWatchEventAt(et, node, time.Now().UTC())
			}
		},
	)
}

func (s *Scraper) watchNamespacesLoop(ctx context.Context, initialRV string, onReady func()) {
	if s.kubeClient == nil {
		return
	}
	s.runWatchLoop(
		ctx,
		"Namespace",
		initialRV,
		onReady,
		func(ctx context.Context) (string, error) { return s.scrapeNamespaces(ctx, time.Now().UTC()) },
		s.kubeClient.CoreV1().Namespaces().Watch,
		func(et watch.EventType, obj runtime.Object) {
			if ns, ok := obj.(*corev1.Namespace); ok {
				s.handleNamespaceWatchEventAt(et, ns, time.Now().UTC())
			}
		},
	)
}

// shouldWarnListErr reports whether a failed List call deserves a WARN log line. A cancelled context
// (shutdown), 404 (resource or CRD not installed) and 403 (RBAC) are expected and stay quiet.
func shouldWarnListErr(ctx context.Context, err error) bool {
	return ctx.Err() == nil && !apierrors.IsNotFound(err) && !apierrors.IsForbidden(err)
}

func listAndSort[T any, PT ptrMetaObj[T]](
	ctx context.Context,
	listLabel string,
	listFn func(context.Context) ([]T, string, error),
) ([]T, string, error) {
	items, rv, err := listFn(ctx)
	if err != nil {
		if shouldWarnListErr(ctx, err) {
			log.Printf("WARN failed to list %s: %v", listLabel, err)
		}
		return nil, "", err
	}
	sort.Slice(items, func(i, j int) bool {
		return compareMetaOrder(PT(&items[i]), PT(&items[j]))
	})
	return items, rv, nil
}

type workflowWatchSpec[T any, PT ptrMetaObj[T]] struct {
	kind          string
	listLabel     string
	list          func(context.Context) ([]T, string, error)
	watch         func(context.Context, metav1.ListOptions) (watch.Interface, error)
	presentKey    func(PT) string
	handleEvent   func(et watch.EventType, obj PT, now time.Time, isInitialSync bool)
	reconcileDels func(present map[string]bool, now time.Time)
}

func watchWorkflowResourceLoop[T any, PT ptrMetaObj[T]](
	s *Scraper,
	ctx context.Context,
	initialRV string,
	onReady func(),
	spec workflowWatchSpec[T, PT],
) {
	listLabel := spec.listLabel
	if listLabel == "" {
		listLabel = spec.kind
	}
	presentKey := spec.presentKey
	if presentKey == nil {
		presentKey = func(obj PT) string {
			return spec.kind + "/" + obj.GetNamespace() + "/" + obj.GetName()
		}
	}
	reconcileDels := spec.reconcileDels
	if reconcileDels == nil {
		reconcileDels = func(present map[string]bool, now time.Time) {
			s.reconcileWorkflowDeletionsOnRelist(spec.kind, present, now)
		}
	}
	s.runWatchLoop(
		ctx,
		spec.kind,
		initialRV,
		onReady,
		func(ctx context.Context) (string, error) {
			relistNow := time.Now().UTC()
			items, rv, err := listAndSort[T, PT](ctx, listLabel, spec.list)
			if err != nil {
				return "", err
			}
			present := make(map[string]bool, len(items))
			for i := range items {
				obj := PT(&items[i])
				if !s.namespaceInScope(obj.GetNamespace()) {
					continue
				}
				present[presentKey(obj)] = true
				spec.handleEvent(watch.Added, obj, relistNow, s.isPreT0Object(obj))
			}
			reconcileDels(present, relistNow)
			return listRVOrZero(rv), nil
		},
		spec.watch,
		func(et watch.EventType, rawObj runtime.Object) {
			if obj, ok := rawObj.(PT); ok && (*T)(obj) != nil {
				if !s.namespaceInScope(obj.GetNamespace()) {
					return
				}
				spec.handleEvent(et, obj, time.Now().UTC(), false)
			}
		},
	)
}

func (s *Scraper) relistPodsAt(ctx context.Context, relistNow time.Time) (string, error) {
	listStartedAt := relistNow
	items, rv, err := listAndSort[corev1.Pod, *corev1.Pod](ctx, "Pods for watch relist", func(ctx context.Context) ([]corev1.Pod, string, error) {
		list, err := s.kubeClient.CoreV1().Pods("").List(ctx, metav1.ListOptions{})
		if err != nil {
			return nil, "", err
		}
		return list.Items, list.ResourceVersion, nil
	})
	if err != nil {
		return "", err
	}
	listRV := parseResourceVersion(rv)
	presentPods := make(map[string]bool, len(items))
	for i := range items {
		pod := &items[i]
		if !s.namespaceInScope(pod.Namespace) {
			continue
		}
		if !hasParentWorkflowOwner(pod) {
			presentPods["Pod/"+pod.Namespace+"/"+pod.Name] = true
		}
		s.handleStandalonePodWorkflowEventAt(watch.Added, pod, relistNow, s.isPreT0Object(pod))
	}
	s.reconcileWorkflowDeletionsOnRelist("Pod", presentPods, relistNow)
	if items == nil {
		items = []corev1.Pod{}
	}
	s.scrapeScheduledAndRunningPodsWithSnapshot(ctx, relistNow, listStartedAt, listRV, items)
	return listRVOrZero(rv), nil
}

func (s *Scraper) watchPodsLoop(ctx context.Context, initialRV string, onReady func()) {
	if s.kubeClient == nil {
		return
	}
	s.runWatchLoop(
		ctx,
		"Pod",
		initialRV,
		onReady,
		func(ctx context.Context) (string, error) {
			return s.relistPodsAt(ctx, time.Now().UTC())
		},
		s.kubeClient.CoreV1().Pods("").Watch,
		func(et watch.EventType, obj runtime.Object) {
			if pod, ok := obj.(*corev1.Pod); ok {
				s.handlePodWatchEventAt(et, pod, time.Now().UTC(), false)
			}
		},
	)
}

func (s *Scraper) watchJobsLoop(ctx context.Context, initialRV string, onReady func()) {
	if s.kubeClient == nil {
		return
	}
	jobs := s.kubeClient.BatchV1().Jobs("")
	watchWorkflowResourceLoop(s, ctx, initialRV, onReady, workflowWatchSpec[batchv1.Job, *batchv1.Job]{
		kind:      "Job",
		listLabel: "Jobs",
		list: func(ctx context.Context) ([]batchv1.Job, string, error) {
			l, err := jobs.List(ctx, metav1.ListOptions{})
			if err != nil {
				return nil, "", err
			}
			return l.Items, l.ResourceVersion, nil
		},
		watch:       jobs.Watch,
		handleEvent: s.handleJobWatchEventAt,
	})
}

func (s *Scraper) watchDeploymentsLoop(ctx context.Context, initialRV string, onReady func()) {
	if s.kubeClient == nil {
		return
	}
	deploys := s.kubeClient.AppsV1().Deployments("")
	watchWorkflowResourceLoop(s, ctx, initialRV, onReady, workflowWatchSpec[appsv1.Deployment, *appsv1.Deployment]{
		kind:      "Deployment",
		listLabel: "Deployments",
		list: func(ctx context.Context) ([]appsv1.Deployment, string, error) {
			l, err := deploys.List(ctx, metav1.ListOptions{})
			if err != nil {
				return nil, "", err
			}
			return l.Items, l.ResourceVersion, nil
		},
		watch: deploys.Watch,
		handleEvent: func(et watch.EventType, d *appsv1.Deployment, now time.Time, _ bool) {
			s.handleDeploymentWatchEventAt(et, d, now)
		},
	})
}

func (s *Scraper) watchReplicaSetsLoop(ctx context.Context, initialRV string, onReady func()) {
	if s.kubeClient == nil {
		return
	}
	rss := s.kubeClient.AppsV1().ReplicaSets("")
	watchWorkflowResourceLoop(s, ctx, initialRV, onReady, workflowWatchSpec[appsv1.ReplicaSet, *appsv1.ReplicaSet]{
		kind:      "ReplicaSet",
		listLabel: "ReplicaSets",
		list: func(ctx context.Context) ([]appsv1.ReplicaSet, string, error) {
			l, err := rss.List(ctx, metav1.ListOptions{})
			if err != nil {
				return nil, "", err
			}
			return l.Items, l.ResourceVersion, nil
		},
		watch: rss.Watch,
		presentKey: func(rs *appsv1.ReplicaSet) string {
			return rs.Namespace + "/" + rs.Name
		},
		handleEvent: func(et watch.EventType, rs *appsv1.ReplicaSet, _ time.Time, _ bool) {
			s.handleReplicaSetWatchEvent(et, rs)
		},
		reconcileDels: func(present map[string]bool, _ time.Time) {
			s.reconcileReplicaSetDeletionsOnRelist(present)
		},
	})
}

func (s *Scraper) watchJobSetsLoop(ctx context.Context, initialRV string, onReady func()) {
	if s.jobsetClient == nil {
		return
	}
	jobSets := s.jobsetClient.JobsetV1alpha2().JobSets("")
	watchWorkflowResourceLoop(s, ctx, initialRV, onReady, workflowWatchSpec[jobsetv1alpha2.JobSet, *jobsetv1alpha2.JobSet]{
		kind:      "JobSet",
		listLabel: "JobSets",
		list: func(ctx context.Context) ([]jobsetv1alpha2.JobSet, string, error) {
			l, err := jobSets.List(ctx, metav1.ListOptions{})
			if err != nil {
				return nil, "", err
			}
			return l.Items, l.ResourceVersion, nil
		},
		watch:       jobSets.Watch,
		handleEvent: s.handleJobSetWatchEventAt,
	})
}

func (s *Scraper) watchWorkloadsLoop(ctx context.Context, initialRV string, onReady func()) {
	if s.kueueClient == nil {
		return
	}
	workloads := s.kueueClient.KueueV1beta2().Workloads("")
	watchWorkflowResourceLoop(s, ctx, initialRV, onReady, workflowWatchSpec[kueuev1beta2.Workload, *kueuev1beta2.Workload]{
		kind:      "Workload",
		listLabel: "Kueue Workloads",
		list: func(ctx context.Context) ([]kueuev1beta2.Workload, string, error) {
			l, err := workloads.List(ctx, metav1.ListOptions{})
			if err != nil {
				return nil, "", err
			}
			return l.Items, l.ResourceVersion, nil
		},
		watch: workloads.Watch,
		presentKey: func(wl *kueuev1beta2.Workload) string {
			return wl.Namespace + "/" + wl.Name
		},
		handleEvent:   s.handleWorkloadWatchEventWithInitialSyncAt,
		reconcileDels: s.reconcileWorkloadDeletionsOnRelist,
	})
}

func (s *Scraper) watchDynamicResourceLoop(
	ctx context.Context,
	gvr schema.GroupVersionResource,
	kindName string,
	initialRV string,
	onReady func(),
	handler func(watch.EventType, *unstructured.Unstructured, time.Time, bool),
) {
	if s.dynamicClient == nil {
		return
	}
	res := s.dynamicClient.Resource(gvr).Namespace(metav1.NamespaceAll)
	watchWorkflowResourceLoop(s, ctx, initialRV, onReady, workflowWatchSpec[unstructured.Unstructured, *unstructured.Unstructured]{
		kind: kindName,
		list: func(ctx context.Context) ([]unstructured.Unstructured, string, error) {
			l, err := res.List(ctx, metav1.ListOptions{})
			if err != nil {
				return nil, "", err
			}
			return l.Items, l.GetResourceVersion(), nil
		},
		watch:       res.Watch,
		handleEvent: handler,
	})
}

func sleepContext(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}
