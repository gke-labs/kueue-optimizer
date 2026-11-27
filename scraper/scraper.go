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
	"encoding/hex"
	"encoding/json"
	"log"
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
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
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

type cachedObject struct {
	name      string
	namespace string
	digest    string
	payload   any
}

type trackedPodState struct {
	firstNoticeTime time.Time
	lastPayload     ScrapedPodPayload
	lastDigest      string
	emittedNew      bool
	deleted         bool
}

type workflowLinkMeta struct {
	workloadName          string
	prebuiltWorkloadName  string
	managedBy             string
	assignedClusterName   string
	nominatedClusterNames []string
	multiKueueOrigin      string
	multiKueueOriginUID   string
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

type trackedWorkflowState struct {
	kind           string
	name           string
	namespace      string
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

type workloadExecState struct {
	currentlyAdmitted         bool
	currentAdmittedTime       time.Time
	lastAdmittedTime          time.Time
	lastRecordedAdmittedTime  time.Time
	preemptionCount           int
	interruptionCount         int
	recordedPartialKeys       map[string]bool
	recordedFull              bool
	recordedTerminalFailure   bool
	clusterQueueName          string
	workloadName              string
	workloadUID               string
	namespace                 string
	rawOwnerKind              string
	rawOwnerName              string
	rawOwnerAPIVersion        string
	ownerKind                 string
	ownerName                 string
	ownerAPIVersion           string
	localQueueName            string
	assignedClusterName       string
	nominatedClusterNames     []string
	multiKueueOrigin          string
	multiKueueOriginUID       string
	prebuiltWorkloadName      string
	admissionChecks           []ScrapedAdmissionCheckState
	priorityClassName         string
	priority                  *int32
	podSetAssignments         []kueuev1beta2.PodSetAssignment
	unhealthyNodes            []string
	creationTime              metav1.Time
	trueDurationSeconds       *float64
	missingDurationMultiplier *float64
}

type workloadOwnerRef struct {
	kind       string
	name       string
	apiVersion string
	podName    string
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

	mu                         sync.Mutex
	infraCache                 map[string]map[string]cachedObject        // kind -> key -> cachedObject
	podStates                  map[string]*trackedPodState               // namespace/rawName -> trackedPodState
	workflowStates             map[string]*trackedWorkflowState          // kind/namespace/rawName -> trackedWorkflowState
	ownerStates                map[string]WorkloadState                  // kind/namespace/rawName -> WorkloadState from Kueue Workload
	deploymentWlStates         map[string]map[string]WorkloadState       // Deployment/namespace/rawName -> rawWorkloadName -> WorkloadState
	ownerToWorkload            map[string]string                         // kind/namespace/rawOwnerName -> rawWorkloadName
	workloadToOwner            map[string]workloadOwnerRef               // namespace/rawWorkloadName -> raw owner
	prebuiltWorkloadToOwner    map[string]workloadOwnerRef               // namespace/rawPrebuiltWorkloadName -> worker workflow owner
	ownerMultiKueue            map[string]workflowLinkMeta               // kind/namespace/rawOwnerName -> raw MultiKueue linkage metadata
	workloadOrigin             map[string]string                         // namespace/rawWorkloadName -> kueue.x-k8s.io/multikueue-origin
	workloadIsTAS              map[string]bool                           // namespace/rawWorkloadName -> uses TAS
	workloadPodSets            map[string][]string                       // namespace/rawWorkloadName -> podSet names
	jobSetQueues               map[string]string                         // namespace/rawJobSetName -> localQueueName
	jobToJobSet                map[string]string                         // namespace/rawJobName -> rawJobSetName
	rayClusterToRayJob         map[string]string                         // namespace/rawRayClusterName -> rawRayJobName
	deploymentUIDToKey           map[string]string                         // active deployment UID -> namespace/rawDeploymentName
	activeDeploymentUID          map[string]string                         // Deployment/namespace/rawDeploymentName -> active deployment UID
	deletedDeploymentUIDs        map[string]string                         // deleted deployment UID -> namespace/rawDeploymentName
	replicaSetToDeployment       map[string]string                         // namespace/rawReplicaSetName -> rawDeploymentName
	replicaSetToDeploymentUID    map[string]string                         // namespace/rawReplicaSetName -> owning deployment UID
	podToReplicaSet              map[string]string                         // namespace/rawPodName -> rawReplicaSetName
	podToDeployment              map[string]string                         // namespace/rawPodName -> rawDeploymentName
	podToDeploymentUID           map[string]string                         // namespace/rawPodName -> owning deployment UID
	nonDeploymentPods            map[string]bool                           // namespace/rawPodName -> confirmed not Deployment-owned
	workloadStates               map[string]*workloadExecState             // namespace/rawWorkloadName -> workloadExecState
	preFinishedWorkloads         map[string]string                         // namespace/rawWorkloadName -> UID of Workload already Finished=True at t0
	manageJobsWithoutQueueName   bool                                      // cached from Kueue Configuration
	managedJobsNamespaceSelector labels.Selector                           // optional managedJobsNamespaceSelector from Kueue Configuration
	namespaceLabels              map[string]map[string]string              // namespace name -> labels (including kubernetes.io/metadata.name)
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
	if cfg.KueueNamespace == "" {
		cfg.KueueNamespace = DefaultKueueNamespace
	}
	if cfg.KueueConfigMapName == "" {
		cfg.KueueConfigMapName = DefaultKueueConfigMapName
	}
	var hasher SensitiveDataHasher = NoopHasher{}
	if cfg.HashNames {
		hasher = NewSensitiveDataHasher(cfg.ExtraHashLabels, cfg.HashSalt)
	}
	return &Scraper{
		cfg:                       cfg,
		hasher:                    hasher,
		kubeClient:                kubeClient,
		kueueClient:               kueueClient,
		jobsetClient:              jobsetClient,
		dynamicClient:             dynamicClient,
		infraLog:                  infraLog,
		workflowsLog:              workflowsLog,
		execTimeLog:               execTimeLog,
		infraCache:                make(map[string]map[string]cachedObject),
		podStates:                 make(map[string]*trackedPodState),
		workflowStates:            make(map[string]*trackedWorkflowState),
		ownerStates:               make(map[string]WorkloadState),
		deploymentWlStates:        make(map[string]map[string]WorkloadState),
		ownerToWorkload:           make(map[string]string),
		workloadToOwner:           make(map[string]workloadOwnerRef),
		prebuiltWorkloadToOwner:   make(map[string]workloadOwnerRef),
		ownerMultiKueue:           make(map[string]workflowLinkMeta),
		workloadOrigin:            make(map[string]string),
		workloadIsTAS:             make(map[string]bool),
		workloadPodSets:           make(map[string][]string),
		jobSetQueues:              make(map[string]string),
		jobToJobSet:               make(map[string]string),
		rayClusterToRayJob:        make(map[string]string),
		deploymentUIDToKey:        make(map[string]string),
		activeDeploymentUID:       make(map[string]string),
		deletedDeploymentUIDs:     make(map[string]string),
		replicaSetToDeployment:    make(map[string]string),
		replicaSetToDeploymentUID: make(map[string]string),
		podToReplicaSet:           make(map[string]string),
		podToDeployment:           make(map[string]string),
		podToDeploymentUID:        make(map[string]string),
		nonDeploymentPods:         make(map[string]bool),
		workloadStates:            make(map[string]*workloadExecState),
		preFinishedWorkloads:      make(map[string]string),
		namespaceLabels:           make(map[string]map[string]string),
	}
}

// Run performs a deterministic synchronous initial List() barrier across Kueue Workloads,
// parent/child workflows, and Pods so t0 ownership/queue/TAS linkage maps are populated,
// executes an initial scrape immediately, starts real-time watch loops resuming from the
// captured ResourceVersions, and then scrapes periodically every cfg.Interval until ctx is canceled.
func (s *Scraper) Run(ctx context.Context) error {
	// Capture a single unified t0 timestamp across the entire synchronous startup List()
	// barrier and initial ScrapeOnce so all t0 infrastructure, pod, workflow, and
	// execution-time events share identical t0 alignment even on large (>1,000-workload) clusters.
	startupTime := time.Now().UTC()

	// 0. Scrape Kueue controller Configuration up front so manageJobsWithoutQueueName is warm
	// before t0 workflow discovery runs, and pre-index Deployment -> ReplicaSet -> Pod ownership
	// so per-Pod Kueue Workloads owned by Deployments resolve ownerKind="Deployment" at step 1.
	s.scrapeKueueConfiguration(ctx, startupTime)
	s.preindexInitialDeploymentOwnership(ctx)

	// 1. Synchronously index existing Kueue Workloads first so ownerStates, ownerToWorkload,
	// workloadToOwner, workloadIsTAS, and Admitted records exist before workflow and pod events.
	workloadsRV := s.syncInitialWorkloads(ctx, startupTime)

	// 2. Synchronously index top-level parent workflows (JobSets, RayJobs) so child Jobs/RayClusters
	// and Pods inherit LocalQueue and parent owner mappings deterministically.
	jobSetsRV := s.syncInitialJobSets(ctx, startupTime)
	var rayJobsRV, lwsRV, rayClustersRV string
	if s.dynamicClient != nil {
		rayJobsRV = s.syncInitialDynamicResource(ctx, rayJobGVR, "RayJob", func(et watch.EventType, u *unstructured.Unstructured) {
			s.handleRayJobUnstructuredAt(et, u, startupTime, true)
		})
	}

	// 3. Synchronously index single-tier and child workflows (Jobs, Deployments, ReplicaSets, LWS, RayClusters).
	jobsRV := s.syncInitialJobs(ctx, startupTime)
	deploymentsRV := s.syncInitialDeployments(ctx, startupTime)
	replicaSetsRV := s.syncInitialReplicaSets(ctx)
	if s.dynamicClient != nil {
		lwsRV = s.syncInitialDynamicResource(ctx, lwsGVR, "LeaderWorkerSet", func(et watch.EventType, u *unstructured.Unstructured) {
			s.handleLeaderWorkerSetUnstructuredAt(et, u, startupTime, true)
		})
		rayClustersRV = s.syncInitialDynamicResource(ctx, rayClusterGVR, "RayCluster", func(et watch.EventType, u *unstructured.Unstructured) {
			s.handleRayClusterUnstructuredAt(et, u, startupTime, true)
		})
	}

	// 4. Synchronously index existing Pods after all Workload and workflow ownership maps are warm.
	podsRV, initialPods := s.syncInitialPods(ctx, startupTime)

	// 5. Run initial periodic infrastructure & scheduled-pod scrape immediately at startupTime,
	// reusing initialPods to avoid a redundant cluster-wide Pod List() at startup.
	rVs := s.scrapeOnceAt(ctx, startupTime, initialPods)

	var wg sync.WaitGroup
	startWatcher := func(fn func(context.Context)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			fn(ctx)
		}()
	}

	// 6. Start real-time watchers resuming from the initial ResourceVersions captured above.
	startWatcher(func(ctx context.Context) { s.watchNodesLoop(ctx, rVs.nodesRV) })
	startWatcher(func(ctx context.Context) { s.watchPodsLoop(ctx, podsRV) })
	startWatcher(func(ctx context.Context) { s.watchJobsLoop(ctx, jobsRV) })
	startWatcher(func(ctx context.Context) { s.watchDeploymentsLoop(ctx, deploymentsRV) })
	startWatcher(func(ctx context.Context) { s.watchReplicaSetsLoop(ctx, replicaSetsRV) })
	if s.jobsetClient != nil {
		startWatcher(func(ctx context.Context) { s.watchJobSetsLoop(ctx, jobSetsRV) })
	}
	if s.kueueClient != nil {
		startWatcher(func(ctx context.Context) { s.watchWorkloadsLoop(ctx, workloadsRV) })
		startWatcher(func(ctx context.Context) { s.watchClusterQueuesLoop(ctx, rVs.cqsRV) })
		startWatcher(func(ctx context.Context) { s.watchCohortsLoop(ctx, rVs.cohortsRV) })
		startWatcher(func(ctx context.Context) { s.watchLocalQueuesLoop(ctx, rVs.lqsRV) })
		startWatcher(func(ctx context.Context) { s.watchResourceFlavorsLoop(ctx, rVs.flavorsRV) })
		startWatcher(func(ctx context.Context) { s.watchTopologiesLoop(ctx, rVs.topologiesRV) })
		startWatcher(func(ctx context.Context) { s.watchWorkloadPriorityClassesLoop(ctx, rVs.wpcsRV) })
		startWatcher(func(ctx context.Context) { s.watchAdmissionChecksLoop(ctx, rVs.admissionChecksRV) })
		startWatcher(func(ctx context.Context) { s.watchMultiKueueConfigsLoop(ctx, rVs.mkConfigsRV) })
		startWatcher(func(ctx context.Context) { s.watchMultiKueueClustersLoop(ctx, rVs.mkClustersRV) })
	}
	if s.dynamicClient != nil {
		startWatcher(func(ctx context.Context) {
			s.watchDynamicResourceLoop(ctx, lwsGVR, "LeaderWorkerSet", lwsRV, func(et watch.EventType, u *unstructured.Unstructured, isRelist bool) {
				s.handleLeaderWorkerSetUnstructuredAt(et, u, time.Now().UTC(), isRelist)
			})
		})
		startWatcher(func(ctx context.Context) {
			s.watchDynamicResourceLoop(ctx, rayJobGVR, "RayJob", rayJobsRV, func(et watch.EventType, u *unstructured.Unstructured, isRelist bool) {
				s.handleRayJobUnstructuredAt(et, u, time.Now().UTC(), isRelist)
			})
		})
		startWatcher(func(ctx context.Context) {
			s.watchDynamicResourceLoop(ctx, rayClusterGVR, "RayCluster", rayClustersRV, func(et watch.EventType, u *unstructured.Unstructured, isRelist bool) {
				s.handleRayClusterUnstructuredAt(et, u, time.Now().UTC(), isRelist)
			})
		})
	}

	ticker := time.NewTicker(s.cfg.Interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			wg.Wait()
			s.flushInFlightWorkloadsAsPartial(time.Now().UTC())
			s.syncLogs()
			return nil
		case <-ticker.C:
			s.ScrapeOnce(ctx)
		}
	}
}

func (s *Scraper) syncLogs() {
	if s.infraLog != nil {
		_ = s.infraLog.Sync()
	}
	if s.workflowsLog != nil {
		_ = s.workflowsLog.Sync()
	}
	if s.execTimeLog != nil {
		_ = s.execTimeLog.Sync()
	}
}

type infraScrapeRVs struct {
	nodesRV           string
	cqsRV             string
	cohortsRV         string
	lqsRV             string
	flavorsRV         string
	topologiesRV      string
	wpcsRV            string
	admissionChecksRV string
	mkConfigsRV       string
	mkClustersRV      string
}

// ScrapeOnce executes a single periodic scrape of Nodes, Namespaces, RuntimeClasses, PriorityClasses,
// Kueue Configuration, ClusterQueues, Cohorts, LocalQueues, ResourceFlavors, Topologies,
// WorkloadPriorityClasses, AdmissionChecks, MultiKueueConfigs, MultiKueueClusters, and Scheduled/Running Pods.
func (s *Scraper) ScrapeOnce(ctx context.Context) {
	_ = s.scrapeOnceAt(ctx, time.Now().UTC(), nil)
}

func (s *Scraper) scrapeOnceAt(ctx context.Context, now time.Time, prelistedPods []corev1.Pod) infraScrapeRVs {
	var out infraScrapeRVs
	out.nodesRV = s.scrapeNodes(ctx, now)
	s.scrapeNamespaces(ctx, now)
	s.scrapeRuntimeClasses(ctx, now)
	s.scrapePriorityClasses(ctx, now)
	s.scrapeKueueConfiguration(ctx, now)
	if s.kueueClient != nil {
		out.cqsRV = s.scrapeClusterQueues(ctx, now)
		out.cohortsRV = s.scrapeCohorts(ctx, now)
		out.lqsRV = s.scrapeLocalQueues(ctx, now)
		out.flavorsRV = s.scrapeResourceFlavors(ctx, now)
		out.topologiesRV = s.scrapeTopologies(ctx, now)
		out.wpcsRV = s.scrapeWorkloadPriorityClasses(ctx, now)
		out.admissionChecksRV = s.scrapeAdmissionChecks(ctx, now)
		out.mkConfigsRV = s.scrapeMultiKueueConfigs(ctx, now)
		out.mkClustersRV = s.scrapeMultiKueueClusters(ctx, now)
	}
	s.scrapeScheduledAndRunningPodsWithList(ctx, now, prelistedPods)
	s.syncLogs()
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

func canonicalDigest(payload any) string {
	// Normalize payload to map and drop volatile resourceVersion / generation / condition heartbeat timestamps
	// before hashing for diff detection so periodic kubelet heartbeats do not emit spurious Node Update events.
	raw, err := json.Marshal(payload)
	if err != nil {
		return ""
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err == nil {
		if meta, ok := m["metadata"].(map[string]any); ok {
			delete(meta, "resourceVersion")
			delete(meta, "generation")
		}
		if st, ok := m["status"].(map[string]any); ok {
			if conds, ok := st["conditions"].([]any); ok {
				for _, item := range conds {
					if cm, ok := item.(map[string]any); ok {
						delete(cm, "lastHeartbeatTime")
					}
				}
			}
		}
		if norm, err := json.Marshal(m); err == nil {
			raw = norm
		}
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func (s *Scraper) reconcileInfraKind(kind string, now time.Time, current map[string]cachedObject) {
	s.mu.Lock()
	prevMap, ok := s.infraCache[kind]
	if !ok {
		prevMap = make(map[string]cachedObject)
		s.infraCache[kind] = prevMap
	}

	var events []InfraEvent

	// Deterministic ordering of keys.
	keys := make([]string, 0, len(current))
	for k := range current {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	for _, k := range keys {
		cur := current[k]
		prev, existed := prevMap[k]
		if !existed {
			events = append(events, s.newInfraEvent(now, EventNew, cur.payload))
			prevMap[k] = cur
		} else if prev.digest != cur.digest {
			events = append(events, s.newInfraEvent(now, EventUpdate, cur.payload))
			prevMap[k] = cur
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
		events = append(events, s.newInfraEvent(now, EventDeleted, prev.payload))
		delete(prevMap, k)
	}
	s.mu.Unlock()

	for _, ev := range events {
		if err := s.infraLog.Append(ev); err != nil {
			log.Printf("ERROR writing %s event to %s: %v", kind, s.cfg.InfraFile, err)
		}
	}
}

func (s *Scraper) scrapeNodes(ctx context.Context, now time.Time) string {
	if s.kubeClient == nil {
		return ""
	}
	list, err := s.kubeClient.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		log.Printf("WARN failed to list Nodes: %v", err)
		return ""
	}
	current := make(map[string]cachedObject, len(list.Items))
	for i := range list.Items {
		node := &list.Items[i]
		payload := SanitizeNode(node, s.hasher)
		current[node.Name] = cachedObject{
			name:    node.Name,
			digest:  canonicalDigest(payload),
			payload: payload,
		}
	}
	s.reconcileInfraKind("Node", now, current)
	if list.ResourceVersion != "" {
		return list.ResourceVersion
	}
	return "0"
}

func (s *Scraper) handleNodeWatchEvent(eventType watch.EventType, node *corev1.Node) {
	s.handleNodeWatchEventAt(eventType, node, time.Now().UTC())
}

func (s *Scraper) handleNodeWatchEventAt(eventType watch.EventType, node *corev1.Node, now time.Time) {
	if node == nil || node.Name == "" {
		return
	}
	var ev *InfraEvent
	s.mu.Lock()
	nodeCache, ok := s.infraCache["Node"]
	if !ok {
		nodeCache = make(map[string]cachedObject)
		s.infraCache["Node"] = nodeCache
	}
	switch eventType {
	case watch.Added, watch.Modified:
		payload := SanitizeNode(node, s.hasher)
		digest := canonicalDigest(payload)
		prev, existed := nodeCache[node.Name]
		if !existed {
			nodeCache[node.Name] = cachedObject{
				name:    node.Name,
				digest:  digest,
				payload: payload,
			}
			evVal := s.newInfraEvent(now, EventNew, payload)
			ev = &evVal
		} else if prev.digest != digest {
			nodeCache[node.Name] = cachedObject{
				name:    node.Name,
				digest:  digest,
				payload: payload,
			}
			evVal := s.newInfraEvent(now, EventUpdate, payload)
			ev = &evVal
		}
	case watch.Deleted:
		if prev, existed := nodeCache[node.Name]; existed {
			delete(nodeCache, node.Name)
			evVal := s.newInfraEvent(now, EventDeleted, prev.payload)
			ev = &evVal
		} else {
			payload := SanitizeNode(node, s.hasher)
			evVal := s.newInfraEvent(now, EventDeleted, payload)
			ev = &evVal
		}
	}
	s.mu.Unlock()

	if ev != nil && s.infraLog != nil {
		if err := s.infraLog.Append(*ev); err != nil {
			log.Printf("ERROR writing Node watch event to %s: %v", s.cfg.InfraFile, err)
		}
	}
}

func (s *Scraper) scrapeNamespaces(ctx context.Context, now time.Time) {
	if s.kubeClient == nil {
		return
	}
	list, err := s.kubeClient.CoreV1().Namespaces().List(ctx, metav1.ListOptions{})
	if err != nil {
		log.Printf("WARN failed to list Namespaces: %v", err)
		return
	}
	current := make(map[string]cachedObject, len(list.Items))
	nsLblMap := make(map[string]map[string]string, len(list.Items))
	for i := range list.Items {
		ns := &list.Items[i]
		lblCopy := make(map[string]string, len(ns.Labels)+1)
		for k, v := range ns.Labels {
			lblCopy[k] = v
		}
		lblCopy["kubernetes.io/metadata.name"] = ns.Name
		nsLblMap[ns.Name] = lblCopy
		payload := SanitizeNamespace(ns, s.hasher)
		current[ns.Name] = cachedObject{
			name:    ns.Name,
			digest:  canonicalDigest(payload),
			payload: payload,
		}
	}
	s.mu.Lock()
	s.namespaceLabels = nsLblMap
	s.mu.Unlock()
	s.reconcileInfraKind("Namespace", now, current)
}

// SanitizeKueueConfigurationYAML parses a Kueue controller_manager_config.yaml document
// and retains strictly scheduler/admission policy fields (fairSharing, admissionFairSharing,
// waitForPodsReady, featureGates, resources, manageJobsWithoutQueueName), stripping all
// cluster-internal networking, webhook, TLS, leader-election, and client-connection settings.
func SanitizeKueueConfigurationYAML(rawYAML string) (map[string]any, bool) {
	trimmed := strings.TrimSpace(rawYAML)
	if trimmed == "" {
		return nil, false
	}
	jsonBytes, err := yaml.YAMLToJSON([]byte(trimmed))
	if err != nil {
		return nil, false
	}
	var raw map[string]any
	if err := json.Unmarshal(jsonBytes, &raw); err != nil {
		return nil, false
	}
	kind, _ := raw["kind"].(string)
	apiVer, _ := raw["apiVersion"].(string)
	if kind != "Configuration" || !strings.HasPrefix(apiVer, "config.kueue.x-k8s.io/") {
		return nil, false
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

	return out, true
}

func parseManagedJobsNamespaceSelectorYAML(rawYAML string) labels.Selector {
	trimmed := strings.TrimSpace(rawYAML)
	if trimmed == "" {
		return nil
	}
	jsonBytes, err := yaml.YAMLToJSON([]byte(trimmed))
	if err != nil {
		return nil
	}
	var cfg struct {
		ManagedJobsNamespaceSelector *metav1.LabelSelector `json:"managedJobsNamespaceSelector"`
	}
	if err := json.Unmarshal(jsonBytes, &cfg); err != nil || cfg.ManagedJobsNamespaceSelector == nil {
		return nil
	}
	sel, err := metav1.LabelSelectorAsSelector(cfg.ManagedJobsNamespaceSelector)
	if err != nil {
		return nil
	}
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

func (s *Scraper) scrapeKueueConfiguration(ctx context.Context, now time.Time) {
	if s.kubeClient == nil || s.cfg.KueueNamespace == "" || s.cfg.KueueConfigMapName == "" {
		return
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
			if len(cliFeatureGates) > 0 {
				fgAny := make(map[string]any, len(cliFeatureGates))
				for k, v := range cliFeatureGates {
					fgAny[k] = v
				}
				payload := map[string]any{
					"apiVersion":   "config.kueue.x-k8s.io/v1beta2",
					"kind":         "Configuration",
					"featureGates": fgAny,
				}
				s.reconcileInfraKind("Configuration", now, map[string]cachedObject{
					"kueue-configuration": {
						name:    "kueue-configuration",
						digest:  canonicalDigest(payload),
						payload: payload,
					},
				})
				return
			}
			s.reconcileInfraKind("Configuration", now, nil)
			return
		}
		if !apierrors.IsForbidden(err) {
			log.Printf("WARN failed to get ConfigMap %s/%s: %v", s.cfg.KueueNamespace, s.cfg.KueueConfigMapName, err)
		}
		return
	}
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
	payload, ok := SanitizeKueueConfigurationYAML(rawYAML)
	if !ok {
		return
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
	nsSel := parseManagedJobsNamespaceSelectorYAML(rawYAML)
	s.mu.Lock()
	s.manageJobsWithoutQueueName = mjwqn
	s.managedJobsNamespaceSelector = nsSel
	s.mu.Unlock()

	current := map[string]cachedObject{
		"kueue-configuration": {
			name:    "kueue-configuration",
			digest:  canonicalDigest(payload),
			payload: payload,
		},
	}
	s.reconcileInfraKind("Configuration", now, current)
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
	if cacheKey == "" || payload == nil {
		return
	}
	var ev *InfraEvent
	s.mu.Lock()
	kindCache, ok := s.infraCache[kind]
	if !ok {
		kindCache = make(map[string]cachedObject)
		s.infraCache[kind] = kindCache
	}
	switch eventType {
	case watch.Added, watch.Modified:
		digest := canonicalDigest(payload)
		prev, existed := kindCache[cacheKey]
		if !existed {
			kindCache[cacheKey] = cachedObject{
				name:      name,
				namespace: namespace,
				digest:    digest,
				payload:   payload,
			}
			evVal := s.newInfraEvent(now, EventNew, payload)
			ev = &evVal
		} else if prev.digest != digest {
			kindCache[cacheKey] = cachedObject{
				name:      name,
				namespace: namespace,
				digest:    digest,
				payload:   payload,
			}
			evVal := s.newInfraEvent(now, EventUpdate, payload)
			ev = &evVal
		}
	case watch.Deleted:
		if prev, existed := kindCache[cacheKey]; existed {
			delete(kindCache, cacheKey)
			evVal := s.newInfraEvent(now, EventDeleted, prev.payload)
			ev = &evVal
		} else {
			evVal := s.newInfraEvent(now, EventDeleted, payload)
			ev = &evVal
		}
	}
	s.mu.Unlock()

	if ev != nil && s.infraLog != nil {
		if err := s.infraLog.Append(*ev); err != nil {
			log.Printf("ERROR writing %s watch event to %s: %v", kind, s.cfg.InfraFile, err)
		}
	}
}

func listRVOrZero(rv string) string {
	if rv != "" {
		return rv
	}
	return "0"
}

func (s *Scraper) scrapeClusterQueues(ctx context.Context, now time.Time) string {
	list, err := s.kueueClient.KueueV1beta2().ClusterQueues().List(ctx, metav1.ListOptions{})
	if err != nil {
		if !apierrors.IsNotFound(err) {
			log.Printf("WARN failed to list ClusterQueues: %v", err)
		}
		return ""
	}
	current := make(map[string]cachedObject, len(list.Items))
	for i := range list.Items {
		cq := &list.Items[i]
		payload := SanitizeClusterQueue(cq, s.hasher)
		current[cq.Name] = cachedObject{
			name:    cq.Name,
			digest:  canonicalDigest(payload),
			payload: payload,
		}
	}
	s.reconcileInfraKind("ClusterQueue", now, current)
	return listRVOrZero(list.ResourceVersion)
}

func (s *Scraper) scrapeCohorts(ctx context.Context, now time.Time) string {
	list, err := s.kueueClient.KueueV1beta2().Cohorts().List(ctx, metav1.ListOptions{})
	if err != nil {
		if !apierrors.IsNotFound(err) {
			log.Printf("WARN failed to list Cohorts: %v", err)
		}
		return ""
	}
	current := make(map[string]cachedObject, len(list.Items))
	for i := range list.Items {
		cohort := &list.Items[i]
		payload := SanitizeCohort(cohort, s.hasher)
		current[cohort.Name] = cachedObject{
			name:    cohort.Name,
			digest:  canonicalDigest(payload),
			payload: payload,
		}
	}
	s.reconcileInfraKind("Cohort", now, current)
	return listRVOrZero(list.ResourceVersion)
}

func (s *Scraper) scrapeLocalQueues(ctx context.Context, now time.Time) string {
	list, err := s.kueueClient.KueueV1beta2().LocalQueues("").List(ctx, metav1.ListOptions{})
	if err != nil {
		if !apierrors.IsNotFound(err) {
			log.Printf("WARN failed to list LocalQueues: %v", err)
		}
		return ""
	}
	current := make(map[string]cachedObject, len(list.Items))
	for i := range list.Items {
		lq := &list.Items[i]
		payload := SanitizeLocalQueue(lq, s.hasher)
		key := lq.Namespace + "/" + lq.Name
		current[key] = cachedObject{
			name:      lq.Name,
			namespace: lq.Namespace,
			digest:    canonicalDigest(payload),
			payload:   payload,
		}
	}
	s.reconcileInfraKind("LocalQueue", now, current)
	return listRVOrZero(list.ResourceVersion)
}

func (s *Scraper) scrapeResourceFlavors(ctx context.Context, now time.Time) string {
	list, err := s.kueueClient.KueueV1beta2().ResourceFlavors().List(ctx, metav1.ListOptions{})
	if err != nil {
		if !apierrors.IsNotFound(err) {
			log.Printf("WARN failed to list ResourceFlavors: %v", err)
		}
		return ""
	}
	current := make(map[string]cachedObject, len(list.Items))
	for i := range list.Items {
		rf := &list.Items[i]
		payload := SanitizeResourceFlavor(rf, s.hasher)
		current[rf.Name] = cachedObject{
			name:    rf.Name,
			digest:  canonicalDigest(payload),
			payload: payload,
		}
	}
	s.reconcileInfraKind("ResourceFlavor", now, current)
	return listRVOrZero(list.ResourceVersion)
}

func (s *Scraper) scrapeTopologies(ctx context.Context, now time.Time) string {
	list, err := s.kueueClient.KueueV1beta2().Topologies().List(ctx, metav1.ListOptions{})
	if err != nil {
		if !apierrors.IsNotFound(err) {
			log.Printf("WARN failed to list Topologies: %v", err)
		}
		return ""
	}
	current := make(map[string]cachedObject, len(list.Items))
	for i := range list.Items {
		topo := &list.Items[i]
		payload := SanitizeTopology(topo, s.hasher)
		current[topo.Name] = cachedObject{
			name:    topo.Name,
			digest:  canonicalDigest(payload),
			payload: payload,
		}
	}
	s.reconcileInfraKind("Topology", now, current)
	return listRVOrZero(list.ResourceVersion)
}

func (s *Scraper) scrapeWorkloadPriorityClasses(ctx context.Context, now time.Time) string {
	list, err := s.kueueClient.KueueV1beta2().WorkloadPriorityClasses().List(ctx, metav1.ListOptions{})
	if err != nil {
		if !apierrors.IsNotFound(err) {
			log.Printf("WARN failed to list WorkloadPriorityClasses: %v", err)
		}
		return ""
	}
	current := make(map[string]cachedObject, len(list.Items))
	for i := range list.Items {
		wpc := &list.Items[i]
		payload := SanitizeWorkloadPriorityClass(wpc, s.hasher)
		current[wpc.Name] = cachedObject{
			name:    wpc.Name,
			digest:  canonicalDigest(payload),
			payload: payload,
		}
	}
	s.reconcileInfraKind("WorkloadPriorityClass", now, current)
	return listRVOrZero(list.ResourceVersion)
}

func (s *Scraper) scrapeAdmissionChecks(ctx context.Context, now time.Time) string {
	list, err := s.kueueClient.KueueV1beta2().AdmissionChecks().List(ctx, metav1.ListOptions{})
	if err != nil {
		if !apierrors.IsNotFound(err) && !apierrors.IsForbidden(err) {
			log.Printf("WARN failed to list AdmissionChecks: %v", err)
		}
		return ""
	}
	current := make(map[string]cachedObject, len(list.Items))
	for i := range list.Items {
		ac := &list.Items[i]
		payload := SanitizeAdmissionCheck(ac, s.hasher)
		current[ac.Name] = cachedObject{
			name:    ac.Name,
			digest:  canonicalDigest(payload),
			payload: payload,
		}
	}
	s.reconcileInfraKind("AdmissionCheck", now, current)
	return listRVOrZero(list.ResourceVersion)
}

func (s *Scraper) scrapeMultiKueueConfigs(ctx context.Context, now time.Time) string {
	list, err := s.kueueClient.KueueV1beta2().MultiKueueConfigs().List(ctx, metav1.ListOptions{})
	if err != nil {
		if !apierrors.IsNotFound(err) && !apierrors.IsForbidden(err) {
			log.Printf("WARN failed to list MultiKueueConfigs: %v", err)
		}
		return ""
	}
	current := make(map[string]cachedObject, len(list.Items))
	for i := range list.Items {
		cfg := &list.Items[i]
		payload := SanitizeMultiKueueConfig(cfg, s.hasher)
		current[cfg.Name] = cachedObject{
			name:    cfg.Name,
			digest:  canonicalDigest(payload),
			payload: payload,
		}
	}
	s.reconcileInfraKind("MultiKueueConfig", now, current)
	return listRVOrZero(list.ResourceVersion)
}

func (s *Scraper) scrapeMultiKueueClusters(ctx context.Context, now time.Time) string {
	list, err := s.kueueClient.KueueV1beta2().MultiKueueClusters().List(ctx, metav1.ListOptions{})
	if err != nil {
		if !apierrors.IsNotFound(err) && !apierrors.IsForbidden(err) {
			log.Printf("WARN failed to list MultiKueueClusters: %v", err)
		}
		return ""
	}
	current := make(map[string]cachedObject, len(list.Items))
	for i := range list.Items {
		mc := &list.Items[i]
		payload := SanitizeMultiKueueCluster(mc, s.hasher)
		current[mc.Name] = cachedObject{
			name:    mc.Name,
			digest:  canonicalDigest(payload),
			payload: payload,
		}
	}
	s.reconcileInfraKind("MultiKueueCluster", now, current)
	return listRVOrZero(list.ResourceVersion)
}

func (s *Scraper) scrapeRuntimeClasses(ctx context.Context, now time.Time) {
	if s.kubeClient == nil {
		return
	}
	list, err := s.kubeClient.NodeV1().RuntimeClasses().List(ctx, metav1.ListOptions{})
	if err != nil {
		if !apierrors.IsNotFound(err) {
			log.Printf("WARN failed to list RuntimeClasses: %v", err)
		}
		return
	}
	current := make(map[string]cachedObject, len(list.Items))
	for i := range list.Items {
		rc := &list.Items[i]
		payload := SanitizeRuntimeClass(rc, s.hasher)
		current[rc.Name] = cachedObject{
			name:    rc.Name,
			digest:  canonicalDigest(payload),
			payload: payload,
		}
	}
	s.reconcileInfraKind("RuntimeClass", now, current)
}

func (s *Scraper) scrapePriorityClasses(ctx context.Context, now time.Time) {
	if s.kubeClient == nil {
		return
	}
	list, err := s.kubeClient.SchedulingV1().PriorityClasses().List(ctx, metav1.ListOptions{})
	if err != nil {
		if !apierrors.IsNotFound(err) {
			log.Printf("WARN failed to list PriorityClasses: %v", err)
		}
		return
	}
	current := make(map[string]cachedObject)
	for i := range list.Items {
		pc := &list.Items[i]
		if pc.Name == "system-cluster-critical" || pc.Name == "system-node-critical" {
			continue
		}
		payload := SanitizePriorityClass(pc, s.hasher)
		current[pc.Name] = cachedObject{
			name:    pc.Name,
			digest:  canonicalDigest(payload),
			payload: payload,
		}
	}
	s.reconcileInfraKind("PriorityClass", now, current)
}

func (s *Scraper) ensurePodDeploymentOwnership(pod *corev1.Pod) {
	if pod == nil || s.kubeClient == nil {
		return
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
	s.mu.Lock()
	if s.podToDeployment[podKey] != "" || s.nonDeploymentPods[podKey] {
		s.mu.Unlock()
		return
	}
	if depOwner == "" && rsOwner != "" {
		depOwner = s.replicaSetToDeployment[pod.Namespace+"/"+rsOwner]
		depOwnerUID = s.replicaSetToDeploymentUID[pod.Namespace+"/"+rsOwner]
	}
	if depOwner != "" {
		if depOwnerUID == "" || s.deletedDeploymentUIDs[depOwnerUID] == "" {
			if rsOwner != "" {
				s.replicaSetToDeployment[pod.Namespace+"/"+rsOwner] = depOwner
				if depOwnerUID != "" {
					s.replicaSetToDeploymentUID[pod.Namespace+"/"+rsOwner] = depOwnerUID
				}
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

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	rs, rsErr := s.kubeClient.AppsV1().ReplicaSets(pod.Namespace).Get(ctx, rsOwner, metav1.GetOptions{})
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
		s.podToReplicaSet[podKey] = rsOwner
	}
	if depOwner != "" {
		if depOwnerUID == "" || s.deletedDeploymentUIDs[depOwnerUID] == "" {
			if rsOwner != "" {
				s.replicaSetToDeployment[pod.Namespace+"/"+rsOwner] = depOwner
				if depOwnerUID != "" {
					s.replicaSetToDeploymentUID[pod.Namespace+"/"+rsOwner] = depOwnerUID
				}
			}
			s.podToDeployment[podKey] = depOwner
			if depOwnerUID != "" {
				s.podToDeploymentUID[podKey] = depOwnerUID
			}
		}
	} else if rsOwner == "" || rsErr == nil {
		s.nonDeploymentPods[podKey] = true
	}
	s.mu.Unlock()
}

func (s *Scraper) scrapeScheduledAndRunningPods(ctx context.Context, now time.Time) {
	s.scrapeScheduledAndRunningPodsWithList(ctx, now, nil)
}

func (s *Scraper) scrapeScheduledAndRunningPodsWithList(ctx context.Context, now time.Time, prelistedPods []corev1.Pod) {
	if s.kubeClient == nil && prelistedPods == nil {
		return
	}
	listStartedAt := now
	var items []corev1.Pod
	if prelistedPods != nil {
		items = prelistedPods
	} else {
		beforeList := time.Now().UTC()
		if beforeList.Before(listStartedAt) {
			listStartedAt = beforeList
		}
		list, err := s.kubeClient.CoreV1().Pods("").List(ctx, metav1.ListOptions{})
		if err != nil {
			log.Printf("WARN failed to list Pods: %v", err)
			return
		}
		items = list.Items
	}

	var events []InfraEvent
	presentActive := make(map[string]bool, len(items))
	terminalPods := make(map[string]*corev1.Pod)

	for i := range items {
		pod := &items[i]
		if IsScheduledAndRunningPod(pod) {
			s.ensurePodDeploymentOwnership(pod)
		}
	}

	s.mu.Lock()
	for i := range items {
		pod := &items[i]
		key := pod.Namespace + "/" + pod.Name
		if IsScheduledAndRunningPod(pod) {
			presentActive[key] = true
			ev := s.observeScheduledRunningPodLocked(pod, now)
			if ev != nil {
				events = append(events, *ev)
			}
		} else if IsTerminalPod(pod) || (pod.DeletionTimestamp != nil && !pod.DeletionTimestamp.IsZero()) {
			terminalPods[key] = pod
		}
	}
	// Emit "new" for any pods observed scheduled & running by the watch before completing,
	// and emit "deleted" for any previously emitted pods that terminated or disappeared across watch reconnects.
	podKeys := make([]string, 0, len(s.podStates))
	for k := range s.podStates {
		podKeys = append(podKeys, k)
	}
	sort.Strings(podKeys)
	for _, k := range podKeys {
		st := s.podStates[k]
		if st.deleted {
			continue
		}
		// Guard against the stale periodic List() race: if a pod was bound by kube-scheduler and
		// observed via the real-time Pod watch *after* Pods().List() started, its absence from
		// presentActive is solely due to the older List() snapshot—do NOT mark it deleted!
		if !presentActive[k] {
			if _, isTerm := terminalPods[k]; !isTerm && st.firstNoticeTime.After(listStartedAt) {
				continue
			}
		}
		if !st.emittedNew && st.lastPayload.Placement != "" {
			st.emittedNew = true
			st.lastDigest = canonicalDigest(st.lastPayload)
			events = append(events, s.newInfraEvent(st.firstNoticeTime, EventNew, st.lastPayload))
		}
		if st.emittedNew && !presentActive[k] {
			endTime := now
			var delPayload ScrapedPodPayload
			if termPod, ok := terminalPods[k]; ok {
				endTime = ExtractPodEndTime(termPod, now)
				linkage := s.resolvePodWorkloadLinkageLocked(termPod)
				delPayload = BuildScrapedPodPayloadWithLinkage(termPod, st.firstNoticeTime, &endTime, linkage, s.hasher)
				if delPayload.Placement == "" && st.lastPayload.Placement != "" {
					delPayload.Placement = st.lastPayload.Placement
				}
				if delPayload.SchedulingTime == nil && st.lastPayload.SchedulingTime != nil {
					delPayload.SchedulingTime = st.lastPayload.SchedulingTime
				}
				mergePreservedPodLinkage(&delPayload, st.lastPayload)
			} else {
				delPayload = st.lastPayload
				t := metav1.NewTime(endTime.UTC())
				delPayload.DeletionTime = &t
			}
			st.deleted = true
			st.lastPayload = ScrapedPodPayload{}
			events = append(events, s.newInfraEvent(now, EventDeleted, delPayload))
		}
	}
	s.mu.Unlock()

	for _, ev := range events {
		if err := s.infraLog.Append(ev); err != nil {
			log.Printf("ERROR writing Pod event to %s: %v", s.cfg.InfraFile, err)
		}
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
	var podGroupName string
	if pod.Annotations != nil {
		if pg := pod.Annotations[KueuePodGroupNameLabel]; pg != "" {
			podGroupName = pg
		}
		if wl := pod.Annotations[KueueWorkloadAnnot]; wl != "" {
			rawWorkloadName = wl
		} else if wl := pod.Annotations[KueueWorkloadSliceNameAnnot]; wl != "" {
			rawWorkloadName = wl
		}
		if rh := pod.Annotations[KueueRoleHashAnnotation]; rh != "" {
			podSetName = rh
		}
	}
	if podGroupName == "" && pod.Labels != nil {
		podGroupName = pod.Labels[KueuePodGroupNameLabel]
	}
	if rawWorkloadName == "" && pod.Labels != nil {
		if wl := pod.Labels[KueuePrebuiltWorkloadLabel]; wl != "" {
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
							s.replicaSetToDeployment[ns+"/"+ref.Name] = candDep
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

	if ownerKind == "" && IsStandaloneKueuePod(pod) {
		if podGroupName != "" {
			ownerKind = "PodGroup"
			rawOwnerName = podGroupName
		} else {
			ownerKind = "Pod"
			rawOwnerName = pod.Name
		}
	}

	// 3. Cross-link between owner and Kueue Workload maps.
	// Check per-Pod Workload linkage first so each Deployment replica Pod keeps its own
	// individual Kueue Workload name rather than sharing the last Workload registered on the Deployment.
	if rawWorkloadName == "" {
		if wl, ok := s.ownerToWorkload["Pod/"+ns+"/"+pod.Name]; ok {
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
	// Unmanaged system/DaemonSet/ReplicaSet/standalone Jobs without Kueue management stay unlinked
	// so chamber replay classifies them as non-Kueue infra-pods.
	if rawWorkloadName == "" && ownerKind != "" && rawOwnerName != "" {
		wfKey := ownerKind + "/" + ns + "/" + rawOwnerName
		_, hasOwnerWl := s.ownerStates[wfKey]
		_, hasDepWl := s.deploymentWlStates[wfKey]
		var hasQueue bool
		if wfSt, ok := s.workflowStates[wfKey]; ok && wfSt.localQueueName != "" {
			hasQueue = true
		}
		if !hasOwnerWl && !hasDepWl && !hasQueue && !IsKueueManagedPod(pod) {
			ownerKind = ""
			rawOwnerName = ""
			podSetName = ""
		}
	}

	if rawWorkloadName == "" && ownerKind == "" {
		if s.cfg.ClusterName != "" {
			return PodWorkloadLinkage{ClusterName: s.cfg.ClusterName}
		}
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

	return PodWorkloadLinkage{
		ClusterName:      s.cfg.ClusterName,
		RawWorkloadName:  rawWorkloadName,
		OwnerKind:        ownerKind,
		RawOwnerName:     rawOwnerName,
		PodSetName:       podSetName,
		IsTAS:            isTAS,
		MultiKueueOrigin: mkOrigin,
	}
}

func mergePreservedPodLinkage(dst *ScrapedPodPayload, prev ScrapedPodPayload) {
	if dst.ClusterName == "" && prev.ClusterName != "" {
		dst.ClusterName = prev.ClusterName
	}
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

func (s *Scraper) observeScheduledRunningPodLocked(pod *corev1.Pod, now time.Time) *InfraEvent {
	key := pod.Namespace + "/" + pod.Name
	st, ok := s.podStates[key]
	if !ok {
		st = &trackedPodState{
			firstNoticeTime: now,
		}
		s.podStates[key] = st
	}
	if st.deleted {
		return nil
	}

	linkage := s.resolvePodWorkloadLinkageLocked(pod)
	payload := BuildScrapedPodPayloadWithLinkage(pod, st.firstNoticeTime, nil, linkage, s.hasher)
	if st.lastPayload.SchedulingTime != nil {
		payload.SchedulingTime = st.lastPayload.SchedulingTime
	}
	mergePreservedPodLinkage(&payload, st.lastPayload)
	digest := canonicalDigest(payload)

	if !st.emittedNew {
		st.emittedNew = true
		st.lastPayload = payload
		st.lastDigest = digest
		ev := s.newInfraEvent(now, EventNew, payload)
		return &ev
	}

	if st.lastDigest != digest {
		st.lastPayload = payload
		st.lastDigest = digest
		ev := s.newInfraEvent(now, EventUpdate, payload)
		return &ev
	}
	return nil
}

func (s *Scraper) handlePodWatchEvent(eventType watch.EventType, pod *corev1.Pod) {
	s.handlePodWatchEventAt(eventType, pod, time.Now().UTC(), false)
}

func (s *Scraper) handlePodWatchEventAt(eventType watch.EventType, pod *corev1.Pod, now time.Time, isInitialSync bool) {
	if pod == nil {
		return
	}

	// 1. If this Pod is a standalone Kueue-managed Pod (not owned by Job/JobSet/LWS/Deployment/Ray),
	// record it in workflows.json (skipping pre-t0 historical Succeeded/Failed tombstones during initial sync).
	if IsStandaloneKueuePod(pod) && !(isInitialSync && IsTerminalPod(pod)) {
		var hasAdmissionGate, hasTopologyGate bool
		for _, g := range pod.Spec.SchedulingGates {
			if g.Name == KueueAdmissionGateName {
				hasAdmissionGate = true
			} else if g.Name == KueueTopologyGateName {
				hasTopologyGate = true
			}
		}
		s.mu.Lock()
		wlState := s.determinePodWorkloadStateLocked(pod.Namespace, pod.Name, hasAdmissionGate, hasTopologyGate)
		linkMeta := s.registerWorkflowMultiKueueLocked("Pod", pod.Name, pod.Namespace, "v1", eventType, &pod.ObjectMeta, "")
		s.mu.Unlock()
		payload := SanitizeStandaloneKueuePod(pod, s.cfg.PauseImage, s.hasher)
		s.recordWorkflowEventWithLinkMeta(
			eventType,
			"Pod",
			pod.Name,
			pod.Namespace,
			pod.CreationTimestamp,
			ExtractLocalQueueName(pod),
			wlState,
			payload,
			nil,
			linkMeta,
			now,
		)
	}

	// 2. Track scheduled/running Pod lifecycle and completion/deletion time for infra.json.
	key := pod.Namespace + "/" + pod.Name
	var infraEvents []InfraEvent

	if eventType != watch.Deleted && IsScheduledAndRunningPod(pod) {
		s.ensurePodDeploymentOwnership(pod)
	}

	s.mu.Lock()
	if eventType != watch.Deleted {
		s.indexPodDeploymentOwnershipLocked(pod)
	}
	switch eventType {
	case watch.Added, watch.Modified:
		if IsScheduledAndRunningPod(pod) {
			if isInitialSync {
				st, ok := s.podStates[key]
				if !ok {
					st = &trackedPodState{
						firstNoticeTime: now,
					}
					s.podStates[key] = st
				}
				if !st.deleted {
					prev := st.lastPayload
					linkage := s.resolvePodWorkloadLinkageLocked(pod)
					st.lastPayload = BuildScrapedPodPayloadWithLinkage(pod, st.firstNoticeTime, nil, linkage, s.hasher)
					if prev.SchedulingTime != nil {
						st.lastPayload.SchedulingTime = prev.SchedulingTime
					}
					mergePreservedPodLinkage(&st.lastPayload, prev)
				}
			} else {
				// Real-time post-t0 pod watch: emit EventNew (and EventUpdate on placement/request change)
				// immediately at exact observation timestamp `now` instead of waiting for the next periodic tick.
				if ev := s.observeScheduledRunningPodLocked(pod, now); ev != nil {
					infraEvents = append(infraEvents, *ev)
				}
			}
		} else if !isInitialSync && (IsTerminalPod(pod) || (pod.DeletionTimestamp != nil && !pod.DeletionTimestamp.IsZero())) {
			// In both vanilla Kubernetes and chambers, Job/JobSet/PodGroup pods transition to
			// Succeeded/Failed when done while remaining in etcd; emit EventDeleted immediately
			// when a tracked running pod releases its node resources.
			st, ok := s.podStates[key]
			if ok && !st.deleted && (st.emittedNew || st.lastPayload.Placement != "") {
				endTime := ExtractPodEndTime(pod, now)
				linkage := s.resolvePodWorkloadLinkageLocked(pod)
				if !st.emittedNew {
					newPayload := st.lastPayload
					if newPayload.Name == "" {
						newPayload = BuildScrapedPodPayloadWithLinkage(pod, st.firstNoticeTime, nil, linkage, s.hasher)
					}
					st.emittedNew = true
					st.lastPayload = newPayload
					infraEvents = append(infraEvents, s.newInfraEvent(st.firstNoticeTime, EventNew, newPayload))
				}
				delPayload := BuildScrapedPodPayloadWithLinkage(pod, st.firstNoticeTime, &endTime, linkage, s.hasher)
				if delPayload.Placement == "" && st.lastPayload.Placement != "" {
					delPayload.Placement = st.lastPayload.Placement
				}
				if delPayload.SchedulingTime == nil && st.lastPayload.SchedulingTime != nil {
					delPayload.SchedulingTime = st.lastPayload.SchedulingTime
				}
				mergePreservedPodLinkage(&delPayload, st.lastPayload)
				st.deleted = true
				st.lastPayload = ScrapedPodPayload{}
				infraEvents = append(infraEvents, s.newInfraEvent(now, EventDeleted, delPayload))
			}
		}
	case watch.Deleted:
		st, ok := s.podStates[key]
		if !ok && pod.Spec.NodeName != "" && !IsTerminalPod(pod) {
			st = &trackedPodState{
				firstNoticeTime: now,
			}
			s.podStates[key] = st
		}
		if st != nil && !st.deleted && (st.emittedNew || pod.Spec.NodeName != "" || st.lastPayload.Placement != "") {
			delTime := ExtractPodEndTime(pod, now)
			linkage := s.resolvePodWorkloadLinkageLocked(pod)
			// If the pod ran and was deleted between periodic scrapes, emit its "New" event first
			// so its creation/placement is also present in infra.json.
			if !st.emittedNew {
				newPayload := st.lastPayload
				if newPayload.Name == "" {
					newPayload = BuildScrapedPodPayloadWithLinkage(pod, st.firstNoticeTime, nil, linkage, s.hasher)
				}
				st.emittedNew = true
				st.lastPayload = newPayload
				infraEvents = append(infraEvents, s.newInfraEvent(st.firstNoticeTime, EventNew, newPayload))
			}

			delPayload := BuildScrapedPodPayloadWithLinkage(pod, st.firstNoticeTime, &delTime, linkage, s.hasher)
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
		delete(s.podStates, key)
	}
	s.mu.Unlock()

	for _, ev := range infraEvents {
		if err := s.infraLog.Append(ev); err != nil {
			log.Printf("ERROR writing Pod watch event to %s: %v", s.cfg.InfraFile, err)
		}
	}
}

func (s *Scraper) determinePodWorkloadStateLocked(namespace, rawName string, hasAdmissionGate, hasTopologyGate bool) WorkloadState {
	if !hasAdmissionGate && !hasTopologyGate {
		return WorkloadStateAdmitted
	}
	if !hasAdmissionGate && hasTopologyGate {
		return WorkloadStateAdmissionInProgress
	}
	if st, ok := s.ownerStates["Pod/"+namespace+"/"+rawName]; ok && (st == WorkloadStateAdmitted || st == WorkloadStateAdmissionInProgress) {
		return WorkloadStateAdmissionInProgress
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
				st.ownerKind = kind
				st.ownerName = s.hasher.HashNameForKind(kind, rawName)
				st.ownerAPIVersion = apiVersion
				s.workloadToOwner[pbKey] = workloadOwnerRef{
					kind:       kind,
					name:       rawName,
					apiVersion: apiVersion,
				}
			}
			if st.prebuiltWorkloadName == "" {
				st.prebuiltWorkloadName = s.hasher.HashName(prebuiltWl)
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
			if mkMeta.assignedClusterName == "" && wlSt.assignedClusterName != "" {
				mkMeta.assignedClusterName = wlSt.assignedClusterName
			}
			if len(mkMeta.nominatedClusterNames) == 0 && len(wlSt.nominatedClusterNames) > 0 {
				mkMeta.nominatedClusterNames = slices.Clone(wlSt.nominatedClusterNames)
			}
			if origin == "" && wlSt.multiKueueOrigin != "" {
				origin = wlSt.multiKueueOrigin
			}
			if originUID == "" && wlSt.multiKueueOriginUID != "" {
				// Already hashed if coming from wlSt; handle below carefully.
				mkMeta.multiKueueOriginUID = wlSt.multiKueueOriginUID
			}
		}
		if origin == "" {
			origin = s.workloadOrigin[namespace+"/"+rawWl]
		}
	}
	if origin != "" && rawWl != "" && s.workloadOrigin[namespace+"/"+rawWl] == "" {
		s.workloadOrigin[namespace+"/"+rawWl] = origin
	}

	var hashedOriginUID string
	if originUID != "" {
		hashedOriginUID = s.hasher.HashName(originUID)
	} else if mkMeta.multiKueueOriginUID != "" {
		hashedOriginUID = mkMeta.multiKueueOriginUID
	} else if meta != nil && meta.GetUID() != "" &&
		(managedBy == KueueMultiKueueControllerName || mkMeta.assignedClusterName != "" || len(mkMeta.nominatedClusterNames) > 0) {
		hashedOriginUID = s.hasher.HashName(string(meta.GetUID()))
	}

	if eventType == watch.Deleted {
		if prebuiltWl != "" {
			delete(s.prebuiltWorkloadToOwner, namespace+"/"+prebuiltWl)
		}
		delete(s.ownerMultiKueue, wfKey)
	}

	return workflowLinkMeta{
		workloadName:          s.hasher.HashName(rawWl),
		prebuiltWorkloadName:  s.hasher.HashName(prebuiltWl),
		managedBy:             managedBy,
		assignedClusterName:   mkMeta.assignedClusterName,
		nominatedClusterNames: slices.Clone(mkMeta.nominatedClusterNames),
		multiKueueOrigin:      origin,
		multiKueueOriginUID:   hashedOriginUID,
	}
}

func (s *Scraper) enrichChildJobMultiKueueLocked(
	job *batchv1.Job,
	parentJobSet string,
	eventType watch.EventType,
	linkMeta *workflowLinkMeta,
) {
	if job == nil || linkMeta == nil {
		return
	}
	wfKey := "Job/" + job.Namespace + "/" + job.Name
	parentKey := ""
	if parentJobSet != "" {
		parentKey = "JobSet/" + job.Namespace + "/" + parentJobSet
	}

	rawWl := s.ownerToWorkload[wfKey]
	if rawWl == "" && parentKey != "" {
		rawWl = s.ownerToWorkload[parentKey]
	}
	if rawWl == "" && job.Spec.Template.Annotations != nil {
		rawWl = strings.TrimSpace(job.Spec.Template.Annotations[KueueWorkloadAnnot])
	}
	if rawWl != "" {
		if linkMeta.workloadName == "" {
			linkMeta.workloadName = s.hasher.HashName(rawWl)
		}
		if eventType != watch.Deleted && s.ownerToWorkload[wfKey] == "" {
			s.ownerToWorkload[wfKey] = rawWl
		}
		if linkMeta.multiKueueOrigin == "" {
			linkMeta.multiKueueOrigin = s.workloadOrigin[job.Namespace+"/"+rawWl]
		}
		if wlSt, ok := s.workloadStates[job.Namespace+"/"+rawWl]; ok {
			if linkMeta.assignedClusterName == "" && wlSt.assignedClusterName != "" {
				linkMeta.assignedClusterName = wlSt.assignedClusterName
			}
			if len(linkMeta.nominatedClusterNames) == 0 && len(wlSt.nominatedClusterNames) > 0 {
				linkMeta.nominatedClusterNames = slices.Clone(wlSt.nominatedClusterNames)
			}
			if linkMeta.multiKueueOrigin == "" && wlSt.multiKueueOrigin != "" {
				linkMeta.multiKueueOrigin = wlSt.multiKueueOrigin
			}
		}
	}
	if parentKey != "" {
		pMeta := s.ownerMultiKueue[parentKey]
		if linkMeta.assignedClusterName == "" && pMeta.assignedClusterName != "" {
			linkMeta.assignedClusterName = pMeta.assignedClusterName
		}
		if len(linkMeta.nominatedClusterNames) == 0 && len(pMeta.nominatedClusterNames) > 0 {
			linkMeta.nominatedClusterNames = slices.Clone(pMeta.nominatedClusterNames)
		}
		if linkMeta.multiKueueOrigin == "" && pMeta.multiKueueOrigin != "" {
			linkMeta.multiKueueOrigin = pMeta.multiKueueOrigin
		}
	}
}

func (s *Scraper) recordWorkflowEvent(
	watchType watch.EventType,
	kind string,
	rawName string,
	namespace string,
	creationTime metav1.Time,
	localQueueName string,
	workloadState WorkloadState,
	payload any,
	now time.Time,
) {
	s.recordWorkflowEventWithLinkMeta(
		watchType,
		kind,
		rawName,
		namespace,
		creationTime,
		localQueueName,
		workloadState,
		payload,
		nil,
		workflowLinkMeta{},
		now,
	)
}

func (s *Scraper) recordWorkflowEventWithMeta(
	watchType watch.EventType,
	kind string,
	rawName string,
	namespace string,
	creationTime metav1.Time,
	localQueueName string,
	workloadState WorkloadState,
	payload any,
	deployMeta *deploymentEventMeta,
	now time.Time,
) {
	s.recordWorkflowEventWithLinkMeta(
		watchType,
		kind,
		rawName,
		namespace,
		creationTime,
		localQueueName,
		workloadState,
		payload,
		deployMeta,
		workflowLinkMeta{},
		now,
	)
}

func (s *Scraper) recordWorkflowEventWithLinkMeta(
	watchType watch.EventType,
	kind string,
	rawName string,
	namespace string,
	creationTime metav1.Time,
	localQueueName string,
	workloadState WorkloadState,
	payload any,
	deployMeta *deploymentEventMeta,
	linkMeta workflowLinkMeta,
	now time.Time,
) {
	displayName := s.hasher.HashNameForKind(kind, rawName)
	digest := canonicalDigest(payload)

	s.mu.Lock()
	ev := s.recordWorkflowEventWithMetaLocked(
		watchType, kind, rawName, displayName, namespace, creationTime, localQueueName, workloadState, payload, digest, deployMeta, linkMeta, now,
	)
	s.mu.Unlock()

	if ev != nil {
		if err := s.workflowsLog.Append(*ev); err != nil {
			log.Printf("ERROR writing %s workflow event to %s: %v", kind, s.cfg.WorkflowsFile, err)
		}
	}
}

func (s *Scraper) applyWorkflowLinkMeta(dst *WorkflowPayload, lm workflowLinkMeta) {
	dst.ClusterName = s.cfg.ClusterName
	dst.WorkloadName = lm.workloadName
	dst.PrebuiltWorkloadName = lm.prebuiltWorkloadName
	dst.ManagedBy = lm.managedBy
	dst.AssignedClusterName = lm.assignedClusterName
	dst.NominatedClusterNames = slices.Clone(lm.nominatedClusterNames)
	dst.MultiKueueOrigin = lm.multiKueueOrigin
	dst.MultiKueueOriginUID = lm.multiKueueOriginUID
}

func (s *Scraper) recordWorkflowEventWithMetaLocked(
	watchType watch.EventType,
	kind string,
	rawName string,
	displayName string,
	namespace string,
	creationTime metav1.Time,
	localQueueName string,
	workloadState WorkloadState,
	payload any,
	digest string,
	deployMeta *deploymentEventMeta,
	linkMeta workflowLinkMeta,
	now time.Time,
) *WorkflowEvent {
	key := kind + "/" + namespace + "/" + rawName
	var ev *WorkflowEvent
	st, existed := s.workflowStates[key]
	switch watchType {
	case watch.Added, watch.Modified:
		if !existed {
			clonedLink := cloneWorkflowLinkMeta(linkMeta)
			newSt := &trackedWorkflowState{
				kind:           kind,
				name:           displayName,
				namespace:      namespace,
				creationTime:   creationTime,
				localQueueName: localQueueName,
				workloadState:  workloadState,
				lastDigest:     digest,
				lastPayload:    payload,
				linkMeta:       clonedLink,
			}
			wfPayload := WorkflowPayload{
				ObjectKind:     kind,
				Name:           displayName,
				Namespace:      namespace,
				CreationTime:   creationTime,
				LocalQueueName: localQueueName,
				Object:         payload,
			}
			s.applyWorkflowLinkMeta(&wfPayload, clonedLink)
			if deployMeta != nil {
				r := deployMeta.replicas
				rr := deployMeta.readyReplicas
				p := deployMeta.paused
				newSt.replicas = r
				newSt.hasReplicas = true
				newSt.readyReplicas = rr
				newSt.paused = p
				newSt.templateHash = deployMeta.templateHash
				newSt.strategySig = deployMeta.strategySig
				wfPayload.Replicas = &r
				wfPayload.ReadyReplicas = &rr
				wfPayload.Paused = &p
				wfPayload.TemplateHash = deployMeta.templateHash
			}
			s.workflowStates[key] = newSt
			ev = &WorkflowEvent{
				Timestamp:     now,
				EventType:     EventNew,
				ClusterName:   s.cfg.ClusterName,
				WorkloadState: workloadState,
				Payload:       wfPayload,
			}
		} else {
			mergedLink := mergeWorkflowLinkMeta(linkMeta, st.linkMeta)
			if st.lastDigest != digest || st.workloadState != workloadState || !workflowLinkMetaEqual(st.linkMeta, mergedLink) {
				if localQueueName == "" {
					localQueueName = st.localQueueName
				}
				var updateTypes []string
				if deployMeta != nil {
					if st.hasReplicas && deployMeta.replicas > st.replicas {
						updateTypes = append(updateTypes, DeploymentUpdateScaleUp)
					} else if st.hasReplicas && deployMeta.replicas < st.replicas {
						updateTypes = append(updateTypes, DeploymentUpdateScaleDown)
					}
					if st.templateHash != "" && deployMeta.templateHash != "" && deployMeta.templateHash != st.templateHash {
						updateTypes = append(updateTypes, DeploymentUpdateUpgrade)
					}
					if !st.paused && deployMeta.paused {
						updateTypes = append(updateTypes, DeploymentUpdatePaused)
					} else if st.paused && !deployMeta.paused {
						updateTypes = append(updateTypes, DeploymentUpdateResumed)
					}
					if st.strategySig != "" && deployMeta.strategySig != "" && deployMeta.strategySig != st.strategySig {
						updateTypes = append(updateTypes, DeploymentUpdateStrategyChange)
					}
					if st.workloadState != workloadState {
						updateTypes = append(updateTypes, DeploymentUpdateStateTransition)
					}
					st.replicas = deployMeta.replicas
					st.hasReplicas = true
					st.readyReplicas = deployMeta.readyReplicas
					st.paused = deployMeta.paused
					st.templateHash = deployMeta.templateHash
					st.strategySig = deployMeta.strategySig
				}
				st.lastDigest = digest
				st.lastPayload = payload
				st.localQueueName = localQueueName
				st.workloadState = workloadState
				st.linkMeta = cloneWorkflowLinkMeta(mergedLink)
				wfPayload := WorkflowPayload{
					ObjectKind:     kind,
					Name:           displayName,
					Namespace:      namespace,
					CreationTime:   creationTime,
					LocalQueueName: localQueueName,
					Object:         payload,
				}
				s.applyWorkflowLinkMeta(&wfPayload, mergedLink)
				if deployMeta != nil {
					r := deployMeta.replicas
					rr := deployMeta.readyReplicas
					p := deployMeta.paused
					wfPayload.Replicas = &r
					wfPayload.ReadyReplicas = &rr
					wfPayload.Paused = &p
					wfPayload.TemplateHash = deployMeta.templateHash
					wfPayload.UpdateTypes = updateTypes
				}
				ev = &WorkflowEvent{
					Timestamp:     now,
					EventType:     EventUpdate,
					ClusterName:   s.cfg.ClusterName,
					WorkloadState: workloadState,
					Payload:       wfPayload,
				}
			} else if deployMeta != nil {
				st.readyReplicas = deployMeta.readyReplicas
			}
		}
	case watch.Deleted:
		mergedLink := cloneWorkflowLinkMeta(linkMeta)
		if existed {
			if localQueueName == "" {
				localQueueName = st.localQueueName
			}
			if workloadState == "" {
				workloadState = st.workloadState
			}
			mergedLink = mergeWorkflowLinkMeta(linkMeta, st.linkMeta)
			delete(s.workflowStates, key)
		}
		if workloadState == "" {
			workloadState = WorkloadStateNotAdmitted
		}
		wfPayload := WorkflowPayload{
			ObjectKind:     kind,
			Name:           displayName,
			Namespace:      namespace,
			CreationTime:   creationTime,
			LocalQueueName: localQueueName,
			Object:         payload,
		}
		s.applyWorkflowLinkMeta(&wfPayload, mergedLink)
		if deployMeta != nil {
			r := deployMeta.replicas
			rr := deployMeta.readyReplicas
			p := deployMeta.paused
			wfPayload.Replicas = &r
			wfPayload.ReadyReplicas = &rr
			wfPayload.Paused = &p
			wfPayload.TemplateHash = deployMeta.templateHash
		} else if existed && st.hasReplicas {
			r := st.replicas
			rr := st.readyReplicas
			p := st.paused
			wfPayload.Replicas = &r
			wfPayload.ReadyReplicas = &rr
			wfPayload.Paused = &p
			wfPayload.TemplateHash = st.templateHash
		}
		ev = &WorkflowEvent{
			Timestamp:     now,
			EventType:     EventDeleted,
			ClusterName:   s.cfg.ClusterName,
			WorkloadState: workloadState,
			Payload:       wfPayload,
		}
	}
	return ev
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
		out.assignedClusterName = prev.assignedClusterName
	}
	if len(out.nominatedClusterNames) == 0 && len(prev.nominatedClusterNames) > 0 {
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

func isSystemNamespaceName(ns string) bool {
	switch ns {
	case "kube-system", "kube-public", "kube-node-lease", "kueue-system", "jobset-system", "infra-pods":
		return true
	default:
		return false
	}
}

func (s *Scraper) isNamespaceManagedWithoutQueueLocked(ns string) bool {
	if !s.manageJobsWithoutQueueName || isSystemNamespaceName(ns) {
		return false
	}
	if s.managedJobsNamespaceSelector != nil {
		lbls := s.namespaceLabels[ns]
		if len(lbls) == 0 {
			lbls = map[string]string{"kubernetes.io/metadata.name": ns}
		}
		return s.managedJobsNamespaceSelector.Matches(labels.Set(lbls))
	}
	return true
}

func hasKueueDomainEntry(m map[string]string) bool {
	for k := range m {
		if strings.HasPrefix(strings.ToLower(k), "kueue.x-k8s.io/") {
			return true
		}
	}
	return false
}

// isKueueManagedWorkflowLocked returns true if the workflow is managed by or targeted at Kueue
// (carries a queue name, any kueue.x-k8s.io/* label/annotation, a tracked Kueue parent or Workload,
// was already tracked, or manageJobsWithoutQueueName is enabled in a non-system namespace).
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

func (s *Scraper) handleJobWatchEvent(eventType watch.EventType, job *batchv1.Job) {
	s.handleJobWatchEventAt(eventType, job, time.Now().UTC(), false)
}

func (s *Scraper) handleJobWatchEventAt(eventType watch.EventType, job *batchv1.Job, now time.Time, isInitialSync bool) {
	if job == nil {
		return
	}
	lq := ExtractLocalQueueName(job)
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
	suspended := job.Spec.Suspend != nil && *job.Spec.Suspend
	wfKey := "Job/" + job.Namespace + "/" + job.Name

	s.mu.Lock()
	if parentJobSet != "" {
		if eventType == watch.Deleted {
			delete(s.jobToJobSet, job.Namespace+"/"+job.Name)
		} else {
			s.jobToJobSet[job.Namespace+"/"+job.Name] = parentJobSet
		}
	}
	_, alreadyTracked := s.workflowStates[wfKey]
	if isInitialSync && !alreadyTracked && isTerminalBatchJob(job) {
		s.mu.Unlock()
		return
	}
	parentManaged := false
	if parentJobSet != "" {
		if q, ok := s.jobSetQueues[job.Namespace+"/"+parentJobSet]; ok {
			parentManaged = true
			if lq == "" {
				lq = q
			}
		} else if _, parentTracked := s.workflowStates["JobSet/"+job.Namespace+"/"+parentJobSet]; parentTracked {
			parentManaged = true
		} else if _, parentWl := s.ownerToWorkload["JobSet/"+job.Namespace+"/"+parentJobSet]; parentWl {
			parentManaged = true
		}
	}
	if !s.isKueueManagedWorkflowLocked("Job", job.Namespace, job.Name, lq, parentManaged, &job.ObjectMeta, job.Spec.Template.Labels, job.Spec.Template.Annotations) {
		s.mu.Unlock()
		return
	}
	wlState := s.determineSuspendableWorkloadStateLocked("Job", job.Namespace, job.Name, suspended, parentJobSet)
	var managedBy string
	if job.Spec.ManagedBy != nil {
		managedBy = *job.Spec.ManagedBy
	}
	linkMeta := s.registerWorkflowMultiKueueLocked("Job", job.Name, job.Namespace, "batch/v1", eventType, &job.ObjectMeta, managedBy)
	s.enrichChildJobMultiKueueLocked(job, parentJobSet, eventType, &linkMeta)
	s.mu.Unlock()

	payload := SanitizeJob(job, s.cfg.PauseImage, s.hasher)
	s.recordWorkflowEventWithLinkMeta(eventType, "Job", job.Name, job.Namespace, job.CreationTimestamp, lq, wlState, payload, nil, linkMeta, now)
}

func (s *Scraper) handleJobSetWatchEvent(eventType watch.EventType, js *jobsetv1alpha2.JobSet) {
	s.handleJobSetWatchEventAt(eventType, js, time.Now().UTC(), false)
}

func (s *Scraper) handleJobSetWatchEventAt(eventType watch.EventType, js *jobsetv1alpha2.JobSet, now time.Time, isInitialSync bool) {
	if js == nil {
		return
	}
	lq := ExtractLocalQueueName(js)
	suspended := js.Spec.Suspend != nil && *js.Spec.Suspend
	wfKey := "JobSet/" + js.Namespace + "/" + js.Name

	var extraMaps []map[string]string
	for i := range js.Spec.ReplicatedJobs {
		rj := &js.Spec.ReplicatedJobs[i]
		extraMaps = append(extraMaps, rj.Template.Labels, rj.Template.Annotations, rj.Template.Spec.Template.Labels, rj.Template.Spec.Template.Annotations)
	}

	s.mu.Lock()
	if lq != "" {
		if eventType == watch.Deleted {
			delete(s.jobSetQueues, js.Namespace+"/"+js.Name)
		} else {
			s.jobSetQueues[js.Namespace+"/"+js.Name] = lq
		}
	}
	_, alreadyTracked := s.workflowStates[wfKey]
	if isInitialSync && !alreadyTracked && isTerminalJobSet(js) {
		s.mu.Unlock()
		return
	}
	if !s.isKueueManagedWorkflowLocked("JobSet", js.Namespace, js.Name, lq, false, &js.ObjectMeta, extraMaps...) {
		s.mu.Unlock()
		return
	}
	wlState := s.determineSuspendableWorkloadStateLocked("JobSet", js.Namespace, js.Name, suspended, "")
	var managedBy string
	if js.Spec.ManagedBy != nil {
		managedBy = *js.Spec.ManagedBy
	}
	linkMeta := s.registerWorkflowMultiKueueLocked("JobSet", js.Name, js.Namespace, jobsetv1alpha2.GroupVersion.String(), eventType, &js.ObjectMeta, managedBy)
	s.mu.Unlock()

	payload := SanitizeJobSet(js, s.cfg.PauseImage, s.hasher)
	s.recordWorkflowEventWithLinkMeta(eventType, "JobSet", js.Name, js.Namespace, js.CreationTimestamp, lq, wlState, payload, nil, linkMeta, now)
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

func (s *Scraper) clearDeploymentOwnershipLocked(oKey, depNS, depName, deletedUID string) {
	depNSName := depNS + "/" + depName
	if deletedUID != "" {
		s.deletedDeploymentUIDs[deletedUID] = depNSName
		delete(s.deploymentUIDToKey, deletedUID)
		if s.activeDeploymentUID[oKey] == deletedUID {
			delete(s.activeDeploymentUID, oKey)
		}
	} else {
		if curUID := s.activeDeploymentUID[oKey]; curUID != "" {
			s.deletedDeploymentUIDs[curUID] = depNSName
		}
		delete(s.activeDeploymentUID, oKey)
		for uid, v := range s.deploymentUIDToKey {
			if v == depNSName {
				s.deletedDeploymentUIDs[uid] = v
				delete(s.deploymentUIDToKey, uid)
			}
		}
	}
	delete(s.deploymentWlStates, oKey)
	delete(s.ownerStates, oKey)
	delete(s.ownerToWorkload, oKey)

	nsPrefix := depNS + "/"
	for rsKey, dn := range s.replicaSetToDeployment {
		if !strings.HasPrefix(rsKey, nsPrefix) || dn != depName {
			continue
		}
		rsUID := s.replicaSetToDeploymentUID[rsKey]
		if deletedUID == "" || rsUID == "" || rsUID == deletedUID {
			delete(s.replicaSetToDeployment, rsKey)
			delete(s.replicaSetToDeploymentUID, rsKey)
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

func (s *Scraper) handleDeploymentWatchEvent(eventType watch.EventType, deploy *appsv1.Deployment) {
	s.handleDeploymentWatchEventAt(eventType, deploy, time.Now().UTC())
}

func (s *Scraper) handleDeploymentWatchEventAt(eventType watch.EventType, deploy *appsv1.Deployment, now time.Time) {
	if deploy == nil || s.shouldSkipDeployment(deploy) {
		return
	}
	lq := ExtractDeploymentLocalQueueName(deploy)
	replicas := int32(1)
	if deploy.Spec.Replicas != nil {
		replicas = *deploy.Spec.Replicas
	}
	payload := SanitizeDeployment(deploy, s.cfg.PauseImage, s.hasher)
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
	displayName := s.hasher.HashNameForKind("Deployment", deploy.Name)
	digest := canonicalDigest(payload)

	oKey := "Deployment/" + deploy.Namespace + "/" + deploy.Name
	depUID := string(deploy.UID)
	s.mu.Lock()
	if eventType != watch.Deleted && depUID != "" {
		if prevUID := s.activeDeploymentUID[oKey]; prevUID != "" && prevUID != depUID {
			s.clearDeploymentOwnershipLocked(oKey, deploy.Namespace, deploy.Name, prevUID)
		}
		s.deploymentUIDToKey[depUID] = deploy.Namespace + "/" + deploy.Name
		s.activeDeploymentUID[oKey] = depUID
	}
	wlState := s.determineGroupWorkloadStateLocked("Deployment", deploy.Namespace, deploy.Name, deploy.Status.ReadyReplicas, deploy.Status.Replicas)
	// Kueue gates the pods of a queued Deployment, and of an unlabeled one when
	// manageJobsWithoutQueueName tracks it. Without a Workload, such a Deployment is still pending.
	queueManaged := lq != "" || s.isNamespaceManagedWithoutQueueLocked(deploy.Namespace)
	if queueManaged && wlState == WorkloadStateAdmissionInProgress && deploy.Status.ReadyReplicas == 0 {
		if _, hasOwnerWl := s.ownerStates[oKey]; !hasOwnerWl {
			wlState = WorkloadStateNotAdmitted
		}
	}
	if eventType == watch.Deleted {
		s.clearDeploymentOwnershipLocked(oKey, deploy.Namespace, deploy.Name, depUID)
	}
	linkMeta := s.registerWorkflowMultiKueueLocked("Deployment", deploy.Name, deploy.Namespace, "apps/v1", eventType, &deploy.ObjectMeta, "")
	ev := s.recordWorkflowEventWithMetaLocked(
		eventType, "Deployment", deploy.Name, displayName, deploy.Namespace, deploy.CreationTimestamp, lq, wlState, payload, digest, meta, linkMeta, now,
	)
	s.mu.Unlock()

	if ev != nil {
		if err := s.workflowsLog.Append(*ev); err != nil {
			log.Printf("ERROR writing Deployment workflow event to %s: %v", s.cfg.WorkflowsFile, err)
		}
	}
}

func (s *Scraper) handleLeaderWorkerSetWatchEvent(eventType watch.EventType, lws *leaderworkersetv1.LeaderWorkerSet) {
	s.handleLeaderWorkerSetWatchEventAt(eventType, lws, time.Now().UTC())
}

func (s *Scraper) handleLeaderWorkerSetWatchEventAt(eventType watch.EventType, lws *leaderworkersetv1.LeaderWorkerSet, now time.Time) {
	if lws == nil {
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
	if !s.isKueueManagedWorkflowLocked("LeaderWorkerSet", lws.Namespace, lws.Name, lq, false, &lws.ObjectMeta, extraMaps...) {
		s.mu.Unlock()
		return
	}
	wlState := s.determineGroupWorkloadStateLocked("LeaderWorkerSet", lws.Namespace, lws.Name, lws.Status.ReadyReplicas, lws.Status.Replicas)
	linkMeta := s.registerWorkflowMultiKueueLocked("LeaderWorkerSet", lws.Name, lws.Namespace, leaderworkersetv1.GroupVersion.String(), eventType, &lws.ObjectMeta, "")
	s.mu.Unlock()

	payload := SanitizeLeaderWorkerSet(lws, s.cfg.PauseImage, s.hasher)
	s.recordWorkflowEventWithLinkMeta(eventType, "LeaderWorkerSet", lws.Name, lws.Namespace, lws.CreationTimestamp, lq, wlState, payload, nil, linkMeta, now)
}

func (s *Scraper) handleRayJobWatchEvent(eventType watch.EventType, rj *rayv1.RayJob) {
	s.handleRayJobWatchEventAt(eventType, rj, time.Now().UTC(), false)
}

func (s *Scraper) handleRayJobWatchEventAt(eventType watch.EventType, rj *rayv1.RayJob, now time.Time, isInitialSync bool) {
	if rj == nil {
		return
	}
	lq := ExtractLocalQueueName(rj)
	wfKey := "RayJob/" + rj.Namespace + "/" + rj.Name
	s.mu.Lock()
	_, alreadyTracked := s.workflowStates[wfKey]
	if isInitialSync && !alreadyTracked && isTerminalRayJob(rj) {
		s.mu.Unlock()
		return
	}
	if !s.isKueueManagedWorkflowLocked("RayJob", rj.Namespace, rj.Name, lq, false, &rj.ObjectMeta) {
		s.mu.Unlock()
		return
	}
	wlState := s.determineSuspendableWorkloadStateLocked("RayJob", rj.Namespace, rj.Name, rj.Spec.Suspend, "")
	var managedBy string
	if rj.Spec.ManagedBy != nil {
		managedBy = *rj.Spec.ManagedBy
	}
	linkMeta := s.registerWorkflowMultiKueueLocked("RayJob", rj.Name, rj.Namespace, rayv1.GroupVersion.String(), eventType, &rj.ObjectMeta, managedBy)
	s.mu.Unlock()

	payload := SanitizeRayJob(rj, s.cfg.PauseImage, s.hasher)
	s.recordWorkflowEventWithLinkMeta(eventType, "RayJob", rj.Name, rj.Namespace, rj.CreationTimestamp, lq, wlState, payload, nil, linkMeta, now)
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
				s.podToReplicaSet[podKey] = ref.Name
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
	if rs == nil {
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
	if parentDeploy == "" {
		return
	}
	key := rs.Namespace + "/" + rs.Name
	s.mu.Lock()
	if eventType == watch.Deleted {
		delete(s.replicaSetToDeployment, key)
		delete(s.replicaSetToDeploymentUID, key)
	} else if parentDeployUID == "" || s.deletedDeploymentUIDs[parentDeployUID] == "" {
		s.replicaSetToDeployment[key] = parentDeploy
		if parentDeployUID != "" {
			s.replicaSetToDeploymentUID[key] = parentDeployUID
		} else {
			delete(s.replicaSetToDeploymentUID, key)
		}
		nsPrefix := rs.Namespace + "/"
		for podKey, rsName := range s.podToReplicaSet {
			if strings.HasPrefix(podKey, nsPrefix) && rsName == rs.Name {
				s.podToDeployment[podKey] = parentDeploy
				if parentDeployUID != "" {
					s.podToDeploymentUID[podKey] = parentDeployUID
				}
			}
		}
	}
	s.mu.Unlock()
}

func (s *Scraper) handleRayClusterWatchEvent(eventType watch.EventType, rc *rayv1.RayCluster) {
	s.handleRayClusterWatchEventAt(eventType, rc, time.Now().UTC())
}

func (s *Scraper) handleRayClusterWatchEventAt(eventType watch.EventType, rc *rayv1.RayCluster, now time.Time) {
	if rc == nil {
		return
	}
	lq := ExtractLocalQueueName(rc)
	var parentRayJob string
	for _, ref := range rc.OwnerReferences {
		if ref.Kind == "RayJob" {
			parentRayJob = ref.Name
			break
		}
	}
	suspended := rc.Spec.Suspend != nil && *rc.Spec.Suspend
	s.mu.Lock()
	parentManaged := false
	if parentRayJob != "" {
		if eventType == watch.Deleted {
			delete(s.rayClusterToRayJob, rc.Namespace+"/"+rc.Name)
		} else {
			s.rayClusterToRayJob[rc.Namespace+"/"+rc.Name] = parentRayJob
		}
		if _, pTracked := s.workflowStates["RayJob/"+rc.Namespace+"/"+parentRayJob]; pTracked {
			parentManaged = true
		} else if _, pWl := s.ownerToWorkload["RayJob/"+rc.Namespace+"/"+parentRayJob]; pWl {
			parentManaged = true
		}
	}
	if !s.isKueueManagedWorkflowLocked("RayCluster", rc.Namespace, rc.Name, lq, parentManaged, &rc.ObjectMeta) {
		s.mu.Unlock()
		return
	}
	wlState := s.determineSuspendableWorkloadStateLocked("RayCluster", rc.Namespace, rc.Name, suspended, "")
	var managedBy string
	if rc.Spec.ManagedBy != nil {
		managedBy = *rc.Spec.ManagedBy
	}
	linkMeta := s.registerWorkflowMultiKueueLocked("RayCluster", rc.Name, rc.Namespace, rayv1.GroupVersion.String(), eventType, &rc.ObjectMeta, managedBy)
	s.mu.Unlock()

	payload := SanitizeRayCluster(rc, s.cfg.PauseImage, s.hasher)
	s.recordWorkflowEventWithLinkMeta(eventType, "RayCluster", rc.Name, rc.Namespace, rc.CreationTimestamp, lq, wlState, payload, nil, linkMeta, now)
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

func (s *Scraper) handleRayJobUnstructured(eventType watch.EventType, u *unstructured.Unstructured) {
	s.handleRayJobUnstructuredAt(eventType, u, time.Now().UTC(), false)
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

func (s *Scraper) handleRayClusterUnstructured(eventType watch.EventType, u *unstructured.Unstructured) {
	s.handleRayClusterUnstructuredAt(eventType, u, time.Now().UTC(), false)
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
	// Format 1: schema.GroupVersionKind.String(), e.g. "apps/v1, Kind=StatefulSet" or "/v1, Kind=Pod"
	if gv, kindPart, ok := strings.Cut(trimmed, ", Kind="); ok {
		k := strings.TrimSpace(kindPart)
		apiVer := strings.TrimPrefix(strings.TrimSpace(gv), "/")
		return k, apiVer
	}
	// Format 2: dot-separated "Kind.version.group" or "Kind.version"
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
	// 1. Controller OwnerReferences always take precedence.
	for _, ref := range wl.OwnerReferences {
		if ref.Controller != nil && *ref.Controller {
			return ref.Kind, hasher.HashNameForKind(ref.Kind, ref.Name), ref.APIVersion
		}
	}
	// 2. Non-Pod OwnerReferences (e.g. LeaderWorkerSet and StatefulSet, which use SetOwnerReference
	//    on group Workloads alongside member Pod OwnerReferences) take precedence over PodGroup.
	for _, ref := range wl.OwnerReferences {
		if ref.Kind != "" && ref.Kind != "Pod" {
			return ref.Kind, hasher.HashNameForKind(ref.Kind, ref.Name), ref.APIVersion
		}
	}
	// 3. Explicit Kueue job-owner annotations (set by LWS/StatefulSet/MultiKueue controllers and
	//    retained even after Kubernetes GC removes OwnerReferences).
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
	// 4. Plain PodGroup Workloads (no higher-level controller/owner, though pod_controller may
	//    attach non-controller member Pod OwnerReferences).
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

// handleWorkloadWatchEvent processes a Kueue Workload event and emits Admitted,
// PartialExecution (when preempted), and FullExecution (when finished without preemption,
// or when clean completion wins a race against in-flight preemption) records into execution-time.json.
func (s *Scraper) handleWorkloadWatchEvent(eventType watch.EventType, wl *kueuev1beta2.Workload) {
	s.handleWorkloadWatchEventAt(eventType, wl, time.Now().UTC())
}

func (s *Scraper) recomputeDeploymentOwnerStateLocked(ownerKey string) {
	wlMap := s.deploymentWlStates[ownerKey]
	if len(wlMap) == 0 {
		delete(s.deploymentWlStates, ownerKey)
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

// isStaleDeploymentWorkloadLocked reports whether a pod Workload belongs to a deleted or superseded
// incarnation of the Deployment at ownerKey, using Deployment UIDs (never wall-clock timestamps).
// Additionally, a Finished=True (OwnerNotFound) Workload that is not already tracked in
// deploymentWlStates[ownerKey] is never allowed to repopulate ownerStates[ownerKey].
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
	}
	// Match standard ReplicaSet pod naming (<rsName>-<5char>) when ReplicaSet is already indexed.
	var bestRSLen int
	var matchedDeploy string
	var matchedDeployUID string
	rsPrefix := ns + "/"
	for rsKey, depName := range s.replicaSetToDeployment {
		if !strings.HasPrefix(rsKey, rsPrefix) || depName == "" {
			continue
		}
		rsName := rsKey[len(rsPrefix):]
		if strings.HasPrefix(rawPodName, rsName+"-") && len(rawPodName) > len(rsName)+1 && len(rsName) > bestRSLen {
			bestRSLen = len(rsName)
			matchedDeploy = depName
			matchedDeployUID = s.replicaSetToDeploymentUID[rsKey]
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

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	pod, err := kubeClient.CoreV1().Pods(ns).Get(ctx, rawPodName, metav1.GetOptions{})
	if err != nil || pod == nil {
		return "", ""
	}
	var rsOwner string
	var depOwner string
	var depOwnerUID string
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
	if depOwner == "" && rsOwner != "" {
		s.mu.Lock()
		depOwner = s.replicaSetToDeployment[ns+"/"+rsOwner]
		depOwnerUID = s.replicaSetToDeploymentUID[ns+"/"+rsOwner]
		s.mu.Unlock()
		if depOwner == "" {
			rsQueried = true
			var rs *appsv1.ReplicaSet
			rs, rsGetErr = kubeClient.AppsV1().ReplicaSets(ns).Get(ctx, rsOwner, metav1.GetOptions{})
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
		s.podToReplicaSet[podKey] = rsOwner
	}
	if depOwner != "" {
		if depOwnerUID == "" || s.deletedDeploymentUIDs[depOwnerUID] == "" {
			if rsOwner != "" {
				s.replicaSetToDeployment[ns+"/"+rsOwner] = depOwner
				if depOwnerUID != "" {
					s.replicaSetToDeploymentUID[ns+"/"+rsOwner] = depOwnerUID
				}
			}
			s.podToDeployment[podKey] = depOwner
			if depOwnerUID != "" {
				s.podToDeploymentUID[podKey] = depOwnerUID
			}
		}
	} else if rsOwner == "" || (rsQueried && rsGetErr == nil) {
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

func (s *Scraper) buildExecTimeEventLocked(
	now time.Time,
	eventType ExecutionEventType,
	wlState WorkloadState,
	execType string,
	st *workloadExecState,
	admittedAt time.Time,
	endTime *metav1.Time,
	durSec *float64,
	durStr string,
	preempted bool,
	interruptReason string,
	reason string,
	message string,
) ExecutionTimeEvent {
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
		Timestamp:     now,
		EventType:     eventType,
		ClusterName:   s.cfg.ClusterName,
		WorkloadState: wlState,
		Payload: ExecutionTimePayload{
			ExecutionType:             execType,
			ClusterName:               s.cfg.ClusterName,
			WorkloadName:              st.workloadName,
			WorkloadUID:               st.workloadUID,
			Namespace:                 st.namespace,
			OwnerKind:                 st.ownerKind,
			OwnerName:                 st.ownerName,
			OwnerAPIVersion:           st.ownerAPIVersion,
			LocalQueueName:            st.localQueueName,
			ClusterQueueName:          st.clusterQueueName,
			AssignedClusterName:       st.assignedClusterName,
			NominatedClusterNames:     nominated,
			MultiKueueOrigin:          st.multiKueueOrigin,
			MultiKueueOriginUID:       st.multiKueueOriginUID,
			PrebuiltWorkloadName:      st.prebuiltWorkloadName,
			AdmissionChecks:           admissionChecks,
			PriorityClassName:         st.priorityClassName,
			Priority:                  st.priority,
			PodSetAssignments:         podSetAssignments,
			UnhealthyNodes:            unhealthyNodes,
			CreationTime:              st.creationTime,
			AdmittedTime:              metav1.NewTime(admittedAt),
			EndTime:                   endTime,
			ExecutionDurationSeconds:  durSec,
			ExecutionDuration:         durStr,
			Preempted:                 preempted,
			PreemptionCount:           st.preemptionCount,
			InterruptionReason:        interruptReason,
			InterruptionCount:         st.interruptionCount,
			TrueDurationSeconds:       st.trueDurationSeconds,
			MissingDurationMultiplier: st.missingDurationMultiplier,
			Reason:                    reason,
			Message:                   message,
		},
	}
}

func (s *Scraper) handleDeletedWorkloadKeyLocked(key string, deletionTime *metav1.Time, now time.Time) *ExecutionTimeEvent {
	ownerRef, hasOwnerRef := s.workloadToOwner[key]
	st, hasSt := s.workloadStates[key]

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

		ev := s.buildExecTimeEventLocked(
			now,
			ExecutionEventPartial,
			WorkloadStateNotAdmitted,
			"Partial",
			st,
			admittedAt,
			&endMeta,
			&durSec,
			durStr,
			false,
			InterruptionReasonDeleted,
			"WorkloadDeleted",
			"Workload object was deleted while admitted and executing",
		)
		delEv = &ev
	}

	delete(s.workloadStates, key)
	delete(s.workloadToOwner, key)
	delete(s.workloadOrigin, key)
	delete(s.workloadIsTAS, key)
	delete(s.workloadPodSets, key)
	if hasOwnerRef && ownerRef.kind != "" && ownerRef.name != "" {
		parts := strings.SplitN(key, "/", 2)
		if len(parts) == 2 {
			ns, rawWlName := parts[0], parts[1]
			oKey := ownerRef.kind + "/" + ns + "/" + ownerRef.name
			ownerMatchedWl := s.ownerToWorkload[oKey] == rawWlName
			if ownerRef.podName != "" {
				pKey := ns + "/" + ownerRef.podName
				if s.ownerToWorkload["Pod/"+pKey] == rawWlName {
					delete(s.ownerToWorkload, "Pod/"+pKey)
				}
				delete(s.podToDeployment, pKey)
				delete(s.podToDeploymentUID, pKey)
				delete(s.podToReplicaSet, pKey)
				delete(s.nonDeploymentPods, pKey)
			}
			if ownerRef.kind == "Deployment" {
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
			} else if ownerMatchedWl {
				delete(s.ownerToWorkload, oKey)
				delete(s.ownerStates, oKey)
			}
		}
	}
	return delEv
}

func (s *Scraper) handleWorkloadWatchEventAt(eventType watch.EventType, wl *kueuev1beta2.Workload, now time.Time) {
	if wl == nil {
		return
	}
	key := wl.Namespace + "/" + wl.Name
	s.mu.Lock()
	if prevUID, skipped := s.preFinishedWorkloads[key]; skipped {
		if eventType == watch.Deleted {
			delete(s.preFinishedWorkloads, key)
			s.mu.Unlock()
			return
		}
		if string(wl.UID) == prevUID {
			s.mu.Unlock()
			return
		}
		// Workload name was recreated with a new UID; resume tracking normally.
		delete(s.preFinishedWorkloads, key)
	}
	s.mu.Unlock()
	if eventType == watch.Deleted {
		s.mu.Lock()
		delEv := s.handleDeletedWorkloadKeyLocked(key, wl.DeletionTimestamp, now)
		s.mu.Unlock()
		if delEv != nil && s.execTimeLog != nil {
			if err := s.execTimeLog.Append(*delEv); err != nil {
				log.Printf("ERROR writing deleted workload PartialExecution event to %s: %v", s.cfg.ExecutionTimeFile, err)
			}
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
		} else if existing, ok := s.workloadStates[key]; ok && existing.rawOwnerKind != "" && existing.rawOwnerName != "" {
			rawOwnerKind = existing.rawOwnerKind
			rawOwnerName = existing.rawOwnerName
			rawOwnerAPIVersion = existing.rawOwnerAPIVersion
		}
		s.mu.Unlock()
	}
	if (rawOwnerKind == "" || rawOwnerName == "") && multiKueueOrigin == "" {
		return
	}

	var ownerKind, ownerName, ownerAPIVersion string
	var rawPodOwnerName string
	var rawOwnerUID string
	if rawOwnerKind != "" && rawOwnerName != "" {
		ownerKind, ownerName, ownerAPIVersion = resolveWorkloadOwner(wl, s.hasher)
		if ownerKind == "" || ownerName == "" {
			ownerKind = rawOwnerKind
			ownerName = s.hasher.HashNameForKind(rawOwnerKind, rawOwnerName)
			ownerAPIVersion = rawOwnerAPIVersion
		}
		if rawOwnerKind == "Pod" {
			rawPodOwnerName = rawOwnerName
			if depName, depUID := s.resolveDeploymentOwnerForPodWorkload(wl.Namespace, rawOwnerName, wl); depName != "" {
				rawOwnerKind = "Deployment"
				rawOwnerName = depName
				rawOwnerUID = depUID
				ownerKind = "Deployment"
				ownerName = s.hasher.HashNameForKind("Deployment", depName)
				ownerAPIVersion = "apps/v1"
			}
		}
	}
	var ownerKey string
	if rawOwnerKind != "" && rawOwnerName != "" {
		ownerKey = rawOwnerKind + "/" + wl.Namespace + "/" + rawOwnerName
	}
	workloadName := s.hasher.HashName(wl.Name)
	workloadUID := s.hasher.HashName(string(wl.UID))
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

	admittedCond := apimeta.FindStatusCondition(wl.Status.Conditions, kueuev1beta2.WorkloadAdmitted)
	quotaReservedCond := apimeta.FindStatusCondition(wl.Status.Conditions, kueuev1beta2.WorkloadQuotaReserved)
	preemptedCond := apimeta.FindStatusCondition(wl.Status.Conditions, kueuev1beta2.WorkloadPreempted)
	evictedCond := apimeta.FindStatusCondition(wl.Status.Conditions, kueuev1beta2.WorkloadEvicted)
	finishedCond := apimeta.FindStatusCondition(wl.Status.Conditions, kueuev1beta2.WorkloadFinished)

	isAdmitted := admittedCond != nil && admittedCond.Status == metav1.ConditionTrue
	isEvicted := evictedCond != nil && evictedCond.Status == metav1.ConditionTrue
	isPreempted := false
	var interruptTime time.Time
	var interruptReason, interruptMsg, interruptionCategory string

	if preemptedCond != nil && preemptedCond.Status == metav1.ConditionTrue {
		isPreempted = true
		interruptTime = preemptedCond.LastTransitionTime.Time.UTC()
		interruptReason = preemptedCond.Reason
		interruptMsg = preemptedCond.Message
		interruptionCategory = InterruptionReasonPreempted
	} else if isEvicted &&
		(evictedCond.Reason == kueuev1beta2.WorkloadEvictedByPreemption || strings.Contains(evictedCond.Reason, "Preempt")) {
		isPreempted = true
		interruptTime = evictedCond.LastTransitionTime.Time.UTC()
		interruptReason = evictedCond.Reason
		interruptMsg = evictedCond.Message
		interruptionCategory = InterruptionReasonPreempted
	} else if isEvicted {
		interruptTime = evictedCond.LastTransitionTime.Time.UTC()
		interruptReason = evictedCond.Reason
		interruptMsg = evictedCond.Message
		switch {
		case evictedCond.Reason == kueuev1beta2.WorkloadEvictedDueToNodeFailures ||
			strings.Contains(evictedCond.Reason, "NodeFailure") ||
			strings.Contains(evictedCond.Reason, "FailedNode"):
			interruptionCategory = InterruptionReasonNodeFailure
		case evictedCond.Reason == kueuev1beta2.WorkloadEvictedByPodsReadyTimeout ||
			strings.Contains(evictedCond.Reason, "PodsReadyTimeout") ||
			strings.Contains(evictedCond.Reason, "RequeuingLimitExceeded"):
			interruptionCategory = InterruptionReasonPodsReadyTimeout
		default:
			interruptionCategory = InterruptionReasonEvicted
		}
	}
	isFinished := finishedCond != nil && finishedCond.Status == metav1.ConditionTrue

	var events []ExecutionTimeEvent

	isOwnerNotFound := isFinished && finishedCond.Reason == kueuev1beta2.WorkloadFinishedReasonOwnerNotFound

	s.mu.Lock()
	staleDeploymentWl := rawOwnerKind == "Deployment" && s.isStaleDeploymentWorkloadLocked(ownerKey, rawOwnerUID, wl, isOwnerNotFound)
	if ownerKey != "" {
		if !staleDeploymentWl {
			s.ownerToWorkload[ownerKey] = wl.Name
		}
		s.workloadToOwner[key] = workloadOwnerRef{kind: rawOwnerKind, name: rawOwnerName, apiVersion: rawOwnerAPIVersion, podName: rawPodOwnerName}
	}
	for _, ref := range wl.OwnerReferences {
		if ref.Kind != "" && ref.Name != "" {
			s.ownerToWorkload[ref.Kind+"/"+wl.Namespace+"/"+ref.Name] = wl.Name
		}
	}
	s.workloadIsTAS[key] = usesTAS
	if len(podSetNames) > 0 {
		s.workloadPodSets[key] = podSetNames
	}
	if multiKueueOrigin != "" {
		s.workloadOrigin[key] = multiKueueOrigin
	}
	ownerUnsuspended := isAdmitted
	var wfLinkMeta workflowLinkMeta
	if ownerKey != "" {
		if wfSt, ok := s.workflowStates[ownerKey]; ok {
			wfLinkMeta = wfSt.linkMeta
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
	}
	// Allow FullExecution when Finished=True transitioned cleanly (Reason == Succeeded, or Workload
	// completed without pods/owner being suspended) even when Preempted=True remains latched on wl.Status.Conditions.
	finishedCleanly := isFinished && (finishedCond.Reason == kueuev1beta2.WorkloadFinishedReasonSucceeded ||
		(ownerUnsuspended &&
			finishedCond.Reason != kueuev1beta2.WorkloadFinishedReasonFailed &&
			finishedCond.Reason != kueuev1beta2.WorkloadFinishedReasonOwnerNotFound &&
			finishedCond.Reason != kueuev1beta2.WorkloadFinishedReasonOutOfSync))

	var thisWlState WorkloadState
	switch {
	case finishedCleanly:
		thisWlState = WorkloadStateAdmitted
	case isPreempted || isEvicted || (isFinished && !finishedCleanly):
		thisWlState = WorkloadStateNotAdmitted
	case isAdmitted:
		thisWlState = WorkloadStateAdmitted
	case (quotaReservedCond != nil && quotaReservedCond.Status == metav1.ConditionTrue) || wl.Status.Admission != nil:
		thisWlState = WorkloadStateAdmissionInProgress
	default:
		thisWlState = WorkloadStateNotAdmitted
	}
	if ownerKey != "" {
		if rawOwnerKind == "Deployment" {
			if !staleDeploymentWl {
				wlMap, exists := s.deploymentWlStates[ownerKey]
				if !exists {
					wlMap = make(map[string]WorkloadState)
					s.deploymentWlStates[ownerKey] = wlMap
				}
				wlMap[wl.Name] = thisWlState
				s.recomputeDeploymentOwnerStateLocked(ownerKey)
			}
		} else {
			s.ownerStates[ownerKey] = thisWlState
		}
	}

	st, ok := s.workloadStates[key]
	if !ok {
		st = &workloadExecState{
			recordedPartialKeys: make(map[string]bool),
		}
		s.workloadStates[key] = st
	}
	st.workloadName = workloadName
	if workloadUID != "" {
		st.workloadUID = workloadUID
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
	if ownerKind != "" {
		st.ownerKind = ownerKind
	}
	if ownerName != "" {
		st.ownerName = ownerName
	}
	if ownerAPIVersion != "" {
		st.ownerAPIVersion = ownerAPIVersion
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
		st.multiKueueOriginUID = s.hasher.HashName(originUID)
	} else if st.multiKueueOriginUID == "" && wfLinkMeta.multiKueueOriginUID != "" {
		st.multiKueueOriginUID = wfLinkMeta.multiKueueOriginUID
	}
	if prebuiltWl != "" {
		st.prebuiltWorkloadName = s.hasher.HashName(prebuiltWl)
	} else if st.prebuiltWorkloadName == "" && wfLinkMeta.prebuiltWorkloadName != "" {
		st.prebuiltWorkloadName = wfLinkMeta.prebuiltWorkloadName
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
	if ownerKey != "" {
		mkOwner := s.ownerMultiKueue[ownerKey]
		mkOwner.workloadName = st.workloadName
		if st.assignedClusterName != "" {
			mkOwner.assignedClusterName = st.assignedClusterName
		}
		if len(st.nominatedClusterNames) > 0 {
			mkOwner.nominatedClusterNames = slices.Clone(st.nominatedClusterNames)
		}
		if st.multiKueueOrigin != "" {
			mkOwner.multiKueueOrigin = st.multiKueueOrigin
		}
		if st.multiKueueOriginUID != "" {
			mkOwner.multiKueueOriginUID = st.multiKueueOriginUID
		}
		if st.prebuiltWorkloadName != "" {
			mkOwner.prebuiltWorkloadName = st.prebuiltWorkloadName
		}
		s.ownerMultiKueue[ownerKey] = mkOwner
	}

	hasAccumulatedPast := wl.Status.AccumulatedPastExecutionTimeSeconds != nil && *wl.Status.AccumulatedPastExecutionTimeSeconds > 0
	evictedFromExecution := isEvicted && (evictedCond.Reason == kueuev1beta2.WorkloadEvictedDueToNodeFailures ||
		evictedCond.Reason == kueuev1beta2.WorkloadEvictedByPodsReadyTimeout ||
		evictedCond.Reason == kueuev1beta2.WorkloadEvictedByPreemption ||
		strings.Contains(evictedCond.Reason, "NodeFailure") ||
		strings.Contains(evictedCond.Reason, "FailedNode") ||
		strings.Contains(evictedCond.Reason, "PodsReadyTimeout") ||
		strings.Contains(evictedCond.Reason, "Preempt"))
	hadRevokedReservation := admittedCond != nil && admittedCond.Reason == kueuev1beta2.WorkloadAdmittedReasonNoReservation

	wasEverAdmitted := isAdmitted ||
		!st.currentAdmittedTime.IsZero() ||
		!st.lastAdmittedTime.IsZero() ||
		(admittedCond != nil && admittedCond.Status == metav1.ConditionTrue && !admittedCond.LastTransitionTime.IsZero()) ||
		hasAccumulatedPast ||
		isPreempted ||
		evictedFromExecution ||
		hadRevokedReservation

	if interruptionCategory == "" && isFinished && !finishedCleanly && wasEverAdmitted {
		if finishedCond.Reason == kueuev1beta2.WorkloadFinishedReasonOwnerNotFound {
			interruptionCategory = InterruptionReasonDeleted
		} else {
			interruptionCategory = InterruptionReasonFailed
		}
		interruptTime = finishedCond.LastTransitionTime.Time.UTC()
		interruptReason = finishedCond.Reason
		interruptMsg = finishedCond.Message
	}

	// 1. Check if Workload is currently Admitted.
	// During Kueue's two-phase eviction, Evicted=True / Preempted=True are set before pods
	// terminate and before Admitted flips to False; skip emitting Admitted while eviction is active.
	evictionActive := isPreempted || isEvicted || (isFinished && !finishedCleanly)
	if isAdmitted && !evictionActive && !st.recordedFull && !st.recordedTerminalFailure {
		admittedAt := admittedCond.LastTransitionTime.Time.UTC()
		if admittedAt.IsZero() {
			admittedAt = now
		}
		alreadyRecorded := !st.lastRecordedAdmittedTime.IsZero() && admittedAt.Equal(st.lastRecordedAdmittedTime)
		alreadyConsumedByInterruption := st.interruptionCount > 0 && !st.lastAdmittedTime.IsZero() && admittedAt.Equal(st.lastAdmittedTime)
		if !alreadyRecorded && !alreadyConsumedByInterruption {
			st.currentlyAdmitted = true
			st.currentAdmittedTime = admittedAt
			st.lastAdmittedTime = admittedAt
			st.lastRecordedAdmittedTime = admittedAt
			events = append(events, s.buildExecTimeEventLocked(
				now,
				ExecutionEventAdmitted,
				WorkloadStateAdmitted,
				"",
				st,
				admittedAt,
				nil,
				nil,
				"",
				false,
				"",
				admittedCond.Reason,
				s.sanitizeConditionMessage(admittedCond.Message),
			))
		}
	}

	// 2. Check if Workload execution was interrupted (Preempted, NodeFailure, PodsReadyTimeout, Evicted, or Failed)
	// -> record Partial Execution ONLY when the workload was actually admitted (never for pending AdmissionCheck/Deactivated evictions).
	if interruptionCategory != "" && wasEverAdmitted && !finishedCleanly && !st.recordedFull && !st.recordedTerminalFailure {
		if interruptTime.IsZero() {
			interruptTime = now
		}
		admittedAt := st.currentAdmittedTime
		observedAdmittedAt := !admittedAt.IsZero()
		if !observedAdmittedAt && isAdmitted && !admittedCond.LastTransitionTime.IsZero() {
			cand := admittedCond.LastTransitionTime.Time.UTC()
			if st.interruptionCount == 0 || !cand.Equal(st.lastAdmittedTime) {
				admittedAt = cand
				observedAdmittedAt = true
			}
		}
		canMeasureInterruption := observedAdmittedAt || hasAccumulatedPast || isFinished
		partialKey := interruptTime.Format(time.RFC3339Nano) + "/" + interruptionCategory + "/" + interruptReason
		if !st.recordedPartialKeys[partialKey] {
			st.recordedPartialKeys[partialKey] = true
			if canMeasureInterruption {
				st.interruptionCount++
				if isPreempted {
					st.preemptionCount++
				}
				if isFinished && !finishedCleanly {
					st.recordedTerminalFailure = true
				}
				if observedAdmittedAt && st.currentAdmittedTime.IsZero() {
					st.lastAdmittedTime = admittedAt
				}
				if !observedAdmittedAt {
					if st.interruptionCount == 1 {
						if hasAccumulatedPast {
							admittedAt = interruptTime.Add(-time.Duration(*wl.Status.AccumulatedPastExecutionTimeSeconds) * time.Second)
						} else if admittedCond != nil && admittedCond.Status == metav1.ConditionTrue && !admittedCond.LastTransitionTime.IsZero() && !admittedCond.LastTransitionTime.Time.After(interruptTime) {
							admittedAt = admittedCond.LastTransitionTime.Time.UTC()
						} else if isFinished && !wl.CreationTimestamp.IsZero() && !wl.CreationTimestamp.Time.After(interruptTime) {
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

				st.currentlyAdmitted = isAdmitted
				st.currentAdmittedTime = time.Time{}

				events = append(events, s.buildExecTimeEventLocked(
					now,
					ExecutionEventPartial,
					WorkloadStateNotAdmitted,
					"Partial",
					st,
					admittedAt,
					&endMetaTime,
					&durSec,
					durStr,
					isPreempted,
					interruptionCategory,
					interruptReason,
					s.sanitizeConditionMessage(interruptMsg),
				))
			} else {
				st.currentlyAdmitted = isAdmitted
				st.currentAdmittedTime = time.Time{}
			}
		}
	}

	// 3. Check if Workload Finished cleanly -> record Full Execution.
	if isFinished && finishedCleanly && !st.recordedFull {
		finishedAt := finishedCond.LastTransitionTime.Time.UTC()
		if finishedAt.IsZero() {
			finishedAt = now
		}

		admittedAt := st.currentAdmittedTime
		if admittedAt.IsZero() {
			admittedAt = st.lastAdmittedTime
		}
		if admittedAt.IsZero() {
			if admittedCond != nil && !admittedCond.LastTransitionTime.IsZero() {
				admittedAt = admittedCond.LastTransitionTime.Time.UTC()
			} else if !wl.CreationTimestamp.IsZero() {
				admittedAt = wl.CreationTimestamp.Time.UTC()
			} else {
				admittedAt = finishedAt
			}
		}

		// If the workload was admitted and finished before its admission was separately observed,
		// emit the admission event first.
		if st.lastRecordedAdmittedTime.IsZero() {
			st.lastAdmittedTime = admittedAt
			st.lastRecordedAdmittedTime = admittedAt
			events = append(events, s.buildExecTimeEventLocked(
				now,
				ExecutionEventAdmitted,
				WorkloadStateAdmitted,
				"",
				st,
				admittedAt,
				nil,
				nil,
				"",
				false,
				"",
				"Admitted",
				"",
			))
		}

		durSec := finishedAt.Sub(admittedAt).Seconds()
		if durSec < 0 {
			durSec = 0
		}
		durStr := time.Duration(durSec * float64(time.Second)).Round(time.Millisecond).String()
		endMetaTime := metav1.NewTime(finishedAt)

		st.recordedFull = true
		st.currentlyAdmitted = isAdmitted

		events = append(events, s.buildExecTimeEventLocked(
			now,
			ExecutionEventFull,
			WorkloadStateAdmitted,
			"Full",
			st,
			admittedAt,
			&endMetaTime,
			&durSec,
			durStr,
			false,
			"",
			finishedCond.Reason,
			s.sanitizeConditionMessage(finishedCond.Message),
		))
	}

	if !isAdmitted && !st.recordedFull {
		st.currentlyAdmitted = false
		st.currentAdmittedTime = time.Time{}
	}
	s.mu.Unlock()

	for _, ev := range events {
		if err := s.execTimeLog.Append(ev); err != nil {
			log.Printf("ERROR writing Workload execution event to %s: %v", s.cfg.ExecutionTimeFile, err)
		}
	}
}

// sanitizeConditionMessage omits free-form Kubernetes/Kueue condition messages when
// --hash-names is enabled because messages can embed raw UIDs, JobUIDs, pod/node names,
// or application error strings while structured Reason and InterruptionReason stay intact.
func (s *Scraper) sanitizeConditionMessage(msg string) string {
	if s.hasher != nil && s.hasher.IsEnabled() {
		return ""
	}
	return msg
}

func parsePositiveFloatAnnotation(ann map[string]string, key string) *float64 {
	if len(ann) == 0 {
		return nil
	}
	raw := strings.TrimSpace(ann[key])
	if raw == "" {
		return nil
	}
	raw = strings.TrimSuffix(raw, "s")
	v, err := strconv.ParseFloat(raw, 64)
	if err != nil || v <= 0 {
		return nil
	}
	return &v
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
	strVal = strings.TrimSuffix(strings.TrimSpace(strVal), "s")
	f, err := strconv.ParseFloat(strVal, 64)
	if err != nil || f <= 0 {
		return nil
	}
	return &f
}

// flushInFlightWorkloadsAsPartial emits PartialExecution (interruptionReason="ScrapeEnded")
// for any Workload that was Admitted and still running when scraping terminated, so downstream
// replay knows the observed elapsed duration up to scrape cutoff and can scale/override it.
func (s *Scraper) flushInFlightWorkloadsAsPartial(shutdownTime time.Time) {
	if s.execTimeLog == nil {
		return
	}
	now := shutdownTime.UTC()
	var events []ExecutionTimeEvent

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

		events = append(events, s.buildExecTimeEventLocked(
			now,
			ExecutionEventPartial,
			WorkloadStateAdmitted,
			"Partial",
			st,
			st.currentAdmittedTime,
			&endMeta,
			&durSec,
			durStr,
			false,
			InterruptionReasonScrapeEnded,
			InterruptionReasonScrapeEnded,
			"Workload was still admitted and executing when cluster-scraper stopped",
		))
	}
	s.mu.Unlock()

	for _, ev := range events {
		if err := s.execTimeLog.Append(ev); err != nil {
			log.Printf("ERROR writing ScrapeEnded partial execution event to %s: %v", s.cfg.ExecutionTimeFile, err)
		}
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

func (s *Scraper) preindexInitialDeploymentOwnership(ctx context.Context) {
	if s.kubeClient == nil || ctx.Err() != nil {
		return
	}
	if depList, err := s.kubeClient.AppsV1().Deployments("").List(ctx, metav1.ListOptions{}); err == nil && depList != nil {
		s.mu.Lock()
		for i := range depList.Items {
			d := &depList.Items[i]
			if d.UID != "" {
				s.deploymentUIDToKey[string(d.UID)] = d.Namespace + "/" + d.Name
				s.activeDeploymentUID["Deployment/"+d.Namespace+"/"+d.Name] = string(d.UID)
			}
		}
		s.mu.Unlock()
	}
	if rsList, err := s.kubeClient.AppsV1().ReplicaSets("").List(ctx, metav1.ListOptions{}); err == nil && rsList != nil {
		s.mu.Lock()
		for i := range rsList.Items {
			rs := &rsList.Items[i]
			for _, ref := range rs.OwnerReferences {
				if ref.Kind == "Deployment" && ref.Name != "" {
					rsKey := rs.Namespace + "/" + rs.Name
					s.replicaSetToDeployment[rsKey] = ref.Name
					if ref.UID != "" {
						s.replicaSetToDeploymentUID[rsKey] = string(ref.UID)
					}
					break
				}
			}
		}
		s.mu.Unlock()
	}
	if podList, err := s.kubeClient.CoreV1().Pods("").List(ctx, metav1.ListOptions{}); err == nil && podList != nil {
		s.mu.Lock()
		for i := range podList.Items {
			s.indexPodDeploymentOwnershipLocked(&podList.Items[i])
		}
		s.mu.Unlock()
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
	for i := range list.Items {
		wl := &list.Items[i]
		// Skip historical Workloads that already reached Finished=True prior to scrape start t0 so
		// their pre-t0 runs do not contaminate execution-time.json or duration imputation.
		if apimeta.IsStatusConditionTrue(wl.Status.Conditions, kueuev1beta2.WorkloadFinished) {
			key := wl.Namespace + "/" + wl.Name
			s.mu.Lock()
			s.preFinishedWorkloads[key] = string(wl.UID)
			s.mu.Unlock()
			continue
		}
		s.handleWorkloadWatchEventAt(watch.Added, wl, now)
	}
	if list.ResourceVersion != "" {
		return list.ResourceVersion
	}
	return "0"
}

func (s *Scraper) syncInitialJobSets(ctx context.Context, now time.Time) string {
	if s.jobsetClient == nil || ctx.Err() != nil {
		return ""
	}
	list, err := s.jobsetClient.JobsetV1alpha2().JobSets("").List(ctx, metav1.ListOptions{})
	if err != nil {
		if !apierrors.IsNotFound(err) {
			log.Printf("WARN failed to list JobSets at startup: %v", err)
		}
		return ""
	}
	sort.Slice(list.Items, func(i, j int) bool {
		return compareMetaOrder(&list.Items[i], &list.Items[j])
	})
	for i := range list.Items {
		s.handleJobSetWatchEventAt(watch.Added, &list.Items[i], now, true)
	}
	if list.ResourceVersion != "" {
		return list.ResourceVersion
	}
	return "0"
}

func (s *Scraper) syncInitialJobs(ctx context.Context, now time.Time) string {
	if s.kubeClient == nil || ctx.Err() != nil {
		return ""
	}
	list, err := s.kubeClient.BatchV1().Jobs("").List(ctx, metav1.ListOptions{})
	if err != nil {
		log.Printf("WARN failed to list Jobs at startup: %v", err)
		return ""
	}
	sort.Slice(list.Items, func(i, j int) bool {
		return compareMetaOrder(&list.Items[i], &list.Items[j])
	})
	for i := range list.Items {
		s.handleJobWatchEventAt(watch.Added, &list.Items[i], now, true)
	}
	if list.ResourceVersion != "" {
		return list.ResourceVersion
	}
	return "0"
}

func (s *Scraper) syncInitialDeployments(ctx context.Context, now time.Time) string {
	if s.kubeClient == nil || ctx.Err() != nil {
		return ""
	}
	list, err := s.kubeClient.AppsV1().Deployments("").List(ctx, metav1.ListOptions{})
	if err != nil {
		log.Printf("WARN failed to list Deployments at startup: %v", err)
		return ""
	}
	sort.Slice(list.Items, func(i, j int) bool {
		return compareMetaOrder(&list.Items[i], &list.Items[j])
	})
	for i := range list.Items {
		s.handleDeploymentWatchEventAt(watch.Added, &list.Items[i], now)
	}
	if list.ResourceVersion != "" {
		return list.ResourceVersion
	}
	return "0"
}

func (s *Scraper) syncInitialReplicaSets(ctx context.Context) string {
	if s.kubeClient == nil || ctx.Err() != nil {
		return ""
	}
	list, err := s.kubeClient.AppsV1().ReplicaSets("").List(ctx, metav1.ListOptions{})
	if err != nil {
		log.Printf("WARN failed to list ReplicaSets at startup: %v", err)
		return ""
	}
	for i := range list.Items {
		s.handleReplicaSetWatchEvent(watch.Added, &list.Items[i])
	}
	if list.ResourceVersion != "" {
		return list.ResourceVersion
	}
	return "0"
}

func (s *Scraper) syncInitialPods(ctx context.Context, now time.Time) (string, []corev1.Pod) {
	if s.kubeClient == nil || ctx.Err() != nil {
		return "", nil
	}
	list, err := s.kubeClient.CoreV1().Pods("").List(ctx, metav1.ListOptions{})
	if err != nil {
		log.Printf("WARN failed to list Pods at startup: %v", err)
		return "", nil
	}
	sort.Slice(list.Items, func(i, j int) bool {
		return compareMetaOrder(&list.Items[i], &list.Items[j])
	})
	for i := range list.Items {
		s.handlePodWatchEventAt(watch.Added, &list.Items[i], now, true)
	}
	if list.ResourceVersion != "" {
		return list.ResourceVersion, list.Items
	}
	return "0", list.Items
}

func (s *Scraper) syncInitialDynamicResource(
	ctx context.Context,
	gvr schema.GroupVersionResource,
	kindName string,
	handler func(watch.EventType, *unstructured.Unstructured),
) string {
	if s.dynamicClient == nil || ctx.Err() != nil {
		return ""
	}
	list, err := s.dynamicClient.Resource(gvr).Namespace(metav1.NamespaceAll).List(ctx, metav1.ListOptions{})
	if err != nil {
		if !apierrors.IsNotFound(err) {
			log.Printf("WARN failed to list %s at startup: %v", kindName, err)
		}
		return ""
	}
	sort.Slice(list.Items, func(i, j int) bool {
		return compareMetaOrder(&list.Items[i], &list.Items[j])
	})
	for i := range list.Items {
		handler(watch.Added, &list.Items[i])
	}
	if rv := list.GetResourceVersion(); rv != "" {
		return rv
	}
	return "0"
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

func extractWatchRVAndExpired(ev watch.Event) (string, bool) {
	if ev.Type == watch.Error {
		if ev.Object != nil {
			if statusErr := apierrors.FromObject(ev.Object); statusErr != nil && isWatchExpiredError(statusErr) {
				return "", true
			}
		}
		return "", false
	}
	if metaObj, ok := ev.Object.(metav1.Object); ok && metaObj != nil {
		return metaObj.GetResourceVersion(), false
	}
	return "", false
}

func (s *Scraper) reconcileWorkflowDeletionsOnRelist(kind string, presentRawKeys map[string]bool, now time.Time) {
	var deletedEvents []WorkflowEvent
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
		if st.kind == "Deployment" {
			rawDepName := st.name
			if parts := strings.SplitN(k, "/", 3); len(parts) == 3 {
				rawDepName = parts[2]
			}
			s.clearDeploymentOwnershipLocked(k, st.namespace, rawDepName, "")
		}
		wlState := st.workloadState
		if wlState == "" {
			wlState = WorkloadStateNotAdmitted
		}
		wfPayload := WorkflowPayload{
			ObjectKind:     st.kind,
			Name:           st.name,
			Namespace:      st.namespace,
			CreationTime:   st.creationTime,
			LocalQueueName: st.localQueueName,
			Object:         st.lastPayload,
		}
		s.applyWorkflowLinkMeta(&wfPayload, st.linkMeta)
		if st.hasReplicas {
			r := st.replicas
			rr := st.readyReplicas
			p := st.paused
			wfPayload.Replicas = &r
			wfPayload.ReadyReplicas = &rr
			wfPayload.Paused = &p
			wfPayload.TemplateHash = st.templateHash
		}
		deletedEvents = append(deletedEvents, WorkflowEvent{
			Timestamp:     now,
			EventType:     EventDeleted,
			ClusterName:   s.cfg.ClusterName,
			WorkloadState: wlState,
			Payload:       wfPayload,
		})
	}
	s.mu.Unlock()

	for _, ev := range deletedEvents {
		if s.workflowsLog != nil {
			if err := s.workflowsLog.Append(ev); err != nil {
				log.Printf("ERROR writing reconciled %s deletion event to %s: %v", kind, s.cfg.WorkflowsFile, err)
			}
		}
	}
}

func (s *Scraper) reconcileWorkloadDeletionsOnRelist(presentRawKeys map[string]bool, now time.Time) {
	var partialEvents []ExecutionTimeEvent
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
	s.mu.Unlock()

	for _, ev := range partialEvents {
		if s.execTimeLog != nil {
			if err := s.execTimeLog.Append(ev); err != nil {
				log.Printf("ERROR writing reconciled deleted workload PartialExecution event to %s: %v", s.cfg.ExecutionTimeFile, err)
			}
		}
	}
}

func (s *Scraper) watchNodesLoop(ctx context.Context, initialRV string) {
	if s.kubeClient == nil {
		return
	}
	rv := initialRV
	for {
		if ctx.Err() != nil {
			return
		}
		if rv == "" {
			rv = s.scrapeNodes(ctx, time.Now().UTC())
			if rv == "" {
				if ctx.Err() != nil {
					return
				}
				sleepContext(ctx, 2*time.Second)
				continue
			}
		}

		watchOpts := watchOptionsFromSentinel(rv)
		w, err := s.kubeClient.CoreV1().Nodes().Watch(ctx, watchOpts)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if isWatchExpiredError(err) {
				rv = ""
				continue
			}
			log.Printf("WARN failed to start Node watch: %v", err)
			sleepContext(ctx, 2*time.Second)
			continue
		}
		nextRV, expired := s.consumeNodeWatch(ctx, w, rv)
		if expired {
			rv = ""
		} else {
			rv = nextRV
		}
	}
}

func (s *Scraper) consumeNodeWatch(ctx context.Context, w watch.Interface, currentRV string) (string, bool) {
	defer w.Stop()
	rv := currentRV
	for {
		select {
		case <-ctx.Done():
			return rv, false
		case ev, ok := <-w.ResultChan():
			if !ok {
				return rv, false
			}
			evRV, expired := extractWatchRVAndExpired(ev)
			if expired {
				return "", true
			}
			if evRV != "" {
				rv = evRV
			}
			if ev.Type == watch.Bookmark || ev.Type == watch.Error {
				continue
			}
			if node, ok := ev.Object.(*corev1.Node); ok {
				s.handleNodeWatchEvent(ev.Type, node)
			}
		}
	}
}

func (s *Scraper) watchPodsLoop(ctx context.Context, initialRV string) {
	if s.kubeClient == nil {
		return
	}
	rv := initialRV
	for {
		if ctx.Err() != nil {
			return
		}
		if rv == "" {
			relistNow := time.Now().UTC()
			list, err := s.kubeClient.CoreV1().Pods("").List(ctx, metav1.ListOptions{})
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				log.Printf("WARN failed to list Pods for watch initialization: %v", err)
				sleepContext(ctx, 2*time.Second)
				continue
			}
			sort.Slice(list.Items, func(i, j int) bool {
				return compareMetaOrder(&list.Items[i], &list.Items[j])
			})
			for i := range list.Items {
				s.handlePodWatchEventAt(watch.Added, &list.Items[i], relistNow, true)
			}
			s.scrapeScheduledAndRunningPodsWithList(ctx, relistNow, list.Items)
			rv = listRVOrZero(list.ResourceVersion)
		}

		watchOpts := watchOptionsFromSentinel(rv)
		w, err := s.kubeClient.CoreV1().Pods("").Watch(ctx, watchOpts)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if isWatchExpiredError(err) {
				rv = ""
				continue
			}
			log.Printf("WARN failed to start Pod watch: %v", err)
			sleepContext(ctx, 2*time.Second)
			continue
		}
		nextRV, expired := s.consumePodWatch(ctx, w, rv)
		if expired {
			rv = ""
		} else {
			rv = nextRV
		}
	}
}

func (s *Scraper) consumePodWatch(ctx context.Context, w watch.Interface, currentRV string) (string, bool) {
	defer w.Stop()
	rv := currentRV
	for {
		select {
		case <-ctx.Done():
			return rv, false
		case ev, ok := <-w.ResultChan():
			if !ok {
				return rv, false
			}
			evRV, expired := extractWatchRVAndExpired(ev)
			if expired {
				return "", true
			}
			if evRV != "" {
				rv = evRV
			}
			if ev.Type == watch.Bookmark || ev.Type == watch.Error {
				continue
			}
			if pod, ok := ev.Object.(*corev1.Pod); ok {
				s.handlePodWatchEvent(ev.Type, pod)
			}
		}
	}
}

func (s *Scraper) watchJobsLoop(ctx context.Context, initialRV string) {
	if s.kubeClient == nil {
		return
	}
	rv := initialRV
	for {
		if ctx.Err() != nil {
			return
		}
		if rv == "" {
			relistNow := time.Now().UTC()
			list, err := s.kubeClient.BatchV1().Jobs("").List(ctx, metav1.ListOptions{})
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				log.Printf("WARN failed to list Jobs: %v", err)
				sleepContext(ctx, 2*time.Second)
				continue
			}
			sort.Slice(list.Items, func(i, j int) bool {
				return compareMetaOrder(&list.Items[i], &list.Items[j])
			})
			present := make(map[string]bool, len(list.Items))
			for i := range list.Items {
				present["Job/"+list.Items[i].Namespace+"/"+list.Items[i].Name] = true
				s.handleJobWatchEventAt(watch.Added, &list.Items[i], relistNow, true)
			}
			s.reconcileWorkflowDeletionsOnRelist("Job", present, relistNow)
			rv = listRVOrZero(list.ResourceVersion)
		}

		watchOpts := watchOptionsFromSentinel(rv)
		w, err := s.kubeClient.BatchV1().Jobs("").Watch(ctx, watchOpts)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if isWatchExpiredError(err) {
				rv = ""
				continue
			}
			log.Printf("WARN failed to watch Jobs: %v", err)
			sleepContext(ctx, 2*time.Second)
			continue
		}
		expired := false
		func() {
			defer w.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case ev, ok := <-w.ResultChan():
					if !ok {
						return
					}
					evRV, isExp := extractWatchRVAndExpired(ev)
					if isExp {
						expired = true
						return
					}
					if evRV != "" {
						rv = evRV
					}
					if ev.Type == watch.Bookmark || ev.Type == watch.Error {
						continue
					}
					if job, ok := ev.Object.(*batchv1.Job); ok {
						s.handleJobWatchEvent(ev.Type, job)
					}
				}
			}
		}()
		if expired {
			rv = ""
		}
	}
}

func (s *Scraper) watchDeploymentsLoop(ctx context.Context, initialRV string) {
	if s.kubeClient == nil {
		return
	}
	rv := initialRV
	for {
		if ctx.Err() != nil {
			return
		}
		if rv == "" {
			relistNow := time.Now().UTC()
			list, err := s.kubeClient.AppsV1().Deployments("").List(ctx, metav1.ListOptions{})
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				log.Printf("WARN failed to list Deployments: %v", err)
				sleepContext(ctx, 2*time.Second)
				continue
			}
			sort.Slice(list.Items, func(i, j int) bool {
				return compareMetaOrder(&list.Items[i], &list.Items[j])
			})
			present := make(map[string]bool, len(list.Items))
			for i := range list.Items {
				present["Deployment/"+list.Items[i].Namespace+"/"+list.Items[i].Name] = true
				s.handleDeploymentWatchEventAt(watch.Added, &list.Items[i], relistNow)
			}
			s.reconcileWorkflowDeletionsOnRelist("Deployment", present, relistNow)
			rv = listRVOrZero(list.ResourceVersion)
		}

		watchOpts := watchOptionsFromSentinel(rv)
		w, err := s.kubeClient.AppsV1().Deployments("").Watch(ctx, watchOpts)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if isWatchExpiredError(err) {
				rv = ""
				continue
			}
			log.Printf("WARN failed to watch Deployments: %v", err)
			sleepContext(ctx, 2*time.Second)
			continue
		}
		expired := false
		func() {
			defer w.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case ev, ok := <-w.ResultChan():
					if !ok {
						return
					}
					evRV, isExp := extractWatchRVAndExpired(ev)
					if isExp {
						expired = true
						return
					}
					if evRV != "" {
						rv = evRV
					}
					if ev.Type == watch.Bookmark || ev.Type == watch.Error {
						continue
					}
					if deploy, ok := ev.Object.(*appsv1.Deployment); ok {
						s.handleDeploymentWatchEvent(ev.Type, deploy)
					}
				}
			}
		}()
		if expired {
			rv = ""
		}
	}
}

func (s *Scraper) watchReplicaSetsLoop(ctx context.Context, initialRV string) {
	if s.kubeClient == nil {
		return
	}
	rv := initialRV
	for {
		if ctx.Err() != nil {
			return
		}
		if rv == "" {
			list, err := s.kubeClient.AppsV1().ReplicaSets("").List(ctx, metav1.ListOptions{})
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				log.Printf("WARN failed to list ReplicaSets: %v", err)
				sleepContext(ctx, 2*time.Second)
				continue
			}
			for i := range list.Items {
				s.handleReplicaSetWatchEvent(watch.Added, &list.Items[i])
			}
			rv = listRVOrZero(list.ResourceVersion)
		}

		watchOpts := watchOptionsFromSentinel(rv)
		w, err := s.kubeClient.AppsV1().ReplicaSets("").Watch(ctx, watchOpts)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if isWatchExpiredError(err) {
				rv = ""
				continue
			}
			log.Printf("WARN failed to watch ReplicaSets: %v", err)
			sleepContext(ctx, 2*time.Second)
			continue
		}
		expired := false
		func() {
			defer w.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case ev, ok := <-w.ResultChan():
					if !ok {
						return
					}
					evRV, isExp := extractWatchRVAndExpired(ev)
					if isExp {
						expired = true
						return
					}
					if evRV != "" {
						rv = evRV
					}
					if ev.Type == watch.Bookmark || ev.Type == watch.Error {
						continue
					}
					if rs, ok := ev.Object.(*appsv1.ReplicaSet); ok {
						s.handleReplicaSetWatchEvent(ev.Type, rs)
					}
				}
			}
		}()
		if expired {
			rv = ""
		}
	}
}

func (s *Scraper) watchJobSetsLoop(ctx context.Context, initialRV string) {
	if s.jobsetClient == nil {
		return
	}
	rv := initialRV
	for {
		if ctx.Err() != nil {
			return
		}
		if rv == "" {
			relistNow := time.Now().UTC()
			list, err := s.jobsetClient.JobsetV1alpha2().JobSets("").List(ctx, metav1.ListOptions{})
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				if !apierrors.IsNotFound(err) {
					log.Printf("WARN failed to list JobSets: %v", err)
				}
				sleepContext(ctx, 5*time.Second)
				continue
			}
			sort.Slice(list.Items, func(i, j int) bool {
				return compareMetaOrder(&list.Items[i], &list.Items[j])
			})
			present := make(map[string]bool, len(list.Items))
			for i := range list.Items {
				present["JobSet/"+list.Items[i].Namespace+"/"+list.Items[i].Name] = true
				s.handleJobSetWatchEventAt(watch.Added, &list.Items[i], relistNow, true)
			}
			s.reconcileWorkflowDeletionsOnRelist("JobSet", present, relistNow)
			rv = listRVOrZero(list.ResourceVersion)
		}

		watchOpts := watchOptionsFromSentinel(rv)
		w, err := s.jobsetClient.JobsetV1alpha2().JobSets("").Watch(ctx, watchOpts)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if isWatchExpiredError(err) {
				rv = ""
				continue
			}
			log.Printf("WARN failed to watch JobSets: %v", err)
			sleepContext(ctx, 5*time.Second)
			continue
		}
		expired := false
		func() {
			defer w.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case ev, ok := <-w.ResultChan():
					if !ok {
						return
					}
					evRV, isExp := extractWatchRVAndExpired(ev)
					if isExp {
						expired = true
						return
					}
					if evRV != "" {
						rv = evRV
					}
					if ev.Type == watch.Bookmark || ev.Type == watch.Error {
						continue
					}
					if js, ok := ev.Object.(*jobsetv1alpha2.JobSet); ok {
						s.handleJobSetWatchEvent(ev.Type, js)
					}
				}
			}
		}()
		if expired {
			rv = ""
		}
	}
}

func (s *Scraper) watchWorkloadsLoop(ctx context.Context, initialRV string) {
	if s.kueueClient == nil {
		return
	}
	rv := initialRV
	for {
		if ctx.Err() != nil {
			return
		}
		if rv == "" {
			relistNow := time.Now().UTC()
			list, err := s.kueueClient.KueueV1beta2().Workloads("").List(ctx, metav1.ListOptions{})
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				if !apierrors.IsNotFound(err) {
					log.Printf("WARN failed to list Kueue Workloads: %v", err)
				}
				sleepContext(ctx, 5*time.Second)
				continue
			}
			sort.Slice(list.Items, func(i, j int) bool {
				return compareMetaOrder(&list.Items[i], &list.Items[j])
			})
			present := make(map[string]bool, len(list.Items))
			for i := range list.Items {
				present[list.Items[i].Namespace+"/"+list.Items[i].Name] = true
				s.handleWorkloadWatchEventAt(watch.Added, &list.Items[i], relistNow)
			}
			s.reconcileWorkloadDeletionsOnRelist(present, relistNow)
			rv = listRVOrZero(list.ResourceVersion)
		}

		watchOpts := watchOptionsFromSentinel(rv)
		w, err := s.kueueClient.KueueV1beta2().Workloads("").Watch(ctx, watchOpts)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if isWatchExpiredError(err) {
				rv = ""
				continue
			}
			log.Printf("WARN failed to watch Kueue Workloads: %v", err)
			sleepContext(ctx, 5*time.Second)
			continue
		}
		expired := false
		func() {
			defer w.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case ev, ok := <-w.ResultChan():
					if !ok {
						return
					}
					evRV, isExp := extractWatchRVAndExpired(ev)
					if isExp {
						expired = true
						return
					}
					if evRV != "" {
						rv = evRV
					}
					if ev.Type == watch.Bookmark || ev.Type == watch.Error {
						continue
					}
					if wl, ok := ev.Object.(*kueuev1beta2.Workload); ok {
						s.handleWorkloadWatchEvent(ev.Type, wl)
					}
				}
			}
		}()
		if expired {
			rv = ""
		}
	}
}

func (s *Scraper) watchClusterQueuesLoop(ctx context.Context, initialRV string) {
	if s.kueueClient == nil {
		return
	}
	rv := initialRV
	for {
		if ctx.Err() != nil {
			return
		}
		if rv == "" {
			rv = s.scrapeClusterQueues(ctx, time.Now().UTC())
			if rv == "" {
				if ctx.Err() != nil {
					return
				}
				sleepContext(ctx, 5*time.Second)
				continue
			}
		}
		w, err := s.kueueClient.KueueV1beta2().ClusterQueues().Watch(ctx, watchOptionsFromSentinel(rv))
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if isWatchExpiredError(err) {
				rv = ""
				continue
			}
			sleepContext(ctx, 5*time.Second)
			continue
		}
		expired := false
		func() {
			defer w.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case ev, ok := <-w.ResultChan():
					if !ok {
						return
					}
					evRV, isExp := extractWatchRVAndExpired(ev)
					if isExp {
						expired = true
						return
					}
					if evRV != "" {
						rv = evRV
					}
					if ev.Type == watch.Bookmark || ev.Type == watch.Error {
						continue
					}
					if cq, ok := ev.Object.(*kueuev1beta2.ClusterQueue); ok {
						s.handleInfraObjectWatchEventAt(ev.Type, "ClusterQueue", cq.Name, cq.Name, "", SanitizeClusterQueue(cq, s.hasher), time.Now().UTC())
					}
				}
			}
		}()
		if expired {
			rv = ""
		}
	}
}

func (s *Scraper) watchCohortsLoop(ctx context.Context, initialRV string) {
	if s.kueueClient == nil {
		return
	}
	rv := initialRV
	for {
		if ctx.Err() != nil {
			return
		}
		if rv == "" {
			rv = s.scrapeCohorts(ctx, time.Now().UTC())
			if rv == "" {
				if ctx.Err() != nil {
					return
				}
				sleepContext(ctx, 5*time.Second)
				continue
			}
		}
		w, err := s.kueueClient.KueueV1beta2().Cohorts().Watch(ctx, watchOptionsFromSentinel(rv))
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if isWatchExpiredError(err) {
				rv = ""
				continue
			}
			sleepContext(ctx, 5*time.Second)
			continue
		}
		expired := false
		func() {
			defer w.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case ev, ok := <-w.ResultChan():
					if !ok {
						return
					}
					evRV, isExp := extractWatchRVAndExpired(ev)
					if isExp {
						expired = true
						return
					}
					if evRV != "" {
						rv = evRV
					}
					if ev.Type == watch.Bookmark || ev.Type == watch.Error {
						continue
					}
					if cohort, ok := ev.Object.(*kueuev1beta2.Cohort); ok {
						s.handleInfraObjectWatchEventAt(ev.Type, "Cohort", cohort.Name, cohort.Name, "", SanitizeCohort(cohort, s.hasher), time.Now().UTC())
					}
				}
			}
		}()
		if expired {
			rv = ""
		}
	}
}

func (s *Scraper) watchLocalQueuesLoop(ctx context.Context, initialRV string) {
	if s.kueueClient == nil {
		return
	}
	rv := initialRV
	for {
		if ctx.Err() != nil {
			return
		}
		if rv == "" {
			rv = s.scrapeLocalQueues(ctx, time.Now().UTC())
			if rv == "" {
				if ctx.Err() != nil {
					return
				}
				sleepContext(ctx, 5*time.Second)
				continue
			}
		}
		w, err := s.kueueClient.KueueV1beta2().LocalQueues("").Watch(ctx, watchOptionsFromSentinel(rv))
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if isWatchExpiredError(err) {
				rv = ""
				continue
			}
			sleepContext(ctx, 5*time.Second)
			continue
		}
		expired := false
		func() {
			defer w.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case ev, ok := <-w.ResultChan():
					if !ok {
						return
					}
					evRV, isExp := extractWatchRVAndExpired(ev)
					if isExp {
						expired = true
						return
					}
					if evRV != "" {
						rv = evRV
					}
					if ev.Type == watch.Bookmark || ev.Type == watch.Error {
						continue
					}
					if lq, ok := ev.Object.(*kueuev1beta2.LocalQueue); ok {
						s.handleInfraObjectWatchEventAt(ev.Type, "LocalQueue", lq.Namespace+"/"+lq.Name, lq.Name, lq.Namespace, SanitizeLocalQueue(lq, s.hasher), time.Now().UTC())
					}
				}
			}
		}()
		if expired {
			rv = ""
		}
	}
}

func (s *Scraper) watchResourceFlavorsLoop(ctx context.Context, initialRV string) {
	if s.kueueClient == nil {
		return
	}
	rv := initialRV
	for {
		if ctx.Err() != nil {
			return
		}
		if rv == "" {
			rv = s.scrapeResourceFlavors(ctx, time.Now().UTC())
			if rv == "" {
				if ctx.Err() != nil {
					return
				}
				sleepContext(ctx, 5*time.Second)
				continue
			}
		}
		w, err := s.kueueClient.KueueV1beta2().ResourceFlavors().Watch(ctx, watchOptionsFromSentinel(rv))
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if isWatchExpiredError(err) {
				rv = ""
				continue
			}
			sleepContext(ctx, 5*time.Second)
			continue
		}
		expired := false
		func() {
			defer w.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case ev, ok := <-w.ResultChan():
					if !ok {
						return
					}
					evRV, isExp := extractWatchRVAndExpired(ev)
					if isExp {
						expired = true
						return
					}
					if evRV != "" {
						rv = evRV
					}
					if ev.Type == watch.Bookmark || ev.Type == watch.Error {
						continue
					}
					if rf, ok := ev.Object.(*kueuev1beta2.ResourceFlavor); ok {
						s.handleInfraObjectWatchEventAt(ev.Type, "ResourceFlavor", rf.Name, rf.Name, "", SanitizeResourceFlavor(rf, s.hasher), time.Now().UTC())
					}
				}
			}
		}()
		if expired {
			rv = ""
		}
	}
}

func (s *Scraper) watchTopologiesLoop(ctx context.Context, initialRV string) {
	if s.kueueClient == nil {
		return
	}
	rv := initialRV
	for {
		if ctx.Err() != nil {
			return
		}
		if rv == "" {
			rv = s.scrapeTopologies(ctx, time.Now().UTC())
			if rv == "" {
				if ctx.Err() != nil {
					return
				}
				sleepContext(ctx, 5*time.Second)
				continue
			}
		}
		w, err := s.kueueClient.KueueV1beta2().Topologies().Watch(ctx, watchOptionsFromSentinel(rv))
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if isWatchExpiredError(err) {
				rv = ""
				continue
			}
			sleepContext(ctx, 5*time.Second)
			continue
		}
		expired := false
		func() {
			defer w.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case ev, ok := <-w.ResultChan():
					if !ok {
						return
					}
					evRV, isExp := extractWatchRVAndExpired(ev)
					if isExp {
						expired = true
						return
					}
					if evRV != "" {
						rv = evRV
					}
					if ev.Type == watch.Bookmark || ev.Type == watch.Error {
						continue
					}
					if topo, ok := ev.Object.(*kueuev1beta2.Topology); ok {
						s.handleInfraObjectWatchEventAt(ev.Type, "Topology", topo.Name, topo.Name, "", SanitizeTopology(topo, s.hasher), time.Now().UTC())
					}
				}
			}
		}()
		if expired {
			rv = ""
		}
	}
}

func (s *Scraper) watchWorkloadPriorityClassesLoop(ctx context.Context, initialRV string) {
	if s.kueueClient == nil {
		return
	}
	rv := initialRV
	for {
		if ctx.Err() != nil {
			return
		}
		if rv == "" {
			rv = s.scrapeWorkloadPriorityClasses(ctx, time.Now().UTC())
			if rv == "" {
				if ctx.Err() != nil {
					return
				}
				sleepContext(ctx, 5*time.Second)
				continue
			}
		}
		w, err := s.kueueClient.KueueV1beta2().WorkloadPriorityClasses().Watch(ctx, watchOptionsFromSentinel(rv))
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if isWatchExpiredError(err) {
				rv = ""
				continue
			}
			sleepContext(ctx, 5*time.Second)
			continue
		}
		expired := false
		func() {
			defer w.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case ev, ok := <-w.ResultChan():
					if !ok {
						return
					}
					evRV, isExp := extractWatchRVAndExpired(ev)
					if isExp {
						expired = true
						return
					}
					if evRV != "" {
						rv = evRV
					}
					if ev.Type == watch.Bookmark || ev.Type == watch.Error {
						continue
					}
					if wpc, ok := ev.Object.(*kueuev1beta2.WorkloadPriorityClass); ok {
						s.handleInfraObjectWatchEventAt(ev.Type, "WorkloadPriorityClass", wpc.Name, wpc.Name, "", SanitizeWorkloadPriorityClass(wpc, s.hasher), time.Now().UTC())
					}
				}
			}
		}()
		if expired {
			rv = ""
		}
	}
}

func (s *Scraper) watchKueueInfraLoop(
	ctx context.Context,
	initialRV string,
	scrapeFn func(context.Context, time.Time) string,
	watchFn func(context.Context, metav1.ListOptions) (watch.Interface, error),
	handleFn func(watch.EventType, any),
) {
	if s.kueueClient == nil {
		return
	}
	rv := initialRV
	for {
		if ctx.Err() != nil {
			return
		}
		if rv == "" {
			rv = scrapeFn(ctx, time.Now().UTC())
			if rv == "" {
				if ctx.Err() != nil {
					return
				}
				sleepContext(ctx, 5*time.Second)
				continue
			}
		}
		w, err := watchFn(ctx, watchOptionsFromSentinel(rv))
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if isWatchExpiredError(err) {
				rv = ""
				continue
			}
			sleepContext(ctx, 5*time.Second)
			continue
		}
		expired := false
		func() {
			defer w.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case ev, ok := <-w.ResultChan():
					if !ok {
						return
					}
					evRV, isExp := extractWatchRVAndExpired(ev)
					if isExp {
						expired = true
						return
					}
					if evRV != "" {
						rv = evRV
					}
					if ev.Type == watch.Bookmark || ev.Type == watch.Error {
						continue
					}
					handleFn(ev.Type, ev.Object)
				}
			}
		}()
		if expired {
			rv = ""
		}
	}
}

func (s *Scraper) watchAdmissionChecksLoop(ctx context.Context, initialRV string) {
	if s.kueueClient == nil {
		return
	}
	s.watchKueueInfraLoop(
		ctx,
		initialRV,
		s.scrapeAdmissionChecks,
		func(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error) {
			return s.kueueClient.KueueV1beta2().AdmissionChecks().Watch(ctx, opts)
		},
		func(et watch.EventType, obj any) {
			if ac, ok := obj.(*kueuev1beta2.AdmissionCheck); ok {
				s.handleInfraObjectWatchEventAt(et, "AdmissionCheck", ac.Name, ac.Name, "", SanitizeAdmissionCheck(ac, s.hasher), time.Now().UTC())
			}
		},
	)
}

func (s *Scraper) watchMultiKueueConfigsLoop(ctx context.Context, initialRV string) {
	if s.kueueClient == nil {
		return
	}
	s.watchKueueInfraLoop(
		ctx,
		initialRV,
		s.scrapeMultiKueueConfigs,
		func(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error) {
			return s.kueueClient.KueueV1beta2().MultiKueueConfigs().Watch(ctx, opts)
		},
		func(et watch.EventType, obj any) {
			if cfg, ok := obj.(*kueuev1beta2.MultiKueueConfig); ok {
				s.handleInfraObjectWatchEventAt(et, "MultiKueueConfig", cfg.Name, cfg.Name, "", SanitizeMultiKueueConfig(cfg, s.hasher), time.Now().UTC())
			}
		},
	)
}

func (s *Scraper) watchMultiKueueClustersLoop(ctx context.Context, initialRV string) {
	if s.kueueClient == nil {
		return
	}
	s.watchKueueInfraLoop(
		ctx,
		initialRV,
		s.scrapeMultiKueueClusters,
		func(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error) {
			return s.kueueClient.KueueV1beta2().MultiKueueClusters().Watch(ctx, opts)
		},
		func(et watch.EventType, obj any) {
			if mc, ok := obj.(*kueuev1beta2.MultiKueueCluster); ok {
				s.handleInfraObjectWatchEventAt(et, "MultiKueueCluster", mc.Name, mc.Name, "", SanitizeMultiKueueCluster(mc, s.hasher), time.Now().UTC())
			}
		},
	)
}

func (s *Scraper) watchDynamicResourceLoop(
	ctx context.Context,
	gvr schema.GroupVersionResource,
	kindName string,
	initialRV string,
	handler func(watch.EventType, *unstructured.Unstructured, bool),
) {
	if s.dynamicClient == nil {
		return
	}
	loggedMissingCRD := false
	rv := initialRV
	for {
		if ctx.Err() != nil {
			return
		}
		if rv == "" {
			relistNow := time.Now().UTC()
			list, err := s.dynamicClient.Resource(gvr).Namespace(metav1.NamespaceAll).List(ctx, metav1.ListOptions{})
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				if apierrors.IsNotFound(err) {
					if !loggedMissingCRD {
						log.Printf("INFO CRD for %s (%s) is not installed on cluster; will retry periodically", kindName, gvr.String())
						loggedMissingCRD = true
					}
					sleepContext(ctx, 30*time.Second)
					continue
				}
				log.Printf("WARN failed to list %s: %v", kindName, err)
				sleepContext(ctx, 5*time.Second)
				continue
			}
			loggedMissingCRD = false
			sort.Slice(list.Items, func(i, j int) bool {
				return compareMetaOrder(&list.Items[i], &list.Items[j])
			})
			present := make(map[string]bool, len(list.Items))
			for i := range list.Items {
				present[kindName+"/"+list.Items[i].GetNamespace()+"/"+list.Items[i].GetName()] = true
				handler(watch.Added, &list.Items[i], true)
			}
			s.reconcileWorkflowDeletionsOnRelist(kindName, present, relistNow)
			rv = listRVOrZero(list.GetResourceVersion())
		}

		watchOpts := watchOptionsFromSentinel(rv)
		w, err := s.dynamicClient.Resource(gvr).Namespace(metav1.NamespaceAll).Watch(ctx, watchOpts)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if isWatchExpiredError(err) {
				rv = ""
				continue
			}
			log.Printf("WARN failed to watch %s: %v", kindName, err)
			sleepContext(ctx, 5*time.Second)
			continue
		}
		expired := false
		func() {
			defer w.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case ev, ok := <-w.ResultChan():
					if !ok {
						return
					}
					evRV, isExp := extractWatchRVAndExpired(ev)
					if isExp {
						expired = true
						return
					}
					if evRV != "" {
						rv = evRV
					}
					if ev.Type == watch.Bookmark || ev.Type == watch.Error {
						continue
					}
					if u, ok := ev.Object.(*unstructured.Unstructured); ok {
						handler(ev.Type, u, false)
					}
				}
			}
		}()
		if expired {
			rv = ""
		}
	}
}

func sleepContext(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}
