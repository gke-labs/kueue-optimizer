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
	"log"
	"os"
	"sync"
	"time"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	nodev1 "k8s.io/api/node/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	leaderworkersetv1 "sigs.k8s.io/lws/api/leaderworkerset/v1"
)

type startupInfraSlice[T any] struct {
	items   []T
	startAt time.Time
	rv      string
	present bool
}

type initialStartupSnapshot struct {
	configPayload           map[string]any
	configRawNSLS           *metav1.LabelSelector
	hasConfig               bool
	nodes                   startupInfraSlice[corev1.Node]
	namespaces              startupInfraSlice[corev1.Namespace]
	clusterQueues           startupInfraSlice[kueuev1beta2.ClusterQueue]
	cohorts                 startupInfraSlice[kueuev1beta2.Cohort]
	localQueues             startupInfraSlice[kueuev1beta2.LocalQueue]
	resourceFlavors         startupInfraSlice[kueuev1beta2.ResourceFlavor]
	topologies              startupInfraSlice[kueuev1beta2.Topology]
	workloadPriorityClasses startupInfraSlice[kueuev1beta2.WorkloadPriorityClass]
	runtimeClasses          startupInfraSlice[nodev1.RuntimeClass]
	priorityClasses         startupInfraSlice[schedulingv1.PriorityClass]
	workloads               []kueuev1beta2.Workload
	workloadsRV             string
	jobSets                 []jobsetv1alpha2.JobSet
	jobSetsRV               string
	jobs                    []batchv1.Job
	jobsRV                  string
	deployments             []appsv1.Deployment
	deploymentsRV           string
	replicaSets             []appsv1.ReplicaSet
	replicaSetsRV           string
	pods                    []corev1.Pod
	podsStart               time.Time
	podsRV                  string
	podsListRV              uint64
	rayJobs                 []unstructured.Unstructured
	rayJobsRV               string
	lwsList                 []unstructured.Unstructured
	lwsRV                   string
	rayClusters             []unstructured.Unstructured
	rayClustersRV           string
}

func collectStartupList[T any](
	ctx context.Context,
	s *Scraper,
	unavailableKind string,
	warnLabel string,
	listFn func(context.Context) ([]T, string, error),
) (items []T, rv string, ok bool) {
	items, rv, err := listFn(ctx)
	if err != nil {
		if unavailableKind != "" && (apierrors.IsNotFound(err) || apierrors.IsForbidden(err)) {
			s.logUnavailableOnce(unavailableKind, "listing", err)
		} else {
			log.Printf("WARN failed to list %s at startup: %v", warnLabel, err)
		}
		return nil, "", false
	}
	if unavailableKind != "" {
		s.clearUnavailable(unavailableKind)
	}
	return items, rv, true
}

func collectStartupSorted[T any, PT ptrMetaObj[T]](
	ctx context.Context,
	s *Scraper,
	unavailableKind string,
	warnLabel string,
	listFn func(context.Context) ([]T, string, error),
) ([]T, string) {
	items, rv, ok := collectStartupList(ctx, s, unavailableKind, warnLabel, listFn)
	if !ok {
		return nil, ""
	}
	sortMetaItems[T, PT](items)
	return items, listRVOrZero(rv)
}

func collectStartupInfra[T any](
	ctx context.Context,
	s *Scraper,
	unavailableKind string,
	warnLabel string,
	listFn func(context.Context) ([]T, string, error),
) startupInfraSlice[T] {
	startAt := time.Now().UTC()
	items, rv, ok := collectStartupList(ctx, s, unavailableKind, warnLabel, listFn)
	return startupInfraSlice[T]{items: items, startAt: startAt, rv: rv, present: ok}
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
	return collectStartupSorted[unstructured.Unstructured, *unstructured.Unstructured](ctx, s, kindName, kindName,
		adaptList(s.dynamicClient.Resource(gvr).Namespace(metav1.NamespaceAll).List,
			func(l *unstructured.UnstructuredList) ([]unstructured.Unstructured, string) {
				return l.Items, l.GetResourceVersion()
			}))
}

// collectInitialStartupPhaseA lists every startup resource ONCE and warms all cross-reference
// maps (namespace labels, Deployment/ReplicaSet/Pod ownership, prebuilt workloads, parent/child
// mappings, duration hints, and MultiKueue metadata) without emitting any events yet.
func (s *Scraper) collectInitialStartupPhaseA(ctx context.Context) initialStartupSnapshot {
	var snap initialStartupSnapshot

	// 1. Fetch Kueue Configuration once (populates manageJobsWithoutQueueName & managedJobsNamespaceSelector).
	// Sanitization of managedJobsNamespaceSelector is deferred until after protected Namespace/Queue/Cohort
	// names are registered below so --full-anonymization never emits plaintext protected values at t0.
	if payload, rawNSLS, hasCfg := s.fetchKueueConfiguration(ctx); hasCfg {
		snap.configPayload = payload
		snap.configRawNSLS = rawNSLS
		snap.hasConfig = true
	}
	s.logNamespaceScopeSelector(true)

	// 2. List Namespaces and Nodes once so s.namespaceLabels is warm before t0 workflow discovery.
	if s.kubeClient != nil && ctx.Err() == nil {
		snap.namespaces = collectStartupInfra(ctx, s, "", "Namespaces",
			adaptList(s.kubeClient.CoreV1().Namespaces().List,
				func(l *corev1.NamespaceList) ([]corev1.Namespace, string) { return l.Items, l.ResourceVersion }))
		if snap.namespaces.present {
			nsLblMap := make(map[string]map[string]string, len(snap.namespaces.items))
			for i := range snap.namespaces.items {
				ns := &snap.namespaces.items[i]
				nsLblMap[ns.Name] = cloneNamespaceLabels(ns)
			}
			s.mu.Lock()
			s.namespaceLabels = nsLblMap
			s.mu.Unlock()
		}

		snap.nodes = collectStartupInfra(ctx, s, "", "Nodes",
			adaptList(s.kubeClient.CoreV1().Nodes().List,
				func(l *corev1.NodeList) ([]corev1.Node, string) { return l.Items, l.ResourceVersion }))

		// 3. List Deployments, ReplicaSets, and Pods ONCE each and index ownership maps.
		snap.deployments, snap.deploymentsRV = collectStartupSorted[appsv1.Deployment, *appsv1.Deployment](ctx, s, "", "Deployments",
			adaptList(s.kubeClient.AppsV1().Deployments("").List,
				func(l *appsv1.DeploymentList) ([]appsv1.Deployment, string) { return l.Items, l.ResourceVersion }))

		if items, rv, ok := collectStartupList(ctx, s, "", "ReplicaSets",
			adaptList(s.kubeClient.AppsV1().ReplicaSets("").List,
				func(l *appsv1.ReplicaSetList) ([]appsv1.ReplicaSet, string) { return l.Items, l.ResourceVersion })); ok {
			snap.replicaSets = items
			snap.replicaSetsRV = listRVOrZero(rv)
		}

		snap.podsStart = time.Now().UTC()
		if items, rv, ok := collectStartupList(ctx, s, "", "Pods",
			adaptList(s.kubeClient.CoreV1().Pods("").List,
				func(l *corev1.PodList) ([]corev1.Pod, string) { return l.Items, l.ResourceVersion })); ok {
			sortMetaItems[corev1.Pod, *corev1.Pod](items)
			if items == nil {
				// Distinguish a successful 0-pod list from an unpopulated/failed list so startup
				// does not issue a redundant second Pods().List().
				items = []corev1.Pod{}
			}
			snap.pods = items
			snap.podsRV = listRVOrZero(rv)
			snap.podsListRV = parseResourceVersion(rv)
		}
	}

	// 4. List parent/child workflows and Kueue Workloads ONCE each.
	if s.jobsetClient != nil && ctx.Err() == nil {
		snap.jobSets, snap.jobSetsRV = collectStartupSorted[jobsetv1alpha2.JobSet, *jobsetv1alpha2.JobSet](ctx, s, "JobSet", "JobSets",
			adaptList(s.jobsetClient.JobsetV1alpha2().JobSets("").List,
				func(l *jobsetv1alpha2.JobSetList) ([]jobsetv1alpha2.JobSet, string) {
					return l.Items, l.ResourceVersion
				}))
	}

	if s.kubeClient != nil && ctx.Err() == nil {
		snap.jobs, snap.jobsRV = collectStartupSorted[batchv1.Job, *batchv1.Job](ctx, s, "", "Jobs",
			adaptList(s.kubeClient.BatchV1().Jobs("").List,
				func(l *batchv1.JobList) ([]batchv1.Job, string) { return l.Items, l.ResourceVersion }))
	}

	if s.dynamicClient != nil && ctx.Err() == nil {
		snap.rayJobs, snap.rayJobsRV = s.listInitialDynamic(ctx, rayJobGVR, "RayJob")
		snap.lwsList, snap.lwsRV = s.listInitialDynamic(ctx, lwsGVR, "LeaderWorkerSet")
		snap.rayClusters, snap.rayClustersRV = s.listInitialDynamic(ctx, rayClusterGVR, "RayCluster")
	}

	if s.kueueClient != nil && ctx.Err() == nil {
		kc := s.kueueClient.KueueV1beta2()
		snap.workloads, snap.workloadsRV = collectStartupSorted[kueuev1beta2.Workload, *kueuev1beta2.Workload](ctx, s, "Workload", "Kueue Workloads",
			adaptList(kc.Workloads("").List,
				func(l *kueuev1beta2.WorkloadList) ([]kueuev1beta2.Workload, string) {
					return l.Items, l.ResourceVersion
				}))

		// List Kueue queues/cohorts/flavors once during Phase A so protected names are registered
		// before Phase B emits any t0 events (and reuse these slices in scrapeInitialInfraAt).
		snap.clusterQueues = collectStartupInfra(ctx, s, "ClusterQueue", "ClusterQueues",
			adaptList(kc.ClusterQueues().List,
				func(l *kueuev1beta2.ClusterQueueList) ([]kueuev1beta2.ClusterQueue, string) {
					return l.Items, l.ResourceVersion
				}))
		snap.cohorts = collectStartupInfra(ctx, s, "Cohort", "Cohorts",
			adaptList(kc.Cohorts().List,
				func(l *kueuev1beta2.CohortList) ([]kueuev1beta2.Cohort, string) { return l.Items, l.ResourceVersion }))
		snap.localQueues = collectStartupInfra(ctx, s, "LocalQueue", "LocalQueues",
			adaptList(kc.LocalQueues("").List,
				func(l *kueuev1beta2.LocalQueueList) ([]kueuev1beta2.LocalQueue, string) {
					return l.Items, l.ResourceVersion
				}))
		snap.resourceFlavors = collectStartupInfra(ctx, s, "ResourceFlavor", "ResourceFlavors",
			adaptList(kc.ResourceFlavors().List,
				func(l *kueuev1beta2.ResourceFlavorList) ([]kueuev1beta2.ResourceFlavor, string) {
					return l.Items, l.ResourceVersion
				}))
		snap.topologies = collectStartupInfra(ctx, s, "Topology", "Topologies",
			adaptList(kc.Topologies().List,
				func(l *kueuev1beta2.TopologyList) ([]kueuev1beta2.Topology, string) {
					return l.Items, l.ResourceVersion
				}))
		if isStrictAnonymization(s.hasher) {
			snap.workloadPriorityClasses = collectStartupInfra(ctx, s, "WorkloadPriorityClass", "WorkloadPriorityClasses",
				adaptList(kc.WorkloadPriorityClasses().List,
					func(l *kueuev1beta2.WorkloadPriorityClassList) ([]kueuev1beta2.WorkloadPriorityClass, string) {
						return l.Items, l.ResourceVersion
					}))
		}
	}
	if isStrictAnonymization(s.hasher) && s.kubeClient != nil && ctx.Err() == nil {
		snap.runtimeClasses = collectStartupInfra(ctx, s, "RuntimeClass", "RuntimeClasses",
			adaptList(s.kubeClient.NodeV1().RuntimeClasses().List,
				func(l *nodev1.RuntimeClassList) ([]nodev1.RuntimeClass, string) {
					return l.Items, l.ResourceVersion
				}))
		snap.priorityClasses = collectStartupInfra(ctx, s, "PriorityClass", "PriorityClasses",
			adaptList(s.kubeClient.SchedulingV1().PriorityClasses().List,
				func(l *schedulingv1.PriorityClassList) ([]schedulingv1.PriorityClass, string) {
					return l.Items, l.ResourceVersion
				}))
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
	if snap.hasConfig && snap.configPayload != nil && snap.configRawNSLS != nil {
		attachSanitizedManagedJobsNSSelector(snap.configPayload, snap.configRawNSLS, s.hasher)
	}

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

func (s *Scraper) registerProtectedNamesFromStartup(snap *initialStartupSnapshot) {
	if snap == nil || !isFullAnonymization(s.hasher) {
		return
	}
	var batch protectedNameBatch
	for i := range snap.nodes.items {
		batch.add("Node", snap.nodes.items[i].Name)
	}
	// Register all Namespaces and LocalQueues unconditionally (even when out of scope) so their names
	// never leak in plaintext if referenced by unmapped labels/taints/selectors on in-scope objects
	// and remain consistently hashed if a namespace enters scope mid-run.
	for i := range snap.namespaces.items {
		batch.add("Namespace", snap.namespaces.items[i].Name)
	}
	for i := range snap.clusterQueues.items {
		collectClusterQueueProtectedNames(&batch, &snap.clusterQueues.items[i])
	}
	for i := range snap.cohorts.items {
		collectCohortProtectedNames(&batch, &snap.cohorts.items[i])
	}
	for i := range snap.localQueues.items {
		collectLocalQueueProtectedNames(&batch, &snap.localQueues.items[i])
	}
	for i := range snap.resourceFlavors.items {
		collectResourceFlavorProtectedNames(&batch, &snap.resourceFlavors.items[i])
	}
	for i := range snap.topologies.items {
		collectTopologyProtectedNames(&batch, &snap.topologies.items[i])
	}
	if isStrictAnonymization(s.hasher) {
		for i := range snap.workloadPriorityClasses.items {
			batch.add("WorkloadPriorityClass", snap.workloadPriorityClasses.items[i].Name)
		}
		for i := range snap.runtimeClasses.items {
			batch.add("RuntimeClass", snap.runtimeClasses.items[i].Name)
		}
		for i := range snap.priorityClasses.items {
			if !isBuiltInSystemPriorityClass(snap.priorityClasses.items[i].Name) {
				batch.add("PriorityClass", snap.priorityClasses.items[i].Name)
			}
		}
	}
	batch.flush(s.hasher)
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
