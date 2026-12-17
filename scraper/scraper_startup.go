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
	"sort"
	"sync"
	"time"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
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
