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
	"maps"
	"time"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	leaderworkersetv1 "sigs.k8s.io/lws/api/leaderworkerset/v1"
)

func applyOpts[T any](obj T, opts []func(T)) T {
	for _, opt := range opts {
		opt(obj)
	}
	return obj
}

func mergeStrMap(dst *map[string]string, src map[string]string) {
	if len(src) == 0 {
		return
	}
	if *dst == nil {
		*dst = make(map[string]string, len(src))
	}
	maps.Copy(*dst, src)
}

func testOwnerRef(apiVersion, kind, name string, controller bool, uid ...string) metav1.OwnerReference {
	ref := metav1.OwnerReference{APIVersion: apiVersion, Kind: kind, Name: name}
	if controller {
		ref.Controller = ptr.To(true)
	}
	if len(uid) > 0 && uid[0] != "" {
		ref.UID = k8stypes.UID(uid[0])
	}
	return ref
}

func testResList(pairs ...string) corev1.ResourceList {
	out := make(corev1.ResourceList, len(pairs)/2)
	for i := 0; i+1 < len(pairs); i += 2 {
		out[corev1.ResourceName(pairs[i])] = resource.MustParse(pairs[i+1])
	}
	return out
}

func testKueueConfigMap(yamlBody string) *corev1.ConfigMap {
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: DefaultKueueConfigMapName, Namespace: DefaultKueueNamespace},
		Data:       map[string]string{"controller_manager_config.yaml": yamlBody},
	}
}

func testNS(name string, labels ...map[string]string) *corev1.Namespace {
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}}
	for _, m := range labels {
		mergeStrMap(&ns.Labels, m)
	}
	return ns
}

func testNode(name string, opts ...func(*corev1.Node)) *corev1.Node {
	return applyOpts(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}}, opts)
}

func withNodeRV(rv string) func(*corev1.Node) {
	return func(n *corev1.Node) { n.ResourceVersion = rv }
}

func withNodePhase(phase corev1.NodePhase) func(*corev1.Node) {
	return func(n *corev1.Node) { n.Status.Phase = phase }
}

func withNodeLabels(labels map[string]string) func(*corev1.Node) {
	return func(n *corev1.Node) { mergeStrMap(&n.Labels, labels) }
}

func withNodeResources(pairs ...string) func(*corev1.Node) {
	return func(n *corev1.Node) {
		rl := testResList(pairs...)
		n.Status.Capacity = rl.DeepCopy()
		n.Status.Allocatable = rl.DeepCopy()
	}
}

func withNodeTaints(taints ...corev1.Taint) func(*corev1.Node) {
	return func(n *corev1.Node) { n.Spec.Taints = append(n.Spec.Taints, taints...) }
}

func testPod(ns, name string, opts ...func(*corev1.Pod)) *corev1.Pod {
	return applyOpts(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns}}, opts)
}

func withPodUID(uid string) func(*corev1.Pod) {
	return func(p *corev1.Pod) { p.UID = k8stypes.UID(uid) }
}

func withPodRV(rv string) func(*corev1.Pod) {
	return func(p *corev1.Pod) { p.ResourceVersion = rv }
}

func withPodCreated(t time.Time) func(*corev1.Pod) {
	return func(p *corev1.Pod) { p.CreationTimestamp = metav1.NewTime(t) }
}

func withPodLabels(labels map[string]string) func(*corev1.Pod) {
	return func(p *corev1.Pod) { mergeStrMap(&p.Labels, labels) }
}

func withPodAnnotations(ann map[string]string) func(*corev1.Pod) {
	return func(p *corev1.Pod) { mergeStrMap(&p.Annotations, ann) }
}

func withPodQueue(lq string) func(*corev1.Pod) {
	return func(p *corev1.Pod) {
		if lq != "" {
			mergeStrMap(&p.Labels, map[string]string{KueueQueueLabel: lq})
		}
	}
}

func withPodOwner(apiVersion, kind, name string, controller bool, uid ...string) func(*corev1.Pod) {
	return func(p *corev1.Pod) {
		p.OwnerReferences = append(p.OwnerReferences, testOwnerRef(apiVersion, kind, name, controller, uid...))
	}
}

func withPodPhase(phase corev1.PodPhase) func(*corev1.Pod) {
	return func(p *corev1.Pod) { p.Status.Phase = phase }
}

func withPodRunning(nodeName string) func(*corev1.Pod) {
	return func(p *corev1.Pod) {
		p.Spec.NodeName = nodeName
		p.Status.Phase = corev1.PodRunning
		if len(p.Spec.Containers) == 0 {
			p.Spec.Containers = []corev1.Container{{Name: "c", Image: DefaultPauseImage}}
		}
	}
}

func withPodReqs(pairs ...string) func(*corev1.Pod) {
	return func(p *corev1.Pod) {
		if len(p.Spec.Containers) == 0 {
			p.Spec.Containers = []corev1.Container{{Name: "c", Image: DefaultPauseImage}}
		}
		p.Spec.Containers[0].Resources.Requests = testResList(pairs...)
	}
}

func withPodGated(gates ...string) func(*corev1.Pod) {
	return func(p *corev1.Pod) {
		if len(gates) == 0 {
			gates = []string{KueueAdmissionGateName}
		}
		for _, g := range gates {
			p.Spec.SchedulingGates = append(p.Spec.SchedulingGates, corev1.PodSchedulingGate{Name: g})
		}
		if len(p.Spec.Containers) == 0 {
			p.Spec.Containers = []corev1.Container{{Name: "c", Image: DefaultPauseImage}}
		}
	}
}

func withPodContainer(name, image string, reqs ...corev1.ResourceList) func(*corev1.Pod) {
	return func(p *corev1.Pod) {
		c := corev1.Container{Name: name, Image: image}
		if len(reqs) > 0 && reqs[0] != nil {
			c.Resources = corev1.ResourceRequirements{Requests: reqs[0]}
		}
		p.Spec.Containers = []corev1.Container{c}
	}
}

func testWorkload(ns, name string, opts ...func(*kueuev1beta2.Workload)) *kueuev1beta2.Workload {
	return applyOpts(&kueuev1beta2.Workload{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns}}, opts)
}

func withWlUID(uid string) func(*kueuev1beta2.Workload) {
	return func(wl *kueuev1beta2.Workload) { wl.UID = k8stypes.UID(uid) }
}

func withWlCreated(t time.Time) func(*kueuev1beta2.Workload) {
	return func(wl *kueuev1beta2.Workload) { wl.CreationTimestamp = metav1.NewTime(t) }
}

func withWlLabels(labels map[string]string) func(*kueuev1beta2.Workload) {
	return func(wl *kueuev1beta2.Workload) { mergeStrMap(&wl.Labels, labels) }
}

func withWlAnnotations(ann map[string]string) func(*kueuev1beta2.Workload) {
	return func(wl *kueuev1beta2.Workload) { mergeStrMap(&wl.Annotations, ann) }
}

func withWlQueue(lq string) func(*kueuev1beta2.Workload) {
	return func(wl *kueuev1beta2.Workload) { wl.Spec.QueueName = kueuev1beta2.LocalQueueName(lq) }
}

func withWlOwner(apiVersion, kind, name string, controller bool, uid ...string) func(*kueuev1beta2.Workload) {
	return func(wl *kueuev1beta2.Workload) {
		wl.OwnerReferences = append(wl.OwnerReferences, testOwnerRef(apiVersion, kind, name, controller, uid...))
	}
}

func withWlPodSets(sets ...kueuev1beta2.PodSet) func(*kueuev1beta2.Workload) {
	return func(wl *kueuev1beta2.Workload) { wl.Spec.PodSets = sets }
}

func withWlAdmission(cq string) func(*kueuev1beta2.Workload) {
	return func(wl *kueuev1beta2.Workload) {
		wl.Status.Admission = &kueuev1beta2.Admission{ClusterQueue: kueuev1beta2.ClusterQueueReference(cq)}
	}
}

func withWlCluster(cluster string) func(*kueuev1beta2.Workload) {
	return func(wl *kueuev1beta2.Workload) { wl.Status.ClusterName = ptr.To(cluster) }
}

func withWlNominated(clusters ...string) func(*kueuev1beta2.Workload) {
	return func(wl *kueuev1beta2.Workload) { wl.Status.NominatedClusterNames = clusters }
}

func wlCond(condType string, status metav1.ConditionStatus, reason string, at time.Time, msg ...string) metav1.Condition {
	c := metav1.Condition{Type: condType, Status: status, Reason: reason, LastTransitionTime: metav1.NewTime(at)}
	if len(msg) > 0 {
		c.Message = msg[0]
	}
	return c
}

func withWlCond(condType string, status metav1.ConditionStatus, reason string, at time.Time, msg ...string) func(*kueuev1beta2.Workload) {
	return func(wl *kueuev1beta2.Workload) {
		wl.Status.Conditions = append(wl.Status.Conditions, wlCond(condType, status, reason, at, msg...))
	}
}

func withWlConds(conds ...metav1.Condition) func(*kueuev1beta2.Workload) {
	return func(wl *kueuev1beta2.Workload) { wl.Status.Conditions = append(wl.Status.Conditions, conds...) }
}

func withWlAdmitted(cq string, at time.Time) func(*kueuev1beta2.Workload) {
	return func(wl *kueuev1beta2.Workload) {
		if cq != "" {
			wl.Status.Admission = &kueuev1beta2.Admission{ClusterQueue: kueuev1beta2.ClusterQueueReference(cq)}
		}
		wl.Status.Conditions = append(wl.Status.Conditions, wlCond(kueuev1beta2.WorkloadAdmitted, metav1.ConditionTrue, "Admitted", at))
	}
}

func withWlFinished(reason string, at time.Time, msg ...string) func(*kueuev1beta2.Workload) {
	return withWlCond(kueuev1beta2.WorkloadFinished, metav1.ConditionTrue, reason, at, msg...)
}

func withWlEvicted(reason string, at time.Time, msg ...string) func(*kueuev1beta2.Workload) {
	return withWlCond(kueuev1beta2.WorkloadEvicted, metav1.ConditionTrue, reason, at, msg...)
}

func withWlPreempted(reason string, at time.Time, msg ...string) func(*kueuev1beta2.Workload) {
	return withWlCond(kueuev1beta2.WorkloadPreempted, metav1.ConditionTrue, reason, at, msg...)
}

func testJob(ns, name, lq string, opts ...func(*batchv1.Job)) *batchv1.Job {
	j := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		Spec: batchv1.JobSpec{
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: DefaultPauseImage}}},
			},
		},
	}
	if lq != "" {
		j.Labels = map[string]string{KueueQueueLabel: lq}
	}
	return applyOpts(j, opts)
}

func withJobUID(uid string) func(*batchv1.Job) {
	return func(j *batchv1.Job) { j.UID = k8stypes.UID(uid) }
}

func withJobCreated(t time.Time) func(*batchv1.Job) {
	return func(j *batchv1.Job) { j.CreationTimestamp = metav1.NewTime(t) }
}

func withJobLabels(labels map[string]string) func(*batchv1.Job) {
	return func(j *batchv1.Job) { mergeStrMap(&j.Labels, labels) }
}

func withJobSuspend(suspended bool) func(*batchv1.Job) {
	return func(j *batchv1.Job) { j.Spec.Suspend = ptr.To(suspended) }
}

func withJobOwner(apiVersion, kind, name string, controller bool, uid ...string) func(*batchv1.Job) {
	return func(j *batchv1.Job) {
		j.OwnerReferences = append(j.OwnerReferences, testOwnerRef(apiVersion, kind, name, controller, uid...))
	}
}

func testJobSet(ns, name, lq string, opts ...func(*jobsetv1alpha2.JobSet)) *jobsetv1alpha2.JobSet {
	js := &jobsetv1alpha2.JobSet{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		Spec: jobsetv1alpha2.JobSetSpec{
			ReplicatedJobs: []jobsetv1alpha2.ReplicatedJob{{
				Name:     "workers",
				Replicas: 1,
				Template: batchv1.JobTemplateSpec{
					Spec: batchv1.JobSpec{
						Template: corev1.PodTemplateSpec{
							Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: DefaultPauseImage}}},
						},
					},
				},
			}},
		},
	}
	if lq != "" {
		js.Labels = map[string]string{KueueQueueLabel: lq}
	}
	return applyOpts(js, opts)
}

func withJSUID(uid string) func(*jobsetv1alpha2.JobSet) {
	return func(js *jobsetv1alpha2.JobSet) { js.UID = k8stypes.UID(uid) }
}

func withJSCreated(t time.Time) func(*jobsetv1alpha2.JobSet) {
	return func(js *jobsetv1alpha2.JobSet) { js.CreationTimestamp = metav1.NewTime(t) }
}

func withJSLabels(labels map[string]string) func(*jobsetv1alpha2.JobSet) {
	return func(js *jobsetv1alpha2.JobSet) { mergeStrMap(&js.Labels, labels) }
}

func withJSAnnotations(ann map[string]string) func(*jobsetv1alpha2.JobSet) {
	return func(js *jobsetv1alpha2.JobSet) { mergeStrMap(&js.Annotations, ann) }
}

func withJSSuspend(suspended bool) func(*jobsetv1alpha2.JobSet) {
	return func(js *jobsetv1alpha2.JobSet) { js.Spec.Suspend = ptr.To(suspended) }
}

func withJSManagedBy(mgr string) func(*jobsetv1alpha2.JobSet) {
	return func(js *jobsetv1alpha2.JobSet) { js.Spec.ManagedBy = ptr.To(mgr) }
}

func testDeployment(ns, name, lq string, replicas int32, opts ...func(*appsv1.Deployment)) *appsv1.Deployment {
	d := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		Spec: appsv1.DeploymentSpec{
			Replicas: ptr.To(replicas),
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": name}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": name}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: DefaultPauseImage}}},
			},
		},
	}
	if lq != "" {
		d.Labels = map[string]string{KueueQueueLabel: lq}
	}
	return applyOpts(d, opts)
}

func withDeployUID(uid string) func(*appsv1.Deployment) {
	return func(d *appsv1.Deployment) { d.UID = k8stypes.UID(uid) }
}

func withDeployCreated(t time.Time) func(*appsv1.Deployment) {
	return func(d *appsv1.Deployment) { d.CreationTimestamp = metav1.NewTime(t) }
}

func withDeployLabels(labels map[string]string) func(*appsv1.Deployment) {
	return func(d *appsv1.Deployment) { mergeStrMap(&d.Labels, labels) }
}

func withDeployTemplateLabels(labels map[string]string) func(*appsv1.Deployment) {
	return func(d *appsv1.Deployment) { mergeStrMap(&d.Spec.Template.Labels, labels) }
}

func withDeployReady(replicas, ready int32) func(*appsv1.Deployment) {
	return func(d *appsv1.Deployment) { d.Status.Replicas, d.Status.ReadyReplicas = replicas, ready }
}

func withDeployPaused(paused bool) func(*appsv1.Deployment) {
	return func(d *appsv1.Deployment) { d.Spec.Paused = paused }
}

func testReplicaSet(ns, name, deployName string, deployUID ...string) *appsv1.ReplicaSet {
	return &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:            name,
			Namespace:       ns,
			OwnerReferences: []metav1.OwnerReference{testOwnerRef("apps/v1", "Deployment", deployName, true, deployUID...)},
		},
	}
}

func testLWS(ns, name, lq string, replicas int32, opts ...func(*leaderworkersetv1.LeaderWorkerSet)) *leaderworkersetv1.LeaderWorkerSet {
	lws := &leaderworkersetv1.LeaderWorkerSet{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		Spec:       leaderworkersetv1.LeaderWorkerSetSpec{Replicas: ptr.To(replicas)},
	}
	if lq != "" {
		lws.Labels = map[string]string{KueueQueueLabel: lq}
	}
	return applyOpts(lws, opts)
}

func withLWSUID(uid string) func(*leaderworkersetv1.LeaderWorkerSet) {
	return func(l *leaderworkersetv1.LeaderWorkerSet) { l.UID = k8stypes.UID(uid) }
}

func withLWSCreated(t time.Time) func(*leaderworkersetv1.LeaderWorkerSet) {
	return func(l *leaderworkersetv1.LeaderWorkerSet) { l.CreationTimestamp = metav1.NewTime(t) }
}

func withLWSReady(replicas, ready int32) func(*leaderworkersetv1.LeaderWorkerSet) {
	return func(l *leaderworkersetv1.LeaderWorkerSet) {
		l.Status.Replicas, l.Status.ReadyReplicas = replicas, ready
	}
}

func testUnstructuredLWS(ns, name, lq string, replicas, size int64, uid string, created time.Time) *unstructured.Unstructured {
	meta := map[string]any{"name": name, "namespace": ns}
	if uid != "" {
		meta["uid"] = uid
	}
	if !created.IsZero() {
		meta["creationTimestamp"] = created.Format(time.RFC3339)
	}
	if lq != "" {
		meta["labels"] = map[string]any{KueueQueueLabel: lq}
	}
	return &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": leaderworkersetv1.GroupVersion.String(),
			"kind":       "LeaderWorkerSet",
			"metadata":   meta,
			"spec": map[string]any{
				"replicas": replicas,
				"leaderWorkerTemplate": map[string]any{
					"size": size,
					"workerTemplate": map[string]any{
						"spec": map[string]any{"containers": []any{map[string]any{"name": "c", "image": DefaultPauseImage}}},
					},
				},
			},
		},
	}
}

func testRayJob(ns, name, lq string, opts ...func(*rayv1.RayJob)) *rayv1.RayJob {
	rj := &rayv1.RayJob{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		Spec: rayv1.RayJobSpec{
			RayClusterSpec: &rayv1.RayClusterSpec{
				HeadGroupSpec: rayv1.HeadGroupSpec{
					Template: corev1.PodTemplateSpec{
						Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "head", Image: DefaultPauseImage}}},
					},
				},
			},
		},
	}
	if lq != "" {
		rj.Labels = map[string]string{KueueQueueLabel: lq}
	}
	return applyOpts(rj, opts)
}

func testRayCluster(ns, name, lq string, opts ...func(*rayv1.RayCluster)) *rayv1.RayCluster {
	rc := &rayv1.RayCluster{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		Spec: rayv1.RayClusterSpec{
			HeadGroupSpec: rayv1.HeadGroupSpec{
				Template: corev1.PodTemplateSpec{
					Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "head", Image: DefaultPauseImage}}},
				},
			},
		},
	}
	if lq != "" {
		rc.Labels = map[string]string{KueueQueueLabel: lq}
	}
	return applyOpts(rc, opts)
}

func testCQ(name string, opts ...func(*kueuev1beta2.ClusterQueue)) *kueuev1beta2.ClusterQueue {
	return applyOpts(&kueuev1beta2.ClusterQueue{ObjectMeta: metav1.ObjectMeta{Name: name}}, opts)
}

func testLQ(ns, name, cq string, opts ...func(*kueuev1beta2.LocalQueue)) *kueuev1beta2.LocalQueue {
	return applyOpts(&kueuev1beta2.LocalQueue{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		Spec:       kueuev1beta2.LocalQueueSpec{ClusterQueue: kueuev1beta2.ClusterQueueReference(cq)},
	}, opts)
}
