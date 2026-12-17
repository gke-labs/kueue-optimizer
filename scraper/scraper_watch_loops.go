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
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
)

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
