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

	nodev1 "k8s.io/api/node/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
)

type kueueInfraSpec[T any, PT ptrMetaObj[T]] struct {
	kind        string
	namespaced  bool
	list        func(context.Context) ([]T, string, error)
	watch       func(context.Context, metav1.ListOptions) (watch.Interface, error)
	inScope     func(PT) bool
	sanitize    func(PT, SensitiveDataHasher) map[string]any
	preRegister func(*protectedNameBatch, PT)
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
	var preReg func([]T)
	if spec.preRegister != nil {
		preReg = func(list []T) {
			if !isFullAnonymization(s.hasher) || len(list) == 0 {
				return
			}
			var batch protectedNameBatch
			for i := range list {
				spec.preRegister(&batch, PT(&list[i]))
			}
			batch.flush(s.hasher)
		}
	}
	return reconcileInfraItems(
		s,
		spec.kind,
		now,
		listStartedAt,
		rv,
		items,
		preReg,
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
		ctx,
		s,
		spec.kind,
		now,
		spec.list,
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
			if spec.preRegister != nil && isFullAnonymization(s.hasher) {
				var batch protectedNameBatch
				spec.preRegister(&batch, obj)
				batch.flush(s.hasher)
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
	fromSnap func(*initialStartupSnapshot) startupInfraSlice[T],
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
			sl := fromSnap(snap)
			if !sl.present {
				return "", false
			}
			startAt := sl.startAt
			if startAt.IsZero() {
				startAt = snapshotStartTime(now)
			}
			return reconcileInfraSpec(s, spec, sl.items, now, startAt, sl.rv), true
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
			list: adaptList(kc.ClusterQueues().List, func(l *kueuev1beta2.ClusterQueueList) ([]kueuev1beta2.ClusterQueue, string) {
				return l.Items, l.ResourceVersion
			}),
			watch:       kc.ClusterQueues().Watch,
			sanitize:    SanitizeClusterQueue,
			preRegister: collectClusterQueueProtectedNames,
		}, func(snap *initialStartupSnapshot) startupInfraSlice[kueuev1beta2.ClusterQueue] {
			return snap.clusterQueues
		}),
		newKueueInfraBinding(s, kueueInfraSpec[kueuev1beta2.Cohort, *kueuev1beta2.Cohort]{
			kind:        "Cohort",
			list:        adaptList(kc.Cohorts().List, func(l *kueuev1beta2.CohortList) ([]kueuev1beta2.Cohort, string) { return l.Items, l.ResourceVersion }),
			watch:       kc.Cohorts().Watch,
			sanitize:    SanitizeCohort,
			preRegister: collectCohortProtectedNames,
		}, func(snap *initialStartupSnapshot) startupInfraSlice[kueuev1beta2.Cohort] {
			return snap.cohorts
		}),
		newKueueInfraBinding(s, kueueInfraSpec[kueuev1beta2.LocalQueue, *kueuev1beta2.LocalQueue]{
			kind:       "LocalQueue",
			namespaced: true,
			list: adaptList(kc.LocalQueues("").List, func(l *kueuev1beta2.LocalQueueList) ([]kueuev1beta2.LocalQueue, string) {
				return l.Items, l.ResourceVersion
			}),
			watch: kc.LocalQueues("").Watch,
			inScope: func(lq *kueuev1beta2.LocalQueue) bool {
				return lq != nil && s.namespaceInScope(lq.Namespace)
			},
			sanitize:    SanitizeLocalQueue,
			preRegister: collectLocalQueueProtectedNames,
		}, func(snap *initialStartupSnapshot) startupInfraSlice[kueuev1beta2.LocalQueue] {
			return snap.localQueues
		}),
		newKueueInfraBinding(s, kueueInfraSpec[kueuev1beta2.ResourceFlavor, *kueuev1beta2.ResourceFlavor]{
			kind: "ResourceFlavor",
			list: adaptList(kc.ResourceFlavors().List, func(l *kueuev1beta2.ResourceFlavorList) ([]kueuev1beta2.ResourceFlavor, string) {
				return l.Items, l.ResourceVersion
			}),
			watch:       kc.ResourceFlavors().Watch,
			sanitize:    SanitizeResourceFlavor,
			preRegister: collectResourceFlavorProtectedNames,
		}, func(snap *initialStartupSnapshot) startupInfraSlice[kueuev1beta2.ResourceFlavor] {
			return snap.resourceFlavors
		}),
		newKueueInfraBinding(s, kueueInfraSpec[kueuev1beta2.Topology, *kueuev1beta2.Topology]{
			kind: "Topology",
			list: adaptList(kc.Topologies().List, func(l *kueuev1beta2.TopologyList) ([]kueuev1beta2.Topology, string) {
				return l.Items, l.ResourceVersion
			}),
			watch:       kc.Topologies().Watch,
			sanitize:    SanitizeTopology,
			preRegister: collectTopologyProtectedNames,
		}, func(snap *initialStartupSnapshot) startupInfraSlice[kueuev1beta2.Topology] {
			return snap.topologies
		}),
		newKueueInfraBinding(s, kueueInfraSpec[kueuev1beta2.WorkloadPriorityClass, *kueuev1beta2.WorkloadPriorityClass]{
			kind: "WorkloadPriorityClass",
			list: adaptList(kc.WorkloadPriorityClasses().List, func(l *kueuev1beta2.WorkloadPriorityClassList) ([]kueuev1beta2.WorkloadPriorityClass, string) {
				return l.Items, l.ResourceVersion
			}),
			watch:    kc.WorkloadPriorityClasses().Watch,
			sanitize: SanitizeWorkloadPriorityClass,
			preRegister: func(b *protectedNameBatch, wpc *kueuev1beta2.WorkloadPriorityClass) {
				if wpc != nil && isStrictAnonymization(s.hasher) {
					b.add("WorkloadPriorityClass", wpc.Name)
				}
			},
		}, func(snap *initialStartupSnapshot) startupInfraSlice[kueuev1beta2.WorkloadPriorityClass] {
			return snap.workloadPriorityClasses
		}),
		newKueueInfraBinding(s, kueueInfraSpec[kueuev1beta2.AdmissionCheck, *kueuev1beta2.AdmissionCheck]{
			kind: "AdmissionCheck",
			list: adaptList(kc.AdmissionChecks().List, func(l *kueuev1beta2.AdmissionCheckList) ([]kueuev1beta2.AdmissionCheck, string) {
				return l.Items, l.ResourceVersion
			}),
			watch:    kc.AdmissionChecks().Watch,
			sanitize: SanitizeAdmissionCheck,
		}, nil),
		newKueueInfraBinding(s, kueueInfraSpec[kueuev1beta2.MultiKueueConfig, *kueuev1beta2.MultiKueueConfig]{
			kind: "MultiKueueConfig",
			list: adaptList(kc.MultiKueueConfigs().List, func(l *kueuev1beta2.MultiKueueConfigList) ([]kueuev1beta2.MultiKueueConfig, string) {
				return l.Items, l.ResourceVersion
			}),
			watch:    kc.MultiKueueConfigs().Watch,
			sanitize: SanitizeMultiKueueConfig,
		}, nil),
		newKueueInfraBinding(s, kueueInfraSpec[kueuev1beta2.MultiKueueCluster, *kueuev1beta2.MultiKueueCluster]{
			kind: "MultiKueueCluster",
			list: adaptList(kc.MultiKueueClusters().List, func(l *kueuev1beta2.MultiKueueClusterList) ([]kueuev1beta2.MultiKueueCluster, string) {
				return l.Items, l.ResourceVersion
			}),
			watch:    kc.MultiKueueClusters().Watch,
			sanitize: SanitizeMultiKueueCluster,
		}, nil),
	}
}

func (s *Scraper) reconcileRuntimeClassesList(items []nodev1.RuntimeClass, now, listStartedAt time.Time, rv string) {
	reconcileInfraItems(
		s,
		"RuntimeClass",
		now,
		listStartedAt,
		rv,
		items,
		nil,
		func(rc *nodev1.RuntimeClass) (string, string, string, string, map[string]any, bool) {
			return rc.Name, rc.Name, "", rc.ResourceVersion, SanitizeRuntimeClass(rc, s.hasher), true
		},
	)
}

func (s *Scraper) scrapeRuntimeClasses(ctx context.Context, now time.Time) {
	if s.kubeClient == nil {
		return
	}
	_, _ = scrapeInfraList(
		ctx,
		s,
		"RuntimeClass",
		now,
		adaptList(s.kubeClient.NodeV1().RuntimeClasses().List, func(l *nodev1.RuntimeClassList) ([]nodev1.RuntimeClass, string) { return l.Items, l.ResourceVersion }),
		func(rc *nodev1.RuntimeClass) (string, string, string, string, map[string]any, bool) {
			return rc.Name, rc.Name, "", rc.ResourceVersion, SanitizeRuntimeClass(rc, s.hasher), true
		},
	)
}

func (s *Scraper) reconcilePriorityClassesList(items []schedulingv1.PriorityClass, now, listStartedAt time.Time, rv string) {
	reconcileInfraItems(
		s,
		"PriorityClass",
		now,
		listStartedAt,
		rv,
		items,
		nil,
		func(pc *schedulingv1.PriorityClass) (string, string, string, string, map[string]any, bool) {
			if pc.Name == "system-cluster-critical" || pc.Name == "system-node-critical" {
				return "", "", "", "", nil, false
			}
			return pc.Name, pc.Name, "", pc.ResourceVersion, SanitizePriorityClass(pc, s.hasher), true
		},
	)
}

func (s *Scraper) scrapePriorityClasses(ctx context.Context, now time.Time) {
	if s.kubeClient == nil {
		return
	}
	_, _ = scrapeInfraList(
		ctx,
		s,
		"PriorityClass",
		now,
		adaptList(s.kubeClient.SchedulingV1().PriorityClasses().List, func(l *schedulingv1.PriorityClassList) ([]schedulingv1.PriorityClass, string) {
			return l.Items, l.ResourceVersion
		}),
		func(pc *schedulingv1.PriorityClass) (string, string, string, string, map[string]any, bool) {
			if pc.Name == "system-cluster-critical" || pc.Name == "system-node-critical" {
				return "", "", "", "", nil, false
			}
			return pc.Name, pc.Name, "", pc.ResourceVersion, SanitizePriorityClass(pc, s.hasher), true
		},
	)
}
