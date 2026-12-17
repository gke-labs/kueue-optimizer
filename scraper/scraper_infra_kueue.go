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
