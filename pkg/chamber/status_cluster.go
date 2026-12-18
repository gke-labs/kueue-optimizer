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

package chamber

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// ClusterStatusSnapshot summarizes live JobSets, Kueue Workloads, ClusterQueues, and KWOK Pods.
type ClusterStatusSnapshot struct {
	JobSetsTotal    int
	JobSetsActive   int
	JobSetsComplete int
	JobSetsFailed   int
	JobSetsSuspend  int
	CompletedJobIDs map[string]bool

	WorkloadsAdmitted      int
	WorkloadsQuotaReserved int
	WorkloadsPending       int
	WorkloadsFinished      int
	WorkloadsEvicted       int
	WorkloadsQueryOK       bool
	Reachable              bool
	PresentWorkloadKeys    map[[2]string]bool
	FinishedWorkloadKeys   map[[2]string]bool
	EvictedWorkloadKeys    map[[2]string]bool
	RawWorkloads           []map[string]any

	PodsRunning   int
	PodsPending   int
	PodsSucceeded int
	PodsFailed    int

	CQSummary        []string
	CQAdmittedByName map[string]int
	CQPendingByName  map[string]int
}

func newClusterStatusSnapshot() ClusterStatusSnapshot {
	return ClusterStatusSnapshot{
		CompletedJobIDs:      map[string]bool{},
		PresentWorkloadKeys:  map[[2]string]bool{},
		FinishedWorkloadKeys: map[[2]string]bool{},
		EvictedWorkloadKeys:  map[[2]string]bool{},
		CQAdmittedByName:     map[string]int{},
		CQPendingByName:      map[string]int{},
		Reachable:            true,
	}
}

// QueryClusterStatusOptions configures QueryClusterStatus.
type QueryClusterStatusOptions struct {
	AccelResource         string
	WorkloadNamespaces    []string
	IncludeKueueWorkloads bool
	FastFail              bool
	RequestTimeout        time.Duration
	WatchCache            *k8sclient.ClusterWatchCache
}

type clusterStatusQuerySpec struct {
	AccelResource          string
	WorkloadNamespaces     []string
	IncludeClusterQueues   bool
	IncludeJobSets         bool
	IncludeWorkloads       bool
	IncludePods            bool
	PreserveCQIfEmpty      bool
	ScopeSingleNSWorkloads bool
	PreloadedWorkloads     []map[string]any
	WatchCache             *k8sclient.ClusterWatchCache
	FastFail               bool
	RequestTimeout         time.Duration
}

func listItemsChecked(
	ctx context.Context,
	cc *k8sclient.ChamberClient,
	path string,
	reqOpts k8sclient.RequestOptions,
) ([]map[string]any, bool, bool, error) {
	stCode, raw, err := cc.APIRequest(ctx, http.MethodGet, path, nil, "", reqOpts)
	if err != nil {
		return nil, false, true, err
	}
	if stCode != http.StatusOK || len(raw) == 0 {
		unreachable := stCode >= http.StatusInternalServerError || stCode == 0
		return nil, false, unreachable, fmt.Errorf("GET %s returned HTTP %d", path, stCode)
	}
	var parsed struct {
		Items []map[string]any `json:"items"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, false, false, fmt.Errorf("decode %s list: %w", path, err)
	}
	return parsed.Items, true, false, nil
}

func defaultObjNamespace(obj map[string]any) string {
	if ns := schema.MetaNamespace(obj); ns != "" {
		return ns
	}
	return schema.DefaultNamespace
}

// QueryClusterStatus queries ClusterQueues, JobSets, optional Kueue Workloads, and Pods from the virtual cluster.
func QueryClusterStatus(ctx context.Context, mgr *ChamberManager, opts QueryClusterStatusOptions) ClusterStatusSnapshot {
	return queryClusterStatusCore(ctx, mgr, clusterStatusQuerySpec{
		AccelResource:        opts.AccelResource,
		WorkloadNamespaces:   opts.WorkloadNamespaces,
		IncludeClusterQueues: true,
		IncludeJobSets:       true,
		IncludeWorkloads:     opts.IncludeKueueWorkloads,
		IncludePods:          true,
		PreserveCQIfEmpty:    true,
		WatchCache:           opts.WatchCache,
		FastFail:             opts.FastFail,
		RequestTimeout:       opts.RequestTimeout,
	})
}

func queryClusterStatusCore(ctx context.Context, mgr *ChamberManager, spec clusterStatusQuerySpec) ClusterStatusSnapshot {
	snap := newClusterStatusSnapshot()
	var cc *k8sclient.ChamberClient
	wc := spec.WatchCache
	mgrWorkloadNS := schema.DefaultNamespace
	if mgr != nil {
		cc = mgr.ChamberClient()
		if wc == nil {
			wc = mgr.WatchCache()
		}
		if s := strings.TrimSpace(mgr.WorkloadNamespace); s != "" {
			mgrWorkloadNS = s
		}
	}
	// Never mask live outage/unreachability probes (FastFail == true) with cached watch data,
	// and automatically bypass the cache whenever any informer watch stream reports an error.
	useWatchCache := !spec.FastFail && wc != nil && wc.IsHealthy()
	needsLive := spec.IncludeClusterQueues || spec.IncludeJobSets ||
		(spec.IncludeWorkloads && spec.PreloadedWorkloads == nil) ||
		spec.IncludePods
	if cc == nil && !useWatchCache && spec.PreloadedWorkloads == nil {
		snap.Reachable = false
		return snap
	}

	var nsFilter map[string]bool
	if len(spec.WorkloadNamespaces) > 0 {
		nsFilter = make(map[string]bool, len(spec.WorkloadNamespaces))
		for _, ns := range spec.WorkloadNamespaces {
			if s := strings.TrimSpace(ns); s != "" {
				nsFilter[s] = true
			}
		}
		if len(nsFilter) == 0 {
			nsFilter = nil
		}
	}
	singleNS := ""
	if len(nsFilter) == 1 {
		for ns := range nsFilter {
			singleNS = ns
		}
	}
	// When no WorkloadNamespaces filter is specified, JobSets and Pods are scoped to
	// mgr.WorkloadNamespace to match the non-cache REST path (avoiding kube-system/infra-pods).
	defaultScopedNS := singleNS
	if nsFilter == nil && defaultScopedNS == "" && mgr != nil && strings.TrimSpace(mgr.WorkloadNamespace) != "" {
		defaultScopedNS = strings.TrimSpace(mgr.WorkloadNamespace)
	}

	reqOpts := k8sclient.DefaultRequestOptions()
	if spec.FastFail {
		to := spec.RequestTimeout
		if to <= 0 {
			to = 3 * time.Second
		}
		reqOpts = k8sclient.FastFailRequestOptions(to)
	} else if spec.RequestTimeout > 0 {
		reqOpts.Timeout = spec.RequestTimeout
	}
	liveOK := false
	liveRESTOK := false
	anyUnreachable := false
	preloadedOK := false

	// 1. ClusterQueues
	if spec.IncludeClusterQueues && (useWatchCache || cc != nil) {
		var (
			items       []map[string]any
			ok          bool
			fromCache   bool
			unreachable bool
			err         error
		)
		if useWatchCache {
			items, err = wc.ListClusterQueues()
			if err == nil {
				ok = true
				fromCache = true
			} else {
				useWatchCache = false
			}
		}
		if !ok && cc != nil {
			items, ok, unreachable, err = listItemsChecked(ctx, cc, "/apis/kueue.x-k8s.io/v1beta2/clusterqueues", reqOpts)
		}
		if ok {
			liveOK = true
			if !fromCache {
				liveRESTOK = true
			}
			for _, item := range items {
				name := schema.MetaName(item)
				if name == "" {
					name = "?"
				}
				st := schema.AsMap(item["status"])
				adm, _ := schema.AsInt(st["admittedWorkloads"])
				pend, _ := schema.AsInt(st["pendingWorkloads"])
				snap.WorkloadsAdmitted += adm
				snap.WorkloadsPending += pend
				snap.CQAdmittedByName[name] = adm
				snap.CQPendingByName[name] = pend

				accelUsed := ""
				if spec.AccelResource != "" {
					var accelSum resource.Quantity
					foundAccel := false
					for _, flv := range schema.SliceOfMaps(st["flavorsReservation"]) {
						for _, rm := range schema.SliceOfMaps(flv["resources"]) {
							if schema.AnyToString(rm["name"]) == spec.AccelResource {
								foundAccel = true
								tot := strings.TrimSpace(schema.AnyToString(rm["total"]))
								if tot == "" {
									continue
								}
								if q, qErr := resource.ParseQuantity(tot); qErr == nil {
									accelSum.Add(q)
								}
							}
						}
					}
					if foundAccel {
						parts := strings.Split(spec.AccelResource, "/")
						accelUsed = fmt.Sprintf(",%s=%s", parts[len(parts)-1], accelSum.String())
					}
				}
				snap.CQSummary = append(snap.CQSummary, fmt.Sprintf("%s[adm=%d,pend=%d%s]", name, adm, pend, accelUsed))
			}
		} else if err != nil {
			if unreachable {
				anyUnreachable = true
				if spec.FastFail {
					snap.Reachable = false
					return snap
				}
			}
		}
	}

	// 2. JobSets
	if spec.IncludeJobSets && (useWatchCache || cc != nil) {
		var (
			items       []map[string]any
			ok          bool
			fromCache   bool
			unreachable bool
			err         error
		)
		if useWatchCache && wc.WatchesJobSets() {
			items, err = wc.ListJobSets(defaultScopedNS)
			if err == nil {
				ok = true
				fromCache = true
			} else {
				useWatchCache = false
			}
		}
		if !ok && cc != nil {
			jsPath := fmt.Sprintf("/apis/jobset.x-k8s.io/v1alpha2/namespaces/%s/jobsets", url.PathEscape(mgrWorkloadNS))
			if nsFilter != nil && (len(nsFilter) > 1 || !nsFilter[mgrWorkloadNS]) {
				jsPath = "/apis/jobset.x-k8s.io/v1alpha2/jobsets"
			}
			items, ok, unreachable, err = listItemsChecked(ctx, cc, jsPath, reqOpts)
		}
		if ok {
			liveOK = true
			if !fromCache {
				liveRESTOK = true
			}
			for _, item := range items {
				ns := defaultObjNamespace(item)
				if nsFilter != nil && !nsFilter[ns] {
					continue
				}
				snap.JobSetsTotal++
				jid := schema.AnyToString(schema.MetaAnnotations(item)["kueue-optimizer.gke.io/job-id"])
				if jid == "" {
					jid = schema.AnyToString(schema.MetaLabels(item)["kueue-optimizer.gke.io/job-id"])
				}
				switch {
				case schema.HasConditionTrue(item, "Completed"):
					snap.JobSetsComplete++
					snap.WorkloadsFinished++
					if jid != "" {
						snap.CompletedJobIDs[jid] = true
					}
				case schema.HasConditionTrue(item, "Failed"):
					snap.JobSetsFailed++
					snap.WorkloadsFinished++
					if jid != "" {
						snap.CompletedJobIDs[jid] = true
					}
				case schema.AsMap(item["spec"])["suspend"] == true:
					snap.JobSetsSuspend++
				default:
					snap.JobSetsActive++
				}
			}
		} else if err != nil {
			if unreachable {
				anyUnreachable = true
				if spec.FastFail {
					snap.Reachable = false
					return snap
				}
			}
		}
	}

	// 3. Optional Kueue Workloads
	if spec.IncludeWorkloads {
		if spec.PreloadedWorkloads != nil {
			preloadedOK = true
			SummarizeWorkloadsIntoSnapshot(&snap, spec.PreloadedWorkloads, nsFilter, spec.PreserveCQIfEmpty)
		} else if useWatchCache || cc != nil {
			var (
				items       []map[string]any
				ok          bool
				fromCache   bool
				unreachable bool
				err         error
			)
			if useWatchCache {
				items, err = wc.ListWorkloads(singleNS)
				if err == nil {
					ok = true
					fromCache = true
				} else {
					useWatchCache = false
				}
			}
			if !ok && cc != nil {
				wlPath := "/apis/kueue.x-k8s.io/v1beta2/workloads"
				if spec.ScopeSingleNSWorkloads && singleNS != "" {
					wlPath = fmt.Sprintf("/apis/kueue.x-k8s.io/v1beta2/namespaces/%s/workloads", url.PathEscape(singleNS))
				}
				items, ok, unreachable, err = listItemsChecked(ctx, cc, wlPath, reqOpts)
			}
			if ok {
				liveOK = true
				if !fromCache {
					liveRESTOK = true
				}
				SummarizeWorkloadsIntoSnapshot(&snap, items, nsFilter, spec.PreserveCQIfEmpty)
			} else if err != nil {
				if unreachable {
					anyUnreachable = true
					if spec.FastFail {
						snap.Reachable = false
						return snap
					}
				}
			}
		}
	}

	// 4. Pods
	if spec.IncludePods && (useWatchCache || cc != nil) {
		var (
			pods        []*corev1.Pod
			podItems    []map[string]any
			fromCache   bool
			ok          bool
			unreachable bool
			err         error
		)
		if useWatchCache {
			pods, err = wc.ListPods(defaultScopedNS)
			if err == nil {
				ok = true
				fromCache = true
			} else {
				useWatchCache = false
			}
		}
		if !ok && cc != nil {
			podPath := fmt.Sprintf("/api/v1/namespaces/%s/pods", url.PathEscape(mgrWorkloadNS))
			if nsFilter != nil && (len(nsFilter) > 1 || !nsFilter[mgrWorkloadNS]) {
				podPath = "/api/v1/pods"
			}
			podItems, ok, unreachable, err = listItemsChecked(ctx, cc, podPath, reqOpts)
		}
		if ok {
			liveOK = true
			if !fromCache {
				liveRESTOK = true
			}
			if fromCache {
				for _, pod := range pods {
					if pod == nil {
						continue
					}
					ns := pod.Namespace
					if ns == "" {
						ns = schema.DefaultNamespace
					}
					if nsFilter != nil && !nsFilter[ns] {
						continue
					}
					switch pod.Status.Phase {
					case corev1.PodRunning:
						snap.PodsRunning++
					case corev1.PodPending:
						snap.PodsPending++
					case corev1.PodSucceeded:
						snap.PodsSucceeded++
					case corev1.PodFailed:
						snap.PodsFailed++
					}
				}
			} else {
				for _, item := range podItems {
					if nsFilter != nil && !nsFilter[defaultObjNamespace(item)] {
						continue
					}
					switch schema.AsString(schema.AsMap(item["status"])["phase"]) {
					case "Running":
						snap.PodsRunning++
					case "Pending":
						snap.PodsPending++
					case "Succeeded":
						snap.PodsSucceeded++
					case "Failed":
						snap.PodsFailed++
					}
				}
			}
		} else if err != nil {
			if unreachable {
				anyUnreachable = true
				if spec.FastFail {
					snap.Reachable = false
					return snap
				}
			}
		}
	}

	if needsLive {
		// If cache served an early step right before the apiserver died (unreachable REST failures
		// with zero live REST successes), do not mask the dead apiserver behind stale cache reads.
		snap.Reachable = liveOK && (!anyUnreachable || liveRESTOK)
	} else {
		snap.Reachable = preloadedOK
	}
	return snap
}

// SummarizeWorkloadsIntoSnapshot classifies Kueue Workloads into snap, deduplicating child
// Job Workloads owned by JobSets. When preserveCQIfEmpty is true and nsFilter is nil with 0 items,
// existing CQ-level totals are preserved.
func SummarizeWorkloadsIntoSnapshot(
	snap *ClusterStatusSnapshot,
	items []map[string]any,
	nsFilter map[string]bool,
	preserveCQIfEmpty bool,
) {
	snap.WorkloadsQueryOK = true
	scoped := make([]map[string]any, 0, len(items))
	for _, it := range items {
		if it == nil {
			continue
		}
		if nsFilter != nil && !nsFilter[defaultObjNamespace(it)] {
			continue
		}
		scoped = append(scoped, it)
	}
	jsOwners := schema.BuildJobSetWorkloadNamespaceSet(scoped)

	var admCnt, quotaResCnt, pendCnt, finishedCnt, evictedCnt int
	topLevel := make([]map[string]any, 0, len(scoped))
	for _, it := range scoped {
		ns := defaultObjNamespace(it)
		wlName := schema.MetaName(it)
		wlKey := [2]string{ns, wlName}
		if wlName != "" {
			snap.PresentWorkloadKeys[wlKey] = true
		}
		if schema.IsChildJobWorkloadOfTrackedJobSet(it, jsOwners) {
			continue
		}

		topLevel = append(topLevel, it)
		finCond := schema.GetCondition(it, "Finished")
		finTrue := finCond != nil && schema.AsString(finCond["status"]) == "True"
		finSucceeded := finTrue && schema.AsString(finCond["reason"]) == "Succeeded"
		admitted := schema.HasConditionTrue(it, "Admitted")
		isDeactivated := schema.IsWorkloadDeactivated(it)
		isGroupWL := schema.AnyToString(schema.MetaAnnotations(it)["kueue.x-k8s.io/is-group-workload"]) == "true"
		isEvictedOrPreempted := schema.HasConditionTrue(it, "Evicted") || schema.HasConditionTrue(it, "Preempted")

		if isEvictedOrPreempted && wlName != "" && !finSucceeded {
			snap.EvictedWorkloadKeys[wlKey] = true
		}
		switch {
		case finTrue || isDeactivated:
			finishedCnt++
			if wlName != "" && (finSucceeded || isDeactivated || !(isGroupWL && isEvictedOrPreempted)) {
				snap.FinishedWorkloadKeys[wlKey] = true
			}
		case isEvictedOrPreempted:
			evictedCnt++
			pendCnt++
		case admitted:
			admCnt++
		case schema.HasConditionTrue(it, "QuotaReserved"):
			quotaResCnt++
		default:
			pendCnt++
		}
	}

	snap.RawWorkloads = topLevel
	if !preserveCQIfEmpty || nsFilter != nil || len(scoped) > 0 {
		snap.WorkloadsAdmitted = admCnt
		snap.WorkloadsQuotaReserved = quotaResCnt
		snap.WorkloadsPending = pendCnt
		if finishedCnt > snap.WorkloadsFinished {
			snap.WorkloadsFinished = finishedCnt
		}
		snap.WorkloadsEvicted = evictedCnt
	}
}

// IsFailedFinishCondition reports whether a Kueue Finished=True condition indicates workload failure.
func IsFailedFinishCondition(finReason, finMsg string) bool {
	return schema.IsFailedFinishCondition(finReason, finMsg)
}
