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
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

const (
	statusDefaultFastFailTimeout = 3 * time.Second
	statusDefaultRequestTimeout  = 30 * time.Second
	statusMaxTimeoutRetries      = 6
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
	RawWorkloads           []*kueuev1beta2.Workload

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
	PreloadedWorkloads     []*kueuev1beta2.Workload
	WatchCache             *k8sclient.ClusterWatchCache
	FastFail               bool
	RequestTimeout         time.Duration
}

func defaultNamespace(ns string) string {
	if ns != "" {
		return ns
	}
	return schema.DefaultNamespace
}

func findLastMetaCondition(conds []metav1.Condition, condType string) *metav1.Condition {
	if condType == "" {
		return nil
	}
	for i := len(conds) - 1; i >= 0; i-- {
		if conds[i].Type == condType {
			return &conds[i]
		}
	}
	return nil
}

func isUnreachableListErr(err error) bool {
	if err == nil {
		return false
	}
	var apiErr *k8sclient.APIError
	if errors.As(err, &apiErr) {
		return apiErr.StatusCode >= http.StatusInternalServerError || apiErr.StatusCode == 0
	}
	var apiStatus apierrors.APIStatus
	if errors.As(err, &apiStatus) {
		code := int(apiStatus.Status().Code)
		return code >= http.StatusInternalServerError || code == 0
	}
	var (
		syntaxErr *json.SyntaxError
		typeErr   *json.UnmarshalTypeError
	)
	if errors.As(err, &syntaxErr) || errors.As(err, &typeErr) ||
		runtime.IsMissingKind(err) || runtime.IsMissingVersion(err) {
		return false
	}
	return true
}

func runStatusList[T any](
	ctx context.Context,
	fastFail bool,
	reqTimeout time.Duration,
	fn func(context.Context) (T, error),
) (T, bool, bool, error) {
	var zero T
	if fastFail {
		to := reqTimeout
		if to <= 0 {
			to = statusDefaultFastFailTimeout
		}
		reqCtx, cancel := k8sclient.WithFastFailTimeout(ctx, to)
		res, err := fn(reqCtx)
		cancel()
		if err != nil {
			return zero, false, isUnreachableListErr(err), err
		}
		return res, true, false, nil
	}
	if reqTimeout > 0 {
		// Honor RequestTimeout as a per-attempt timeout while retrying until ctx expires or attempts finish.
		var lastErr error
		for attempt := 0; attempt < statusMaxTimeoutRetries; attempt++ {
			if ctx.Err() != nil {
				if lastErr == nil {
					lastErr = ctx.Err()
				}
				break
			}
			attemptCtx, cancel := context.WithTimeout(ctx, reqTimeout)
			res, err := fn(attemptCtx)
			timedOutLocally := attemptCtx.Err() == context.DeadlineExceeded && ctx.Err() == nil
			cancel()
			if err == nil {
				return res, true, false, nil
			}
			lastErr = err
			if !timedOutLocally && !isDeadlineOrRateLimitTimeout(err) {
				break
			}
			if ctx.Err() != nil || attempt == statusMaxTimeoutRetries-1 {
				break
			}
			delay := min(reqTimeout, 150*time.Millisecond*time.Duration(attempt+1))
			if sleepErr := schema.SleepContext(ctx, delay); sleepErr != nil {
				break
			}
		}
		return zero, false, isUnreachableListErr(lastErr), lastErr
	}
	reqCtx := ctx
	cancel := func() {}
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		reqCtx, cancel = context.WithTimeout(ctx, statusDefaultRequestTimeout)
	}
	res, err := fn(reqCtx)
	cancel()
	if err != nil {
		return zero, false, isUnreachableListErr(err), err
	}
	return res, true, false, nil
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

	liveOK := false
	liveRESTOK := false
	anyUnreachable := false
	preloadedOK := false

	// 1. ClusterQueues
	if spec.IncludeClusterQueues && (useWatchCache || cc != nil) {
		var (
			items       []*kueuev1beta2.ClusterQueue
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
			items, ok, unreachable, err = runStatusList(ctx, spec.FastFail, spec.RequestTimeout, func(reqCtx context.Context) ([]*kueuev1beta2.ClusterQueue, error) {
				var (
					list *kueuev1beta2.ClusterQueueList
					lErr error
				)
				if spec.FastFail {
					list = &kueuev1beta2.ClusterQueueList{}
					lErr = restGetNoRetry(reqCtx, cc.Kueue().KueueV1beta2().RESTClient(), "", "clusterqueues", "", &metav1.ListOptions{}, list)
				} else {
					list, lErr = cc.Kueue().KueueV1beta2().ClusterQueues().List(reqCtx, metav1.ListOptions{})
				}
				if lErr != nil {
					return nil, lErr
				}
				out := make([]*kueuev1beta2.ClusterQueue, len(list.Items))
				for i := range list.Items {
					out[i] = &list.Items[i]
				}
				return out, nil
			})
		}
		if ok {
			liveOK = true
			if !fromCache {
				liveRESTOK = true
			}
			for _, item := range items {
				if item == nil {
					continue
				}
				name := item.Name
				if name == "" {
					name = "?"
				}
				adm := int(item.Status.AdmittedWorkloads)
				pend := int(item.Status.PendingWorkloads)
				snap.WorkloadsAdmitted += adm
				snap.WorkloadsPending += pend
				snap.CQAdmittedByName[name] = adm
				snap.CQPendingByName[name] = pend

				accelUsed := ""
				if spec.AccelResource != "" {
					var accelSum resource.Quantity
					foundAccel := false
					for _, flv := range item.Status.FlavorsReservation {
						for _, rm := range flv.Resources {
							if string(rm.Name) == spec.AccelResource {
								foundAccel = true
								accelSum.Add(rm.Total)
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
		} else if err != nil && unreachable {
			anyUnreachable = true
			if spec.FastFail {
				snap.Reachable = false
				return snap
			}
		}
	}

	// 2. JobSets
	if spec.IncludeJobSets && (useWatchCache || cc != nil) {
		var (
			items       []*unstructured.Unstructured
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
			jsNS := mgrWorkloadNS
			if nsFilter != nil && (len(nsFilter) > 1 || !nsFilter[mgrWorkloadNS]) {
				jsNS = ""
			}
			items, ok, unreachable, err = runStatusList(ctx, spec.FastFail, spec.RequestTimeout, func(reqCtx context.Context) ([]*unstructured.Unstructured, error) {
				return cc.ListUnstructured(reqCtx, k8sclient.JobSetV1Alpha2GVR, jsNS, metav1.ListOptions{})
			})
		}
		if ok {
			liveOK = true
			if !fromCache {
				liveRESTOK = true
			}
			for _, item := range items {
				if item == nil {
					continue
				}
				ns := defaultNamespace(item.GetNamespace())
				if nsFilter != nil && !nsFilter[ns] {
					continue
				}
				snap.JobSetsTotal++
				jid := item.GetAnnotations()["kueue-optimizer.gke.io/job-id"]
				if jid == "" {
					jid = item.GetLabels()["kueue-optimizer.gke.io/job-id"]
				}
				suspend, _, _ := unstructured.NestedBool(item.Object, "spec", "suspend")
				switch {
				case schema.HasConditionTrue(item.Object, "Completed"):
					snap.JobSetsComplete++
					snap.WorkloadsFinished++
					if jid != "" {
						snap.CompletedJobIDs[jid] = true
					}
				case schema.HasConditionTrue(item.Object, "Failed"):
					snap.JobSetsFailed++
					snap.WorkloadsFinished++
					if jid != "" {
						snap.CompletedJobIDs[jid] = true
					}
				case suspend:
					snap.JobSetsSuspend++
				default:
					snap.JobSetsActive++
				}
			}
		} else if err != nil && unreachable {
			anyUnreachable = true
			if spec.FastFail {
				snap.Reachable = false
				return snap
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
				items       []*kueuev1beta2.Workload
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
				wlNS := metav1.NamespaceAll
				if spec.ScopeSingleNSWorkloads && singleNS != "" {
					wlNS = singleNS
				}
				items, ok, unreachable, err = runStatusList(ctx, spec.FastFail, spec.RequestTimeout, func(reqCtx context.Context) ([]*kueuev1beta2.Workload, error) {
					var (
						list *kueuev1beta2.WorkloadList
						lErr error
					)
					if spec.FastFail {
						list = &kueuev1beta2.WorkloadList{}
						lErr = restGetNoRetry(reqCtx, cc.Kueue().KueueV1beta2().RESTClient(), wlNS, "workloads", "", &metav1.ListOptions{}, list)
					} else {
						list, lErr = cc.Kueue().KueueV1beta2().Workloads(wlNS).List(reqCtx, metav1.ListOptions{})
					}
					if lErr != nil {
						return nil, lErr
					}
					out := make([]*kueuev1beta2.Workload, len(list.Items))
					for i := range list.Items {
						out[i] = &list.Items[i]
					}
					return out, nil
				})
			}
			if ok {
				liveOK = true
				if !fromCache {
					liveRESTOK = true
				}
				SummarizeWorkloadsIntoSnapshot(&snap, items, nsFilter, spec.PreserveCQIfEmpty)
			} else if err != nil && unreachable {
				anyUnreachable = true
				if spec.FastFail {
					snap.Reachable = false
					return snap
				}
			}
		}
	}

	// 4. Pods
	if spec.IncludePods && (useWatchCache || cc != nil) {
		var (
			pods        []*corev1.Pod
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
			podNS := mgrWorkloadNS
			if nsFilter != nil && (len(nsFilter) > 1 || !nsFilter[mgrWorkloadNS]) {
				podNS = metav1.NamespaceAll
			}
			pods, ok, unreachable, err = runStatusList(ctx, spec.FastFail, spec.RequestTimeout, func(reqCtx context.Context) ([]*corev1.Pod, error) {
				var (
					list *corev1.PodList
					lErr error
				)
				if spec.FastFail {
					list = &corev1.PodList{}
					lErr = restGetNoRetry(reqCtx, cc.Clientset().CoreV1().RESTClient(), podNS, "pods", "", &metav1.ListOptions{}, list)
				} else {
					list, lErr = cc.Clientset().CoreV1().Pods(podNS).List(reqCtx, metav1.ListOptions{})
				}
				if lErr != nil {
					return nil, lErr
				}
				out := make([]*corev1.Pod, len(list.Items))
				for i := range list.Items {
					out[i] = &list.Items[i]
				}
				return out, nil
			})
		}
		if ok {
			liveOK = true
			if !fromCache {
				liveRESTOK = true
			}
			for _, pod := range pods {
				if pod == nil {
					continue
				}
				if nsFilter != nil && !nsFilter[defaultNamespace(pod.Namespace)] {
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
		} else if err != nil && unreachable {
			anyUnreachable = true
			if spec.FastFail {
				snap.Reachable = false
				return snap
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

func buildJobSetWorkloadNamespaceSet(workloads []*kueuev1beta2.Workload) map[schema.NamespaceNameKey]bool {
	out := make(map[schema.NamespaceNameKey]bool)
	for _, wl := range workloads {
		if wl == nil {
			continue
		}
		ns := defaultNamespace(wl.Namespace)
		for _, ref := range wl.OwnerReferences {
			if ref.Kind == "JobSet" && ref.Name != "" {
				out[schema.NamespaceNameKey{Namespace: ns, Name: ref.Name}] = true
			}
		}
	}
	return out
}

func isChildJobWorkloadOfTrackedJobSet(wl *kueuev1beta2.Workload, jobSetWLs map[schema.NamespaceNameKey]bool) bool {
	if wl == nil || len(jobSetWLs) == 0 {
		return false
	}
	for _, ref := range wl.OwnerReferences {
		if ref.Kind == "JobSet" {
			return false
		}
	}
	ns := defaultNamespace(wl.Namespace)
	parentJS := wl.Labels["jobset.sigs.k8s.io/jobset-name"]
	if parentJS == "" {
		for i := range wl.Spec.PodSets {
			if v := wl.Spec.PodSets[i].Template.Labels["jobset.sigs.k8s.io/jobset-name"]; v != "" {
				parentJS = v
				break
			}
		}
	}
	return parentJS != "" && jobSetWLs[schema.NamespaceNameKey{Namespace: ns, Name: parentJS}]
}

// SummarizeWorkloadsIntoSnapshot classifies Kueue Workloads into snap, deduplicating child
// Job Workloads owned by JobSets. When preserveCQIfEmpty is true and nsFilter is nil with 0 items,
// existing CQ-level totals are preserved.
func SummarizeWorkloadsIntoSnapshot(
	snap *ClusterStatusSnapshot,
	items []*kueuev1beta2.Workload,
	nsFilter map[string]bool,
	preserveCQIfEmpty bool,
) {
	snap.WorkloadsQueryOK = true
	scoped := make([]*kueuev1beta2.Workload, 0, len(items))
	for _, it := range items {
		if it == nil {
			continue
		}
		if nsFilter != nil && !nsFilter[defaultNamespace(it.Namespace)] {
			continue
		}
		scoped = append(scoped, it)
	}
	jsOwners := buildJobSetWorkloadNamespaceSet(scoped)

	var admCnt, quotaResCnt, pendCnt, finishedCnt, evictedCnt int
	topLevel := make([]*kueuev1beta2.Workload, 0, len(scoped))
	for _, it := range scoped {
		ns := defaultNamespace(it.Namespace)
		wlName := it.Name
		wlKey := [2]string{ns, wlName}
		if wlName != "" {
			snap.PresentWorkloadKeys[wlKey] = true
		}
		if isChildJobWorkloadOfTrackedJobSet(it, jsOwners) {
			continue
		}

		topLevel = append(topLevel, it)
		finCond := findLastMetaCondition(it.Status.Conditions, kueuev1beta2.WorkloadFinished)
		finTrue := finCond != nil && finCond.Status == metav1.ConditionTrue
		finSucceeded := finTrue && finCond.Reason == "Succeeded"
		admitted := schema.HasMetaConditionTrue(it.Status.Conditions, kueuev1beta2.WorkloadAdmitted)
		isDeactivated := schema.IsWorkloadDeactivated(it)
		isGroupWL := it.Annotations["kueue.x-k8s.io/is-group-workload"] == "true"
		isEvictedOrPreempted := schema.HasMetaConditionTrue(it.Status.Conditions, kueuev1beta2.WorkloadEvicted) ||
			schema.HasMetaConditionTrue(it.Status.Conditions, kueuev1beta2.WorkloadPreempted)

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
		case schema.HasMetaConditionTrue(it.Status.Conditions, kueuev1beta2.WorkloadQuotaReserved):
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
