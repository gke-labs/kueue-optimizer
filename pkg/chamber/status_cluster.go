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
	"maps"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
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
}

// QueryClusterStatus queries ClusterQueues, JobSets, optional Kueue Workloads, and Pods from the virtual cluster.
func QueryClusterStatus(ctx context.Context, mgr *ChamberManager, opts QueryClusterStatusOptions) ClusterStatusSnapshot {
	snap := newClusterStatusSnapshot()
	cc := mgr.ChamberClient()
	if cc == nil {
		snap.Reachable = false
		return snap
	}

	var nsFilter map[string]bool
	if len(opts.WorkloadNamespaces) > 0 {
		nsFilter = make(map[string]bool, len(opts.WorkloadNamespaces))
		for _, ns := range opts.WorkloadNamespaces {
			if s := strings.TrimSpace(ns); s != "" {
				nsFilter[s] = true
			}
		}
		if len(nsFilter) == 0 {
			nsFilter = nil
		}
	}

	reqOpts := k8sclient.DefaultRequestOptions()
	if opts.FastFail {
		to := opts.RequestTimeout
		if to <= 0 {
			to = 3 * time.Second
		}
		reqOpts = k8sclient.FastFailRequestOptions(to)
	}
	anyOK := false

	// 1. ClusterQueues
	if stCode, raw, err := cc.APIRequest(ctx, http.MethodGet, "/apis/kueue.x-k8s.io/v1beta2/clusterqueues", nil, "", reqOpts); err == nil && stCode == http.StatusOK && len(raw) > 0 {
		anyOK = true
		var parsed struct {
			Items []map[string]any `json:"items"`
		}
		if json.Unmarshal(raw, &parsed) == nil {
			for _, item := range parsed.Items {
				name := strVal(mapVal(item["metadata"])["name"])
				if name == "" {
					name = "?"
				}
				st := mapVal(item["status"])
				adm, _ := intVal(st["admittedWorkloads"])
				pend, _ := intVal(st["pendingWorkloads"])
				snap.WorkloadsAdmitted += adm
				snap.WorkloadsPending += pend
				snap.CQAdmittedByName[name] = adm
				snap.CQPendingByName[name] = pend

				accelUsed := ""
				if opts.AccelResource != "" {
					for _, rawFlv := range sliceVal(st["flavorsReservation"]) {
						for _, rawRes := range sliceVal(mapVal(rawFlv)["resources"]) {
							rm := mapVal(rawRes)
							if strVal(rm["name"]) == opts.AccelResource {
								parts := strings.Split(opts.AccelResource, "/")
								tot := strVal(rm["total"])
								if tot == "" {
									tot = "0"
								}
								accelUsed = fmt.Sprintf(",%s=%s", parts[len(parts)-1], tot)
							}
						}
					}
				}
				snap.CQSummary = append(snap.CQSummary, fmt.Sprintf("%s[adm=%d,pend=%d%s]", name, adm, pend, accelUsed))
			}
		}
	} else if err != nil && opts.FastFail {
		snap.Reachable = false
		return snap
	}

	// 2. JobSets
	jsPath := fmt.Sprintf("/apis/jobset.x-k8s.io/v1alpha2/namespaces/%s/jobsets", mgr.WorkloadNamespace)
	if nsFilter != nil && (len(nsFilter) > 1 || !nsFilter[mgr.WorkloadNamespace]) {
		jsPath = "/apis/jobset.x-k8s.io/v1alpha2/jobsets"
	}
	if stCode, raw, err := cc.APIRequest(ctx, http.MethodGet, jsPath, nil, "", reqOpts); err == nil && stCode == http.StatusOK && len(raw) > 0 {
		anyOK = true
		var parsed struct {
			Items []map[string]any `json:"items"`
		}
		if json.Unmarshal(raw, &parsed) == nil {
			for _, item := range parsed.Items {
				meta := mapVal(item["metadata"])
				ns := strVal(meta["namespace"])
				if ns == "" {
					ns = "default"
				}
				if nsFilter != nil && !nsFilter[ns] {
					continue
				}
				snap.JobSetsTotal++
				jid := strVal(mapVal(meta["annotations"])["kueue-optimizer.gke.io/job-id"])
				if jid == "" {
					jid = strVal(mapVal(meta["labels"])["kueue-optimizer.gke.io/job-id"])
				}
				spec := mapVal(item["spec"])
				st := mapVal(item["status"])
				conds := map[string]string{}
				for _, rawC := range sliceVal(st["conditions"]) {
					cm := mapVal(rawC)
					conds[strVal(cm["type"])] = strVal(cm["status"])
				}
				switch {
				case conds["Completed"] == "True":
					snap.JobSetsComplete++
					snap.WorkloadsFinished++
					if jid != "" {
						snap.CompletedJobIDs[jid] = true
					}
				case conds["Failed"] == "True":
					snap.JobSetsFailed++
					snap.WorkloadsFinished++
					if jid != "" {
						snap.CompletedJobIDs[jid] = true
					}
				case spec["suspend"] == true:
					snap.JobSetsSuspend++
				default:
					snap.JobSetsActive++
				}
			}
		}
	} else if err != nil && opts.FastFail && !anyOK {
		snap.Reachable = false
		return snap
	}

	// 3. Optional Kueue Workloads
	if opts.IncludeKueueWorkloads {
		if stCode, raw, err := cc.APIRequest(ctx, http.MethodGet, "/apis/kueue.x-k8s.io/v1beta2/workloads", nil, "", reqOpts); err == nil && stCode == http.StatusOK && len(raw) > 0 {
			anyOK = true
			var parsed struct {
				Items []map[string]any `json:"items"`
			}
			if json.Unmarshal(raw, &parsed) == nil {
				SummarizeWorkloadsIntoSnapshot(&snap, parsed.Items, nsFilter, true)
			}
		} else if err != nil && opts.FastFail && !anyOK {
			snap.Reachable = false
			return snap
		}
	}

	// 4. Pods
	podPath := fmt.Sprintf("/api/v1/namespaces/%s/pods", mgr.WorkloadNamespace)
	if nsFilter != nil && (len(nsFilter) > 1 || !nsFilter[mgr.WorkloadNamespace]) {
		podPath = "/api/v1/pods"
	}
	if stCode, raw, err := cc.APIRequest(ctx, http.MethodGet, podPath, nil, "", reqOpts); err == nil && stCode == http.StatusOK && len(raw) > 0 {
		anyOK = true
		var parsed struct {
			Items []map[string]any `json:"items"`
		}
		if json.Unmarshal(raw, &parsed) == nil {
			for _, item := range parsed.Items {
				meta := mapVal(item["metadata"])
				ns := strVal(meta["namespace"])
				if ns == "" {
					ns = "default"
				}
				if nsFilter != nil && !nsFilter[ns] {
					continue
				}
				switch strVal(mapVal(item["status"])["phase"]) {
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
	}

	snap.Reachable = anyOK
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
	jsOwners := map[[2]string]bool{}
	for _, it := range items {
		if it == nil {
			continue
		}
		meta := mapVal(it["metadata"])
		ns := strVal(meta["namespace"])
		if ns == "" {
			ns = "default"
		}
		if nsFilter != nil && !nsFilter[ns] {
			continue
		}
		scoped = append(scoped, it)
		for _, rawRef := range sliceVal(meta["ownerReferences"]) {
			ref := mapVal(rawRef)
			if strVal(ref["kind"]) == "JobSet" {
				if refName := strVal(ref["name"]); refName != "" {
					jsOwners[[2]string{ns, refName}] = true
				}
			}
		}
	}

	var admCnt, quotaResCnt, pendCnt, finishedCnt, evictedCnt int
	topLevel := make([]map[string]any, 0, len(scoped))
	for _, it := range scoped {
		meta := mapVal(it["metadata"])
		ns := strVal(meta["namespace"])
		if ns == "" {
			ns = "default"
		}
		wlName := strVal(meta["name"])
		wlKey := [2]string{ns, wlName}
		if wlName != "" {
			snap.PresentWorkloadKeys[wlKey] = true
		}

		isJobSetOwned := false
		for _, rawRef := range sliceVal(meta["ownerReferences"]) {
			if strVal(mapVal(rawRef)["kind"]) == "JobSet" {
				isJobSetOwned = true
				break
			}
		}
		if len(jsOwners) > 0 && !isJobSetOwned {
			parentJS := strVal(mapVal(meta["labels"])["jobset.sigs.k8s.io/jobset-name"])
			if parentJS != "" && jsOwners[[2]string{ns, parentJS}] {
				continue
			}
		}

		topLevel = append(topLevel, it)
		rawConds := sliceVal(mapVal(it["status"])["conditions"])
		conds := map[string]string{}
		var finCond map[string]any
		for _, rawC := range rawConds {
			cm := mapVal(rawC)
			if cm == nil {
				continue
			}
			ct := strVal(cm["type"])
			conds[ct] = strVal(cm["status"])
			if ct == "Finished" && finCond == nil {
				finCond = cm
			}
		}

		finTrue := finCond != nil && strVal(finCond["status"]) == "True"
		finSucceeded := finTrue && strVal(finCond["reason"]) == "Succeeded"
		spec := mapVal(it["spec"])
		isDeactivated := false
		if activeVal, hasAct := spec["active"]; hasAct {
			if b, ok := boolVal(activeVal); ok && !b && conds["Admitted"] != "True" {
				isDeactivated = true
			}
		}
		isGroupWL := strVal(mapVal(meta["annotations"])["kueue.x-k8s.io/is-group-workload"]) == "true"
		isEvictedOrPreempted := conds["Evicted"] == "True" || conds["Preempted"] == "True"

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
		case conds["Admitted"] == "True":
			admCnt++
		case conds["QuotaReserved"] == "True":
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

var (
	failedFinishTokens = []string{
		"failed", "failure", "error", "timeout", "ownernotfound", "outofsync",
		"backofflimitexceeded", "backoff limit", "deadlineexceeded", "deadline",
		"exceeded", "cancel", "abort", "podfailurepolicy", "pods succeeded: 0/",
	}
	zeroFailedMsgRe = regexp.MustCompile(`\b0\s+failed\b|\bfailed\s*[:=]\s*0\b`)
	failedFinishRes = []*regexp.Regexp{
		regexp.MustCompile(`\bfailed\b`),
		regexp.MustCompile(`\bfailure\b`),
		regexp.MustCompile(`\berror(?:s|ed)?\b`),
		regexp.MustCompile(`\btimeout\b`),
		regexp.MustCompile(`\bownernotfound\b`),
		regexp.MustCompile(`\boutofsync\b`),
		regexp.MustCompile(`\bbackofflimitexceeded\b`),
		regexp.MustCompile(`\bbackoff\s+limit\b`),
		regexp.MustCompile(`\bdeadlineexceeded\b`),
		regexp.MustCompile(`\bdeadline\b`),
		regexp.MustCompile(`\bexceeded\b`),
		regexp.MustCompile(`\bcancel`),
		regexp.MustCompile(`\babort`),
		regexp.MustCompile(`\bpodfailurepolicy\b`),
	}
)

// IsFailedFinishCondition reports whether a Kueue Finished=True condition indicates workload failure.
func IsFailedFinishCondition(finReason, finMsg string) bool {
	reason := strings.ToLower(strings.TrimSpace(finReason))
	msg := strings.ToLower(strings.TrimSpace(finMsg))
	if reason == "succeeded" {
		return strings.Contains(msg, "pods succeeded: 0/")
	}
	for _, tok := range failedFinishTokens {
		if strings.Contains(reason, tok) {
			return true
		}
	}
	if msg == "" {
		return false
	}
	cleanMsg := zeroFailedMsgRe.ReplaceAllString(msg, "")
	if strings.Contains(cleanMsg, "pods succeeded: 0/") {
		return true
	}
	for _, rx := range failedFinishRes {
		if rx.MatchString(cleanMsg) {
			return true
		}
	}
	return false
}

func summarizeObjectCondition(obj map[string]any, condType string) (bool, string) {
	if obj == nil {
		return false, condType + " condition not yet reported"
	}
	for _, rawC := range sliceVal(mapVal(obj["status"])["conditions"]) {
		cm := mapVal(rawC)
		if cm != nil && strVal(cm["type"]) == condType {
			st := strVal(cm["status"])
			reason := strVal(cm["reason"])
			msg := strVal(cm["message"])
			detail := fmt.Sprintf("status=%s, reason=%s", st, reason)
			if msg != "" {
				detail += ", message=" + msg
			}
			return st == "True", detail
		}
	}
	return false, condType + " condition not yet reported"
}

func cloneStringBoolMap(m map[string]bool) map[string]bool {
	out := make(map[string]bool, len(m))
	maps.Copy(out, m)
	return out
}
