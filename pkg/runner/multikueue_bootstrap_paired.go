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

package runner

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

type pairedT0BootstrapResult struct {
	FiniteMgrKeys                 map[[2]string]bool
	HeldPodsByWorker              map[string][][2]string
	HeldTemplateWorkers           map[string]bool
	HeldTemplateWorkloadsByWorker map[string]map[[2]string]bool
	MgrLiveWorkloadBySynthetic    map[[2]string][2]string
	MgrParentBySynthetic          map[[2]string][2]string
}

type t0Link struct {
	Link                MultiKueueInitialLink
	Kind                string
	Name                string
	MgrParent           map[string]any
	AgeOffsetSec        float64
	MgrWorkload         map[string]any
	MgrPod              map[string]any
	WorkerParentName    string
	TopologyAssignments map[string]map[string]any
}

func (l *t0Link) Namespace() string    { return l.Link.ManagerIWL.Namespace }
func (l *t0Link) WorkloadName() string { return metaName(l.MgrWorkload) }
func (l *t0Link) IsFinite() bool       { return iwlIsFinite(l.Link.SourceIWL(), l.MgrParent) }

func rfc3339FromEpoch(epoch float64) string {
	return time.Unix(0, int64(epoch*1e9)).UTC().Format(time.RFC3339)
}

func podPlacements(iwl InitialWorkloadPodGroup) []string {
	out := make([]string, len(iwl.Pods))
	for i, p := range iwl.Pods {
		out[i] = strings.TrimSpace(p.Placement)
	}
	return out
}

func t0PlacementHosts(iwl InitialWorkloadPodGroup, nodesByName map[string]map[string]any) []string {
	if len(iwl.Pods) == 0 {
		return nil
	}
	hostSet := make(map[string]bool)
	for _, p := range iwl.Pods {
		pl := strings.TrimSpace(p.Placement)
		nodeDoc, ok := nodesByName[pl]
		if !ok {
			return nil
		}
		h := asString(asMap(asMap(nodeDoc["metadata"])["labels"])[hostnameLabel])
		if h == "" {
			h = pl
		}
		hostSet[h] = true
	}
	return sortedMapKeys(hostSet)
}

func prepareT0Parent(doc map[string]any, kind string, onManagement bool) {
	meta := ensureMap(doc, "metadata")
	labels := ensureMap(meta, "labels")
	spec := ensureMap(doc, "spec")
	if kind == "Pod" {
		labels[managedLabel] = "true"
		delete(spec, "nodeName")
		delete(spec, "suspend")
		delete(spec, "managedBy")
		spec["schedulingGates"] = normalizeKueuePodGates(spec["schedulingGates"])
		return
	}
	spec["suspend"] = true
	if !onManagement {
		delete(spec, "managedBy")
	} else {
		spec["managedBy"] = multiKueueManagedBy
	}
}

func buildMgrT0Parent(mIWL InitialWorkloadPodGroup) map[string]any {
	var doc map[string]any
	if len(mIWL.RawParentManifest) > 0 {
		doc = deepCopyMap(mIWL.RawParentManifest)
	} else {
		var podDoc map[string]any
		if len(mIWL.Pods) > 0 {
			podDoc = mIWL.Pods[0].Manifest
		}
		podSpec := deepCopyMap(asMap(podDoc["spec"]))
		if podSpec == nil {
			podSpec = make(map[string]any)
		}
		delete(podSpec, "nodeName")
		if asString(podSpec["restartPolicy"]) == "" {
			podSpec["restartPolicy"] = "Never"
		}
		if len(asSlice(podSpec["containers"])) == 0 {
			podSpec["containers"] = []any{map[string]any{"name": "pause", "image": schema.DefaultPauseImage}}
		}
		replayAnns := make(map[string]any)
		for k, v := range asMap(asMap(podDoc["metadata"])["annotations"]) {
			if strings.HasPrefix(k, annotationPrefix) && k != T0CompletionHoldAnnotation {
				replayAnns[k] = v
			}
		}
		name := mIWL.OwnerName
		if name == "" {
			name = mIWL.WorkloadName
		}
		cnt := max(1, len(mIWL.Pods))
		doc = map[string]any{
			"apiVersion": "batch/v1",
			"kind":       "Job",
			"metadata":   map[string]any{"name": name, "namespace": mIWL.Namespace},
			"spec": map[string]any{
				"parallelism": cnt,
				"completions": cnt,
				"template": map[string]any{
					"metadata": map[string]any{"annotations": replayAnns},
					"spec":     podSpec,
				},
			},
		}
	}
	meta := ensureMap(doc, "metadata")
	labels := copyStringAnyMap(asMap(meta["labels"]))
	anns := copyStringAnyMap(asMap(meta["annotations"]))
	for _, mkKey := range []string{prebuiltWorkloadKey, multiKueueOriginLabel} {
		delete(labels, mkKey)
		delete(anns, mkKey)
	}
	if mIWL.LocalQueueName != "" && asString(labels[queueNameLabel]) == "" {
		labels[queueNameLabel] = mIWL.LocalQueueName
	}
	meta["labels"] = labels
	if len(anns) > 0 {
		meta["annotations"] = anns
	}
	kind := asString(doc["kind"])
	if kind == "" {
		kind = mIWL.OwnerKind
	}
	if kind == "" {
		kind = "Job"
	}
	doc["kind"] = kind
	prepareT0Parent(doc, kind, true)
	return doc
}

func stampCompletionHoldOnParentTemplates(parentDoc map[string]any) {
	for _, tpl := range iterParentPodTemplates(parentDoc) {
		anns := ensureMap(tpl.Meta, "annotations")
		if strings.EqualFold(asString(anns[infiniteDurationAnnotation]), "true") ||
			strings.EqualFold(asString(anns[longRunningAnnotation]), "true") {
			continue
		}
		anns[T0CompletionHoldAnnotation] = "true"
	}
}

func buildWorkerT0Parent(item *t0Link) map[string]any {
	wIWL := item.Link.WorkerIWL
	var wRaw map[string]any
	if wIWL != nil && len(wIWL.RawParentManifest) > 0 {
		wRaw = wIWL.RawParentManifest
	}
	useWorkerRaw := wRaw != nil && asString(wRaw["kind"]) == item.Kind && (metaName(wRaw) == "" || metaName(wRaw) == item.Name)
	var doc map[string]any
	if useWorkerRaw {
		doc = deepCopyMap(wRaw)
	} else {
		doc = deepCopyMap(item.MgrParent)
	}
	meta := ensureMap(doc, "metadata")
	if strings.TrimSpace(asString(meta["name"])) == "" {
		meta["name"] = item.Name
	}
	if strings.TrimSpace(asString(meta["namespace"])) == "" {
		meta["namespace"] = item.Namespace()
	}
	labels := copyStringAnyMap(asMap(meta["labels"]))
	labels[multiKueueOriginLabel] = item.Link.Origin
	labels[prebuiltWorkloadKey] = item.WorkloadName()
	if wIWL != nil && wIWL.LocalQueueName != "" && asString(labels[queueNameLabel]) == "" {
		labels[queueNameLabel] = wIWL.LocalQueueName
	}
	meta["labels"] = labels
	anns := copyStringAnyMap(asMap(meta["annotations"]))
	anns[prebuiltWorkloadKey] = item.WorkloadName()
	meta["annotations"] = anns
	prepareT0Parent(doc, item.Kind, false)
	if item.IsFinite() {
		stampCompletionHoldOnParentTemplates(doc)
	}
	if item.Kind == "Pod" {
		syncPodServiceAccountMounts(ensureMap(doc, "spec"), item.MgrPod)
	}
	return doc
}

func findOwnerWorkload(workloads []map[string]any, ownerKind, ownerName string) map[string]any {
	var live []map[string]any
	for _, wl := range workloads {
		if asMap(wl["metadata"])["deletionTimestamp"] == nil {
			live = append(live, wl)
		}
	}
	for _, wl := range live {
		for _, rawRef := range asSlice(asMap(wl["metadata"])["ownerReferences"]) {
			ref := asMap(rawRef)
			if ref != nil && asString(ref["kind"]) == ownerKind && asString(ref["name"]) == ownerName {
				return wl
			}
		}
	}
	for _, wl := range live {
		if WorkloadNameMatchesOwner(metaName(wl), ownerKind, ownerName) {
			return wl
		}
	}
	return nil
}

func podBelongsToParent(podMeta map[string]any, kind, parentName, workloadName string) bool {
	if kind == "Pod" {
		return asString(podMeta["name"]) == parentName
	}
	if workloadName != "" && asString(asMap(podMeta["annotations"])[workloadAnnotation]) == workloadName {
		return true
	}
	labels := asMap(podMeta["labels"])
	if kind == "JobSet" {
		return asString(labels["jobset.sigs.k8s.io/jobset-name"]) == parentName
	}
	return asString(labels["batch.kubernetes.io/job-name"]) == parentName || asString(labels["job-name"]) == parentName
}

func preAdmittedStatus(clusterQueue string, psas []map[string]any, ts, role string) map[string]any {
	cond := func(condType, reason, msg string) map[string]any {
		return map[string]any{
			"type":               condType,
			"status":             "True",
			"reason":             reason,
			"message":            msg,
			"lastTransitionTime": ts,
			"observedGeneration": 1,
		}
	}
	psaAny := make([]any, len(psas))
	for i, p := range psas {
		psaAny[i] = deepCopyMap(p)
	}
	admittedMsg := fmt.Sprintf("Pre-admitted MultiKueue %s initial workload at t0", role)
	return map[string]any{
		"admission": map[string]any{
			"clusterQueue":      clusterQueue,
			"podSetAssignments": psaAny,
		},
		"conditions": []any{
			cond("QuotaReserved", "QuotaReserved", admittedMsg),
			cond("Admitted", "Admitted", admittedMsg),
			cond("PodsReady", "Started", "All pods reached readiness and the workload is running"),
		},
	}
}

func dispatchedStatus(worker string, admissionChecks []string, clusterQueue string, psas []map[string]any, ts string) map[string]any {
	st := preAdmittedStatus(clusterQueue, psas, ts, "manager")
	st["clusterName"] = worker
	acList := make([]any, 0, len(admissionChecks))
	for _, check := range admissionChecks {
		acList = append(acList, map[string]any{
			"name":               check,
			"state":              "Ready",
			"lastTransitionTime": ts,
			"message":            fmt.Sprintf("The workload was admitted on %q", worker),
		})
	}
	st["admissionChecks"] = acList
	return st
}

func cqAdmissionChecks(cqDoc map[string]any, defaultCheck string) []string {
	spec := asMap(cqDoc["spec"])
	var checks []string
	for _, key := range []string{"admissionChecksStrategy", "admissionCheckStrategy"} {
		if acs := asMap(spec[key]); acs != nil {
			for _, rawE := range asSlice(acs["admissionChecks"]) {
				if name := asString(asMap(rawE)["name"]); name != "" {
					checks = append(checks, name)
				}
			}
		}
		if len(checks) > 0 {
			return checks
		}
	}
	for _, rawC := range asSlice(spec["admissionChecks"]) {
		if c := asString(rawC); c != "" {
			checks = append(checks, c)
		}
	}
	if len(checks) > 0 {
		return checks
	}
	if defaultCheck != "" {
		return []string{defaultCheck}
	}
	return nil
}

func listByNamespace(ctx context.Context, client *k8sclient.ChamberClient, pathFmt string, namespaces []string) map[string][]map[string]any {
	out := make(map[string][]map[string]any)
	seen := make(map[string]bool)
	for _, ns := range namespaces {
		if ns == "" || seen[ns] {
			continue
		}
		seen[ns] = true
		if items, err := client.ListItems(ctx, fmt.Sprintf(pathFmt, ns), k8sclient.DefaultRequestOptions()); err == nil {
			out[ns] = items
		}
	}
	return out
}

func waitForMgrWorkloads(ctx context.Context, client *k8sclient.ChamberClient, items []*t0Link, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		var pending []*t0Link
		var nss []string
		for _, it := range items {
			if len(it.MgrWorkload) == 0 {
				pending = append(pending, it)
				nss = append(nss, it.Namespace())
			}
		}
		if len(pending) == 0 {
			return nil
		}
		wlsByNS := listByNamespace(ctx, client, kueueAPI+"/namespaces/%s/workloads", nss)
		stillMissing := 0
		for _, it := range pending {
			if wl := findOwnerWorkload(wlsByNS[it.Namespace()], it.Kind, it.Name); wl != nil {
				it.MgrWorkload = wl
			} else {
				stillMissing++
			}
		}
		if stillMissing == 0 {
			return nil
		}
		if time.Now().After(deadline) {
			var missing []string
			for _, it := range pending {
				if len(it.MgrWorkload) == 0 {
					missing = append(missing, it.Namespace()+"/"+it.Name)
				}
			}
			return fmt.Errorf("timed out waiting for management t0 Workloads to be created: %v", missing)
		}
		time.Sleep(150 * time.Millisecond)
	}
}

func waitForMgrStandalonePods(ctx context.Context, client *k8sclient.ChamberClient, podItems []*t0Link, timeout time.Duration) error {
	if len(podItems) == 0 {
		return nil
	}
	deadline := time.Now().Add(timeout)
	for {
		var missing []*t0Link
		var nss []string
		for _, it := range podItems {
			if it.MgrPod == nil {
				missing = append(missing, it)
				nss = append(nss, it.Namespace())
			}
		}
		if len(missing) == 0 {
			return nil
		}
		podsByNS := listByNamespace(ctx, client, "/api/v1/namespaces/%s/pods", nss)
		still := 0
		for _, it := range missing {
			for _, p := range podsByNS[it.Namespace()] {
				if metaName(p) == it.Name && asMap(p["metadata"])["deletionTimestamp"] == nil {
					it.MgrPod = p
					break
				}
			}
			if it.MgrPod == nil {
				still++
			}
		}
		if still == 0 {
			return nil
		}
		if time.Now().After(deadline) {
			var names []string
			for _, it := range missing {
				if it.MgrPod == nil {
					names = append(names, it.Namespace()+"/"+it.Name)
				}
			}
			return fmt.Errorf("timed out fetching management standalone t0 Pod(s) for SA mount sync: %v", names)
		}
		time.Sleep(150 * time.Millisecond)
	}
}

func expectedPodCountForLink(it *t0Link) int {
	podSets := asSlice(asMap(it.MgrWorkload["spec"])["podSets"])
	if len(podSets) > 0 {
		total := 0
		for _, rawPS := range podSets {
			if ps := asMap(rawPS); ps != nil {
				if c, ok := asIntExact(ps["count"]); ok && c > 0 {
					total += c
				}
			}
		}
		if total > 0 {
			return total
		}
	}
	return max(1, len(it.Link.SourceIWL().Pods))
}

func waitForWorkerAdoption(ctx context.Context, client *k8sclient.ChamberClient, wName string, items []*t0Link, timeout time.Duration) (map[int][]map[string]any, error) {
	nsSet := make(map[string]bool)
	expectedPods := make([]int, len(items))
	for i, it := range items {
		nsSet[it.Namespace()] = true
		expectedPods[i] = expectedPodCountForLink(it)
	}
	namespaces := sortedMapKeys(nsSet)
	adopted := make(map[int]bool, len(items))
	podsByItem := make(map[int][]map[string]any, len(items))
	deadline := time.Now().Add(timeout)

	for {
		if len(adopted) < len(items) {
			var pendingNSS []string
			for pos, it := range items {
				if !adopted[pos] {
					pendingNSS = append(pendingNSS, it.Namespace())
				}
			}
			wlsByNS := listByNamespace(ctx, client, kueueAPI+"/namespaces/%s/workloads", pendingNSS)
			wlIdx := make(map[[2]string]map[string]any)
			for ns, list := range wlsByNS {
				for _, w := range list {
					if n := metaName(w); n != "" && asMap(w["metadata"])["deletionTimestamp"] == nil {
						wlIdx[[2]string{ns, n}] = w
					}
				}
			}
			for pos, it := range items {
				if adopted[pos] {
					continue
				}
				if wl := wlIdx[[2]string{it.Namespace(), it.WorkloadName()}]; wl != nil {
					for _, rawRef := range asSlice(asMap(wl["metadata"])["ownerReferences"]) {
						ref := asMap(rawRef)
						if ref != nil && asString(ref["kind"]) == it.Kind && asString(ref["name"]) == it.WorkerParentName {
							adopted[pos] = true
							break
						}
					}
				}
			}
		}
		if len(adopted) == len(items) {
			podsByNS := listByNamespace(ctx, client, "/api/v1/namespaces/%s/pods", namespaces)
			allOK := true
			for pos, it := range items {
				var matched []map[string]any
				for _, pod := range podsByNS[it.Namespace()] {
					meta := asMap(pod["metadata"])
					if meta == nil || meta["deletionTimestamp"] != nil {
						continue
					}
					if podBelongsToParent(meta, it.Kind, it.WorkerParentName, it.WorkloadName()) {
						matched = append(matched, meta)
					}
				}
				podsByItem[pos] = matched
				if len(matched) < expectedPods[pos] {
					allOK = false
				}
			}
			if allOK {
				return podsByItem, nil
			}
		}
		if time.Now().After(deadline) {
			var short []string
			for pos, it := range items {
				if !adopted[pos] || len(podsByItem[pos]) < expectedPods[pos] {
					short = append(short, fmt.Sprintf("%s/%s (%d/%d pods)", it.Namespace(), it.WorkerParentName, len(podsByItem[pos]), expectedPods[pos]))
				}
			}
			return nil, fmt.Errorf("worker '%s' timed out bootstrapping prebuilt MultiKueue t0 workloads (adopted %d/%d); incomplete: %v", wName, len(adopted), len(items), short)
		}
		time.Sleep(150 * time.Millisecond)
	}
}

func resolveCQFromCatalog(cat *clusterResourceCatalog, candidates []string) (string, map[string]any) {
	for _, c := range candidates {
		if c != "" {
			if doc, ok := cat.CQsByName[c]; ok {
				return c, doc
			}
		}
	}
	if len(cat.CQsByName) > 0 {
		names := sortedMapKeys(cat.CQsByName)
		return names[0], cat.CQsByName[names[0]]
	}
	for _, c := range candidates {
		if c != "" {
			return c, nil
		}
	}
	return "", nil
}

func ssaApplyWorkloadStatus(ctx context.Context, client *k8sclient.ChamberClient, ns, name string, statusBody map[string]any) error {
	doc := map[string]any{
		"apiVersion": "kueue.x-k8s.io/v1beta2",
		"kind":       "Workload",
		"metadata":   map[string]any{"name": name, "namespace": ns},
		"status":     statusBody,
	}
	return client.SSAPatchStatus(ctx, doc, "kueue-admission")
}
