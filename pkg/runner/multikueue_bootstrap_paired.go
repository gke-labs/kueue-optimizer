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

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/ptr"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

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
	MgrParent           *unstructured.Unstructured
	AgeOffsetSec        float64
	MgrWorkload         *kueuev1beta2.Workload
	MgrPod              *corev1.Pod
	WorkerParentName    string
	TopologyAssignments map[string]*kueuev1beta2.TopologyAssignment
}

func (l *t0Link) Namespace() string { return l.Link.ManagerIWL.Namespace }
func (l *t0Link) WorkloadName() string {
	if l == nil || l.MgrWorkload == nil {
		return ""
	}
	return l.MgrWorkload.Name
}
func (l *t0Link) IsFinite() bool { return iwlIsFinite(l.Link.SourceIWL(), l.MgrParent) }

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

func t0PlacementHosts(iwl InitialWorkloadPodGroup, nodesByName map[string]*corev1.Node) []string {
	if len(iwl.Pods) == 0 {
		return nil
	}
	hostSet := make(map[string]bool)
	for _, p := range iwl.Pods {
		pl := strings.TrimSpace(p.Placement)
		nodeDoc, ok := nodesByName[pl]
		if !ok || nodeDoc == nil {
			return nil
		}
		h := nodeDoc.Labels[hostnameLabel]
		if h == "" {
			h = pl
		}
		hostSet[h] = true
	}
	return schema.SortedKeys(hostSet)
}

func prepareT0Parent(doc *unstructured.Unstructured, kind string, onManagement bool) {
	if doc == nil {
		return
	}
	if doc.Object == nil {
		doc.Object = make(map[string]any)
	}
	if kind == "Pod" {
		labels := copyStringMap(doc.GetLabels())
		labels[managedLabel] = "true"
		doc.SetLabels(labels)
		unstructured.RemoveNestedField(doc.Object, "spec", "nodeName")
		unstructured.RemoveNestedField(doc.Object, "spec", "suspend")
		unstructured.RemoveNestedField(doc.Object, "spec", "managedBy")
		var existingGates []corev1.PodSchedulingGate
		if pod, err := schema.FromUnstructured[corev1.Pod](doc); err == nil && pod != nil {
			existingGates = pod.Spec.SchedulingGates
		}
		normGates := normalizeKueuePodGates(existingGates)
		gatesAny := make([]any, 0, len(normGates))
		for i := range normGates {
			if gm, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&normGates[i]); err == nil {
				gatesAny = append(gatesAny, gm)
			}
		}
		schema.EnsureMap(doc.Object, "spec")["schedulingGates"] = gatesAny
		return
	}
	spec := schema.EnsureMap(doc.Object, "spec")
	spec["suspend"] = true
	if !onManagement {
		delete(spec, "managedBy")
	} else {
		spec["managedBy"] = multiKueueManagedBy
	}
}

func buildMgrT0Parent(mIWL InitialWorkloadPodGroup) *unstructured.Unstructured {
	var doc *unstructured.Unstructured
	if mIWL.RawParentManifest != nil && len(mIWL.RawParentManifest.Object) > 0 {
		doc = schema.CloneUnstructured(mIWL.RawParentManifest)
	} else {
		var podSpec corev1.PodSpec
		replayAnns := make(map[string]string)
		if len(mIWL.Pods) > 0 && mIWL.Pods[0].Manifest != nil {
			podSpec = *mIWL.Pods[0].Manifest.Spec.DeepCopy()
			for k, v := range mIWL.Pods[0].Manifest.Annotations {
				if strings.HasPrefix(k, annotationPrefix) && k != T0CompletionHoldAnnotation {
					replayAnns[k] = v
				}
			}
		}
		podSpec.NodeName = ""
		if podSpec.RestartPolicy == "" {
			podSpec.RestartPolicy = corev1.RestartPolicyNever
		}
		if len(podSpec.Containers) == 0 {
			podSpec.Containers = []corev1.Container{{Name: "pause", Image: schema.DefaultPauseImage}}
		}
		name := mIWL.OwnerName
		if name == "" {
			name = mIWL.WorkloadName
		}
		cnt := int32(max(1, len(mIWL.Pods)))
		job := &batchv1.Job{
			TypeMeta:   metav1.TypeMeta{APIVersion: batchv1.SchemeGroupVersion.String(), Kind: "Job"},
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: mIWL.Namespace},
			Spec: batchv1.JobSpec{
				Parallelism: ptr.To(cnt),
				Completions: ptr.To(cnt),
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Annotations: replayAnns},
					Spec:       podSpec,
				},
			},
		}
		var err error
		doc, err = schema.ObjectToUnstructuredForSSA(job, false)
		if err != nil || doc == nil {
			doc = &unstructured.Unstructured{Object: make(map[string]any)}
			doc.SetAPIVersion(batchv1.SchemeGroupVersion.String())
			doc.SetKind("Job")
			doc.SetName(name)
			doc.SetNamespace(mIWL.Namespace)
		}
	}
	labels := copyStringMap(doc.GetLabels())
	anns := copyStringMap(doc.GetAnnotations())
	for _, mkKey := range []string{prebuiltWorkloadKey, multiKueueOriginLabel} {
		delete(labels, mkKey)
		delete(anns, mkKey)
	}
	if mIWL.LocalQueueName != "" && labels[queueNameLabel] == "" {
		labels[queueNameLabel] = mIWL.LocalQueueName
	}
	if len(labels) > 0 {
		doc.SetLabels(labels)
	} else {
		unstructured.RemoveNestedField(doc.Object, "metadata", "labels")
	}
	if len(anns) > 0 {
		doc.SetAnnotations(anns)
	} else {
		unstructured.RemoveNestedField(doc.Object, "metadata", "annotations")
	}
	kind := doc.GetKind()
	if kind == "" {
		kind = mIWL.OwnerKind
	}
	if kind == "" {
		kind = "Job"
	}
	doc.SetKind(kind)
	prepareT0Parent(doc, kind, true)
	return doc
}

func stampCompletionHoldOnParentTemplates(parentDoc *unstructured.Unstructured) {
	for _, tpl := range iterParentPodTemplates(parentDoc) {
		if tpl.Template == nil {
			continue
		}
		anns := copyStringMap(tpl.Template.GetAnnotations())
		if strings.EqualFold(anns[infiniteDurationAnnotation], "true") ||
			strings.EqualFold(anns[longRunningAnnotation], "true") {
			continue
		}
		anns[T0CompletionHoldAnnotation] = "true"
		tpl.Template.SetAnnotations(anns)
	}
}

func buildWorkerT0Parent(item *t0Link) *unstructured.Unstructured {
	wIWL := item.Link.WorkerIWL
	var wRaw *unstructured.Unstructured
	if wIWL != nil && wIWL.RawParentManifest != nil && len(wIWL.RawParentManifest.Object) > 0 {
		wRaw = wIWL.RawParentManifest
	}
	useWorkerRaw := wRaw != nil && wRaw.GetKind() == item.Kind && (wRaw.GetName() == "" || wRaw.GetName() == item.Name)
	var doc *unstructured.Unstructured
	if useWorkerRaw {
		doc = schema.CloneUnstructured(wRaw)
	} else {
		doc = schema.CloneUnstructured(item.MgrParent)
	}
	if doc == nil {
		doc = &unstructured.Unstructured{Object: make(map[string]any)}
		doc.SetKind(item.Kind)
	}
	if strings.TrimSpace(doc.GetName()) == "" {
		doc.SetName(item.Name)
	}
	if strings.TrimSpace(doc.GetNamespace()) == "" {
		doc.SetNamespace(item.Namespace())
	}
	labels := copyStringMap(doc.GetLabels())
	labels[multiKueueOriginLabel] = item.Link.Origin
	labels[prebuiltWorkloadKey] = item.WorkloadName()
	if wIWL != nil && wIWL.LocalQueueName != "" && labels[queueNameLabel] == "" {
		labels[queueNameLabel] = wIWL.LocalQueueName
	}
	doc.SetLabels(labels)
	anns := copyStringMap(doc.GetAnnotations())
	anns[prebuiltWorkloadKey] = item.WorkloadName()
	doc.SetAnnotations(anns)
	prepareT0Parent(doc, item.Kind, false)
	if item.IsFinite() {
		stampCompletionHoldOnParentTemplates(doc)
	}
	if item.Kind == "Pod" {
		syncPodServiceAccountMounts(doc, item.MgrPod)
	}
	return doc
}

func findOwnerWorkload(workloads []*kueuev1beta2.Workload, ownerKind, ownerName string) *kueuev1beta2.Workload {
	var live []*kueuev1beta2.Workload
	for _, wl := range workloads {
		if wl != nil && wl.DeletionTimestamp == nil {
			live = append(live, wl)
		}
	}
	for _, wl := range live {
		if hasOwnerRef(wl.OwnerReferences, ownerKind, ownerName) {
			return wl
		}
	}
	for _, wl := range live {
		if WorkloadNameMatchesOwner(wl.Name, ownerKind, ownerName) {
			return wl
		}
	}
	return nil
}

func podBelongsToParent(pod *corev1.Pod, kind, parentName, workloadName string) bool {
	if pod == nil {
		return false
	}
	if kind == "Pod" {
		return pod.Name == parentName
	}
	if workloadName != "" && pod.Annotations[workloadAnnotation] == workloadName {
		return true
	}
	if kind == "JobSet" {
		return pod.Labels["jobset.sigs.k8s.io/jobset-name"] == parentName
	}
	return pod.Labels["batch.kubernetes.io/job-name"] == parentName || pod.Labels["job-name"] == parentName
}

func preAdmittedStatus(clusterQueue string, psas []kueuev1beta2.PodSetAssignment, ts, role string) kueuev1beta2.WorkloadStatus {
	copied := make([]kueuev1beta2.PodSetAssignment, len(psas))
	for i := range psas {
		psas[i].DeepCopyInto(&copied[i])
	}
	return buildPreAdmittedWorkloadStatus(
		clusterQueue, copied, ts,
		fmt.Sprintf("Pre-admitted MultiKueue %s initial workload at t0", role),
		nil, "",
	)
}

func dispatchedStatus(worker string, admissionChecks []string, clusterQueue string, psas []kueuev1beta2.PodSetAssignment, ts string) kueuev1beta2.WorkloadStatus {
	copied := make([]kueuev1beta2.PodSetAssignment, len(psas))
	for i := range psas {
		psas[i].DeepCopyInto(&copied[i])
	}
	st := buildPreAdmittedWorkloadStatus(
		clusterQueue, copied, ts,
		"Pre-admitted MultiKueue manager initial workload at t0",
		admissionChecks,
		fmt.Sprintf("The workload was admitted on %q", worker),
	)
	st.ClusterName = ptr.To(worker)
	if st.AdmissionChecks == nil {
		st.AdmissionChecks = []kueuev1beta2.AdmissionCheckState{}
	}
	return st
}

func cqAdmissionChecks(cqDoc *kueuev1beta2.ClusterQueue, defaultCheck string) []string {
	if checks := CQApplicableAdmissionChecks(cqDoc, nil); len(checks) > 0 {
		return checks
	}
	if defaultCheck != "" {
		return []string{defaultCheck}
	}
	return nil
}

func listByNamespace[T any](ctx context.Context, namespaces []string, listFn func(context.Context, string) ([]T, error)) map[string][]T {
	out := make(map[string][]T)
	seen := make(map[string]bool)
	for _, ns := range namespaces {
		if ns == "" || seen[ns] {
			continue
		}
		seen[ns] = true
		if items, err := listFn(ctx, ns); err == nil {
			out[ns] = items
		}
	}
	return out
}

func mkListWorkloadsInNS(ctx context.Context, client *k8sclient.ChamberClient, ns string) ([]*kueuev1beta2.Workload, error) {
	if client == nil || client.Kueue() == nil {
		return nil, fmt.Errorf("chamber kueue client is nil")
	}
	list, err := client.Kueue().KueueV1beta2().Workloads(ns).List(ensureContext(ctx), metav1.ListOptions{})
	if err != nil || list == nil {
		return nil, err
	}
	out := make([]*kueuev1beta2.Workload, len(list.Items))
	for i := range list.Items {
		out[i] = &list.Items[i]
	}
	return out, nil
}

func mkListPodsInNS(ctx context.Context, client *k8sclient.ChamberClient, ns string) ([]*corev1.Pod, error) {
	if client == nil || client.Clientset() == nil {
		return nil, fmt.Errorf("chamber clientset is nil")
	}
	list, err := client.Clientset().CoreV1().Pods(ns).List(ensureContext(ctx), metav1.ListOptions{})
	if err != nil || list == nil {
		return nil, err
	}
	out := make([]*corev1.Pod, len(list.Items))
	for i := range list.Items {
		out[i] = &list.Items[i]
	}
	return out, nil
}

func waitForMgrWorkloads(ctx context.Context, client *k8sclient.ChamberClient, items []*t0Link, timeout time.Duration) error {
	hasPending := false
	for _, it := range items {
		if it.MgrWorkload == nil {
			hasPending = true
			break
		}
	}
	if !hasPending {
		return nil
	}
	if client == nil || client.Kueue() == nil {
		return fmt.Errorf("chamber kueue client is nil")
	}
	baseCtx := ensureContext(ctx)
	deadline := time.Now().Add(timeout)
	deadlineCtx, deadlineCancel := context.WithDeadline(baseCtx, deadline)
	defer deadlineCancel()
	for {
		if baseCtx.Err() != nil {
			return baseCtx.Err()
		}
		var pending []*t0Link
		var nss []string
		for _, it := range items {
			if it.MgrWorkload == nil {
				pending = append(pending, it)
				nss = append(nss, it.Namespace())
			}
		}
		if len(pending) == 0 {
			return nil
		}
		rem := time.Until(deadline)
		reqCtx := deadlineCtx
		if rem > 0 {
			reqCtx = k8sclient.WithAttemptTimeout(deadlineCtx, min(rem, maxRunnerPollAttemptTimeout))
		}
		wlsByNS := listByNamespace(reqCtx, nss, func(c context.Context, ns string) ([]*kueuev1beta2.Workload, error) {
			return mkListWorkloadsInNS(c, client, ns)
		})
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
		if baseCtx.Err() != nil {
			return baseCtx.Err()
		}
		if time.Now().After(deadline) {
			var missing []string
			for _, it := range pending {
				if it.MgrWorkload == nil {
					missing = append(missing, it.Namespace()+"/"+it.Name)
				}
			}
			return fmt.Errorf("timed out waiting for management t0 Workloads to be created: %v", missing)
		}
		if err := schema.SleepContext(baseCtx, 150*time.Millisecond); err != nil {
			return err
		}
	}
}

func waitForMgrStandalonePods(ctx context.Context, client *k8sclient.ChamberClient, podItems []*t0Link, timeout time.Duration) error {
	if len(podItems) == 0 {
		return nil
	}
	if client == nil || client.Clientset() == nil {
		return fmt.Errorf("chamber clientset is nil")
	}
	baseCtx := ensureContext(ctx)
	deadline := time.Now().Add(timeout)
	deadlineCtx, deadlineCancel := context.WithDeadline(baseCtx, deadline)
	defer deadlineCancel()
	for {
		if baseCtx.Err() != nil {
			return baseCtx.Err()
		}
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
		rem := time.Until(deadline)
		reqCtx := deadlineCtx
		if rem > 0 {
			reqCtx = k8sclient.WithAttemptTimeout(deadlineCtx, min(rem, maxRunnerPollAttemptTimeout))
		}
		podsByNS := listByNamespace(reqCtx, nss, func(c context.Context, ns string) ([]*corev1.Pod, error) {
			return mkListPodsInNS(c, client, ns)
		})
		still := 0
		for _, it := range missing {
			for _, p := range podsByNS[it.Namespace()] {
				if p != nil && p.Name == it.Name && p.DeletionTimestamp == nil {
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
		if baseCtx.Err() != nil {
			return baseCtx.Err()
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
		if err := schema.SleepContext(baseCtx, 150*time.Millisecond); err != nil {
			return err
		}
	}
}

func expectedPodCountForLink(it *t0Link) int {
	if it.MgrWorkload != nil && len(it.MgrWorkload.Spec.PodSets) > 0 {
		total := 0
		for _, ps := range it.MgrWorkload.Spec.PodSets {
			if ps.Count > 0 {
				total += int(ps.Count)
			}
		}
		if total > 0 {
			return total
		}
	}
	return max(1, len(it.Link.SourceIWL().Pods))
}

func waitForWorkerAdoption(ctx context.Context, client *k8sclient.ChamberClient, wName string, items []*t0Link, timeout time.Duration) (map[int][]*corev1.Pod, error) {
	if len(items) == 0 {
		return map[int][]*corev1.Pod{}, nil
	}
	if client == nil || client.Kueue() == nil || client.Clientset() == nil {
		return nil, fmt.Errorf("worker '%s' chamber client is nil", wName)
	}
	nsSet := make(map[string]bool)
	expectedPods := make([]int, len(items))
	for i, it := range items {
		nsSet[it.Namespace()] = true
		expectedPods[i] = expectedPodCountForLink(it)
	}
	namespaces := schema.SortedKeys(nsSet)
	adopted := make(map[int]bool, len(items))
	podsByItem := make(map[int][]*corev1.Pod, len(items))
	baseCtx := ensureContext(ctx)
	deadline := time.Now().Add(timeout)
	deadlineCtx, deadlineCancel := context.WithDeadline(baseCtx, deadline)
	defer deadlineCancel()

	for {
		if baseCtx.Err() != nil {
			return nil, baseCtx.Err()
		}
		rem := time.Until(deadline)
		reqCtx := deadlineCtx
		if rem > 0 {
			reqCtx = k8sclient.WithAttemptTimeout(deadlineCtx, min(rem, maxRunnerPollAttemptTimeout))
		}
		if len(adopted) < len(items) {
			var pendingNSS []string
			for pos, it := range items {
				if !adopted[pos] {
					pendingNSS = append(pendingNSS, it.Namespace())
				}
			}
			wlsByNS := listByNamespace(reqCtx, pendingNSS, func(c context.Context, ns string) ([]*kueuev1beta2.Workload, error) {
				return mkListWorkloadsInNS(c, client, ns)
			})
			wlIdx := make(map[[2]string]*kueuev1beta2.Workload)
			for ns, list := range wlsByNS {
				for _, w := range list {
					if w != nil && w.Name != "" && w.DeletionTimestamp == nil {
						wlIdx[[2]string{ns, w.Name}] = w
					}
				}
			}
			for pos, it := range items {
				if adopted[pos] {
					continue
				}
				if wl := wlIdx[[2]string{it.Namespace(), it.WorkloadName()}]; wl != nil {
					if hasOwnerRef(wl.OwnerReferences, it.Kind, it.WorkerParentName) {
						adopted[pos] = true
					}
				}
			}
		}
		if len(adopted) == len(items) {
			rem = time.Until(deadline)
			podReqCtx := deadlineCtx
			if rem > 0 {
				podReqCtx = k8sclient.WithAttemptTimeout(deadlineCtx, min(rem, maxRunnerPollAttemptTimeout))
			}
			podsByNS := listByNamespace(podReqCtx, namespaces, func(c context.Context, ns string) ([]*corev1.Pod, error) {
				return mkListPodsInNS(c, client, ns)
			})
			allOK := true
			for pos, it := range items {
				var matched []*corev1.Pod
				for _, pod := range podsByNS[it.Namespace()] {
					if pod == nil || pod.DeletionTimestamp != nil {
						continue
					}
					if podBelongsToParent(pod, it.Kind, it.WorkerParentName, it.WorkloadName()) {
						matched = append(matched, pod)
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
		if baseCtx.Err() != nil {
			return nil, baseCtx.Err()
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
		if err := schema.SleepContext(baseCtx, 150*time.Millisecond); err != nil {
			return nil, err
		}
	}
}

func resolveCQFromCatalog(cat *clusterResourceCatalog, candidates []string) (string, *kueuev1beta2.ClusterQueue) {
	for _, c := range candidates {
		if c != "" {
			if doc, ok := cat.CQsByName[c]; ok {
				return c, doc
			}
		}
	}
	if len(cat.CQsByName) > 0 {
		names := schema.SortedKeys(cat.CQsByName)
		return names[0], cat.CQsByName[names[0]]
	}
	for _, c := range candidates {
		if c != "" {
			return c, nil
		}
	}
	return "", nil
}

func ssaApplyWorkloadStatus(ctx context.Context, client *k8sclient.ChamberClient, ns, name string, statusBody kueuev1beta2.WorkloadStatus) error {
	if client == nil {
		return fmt.Errorf("chamber client is nil")
	}
	doc := &kueuev1beta2.Workload{
		TypeMeta: metav1.TypeMeta{
			APIVersion: kueuev1beta2.SchemeGroupVersion.String(),
			Kind:       "Workload",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: ns,
		},
		Status: statusBody,
	}
	if statusBody.AdmissionChecks != nil && len(statusBody.AdmissionChecks) == 0 {
		uDoc, err := schema.ObjectToUnstructuredForSSA(doc, true)
		if err != nil {
			return err
		}
		delete(uDoc.Object, "spec")
		schema.EnsureMap(uDoc.Object, "status")["admissionChecks"] = []any{}
		return client.SSAPatchStatus(ctx, uDoc, "kueue-admission")
	}
	return client.SSAPatchStatus(ctx, doc, "kueue-admission")
}
