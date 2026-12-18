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
	"fmt"
	"reflect"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

var nodeHealthTaintKeys = map[string]bool{
	"node.kubernetes.io/not-ready":   true,
	"node.kubernetes.io/unreachable": true,
}

type initialBuildOptions struct {
	EffectiveStartEpoch           float64
	T0Epoch                       float64
	LocalT0Epoch                  *float64
	InitialWindowSec              float64
	Speedup                       float64
	MinPodDurationSec             float64
	InfinitePodDurationSec        float64
	DefaultExecSec                float64
	PauseImageOverride            string
	OverrideWorkloadNamespace     string
	InfraPodsNamespace            string
	InterruptedDurationMultiplier *float64
	InterruptedDurationOverride   *schema.InterruptedDurationOverride
	ManageJobsWithoutQueueName    bool
	PreserveMultiKueue            bool
	IsMultiKueueWorker            bool
	excludedMultiWLOwnerEndEp     map[schema.NamespaceNameKey]float64
}

func (o initialBuildOptions) pauseImg() string {
	if o.PauseImageOverride != "" {
		return o.PauseImageOverride
	}
	return schema.DefaultPauseImage
}

func (o initialBuildOptions) windowAnchorEpoch() float64 {
	if o.LocalT0Epoch != nil {
		return *o.LocalT0Epoch
	}
	return o.T0Epoch
}

func computeCompressedPodDuration(startEpoch float64, endEpoch *float64, opts initialBuildOptions) (float64, bool, string) {
	var remCompressed float64
	var isInf bool
	if endEpoch != nil && *endEpoch > startEpoch {
		remRaw := *endEpoch - startEpoch
		remCompressed = max(opts.MinPodDurationSec, remRaw/opts.Speedup)
		isInf = false
	} else {
		remCompressed = max(opts.MinPodDurationSec, opts.InfinitePodDurationSec/opts.Speedup)
		isInf = true
	}
	execStr := schema.FormatPodExecutionSeconds(remCompressed, opts.MinPodDurationSec)
	return remCompressed, isInf, execStr
}

func t0HasObject(u *unstructured.Unstructured) bool {
	return u != nil && len(u.Object) > 0
}

func t0MetaScalarMap(u *unstructured.Unstructured, field string) map[string]string {
	if u == nil || u.Object == nil {
		return nil
	}
	if m, ok, err := unstructured.NestedStringMap(u.Object, "metadata", field); err == nil && ok {
		return m
	}
	raw, ok, err := unstructured.NestedFieldNoCopy(u.Object, "metadata", field)
	if err != nil || !ok {
		return nil
	}
	src := schema.AsMap(raw)
	if len(src) == 0 {
		return nil
	}
	out := make(map[string]string, len(src))
	for k, v := range src {
		out[k] = schema.FormatScalar(v)
	}
	return out
}

func t0PodPlacement(pl *schema.ScrapedPodPayload) string {
	if pl == nil {
		return ""
	}
	return pl.Placement
}

func t0PodOrigNamespace(pl *schema.ScrapedPodPayload) string {
	if pl == nil {
		return ""
	}
	if ns := strings.TrimSpace(pl.Namespace); ns != "" {
		return ns
	}
	if pl.Metadata != nil {
		return strings.TrimSpace(pl.Metadata.Namespace)
	}
	return ""
}

func extractPodResourceRequests(pl *schema.ScrapedPodPayload) map[string]string {
	if pl == nil || len(pl.ResourceRequest) == 0 {
		return map[string]string{}
	}
	out := make(map[string]string, len(pl.ResourceRequest))
	for rk, rv := range pl.ResourceRequest {
		if rk != "ephemeral-storage" {
			out[rk] = rv
		}
	}
	return out
}

func allocateK8sName(rawName string, usedNames map[string]bool, prefix string, allowDots bool) string {
	isValidName := func(s string) bool {
		if allowDots {
			return len(validation.IsDNS1123Subdomain(s)) == 0
		}
		return len(validation.IsDNS1123Label(s)) == 0
	}
	var baseK8sName string
	if rawName != "" && len(rawName) <= MaxK8sNameLen && isASCIIAlpha(rawName[0]) && isValidName(rawName) {
		baseK8sName = rawName
	} else {
		sanitized := schema.SanitizeK8sName(rawName, MaxK8sNameLen)
		if sanitized == "" || !isASCIIAlpha(sanitized[0]) {
			pfx := prefix + "-"
			sanitized = pfx + schema.SanitizeK8sName(sanitized, MaxK8sNameLen-len(pfx))
		}
		baseK8sName = sanitized
	}

	k8sName := baseK8sName
	dedup := 1
	for usedNames[k8sName] {
		suf := fmt.Sprintf("-%d", dedup)
		maxBase := MaxK8sNameLen - len(suf)
		trunc := baseK8sName
		if len(trunc) > maxBase {
			trunc = trunc[:maxBase]
		}
		trunc = strings.TrimRight(trunc, "-.")
		if trunc == "" || !isASCIIAlpha(trunc[0]) {
			pfx := prefix + "-"
			trunc = pfx + schema.SanitizeK8sName(baseK8sName, MaxK8sNameLen-len(pfx)-len(suf))
		}
		k8sName = trunc + suf
		dedup++
	}
	usedNames[k8sName] = true
	return k8sName
}

func tolerationsFromNodeTaints(node *corev1.Node) []corev1.Toleration {
	if node == nil {
		return nil
	}
	var out []corev1.Toleration
	for _, t := range node.Spec.Taints {
		if t.Effect != corev1.TaintEffectNoExecute || nodeHealthTaintKeys[t.Key] {
			continue
		}
		if t.Key != "" {
			if t.Value != "" {
				out = append(out, corev1.Toleration{
					Key:      t.Key,
					Operator: corev1.TolerationOpEqual,
					Value:    t.Value,
					Effect:   corev1.TaintEffectNoExecute,
				})
			} else {
				out = append(out, corev1.Toleration{
					Key:      t.Key,
					Operator: corev1.TolerationOpExists,
					Effect:   corev1.TaintEffectNoExecute,
				})
			}
		} else {
			out = append(out, corev1.Toleration{
				Operator: corev1.TolerationOpExists,
				Effect:   corev1.TaintEffectNoExecute,
			})
		}
	}
	return out
}

func iterCandidatePodTemplates(cand *admittedInitialCandidate) []schema.PodTemplateInfo {
	if cand == nil || cand.Kind == "" {
		return nil
	}
	if cand.Kind == "PodGroup" {
		if len(cand.MemberObjs) > 0 {
			var out []schema.PodTemplateInfo
			for _, m := range cand.MemberObjs {
				if t0HasObject(m) {
					out = append(out, schema.IterWorkflowPodTemplates(m.Object, "Pod")...)
				}
			}
			return out
		}
		if !t0HasObject(cand.RawObj) {
			return nil
		}
		rawTpl, _, _ := unstructured.NestedFieldNoCopy(cand.RawObj.Object, "spec", "template")
		if schema.FormatScalar(cand.RawObj.Object["kind"]) == "Pod" || schema.AsMap(rawTpl) == nil {
			return schema.IterWorkflowPodTemplates(cand.RawObj.Object, "Pod")
		}
		return schema.IterWorkflowPodTemplates(cand.RawObj.Object, cand.Kind)
	}
	if !t0HasObject(cand.RawObj) {
		return nil
	}
	return schema.IterWorkflowPodTemplates(cand.RawObj.Object, cand.Kind)
}

func tolerationsFromCandidate(cand *admittedInitialCandidate) []corev1.Toleration {
	var out []corev1.Toleration
	for _, wfTpl := range iterCandidatePodTemplates(cand) {
		pSpec := schema.AsMap(wfTpl.Template["spec"])
		if pSpec == nil {
			pSpec = wfTpl.Template
		}
		for _, tolItem := range schema.AsSlice(pSpec["tolerations"]) {
			tolMap := schema.AsMap(tolItem)
			if tolMap == nil || nodeHealthTaintKeys[schema.FormatScalar(tolMap["key"])] {
				continue
			}
			if tol, err := schema.MapToTyped[corev1.Toleration](tolMap); err == nil && tol != nil {
				if nodeHealthTaintKeys[tol.Key] {
					continue
				}
				out = append(out, *tol)
			}
		}
	}
	return out
}

func tolerationSig(tol corev1.Toleration) string {
	ts := ""
	if tol.TolerationSeconds != nil {
		ts = strconv.FormatInt(*tol.TolerationSeconds, 10)
	}
	return fmt.Sprintf("e=%s;k=%s;o=%s;t=%s;v=%s", tol.Effect, tol.Key, tol.Operator, ts, tol.Value)
}

func buildKWOKPausePodSpec(pauseImg string, reqs map[string]string, placement string, extraTolerations []corev1.Toleration) corev1.PodSpec {
	baseTol := corev1.Toleration{
		Key:      "kwok.x-k8s.io/node",
		Operator: corev1.TolerationOpEqual,
		Value:    "fake",
		Effect:   corev1.TaintEffectNoSchedule,
	}
	tolerations := []corev1.Toleration{baseTol}
	seenTols := map[string]bool{tolerationSig(baseTol): true}
	for i := range extraTolerations {
		tol := extraTolerations[i]
		sig := tolerationSig(tol)
		if !seenTols[sig] {
			seenTols[sig] = true
			tolerations = append(tolerations, *tol.DeepCopy())
		}
	}
	reqList := make(corev1.ResourceList, len(reqs))
	limList := make(corev1.ResourceList, len(reqs))
	for rk, rv := range reqs {
		q, err := resource.ParseQuantity(strings.TrimSpace(rv))
		if err != nil {
			continue
		}
		rn := corev1.ResourceName(rk)
		reqList[rn] = q.DeepCopy()
		limList[rn] = q
	}
	return corev1.PodSpec{
		RestartPolicy: corev1.RestartPolicyNever,
		NodeName:      placement,
		Tolerations:   tolerations,
		Containers: []corev1.Container{
			{
				Name:  "pause",
				Image: pauseImg,
				Resources: corev1.ResourceRequirements{
					Requests: reqList,
					Limits:   limList,
				},
			},
		},
	}
}

func buildKWOKPausePodManifest(
	name, namespace string,
	labels, annotations map[string]string,
	pauseImg string,
	reqs map[string]string,
	placement string,
	extraTolerations []corev1.Toleration,
) *corev1.Pod {
	return &corev1.Pod{
		TypeMeta: metav1.TypeMeta{
			APIVersion: "v1",
			Kind:       "Pod",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:        name,
			Namespace:   namespace,
			Labels:      copyStringMap(labels),
			Annotations: copyStringMap(annotations),
		},
		Spec: buildKWOKPausePodSpec(pauseImg, reqs, placement, extraTolerations),
	}
}

func computeInitialAgeSec(cand *admittedInitialCandidate, effectiveStartEpoch, speedup float64) float64 {
	var origRef *float64
	if cand.ExecInfo != nil && len(cand.ExecInfo.AdmittedEpochs) > 0 {
		m := cand.ExecInfo.AdmittedEpochs[0]
		for _, ep := range cand.ExecInfo.AdmittedEpochs[1:] {
			if ep < m {
				m = ep
			}
		}
		origRef = &m
	}
	if cand.CreationEpoch != nil && (origRef == nil || *origRef >= effectiveStartEpoch-1e-6) {
		if origRef == nil || *cand.CreationEpoch < *origRef {
			v := *cand.CreationEpoch
			origRef = &v
		}
	}
	if origRef == nil {
		return 0.0
	}
	return max(0.0, (effectiveStartEpoch-*origRef)/speedup)
}

func resolveCandidatePriority(
	cand *admittedInitialCandidate,
	pi *parsedInfra,
	labels, annotations map[string]string,
) (string, *int, error) {
	candTpls := iterCandidatePodTemplates(cand)
	wpcRaw := firstNonEmpty(
		strings.TrimSpace(labels["kueue.x-k8s.io/priority-class"]),
		strings.TrimSpace(annotations["kueue.x-k8s.io/priority-class"]),
	)
	if wpcRaw == "" {
		for _, wfTpl := range candTpls {
			if tMeta := schema.AsMap(wfTpl.Template["metadata"]); tMeta != nil {
				wpcRaw = firstNonEmpty(
					strings.TrimSpace(schema.FormatScalar(schema.AsMap(tMeta["labels"])["kueue.x-k8s.io/priority-class"])),
					strings.TrimSpace(schema.FormatScalar(schema.AsMap(tMeta["annotations"])["kueue.x-k8s.io/priority-class"])),
				)
				if wpcRaw != "" {
					break
				}
			}
		}
	}
	hasWPCLabel := wpcRaw != ""
	pcRaw := wpcRaw
	if pcRaw == "" && cand != nil && cand.ExecInfo != nil {
		pcRaw = cand.ExecInfo.PriorityClassName
	}
	pcName := ""
	if pcRaw != "" {
		var err error
		pcName, err = schema.ValidateDNSSubdomain(pcRaw, "kueue.x-k8s.io/priority-class")
		if err != nil {
			return "", nil, err
		}
	}

	var prioVal *int
	if cand != nil && cand.ExecInfo != nil && cand.ExecInfo.Priority != nil {
		v := *cand.ExecInfo.Priority
		prioVal = &v
	}
	if prioVal == nil {
		if rawPrio, ok := annotations["kueue-optimizer.gke.io/priority"]; ok {
			if iv, err := strconv.Atoi(strings.TrimSpace(rawPrio)); err == nil {
				prioVal = &iv
			}
		}
	}
	if prioVal == nil && pcName != "" && pi != nil {
		if wpc, ok := pi.PriorityClassesByName[pcName]; ok && wpc != nil {
			v := int(wpc.Value)
			prioVal = &v
		}
	}
	if prioVal == nil && pcName != "" && !hasWPCLabel && pi != nil {
		if kpc, ok := pi.K8sPriorityClasses[pcName]; ok && kpc != nil {
			v := int(kpc.Value)
			prioVal = &v
		}
	}
	explicitPodSpecPC := false
	if prioVal == nil && !hasWPCLabel {
		for _, wfTpl := range candTpls {
			pSp := schema.AsMap(wfTpl.Template["spec"])
			if pSp == nil {
				pSp = wfTpl.Template
			}
			k8sPC := strings.TrimSpace(schema.FormatScalar(pSp["priorityClassName"]))
			if k8sPC != "" {
				explicitPodSpecPC = true
				if pi != nil {
					if kpc, ok := pi.K8sPriorityClasses[k8sPC]; ok && kpc != nil {
						v := int(kpc.Value)
						prioVal = &v
						break
					}
				}
			}
		}
	}
	if prioVal == nil && pcName == "" && !hasWPCLabel && !explicitPodSpecPC && pi != nil {
		var bestName string
		var bestVal int
		hasGlobalDefault := false
		for kName, kpc := range pi.K8sPriorityClasses {
			if kpc != nil && kpc.GlobalDefault {
				v := int(kpc.Value)
				if !hasGlobalDefault || v < bestVal || (v == bestVal && kName < bestName) {
					bestName = kName
					bestVal = v
					hasGlobalDefault = true
				}
			}
		}
		if hasGlobalDefault {
			v := bestVal
			prioVal = &v
		}
	}
	return pcName, prioVal, nil
}

func canonicalResourceProfileKeyStr(reqs map[string]string) string {
	return schema.CanonicalResourceProfile(schema.ParseResourceStringMap(reqs))
}

func canonicalAccelProfileKeyStr(reqs map[string]string) string {
	return schema.CanonicalAccelProfile(schema.ParseResourceStringMap(reqs))
}

type workflowPodSetTemplateGroup struct {
	PodSetName string
	Count      int
	Reqs       map[string]string
	IsTAS      bool
}

func extractWorkflowPodSetTemplates(obj *unstructured.Unstructured, kind string) []workflowPodSetTemplateGroup {
	if obj == nil {
		return nil
	}
	return extractPodSetTemplatesFromInfos(schema.IterWorkflowPodTemplates(obj.Object, kind))
}

func extractCandidatePodSetTemplates(cand *admittedInitialCandidate) []workflowPodSetTemplateGroup {
	return extractPodSetTemplatesFromInfos(iterCandidatePodTemplates(cand))
}

func extractPodSetTemplatesFromInfos(tpls []schema.PodTemplateInfo) []workflowPodSetTemplateGroup {
	var groups []workflowPodSetTemplateGroup
	for _, wfTpl := range tpls {
		if wfTpl.Replicas <= 0 {
			continue
		}
		tpl := wfTpl.Template
		tAnns := schema.AsMap(schema.AsMap(tpl["metadata"])["annotations"])
		isTAS := false
		for _, k := range []string{
			"kueue.x-k8s.io/podset-required-topology",
			"kueue.x-k8s.io/podset-preferred-topology",
			"kueue.x-k8s.io/podset-unconstrained-topology",
			"kueue.x-k8s.io/podset-slice-required-topology",
		} {
			if strings.TrimSpace(schema.FormatScalar(tAnns[k])) != "" {
				isTAS = true
				break
			}
		}
		pSpec := schema.AsMap(tpl["spec"])
		if pSpec == nil {
			pSpec = tpl
		}
		parsed := schema.ExtractPodSpecResources(pSpec, false)
		rawReqs := map[string]string{}
		containers := schema.AsSlice(pSpec["containers"])
		limitsDiffer := false
		for _, cItem := range containers {
			c := schema.AsMap(cItem)
			if c == nil {
				continue
			}
			rBlk := schema.AsMap(c["resources"])
			lims := schema.AsMap(rBlk["limits"])
			reqs := schema.AsMap(rBlk["requests"])
			if len(lims) > 0 {
				if len(lims) != len(reqs) {
					limitsDiffer = true
				} else {
					for lk := range lims {
						if _, ok := reqs[lk]; !ok {
							limitsDiffer = true
							break
						}
					}
				}
			}
			for rk, rv := range reqs {
				if rk != "ephemeral-storage" {
					if _, exists := rawReqs[rk]; !exists {
						rawReqs[rk] = schema.FormatScalar(rv)
					}
				}
			}
			for rk, rv := range lims {
				if rk != "ephemeral-storage" {
					if _, exists := rawReqs[rk]; !exists {
						rawReqs[rk] = schema.FormatScalar(rv)
					}
				}
			}
		}
		if len(containers) > 1 ||
			len(schema.AsSlice(pSpec["initContainers"])) > 0 ||
			len(schema.AsMap(pSpec["overhead"])) > 0 ||
			len(schema.AsMap(pSpec["resources"])) > 0 ||
			limitsDiffer {
			rawReqs = formatRequestQuantities(parsed)
		}
		if len(rawReqs) == 0 {
			rawReqs = map[string]string{"cpu": "1", "memory": "1Gi"}
		}
		groups = append(groups, workflowPodSetTemplateGroup{
			PodSetName: wfTpl.PodSetName,
			Count:      wfTpl.Replicas,
			Reqs:       rawReqs,
			IsTAS:      isTAS,
		})
	}
	return groups
}

func getPodMetaAnnotationOrLabel(obj metav1.Object, key string) string {
	if obj == nil || key == "" {
		return ""
	}
	if u, ok := obj.(*unstructured.Unstructured); ok {
		if u == nil || u.Object == nil {
			return ""
		}
		if anns := schema.MetaAnnotations(u.Object); anns != nil {
			if val := strings.TrimSpace(schema.FormatScalar(anns[key])); val != "" {
				return val
			}
		}
		if lbls := schema.MetaLabels(u.Object); lbls != nil {
			return strings.TrimSpace(schema.FormatScalar(lbls[key]))
		}
		return ""
	}
	if rv := reflect.ValueOf(obj); rv.Kind() == reflect.Pointer && rv.IsNil() {
		return ""
	}
	if val := strings.TrimSpace(obj.GetAnnotations()[key]); val != "" {
		return val
	}
	return strings.TrimSpace(obj.GetLabels()[key])
}
