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
	"math"
	"strconv"
	"strings"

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

func extractPodResourceRequests(pl map[string]any) map[string]string {
	raw := asMap(pl["resourceRequest"])
	if raw == nil {
		return map[string]string{}
	}
	out := make(map[string]string, len(raw))
	for rk, rv := range raw {
		if rk != "ephemeral-storage" {
			out[rk] = asString(rv)
		}
	}
	return out
}

func allocateK8sName(rawName string, usedNames map[string]bool, prefix string, allowDots bool) string {
	validRe := schema.DNSLabelRe
	if allowDots {
		validRe = schema.DNSSubdomainRe
	}
	var baseK8sName string
	if rawName != "" && len(rawName) <= MaxK8sNameLen && isASCIIAlpha(rawName[0]) && validRe.MatchString(rawName) {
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

func tolerationsFromNodeTaints(nodeDoc map[string]any) []map[string]any {
	if nodeDoc == nil {
		return nil
	}
	var out []map[string]any
	for _, tItem := range asSlice(asMap(nodeDoc["spec"])["taints"]) {
		t := asMap(tItem)
		if t == nil || asString(t["effect"]) != "NoExecute" {
			continue
		}
		tKey := asString(t["key"])
		if nodeHealthTaintKeys[tKey] {
			continue
		}
		if tKey != "" {
			rawVal := asString(t["value"])
			if rawVal != "" {
				out = append(out, map[string]any{"key": tKey, "operator": "Equal", "value": rawVal, "effect": "NoExecute"})
			} else {
				out = append(out, map[string]any{"key": tKey, "operator": "Exists", "effect": "NoExecute"})
			}
		} else {
			out = append(out, map[string]any{"operator": "Exists", "effect": "NoExecute"})
		}
	}
	return out
}

func tolerationsFromWorkflowObj(rawObj map[string]any, kind string) []map[string]any {
	if len(rawObj) == 0 || kind == "" {
		return nil
	}
	var out []map[string]any
	for _, wfTpl := range schema.IterWorkflowPodTemplates(rawObj, kind) {
		pSpec := asMap(wfTpl.Template["spec"])
		if pSpec == nil {
			pSpec = wfTpl.Template
		}
		for _, tolItem := range asSlice(pSpec["tolerations"]) {
			tol := asMap(tolItem)
			if tol == nil || nodeHealthTaintKeys[asString(tol["key"])] {
				continue
			}
			out = append(out, copyStringAnyMap(tol))
		}
	}
	return out
}

func tolerationSig(tol map[string]any) string {
	var parts []string
	for _, k := range sortedMapKeys(tol) {
		parts = append(parts, k+"="+asString(tol[k]))
	}
	return strings.Join(parts, ";")
}

func buildKWOKPausePodSpec(pauseImg string, reqs map[string]string, placement string, extraTolerations []map[string]any) map[string]any {
	baseTol := map[string]any{
		"key":      "kwok.x-k8s.io/node",
		"operator": "Equal",
		"value":    "fake",
		"effect":   "NoSchedule",
	}
	tolerations := []any{baseTol}
	seenTols := map[string]bool{tolerationSig(baseTol): true}
	for _, tol := range extraTolerations {
		if tol == nil {
			continue
		}
		sig := tolerationSig(tol)
		if !seenTols[sig] {
			seenTols[sig] = true
			tolerations = append(tolerations, copyStringAnyMap(tol))
		}
	}
	reqAny := strMapToAnyMap(reqs)
	limAny := strMapToAnyMap(reqs)
	podSpec := map[string]any{
		"restartPolicy": "Never",
		"tolerations":   tolerations,
		"containers": []any{
			map[string]any{
				"name":  "pause",
				"image": pauseImg,
				"resources": map[string]any{
					"requests": reqAny,
					"limits":   limAny,
				},
			},
		},
	}
	if placement != "" {
		podSpec["nodeName"] = placement
	}
	return podSpec
}

func buildKWOKPausePodManifest(
	name, namespace string,
	labels, annotations map[string]string,
	pauseImg string,
	reqs map[string]string,
	placement string,
	extraTolerations []map[string]any,
) map[string]any {
	return map[string]any{
		"apiVersion": "v1",
		"kind":       "Pod",
		"metadata": map[string]any{
			"name":        name,
			"namespace":   namespace,
			"labels":      strMapToAnyMap(labels),
			"annotations": strMapToAnyMap(annotations),
		},
		"spec": buildKWOKPausePodSpec(pauseImg, reqs, placement, extraTolerations),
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
	labels, annotations map[string]any,
	fallbackWhenNamed *int,
) (string, *int, error) {
	pcRaw := asString(labels["kueue.x-k8s.io/priority-class"])
	if pcRaw == "" && cand.ExecInfo != nil {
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
	if cand.ExecInfo != nil && cand.ExecInfo.Priority != nil {
		v := *cand.ExecInfo.Priority
		prioVal = &v
	}
	if prioVal == nil && annotations["kueue-optimizer.gke.io/priority"] != nil {
		if iv, err := strconv.Atoi(strings.TrimSpace(asString(annotations["kueue-optimizer.gke.io/priority"]))); err == nil {
			prioVal = &iv
		}
	}
	if prioVal == nil && pcName != "" {
		if wpc, ok := pi.PriorityClassesByName[pcName]; ok {
			v := asInt(wpc["value"], 0)
			prioVal = &v
		}
	}
	if prioVal == nil && pcName != "" {
		if kpc, ok := pi.K8sPriorityClasses[pcName]; ok {
			v := asInt(kpc["value"], 0)
			prioVal = &v
		}
	}
	if prioVal == nil && len(cand.RawObj) > 0 && cand.Kind != "" {
		for _, wfTpl := range schema.IterWorkflowPodTemplates(cand.RawObj, cand.Kind) {
			pSp := asMap(wfTpl.Template["spec"])
			if pSp == nil {
				pSp = wfTpl.Template
			}
			k8sPC := strings.TrimSpace(asString(pSp["priorityClassName"]))
			if k8sPC != "" {
				if kpc, ok := pi.K8sPriorityClasses[k8sPC]; ok {
					v := asInt(kpc["value"], 0)
					prioVal = &v
					break
				}
			}
		}
	}
	if pcName != "" && prioVal == nil && fallbackWhenNamed != nil {
		v := *fallbackWhenNamed
		prioVal = &v
	}
	return pcName, prioVal, nil
}

func canonicalResourceProfileKey(reqs map[string]any) string {
	var parts []string
	for _, rk := range sortedMapKeys(reqs) {
		if rk == "pods" || rk == "ephemeral-storage" {
			continue
		}
		val := roundTo(schema.ParseK8sQuantity(reqs[rk], rk), 6)
		if val > 0 {
			parts = append(parts, fmt.Sprintf("%s=%.6f", rk, val))
		}
	}
	return strings.Join(parts, "|")
}

func canonicalResourceProfileKeyStr(reqs map[string]string) string {
	return canonicalResourceProfileKey(strMapToAnyMap(reqs))
}

func canonicalAccelProfileKey(reqs map[string]any) string {
	var parts []string
	for _, rk := range sortedMapKeys(reqs) {
		if rk == "cpu" || rk == "memory" || rk == "pods" || rk == "ephemeral-storage" || strings.HasPrefix(rk, "hugepages-") {
			continue
		}
		val := roundTo(schema.ParseK8sQuantity(reqs[rk], rk), 6)
		if val > 0 {
			parts = append(parts, fmt.Sprintf("%s=%.6f", rk, val))
		}
	}
	return strings.Join(parts, "|")
}

func canonicalAccelProfileKeyStr(reqs map[string]string) string {
	return canonicalAccelProfileKey(strMapToAnyMap(reqs))
}

type workflowPodSetTemplateGroup struct {
	PodSetName string
	Count      int
	Reqs       map[string]string
	IsTAS      bool
}

func extractWorkflowPodSetTemplates(obj map[string]any, kind string) []workflowPodSetTemplateGroup {
	var groups []workflowPodSetTemplateGroup
	for _, wfTpl := range schema.IterWorkflowPodTemplates(obj, kind) {
		if wfTpl.Replicas <= 0 {
			continue
		}
		tpl := wfTpl.Template
		tAnns := asMap(asMap(tpl["metadata"])["annotations"])
		isTAS := false
		for _, k := range []string{
			"kueue.x-k8s.io/podset-required-topology",
			"kueue.x-k8s.io/podset-preferred-topology",
			"kueue.x-k8s.io/podset-unconstrained-topology",
			"kueue.x-k8s.io/podset-slice-required-topology",
		} {
			if strings.TrimSpace(asString(tAnns[k])) != "" {
				isTAS = true
				break
			}
		}
		pSpec := asMap(tpl["spec"])
		if pSpec == nil {
			pSpec = tpl
		}
		parsed := schema.ExtractPodSpecResources(pSpec, false)
		rawReqs := map[string]string{}
		containers := asSlice(pSpec["containers"])
		limitsDiffer := false
		for _, cItem := range containers {
			c := asMap(cItem)
			if c == nil {
				continue
			}
			rBlk := asMap(c["resources"])
			lims := asMap(rBlk["limits"])
			reqs := asMap(rBlk["requests"])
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
						rawReqs[rk] = asString(rv)
					}
				}
			}
			for rk, rv := range lims {
				if rk != "ephemeral-storage" {
					if _, exists := rawReqs[rk]; !exists {
						rawReqs[rk] = asString(rv)
					}
				}
			}
		}
		if len(containers) > 1 ||
			len(asSlice(pSpec["initContainers"])) > 0 ||
			len(asMap(pSpec["overhead"])) > 0 ||
			len(asMap(pSpec["resources"])) > 0 ||
			limitsDiffer {
			rawReqs = map[string]string{}
			for rk, val := range parsed {
				switch rk {
				case "cpu":
					mcpu := int(math.Round(val * 1000))
					if mcpu%1000 == 0 {
						rawReqs[rk] = strconv.Itoa(mcpu / 1000)
					} else {
						rawReqs[rk] = fmt.Sprintf("%dm", mcpu)
					}
				case "memory":
					if math.Abs(val-math.Round(val)) < 1e-6 {
						rawReqs[rk] = fmt.Sprintf("%dGi", int(math.Round(val)))
					} else {
						rawReqs[rk] = fmt.Sprintf("%dMi", int(math.Round(val*1024)))
					}
				default:
					rawReqs[rk] = strconv.Itoa(int(math.Round(val)))
				}
			}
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

func nodeMatchesFlavor(nodeDoc, flavorDoc map[string]any) bool {
	if nodeDoc == nil || flavorDoc == nil {
		return true
	}
	reqLabels := asMap(asMap(flavorDoc["spec"])["nodeLabels"])
	if len(reqLabels) == 0 {
		return true
	}
	nLabels := asMap(asMap(nodeDoc["metadata"])["labels"])
	for k, v := range reqLabels {
		if asString(nLabels[k]) != asString(v) {
			return false
		}
	}
	return true
}

func getPodMetaAnnotationOrLabel(meta map[string]any, key string) string {
	if meta == nil {
		return ""
	}
	if anns := asMap(meta["annotations"]); anns != nil {
		if val := strings.TrimSpace(asString(anns[key])); val != "" {
			return val
		}
	}
	if lbls := asMap(meta["labels"]); lbls != nil {
		return strings.TrimSpace(asString(lbls[key]))
	}
	return ""
}
