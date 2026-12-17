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
	"strings"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

type podTemplateHandle struct {
	PodSetName string
	Meta       map[string]any
	PodSpec    map[string]any
}

func iterParentPodTemplates(parentDoc map[string]any) []podTemplateHandle {
	kind := asString(parentDoc["kind"])
	spec := ensureMap(parentDoc, "spec")
	switch kind {
	case "Pod":
		return []podTemplateHandle{{PodSetName: "main", Meta: ensureMap(parentDoc, "metadata"), PodSpec: spec}}
	case "Job":
		tpl := ensureMap(spec, "template")
		return []podTemplateHandle{{PodSetName: "main", Meta: ensureMap(tpl, "metadata"), PodSpec: ensureMap(tpl, "spec")}}
	case "JobSet":
		var out []podTemplateHandle
		for idx, rawRJ := range asSlice(spec["replicatedJobs"]) {
			rj := asMap(rawRJ)
			if rj == nil {
				continue
			}
			rjName := asString(rj["name"])
			if rjName == "" {
				rjName = fmt.Sprintf("ps-%d", idx)
			}
			jobSpec := ensureMap(ensureMap(rj, "template"), "spec")
			tpl := ensureMap(jobSpec, "template")
			out = append(out, podTemplateHandle{PodSetName: rjName, Meta: ensureMap(tpl, "metadata"), PodSpec: ensureMap(tpl, "spec")})
		}
		return out
	}
	return nil
}

func pinPodSpecToHosts(podSpec map[string]any, cleanHosts []string) {
	if len(cleanHosts) == 0 {
		return
	}
	valsAny := make([]any, len(cleanHosts))
	for i, h := range cleanHosts {
		valsAny[i] = h
	}
	hostExpr := map[string]any{"key": hostnameLabel, "operator": "In", "values": valsAny}
	selector := asMap(podSpec["nodeSelector"])
	if len(cleanHosts) == 1 {
		next := copyStringAnyMap(selector)
		if _, exists := next[hostnameLabel]; !exists {
			next[hostnameLabel] = cleanHosts[0]
		}
		podSpec["nodeSelector"] = next
		return
	}
	if selector != nil && asString(selector[hostnameLabel]) != "" {
		return
	}
	reqNodeAff := ensureMap(ensureMap(ensureMap(podSpec, "affinity"), "nodeAffinity"), "requiredDuringSchedulingIgnoredDuringExecution")
	terms := asSlice(reqNodeAff["nodeSelectorTerms"])
	if len(terms) == 0 {
		terms = []any{map[string]any{"matchExpressions": []any{deepCopyMap(hostExpr)}}}
		reqNodeAff["nodeSelectorTerms"] = terms
		return
	}
	for _, rawTerm := range terms {
		term := asMap(rawTerm)
		if term == nil {
			continue
		}
		exprs := asSlice(term["matchExpressions"])
		hasHost := false
		for _, rawE := range exprs {
			if e := asMap(rawE); e != nil && asString(e["key"]) == hostnameLabel {
				hasHost = true
				break
			}
		}
		if !hasHost {
			term["matchExpressions"] = append(exprs, deepCopyMap(hostExpr))
		}
	}
}

func normalizeKueuePodGates(rawGates any) []any {
	var names []string
	seen := make(map[string]bool)
	for _, rawG := range asSlice(rawGates) {
		g := asMap(rawG)
		if g == nil {
			continue
		}
		name := asString(g["name"])
		if name == "" {
			continue
		}
		if name == legacyPodGate {
			name = admissionGate
		}
		if !seen[name] {
			seen[name] = true
			names = append(names, name)
		}
	}
	if !seen[admissionGate] {
		names = append(names, admissionGate)
	}
	out := make([]any, len(names))
	for i, n := range names {
		out[i] = map[string]any{"name": n}
	}
	return out
}

func syncPodServiceAccountMounts(workerSpec, mgrPodDoc map[string]any) {
	if workerSpec == nil || mgrPodDoc == nil {
		return
	}
	mSpec := asMap(mgrPodDoc["spec"])
	if mSpec == nil {
		return
	}
	for _, saKey := range []string{"serviceAccountName", "serviceAccount", "automountServiceAccountToken"} {
		if mVal, ok := mSpec[saKey]; ok {
			wVal, exists := workerSpec[saKey]
			if !exists || wVal == nil || wVal == "" {
				workerSpec[saKey] = schema.DeepCopy(mVal)
			}
		}
	}
	if merged, ok := mergeKubeAPIAccessNamedEntries(workerSpec["volumes"], mSpec["volumes"]); ok {
		workerSpec["volumes"] = merged
	}
	for _, cField := range []string{"containers", "initContainers"} {
		mgrContainers := make(map[string]map[string]any)
		for _, rawC := range asSlice(mSpec[cField]) {
			if c := asMap(rawC); c != nil && asString(c["name"]) != "" {
				mgrContainers[asString(c["name"])] = c
			}
		}
		for _, rawWC := range asSlice(workerSpec[cField]) {
			wc := asMap(rawWC)
			if wc == nil {
				continue
			}
			mc := mgrContainers[asString(wc["name"])]
			if mc == nil {
				continue
			}
			if merged, ok := mergeKubeAPIAccessNamedEntries(wc["volumeMounts"], mc["volumeMounts"]); ok {
				wc["volumeMounts"] = merged
			}
		}
	}
}

func mergeKubeAPIAccessNamedEntries(dstRaw, srcRaw any) ([]any, bool) {
	var srcItems []map[string]any
	for _, raw := range asSlice(srcRaw) {
		if m := asMap(raw); m != nil {
			srcItems = append(srcItems, m)
		}
	}
	if len(srcItems) == 0 {
		return nil, false
	}
	var dstItems []map[string]any
	for _, raw := range asSlice(dstRaw) {
		if m := asMap(raw); m != nil {
			dstItems = append(dstItems, m)
		}
	}
	if len(dstItems) == 0 {
		cp := make([]any, len(srcItems))
		for i, m := range srcItems {
			cp[i] = deepCopyMap(m)
		}
		return cp, true
	}
	var srcSA []map[string]any
	for _, m := range srcItems {
		if strings.HasPrefix(asString(m["name"]), "kube-api-access-") {
			srcSA = append(srcSA, m)
		}
	}
	if len(srcSA) == 0 {
		return nil, false
	}
	var kept []any
	for _, m := range dstItems {
		if !strings.HasPrefix(asString(m["name"]), "kube-api-access-") {
			kept = append(kept, m)
		}
	}
	for _, m := range srcSA {
		kept = append(kept, deepCopyMap(m))
	}
	return kept, true
}
