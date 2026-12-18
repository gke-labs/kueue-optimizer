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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func isASCIIAlpha(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z')
}

func isValidK8sLabelValue(v string) bool {
	if len(v) == 0 {
		return true
	}
	if len(v) > 63 {
		return false
	}
	isAlnum := func(b byte) bool {
		return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9')
	}
	if !isAlnum(v[0]) || !isAlnum(v[len(v)-1]) {
		return false
	}
	for i := 0; i < len(v); i++ {
		b := v[i]
		if !isAlnum(b) && b != '-' && b != '_' && b != '.' {
			return false
		}
	}
	return true
}

// formatLWSNameLabelValue produces a Kubernetes-valid label value (<=63 chars) for
// leaderworkerset.sigs.k8s.io/name. Values that already fit label constraints are preserved
// verbatim; longer or invalid DNS-subdomain names are truncated and suffixed with an 8-hex
// SHA-256 hash of origOwner so API admission never rejects translated JobSets with HTTP 422.
func formatLWSNameLabelValue(origOwner string) string {
	if origOwner == "" {
		return ""
	}
	if isValidK8sLabelValue(origOwner) {
		return origOwner
	}
	sum := sha256.Sum256([]byte(origOwner))
	hashTag := hex.EncodeToString(sum[:])[:8]
	prefix := schema.SanitizeK8sName(origOwner, 54)
	if prefix == "" {
		return hashTag
	}
	return prefix + "-" + hashTag
}

func normalizeWorkflowName(meta, ann map[string]any, maxNameLen int) string {
	curName := asString(meta["name"])
	if curName == "" {
		curName = "workflow"
	}
	if len(curName) > maxNameLen || !isASCIIAlpha(curName[0]) {
		orig := asString(ann["kueue-optimizer.gke.io/original-name"])
		if orig == "" {
			orig = curName
		}
		ann["kueue-optimizer.gke.io/original-name"] = orig
		base := curName
		if strings.HasPrefix(curName, "w-") {
			base = curName[2:]
		}
		meta["name"] = "w-" + schema.SanitizeK8sName(base, maxNameLen-2)
	}
	if name := asString(meta["name"]); name != "" {
		return name
	}
	return curName
}

func maxWorkflowNameLen(obj map[string]any, kind string) int {
	spec := asMap(obj["spec"])
	switch kind {
	case "JobSet":
		maxExtra := 13 // len("jobset-") + len("-abcde")
		for idx, rjItem := range asSlice(spec["replicatedJobs"]) {
			rj := asMap(rjItem)
			if rj == nil {
				continue
			}
			rjName := asString(rj["name"])
			if rjName == "" {
				rjName = fmt.Sprintf("ps-%d", idx)
			}
			replicas := max(1, asInt(rj["replicas"], 1))
			jSpec := asMap(asMap(rj["template"])["spec"])
			completions := asInt(jSpec["completions"], 0)
			if completions <= 0 {
				completions = asInt(jSpec["parallelism"], 1)
			}
			completions = max(1, completions)
			podSuffix := fmt.Sprintf("-%s-%d-%d-abcde", rjName, replicas-1, completions-1)
			if len(podSuffix) > maxExtra {
				maxExtra = len(podSuffix)
			}
		}
		return max(10, MaxK8sNameLen-maxExtra)
	case "Job":
		completions := asInt(spec["completions"], 0)
		if completions <= 0 {
			completions = asInt(spec["parallelism"], 1)
		}
		completions = max(1, completions)
		maxExtra := max(10, len(fmt.Sprintf("-%d-abcde", completions-1)))
		return max(10, MaxK8sNameLen-maxExtra)
	case "LeaderWorkerSet", "RayJob", "RayCluster", "Deployment":
		return 45
	default:
		return MaxK8sNameLen
	}
}

// TranslateUnsupportedWorkflowToJobSet translates LeaderWorkerSet, RayJob, or RayCluster
// into an equivalent gang-scheduled jobset.x-k8s.io/v1alpha2 JobSet.
func TranslateUnsupportedWorkflowToJobSet(
	obj map[string]any,
	kind string,
	pauseImage string,
	preserveMultiKueue bool,
	localQueueName string,
	alreadyCopied bool,
) map[string]any {
	spec := asMap(obj["spec"])
	meta := copyStringAnyMap(asMap(obj["metadata"]))
	labels := copyStringAnyMap(asMap(meta["labels"]))
	ann := copyStringAnyMap(asMap(meta["annotations"]))
	ann["kueue-optimizer.gke.io/translated-from-kind"] = kind
	meta["annotations"] = ann
	meta["labels"] = labels

	findKueueMetaValue := func(key string) string {
		if topVal := strings.TrimSpace(asString(ann[key])); topVal != "" {
			return topVal
		}
		for _, wfTpl := range schema.IterWorkflowPodTemplates(obj, kind) {
			tMeta := asMap(wfTpl.Template["metadata"])
			if tMeta == nil {
				continue
			}
			for _, mk := range []string{"labels", "annotations"} {
				if m := asMap(tMeta[mk]); m != nil {
					if val := strings.TrimSpace(asString(m[key])); val != "" {
						return val
					}
				}
			}
		}
		return ""
	}

	if strings.TrimSpace(asString(labels["kueue.x-k8s.io/queue-name"])) == "" {
		resolvedLQ := findKueueMetaValue("kueue.x-k8s.io/queue-name")
		if resolvedLQ == "" {
			resolvedLQ = strings.TrimSpace(localQueueName)
		}
		if resolvedLQ != "" {
			labels["kueue.x-k8s.io/queue-name"] = resolvedLQ
		}
	}
	if strings.TrimSpace(asString(labels["kueue.x-k8s.io/priority-class"])) == "" {
		if resolvedPC := findKueueMetaValue("kueue.x-k8s.io/priority-class"); resolvedPC != "" {
			labels["kueue.x-k8s.io/priority-class"] = resolvedPC
		}
	}

	ensurePodTpl := func(rawTpl any) map[string]any {
		var tpl map[string]any
		if m := asMap(rawTpl); m != nil {
			if alreadyCopied {
				tpl = m
			} else {
				tpl = deepCopyMap(m)
			}
		} else {
			tpl = map[string]any{}
		}
		pSpec := ensureMap(tpl, "spec")
		pSpec["restartPolicy"] = "Never"
		if len(asSlice(pSpec["containers"])) == 0 {
			pSpec["containers"] = []any{map[string]any{"name": "pause", "image": pauseImage}}
		}
		return tpl
	}

	makeReplicatedJob := func(name string, replicas, parallelism int, tpl map[string]any) map[string]any {
		return map[string]any{
			"name":     name,
			"replicas": replicas,
			"template": map[string]any{
				"spec": map[string]any{
					"parallelism": parallelism,
					"completions": parallelism,
					"template":    tpl,
				},
			},
		}
	}

	var replicatedJobs []any
	switch kind {
	case "LeaderWorkerSet":
		replicas := 1
		if spec != nil && spec["replicas"] != nil {
			replicas = max(0, asInt(spec["replicas"], 1))
		}
		lwt := asMap(spec["leaderWorkerTemplate"])
		size := max(1, asInt(lwt["size"], 1))
		leaderRaw := nonEmptyMap(lwt["leaderTemplate"])
		hasLeader := leaderRaw != nil
		if hasLeader && size > 1 {
			leaderTpl := ensurePodTpl(leaderRaw)
			workerRaw := nonEmptyMap(lwt["workerTemplate"])
			if workerRaw == nil {
				workerRaw = deepCopyMap(leaderRaw)
			}
			workerTpl := ensurePodTpl(workerRaw)
			replicatedJobs = append(replicatedJobs,
				makeReplicatedJob("leader", replicas, 1, leaderTpl),
				makeReplicatedJob("worker", replicas, size-1, workerTpl),
			)
		} else {
			onlyRaw := nonEmptyMap(lwt["workerTemplate"])
			if hasLeader || onlyRaw == nil {
				onlyRaw = leaderRaw
			}
			replicatedJobs = append(replicatedJobs, makeReplicatedJob("worker", replicas, size, ensurePodTpl(onlyRaw)))
		}

	case "RayJob", "RayCluster":
		rcs := spec
		if kind == "RayJob" {
			rcs = asMap(spec["rayClusterSpec"])
		}
		if rcs != nil {
			if headGrp := asMap(rcs["headGroupSpec"]); len(headGrp) > 0 {
				replicatedJobs = append(replicatedJobs, makeReplicatedJob("head", 1, 1, ensurePodTpl(headGrp["template"])))
			}
			seenRJNames := map[string]bool{"head": true, "submitter": true}
			for idx, wgItem := range asSlice(rcs["workerGroupSpecs"]) {
				wg := asMap(wgItem)
				if wg == nil {
					continue
				}
				wgRep := 1
				if wg["replicas"] != nil {
					wgRep = max(0, asInt(wg["replicas"], 1))
				}
				wgHosts := 1
				if wg["numOfHosts"] != nil {
					wgHosts = max(1, asInt(wg["numOfHosts"], 1))
				}
				wgPods := wgRep * wgHosts
				if wgPods <= 0 {
					continue
				}
				rawWGName := asString(wg["groupName"])
				if rawWGName == "" {
					rawWGName = fmt.Sprintf("wg%d", idx)
				}
				wgName := schema.SanitizeK8sName(rawWGName, 32)
				if wgName == "" {
					wgName = fmt.Sprintf("wg%d", idx)
				}
				if seenRJNames[wgName] {
					candidate := fmt.Sprintf("wg%d", idx)
					dedup := 1
					for seenRJNames[candidate] {
						suf := fmt.Sprintf("-%d", dedup)
						base := fmt.Sprintf("wg%d", idx)
						maxBase := max(1, 32-len(suf))
						if len(base) > maxBase {
							base = base[:maxBase]
						}
						base = strings.TrimRight(base, "-")
						candidate = base + suf
						dedup++
					}
					wgName = candidate
				}
				seenRJNames[wgName] = true
				replicatedJobs = append(replicatedJobs, makeReplicatedJob(wgName, 1, wgPods, ensurePodTpl(wg["template"])))
			}
		}
		subMode := strings.TrimSpace(asString(spec["submissionMode"]))
		subTpl := asMap(spec["submitterPodTemplate"])
		if kind == "RayJob" && len(subTpl) > 0 && (subMode == "" || subMode == "K8sJobMode" || len(replicatedJobs) == 0) {
			replicatedJobs = append(replicatedJobs, makeReplicatedJob("submitter", 1, 1, ensurePodTpl(subTpl)))
		}
	}

	if len(replicatedJobs) == 0 {
		replicatedJobs = append(replicatedJobs, makeReplicatedJob("main", 1, 1, ensurePodTpl(nil)))
	}

	jsSpec := map[string]any{
		"suspend":        true,
		"replicatedJobs": replicatedJobs,
	}
	if preserveMultiKueue && spec != nil && spec["managedBy"] != nil && asString(spec["managedBy"]) != "" {
		jsSpec["managedBy"] = spec["managedBy"]
	}
	if kind == "RayJob" && spec != nil {
		if rayDL, has := spec["activeDeadlineSeconds"]; has {
			if rayDLInt, ok := asIntExact(rayDL); ok {
				if rayDLInt > 0 {
					jsSpec["activeDeadlineSeconds"] = rayDLInt
				} else if rayDLInt == 0 {
					for _, rjItem := range replicatedJobs {
						rj := asMap(rjItem)
						rjJobSpec := ensureMap(ensureMap(rj, "template"), "spec")
						if _, exists := rjJobSpec["activeDeadlineSeconds"]; !exists {
							rjJobSpec["activeDeadlineSeconds"] = 0
						}
					}
				}
			}
		}
	}

	jsDoc := map[string]any{
		"apiVersion": "jobset.x-k8s.io/v1alpha2",
		"kind":       "JobSet",
		"metadata":   meta,
		"spec":       jsSpec,
	}
	maxJSLen := maxWorkflowNameLen(jsDoc, "JobSet")
	normalizeWorkflowName(meta, ann, maxJSLen)
	return jsDoc
}

// formatLWSReplicaName produces a deterministic, collision-free JobSet metadata.name for
// replica rIdx of a multi-replica LeaderWorkerSet. Whenever the base name was already
// truncated by normalizeWorkflowName (original-name != "" && baseName != origOwner), or
// baseName + "-r<idx>" exceeds maxLen or lacks a leading ASCII letter, a 6-hex SHA-256 hash
// of origOwner is embedded before the "-r<idx>" suffix so long or pre-truncated LWS names
// never collide across replicas or distinct LWS owners.
func formatLWSReplicaName(origOwner, baseName string, rIdx, maxLen int, repAnn map[string]any) string {
	if baseName == "" {
		baseName = origOwner
	}
	suffix := fmt.Sprintf("-r%d", rIdx)
	repName := baseName + suffix
	preTruncated := repAnn != nil && asString(repAnn["kueue-optimizer.gke.io/original-name"]) != "" && origOwner != "" && baseName != origOwner
	if preTruncated || len(repName) > maxLen || len(repName) == 0 || !isASCIIAlpha(repName[0]) {
		if repAnn != nil && asString(repAnn["kueue-optimizer.gke.io/original-name"]) == "" && origOwner != "" {
			repAnn["kueue-optimizer.gke.io/original-name"] = origOwner
		}
		sum := sha256.Sum256([]byte(origOwner))
		hashTag := hex.EncodeToString(sum[:])[:6]
		baseClean := baseName
		if strings.HasPrefix(baseClean, "w-") {
			baseClean = baseClean[2:]
		}
		// Format: w-<truncated>-<hash6>-r<idx> (or w-<hash6>-r<idx> if maxLen is very tight).
		overhead := 2 + 1 + len(hashTag) + len(suffix)
		prefixBudget := maxLen - overhead
		if prefixBudget >= 1 {
			trimmed := schema.SanitizeK8sName(baseClean, prefixBudget)
			repName = fmt.Sprintf("w-%s-%s%s", trimmed, hashTag, suffix)
		} else {
			hashBudget := max(1, maxLen-2-len(suffix))
			if hashBudget > len(hashTag) {
				hashBudget = len(hashTag)
			}
			repName = fmt.Sprintf("w-%s%s", hashTag[:hashBudget], suffix)
		}
	}
	return repName
}

// MaxLeaderWorkerSetReplicas caps LeaderWorkerSet per-replica expansion so malformed
// scenario JSON with an unbounded spec.replicas fails cleanly instead of panicking with OOM.
const MaxLeaderWorkerSetReplicas = 10000

func parseBoundedLWSReplicas(raw any, ns, name string, def int) (int, error) {
	if raw == nil {
		return def, nil
	}
	switch v := raw.(type) {
	case float32:
		if math.IsNaN(float64(v)) || math.IsInf(float64(v), 0) {
			return 0, fmt.Errorf("LeaderWorkerSet %s/%s specifies non-finite replicas=%v", ns, name, raw)
		}
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return 0, fmt.Errorf("LeaderWorkerSet %s/%s specifies non-finite replicas=%v", ns, name, raw)
		}
	case json.Number:
		if _, err := v.Int64(); err != nil {
			f, fErr := v.Float64()
			if errors.Is(fErr, strconv.ErrRange) || (fErr == nil && (math.IsNaN(f) || math.IsInf(f, 0))) {
				return 0, fmt.Errorf("LeaderWorkerSet %s/%s specifies out-of-range or non-finite replicas=%q", ns, name, v)
			}
			if fErr == nil && f > float64(MaxLeaderWorkerSetReplicas) {
				return 0, fmt.Errorf("LeaderWorkerSet %s/%s specifies replicas=%v, exceeding maximum supported expansion of %d", ns, name, raw, MaxLeaderWorkerSetReplicas)
			}
		}
	case string:
		trimmed := strings.TrimSpace(v)
		if _, err := strconv.Atoi(trimmed); errors.Is(err, strconv.ErrRange) {
			return 0, fmt.Errorf("LeaderWorkerSet %s/%s specifies out-of-range replicas=%q", ns, name, v)
		}
		if f, err := strconv.ParseFloat(trimmed, 64); errors.Is(err, strconv.ErrRange) || (err == nil && (math.IsNaN(f) || math.IsInf(f, 0))) {
			return 0, fmt.Errorf("LeaderWorkerSet %s/%s specifies out-of-range or non-finite replicas=%q", ns, name, v)
		} else if err == nil && f > float64(MaxLeaderWorkerSetReplicas) {
			return 0, fmt.Errorf("LeaderWorkerSet %s/%s specifies replicas=%q, exceeding maximum supported expansion of %d", ns, name, v, MaxLeaderWorkerSetReplicas)
		}
	}
	if n, ok := parseIntAny(raw); ok {
		if n > MaxLeaderWorkerSetReplicas {
			return 0, fmt.Errorf("LeaderWorkerSet %s/%s specifies replicas=%d, exceeding maximum supported expansion of %d", ns, name, n, MaxLeaderWorkerSetReplicas)
		}
		return max(0, n), nil
	}
	if f, ok := schema.AsFloat64(raw); ok && f > float64(MaxLeaderWorkerSetReplicas) {
		return 0, fmt.Errorf("LeaderWorkerSet %s/%s specifies replicas=%v, exceeding maximum supported expansion of %d", ns, name, raw, MaxLeaderWorkerSetReplicas)
	}
	return def, nil
}

// expandLeaderWorkerSetScheduledItems splits a translated multi-replica LeaderWorkerSet
// (replicas > 1) into independent per-replica JobSets (each replicas=1, size=S) so Kueue
// admits and preempts each LWS replica as an independent Workload, matching upstream Kueue LWS semantics.
// Replica 0 retains sw.Seq; additional replicas allocate unique monotonic Seqs from nextSeq.
func expandLeaderWorkerSetScheduledItems(sw ScheduledWorkflow, rawLWS map[string]any, nextSeq *int) ([]ScheduledWorkflow, error) {
	if sw.Manifest == nil {
		return []ScheduledWorkflow{sw}, nil
	}
	origOwner := sw.OwnerName()
	// Derive replica count from the translated manifest first so it always matches sw.Manifest
	// even if later Update events mutated inc.RawObj after sw was built.
	replicas := 0
	if mSpec := asMap(sw.Manifest["spec"]); mSpec != nil {
		for _, rawRJ := range asSlice(mSpec["replicatedJobs"]) {
			if rj := asMap(rawRJ); rj != nil {
				r, err := parseBoundedLWSReplicas(rj["replicas"], sw.Namespace, origOwner, 0)
				if err != nil {
					return nil, err
				}
				if r > replicas {
					replicas = r
				}
			}
		}
	}
	if rawLWS != nil {
		lwsSpec := asMap(rawLWS["spec"])
		if lwsSpec != nil && lwsSpec["replicas"] != nil {
			rawReplicas, err := parseBoundedLWSReplicas(lwsSpec["replicas"], sw.Namespace, origOwner, 1)
			if err != nil {
				return nil, err
			}
			if replicas <= 0 {
				replicas = rawReplicas
			}
		}
	}
	if replicas <= 1 {
		return []ScheduledWorkflow{sw}, nil
	}

	out := make([]ScheduledWorkflow, 0, replicas)
	for rIdx := 0; rIdx < replicas; rIdx++ {
		cp := sw
		if rIdx == 0 {
			cp.Seq = sw.Seq
		} else if nextSeq != nil {
			cp.Seq = *nextSeq
			*nextSeq++
		} else {
			cp.Seq = sw.Seq + rIdx
		}
		repManifest := deepCopyMap(sw.Manifest)
		perReplicaPods := 0
		if repSpec := asMap(repManifest["spec"]); repSpec != nil {
			for _, rawRJ := range asSlice(repSpec["replicatedJobs"]) {
				if rj := asMap(rawRJ); rj != nil {
					rj["replicas"] = 1
					rjJobSpec := asMap(asMap(rj["template"])["spec"])
					par, _, _ := jobParallelismAndWaves(rjJobSpec)
					perReplicaPods += max(1, par)
				}
			}
		}
		if perReplicaPods <= 0 {
			perReplicaPods = max(1, sw.PodCount/replicas)
		}
		cp.PodCount = perReplicaPods
		repMeta := ensureMap(repManifest, "metadata")
		repLabels := ensureMap(repMeta, "labels")
		repAnn := ensureMap(repMeta, "annotations")
		baseName := asString(repMeta["name"])
		repLabels["leaderworkerset.sigs.k8s.io/name"] = formatLWSNameLabelValue(origOwner)
		repLabels["leaderworkerset.sigs.k8s.io/group-index"] = fmt.Sprintf("%d", rIdx)
		maxLen := maxWorkflowNameLen(repManifest, "JobSet")
		repMeta["name"] = formatLWSReplicaName(origOwner, baseName, rIdx, maxLen, repAnn)
		cp.CanonicalOwnerName = origOwner
		cp.Name = fmt.Sprintf("%s-r%d", origOwner, rIdx)
		cp.Manifest = repManifest
		out = append(out, cp)
	}
	return out, nil
}

// ScaleActiveDeadlineSeconds scales Kubernetes activeDeadlineSeconds by 1/speedup
// with minimum integer floor 1 and anti-inversion protection against min-pod-duration clamping.
func ScaleActiveDeadlineSeconds(
	targetSpec map[string]any,
	speedup float64,
	rawDurationSec *float64,
	compressedDurationSec *float64,
) {
	if targetSpec == nil {
		return
	}
	rawVal, has := targetSpec["activeDeadlineSeconds"]
	if !has {
		return
	}
	intVal, ok := asIntExact(rawVal)
	if !ok || intVal < 0 {
		return
	}
	if intVal == 0 {
		targetSpec["activeDeadlineSeconds"] = 0
		return
	}
	effSpeedup := max(1e-6, speedup)
	scaled := max(1, int(math.Ceil((float64(intVal)/effSpeedup)-1e-9)))
	if rawDurationSec != nil && compressedDurationSec != nil &&
		!math.IsNaN(*rawDurationSec) && !math.IsInf(*rawDurationSec, 0) &&
		!math.IsNaN(*compressedDurationSec) && !math.IsInf(*compressedDurationSec, 0) &&
		*rawDurationSec > 0 && *compressedDurationSec > 0 &&
		float64(intVal) > *rawDurationSec {
		minHealthy := int(math.Ceil(*compressedDurationSec-1e-9)) + 1
		if minHealthy > scaled {
			scaled = minHealthy
		}
	}
	targetSpec["activeDeadlineSeconds"] = scaled
}
