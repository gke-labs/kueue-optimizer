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

package schema

import (
	"fmt"
	"regexp"
	"strings"
)

var (
	failedFinishTokens = []string{
		"failed",
		"failure",
		"error",
		"timeout",
		"ownernotfound",
		"outofsync",
		"backofflimitexceeded",
		"backoff limit",
		"deadlineexceeded",
		"deadline",
		"exceeded",
		"cancel",
		"abort",
		"podfailurepolicy",
		"garbagecollected",
		"disappeared",
		"pods succeeded: 0/",
	}
	zeroFailedMsgRe   = regexp.MustCompile(`\b0\s+failed\b|\bfailed\s*[:=]\s*0\b`)
	failedFinishMsgRe = []*regexp.Regexp{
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
		regexp.MustCompile(`\bgarbagecollected\b`),
		regexp.MustCompile(`\bdisappeared\b`),
	}
)

// IsFailedFinishCondition returns true when a Kueue Finished=True condition's reason/message
// indicates workload failure rather than success.
func IsFailedFinishCondition(reason, message string) bool {
	normReason := strings.ToLower(strings.TrimSpace(reason))
	normMsg := strings.ToLower(strings.TrimSpace(message))
	if normReason == "succeeded" {
		return strings.Contains(normMsg, "pods succeeded: 0/")
	}
	for _, tok := range failedFinishTokens {
		if strings.Contains(normReason, tok) {
			return true
		}
	}
	if normMsg == "" {
		return false
	}
	cleanMsg := zeroFailedMsgRe.ReplaceAllString(normMsg, "")
	if strings.Contains(cleanMsg, "pods succeeded: 0/") {
		return true
	}
	for _, rx := range failedFinishMsgRe {
		if rx.MatchString(cleanMsg) {
			return true
		}
	}
	return false
}

// GetCondition returns the last status.conditions entry on obj matching condType, or nil.
func GetCondition(obj map[string]any, condType string) map[string]any {
	if obj == nil || condType == "" {
		return nil
	}
	st := AsMap(obj["status"])
	if st == nil {
		return nil
	}
	var match map[string]any
	for _, cm := range SliceOfMaps(st["conditions"]) {
		if AsString(cm["type"]) == condType {
			match = cm
		}
	}
	return match
}

// HasConditionStatus reports whether obj has a status.conditions entry with matching type and status.
func HasConditionStatus(obj map[string]any, condType, wantStatus string) bool {
	cm := GetCondition(obj, condType)
	return cm != nil && AsString(cm["status"]) == wantStatus
}

// HasConditionTrue reports whether obj has a status.conditions entry with type == condType and status == "True".
func HasConditionTrue(obj map[string]any, condType string) bool {
	return HasConditionStatus(obj, condType, "True")
}

// IsWorkloadDeactivated reports whether a Kueue Workload has been deactivated (spec.active == false)
// and is no longer actively running. Beyond the standard !Admitted state, upstream MultiKueue can
// leave Admitted=True latched on a deactivated Management Workload after setting Evicted=True
// (reason Deactivated*), clearing status.clusterName, and resetting all admissionChecks out of Ready.
func IsWorkloadDeactivated(wl map[string]any) bool {
	if wl == nil {
		return false
	}
	activeVal, hasAct := AsMap(wl["spec"])["active"]
	if !hasAct {
		return false
	}
	active, ok := AsBool(activeVal)
	if !ok || active {
		return false
	}
	if !HasConditionTrue(wl, "Admitted") {
		return true
	}
	evCond := GetCondition(wl, "Evicted")
	if evCond == nil || AsString(evCond["status"]) != "True" {
		return false
	}
	if !strings.HasPrefix(AsString(evCond["reason"]), "Deactivated") {
		return false
	}
	status := AsMap(wl["status"])
	if strings.TrimSpace(AsString(status["clusterName"])) != "" {
		return false
	}
	checks := SliceOfMaps(status["admissionChecks"])
	if len(checks) == 0 {
		return false
	}
	for _, ac := range checks {
		if AsString(ac["state"]) == "Ready" {
			return false
		}
	}
	return true
}

// SummarizeObjectCondition returns a concise diagnostic string for condition condType on obj
// ("missing" when obj is nil, "status=..., reason=...[, message=...]" when present, or
// "<condType> condition not yet reported" when absent).
func SummarizeObjectCondition(obj map[string]any, condType string) string {
	if obj == nil {
		return "missing"
	}
	cm := GetCondition(obj, condType)
	if cm == nil {
		return condType + " condition not yet reported"
	}
	detail := fmt.Sprintf("status=%s, reason=%s", AsString(cm["status"]), AsString(cm["reason"]))
	if msg := AsString(cm["message"]); msg != "" {
		detail += ", message=" + msg
	}
	return detail
}

// OrderNamespacesFirst returns a new slice placing Kind=="Namespace" documents first while
// preserving relative order within Namespace and non-Namespace documents.
func OrderNamespacesFirst(docs []map[string]any) []map[string]any {
	namespaces := make([]map[string]any, 0)
	others := make([]map[string]any, 0, len(docs))
	for _, d := range docs {
		if AsString(d["kind"]) == "Namespace" {
			namespaces = append(namespaces, d)
		} else {
			others = append(others, d)
		}
	}
	return append(namespaces, others...)
}

// OwnerRefNames returns non-empty metadata.ownerReferences[].name values on obj.
// When kind is non-empty, only references with matching kind are returned.
func OwnerRefNames(obj map[string]any, kind string) []string {
	if obj == nil {
		return nil
	}
	meta := AsMap(obj["metadata"])
	if meta == nil {
		return nil
	}
	var names []string
	for _, ref := range SliceOfMaps(meta["ownerReferences"]) {
		if kind != "" && AsString(ref["kind"]) != kind {
			continue
		}
		if name := AsString(ref["name"]); name != "" {
			names = append(names, name)
		}
	}
	return names
}

// HasOwnerRefKind reports whether obj has at least one metadata.ownerReferences entry with the given kind.
func HasOwnerRefKind(obj map[string]any, kind string) bool {
	if obj == nil || kind == "" {
		return false
	}
	meta := AsMap(obj["metadata"])
	if meta == nil {
		return false
	}
	for _, ref := range SliceOfMaps(meta["ownerReferences"]) {
		if AsString(ref["kind"]) == kind {
			return true
		}
	}
	return false
}

// BuildJobSetWorkloadNamespaceSet indexes (namespace, jobsetName) pairs for all Kueue Workloads
// that have an ownerReference of kind "JobSet".
func BuildJobSetWorkloadNamespaceSet(workloads []map[string]any) map[NamespaceNameKey]bool {
	out := make(map[NamespaceNameKey]bool)
	for _, wl := range workloads {
		if wl == nil {
			continue
		}
		ns := MetaNamespace(wl)
		if ns == "" {
			ns = DefaultNamespace
		}
		for _, refName := range OwnerRefNames(wl, "JobSet") {
			out[NamespaceNameKey{Namespace: ns, Name: refName}] = true
		}
	}
	return out
}

// IsChildJobWorkloadOfTrackedJobSet reports whether wl is a duplicate child Job Workload
// belonging to a JobSet already tracked in jobSetWLs (checking both metadata.labels and
// spec.podSets[].template.metadata.labels for jobset.sigs.k8s.io/jobset-name).
func IsChildJobWorkloadOfTrackedJobSet(wl map[string]any, jobSetWLs map[NamespaceNameKey]bool) bool {
	if wl == nil || len(jobSetWLs) == 0 {
		return false
	}
	if HasOwnerRefKind(wl, "JobSet") {
		return false
	}
	ns := MetaNamespace(wl)
	if ns == "" {
		ns = DefaultNamespace
	}
	parentJS := AsString(MetaLabels(wl)["jobset.sigs.k8s.io/jobset-name"])
	if parentJS == "" {
		spec := AsMap(wl["spec"])
		for _, ps := range SliceOfMaps(spec["podSets"]) {
			tpl := AsMap(ps["template"])
			tplLabels := AsMap(AsMap(tpl["metadata"])["labels"])
			if v := AsString(tplLabels["jobset.sigs.k8s.io/jobset-name"]); v != "" {
				parentJS = v
				break
			}
		}
	}
	return parentJS != "" && jobSetWLs[NamespaceNameKey{Namespace: ns, Name: parentJS}]
}
