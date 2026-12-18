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
	"regexp"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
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

// HasConditionTrue reports whether the last status.conditions entry on obj matching condType
// has status "True".
func HasConditionTrue(obj map[string]any, condType string) bool {
	if obj == nil || condType == "" {
		return false
	}
	st := AsMap(obj["status"])
	if st == nil {
		return false
	}
	var lastStatus string
	for _, cm := range SliceOfMaps(st["conditions"]) {
		if AsString(cm["type"]) == condType {
			lastStatus = AsString(cm["status"])
		}
	}
	return lastStatus == "True"
}

// IsWorkloadDeactivated reports whether a Kueue Workload has been deactivated (spec.active == false)
// and is no longer actively running. Beyond the standard !Admitted state, upstream MultiKueue can
// leave Admitted=True latched on a deactivated Management Workload after setting Evicted=True
// (reason Deactivated*), clearing status.clusterName, and resetting all admissionChecks out of Ready.
func IsWorkloadDeactivated(wl *kueuev1beta2.Workload) bool {
	if wl == nil || wl.Spec.Active == nil || *wl.Spec.Active {
		return false
	}
	if !HasMetaConditionTrue(wl.Status.Conditions, kueuev1beta2.WorkloadAdmitted) {
		return true
	}
	evCond := FindLastMetaCondition(wl.Status.Conditions, kueuev1beta2.WorkloadEvicted)
	if evCond == nil || evCond.Status != metav1.ConditionTrue {
		return false
	}
	if !strings.HasPrefix(evCond.Reason, "Deactivated") {
		return false
	}
	if wl.Status.ClusterName != nil && strings.TrimSpace(*wl.Status.ClusterName) != "" {
		return false
	}
	if len(wl.Status.AdmissionChecks) == 0 {
		return false
	}
	for _, ac := range wl.Status.AdmissionChecks {
		if ac.State == kueuev1beta2.CheckStateReady {
			return false
		}
	}
	return true
}

// OrderNamespacesFirst returns a new slice placing Kind=="Namespace" documents first while
// preserving relative order within Namespace and non-Namespace documents.
func OrderNamespacesFirst(docs []*unstructured.Unstructured) []*unstructured.Unstructured {
	namespaces := make([]*unstructured.Unstructured, 0)
	others := make([]*unstructured.Unstructured, 0, len(docs))
	for _, d := range docs {
		if d != nil && d.GetKind() == "Namespace" {
			namespaces = append(namespaces, d)
		} else {
			others = append(others, d)
		}
	}
	return append(namespaces, others...)
}
