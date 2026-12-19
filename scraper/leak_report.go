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

package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
)

// LeakFinding records a single distinct remaining unhashed string found in scraped
// NDJSON files outside standard Kubernetes/Kueue prefixes and built-in API enums.
type LeakFinding struct {
	Value       string   `json:"value"`
	Category    string   `json:"category"`
	Count       int      `json:"count"`
	SamplePaths []string `json:"samplePaths,omitempty"`
}

// LeakReport summarizes all unhashed non-standard strings remaining across scraped trace files.
type LeakReport struct {
	FilesScanned  []string      `json:"filesScanned"`
	EventsScanned int           `json:"eventsScanned"`
	Findings      []LeakFinding `json:"findings"`
}

const maxLeakSamplePaths = 3

var (
	leakHashedNameRe    = regexp.MustCompile(`^[hk]-[0-9a-f]{32}$`)
	leakHashedRuleRe    = regexp.MustCompile(`^h_[0-9a-f]{32}$`)
	leakHashedPodSetRe  = regexp.MustCompile(`^r-[0-9a-f]{8}$`)
	leakK8sQuantityRe   = regexp.MustCompile(`^[+-]?(?:\d+(?:\.\d+)?|\.\d+)(?:[eE][+-]?\d+)?(?:n|u|m|k|M|G|T|P|E|Ki|Mi|Gi|Ti|Pi|Ei)?$`)
	leakGoDurationRe    = regexp.MustCompile(`^(?:\d+(?:\.\d+)?(?:ns|us|µs|ms|s|m|h))+$`)
	leakFeatureGateRe   = regexp.MustCompile(`^[A-Z][A-Za-z0-9]+$`)
	leakCoreResourceSet = map[string]bool{
		"cpu":               true,
		"memory":            true,
		"ephemeral-storage": true,
		"pods":              true,
		"storage":           true,
	}
	leakStandardAPIVersions = map[string]bool{
		"v1":                            true,
		"apps/v1":                       true,
		"batch/v1":                      true,
		"node.k8s.io/v1":                true,
		"scheduling.k8s.io/v1":          true,
		"kueue.x-k8s.io/v1beta1":        true,
		"kueue.x-k8s.io/v1beta2":        true,
		"config.kueue.x-k8s.io/v1beta1": true,
		"config.kueue.x-k8s.io/v1beta2": true,
		"jobset.x-k8s.io/v1alpha2":      true,
		"leaderworkerset.x-k8s.io/v1":   true,
		"ray.io/v1":                     true,
	}
	leakStandardKinds = map[string]bool{
		"Node":                  true,
		"Namespace":             true,
		"Pod":                   true,
		"PodGroup":              true,
		"Job":                   true,
		"JobSet":                true,
		"Deployment":            true,
		"ReplicaSet":            true,
		"StatefulSet":           true,
		"LeaderWorkerSet":       true,
		"RayJob":                true,
		"RayCluster":            true,
		"ClusterQueue":          true,
		"Cohort":                true,
		"LocalQueue":            true,
		"ResourceFlavor":        true,
		"Topology":              true,
		"WorkloadPriorityClass": true,
		"PriorityClass":         true,
		"RuntimeClass":          true,
		"AdmissionCheck":        true,
		"MultiKueueConfig":      true,
		"MultiKueueCluster":     true,
		"Configuration":         true,
		"Workload":              true,
	}
	leakStandardEnumsByField = map[string]map[string]bool{
		"eventType": {
			"New": true, "Update": true, "Deleted": true,
			"Added": true, "Modified": true, "Created": true, "Updated": true,
			"Admitted": true, "Admission": true, "PartialExecution": true, "FullExecution": true, "TerminalFailure": true,
		},
		"workloadState": {
			"Admitted": true, "NotAdmitted": true, "AdmissionInProgress": true, "Finished": true, "Failed": true, "Unknown": true,
		},
		"executionType": {
			"Admission": true, "Partial": true, "Full": true, "Failed": true,
		},
		"interruptionReason": {
			"Preempted": true, "NodeFailure": true, "PodsReadyTimeout": true,
			"Evicted": true, "Failed": true, "Deleted": true,
			"WorkloadSliceReplaced": true, "ScrapeEnded": true, "TerminalFailure": true,
		},
		"updateTypes": {
			"ScaleUp": true, "ScaleDown": true, "Upgrade": true,
			"Paused": true, "Resumed": true, "StrategyChange": true, "StateTransition": true,
		},
		"effect": {
			"NoSchedule": true, "PreferNoSchedule": true, "NoExecute": true,
		},
		"operator": {
			"Equal": true, "Exists": true, "In": true, "NotIn": true, "DoesNotExist": true, "Gt": true, "Lt": true, "All": true, "Any": true,
		},
		"stopPolicy": {
			"None": true, "Hold": true, "HoldAndDrain": true,
		},
		"kwok.x-k8s.io/node": {
			"fake": true,
		},
		"kueue-optimizer.gke.io/node-role": {
			"agent": true, "worker": true,
		},
		"restartPolicy": {
			"Always": true, "OnFailure": true, "Never": true,
		},
		"imagePullPolicy": {
			"Always": true, "IfNotPresent": true, "Never": true,
		},
		"terminationMessagePolicy": {
			"File": true, "FallbackToLogsOnError": true,
		},
		"dnsPolicy": {
			"ClusterFirst": true, "ClusterFirstWithHostNet": true, "Default": true, "None": true,
		},
		"preemptionPolicy": {
			"PreemptLowerPriority": true, "Never": true,
		},
		"completionMode": {
			"NonIndexed": true, "Indexed": true,
		},
		"queueingStrategy": {
			"BestEffortFIFO": true, "StrictFIFO": true,
		},
		"phase": {
			"Pending": true, "Running": true, "Succeeded": true, "Failed": true, "Unknown": true, "Ready": true, "Active": true, "Terminating": true,
		},
		"status": {
			"True": true, "False": true, "Unknown": true,
		},
		"state": {
			"Ready": true, "Pending": true, "Retry": true, "Rejected": true,
		},
		"type": {
			"Ready": true, "MemoryPressure": true, "DiskPressure": true, "PIDPressure": true,
			"NetworkUnavailable": true, "KernelDeadlock": true, "ReadonlyFilesystem": true,
			"RollingUpdate": true, "Recreate": true, "RuntimeDefault": true, "Unconfined": true,
			"ClusterIP": true, "NodePort": true, "LoadBalancer": true, "ExternalName": true,
		},
		"reason": {
			"KubeletReady": true, "KubeletNotReady": true, "KubeletHasSufficientMemory": true,
			"KubeletHasNoDiskPressure": true, "KubeletHasSufficientPID": true, "KubeletHasDiskPressure": true,
			"KubeletHasMemoryPressure": true, "KubeletHasInsufficientPID": true, "KubeletPostedReadyStatus": true,
			"KernelHasNoDeadlock": true, "RouteCreated": true, "NoRouteCreated": true,
			"WorkloadDeleted": true, "WorkloadAdmitted": true, "ScrapeEnded": true,
			"Admitted": true, "Finished": true, "Succeeded": true, "Failed": true,
			"Evicted": true, "Preempted": true, "QuotaReserved": true, "PodsReady": true,
			"PodsReadyTimeout": true, "InactiveTarget": true, "Timeout": true,
			"InClusterQueue": true, "InCohortReclamation": true, "InCohortFairSharing": true,
			"InCohortReclaimWhileBorrowing": true, "WorkloadSliceReplaced": true,
			"JobFinished": true, "JobFailed": true, "JobSuspended": true,
			"KWOK": true, "NodeReady": true,
		},
		"message": {
			"Workload object was deleted while admitted and executing":    true,
			"Workload was still admitted and executing when scrape ended": true,
		},
		"withinClusterQueue": {
			"Never": true, "LowerPriority": true, "LowerOrNewerEqualPriority": true,
		},
		"withinCohort": {
			"Never": true, "LowerPriority": true, "LowerOrNewerEqualPriority": true,
		},
		"reclaimWithinCohort": {
			"Never": true, "LowerPriority": true, "LowerOrNewerEqualPriority": true, "Any": true,
		},
		"policy": {
			"Never": true, "LowerPriority": true, "LowerOrNewerEqualPriority": true, "BestEffort": true, "Strict": true, "RecreateGroupOnPodRestart": true, "None": true,
		},
		"preemptionStrategies": {
			"LessThanOrEqualToFinalShare": true, "LessThanInitialShare": true,
		},
		"startupPolicyOrder": {
			"AnyOrder": true, "InOrder": true,
		},
		"whenUnsatisfiable": {
			"DoNotSchedule": true, "ScheduleAnyway": true,
		},
		"nodeAffinityPolicy": {
			"Honor": true, "Ignore": true,
		},
		"nodeTaintsPolicy": {
			"Honor": true, "Ignore": true,
		},
		"protocol": {
			"TCP": true, "UDP": true, "SCTP": true,
		},
		"action": {
			"FailJob": true, "FailIndex": true, "Ignore": true, "Count": true, "Recreate": true, "RestartJob": true, "RestartJobAndIgnoreMaxRestarts": true, "FailJobSet": true,
		},
		"podReplacementPolicy": {
			"TerminatingOrFailed": true, "Failed": true,
		},
		"rolloutStrategy": {
			"RollingUpdate": true, "Recreate": true,
		},
		"managedBy": {
			KueueMultiKueueControllerName: true,
		},
		"submitter": {
			"k8sJobMode": true, "HTTPMode": true, "InteractiveMode": true, "SidecarMode": true,
		},
		"submissionMode": {
			"K8sJobMode": true, "HTTPMode": true, "InteractiveMode": true, "SidecarMode": true,
		},
		"flavorFungibility": {
			"TryNextFlavor": true, "Preempt": true, "MayStopSearch": true,
		},
		"whenCanBorrow": {
			"TryNextFlavor": true, "MayStopSearch": true, "Preempt": true,
		},
		"whenCanPreempt": {
			"TryNextFlavor": true, "MayStopSearch": true, "Preempt": true,
		},
		"requeueingStrategy": {
			"CreationTimestamp": true, "InitialCreationTimestamp": true,
		},
	}
	leakBuiltInPlainLabelKeys = map[string]bool{
		"job-name":       true,
		"controller-uid": true,
	}
)

func isStandardK8sOrKueuePrefixedString(s string) bool {
	lower := strings.ToLower(strings.TrimSpace(s))
	if lower == "" {
		return false
	}
	domain, rest, hasSlash := strings.Cut(lower, "/")
	if !hasSlash || domain == "" || rest == "" {
		return false
	}
	return domain == "kubernetes.io" ||
		strings.HasSuffix(domain, ".kubernetes.io") ||
		domain == "k8s.io" ||
		strings.HasSuffix(domain, ".k8s.io") ||
		domain == "x-k8s.io" ||
		strings.HasSuffix(domain, ".x-k8s.io") ||
		domain == "kueue-optimizer.gke.io"
}

func isHashedDigest(s string) bool {
	return leakHashedNameRe.MatchString(s) ||
		leakHashedRuleRe.MatchString(s) ||
		leakHashedPodSetRe.MatchString(s)
}

func isNumericOrTemporalString(s string) bool {
	if s == "true" || s == "false" || s == "True" || s == "False" {
		return true
	}
	if _, err := strconv.ParseFloat(s, 64); err == nil {
		return true
	}
	if leakK8sQuantityRe.MatchString(s) {
		return true
	}
	if leakGoDurationRe.MatchString(s) {
		return true
	}
	if strings.Contains(s, "T") && (strings.HasSuffix(s, "Z") || strings.ContainsAny(s[len(s)/2:], "+-")) {
		if _, err := time.Parse(time.RFC3339Nano, s); err == nil {
			return true
		}
		if _, err := time.Parse(time.RFC3339, s); err == nil {
			return true
		}
	}
	return false
}

func isStandardResourceName(name string) bool {
	lower := strings.ToLower(strings.TrimSpace(name))
	if leakCoreResourceSet[lower] || strings.HasPrefix(lower, "hugepages-") {
		return true
	}
	return isStandardK8sOrKueuePrefixedString(lower)
}

type leakFindingAcc struct {
	finding  LeakFinding
	pathSeen map[string]bool
}

type leakScanner struct {
	pauseImage string
	byKey      map[string]*leakFindingAcc
}

func newLeakScanner(pauseImage string) *leakScanner {
	if strings.TrimSpace(pauseImage) == "" {
		pauseImage = DefaultPauseImage
	}
	return &leakScanner{
		pauseImage: pauseImage,
		byKey:      make(map[string]*leakFindingAcc),
	}
}

func (ls *leakScanner) record(category, value, path string) {
	if value == "" {
		return
	}
	mapKey := category + "\x00" + value
	acc, ok := ls.byKey[mapKey]
	if !ok {
		acc = &leakFindingAcc{
			finding: LeakFinding{
				Value:    value,
				Category: category,
			},
			pathSeen: make(map[string]bool),
		}
		ls.byKey[mapKey] = acc
	}
	acc.finding.Count++
	if len(acc.finding.SamplePaths) < maxLeakSamplePaths && !acc.pathSeen[path] {
		acc.pathSeen[path] = true
		acc.finding.SamplePaths = append(acc.finding.SamplePaths, path)
	}
}

func (ls *leakScanner) checkDataKey(category, key, path string) {
	if key == "" || isHashedDigest(key) || isStandardK8sOrKueuePrefixedString(key) {
		return
	}
	if category == "label-key" && leakBuiltInPlainLabelKeys[strings.ToLower(key)] {
		return
	}
	if category == "resource-name" && isStandardResourceName(key) {
		return
	}
	ls.record(category, key, path)
}

func (ls *leakScanner) isAllowedValue(field, val, objKind string) bool {
	if val == "" || isHashedDigest(val) || isNumericOrTemporalString(val) || isStandardK8sOrKueuePrefixedString(val) {
		return true
	}
	if field == "image" && (val == ls.pauseImage || val == DefaultPauseImage) {
		return true
	}
	if field == "apiVersion" || field == "ownerAPIVersion" {
		return leakStandardAPIVersions[val]
	}
	if field == "kind" || field == "ownerKind" || field == "objectKind" {
		return leakStandardKinds[val]
	}
	if field == "templateHash" || strings.EqualFold(field, KueueOptimizerTemplateHashAnnot) {
		if len(val) >= 8 && len(val) <= 64 {
			allHex := true
			for i := 0; i < len(val); i++ {
				c := val[i]
				if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
					allHex = false
					break
				}
			}
			if allHex {
				return true
			}
		}
	}
	if field == "name" && objKind == "Configuration" && val == "kueue-configuration" {
		return true
	}
	if field == "namespace" || (field == "name" && objKind == "Namespace") || field == "kubernetes.io/metadata.name" {
		if IsPreservedSystemNamespace(val) {
			return true
		}
	}
	if field == "priorityClassName" && isBuiltInSystemPriorityClass(val) {
		return true
	}
	if (field == "podSetName" || field == "groupName" || field == "jobset.sigs.k8s.io/group-name" || field == "name") && fixedPodSetNames[strings.ToLower(val)] {
		if field == "podSetName" || field == "groupName" || field == "jobset.sigs.k8s.io/group-name" || objKind == "PodSetAssignment" || objKind == "PodSet" || objKind == "ReplicatedJob" {
			return true
		}
	}
	if (field == "podSetName" || field == "kueue.x-k8s.io/role-hash") && isLowerHex8(val) {
		return true
	}
	if field == "name" && objKind == "ResourceQuota" && isStandardResourceName(val) {
		return true
	}
	if field == "coveredResources" && isStandardResourceName(val) {
		return true
	}
	if field == "key" && (leakBuiltInPlainLabelKeys[strings.ToLower(val)] || isStandardK8sOrKueuePrefixedString(val)) {
		return true
	}
	if field == "key" && val == "metadata.name" {
		return true
	}
	if enums, ok := leakStandardEnumsByField[field]; ok && enums[val] {
		return true
	}
	// Standard Kubernetes/Kueue controller names inside AdmissionCheck or MultiKueue.
	if field == "controllerName" && isStandardK8sOrKueuePrefixedString(val) {
		return true
	}
	// Standard JSON array of slice topology constraints inside kueue.x-k8s.io/podset-slice-required-topology-constraints.
	if strings.EqualFold(field, KueuePodSetSliceConstraintsAnnot) {
		var items []map[string]any
		if err := json.Unmarshal([]byte(val), &items); err == nil {
			allOK := true
			for _, item := range items {
				if topo, ok := item["topology"].(string); ok && topo != "" && !isHashedDigest(topo) && !isStandardK8sOrKueuePrefixedString(topo) {
					allOK = false
					break
				}
			}
			if allOK {
				return true
			}
		}
	}
	return false
}

func (ls *leakScanner) walkValue(val any, field, path, objKind string) {
	switch typed := val.(type) {
	case string:
		if !ls.isAllowedValue(field, typed, objKind) {
			category := "string-value"
			switch field {
			case "key", "topologyKey", "nodeLabel", "levels", "matchLabelKeys", "mismatchLabelKeys":
				category = "label-key"
			case "coveredResources":
				category = "resource-name"
			}
			ls.record(category, typed, path)
		}
	case []any:
		childField := field
		childKind := objKind
		switch field {
		case "flavors":
			childField = "flavorQuota"
			childKind = "FlavorQuota"
		case "podSetAssignments":
			childField = "podSetAssignment"
			childKind = "PodSetAssignment"
		case "podSets":
			childField = "podSet"
			childKind = "PodSet"
		case "replicatedJobs":
			childField = "replicatedJob"
			childKind = "ReplicatedJob"
		case "resources":
			childField = "resourceQuota"
			childKind = "ResourceQuota"
		}
		for _, elem := range typed {
			ls.walkValue(elem, childField, path, childKind)
		}
	case map[string]any:
		curKind := objKind
		if k, ok := typed["kind"].(string); ok && k != "" {
			curKind = k
		}
		switch field {
		case "labels", "matchLabels", "nodeLabels", "nodeSelector":
			keys := sortedMapKeys(typed)
			for _, k := range keys {
				entryPath := path + "[" + k + "]"
				ls.checkDataKey("label-key", k, entryPath)
				if s, ok := typed[k].(string); ok {
					if !ls.isAllowedValue(strings.ToLower(k), s, curKind) {
						ls.record("label-value", s, entryPath)
					}
				} else {
					ls.walkValue(typed[k], k, entryPath, curKind)
				}
			}
			return
		case "annotations":
			keys := sortedMapKeys(typed)
			for _, k := range keys {
				entryPath := path + "[" + k + "]"
				ls.checkDataKey("annotation-key", k, entryPath)
				if s, ok := typed[k].(string); ok {
					if !ls.isAllowedValue(strings.ToLower(k), s, curKind) {
						ls.record("annotation-value", s, entryPath)
					}
				} else {
					ls.walkValue(typed[k], k, entryPath, curKind)
				}
			}
			return
		case "capacity", "allocatable", "requests", "limits", "resourceRequest", "resourceUsage", "overhead":
			keys := sortedMapKeys(typed)
			for _, k := range keys {
				entryPath := path + "[" + k + "]"
				ls.checkDataKey("resource-name", k, entryPath)
				ls.walkValue(typed[k], "quantity", entryPath, curKind)
			}
			return
		case "flavors":
			keys := sortedMapKeys(typed)
			for _, k := range keys {
				entryPath := path + "[" + k + "]"
				ls.checkDataKey("resource-name", k, entryPath)
				ls.walkValue(typed[k], "flavor", entryPath, curKind)
			}
			return
		case "featureGates":
			keys := sortedMapKeys(typed)
			for _, k := range keys {
				if !leakFeatureGateRe.MatchString(k) {
					ls.record("feature-gate", k, path+"["+k+"]")
				}
			}
			return
		}
		siblingKey, _ := typed["key"].(string)
		lowerSiblingKey := strings.ToLower(strings.TrimSpace(siblingKey))
		keys := sortedMapKeys(typed)
		for _, k := range keys {
			childPath := k
			if path != "" {
				childPath = path + "." + k
			}
			childField := k
			if (k == "value" || k == "values") && lowerSiblingKey != "" {
				childField = lowerSiblingKey
			}
			ls.walkValue(typed[k], childField, childPath, curKind)
		}
	}
}

func sortedMapKeys(m map[string]any) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// GenerateLeakReport streams each existing NDJSON trace file in paths and lists every
// remaining unhashed string outside standard Kubernetes/Kueue prefixes and API enums.
func GenerateLeakReport(paths []string, pauseImage string) (*LeakReport, error) {
	scanner := newLeakScanner(pauseImage)
	rep := &LeakReport{}

	for _, p := range paths {
		if strings.TrimSpace(p) == "" {
			continue
		}
		f, err := os.Open(p)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return nil, fmt.Errorf("open %s for leak scan: %w", p, err)
		}
		rep.FilesScanned = append(rep.FilesScanned, p)
		base := filepath.Base(p)
		reader := bufio.NewReaderSize(f, 256*1024)
		lineNo := 0
		for {
			line, readErr := reader.ReadBytes('\n')
			if len(line) > 0 {
				lineNo++
				trimmed := strings.TrimSpace(string(line))
				if trimmed != "" {
					var doc map[string]any
					if err := json.Unmarshal([]byte(trimmed), &doc); err != nil {
						_ = f.Close()
						return nil, fmt.Errorf("parse %s line %d: %w", p, lineNo, err)
					}
					rep.EventsScanned++
					rootPrefix := base
					objKind := ""
					if payload, ok := doc["payload"].(map[string]any); ok {
						if k, ok := payload["kind"].(string); ok && k != "" {
							objKind = k
							rootPrefix = base + ":" + k
						}
					}
					scanner.walkValue(doc, "", rootPrefix, objKind)
				}
			}
			if readErr == io.EOF {
				break
			}
			if readErr != nil {
				_ = f.Close()
				return nil, fmt.Errorf("read %s: %w", p, readErr)
			}
		}
		_ = f.Close()
	}

	findings := make([]LeakFinding, 0, len(scanner.byKey))
	for _, acc := range scanner.byKey {
		findings = append(findings, acc.finding)
	}
	sort.Slice(findings, func(i, j int) bool {
		if findings[i].Count != findings[j].Count {
			return findings[i].Count > findings[j].Count
		}
		if findings[i].Category != findings[j].Category {
			return findings[i].Category < findings[j].Category
		}
		return findings[i].Value < findings[j].Value
	})
	rep.Findings = findings
	return rep, nil
}

// FormatLeakReport renders a human-readable summary of a post-scrape LeakReport.
func FormatLeakReport(rep *LeakReport) string {
	if rep == nil {
		return ""
	}
	var b strings.Builder
	b.WriteString("================================================================================\n")
	b.WriteString("Post-Scrape Anonymization Leak Report\n")
	b.WriteString("================================================================================\n")
	b.WriteString(fmt.Sprintf("Files Scanned  : %d (%s)\n", len(rep.FilesScanned), strings.Join(rep.FilesScanned, ", ")))
	b.WriteString(fmt.Sprintf("Events Scanned : %d\n", rep.EventsScanned))
	b.WriteString(fmt.Sprintf("Findings       : %d distinct unhashed string(s) outside standard Kubernetes/Kueue prefixes\n", len(rep.Findings)))
	if len(rep.Findings) == 0 {
		b.WriteString("Status         : CLEAN (zero unhashed non-standard strings detected)\n")
		b.WriteString("================================================================================\n")
		return b.String()
	}
	b.WriteString("\nRemaining Unhashed Strings (review before external sharing):\n")
	for _, f := range rep.Findings {
		b.WriteString(fmt.Sprintf("  - [%s] %q (count=%d", f.Category, f.Value, f.Count))
		if len(f.SamplePaths) > 0 {
			b.WriteString(", e.g. ")
			b.WriteString(strings.Join(f.SamplePaths, "; "))
		}
		b.WriteString(")\n")
	}
	b.WriteString("================================================================================\n")
	return b.String()
}
