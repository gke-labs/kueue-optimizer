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
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
)

// KnownKueueFeatureGates lists known Kueue feature gates (v0.19 - v0.21+) used to strip
// unrecognized or graduated/removed gates scraped from older clusters.
var KnownKueueFeatureGates = map[string]bool{
	"AdmissionFairSharing":                                             true,
	"AdmissionFairSharingAnchorAtQuotaReservation":                     true,
	"AdmissionGatedBy":                                                 true,
	"AssignQueueLabelsForPods":                                         true,
	"ClassicalPreemptionCandidateOrderCache":                           true,
	"CleanupProvisioningRequestsOnEviction":                            true,
	"ConcurrentAdmission":                                              true,
	"ConfigurablePreemptions":                                          true,
	"CustomMetricLabels":                                               true,
	"DeferRayServiceFinalizationForRedisCleanup":                       true,
	"DeploymentJobUIDLabel":                                            true,
	"DisableWaitForPodsReady":                                          true,
	"DynamicQuotaOrchestration":                                        true,
	"ElasticJobsViaWorkloadSlices":                                     true,
	"ElasticJobsViaWorkloadSlicesFlavorChangeFromZero":                 true,
	"ElasticJobsViaWorkloadSlicesForProvisioningRequests":              true,
	"ElasticJobsViaWorkloadSlicesWithPartialReplicaScaleUp":            true,
	"ElasticJobsViaWorkloadSlicesWithTAS":                              true,
	"EnforceProvisioningPodTemplateContents":                           true,
	"FailureRecoveryPolicy":                                            true,
	"FairSharingPreemptWithinNominal":                                  true,
	"FairSharingPrioritizeNonBorrowing":                                true,
	"FairSharingReevaluatePreemptionCandidates":                        true,
	"FairSharingRefill":                                                true,
	"FairSharingVerifyFinalTargets":                                    true,
	"FastQuotaReleaseInPodIntegration":                                 true,
	"FinalizeTerminatingPodGroups":                                     true,
	"FinishOrphanedWorkloads":                                          true,
	"FlavorFungibility":                                                true,
	"FlavorFungibilityPreserveScanProgress":                            true,
	"HighMaxParallelismWithinReconcile":                                true,
	"KubeRayEvictOnInconsistentTopologyRequest":                        true,
	"KubeRayServiceUsingTopLevelSuspend":                               true,
	"KueueDRADeviceFeasibility":                                        true,
	"KueueDRAIntegration":                                              true,
	"KueueDRAIntegrationConsumableCapacity":                            true,
	"KueueDRAIntegrationDeviceTaints":                                  true,
	"KueueDRAIntegrationExtendedResource":                              true,
	"KueueDRAIntegrationPartitionableDevices":                          true,
	"KueueDRAIntegrationPrioritizedList":                               true,
	"KueueDRARejectWorkloadsWhenDRADisabled":                           true,
	"LWSImmutableGroupSize":                                            true,
	"LocalQueueMetrics":                                                true,
	"MetricForWorkloadCreationLatency":                                 true,
	"MetricsAccessControl":                                             true,
	"MetricsForCohorts":                                                true,
	"MultiKueue":                                                       true,
	"MultiKueueAdaptersForCustomJobs":                                  true,
	"MultiKueueBatchJobClearingTTLSecondsAfterFinishedOnWorkerCluster": true,
	"MultiKueueClusterProfile":                                         true,
	"MultiKueueIncrementalDispatcherConfig":                            true,
	"MultiKueueIncrementalDispatcherRespectConfigOrder":                true,
	"MultiKueueKubeConfigPathValidation":                               true,
	"MultiKueueManagerQuotaAutomation":                                 true,
	"MultiKueueOrchestratedPreemption":                                 true,
	"MultiKueueRayInTreeAutoscaling":                                   true,
	"MultiKueueRemoteSpecSync":                                         true,
	"MultiKueueReuseClientConnectionConfigForWorkers":                  true,
	"PartialAdmission":                                                 true,
	"PodGroupSchedulingShapeOrdering":                                  true,
	"PodIntegrationCountSucceededPodsAsReady":                          true,
	"PodIntegrationValidateGroupOwner":                                 true,
	"PodIntegrationVerifyRoleRequests":                                 true,
	"PrioritizePreemptorWorkloads":                                     true,
	"PriorityBoost":                                                    true,
	"PrioritySortingWithinCohort":                                      true,
	"QuotaCheckStrategy":                                               true,
	"RayClusterHeadPodReady":                                           true,
	"RayServiceValidateUpgradeStrategy":                                true,
	"ReclaimablePods":                                                  true,
	"RecomputeAssignmentUponPreemptionTargetsOverlap":                  true,
	"RejectUpdatesToCQWithInvalidOnFlavors":                            true,
	"RemoveFinalizersWithStrictPatch":                                  true,
	"ReservedResourceNameValidation":                                   true,
	"SchedulerLibraryDeepIntegration":                                  true,
	"SchedulerLibraryIntegration":                                      true,
	"SchedulingEquivalenceHashing":                                     true,
	"SchedulingEquivalenceHashingIgnorePodSetName":                     true,
	"ShortWorkloadNames":                                               true,
	"SkipAncestorCheckForDeletedWorkloads":                             true,
	"SkipChildJobSuspension":                                           true,
	"SkipReassignmentForPodOwnedWorkloads":                             true,
	"SparkApplicationIntegration":                                      true,
	"TASAssignmentsEncodingByHostnamePrefix":                           true,
	"TASBalancedPlacement":                                             true,
	"TASCacheNodeMatchResults":                                         true,
	"TASCacheTopologyTree":                                             true,
	"TASCachingRemainingResources":                                     true,
	"TASFailedNodeReplacement":                                         true,
	"TASFailedNodeReplacementFailFast":                                 true,
	"TASGroupedPodSetSlicing":                                          true,
	"TASHandleOverlappingFlavors":                                      true,
	"TASLeaderPodSetFeasibility":                                       true,
	"TASMultiLayerTopology":                                            true,
	"TASNodeFeasibilityForAllLevels":                                   true,
	"TASPartialSlices":                                                 true,
	"TASProfileMixed":                                                  true,
	"TASRecomputeAssignmentWithinSchedulingCycle":                      true,
	"TASRejectFalseUnconstrainedTopology":                              true,
	"TASReplaceMultipleFailedNodes":                                    true,
	"TASReplaceNodeDueToNotReadyOverFixedTime":                         true,
	"TASReplaceNodeOnNodeTaints":                                       true,
	"TASReplaceNodeOnPodTermination":                                   true,
	"TASRespectNodeAffinityPreferred":                                  true,
	"TASTopologySpreading":                                             true,
	"TASValidateWorkloadSliceSize":                                     true,
	"TLSOptions":                                                       true,
	"TopologyAwareScheduling":                                          true,
	"UnadmittedWorkloadsExplicitStatus":                                true,
	"UnadmittedWorkloadsObservability":                                 true,
	"ValidateRayAndSparkJobUpdates":                                    true,
	"VectorizedResourceRequests":                                       true,
	"VisibilityOnDemand":                                               true,
	"WaitForPodsReadyMaxNotReady":                                      true,
	"WaitForPodsReadyUnscheduledTimeout":                               true,
	"WorkloadIdentifierAnnotations":                                    true,
	"WorkloadLevelWaitForPodsReady":                                    true,
	"WorkloadPriorityClassDefaulting":                                  true,
	"WorkloadRequestUseMergePatch":                                     true,
	"WorkloadValidateResourcesAreNonNegative":                          true,
	"WorkloadValidationForPodSetMetadata":                              true,
}

// LockedGAKueueFeatureGates lists GA feature gates locked to their defaults in Kueue.
var LockedGAKueueFeatureGates = map[string]bool{
	"MetricForWorkloadCreationLatency": true,
	"TASValidateWorkloadSliceSize":     true,
	"TLSOptions":                       true,
	"ValidateRayAndSparkJobUpdates":    true,
}

// DeprecatedKueueFeatureGates lists deprecated sunset feature gates slated for removal.
var DeprecatedKueueFeatureGates = map[string]bool{
	"DeferRayServiceFinalizationForRedisCleanup": false,
	"TASReplaceNodeDueToNotReadyOverFixedTime":   false,
}

// DefaultOffKueueFeatureGates lists Alpha default-off gates used to auto-satisfy parent dependencies.
var DefaultOffKueueFeatureGates = map[string]bool{
	"ConcurrentAdmission":                                              true,
	"ConfigurablePreemptions":                                          true,
	"CustomMetricLabels":                                               true,
	"DisableWaitForPodsReady":                                          true,
	"DynamicQuotaOrchestration":                                        true,
	"ElasticJobsViaWorkloadSlicesFlavorChangeFromZero":                 true,
	"ElasticJobsViaWorkloadSlicesForProvisioningRequests":              true,
	"ElasticJobsViaWorkloadSlicesWithPartialReplicaScaleUp":            true,
	"ElasticJobsViaWorkloadSlicesWithTAS":                              true,
	"FailureRecoveryPolicy":                                            true,
	"FairSharingRefill":                                                true,
	"FastQuotaReleaseInPodIntegration":                                 true,
	"KubeRayEvictOnInconsistentTopologyRequest":                        true,
	"KueueDRADeviceFeasibility":                                        true,
	"KueueDRAIntegrationDeviceTaints":                                  true,
	"KueueDRAIntegrationPrioritizedList":                               true,
	"MetricsAccessControl":                                             true,
	"MultiKueueBatchJobClearingTTLSecondsAfterFinishedOnWorkerCluster": true,
	"MultiKueueClusterProfile":                                         true,
	"MultiKueueManagerQuotaAutomation":                                 true,
	"MultiKueueRayInTreeAutoscaling":                                   true,
	"PrioritizePreemptorWorkloads":                                     true,
	"PriorityBoost":                                                    true,
	"SchedulerLibraryDeepIntegration":                                  true,
	"SchedulerLibraryIntegration":                                      true,
	"ShortWorkloadNames":                                               true,
	"SkipChildJobSuspension":                                           true,
	"SparkApplicationIntegration":                                      true,
	"TASBalancedPlacement":                                             true,
	"TASRejectFalseUnconstrainedTopology":                              true,
	"TASReplaceMultipleFailedNodes":                                    true,
	"TASRespectNodeAffinityPreferred":                                  true,
	"TASTopologySpreading":                                             true,
	"UnadmittedWorkloadsExplicitStatus":                                true,
	"WaitForPodsReadyMaxNotReady":                                      true,
	"WaitForPodsReadyUnscheduledTimeout":                               true,
	"WorkloadLevelWaitForPodsReady":                                    true,
	"WorkloadRequestUseMergePatch":                                     true,
}

// KueueFeatureGateDependencies maps child feature gates to their required parent gates.
var KueueFeatureGateDependencies = map[string][]string{
	"AdmissionFairSharingAnchorAtQuotaReservation":        {"AdmissionFairSharing"},
	"ElasticJobsViaWorkloadSlicesFlavorChangeFromZero":    {"ElasticJobsViaWorkloadSlices"},
	"ElasticJobsViaWorkloadSlicesForProvisioningRequests": {"ElasticJobsViaWorkloadSlices"},
	"ElasticJobsViaWorkloadSlicesWithTAS":                 {"ElasticJobsViaWorkloadSlices", "TopologyAwareScheduling"},
	"FlavorFungibilityPreserveScanProgress":               {"FlavorFungibility"},
	"KueueDRADeviceFeasibility":                           {"KueueDRAIntegration", "TopologyAwareScheduling", "TASNodeFeasibilityForAllLevels"},
	"KueueDRAIntegrationConsumableCapacity":               {"KueueDRAIntegration"},
	"KueueDRAIntegrationDeviceTaints":                     {"KueueDRADeviceFeasibility"},
	"KueueDRAIntegrationExtendedResource":                 {"KueueDRAIntegration"},
	"KueueDRAIntegrationPartitionableDevices":             {"KueueDRAIntegration"},
	"KueueDRAIntegrationPrioritizedList":                  {"KueueDRAIntegration"},
	"MultiKueueRayInTreeAutoscaling":                      {"MultiKueue", "ElasticJobsViaWorkloadSlices", "SkipChildJobSuspension"},
	"MultiKueueReuseClientConnectionConfigForWorkers":     {"MultiKueue"},
	"SchedulerLibraryDeepIntegration":                     {"SchedulerLibraryIntegration"},
	"SchedulerLibraryIntegration":                         {"TopologyAwareScheduling"},
	"SchedulingEquivalenceHashingIgnorePodSetName":        {"SchedulingEquivalenceHashing"},
	"TASBalancedPlacement":                                {"TopologyAwareScheduling"},
	"TASFailedNodeReplacement":                            {"TopologyAwareScheduling"},
	"TASFailedNodeReplacementFailFast":                    {"TopologyAwareScheduling", "TASFailedNodeReplacement"},
	"TASGroupedPodSetSlicing":                             {"TopologyAwareScheduling"},
	"TASHandleOverlappingFlavors":                         {"TopologyAwareScheduling"},
	"TASLeaderPodSetFeasibility":                          {"TopologyAwareScheduling"},
	"TASMultiLayerTopology":                               {"TopologyAwareScheduling"},
	"TASNodeFeasibilityForAllLevels":                      {"TopologyAwareScheduling"},
	"TASPartialSlices":                                    {"TopologyAwareScheduling"},
	"TASProfileMixed":                                     {"TopologyAwareScheduling"},
	"TASRecomputeAssignmentWithinSchedulingCycle":         {"TopologyAwareScheduling"},
	"TASRejectFalseUnconstrainedTopology":                 {"TopologyAwareScheduling"},
	"TASReplaceMultipleFailedNodes":                       {"TopologyAwareScheduling", "TASFailedNodeReplacement"},
	"TASReplaceNodeOnNodeTaints":                          {"TopologyAwareScheduling"},
	"TASReplaceNodeOnPodTermination":                      {"TopologyAwareScheduling", "TASFailedNodeReplacement"},
	"TASRespectNodeAffinityPreferred":                     {"TopologyAwareScheduling"},
	"TASTopologySpreading":                                {"TopologyAwareScheduling"},
	"UnadmittedWorkloadsExplicitStatus":                   {"UnadmittedWorkloadsObservability"},
}

// DiscoveredFeatureGates holds feature gate metadata parsed from a local Kueue source checkout.
type DiscoveredFeatureGates struct {
	Known      map[string]bool
	Locked     map[string]bool
	Deprecated map[string]bool
	DefaultOff map[string]bool
}

var (
	fgConstRe = regexp.MustCompile(`(?m)^\t(\w+)\s+featuregate\.Feature\s*=\s*"(\w+)"`)
	fgBlockRe = regexp.MustCompile(`(?ms)^\t(\w+):\s*\{(.*?)^\t\},`)
	fgSpecRe  = regexp.MustCompile(`Default:\s*(true|false),\s*PreRelease:\s*featuregate\.(\w+)(?:,\s*LockToDefault:\s*(true|false))?`)
)

// DiscoverKueueFeatureGatesFromSource inspects `<kueueBuildDir>/pkg/features/kube_features.go`
// when building from a custom Kueue source checkout.
func DiscoverKueueFeatureGatesFromSource(kueueBuildDir string) (*DiscoveredFeatureGates, bool) {
	if strings.TrimSpace(kueueBuildDir) == "" {
		return nil, false
	}
	fgPath := filepath.Join(kueueBuildDir, "pkg", "features", "kube_features.go")
	raw, err := os.ReadFile(fgPath)
	if err != nil {
		return nil, false
	}
	text := string(raw)
	constMatches := fgConstRe.FindAllStringSubmatch(text, -1)
	if len(constMatches) == 0 {
		return nil, false
	}

	consts := make(map[string]string, len(constMatches))
	known := make(map[string]bool, len(constMatches))
	for _, m := range constMatches {
		consts[m[1]] = m[2]
		known[m[2]] = true
	}

	locked := make(map[string]bool)
	deprecated := make(map[string]bool)
	defaultOff := make(map[string]bool)

	if _, after, found := strings.Cut(text, "var defaultVersionedFeatureGates ="); found {
		vblock, _, _ := strings.Cut(after, "\n}\n")
		for _, bm := range fgBlockRe.FindAllStringSubmatch(vblock, -1) {
			cname, body := bm[1], bm[2]
			gname, ok := consts[cname]
			if !ok {
				gname = cname
			}
			known[gname] = true
			specs := fgSpecRe.FindAllStringSubmatch(body, -1)
			if len(specs) > 0 {
				last := specs[len(specs)-1]
				defBool := last[1] == "true"
				preRel := last[2]
				lockToDef := last[3]
				if lockToDef == "true" || preRel == "GA" {
					locked[gname] = defBool
				} else if preRel == "Deprecated" {
					deprecated[gname] = defBool
				} else if !defBool {
					defaultOff[gname] = true
				}
			}
		}
	}

	return &DiscoveredFeatureGates{
		Known:      known,
		Locked:     locked,
		Deprecated: deprecated,
		DefaultOff: defaultOff,
	}, true
}

func allFeatureGateAncestors(gate string) []string {
	var seen []string
	seenSet := make(map[string]bool)
	queue := append([]string(nil), KueueFeatureGateDependencies[gate]...)
	for len(queue) > 0 {
		parent := queue[0]
		queue = queue[1:]
		if seenSet[parent] {
			continue
		}
		seenSet[parent] = true
		seen = append(seen, parent)
		queue = append(queue, KueueFeatureGateDependencies[parent]...)
	}
	return seen
}

// SanitizeKueueFeatureGates filters unrecognized/graduated, GA-locked, deprecated,
// and dependency-conflicting Kueue featureGates, and auto-enables missing default-off
// transitive ancestor dependencies.
func SanitizeKueueFeatureGates(
	featureGates map[string]bool,
	kueueBuildDir string,
	allowUnknown bool,
) (map[string]bool, []string) {
	if len(featureGates) == 0 {
		return map[string]bool{}, nil
	}

	knownGates := KnownKueueFeatureGates
	lockedGates := LockedGAKueueFeatureGates
	deprecatedGates := DeprecatedKueueFeatureGates
	defaultOffGates := DefaultOffKueueFeatureGates

	if disc, ok := DiscoverKueueFeatureGatesFromSource(kueueBuildDir); ok {
		knownGates = disc.Known
		lockedGates = disc.Locked
		deprecatedGates = disc.Deprecated
		defaultOffGates = disc.DefaultOff
	}

	keys := make([]string, 0, len(featureGates))
	for k := range featureGates {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	cleaned := make(map[string]bool)
	var warnings []string

	for _, rawK := range keys {
		k := strings.TrimSpace(rawK)
		if k == "" {
			continue
		}
		v := featureGates[rawK]
		if lockedVal, isLocked := lockedGates[k]; isLocked {
			if v != lockedVal {
				warnings = append(warnings, fmt.Sprintf(
					"Dropping GA-locked Kueue featureGate '%s=%t' (locked to %t in Kueue)", k, v, lockedVal,
				))
			} else {
				warnings = append(warnings, fmt.Sprintf(
					"Omitting graduated GA Kueue featureGate '%s=%t' (already locked to %t by default)", k, v, lockedVal,
				))
			}
			continue
		}
		if depVal, isDep := deprecatedGates[k]; isDep {
			warnings = append(warnings, fmt.Sprintf(
				"Dropping deprecated Kueue featureGate '%s=%t' (sunset default=%t) for forward compatibility", k, v, depVal,
			))
			continue
		}
		if !allowUnknown && !knownGates[k] {
			warnings = append(warnings, fmt.Sprintf(
				"Dropping unrecognized or graduated Kueue featureGate '%s=%t' not supported by chamber Kueue", k, v,
			))
			continue
		}
		cleaned[k] = v
	}

	// Enforce transitive parent feature-gate dependencies.
	cleanedKeys := make([]string, 0, len(cleaned))
	for k := range cleaned {
		cleanedKeys = append(cleanedKeys, k)
	}
	sort.Strings(cleanedKeys)

	for _, gate := range cleanedKeys {
		if !cleaned[gate] {
			continue
		}
		ancestors := allFeatureGateAncestors(gate)
		disabledAnc := ""
		for _, anc := range ancestors {
			if val, present := cleaned[anc]; present && !val {
				disabledAnc = anc
				break
			}
		}
		if disabledAnc != "" {
			delete(cleaned, gate)
			warnings = append(warnings, fmt.Sprintf(
				"Dropping Kueue featureGate '%s=true' because parent dependency %s=false is disabled", gate, disabledAnc,
			))
			continue
		}
		for _, anc := range ancestors {
			if _, present := cleaned[anc]; !present && defaultOffGates[anc] && (allowUnknown || knownGates[anc]) {
				cleaned[anc] = true
			}
		}
	}

	return cleaned, warnings
}

// ParseFeatureGatesArg parses comma-separated "GateA=true,GateB=false" overrides into map[string]bool.
func ParseFeatureGatesArg(raw string) (map[string]bool, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return map[string]bool{}, nil
	}
	out := make(map[string]bool)
	for _, item := range strings.Split(trimmed, ",") {
		tok := strings.TrimSpace(item)
		if tok == "" {
			continue
		}
		k, v, hasEq := strings.Cut(tok, "=")
		if !hasEq {
			return nil, fmt.Errorf("invalid --kueue-feature-gates entry %q: expected FeatureName=true|false", tok)
		}
		kClean := strings.TrimSpace(k)
		if kClean == "" {
			return nil, fmt.Errorf("invalid --kueue-feature-gates entry %q: empty feature gate name", tok)
		}
		switch strings.ToLower(strings.TrimSpace(v)) {
		case "true", "1", "yes":
			out[kClean] = true
		case "false", "0", "no":
			out[kClean] = false
		default:
			return nil, fmt.Errorf("invalid boolean in --kueue-feature-gates entry %q: expected true|false", tok)
		}
	}
	return out, nil
}
