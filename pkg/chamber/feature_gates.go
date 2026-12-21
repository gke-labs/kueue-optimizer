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
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// ErrStrictFeatureGateRejected is returned when --strict-feature-gates is enabled and a
// requested Kueue feature gate is unrecognized, deprecated, locked to a conflicting value,
// dependency-conflicting, or rejected at runtime by the chamber Kueue image.
var ErrStrictFeatureGateRejected = errors.New("strict feature gate check failed")

// SanitizeFeatureGatesResult provides structured details about sanitized feature gates,
// including which gates were stripped and which violations are fatal under --strict-feature-gates.
type SanitizeFeatureGatesResult struct {
	Cleaned          map[string]bool
	AutoEnabled      map[string]bool
	Warnings         []string
	Stripped         []string
	StrictViolations []string
}

// KnownKueueFeatureGates lists known Kueue feature gates (synced with sigs.k8s.io/kueue v0.21.1)
// used to strip unrecognized or graduated/removed gates scraped from older clusters.
var KnownKueueFeatureGates = map[string]bool{
	"AdmissionFairSharing":                                             true,
	"AdmissionFairSharingAnchorAtQuotaReservation":                     true,
	"AdmissionGatedBy":                                                 true,
	"AllowAddingPodTemplateTolerations":                                true,
	"AllowMutatingContainersWhenEffectiveRequestsDontChange":           true,
	"AnnotationKeysToCopy":                                             true,
	"AssignQueueLabelsForPods":                                         true,
	"CapacityBufferACC":                                                true,
	"ClassicalPreemptionCandidateOrderCache":                           true,
	"CleanupProvisioningRequestsOnEviction":                            true,
	"ConcurrentAdmission":                                              true,
	"ConfigurableInadmissibleWorkloadRequeuer":                         true,
	"ConfigurablePreemptionLimits":                                     true,
	"ConfigurablePreemptions":                                          true,
	"CustomMetricLabels":                                               true,
	"DQOLocalCapacityProvider":                                         true,
	"DQOMultiKueueCapacityProvider":                                    true,
	"DeclareWorkloadFailureOnUnretriablePodGroups":                     true,
	"DeferRayServiceFinalizationForRedisCleanup":                       true,
	"DeploymentJobUIDLabel":                                            true,
	"DisableStatefulSetWorkloadNameFallback":                           true,
	"DisableWaitForPodsReady":                                          true,
	"DisaggregatedSetIntegration":                                      true,
	"DynamicQuotaOrchestration":                                        true,
	"ElasticJobsViaWorkloadSlices":                                     true,
	"ElasticJobsViaWorkloadSlicesFlavorChangeFromZero":                 true,
	"ElasticJobsViaWorkloadSlicesForProvisioningRequests":              true,
	"ElasticJobsViaWorkloadSlicesForSparkApplication":                  true,
	"ElasticJobsViaWorkloadSlicesWithPartialReplicaScaleUp":            true,
	"ElasticJobsViaWorkloadSlicesWithTAS":                              true,
	"EnforceProvisioningPodTemplateContents":                           true,
	"FailureRecoveryPolicy":                                            true,
	"FairSharingPreemptWithinClusterQueueFallback":                     true,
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
	"JobsWatchWorkloadPriorityClasses":                                 true,
	"KubeRayEvictOnInconsistentTopologyRequest":                        true,
	"KubeRayServiceUsingTopLevelSuspend":                               true,
	"KueueDRADeviceFeasibility":                                        true,
	"KueueDRAExcludeDeviceClasses":                                     true,
	"KueueDRAIntegration":                                              true,
	"KueueDRAIntegrationConsumableCapacity":                            true,
	"KueueDRAIntegrationDeviceTaints":                                  true,
	"KueueDRAIntegrationExtendedResource":                              true,
	"KueueDRAIntegrationPartitionableDevices":                          true,
	"KueueDRAIntegrationPrioritizedList":                               true,
	"KueueDRARejectWorkloadsWhenDRADisabled":                           true,
	"LWSImmutableGroupSize":                                            true,
	"LeaderWorkerSetRejectGroupIdentityHash":                           true,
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
	"MultiKueueJobSuspendedWorkaroundDisabled":                         true,
	"MultiKueueKubeConfigPathValidation":                               true,
	"MultiKueueOrchestratedPreemption":                                 true,
	"MultiKueueRayInTreeAutoscaling":                                   true,
	"MultiKueueRemoteSpecSync":                                         true,
	"MultiKueueReuseClientConnectionConfigForWorkers":                  true,
	"PartialAdmission":                                                 true,
	"PartialPreemption":                                                true,
	"PodGroupSchedulingShapeOrdering":                                  true,
	"PodGroupValidateTotalCountAnnotation":                             true,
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
	"TASAncestorCapacityTieBreak":                                      true,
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
	"TASNodeReplacementDeferFailFastWhenUsefulInflightEvictions":       true,
	"TASPartialSlices":                                                 true,
	"TASProfileMixed":                                                  true,
	"TASRecomputeAssignmentWithinSchedulingCycle":                      true,
	"TASRejectFalseUnconstrainedTopology":                              true,
	"TASRejectInvalidPodIndexLabel":                                    true,
	"TASReplaceMultipleFailedNodes":                                    true,
	"TASReplaceNodeOnNodeTaints":                                       true,
	"TASReplaceNodeOnPodTermination":                                   true,
	"TASResidualPodAccounting":                                         true,
	"TASRespectNodeAffinityPreferred":                                  true,
	"TASTopologySpreading":                                             true,
	"TASValidateWorkloadSliceSize":                                     true,
	"TLSOptions":                                                       true,
	"TopologyAwareScheduling":                                          true,
	"UnadmittedWorkloadsExplicitStatus":                                true,
	"UnadmittedWorkloadsObservability":                                 true,
	"ValidateEffectiveRequestsOnPodTemplateUpdate":                     true,
	"ValidateRayAndSparkJobUpdates":                                    true,
	"VectorizedResourceRequests":                                       true,
	"VisibilityOnDemand":                                               true,
	"WaitForPodsReadyMaxNotReady":                                      true,
	"WaitForPodsReadyUnscheduledTimeout":                               true,
	"WorkloadIdentifierAnnotations":                                    true,
	"WorkloadLevelWaitForPodsReady":                                    true,
	"WorkloadPriorityClassDefaulting":                                  true,
	"WorkloadPriorityClassWatchesWorkloads":                            true,
	"WorkloadRequestUseMergePatch":                                     true,
	"WorkloadValidateResourcesAreNonNegative":                          true,
	"WorkloadValidateUniquePodSetUpdates":                              true,
	"WorkloadValidationForPodSetMetadata":                              true,
}

// LockedGAKueueFeatureGates lists GA feature gates locked to their defaults in Kueue.
var LockedGAKueueFeatureGates = map[string]bool{
	"AssignQueueLabelsForPods":         true,
	"MetricForWorkloadCreationLatency": true,
	"RemoveFinalizersWithStrictPatch":  true,
	"TASHandleOverlappingFlavors":      true,
	"TASProfileMixed":                  true,
	"TASValidateWorkloadSliceSize":     true,
	"TLSOptions":                       true,
	"ValidateRayAndSparkJobUpdates":    true,
}

// DeprecatedKueueFeatureGates lists deprecated sunset feature gates slated for removal.
// DisableWaitForPodsReady is intentionally omitted even though Kueue v0.21.0 marks it
// Deprecated, because ParseKueueConfigurationPayload and --no-wait-for-pods-ready emit
// DisableWaitForPodsReady=true to represent waitForPodsReady.enable=false.
var DeprecatedKueueFeatureGates = map[string]bool{
	"DeferRayServiceFinalizationForRedisCleanup": false,
}

// DefaultOffKueueFeatureGates lists default-off gates used to auto-satisfy parent dependencies.
// DisableWaitForPodsReady remains here because it is default-off and intentionally excluded
// from DeprecatedKueueFeatureGates above.
var DefaultOffKueueFeatureGates = map[string]bool{
	"CapacityBufferACC":                                                true,
	"ConcurrentAdmission":                                              true,
	"ConfigurablePreemptionLimits":                                     true,
	"ConfigurablePreemptions":                                          true,
	"DQOLocalCapacityProvider":                                         true,
	"DQOMultiKueueCapacityProvider":                                    true,
	"DisableWaitForPodsReady":                                          true,
	"DisaggregatedSetIntegration":                                      true,
	"DynamicQuotaOrchestration":                                        true,
	"ElasticJobsViaWorkloadSlicesFlavorChangeFromZero":                 true,
	"ElasticJobsViaWorkloadSlicesForProvisioningRequests":              true,
	"ElasticJobsViaWorkloadSlicesForSparkApplication":                  true,
	"ElasticJobsViaWorkloadSlicesWithPartialReplicaScaleUp":            true,
	"ElasticJobsViaWorkloadSlicesWithTAS":                              true,
	"FailureRecoveryPolicy":                                            true,
	"FairSharingRefill":                                                true,
	"FastQuotaReleaseInPodIntegration":                                 true,
	"KubeRayEvictOnInconsistentTopologyRequest":                        true,
	"KueueDRADeviceFeasibility":                                        true,
	"KueueDRAExcludeDeviceClasses":                                     true,
	"KueueDRAIntegrationDeviceTaints":                                  true,
	"MetricsAccessControl":                                             true,
	"MultiKueueBatchJobClearingTTLSecondsAfterFinishedOnWorkerCluster": true,
	"MultiKueueJobSuspendedWorkaroundDisabled":                         true,
	"MultiKueueRayInTreeAutoscaling":                                   true,
	"PartialPreemption":                                                true,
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
	"ValidateEffectiveRequestsOnPodTemplateUpdate":                     true,
	"WaitForPodsReadyMaxNotReady":                                      true,
	"WaitForPodsReadyUnscheduledTimeout":                               true,
	"WorkloadLevelWaitForPodsReady":                                    true,
	"WorkloadRequestUseMergePatch":                                     true,
}

// KueueFeatureGateDependencies maps child feature gates to their required parent gates.
var KueueFeatureGateDependencies = map[string][]string{
	"AdmissionFairSharingAnchorAtQuotaReservation":        {"AdmissionFairSharing"},
	"ConfigurablePreemptionLimits":                        {"ConfigurablePreemptions"},
	"DQOLocalCapacityProvider":                            {"DynamicQuotaOrchestration"},
	"DQOMultiKueueCapacityProvider":                       {"DynamicQuotaOrchestration", "MultiKueue"},
	"ElasticJobsViaWorkloadSlicesFlavorChangeFromZero":    {"ElasticJobsViaWorkloadSlices"},
	"ElasticJobsViaWorkloadSlicesForProvisioningRequests": {"ElasticJobsViaWorkloadSlices"},
	"ElasticJobsViaWorkloadSlicesForSparkApplication":     {"ElasticJobsViaWorkloadSlices", "SparkApplicationIntegration"},
	"ElasticJobsViaWorkloadSlicesWithTAS":                 {"ElasticJobsViaWorkloadSlices", "TopologyAwareScheduling"},
	"FairSharingPreemptWithinClusterQueueFallback":        {"FairSharingVerifyFinalTargets"},
	"FlavorFungibilityPreserveScanProgress":               {"FlavorFungibility"},
	"KueueDRADeviceFeasibility":                           {"KueueDRAIntegration", "TopologyAwareScheduling", "TASNodeFeasibilityForAllLevels"},
	"KueueDRAExcludeDeviceClasses":                        {"KueueDRAIntegration"},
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
	"TASLeaderPodSetFeasibility":                          {"TopologyAwareScheduling"},
	"TASMultiLayerTopology":                               {"TopologyAwareScheduling"},
	"TASNodeFeasibilityForAllLevels":                      {"TopologyAwareScheduling"},
	"TASPartialSlices":                                    {"TopologyAwareScheduling"},
	"TASRecomputeAssignmentWithinSchedulingCycle":         {"TopologyAwareScheduling"},
	"TASRejectFalseUnconstrainedTopology":                 {"TopologyAwareScheduling"},
	"TASReplaceMultipleFailedNodes":                       {"TopologyAwareScheduling", "TASFailedNodeReplacement"},
	"TASReplaceNodeOnNodeTaints":                          {"TopologyAwareScheduling"},
	"TASReplaceNodeOnPodTermination":                      {"TopologyAwareScheduling", "TASFailedNodeReplacement"},
	"TASResidualPodAccounting":                            {"TopologyAwareScheduling"},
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

// DiscoverKueueFeatureGatesFromSource parses `<kueueBuildDir>/pkg/features/kube_features.go`
// via go/parser + go/ast when building from a custom Kueue source checkout.
func DiscoverKueueFeatureGatesFromSource(kueueBuildDir string) (*DiscoveredFeatureGates, bool) {
	if strings.TrimSpace(kueueBuildDir) == "" {
		return nil, false
	}
	fgPath := filepath.Join(kueueBuildDir, "pkg", "features", "kube_features.go")
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, fgPath, nil, 0)
	if err != nil {
		return nil, false
	}

	consts := make(map[string]string)
	known := make(map[string]bool)
	locked := make(map[string]bool)
	deprecated := make(map[string]bool)
	defaultOff := make(map[string]bool)

	for _, decl := range file.Decls {
		gd, ok := decl.(*ast.GenDecl)
		if !ok || gd.Tok != token.CONST {
			continue
		}
		for _, spec := range gd.Specs {
			vs, ok := spec.(*ast.ValueSpec)
			if !ok || !isFeatureGateFeatureType(vs.Type) {
				continue
			}
			for i, name := range vs.Names {
				if i >= len(vs.Values) {
					continue
				}
				lit, ok := vs.Values[i].(*ast.BasicLit)
				if !ok || lit.Kind != token.STRING {
					continue
				}
				val, uErr := strconv.Unquote(lit.Value)
				if uErr != nil || val == "" {
					continue
				}
				consts[name.Name] = val
				known[val] = true
			}
		}
	}
	if len(consts) == 0 {
		return nil, false
	}

	for _, decl := range file.Decls {
		gd, ok := decl.(*ast.GenDecl)
		if !ok || gd.Tok != token.VAR {
			continue
		}
		for _, spec := range gd.Specs {
			vs, ok := spec.(*ast.ValueSpec)
			if !ok {
				continue
			}
			for i, name := range vs.Names {
				if name.Name != "defaultVersionedFeatureGates" || i >= len(vs.Values) {
					continue
				}
				cl, ok := vs.Values[i].(*ast.CompositeLit)
				if !ok {
					continue
				}
				for _, elt := range cl.Elts {
					kv, ok := elt.(*ast.KeyValueExpr)
					if !ok {
						continue
					}
					gname := resolveGateKey(kv.Key, consts)
					if gname == "" {
						continue
					}
					known[gname] = true
					specList, ok := kv.Value.(*ast.CompositeLit)
					if !ok || len(specList.Elts) == 0 {
						continue
					}
					lastSpec, ok := specList.Elts[len(specList.Elts)-1].(*ast.CompositeLit)
					if !ok {
						continue
					}
					defBool, preRel, lockToDef, hasSpec := parseVersionedFeatureSpec(lastSpec)
					if !hasSpec {
						continue
					}
					if lockToDef || preRel == "GA" {
						locked[gname] = defBool
					} else if preRel == "Deprecated" {
						deprecated[gname] = defBool
					} else if !defBool {
						defaultOff[gname] = true
					}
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

func isFeatureGateFeatureType(expr ast.Expr) bool {
	sel, ok := expr.(*ast.SelectorExpr)
	if !ok {
		return false
	}
	id, ok := sel.X.(*ast.Ident)
	return ok && id.Name == "featuregate" && sel.Sel.Name == "Feature"
}

func resolveGateKey(expr ast.Expr, consts map[string]string) string {
	switch k := expr.(type) {
	case *ast.Ident:
		if v, ok := consts[k.Name]; ok {
			return v
		}
		return k.Name
	case *ast.BasicLit:
		if k.Kind == token.STRING {
			if v, err := strconv.Unquote(k.Value); err == nil {
				return v
			}
		}
	}
	return ""
}

func parseVersionedFeatureSpec(spec *ast.CompositeLit) (defBool bool, preRel string, lockToDef bool, ok bool) {
	var hasDefault, hasPreRel bool
	for _, elt := range spec.Elts {
		kv, isKV := elt.(*ast.KeyValueExpr)
		if !isKV {
			continue
		}
		key, isIdent := kv.Key.(*ast.Ident)
		if !isIdent {
			continue
		}
		switch key.Name {
		case "Default":
			if val, isID := kv.Value.(*ast.Ident); isID {
				defBool = val.Name == "true"
				hasDefault = true
			}
		case "PreRelease":
			if sel, isSel := kv.Value.(*ast.SelectorExpr); isSel {
				preRel = sel.Sel.Name
				hasPreRel = true
			}
		case "LockToDefault":
			if val, isID := kv.Value.(*ast.Ident); isID {
				lockToDef = val.Name == "true"
			}
		}
	}
	return defBool, preRel, lockToDef, hasDefault && hasPreRel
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
	res := SanitizeKueueFeatureGatesDetailed(featureGates, kueueBuildDir, allowUnknown)
	return res.Cleaned, res.Warnings
}

// SanitizeKueueFeatureGatesDetailed returns sanitized feature gates along with warnings,
// concise stripped-gate summaries (for report headers), and strict-mode violation messages.
func SanitizeKueueFeatureGatesDetailed(
	featureGates map[string]bool,
	kueueBuildDir string,
	allowUnknown bool,
) SanitizeFeatureGatesResult {
	if len(featureGates) == 0 {
		return SanitizeFeatureGatesResult{Cleaned: map[string]bool{}}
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

	cleaned := make(map[string]bool)
	autoEnabled := make(map[string]bool)
	var warnings, stripped, strictViolations []string

	for _, rawK := range schema.SortedKeys(featureGates) {
		k := strings.TrimSpace(rawK)
		if k == "" {
			continue
		}
		v := featureGates[rawK]
		if lockedVal, isLocked := lockedGates[k]; isLocked {
			if v != lockedVal {
				msg := fmt.Sprintf("Dropping GA-locked Kueue featureGate '%s=%t' (locked to %t in Kueue)", k, v, lockedVal)
				warnings = append(warnings, msg)
				stripped = append(stripped, fmt.Sprintf("%s=%t (GA-locked to %t)", k, v, lockedVal))
				strictViolations = append(strictViolations, msg)
			} else {
				warnings = append(warnings, fmt.Sprintf(
					"Omitting graduated GA Kueue featureGate '%s=%t' (already locked to %t by default)", k, v, lockedVal,
				))
				stripped = append(stripped, fmt.Sprintf("%s=%t (graduated GA default)", k, v))
			}
			continue
		}
		if depVal, isDep := deprecatedGates[k]; isDep {
			msg := fmt.Sprintf("Dropping deprecated Kueue featureGate '%s=%t' (sunset default=%t) for forward compatibility", k, v, depVal)
			warnings = append(warnings, msg)
			stripped = append(stripped, fmt.Sprintf("%s=%t (deprecated)", k, v))
			strictViolations = append(strictViolations, msg)
			continue
		}
		if !allowUnknown && !knownGates[k] {
			msg := fmt.Sprintf("Dropping unrecognized or graduated Kueue featureGate '%s=%t' not supported by chamber Kueue", k, v)
			warnings = append(warnings, msg)
			stripped = append(stripped, fmt.Sprintf("%s=%t (unrecognized)", k, v))
			strictViolations = append(strictViolations, msg)
			continue
		}
		cleaned[k] = v
	}

	// Enforce transitive parent feature-gate dependencies.
	for _, gate := range schema.SortedKeys(cleaned) {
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
			msg := fmt.Sprintf("Dropping Kueue featureGate '%s=true' because parent dependency %s=false is disabled", gate, disabledAnc)
			warnings = append(warnings, msg)
			stripped = append(stripped, fmt.Sprintf("%s=true (parent %s=false)", gate, disabledAnc))
			strictViolations = append(strictViolations, msg)
			continue
		}
		for _, anc := range ancestors {
			if _, present := cleaned[anc]; !present && defaultOffGates[anc] && (allowUnknown || knownGates[anc]) {
				cleaned[anc] = true
				autoEnabled[anc] = true
			}
		}
	}

	return SanitizeFeatureGatesResult{
		Cleaned:          cleaned,
		AutoEnabled:      autoEnabled,
		Warnings:         warnings,
		Stripped:         stripped,
		StrictViolations: strictViolations,
	}
}

// KueueFeatureGateRequiredCRDs maps Kueue feature gates to the CRD metadata.name(s)
// required in the chamber for kueue-controller-manager to start with that gate enabled.
var KueueFeatureGateRequiredCRDs = map[string][]string{
	"CapacityBufferACC":             {"capacitybufferconfigs.kueue.x-k8s.io"},
	"ConfigurablePreemptions":       {"preemptionconfigs.kueue.x-k8s.io"},
	"ConfigurablePreemptionLimits":  {"preemptionlimits.kueue.x-k8s.io"},
	"DynamicQuotaOrchestration":     {"dynamicquotaorchestrators.kueue.x-k8s.io", "capacityproviders.kueue.x-k8s.io"},
	"DQOLocalCapacityProvider":      {"capacityproviders.kueue.x-k8s.io"},
	"DQOMultiKueueCapacityProvider": {"multikueuecapacityproviderconfigs.kueue.x-k8s.io"},
}

// DiscoverBundledCRDNames scans `<baseDst>/manifests` for CustomResourceDefinition YAML/JSON
// files and returns their metadata.name set. Returns nil if the directory is missing or contains no CRDs.
func DiscoverBundledCRDNames(baseDst string) map[string]bool {
	manifestsDir := filepath.Join(baseDst, "manifests")
	entries, err := os.ReadDir(manifestsDir)
	if err != nil {
		return nil
	}
	names := make(map[string]bool)
	recordDoc := func(obj map[string]any) {
		if obj == nil {
			return
		}
		doc := &unstructured.Unstructured{Object: obj}
		if doc.GetKind() == "CustomResourceDefinition" && doc.GetName() != "" {
			names[doc.GetName()] = true
		} else if doc.GetKind() == "List" {
			for _, it := range schema.SliceOfMaps(obj["items"]) {
				itDoc := &unstructured.Unstructured{Object: it}
				if itDoc.GetKind() == "CustomResourceDefinition" && itDoc.GetName() != "" {
					names[itDoc.GetName()] = true
				}
			}
		}
	}
	for _, ent := range entries {
		if ent.IsDir() {
			continue
		}
		ext := strings.ToLower(filepath.Ext(ent.Name()))
		if ext != ".yaml" && ext != ".yml" && ext != ".json" {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(manifestsDir, ent.Name()))
		if err != nil {
			continue
		}
		if ext == ".json" {
			var obj map[string]any
			if err := json.Unmarshal(raw, &obj); err == nil {
				recordDoc(obj)
			}
			continue
		}
		docs, err := schema.ParseYAMLUnstructured(string(raw))
		if err != nil {
			continue
		}
		for _, doc := range docs {
			if doc != nil {
				recordDoc(doc.Object)
			}
		}
	}
	if len(names) == 0 {
		return nil
	}
	return names
}

// FilterFeatureGatesByAvailableCRDs explicitly disables any enabled feature gate whose own
// or transitive ancestor required CRD(s) are absent from availableCRDs.
func FilterFeatureGatesByAvailableCRDs(featureGates map[string]bool, availableCRDs map[string]bool) (map[string]bool, []string) {
	cleaned, warnings, _ := FilterFeatureGatesByAvailableCRDsDetailed(featureGates, availableCRDs)
	return cleaned, warnings
}

// FilterFeatureGatesByAvailableCRDsDetailed behaves like FilterFeatureGatesByAvailableCRDs
// and also returns concise stripped-gate summaries for report headers and strict checks.
func FilterFeatureGatesByAvailableCRDsDetailed(featureGates map[string]bool, availableCRDs map[string]bool) (map[string]bool, []string, []string) {
	return filterFeatureGatesByAvailableCRDs(featureGates, availableCRDs, nil)
}

func filterFeatureGatesByAvailableCRDs(featureGates, availableCRDs, autoEnabled map[string]bool) (map[string]bool, []string, []string) {
	if len(featureGates) == 0 || len(availableCRDs) == 0 {
		return maps.Clone(featureGates), nil, nil
	}
	cleaned := maps.Clone(featureGates)
	var warnings, stripped []string
	// Pass 1: disable explicit enabled gates whose own or ancestor required CRDs are missing.
	for _, gate := range schema.SortedKeys(featureGates) {
		if !featureGates[gate] || autoEnabled[gate] {
			continue
		}
		gatesToCheck := append([]string{gate}, allFeatureGateAncestors(gate)...)
		var missing []string
		seenMissing := make(map[string]bool)
		for _, g := range gatesToCheck {
			for _, crdName := range KueueFeatureGateRequiredCRDs[g] {
				if !availableCRDs[crdName] && !seenMissing[crdName] {
					seenMissing[crdName] = true
					missing = append(missing, crdName)
				}
			}
		}
		if len(missing) > 0 {
			slices.Sort(missing)
			cleaned[gate] = false
			warnings = append(warnings, fmt.Sprintf(
				"Disabling Kueue featureGate '%s=false' because required CRD(s) are not bundled: %s",
				gate, strings.Join(missing, ", "),
			))
			stripped = append(stripped, fmt.Sprintf("%s=false (missing CRD: %s)", gate, strings.Join(missing, ", ")))
		}
	}
	// Pass 2: drop auto-enabled ancestors that no longer have any enabled explicit descendant.
	if len(autoEnabled) > 0 {
		neededAncestors := make(map[string]bool)
		for g, enabled := range cleaned {
			if !enabled || autoEnabled[g] {
				continue
			}
			for _, anc := range allFeatureGateAncestors(g) {
				neededAncestors[anc] = true
			}
		}
		for _, anc := range schema.SortedKeys(autoEnabled) {
			if !neededAncestors[anc] {
				delete(cleaned, anc)
			}
		}
	}
	return cleaned, warnings, stripped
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
