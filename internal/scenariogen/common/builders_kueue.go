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

package common

import (
	"fmt"
	"strconv"
)

func resolveUIDSeed(seed, prefix, name string) string {
	if seed != "" {
		return seed
	}
	return prefix + ":" + name
}

// MakeNamespace builds a v1/Namespace manifest with deterministic UID and optional labels.
func MakeNamespace(name, uidSeed string, labels OrderedObj) OrderedObj {
	meta := Obj(
		K("name", name),
		K("uid", DetUID(resolveUIDSeed(uidSeed, "ns", name))),
	)
	if len(labels) > 0 {
		meta.Set("labels", labels.Clone())
	}
	return Obj(
		K("apiVersion", "v1"),
		K("kind", "Namespace"),
		K("metadata", meta),
	)
}

// MakeTopology builds a Kueue Topology manifest. When levels is empty, TopologyLevels is used.
func MakeTopology(name, uidSeed string, levels []string) OrderedObj {
	if len(levels) == 0 {
		levels = TopologyLevels
	}
	lvlObjs := make([]OrderedObj, len(levels))
	for i, lbl := range levels {
		lvlObjs[i] = Obj(K("nodeLabel", lbl))
	}
	return Obj(
		K("apiVersion", KueueAPIVersion),
		K("kind", "Topology"),
		K("metadata", Obj(
			K("name", name),
			K("uid", DetUID(resolveUIDSeed(uidSeed, "topo", name))),
		)),
		K("spec", Obj(
			K("levels", lvlObjs),
		)),
	)
}

// ResourceFlavorOptions configures MakeResourceFlavor.
type ResourceFlavorOptions struct {
	Name                 string
	UIDSeed              string
	NodeLabels           OrderedObj
	TopologyName         string
	TopologyBeforeLabels bool
	NodeTaints           []OrderedObj
	Tolerations          []OrderedObj
}

// MakeResourceFlavor builds a Kueue ResourceFlavor manifest preserving caller-requested spec key order.
func MakeResourceFlavor(opts ResourceFlavorOptions) OrderedObj {
	spec := Obj()
	if opts.TopologyBeforeLabels && opts.TopologyName != "" {
		spec.Set("topologyName", opts.TopologyName)
	}
	if opts.NodeLabels != nil {
		spec.Set("nodeLabels", opts.NodeLabels.Clone())
	}
	if !opts.TopologyBeforeLabels && opts.TopologyName != "" {
		spec.Set("topologyName", opts.TopologyName)
	}
	if len(opts.NodeTaints) > 0 {
		spec.Set("nodeTaints", opts.NodeTaints)
	}
	if len(opts.Tolerations) > 0 {
		spec.Set("tolerations", opts.Tolerations)
	}
	return Obj(
		K("apiVersion", KueueAPIVersion),
		K("kind", "ResourceFlavor"),
		K("metadata", Obj(
			K("name", opts.Name),
			K("uid", DetUID(resolveUIDSeed(opts.UIDSeed, "rf", opts.Name))),
		)),
		K("spec", spec),
	)
}

// MakeWorkloadPriorityClass builds a Kueue WorkloadPriorityClass manifest.
func MakeWorkloadPriorityClass(name, uidSeed string, value int) OrderedObj {
	return Obj(
		K("apiVersion", KueueAPIVersion),
		K("kind", "WorkloadPriorityClass"),
		K("metadata", Obj(
			K("name", name),
			K("uid", DetUID(resolveUIDSeed(uidSeed, "wpc", name))),
		)),
		K("value", value),
	)
}

// MakeResourceEntry builds a single ResourceQuota entry for a Kueue ResourceGroup flavor.
func MakeResourceEntry(name, nominal string, borrowingLimit, lendingLimit *string) OrderedObj {
	entry := Obj(
		K("name", name),
		K("nominalQuota", nominal),
	)
	if borrowingLimit != nil {
		entry.Set("borrowingLimit", *borrowingLimit)
	}
	if lendingLimit != nil {
		entry.Set("lendingLimit", *lendingLimit)
	}
	return entry
}

// MakeFlavorQuota builds a flavor quota entry containing cpu, memory, and optional google.com/tpu.
func MakeFlavorQuota(flavorName string, cpu, memGi int, tpu *int, tpuBorrow, tpuLend *string) OrderedObj {
	resources := []OrderedObj{
		MakeResourceEntry("cpu", strconv.Itoa(cpu), nil, nil),
		MakeResourceEntry("memory", fmt.Sprintf("%dGi", memGi), nil, nil),
	}
	if tpu != nil {
		resources = append(resources, MakeResourceEntry("google.com/tpu", strconv.Itoa(*tpu), tpuBorrow, tpuLend))
	}
	return Obj(
		K("name", flavorName),
		K("resources", resources),
	)
}

// MakeResourceGroup builds a Kueue ResourceGroup with the given coveredResources and flavor entries.
func MakeResourceGroup(covered []string, flavors ...OrderedObj) OrderedObj {
	return Obj(
		K("coveredResources", covered),
		K("flavors", flavors),
	)
}

// MakeStandardResourceGroup builds a single-flavor ResourceGroup covering cpu, memory,
// and (when tpu != nil) google.com/tpu.
func MakeStandardResourceGroup(flavorName string, cpu, memGi int, tpu *int, tpuBorrow, tpuLend *string) OrderedObj {
	covered := []string{"cpu", "memory"}
	if tpu != nil {
		covered = append(covered, "google.com/tpu")
	}
	return MakeResourceGroup(covered, MakeFlavorQuota(flavorName, cpu, memGi, tpu, tpuBorrow, tpuLend))
}

// CohortOptions configures MakeCohort.
type CohortOptions struct {
	Name                       string
	UIDSeed                    string
	ParentName                 string
	FairSharingWeight          any
	FairSharingBeforeResources bool
	ResourceGroups             []OrderedObj
}

// MakeCohort builds a Kueue Cohort manifest preserving spec key order.
func MakeCohort(opts CohortOptions) OrderedObj {
	spec := Obj()
	if opts.ParentName != "" {
		spec.Set("parentName", opts.ParentName)
	}
	if opts.FairSharingBeforeResources && opts.FairSharingWeight != nil {
		spec.Set("fairSharing", Obj(K("weight", opts.FairSharingWeight)))
	}
	if len(opts.ResourceGroups) > 0 {
		spec.Set("resourceGroups", opts.ResourceGroups)
	}
	if !opts.FairSharingBeforeResources && opts.FairSharingWeight != nil {
		spec.Set("fairSharing", Obj(K("weight", opts.FairSharingWeight)))
	}
	return Obj(
		K("apiVersion", KueueAPIVersion),
		K("kind", "Cohort"),
		K("metadata", Obj(
			K("name", opts.Name),
			K("uid", DetUID(resolveUIDSeed(opts.UIDSeed, "cohort", opts.Name))),
		)),
		K("spec", spec),
	)
}

// ClusterQueueSpecOrder controls field ordering inside ClusterQueue.spec for byte-exact JSON parity.
type ClusterQueueSpecOrder int

const (
	// CQOrderDefault emits namespaceSelector, queueingStrategy, preemption, resourceGroups,
	// then optional cohortName, fairSharing, admissionChecksStrategy, admissionScope.
	CQOrderDefault ClusterQueueSpecOrder = iota
	// CQOrderCohortBeforeResources emits cohortName between preemption and resourceGroups.
	CQOrderCohortBeforeResources
	// CQOrderAdmissionScopeBeforeResources emits admissionScope between preemption and resourceGroups.
	CQOrderAdmissionScopeBeforeResources
	// CQOrderCohortBeforePreemption emits cohortName and fairSharing between queueingStrategy and preemption.
	CQOrderCohortBeforePreemption
)

// ClusterQueueOptions configures MakeClusterQueue.
type ClusterQueueOptions struct {
	Name                       string
	UIDSeed                    string
	NamespaceSelector          OrderedObj
	QueueingStrategy           string
	WithinClusterQueue         string
	ReclaimWithinCohort        string
	BorrowPolicy               *string
	BorrowMaxPriorityThreshold *int
	CohortName                 string
	FairSharingWeight          string
	AdmissionChecks            []string
	AdmissionMode              string
	ResourceGroups             []OrderedObj
	SpecOrder                  ClusterQueueSpecOrder
}

// MakeClusterQueue builds a Kueue ClusterQueue manifest preserving exact spec key order.
func MakeClusterQueue(opts ClusterQueueOptions) OrderedObj {
	nsSel := opts.NamespaceSelector
	if nsSel == nil {
		nsSel = Obj()
	} else {
		nsSel = nsSel.Clone()
	}
	queueingStrategy := opts.QueueingStrategy
	if queueingStrategy == "" {
		queueingStrategy = "BestEffortFIFO"
	}
	withinCQ := opts.WithinClusterQueue
	if withinCQ == "" {
		withinCQ = "Never"
	}

	preemption := Obj(K("withinClusterQueue", withinCQ))
	if opts.ReclaimWithinCohort != "" {
		preemption.Set("reclaimWithinCohort", opts.ReclaimWithinCohort)
	}
	if opts.BorrowPolicy != nil {
		bwc := Obj(K("policy", *opts.BorrowPolicy))
		if opts.BorrowMaxPriorityThreshold != nil {
			bwc.Set("maxPriorityThreshold", *opts.BorrowMaxPriorityThreshold)
		}
		preemption.Set("borrowWithinCohort", bwc)
	}

	spec := Obj(
		K("namespaceSelector", nsSel),
		K("queueingStrategy", queueingStrategy),
	)
	if opts.SpecOrder == CQOrderCohortBeforePreemption {
		if opts.CohortName != "" {
			spec.Set("cohortName", opts.CohortName)
		}
		if opts.FairSharingWeight != "" {
			spec.Set("fairSharing", Obj(K("weight", opts.FairSharingWeight)))
		}
	}
	spec.Set("preemption", preemption)
	if opts.SpecOrder == CQOrderCohortBeforeResources && opts.CohortName != "" {
		spec.Set("cohortName", opts.CohortName)
	}
	if opts.SpecOrder == CQOrderAdmissionScopeBeforeResources && opts.AdmissionMode != "" {
		spec.Set("admissionScope", Obj(K("admissionMode", opts.AdmissionMode)))
	}
	spec.Set("resourceGroups", opts.ResourceGroups)
	if opts.SpecOrder == CQOrderDefault {
		if opts.CohortName != "" {
			spec.Set("cohortName", opts.CohortName)
		}
		if opts.FairSharingWeight != "" {
			spec.Set("fairSharing", Obj(K("weight", opts.FairSharingWeight)))
		}
		if len(opts.AdmissionChecks) > 0 {
			acs := make([]OrderedObj, len(opts.AdmissionChecks))
			for i, ac := range opts.AdmissionChecks {
				acs[i] = Obj(K("name", ac))
			}
			spec.Set("admissionChecksStrategy", Obj(K("admissionChecks", acs)))
		}
		if opts.AdmissionMode != "" {
			spec.Set("admissionScope", Obj(K("admissionMode", opts.AdmissionMode)))
		}
	}
	return Obj(
		K("apiVersion", KueueAPIVersion),
		K("kind", "ClusterQueue"),
		K("metadata", Obj(
			K("name", opts.Name),
			K("uid", DetUID(resolveUIDSeed(opts.UIDSeed, "cq", opts.Name))),
		)),
		K("spec", spec),
	)
}

// LocalQueueOptions configures MakeLocalQueue.
type LocalQueueOptions struct {
	Name              string
	Namespace         string
	UIDSeed           string
	ClusterQueue      string
	FairSharingWeight string
}

// MakeLocalQueue builds a Kueue LocalQueue manifest.
func MakeLocalQueue(opts LocalQueueOptions) OrderedObj {
	uidSeed := opts.UIDSeed
	if uidSeed == "" {
		uidSeed = fmt.Sprintf("lq:%s/%s", opts.Namespace, opts.Name)
	}
	spec := Obj(K("clusterQueue", opts.ClusterQueue))
	if opts.FairSharingWeight != "" {
		spec.Set("fairSharing", Obj(K("weight", opts.FairSharingWeight)))
	}
	return Obj(
		K("apiVersion", KueueAPIVersion),
		K("kind", "LocalQueue"),
		K("metadata", Obj(
			K("name", opts.Name),
			K("namespace", opts.Namespace),
			K("uid", DetUID(uidSeed)),
		)),
		K("spec", spec),
	)
}
