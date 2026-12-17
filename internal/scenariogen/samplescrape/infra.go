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

// Package samplescrape deterministically generates the synthetic 320-node
// TPU v7x benchmark scenario under testscenarios/sample-scrape/.
package samplescrape

import (
	"fmt"
	"strconv"
	"time"

	"github.com/gke-labs/kueue-optimizer/internal/scenariogen/common"
)

const (
	Seed          = 20261203
	WindowSeconds = 6 * 3600 // 21,600s (6 hours)

	NumCubes     = 20
	NodesPerCube = 16
	TotalNodes   = NumCubes * NodesPerCube // 320
	TPUsPerNode  = 4
	TotalTPUs    = TotalNodes * TPUsPerNode // 1,280
	CPUPerNode   = 224
	MemGiPerNode = 960
	PodsPerNode  = 110

	PodCPURequest   = 220
	PodMemGiRequest = 900

	TotalWorkloads    = 4000
	MinDurationSec    = 300                             // 5 min
	MaxDurationSec    = 7200                            // 2 hours
	TargetNodeSeconds = 2 * TotalNodes * WindowSeconds  // 13,824,000 (200.00%)
	TargetTPUSeconds  = TargetNodeSeconds * TPUsPerNode // 55,296,000

	TopologyName   = "tpu-v7x-topology"
	FlavorName     = "tpu-v7x-flavor"
	RootCohort     = "cohort-root"
	LocalQueueName = "lq-default"
)

// BaseTime is the UTC t0 anchor for testscenarios/sample-scrape.
var BaseTime = time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC)

// BlockCubeCounts partitions the 20 cubes into 3 blocks: 8 + 8 + 4 = 20 cubes (320 nodes).
var BlockCubeCounts = [3]int{8, 8, 4}

// PriorityClassDef pairs a WorkloadPriorityClass name with its integer value.
type PriorityClassDef struct {
	Name  string
	Value int
}

// PriorityClasses lists the 4 WorkloadPriorityClass tiers in canonical order.
var PriorityClasses = []PriorityClassDef{
	{Name: "low", Value: 100},
	{Name: "medium", Value: 500},
	{Name: "high", Value: 1000},
	{Name: "herojob", Value: 2000},
}

// PriorityValue maps priority class name to integer priority value.
var PriorityValue = map[string]int{
	"low":     100,
	"medium":  500,
	"high":    1000,
	"herojob": 2000,
}

// SliceTopologyByNodes maps node count to GKE TPU slice topology string.
var SliceTopologyByNodes = map[int]string{
	1:   "2x2x1",
	2:   "2x2x2",
	4:   "2x2x4",
	8:   "2x4x4",
	16:  "4x4x4",
	32:  "4x4x8",
	64:  "4x8x8",
	128: "8x8x8",
}

// SingleSliceLevelByNodes maps single-cube/subslice node count to TAS partition label.
var SingleSliceLevelByNodes = map[int]string{
	1:  "cloud.google.com/gke-tpu-partition-2x2x1-id",
	2:  "cloud.google.com/gke-tpu-partition-2x2x2-id",
	4:  "cloud.google.com/gke-tpu-partition-2x2x4-id",
	8:  "cloud.google.com/gke-tpu-partition-2x4x4-id",
	16: "cloud.google.com/gke-tpu-partition-4x4x4-id",
}

// QueueDef defines one ClusterQueue/Namespace pair under a child Cohort.
type QueueDef struct {
	Name          string
	Namespace     string
	Cohort        string
	NominalNodes  int
	TrafficWeight float64
	HeroWeight    float64
}

// QueueDefs lists the 20 ClusterQueues grouped under 3 child cohorts (7 + 7 + 6 = 20).
var QueueDefs = []QueueDef{
	// cohort-alpha: 7 CQs, 128 nominal nodes (512 TPUs)
	{Name: "cq-alpha-01", Namespace: "ns-alpha-01", Cohort: "cohort-alpha", NominalNodes: 32, TrafficWeight: 14.0, HeroWeight: 10.0},
	{Name: "cq-alpha-02", Namespace: "ns-alpha-02", Cohort: "cohort-alpha", NominalNodes: 24, TrafficWeight: 11.0, HeroWeight: 8.0},
	{Name: "cq-alpha-03", Namespace: "ns-alpha-03", Cohort: "cohort-alpha", NominalNodes: 16, TrafficWeight: 9.0, HeroWeight: 6.0},
	{Name: "cq-alpha-04", Namespace: "ns-alpha-04", Cohort: "cohort-alpha", NominalNodes: 16, TrafficWeight: 7.0},
	{Name: "cq-alpha-05", Namespace: "ns-alpha-05", Cohort: "cohort-alpha", NominalNodes: 16, TrafficWeight: 6.0},
	{Name: "cq-alpha-06", Namespace: "ns-alpha-06", Cohort: "cohort-alpha", NominalNodes: 12, TrafficWeight: 4.0},
	{Name: "cq-alpha-07", Namespace: "ns-alpha-07", Cohort: "cohort-alpha", NominalNodes: 12, TrafficWeight: 3.0},
	// cohort-beta: 7 CQs, 112 nominal nodes (448 TPUs)
	{Name: "cq-beta-01", Namespace: "ns-beta-01", Cohort: "cohort-beta", NominalNodes: 24, TrafficWeight: 8.5, HeroWeight: 6.0},
	{Name: "cq-beta-02", Namespace: "ns-beta-02", Cohort: "cohort-beta", NominalNodes: 20, TrafficWeight: 7.0, HeroWeight: 4.0},
	{Name: "cq-beta-03", Namespace: "ns-beta-03", Cohort: "cohort-beta", NominalNodes: 16, TrafficWeight: 5.5},
	{Name: "cq-beta-04", Namespace: "ns-beta-04", Cohort: "cohort-beta", NominalNodes: 16, TrafficWeight: 4.5},
	{Name: "cq-beta-05", Namespace: "ns-beta-05", Cohort: "cohort-beta", NominalNodes: 16, TrafficWeight: 3.5},
	{Name: "cq-beta-06", Namespace: "ns-beta-06", Cohort: "cohort-beta", NominalNodes: 12, TrafficWeight: 2.0},
	{Name: "cq-beta-07", Namespace: "ns-beta-07", Cohort: "cohort-beta", NominalNodes: 8, TrafficWeight: 1.0},
	// cohort-gamma: 6 CQs, 80 nominal nodes (320 TPUs)
	{Name: "cq-gamma-01", Namespace: "ns-gamma-01", Cohort: "cohort-gamma", NominalNodes: 20, TrafficWeight: 4.5, HeroWeight: 2.0},
	{Name: "cq-gamma-02", Namespace: "ns-gamma-02", Cohort: "cohort-gamma", NominalNodes: 16, TrafficWeight: 3.5},
	{Name: "cq-gamma-03", Namespace: "ns-gamma-03", Cohort: "cohort-gamma", NominalNodes: 16, TrafficWeight: 2.5},
	{Name: "cq-gamma-04", Namespace: "ns-gamma-04", Cohort: "cohort-gamma", NominalNodes: 12, TrafficWeight: 1.5},
	{Name: "cq-gamma-05", Namespace: "ns-gamma-05", Cohort: "cohort-gamma", NominalNodes: 8, TrafficWeight: 1.0},
	{Name: "cq-gamma-06", Namespace: "ns-gamma-06", Cohort: "cohort-gamma", NominalNodes: 8, TrafficWeight: 1.0},
}

// FmtTS formats BaseTime + max(0, offsetSec) as RFC3339 UTC.
func FmtTS(offsetSec float64) string {
	return common.FmtTS(BaseTime, offsetSec)
}

// FmtDuration formats an integer duration in seconds with an "s" suffix.
func FmtDuration(seconds int) string {
	return fmt.Sprintf("%ds", seconds)
}

func infraNew(payload common.OrderedObj, offsetSec float64) common.OrderedObj {
	return common.MakeInfraEvent(FmtTS(offsetSec), "New", payload)
}

var tpuHealthLabels = common.Obj(
	common.K("cloud.google.com/gke-tpu-node-health", "HEALTHY"),
	common.K("cloud.google.com/gke-tpu-partition-4x4x4-state", "HEALTHY"),
	common.K("cloud.google.com/gke-tpu-partition-2x4x4-state", "HEALTHY"),
	common.K("cloud.google.com/gke-tpu-partition-2x2x4-state", "HEALTHY"),
	common.K("cloud.google.com/gke-tpu-partition-2x2x2-state", "HEALTHY"),
	common.K("cloud.google.com/gke-tpu-partition-2x2x1-state", "HEALTHY"),
	common.K("cloud.google.com/gke-tpu-slice-health", "HEALTHY"),
	common.K("cloud.google.com/gke-tpu-ici-health", "HEALTHY"),
)

// BuildNodes constructs all 320 TPU v7x KWOK Node infra events.
func BuildNodes() []common.OrderedObj {
	events := make([]common.OrderedObj, 0, TotalNodes)
	nodeIdx := 0
	cubeIdx := 0
	for blockIdx, cubesInBlock := range BlockCubeCounts {
		blockID := fmt.Sprintf("block-%02d", blockIdx)
		for range cubesInBlock {
			cubeID := fmt.Sprintf("b%02d-c%02d", blockIdx, cubeIdx)
			poolName := fmt.Sprintf("tpu-v7x-pool-%02d", cubeIdx)
			for localIdx := range NodesPerCube {
				nodeName := fmt.Sprintf("tpu-node-%03d", nodeIdx)
				labels := common.KWOKBaseNodeLabels(nodeName)
				labels.Merge(common.Obj(
					common.K("cloud.google.com/gce-machine-type", "tpu7x-standard-4t"),
					common.K("cloud.google.com/gke-tpu-accelerator", "tpu7x"),
					common.K("cloud.google.com/gke-nodepool", poolName),
				))
				labels.Merge(common.TASTopologyLabels(blockID, cubeID, localIdx/8, localIdx/4, localIdx/2, localIdx))
				labels.Merge(tpuHealthLabels)
				nodeObj := common.MakeKWOKNode(common.KWOKNodeOptions{
					Name:         nodeName,
					UID:          common.DetUID(fmt.Sprintf("sample-scrape:node:%s", nodeName)),
					Labels:       labels,
					CPU:          CPUPerNode,
					MemGi:        MemGiPerNode,
					Pods:         PodsPerNode,
					AccelCount:   common.IntPtr(TPUsPerNode),
					IncludePhase: true,
				})
				events = append(events, infraNew(nodeObj, 0.0))
				nodeIdx++
			}
			cubeIdx++
		}
	}
	return events
}

func makeFlavorResources(nominalNodes int, lendingNodes, borrowingNodes *int) []common.OrderedObj {
	var cpuLend, cpuBorrow *string
	var memLend, memBorrow *string
	var tpuLend, tpuBorrow *string
	if lendingNodes != nil {
		cpuLend = common.StrPtr(strconv.Itoa(*lendingNodes * CPUPerNode))
		memLend = common.StrPtr(fmt.Sprintf("%dGi", *lendingNodes*MemGiPerNode))
		tpuLend = common.StrPtr(strconv.Itoa(*lendingNodes * TPUsPerNode))
	}
	if borrowingNodes != nil {
		cpuBorrow = common.StrPtr(strconv.Itoa(*borrowingNodes * CPUPerNode))
		memBorrow = common.StrPtr(fmt.Sprintf("%dGi", *borrowingNodes*MemGiPerNode))
		tpuBorrow = common.StrPtr(strconv.Itoa(*borrowingNodes * TPUsPerNode))
	}
	return []common.OrderedObj{
		common.MakeResourceEntry("cpu", strconv.Itoa(nominalNodes*CPUPerNode), cpuBorrow, cpuLend),
		common.MakeResourceEntry("memory", fmt.Sprintf("%dGi", nominalNodes*MemGiPerNode), memBorrow, memLend),
		common.MakeResourceEntry("google.com/tpu", strconv.Itoa(nominalNodes*TPUsPerNode), tpuBorrow, tpuLend),
	}
}

func makeSampleResourceGroup(nominalNodes int, lendingNodes, borrowingNodes *int) []common.OrderedObj {
	return []common.OrderedObj{
		common.MakeResourceGroup(
			[]string{"cpu", "memory", "google.com/tpu"},
			common.Obj(
				common.K("name", FlavorName),
				common.K("resources", makeFlavorResources(nominalNodes, lendingNodes, borrowingNodes)),
			),
		),
	}
}

// BuildInfra constructs the full infra.json event stream for sample-scrape.
func BuildInfra() []common.OrderedObj {
	events := make([]common.OrderedObj, 0, 1+TotalNodes+len(QueueDefs)*3+10)

	// Explicit Kueue controller Configuration enabling Preemption-Based Fair Sharing.
	events = append(events, infraNew(common.MakeKueueConfiguration(common.KueueConfigOptions{
		FairSharingStrategies: []string{
			"LessThanOrEqualToFinalShare",
			"LessThanInitialShare",
		},
	}), 0.0))

	// 320 TPU v7x nodes
	events = append(events, BuildNodes()...)

	// 20 namespaces (1 per ClusterQueue)
	for _, q := range QueueDefs {
		events = append(events, infraNew(common.MakeNamespace(
			q.Namespace,
			fmt.Sprintf("sample-scrape:ns:%s", q.Namespace),
			common.Obj(
				common.K("kubernetes.io/metadata.name", q.Namespace),
				common.K("kueue-optimizer.gke.io/cohort-group", q.Cohort),
			),
		), 0.0))
	}

	// 7-level TAS Topology and ResourceFlavor
	events = append(events,
		infraNew(common.MakeTopology(TopologyName, fmt.Sprintf("sample-scrape:topo:%s", TopologyName), nil), 0.0),
		infraNew(common.MakeResourceFlavor(common.ResourceFlavorOptions{
			Name:    FlavorName,
			UIDSeed: fmt.Sprintf("sample-scrape:rf:%s", FlavorName),
			NodeLabels: common.Obj(
				common.K("cloud.google.com/gke-tpu-accelerator", "tpu7x"),
				common.K("type", "kwok"),
			),
			TopologyName: TopologyName,
		}), 0.0),
	)

	// 4 WorkloadPriorityClasses
	for _, pc := range PriorityClasses {
		events = append(events, infraNew(common.MakeWorkloadPriorityClass(
			pc.Name, fmt.Sprintf("sample-scrape:wpc:%s", pc.Name), pc.Value,
		), 0.0))
	}

	// Root cohort + 3 child cohorts
	zeroRG := makeSampleResourceGroup(0, nil, nil)
	events = append(events, infraNew(common.MakeCohort(common.CohortOptions{
		Name:                       RootCohort,
		UIDSeed:                    fmt.Sprintf("sample-scrape:cohort:%s", RootCohort),
		FairSharingWeight:          1,
		FairSharingBeforeResources: true,
		ResourceGroups:             zeroRG,
	}), 0.0))

	cohortWeights := map[string]string{
		"cohort-alpha": "0.5",
		"cohort-beta":  "1",
		"cohort-gamma": "4",
	}
	for _, childCohort := range []string{"cohort-alpha", "cohort-beta", "cohort-gamma"} {
		events = append(events, infraNew(common.MakeCohort(common.CohortOptions{
			Name:                       childCohort,
			UIDSeed:                    fmt.Sprintf("sample-scrape:cohort:%s", childCohort),
			ParentName:                 RootCohort,
			FairSharingWeight:          cohortWeights[childCohort],
			FairSharingBeforeResources: true,
			ResourceGroups:             zeroRG,
		}), 0.0))
	}

	// 20 ClusterQueues with intentionally suboptimal baseline policies
	for _, q := range QueueDefs {
		nom := q.NominalNodes
		var lendingNodes int
		if q.Cohort == "cohort-gamma" {
			if q.Name == "cq-gamma-05" || q.Name == "cq-gamma-06" {
				lendingNodes = 0
			} else {
				lendingNodes = nom / 4
			}
		} else {
			lendingNodes = nom / 2
		}
		var borrowingNodes *int
		if q.HeroWeight == 0 {
			borrowingNodes = common.IntPtr(nom / 2)
		}
		cqWeight := "2"
		if q.HeroWeight > 0 {
			cqWeight = "0.5"
		}
		cqObj := common.MakeClusterQueue(common.ClusterQueueOptions{
			Name:                q.Name,
			UIDSeed:             fmt.Sprintf("sample-scrape:cq:%s", q.Name),
			QueueingStrategy:    "StrictFIFO",
			CohortName:          q.Cohort,
			FairSharingWeight:   cqWeight,
			WithinClusterQueue:  "LowerPriority",
			ReclaimWithinCohort: "Any",
			BorrowPolicy:        common.StrPtr("LowerPriority"),
			ResourceGroups:      makeSampleResourceGroup(nom, common.IntPtr(lendingNodes), borrowingNodes),
			SpecOrder:           common.CQOrderCohortBeforePreemption,
		})
		events = append(events, infraNew(cqObj, 0.0))
	}

	// 20 LocalQueues (1 per namespace)
	for _, q := range QueueDefs {
		events = append(events, infraNew(common.MakeLocalQueue(common.LocalQueueOptions{
			Name:         LocalQueueName,
			Namespace:    q.Namespace,
			UIDSeed:      fmt.Sprintf("sample-scrape:lq:%s/%s", q.Namespace, LocalQueueName),
			ClusterQueue: q.Name,
		}), 0.0))
	}

	return events
}
