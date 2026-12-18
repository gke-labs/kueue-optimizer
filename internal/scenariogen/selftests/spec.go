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

// Package selftests implements the deterministic 101-scenario kueue-optimizer
// single-cluster self-test suite generator and drift checker (st01-st101).
package selftests

import (
	"fmt"
	"strconv"
	"time"

	"github.com/gke-labs/kueue-optimizer/internal/scenariogen/common"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

const (
	// DefaultTestrunnerCmd is the default command prefix rendered in scenario docs.
	DefaultTestrunnerCmd = "./bin/kueue-optimizer testrunner"

	// ChamberLengthWarningBegin marks the start of a chamber-length warning block.
	ChamberLengthWarningBegin = schema.ChamberLengthWarningBegin
	// ChamberLengthWarningEnd marks the end of a chamber-length warning block.
	ChamberLengthWarningEnd = schema.ChamberLengthWarningEnd

	defaultFlavor     = "st-tpu-flavor"
	defaultTopology   = "st-slice-topology"
	defaultNS         = "st-workloads"
	defaultAccelLabel = "tpu-v7x-st"
)

var baseTime = time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)

// ScenarioSpec describes one self-test scenario and its generated JSONL event streams.
type ScenarioSpec struct {
	ScenarioID         string
	Slug               string
	Category           string
	Title              string
	FeatureFocus       string
	CmdFlags           string
	SetupSummary       string
	ExpectedBehavior   string
	ExpectedMetrics    []string
	MustNotHappen      []string
	Sec51Target        string
	Sec52Target        string
	Sec53Target        string
	Sec54Target        string
	InfraEvents        []common.OrderedObj
	WorkflowEvents     []common.OrderedObj
	ExecEvents         []common.OrderedObj
	ExtraAgentsSection string
}

// DirName returns the scenario directory name "<id>-<slug>".
func (s *ScenarioSpec) DirName() string {
	return s.ScenarioID + "-" + s.Slug
}

// ScenarioNum returns the 1-based numeric index parsed from ScenarioID ("st01" -> 1).
func (s *ScenarioSpec) ScenarioNum() int {
	n, err := strconv.Atoi(s.ScenarioID[2:])
	if err != nil {
		panic(fmt.Sprintf("invalid scenario ID %q: %v", s.ScenarioID, err))
	}
	return n
}

// ChamberNamespace returns the dedicated isolated chamber namespace for s.
func (s *ScenarioSpec) ChamberNamespace() string {
	return "kueue-optimizer-chamber-" + s.ScenarioID
}

// APIServerPort returns the collision-free local API server port (16401..16501).
func (s *ScenarioSpec) APIServerPort() int {
	return 16400 + s.ScenarioNum()
}

// PrometheusPort returns the collision-free local Prometheus port (19048..19148).
func (s *ScenarioSpec) PrometheusPort() int {
	return 19090 + (s.APIServerPort() - 16443)
}

// RecommendedCmd returns the default testrunner launch command for s.
func (s *ScenarioSpec) RecommendedCmd() string {
	return s.RecommendedCmdWith(DefaultTestrunnerCmd)
}

// RecommendedCmdWith returns the testrunner launch command with testrunnerCmd substituted when non-empty.
func (s *ScenarioSpec) RecommendedCmdWith(testrunnerCmd string) string {
	if testrunnerCmd == "" {
		testrunnerCmd = DefaultTestrunnerCmd
	}
	cmd := fmt.Sprintf("%s testscenarios/self-tests/%s", testrunnerCmd, s.DirName())
	if s.CmdFlags != "" {
		return cmd + " " + s.CmdFlags
	}
	return cmd
}

// IsolatedCmd returns the full isolated-chamber launch command for s.
func (s *ScenarioSpec) IsolatedCmd(testrunnerCmd string) string {
	return fmt.Sprintf("%s --namespace %s --port %d", s.RecommendedCmdWith(testrunnerCmd), s.ChamberNamespace(), s.APIServerPort())
}

type scenarioPairing struct {
	PeerID       string
	Relationship string
	KnobChanged  string
	CrossCheck   string
}

type findingRow struct {
	Section   string
	ShortVal  string
	LongerVal string
}

type shortChamberFinding struct {
	ShortWall   string
	LongerWall  string
	LongerFlags string
	Causes      []string
	Findings    []findingRow
	CountsNote  string
}

func fmtTS(offsetSec float64) string {
	return common.FmtTS(baseTime, offsetSec)
}

func makeInfraEvent(obj common.OrderedObj) common.OrderedObj {
	return makeInfraEventAt(obj, 0.0, "New")
}

func makeInfraEventAt(obj common.OrderedObj, offsetSec float64, eventType string) common.OrderedObj {
	return common.MakeInfraEvent(fmtTS(offsetSec), eventType, obj)
}

func appendInfra(dst *[]common.OrderedObj, objs ...common.OrderedObj) {
	for _, obj := range objs {
		*dst = append(*dst, makeInfraEvent(obj))
	}
}

func appendInfraAt(dst *[]common.OrderedObj, base time.Time, objs ...common.OrderedObj) {
	ts := common.FmtTS(base, 0.0)
	for _, obj := range objs {
		*dst = append(*dst, common.MakeInfraEvent(ts, "New", obj))
	}
}

type nodeOpts struct {
	tpuPerNode   *int
	cpuPerNode   int
	memGiPerNode int
	podsPerNode  int
	withTopology bool
}

func makeNode(idx int, opts ...nodeOpts) common.OrderedObj {
	tpu := 4
	cpu := 16
	memGi := 64
	pods := 110
	withTopology := false
	if len(opts) > 0 {
		o := opts[0]
		if o.tpuPerNode != nil {
			tpu = *o.tpuPerNode
		}
		if o.cpuPerNode > 0 {
			cpu = o.cpuPerNode
		}
		if o.memGiPerNode > 0 {
			memGi = o.memGiPerNode
		}
		if o.podsPerNode > 0 {
			pods = o.podsPerNode
		}
		withTopology = o.withTopology
	}
	nodeName := fmt.Sprintf("st-node-%02d", idx)
	cubeIdx := idx / 16
	localIdx := idx % 16
	blockIdx := cubeIdx / 8
	labels := common.KWOKBaseNodeLabels(nodeName)
	labels.Set("cloud.google.com/gke-tpu-accelerator", defaultAccelLabel)
	if withTopology {
		labels.Merge(common.TASTopologyLabels(
			fmt.Sprintf("st-block-%02d", blockIdx),
			fmt.Sprintf("b%02d-c%02d", blockIdx, cubeIdx),
			localIdx/8, localIdx/4, localIdx/2, localIdx,
		))
	}
	var accelCount *int
	if tpu > 0 {
		accelCount = common.IntPtr(tpu)
	}
	return common.MakeKWOKNode(common.KWOKNodeOptions{
		Name:       nodeName,
		UID:        common.DetUID("node:" + nodeName),
		Labels:     labels,
		CPU:        cpu,
		MemGi:      memGi,
		Pods:       pods,
		AccelCount: accelCount,
	})
}

func makeNamespace(name string) common.OrderedObj {
	if name == "" {
		name = defaultNS
	}
	return common.MakeNamespace(name, "", nil)
}

func makeTopology(name string) common.OrderedObj {
	if name == "" {
		name = defaultTopology
	}
	return common.MakeTopology(name, "", nil)
}

func makeFlavor(name, topologyName string) common.OrderedObj {
	if name == "" {
		name = defaultFlavor
	}
	return common.MakeResourceFlavor(common.ResourceFlavorOptions{
		Name: name,
		NodeLabels: common.Obj(
			common.K("cloud.google.com/gke-tpu-accelerator", defaultAccelLabel),
			common.K("type", "kwok"),
		),
		TopologyName: topologyName,
	})
}

func makePriorityClass(name string, value int) common.OrderedObj {
	return common.MakeWorkloadPriorityClass(name, "", value)
}

type resourceGroupOpts struct {
	tpuQuota          int
	cpuQuota          int
	memGiQuota        int
	flavorName        string
	tpuBorrowingLimit *int
	tpuLendingLimit   *int
}

func makeResourceGroup(o resourceGroupOpts) common.OrderedObj {
	flavorName := o.flavorName
	if flavorName == "" {
		flavorName = defaultFlavor
	}
	var borLim, lendLim *string
	if o.tpuBorrowingLimit != nil {
		s := strconv.Itoa(*o.tpuBorrowingLimit)
		borLim = &s
	}
	if o.tpuLendingLimit != nil {
		s := strconv.Itoa(*o.tpuLendingLimit)
		lendLim = &s
	}
	return common.MakeStandardResourceGroup(flavorName, o.cpuQuota, o.memGiQuota, common.IntPtr(o.tpuQuota), borLim, lendLim)
}

type cohortOpts struct {
	tpuQuota          int
	cpuQuota          int
	memGiQuota        int
	fairSharingWeight *string
}

func makeCohort(name string, opts ...cohortOpts) common.OrderedObj {
	var o cohortOpts
	if len(opts) > 0 {
		o = opts[0]
	}
	var fsWeight any
	if o.fairSharingWeight != nil {
		fsWeight = *o.fairSharingWeight
	}
	return common.MakeCohort(common.CohortOptions{
		Name:              name,
		FairSharingWeight: fsWeight,
		ResourceGroups: []common.OrderedObj{
			makeResourceGroup(resourceGroupOpts{
				tpuQuota:   o.tpuQuota,
				cpuQuota:   o.cpuQuota,
				memGiQuota: o.memGiQuota,
			}),
		},
	})
}

type cqOpts struct {
	tpuQuota               int
	cpuQuota               *int
	memGiQuota             *int
	cohortName             string
	queueingStrategy       string
	withinCQ               string
	reclaimWithinCohort    string
	borrowPolicy           *string
	borrowMaxPrioThreshold *int
	fairSharingWeight      *string
	tpuBorrowingLimit      *int
	tpuLendingLimit        *int
}

func makeClusterQueue(name string, o cqOpts) common.OrderedObj {
	cpuQuota := 128
	if o.cpuQuota != nil {
		cpuQuota = *o.cpuQuota
	}
	memGiQuota := 512
	if o.memGiQuota != nil {
		memGiQuota = *o.memGiQuota
	}
	reclaim := o.reclaimWithinCohort
	if reclaim == "" {
		reclaim = "Never"
	}
	var fsWeight string
	if o.fairSharingWeight != nil {
		fsWeight = *o.fairSharingWeight
	}
	return common.MakeClusterQueue(common.ClusterQueueOptions{
		Name:                       name,
		QueueingStrategy:           o.queueingStrategy,
		WithinClusterQueue:         o.withinCQ,
		ReclaimWithinCohort:        reclaim,
		BorrowPolicy:               o.borrowPolicy,
		BorrowMaxPriorityThreshold: o.borrowMaxPrioThreshold,
		CohortName:                 o.cohortName,
		FairSharingWeight:          fsWeight,
		ResourceGroups: []common.OrderedObj{
			makeResourceGroup(resourceGroupOpts{
				tpuQuota:          o.tpuQuota,
				cpuQuota:          cpuQuota,
				memGiQuota:        memGiQuota,
				tpuBorrowingLimit: o.tpuBorrowingLimit,
				tpuLendingLimit:   o.tpuLendingLimit,
			}),
		},
	})
}

func makeLocalQueue(name, clusterQueue string, namespace ...string) common.OrderedObj {
	ns := defaultNS
	if len(namespace) > 0 && namespace[0] != "" {
		ns = namespace[0]
	}
	return common.MakeLocalQueue(common.LocalQueueOptions{
		Name:         name,
		Namespace:    ns,
		ClusterQueue: clusterQueue,
	})
}

type prioPair struct {
	name  string
	value int
}

type baseInfraOpts struct {
	numNodes        int
	tpuPerNode      *int
	cpuPerNode      int
	memGiPerNode    int
	withTopology    bool
	priorityClasses []prioPair
}

func baseClusterInfra(opts ...baseInfraOpts) []common.OrderedObj {
	o := baseInfraOpts{numNodes: 8, cpuPerNode: 16, memGiPerNode: 64}
	if len(opts) > 0 {
		in := opts[0]
		if in.numNodes > 0 {
			o.numNodes = in.numNodes
		}
		o.tpuPerNode = in.tpuPerNode
		if in.cpuPerNode > 0 {
			o.cpuPerNode = in.cpuPerNode
		}
		if in.memGiPerNode > 0 {
			o.memGiPerNode = in.memGiPerNode
		}
		o.withTopology = in.withTopology
		o.priorityClasses = in.priorityClasses
	}
	var events []common.OrderedObj
	for i := 0; i < o.numNodes; i++ {
		appendInfra(&events, makeNode(i, nodeOpts{
			tpuPerNode:   o.tpuPerNode,
			cpuPerNode:   o.cpuPerNode,
			memGiPerNode: o.memGiPerNode,
			withTopology: o.withTopology,
		}))
	}
	appendInfra(&events, makeNamespace(defaultNS))
	topoName := ""
	if o.withTopology {
		topoName = defaultTopology
		appendInfra(&events, makeTopology(defaultTopology))
	}
	appendInfra(&events, makeFlavor(defaultFlavor, topoName))
	for _, pc := range o.priorityClasses {
		appendInfra(&events, makePriorityClass(pc.name, pc.value))
	}
	return events
}
