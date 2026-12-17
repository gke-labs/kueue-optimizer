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
	"strings"
	"time"

	"github.com/gke-labs/kueue-optimizer/internal/scenariogen/common"
)

const (
	// DefaultTestrunnerCmd is the default command prefix rendered in scenario docs.
	DefaultTestrunnerCmd = "./bin/kueue-optimizer testrunner"

	// ChamberLengthWarningBegin marks the start of a chamber-length warning block.
	ChamberLengthWarningBegin = "<!-- chamber-length-warning:begin -->"
	// ChamberLengthWarningEnd marks the end of a chamber-length warning block.
	ChamberLengthWarningEnd = "<!-- chamber-length-warning:end -->"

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
	RecommendedCmd     string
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

// RecommendedCmdWith returns RecommendedCmd with testrunnerCmd substituted when non-empty.
func (s *ScenarioSpec) RecommendedCmdWith(testrunnerCmd string) string {
	return rewriteTestrunnerCmd(s.RecommendedCmd, testrunnerCmd)
}

// IsolatedCmd returns the full isolated-chamber launch command for s.
func (s *ScenarioSpec) IsolatedCmd(testrunnerCmd string) string {
	return fmt.Sprintf("%s --namespace %s --port %d", s.RecommendedCmdWith(testrunnerCmd), s.ChamberNamespace(), s.APIServerPort())
}

func rewriteTestrunnerCmd(cmd, testrunnerCmd string) string {
	if testrunnerCmd == "" || testrunnerCmd == DefaultTestrunnerCmd {
		return cmd
	}
	if strings.HasPrefix(cmd, DefaultTestrunnerCmd) {
		return testrunnerCmd + cmd[len(DefaultTestrunnerCmd):]
	}
	return cmd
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
	if eventType == "" {
		eventType = "New"
	}
	return common.Obj(
		common.K("timestamp", fmtTS(offsetSec)),
		common.K("eventType", eventType),
		common.K("payload", obj),
	)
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
	labels := common.Obj(
		common.K("type", "kwok"),
		common.K("kubernetes.io/arch", "amd64"),
		common.K("kubernetes.io/os", "linux"),
		common.K("kubernetes.io/role", "agent"),
		common.K("node-role.kubernetes.io/agent", ""),
		common.K("kueue-optimizer.gke.io/node-role", "agent"),
		common.K("kubernetes.io/hostname", nodeName),
		common.K("cloud.google.com/gke-tpu-accelerator", defaultAccelLabel),
	)
	if withTopology {
		labels.Merge(common.Obj(
			common.K("cloud.google.com/gce-topology-block", fmt.Sprintf("st-block-%02d", blockIdx)),
			common.K("cloud.google.com/gke-tpu-partition-4x4x4-id", fmt.Sprintf("b%02d-c%02d", blockIdx, cubeIdx)),
			common.K("cloud.google.com/gke-tpu-partition-2x4x4-id", fmt.Sprintf("b%02d-c%02d-p244-%d", blockIdx, cubeIdx, localIdx/8)),
			common.K("cloud.google.com/gke-tpu-partition-2x2x4-id", fmt.Sprintf("b%02d-c%02d-p224-%d", blockIdx, cubeIdx, localIdx/4)),
			common.K("cloud.google.com/gke-tpu-partition-2x2x2-id", fmt.Sprintf("b%02d-c%02d-p222-%d", blockIdx, cubeIdx, localIdx/2)),
			common.K("cloud.google.com/gke-tpu-partition-2x2x1-id", fmt.Sprintf("b%02d-c%02d-p221-%02d", blockIdx, cubeIdx, localIdx)),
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
	return common.Obj(
		common.K("apiVersion", "v1"),
		common.K("kind", "Namespace"),
		common.K("metadata", common.Obj(
			common.K("name", name),
			common.K("uid", common.DetUID("ns:"+name)),
		)),
	)
}

func makeTopology(name string) common.OrderedObj {
	if name == "" {
		name = defaultTopology
	}
	levels := make([]common.OrderedObj, len(common.TopologyLevels))
	for i, lbl := range common.TopologyLevels {
		levels[i] = common.Obj(common.K("nodeLabel", lbl))
	}
	return common.Obj(
		common.K("apiVersion", "kueue.x-k8s.io/v1beta2"),
		common.K("kind", "Topology"),
		common.K("metadata", common.Obj(
			common.K("name", name),
			common.K("uid", common.DetUID("topo:"+name)),
		)),
		common.K("spec", common.Obj(
			common.K("levels", levels),
		)),
	)
}

func makeFlavor(name, topologyName string) common.OrderedObj {
	if name == "" {
		name = defaultFlavor
	}
	spec := common.Obj(
		common.K("nodeLabels", common.Obj(
			common.K("cloud.google.com/gke-tpu-accelerator", defaultAccelLabel),
			common.K("type", "kwok"),
		)),
	)
	if topologyName != "" {
		spec.Set("topologyName", topologyName)
	}
	return common.Obj(
		common.K("apiVersion", "kueue.x-k8s.io/v1beta2"),
		common.K("kind", "ResourceFlavor"),
		common.K("metadata", common.Obj(
			common.K("name", name),
			common.K("uid", common.DetUID("rf:"+name)),
		)),
		common.K("spec", spec),
	)
}

func makePriorityClass(name string, value int) common.OrderedObj {
	return common.Obj(
		common.K("apiVersion", "kueue.x-k8s.io/v1beta2"),
		common.K("kind", "WorkloadPriorityClass"),
		common.K("metadata", common.Obj(
			common.K("name", name),
			common.K("uid", common.DetUID("wpc:"+name)),
		)),
		common.K("value", value),
	)
}

func makeResourceEntry(name, nominal string, borrowingLimit, lendingLimit *string) common.OrderedObj {
	d := common.Obj(
		common.K("name", name),
		common.K("nominalQuota", nominal),
	)
	if borrowingLimit != nil {
		d.Set("borrowingLimit", *borrowingLimit)
	}
	if lendingLimit != nil {
		d.Set("lendingLimit", *lendingLimit)
	}
	return d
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
	return common.Obj(
		common.K("coveredResources", []string{"cpu", "memory", "google.com/tpu"}),
		common.K("flavors", []common.OrderedObj{
			common.Obj(
				common.K("name", flavorName),
				common.K("resources", []common.OrderedObj{
					makeResourceEntry("cpu", strconv.Itoa(o.cpuQuota), nil, nil),
					makeResourceEntry("memory", fmt.Sprintf("%dGi", o.memGiQuota), nil, nil),
					makeResourceEntry("google.com/tpu", strconv.Itoa(o.tpuQuota), borLim, lendLim),
				}),
			),
		}),
	)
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
	spec := common.Obj(
		common.K("resourceGroups", []common.OrderedObj{
			makeResourceGroup(resourceGroupOpts{
				tpuQuota:   o.tpuQuota,
				cpuQuota:   o.cpuQuota,
				memGiQuota: o.memGiQuota,
			}),
		}),
	)
	if o.fairSharingWeight != nil {
		spec.Set("fairSharing", common.Obj(common.K("weight", *o.fairSharingWeight)))
	}
	return common.Obj(
		common.K("apiVersion", "kueue.x-k8s.io/v1beta2"),
		common.K("kind", "Cohort"),
		common.K("metadata", common.Obj(
			common.K("name", name),
			common.K("uid", common.DetUID("cohort:"+name)),
		)),
		common.K("spec", spec),
	)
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
	queueingStrategy := o.queueingStrategy
	if queueingStrategy == "" {
		queueingStrategy = "BestEffortFIFO"
	}
	withinCQ := o.withinCQ
	if withinCQ == "" {
		withinCQ = "Never"
	}
	reclaim := o.reclaimWithinCohort
	if reclaim == "" {
		reclaim = "Never"
	}

	preemption := common.Obj(
		common.K("withinClusterQueue", withinCQ),
		common.K("reclaimWithinCohort", reclaim),
	)
	if o.borrowPolicy != nil {
		bwc := common.Obj(common.K("policy", *o.borrowPolicy))
		if o.borrowMaxPrioThreshold != nil {
			bwc.Set("maxPriorityThreshold", *o.borrowMaxPrioThreshold)
		}
		preemption.Set("borrowWithinCohort", bwc)
	}

	spec := common.Obj(
		common.K("namespaceSelector", common.Obj()),
		common.K("queueingStrategy", queueingStrategy),
		common.K("preemption", preemption),
		common.K("resourceGroups", []common.OrderedObj{
			makeResourceGroup(resourceGroupOpts{
				tpuQuota:          o.tpuQuota,
				cpuQuota:          cpuQuota,
				memGiQuota:        memGiQuota,
				tpuBorrowingLimit: o.tpuBorrowingLimit,
				tpuLendingLimit:   o.tpuLendingLimit,
			}),
		}),
	)
	if o.cohortName != "" {
		spec.Set("cohortName", o.cohortName)
	}
	if o.fairSharingWeight != nil {
		spec.Set("fairSharing", common.Obj(common.K("weight", *o.fairSharingWeight)))
	}

	return common.Obj(
		common.K("apiVersion", "kueue.x-k8s.io/v1beta2"),
		common.K("kind", "ClusterQueue"),
		common.K("metadata", common.Obj(
			common.K("name", name),
			common.K("uid", common.DetUID("cq:"+name)),
		)),
		common.K("spec", spec),
	)
}

func makeLocalQueue(name, clusterQueue string, namespace ...string) common.OrderedObj {
	ns := defaultNS
	if len(namespace) > 0 && namespace[0] != "" {
		ns = namespace[0]
	}
	return common.Obj(
		common.K("apiVersion", "kueue.x-k8s.io/v1beta2"),
		common.K("kind", "LocalQueue"),
		common.K("metadata", common.Obj(
			common.K("name", name),
			common.K("namespace", ns),
			common.K("uid", common.DetUID("lq:"+ns+"/"+name)),
		)),
		common.K("spec", common.Obj(
			common.K("clusterQueue", clusterQueue),
		)),
	)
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
		events = append(events, makeInfraEvent(makeNode(i, nodeOpts{
			tpuPerNode:   o.tpuPerNode,
			cpuPerNode:   o.cpuPerNode,
			memGiPerNode: o.memGiPerNode,
			withTopology: o.withTopology,
		})))
	}
	events = append(events, makeInfraEvent(makeNamespace(defaultNS)))
	if o.withTopology {
		events = append(events, makeInfraEvent(makeTopology(defaultTopology)))
	}
	topoName := ""
	if o.withTopology {
		topoName = defaultTopology
	}
	events = append(events, makeInfraEvent(makeFlavor(defaultFlavor, topoName)))
	for _, pc := range o.priorityClasses {
		events = append(events, makeInfraEvent(makePriorityClass(pc.name, pc.value)))
	}
	return events
}
