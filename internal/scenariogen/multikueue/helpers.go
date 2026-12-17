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

// Package multikueue deterministically generates, validates, and drift-checks
// the 30-scenario MultiKueue Self-Test Suite (mk01-mk30).
package multikueue

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/gke-labs/kueue-optimizer/internal/scenariogen/common"
)

const (
	SuiteRelDir = "testscenarios/self-test-multikueue"
	Management  = "management"

	DefaultNS         = "mk-workloads"
	InfraPodNS        = "kube-system"
	DefaultFlavor     = "mk-tpu-flavor"
	DefaultTopology   = "mk-slice-topology"
	DefaultAccelLabel = "tpu-v7x-mk"
	DefaultOrigin     = "multikueue"
	DefaultACName     = "multikueue-ac"
	DefaultMKCfgName  = "multikueue-cfg"
	DefaultCQ         = "cq-mk"
	DefaultLQ         = "lq-mk"

	KueueAPIVersion      = "kueue.x-k8s.io/v1beta2"
	MultiKueueController = "kueue.x-k8s.io/multikueue"
	AccelNodeLabel       = "cloud.google.com/gke-tpu-accelerator"
	TPUResource          = "google.com/tpu"

	// Standard KWOK worker node shape, and the single pod shape (one pod consumes a full node's TPUs).
	NodeTPU         = 4
	NodeCPU         = 16
	NodeMemGi       = 64
	NodePods        = 110
	JobBackoffLimit = 4

	// Management ClusterQueue CPU / memory quota used by AddStandardManagerInfra.
	ManagerCQCPUQuota   = 512
	ManagerCQMemGiQuota = 2048

	// InfiniteDurationSec is the 10-day placeholder matching runner.loader for infinite t0 workloads.
	InfiniteDurationSec = 864000.0

	// RackLevel is one 4-node rack: the level TAS scenarios pack against.
	RackLevel = "cloud.google.com/gke-tpu-partition-2x2x4-id"

	// DefaultTestrunnerCmd is the default command prefix rendered into scenario README.md and AGENTS.md.
	DefaultTestrunnerCmd = "./bin/kueue-optimizer testrunner"
)

// BaseTime is the UTC t0 anchor for testscenarios/self-test-multikueue.
var BaseTime = time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC)

// FairSharingStrategies is the default Preemption-Based Fair Sharing strategy list.
var FairSharingStrategies = []string{"LessThanOrEqualToFinalShare", "LessThanInitialShare"}

// PriorityClassDef pairs a WorkloadPriorityClass name with its integer value.
type PriorityClassDef struct {
	Name  string
	Value int
}

// DefaultPriorityClasses is the default single-tier priority class slice.
var DefaultPriorityClasses = []PriorityClassDef{
	{Name: "p-standard", Value: 100},
}

// QuotaSpec bundles TPU, CPU, and memory (Gi) nominal quotas for ClusterQueues and Cohorts.
type QuotaSpec struct {
	TPU   int
	CPU   int
	MemGi int
}

// NodeQuota returns a QuotaSpec worth numNodes standard worker nodes.
func NodeQuota(numNodes int) QuotaSpec {
	return QuotaSpec{
		TPU:   numNodes * NodeTPU,
		CPU:   numNodes * NodeCPU,
		MemGi: numNodes * NodeMemGi,
	}
}

// ZeroQuota is the QuotaSpec for ClusterQueues that own no nominal quota and live off their Cohort.
var ZeroQuota = NodeQuota(0)

func podRequests() common.OrderedObj {
	return common.Obj(
		common.K("cpu", "4"),
		common.K("memory", "16Gi"),
		common.K(TPUResource, "4"),
	)
}

// FmtTS formats BaseTime + max(0, offsetSec) as RFC3339 UTC.
func FmtTS(offsetSec float64) string {
	return common.FmtTS(BaseTime, offsetSec)
}

// FmtTSOffset formats BaseTime + offsetSec as RFC3339 UTC, allowing negative pre-t0 offsets.
func FmtTSOffset(offsetSec float64) string {
	return common.FmtTSOffset(BaseTime, offsetSec)
}

func fmtDurStr(durationSec float64) string {
	if !math.IsNaN(durationSec) && !math.IsInf(durationSec, 0) && math.Trunc(durationSec) == durationSec {
		return strconv.FormatInt(int64(durationSec), 10)
	}
	return strconv.FormatFloat(durationSec, 'g', -1, 64)
}

// ClusterEvents holds the three-stream JSONL payload bundle for one named cluster
// (management or worker-XX).
type ClusterEvents struct {
	Name      string
	Infra     []common.OrderedObj
	Workflows []common.OrderedObj
	ExecTimes []common.OrderedObj
}

// ShortName returns the compact worker tag used in node/workload names (worker-01 -> w01).
func (c *ClusterEvents) ShortName() string {
	return strings.ReplaceAll(c.Name, "worker-", "w")
}

// NodeName returns the standard name of this worker's node at index node (worker-01, 3 -> w01-node-03).
func (c *ClusterEvents) NodeName(node int) string {
	return fmt.Sprintf("%s-node-%02d", c.ShortName(), node)
}

// AddInfra appends one New infra.json event per object at t=0s, stamped with this cluster's name.
func (c *ClusterEvents) AddInfra(objs ...common.OrderedObj) {
	c.AddInfraAt(0.0, "New", objs...)
}

// AddInfraAt appends one infra.json event per object at offsetSec with the given eventType.
func (c *ClusterEvents) AddInfraAt(offsetSec float64, eventType string, objs ...common.OrderedObj) {
	ts := FmtTS(offsetSec)
	for _, obj := range objs {
		c.Infra = append(c.Infra, common.Obj(
			common.K("timestamp", ts),
			common.K("eventType", eventType),
			common.K("clusterName", c.Name),
			common.K("payload", obj),
		))
	}
}

// MultiKueueScenarioSpec is the complete deterministic specification for one 1+N MultiKueue scenario.
type MultiKueueScenarioSpec struct {
	ScenarioID       string
	Slug             string
	Category         string
	Title            string
	FeatureFocus     string
	SetupSummary     string
	ExpectedBehavior string
	ExpectedMetrics  []string
	MustNotHappen    []string
	Management       *ClusterEvents
	Workers          map[string]*ClusterEvents
	WorkerOrder      []string
	CmdFlags         string
	PairedWith       string
}

// DirName returns "<scenario_id>-<slug>".
func (s *MultiKueueScenarioSpec) DirName() string {
	return fmt.Sprintf("%s-%s", s.ScenarioID, s.Slug)
}

// WorkerNames returns the scenario's worker names in deterministic insertion order.
func (s *MultiKueueScenarioSpec) WorkerNames() []string {
	if len(s.WorkerOrder) > 0 {
		out := make([]string, len(s.WorkerOrder))
		copy(out, s.WorkerOrder)
		return out
	}
	out := make([]string, 0, len(s.Workers))
	for k := range s.Workers {
		out = append(out, k)
	}
	return out
}

// Clusters returns management first, followed by workers in deterministic order.
func (s *MultiKueueScenarioSpec) Clusters() []*ClusterEvents {
	names := s.WorkerNames()
	out := make([]*ClusterEvents, 0, 1+len(names))
	out = append(out, s.Management)
	for _, wn := range names {
		if w, ok := s.Workers[wn]; ok {
			out = append(out, w)
		}
	}
	return out
}

// RecommendedCmd returns the base run command for this scenario using testrunnerCmd
// (defaulting to DefaultTestrunnerCmd when empty).
func (s *MultiKueueScenarioSpec) RecommendedCmd(testrunnerCmd string) string {
	if testrunnerCmd == "" {
		testrunnerCmd = DefaultTestrunnerCmd
	}
	cmd := fmt.Sprintf("%s %s/%s", testrunnerCmd, SuiteRelDir, s.DirName())
	if s.CmdFlags != "" {
		return cmd + " " + s.CmdFlags
	}
	return cmd
}

// NewClusters creates empty event bundles for management and worker-01..worker-NN.
func NewClusters(numWorkers int) (*ClusterEvents, map[string]*ClusterEvents, []string) {
	order := make([]string, numWorkers)
	workers := make(map[string]*ClusterEvents, numWorkers)
	for i := 1; i <= numWorkers; i++ {
		name := fmt.Sprintf("worker-%02d", i)
		order[i-1] = name
		workers[name] = &ClusterEvents{Name: name}
	}
	return &ClusterEvents{Name: Management}, workers, order
}

// -------------------------------------------------------------------------------------------------
// infra.json object builders
// -------------------------------------------------------------------------------------------------

func kueueObject(kind, uidPrefix, name string, extra ...common.KV) common.OrderedObj {
	obj := common.Obj(
		common.K("apiVersion", KueueAPIVersion),
		common.K("kind", kind),
		common.K("metadata", common.Obj(
			common.K("name", name),
			common.K("uid", common.DetUID(fmt.Sprintf("%s:%s", uidPrefix, name))),
		)),
	)
	for _, kv := range extra {
		obj.Set(kv.Key, kv.Value)
	}
	return obj
}

// MakeNamespace builds the default workload Namespace object.
func MakeNamespace() common.OrderedObj {
	return common.Obj(
		common.K("apiVersion", "v1"),
		common.K("kind", "Namespace"),
		common.K("metadata", common.Obj(
			common.K("name", DefaultNS),
			common.K("uid", common.DetUID(fmt.Sprintf("ns:%s", DefaultNS))),
		)),
	)
}

// MakeNode builds a healthy standard KWOK Node for a worker, optionally labeled for 7-level TAS.
func MakeNode(worker *ClusterEvents, node int, withTopology bool, accelLabel string) common.OrderedObj {
	if accelLabel == "" {
		accelLabel = DefaultAccelLabel
	}
	name := worker.NodeName(node)
	shortW := worker.ShortName()
	labels := common.Obj(
		common.K("type", "kwok"),
		common.K("kubernetes.io/arch", "amd64"),
		common.K("kubernetes.io/os", "linux"),
		common.K("kubernetes.io/role", "agent"),
		common.K("node-role.kubernetes.io/agent", ""),
		common.K("kueue-optimizer.gke.io/node-role", "agent"),
		common.K("kubernetes.io/hostname", name),
		common.K(AccelNodeLabel, accelLabel),
	)
	if withTopology {
		blockID := node / 64
		clusterID := node / 16
		localIdx := node % 16
		rackID := localIdx / 4
		cTag := fmt.Sprintf("%s-c%02d", shortW, clusterID)
		labels.Merge(common.Obj(
			common.K("cloud.google.com/gce-topology-block", fmt.Sprintf("%s-blk-%02d", shortW, blockID)),
			common.K("cloud.google.com/gke-tpu-partition-4x4x4-id", cTag),
			common.K("cloud.google.com/gke-tpu-partition-2x4x4-id", fmt.Sprintf("%s-p244-%d", cTag, rackID/2)),
			common.K(RackLevel, fmt.Sprintf("%s-p224-%d", cTag, rackID)),
			common.K("cloud.google.com/gke-tpu-partition-2x2x2-id", fmt.Sprintf("%s-p222-%d", cTag, localIdx/2)),
			common.K("cloud.google.com/gke-tpu-partition-2x2x1-id", fmt.Sprintf("%s-p221-%02d", cTag, node)),
		))
	}
	return common.MakeKWOKNode(common.KWOKNodeOptions{
		Name:          name,
		UID:           common.DetUID(fmt.Sprintf("%s:node:%s", worker.Name, name)),
		Labels:        labels,
		CPU:           NodeCPU,
		MemGi:         NodeMemGi,
		Pods:          NodePods,
		AccelResource: TPUResource,
		AccelCount:    common.IntPtr(NodeTPU),
	})
}

// MakeTopology builds the default 7-level TAS Topology object.
func MakeTopology() common.OrderedObj {
	levels := make([]common.OrderedObj, len(common.TopologyLevels))
	for i, lbl := range common.TopologyLevels {
		levels[i] = common.Obj(common.K("nodeLabel", lbl))
	}
	return kueueObject("Topology", "topo", DefaultTopology, common.K("spec", common.Obj(common.K("levels", levels))))
}

// MakeFlavor builds a ResourceFlavor object.
func MakeFlavor(name string, withTopology bool, accelLabel string) common.OrderedObj {
	if name == "" {
		name = DefaultFlavor
	}
	if accelLabel == "" {
		accelLabel = DefaultAccelLabel
	}
	spec := common.Obj(
		common.K("nodeLabels", common.Obj(
			common.K(AccelNodeLabel, accelLabel),
			common.K("type", "kwok"),
		)),
	)
	if withTopology {
		spec.Set("topologyName", DefaultTopology)
	}
	return kueueObject("ResourceFlavor", "rf", name, common.K("spec", spec))
}

// MakePriorityClass builds a WorkloadPriorityClass object.
func MakePriorityClass(name string, value int) common.OrderedObj {
	return kueueObject("WorkloadPriorityClass", "wpc", name, common.K("value", value))
}

func resourceGroup(tpuQuota, cpuQuota, memGiQuota int, flavorName string) common.OrderedObj {
	return common.Obj(
		common.K("coveredResources", []string{"cpu", "memory", TPUResource}),
		common.K("flavors", []common.OrderedObj{
			common.Obj(
				common.K("name", flavorName),
				common.K("resources", []common.OrderedObj{
					common.Obj(common.K("name", "cpu"), common.K("nominalQuota", strconv.Itoa(cpuQuota))),
					common.Obj(common.K("name", "memory"), common.K("nominalQuota", fmt.Sprintf("%dGi", memGiQuota))),
					common.Obj(common.K("name", TPUResource), common.K("nominalQuota", strconv.Itoa(tpuQuota))),
				}),
			),
		}),
	)
}

// MakeCohort builds a Cohort object with optional quota (defaulting to 0).
func MakeCohort(name string, quota QuotaSpec) common.OrderedObj {
	group := resourceGroup(quota.TPU, quota.CPU, quota.MemGi, DefaultFlavor)
	return kueueObject("Cohort", "cohort", name, common.K("spec", common.Obj(
		common.K("resourceGroups", []common.OrderedObj{group}),
	)))
}

// ClusterQueueOptions configures MakeClusterQueue.
type ClusterQueueOptions struct {
	Name                string
	Quota               *QuotaSpec
	TPUQuota            int
	CPUQuota            *int
	MemGiQuota          *int
	FlavorName          string
	CohortName          string
	QueueingStrategy    string
	WithinCQ            string
	ReclaimWithinCohort string
	FairSharingWeight   string
	AdmissionChecks     []string
	AdmissionMode       string
}

// MakeClusterQueue builds a ClusterQueue object matching mk_helpers.make_cluster_queue.
func MakeClusterQueue(opts ClusterQueueOptions) common.OrderedObj {
	tpuQ := opts.TPUQuota
	cpuQ := 256
	memQ := 1024
	if opts.Quota != nil {
		tpuQ = opts.Quota.TPU
		cpuQ = opts.Quota.CPU
		memQ = opts.Quota.MemGi
	}
	if opts.CPUQuota != nil {
		cpuQ = *opts.CPUQuota
	}
	if opts.MemGiQuota != nil {
		memQ = *opts.MemGiQuota
	}
	flavorName := opts.FlavorName
	if flavorName == "" {
		flavorName = DefaultFlavor
	}
	queueingStrategy := opts.QueueingStrategy
	if queueingStrategy == "" {
		queueingStrategy = "BestEffortFIFO"
	}
	withinCQ := opts.WithinCQ
	if withinCQ == "" {
		withinCQ = "Never"
	}
	reclaim := opts.ReclaimWithinCohort
	if reclaim == "" {
		reclaim = "Never"
	}

	spec := common.Obj(
		common.K("namespaceSelector", common.Obj()),
		common.K("queueingStrategy", queueingStrategy),
		common.K("preemption", common.Obj(
			common.K("withinClusterQueue", withinCQ),
			common.K("reclaimWithinCohort", reclaim),
		)),
		common.K("resourceGroups", []common.OrderedObj{
			resourceGroup(tpuQ, cpuQ, memQ, flavorName),
		}),
	)
	if opts.CohortName != "" {
		spec.Set("cohortName", opts.CohortName)
	}
	if opts.FairSharingWeight != "" {
		spec.Set("fairSharing", common.Obj(common.K("weight", opts.FairSharingWeight)))
	}
	if len(opts.AdmissionChecks) > 0 {
		acs := make([]common.OrderedObj, len(opts.AdmissionChecks))
		for i, ac := range opts.AdmissionChecks {
			acs[i] = common.Obj(common.K("name", ac))
		}
		spec.Set("admissionChecksStrategy", common.Obj(common.K("admissionChecks", acs)))
	}
	if opts.AdmissionMode != "" {
		spec.Set("admissionScope", common.Obj(common.K("admissionMode", opts.AdmissionMode)))
	}
	return kueueObject("ClusterQueue", "cq", opts.Name, common.K("spec", spec))
}

// MakeLocalQueue builds a LocalQueue object in DefaultNS.
func MakeLocalQueue(name, clusterQueue, fairSharingWeight string) common.OrderedObj {
	spec := common.Obj(common.K("clusterQueue", clusterQueue))
	if fairSharingWeight != "" {
		spec.Set("fairSharing", common.Obj(common.K("weight", fairSharingWeight)))
	}
	return common.Obj(
		common.K("apiVersion", KueueAPIVersion),
		common.K("kind", "LocalQueue"),
		common.K("metadata", common.Obj(
			common.K("name", name),
			common.K("namespace", DefaultNS),
			common.K("uid", common.DetUID(fmt.Sprintf("lq:%s/%s", DefaultNS, name))),
		)),
		common.K("spec", spec),
	)
}

// MakeMultiKueueCluster builds a MultiKueueCluster object, with optional cluster-outage annotation.
func MakeMultiKueueCluster(clusterName string, outage *bool) common.OrderedObj {
	obj := kueueObject("MultiKueueCluster", "mkc", clusterName, common.K("spec", common.Obj(
		common.K("clusterSource", common.Obj(
			common.K("kubeConfig", common.Obj(
				common.K("location", fmt.Sprintf("multikueue-%s-kubeconfig", clusterName)),
				common.K("locationType", "Secret"),
			)),
		)),
	)))
	if outage != nil {
		val := "false"
		if *outage {
			val = "true"
		}
		meta, _ := obj.GetObj("metadata")
		meta.Set("annotations", common.Obj(common.K("kueue-optimizer.gke.io/cluster-outage", val)))
		obj.Set("metadata", meta)
	}
	return obj
}

// MakeMultiKueueConfig builds a MultiKueueConfig object.
func MakeMultiKueueConfig(name string, clusters []string) common.OrderedObj {
	c := make([]string, len(clusters))
	copy(c, clusters)
	return kueueObject("MultiKueueConfig", "mkcfg", name, common.K("spec", common.Obj(
		common.K("clusters", c),
	)))
}

// MakeAdmissionCheck builds a MultiKueue AdmissionCheck object.
func MakeAdmissionCheck(name, configName string) common.OrderedObj {
	if name == "" {
		name = DefaultACName
	}
	if configName == "" {
		configName = DefaultMKCfgName
	}
	return kueueObject("AdmissionCheck", "ac", name, common.K("spec", common.Obj(
		common.K("controllerName", MultiKueueController),
		common.K("parameters", common.Obj(
			common.K("apiGroup", "kueue.x-k8s.io"),
			common.K("kind", "MultiKueueConfig"),
			common.K("name", configName),
		)),
	)))
}

// -------------------------------------------------------------------------------------------------
// Standard per-cluster infra
// -------------------------------------------------------------------------------------------------

func sharedKueueObjects(withTopology bool, flavorName, accelLabel string, pcs []PriorityClassDef) []common.OrderedObj {
	if pcs == nil {
		pcs = DefaultPriorityClasses
	}
	objs := make([]common.OrderedObj, 0, 3+len(pcs))
	objs = append(objs, MakeNamespace())
	if withTopology {
		objs = append(objs, MakeTopology())
	}
	objs = append(objs, MakeFlavor(flavorName, withTopology, accelLabel))
	for _, pc := range pcs {
		objs = append(objs, MakePriorityClass(pc.Name, pc.Value))
	}
	return objs
}

// WorkerInfraOptions configures AddWorkerBaseInfra and AddStandardWorkerInfra.
type WorkerInfraOptions struct {
	NumNodes         int
	WithTopology     bool
	FlavorName       string
	AccelLabel       string
	CQName           string
	LQName           string
	CQQuotaNodes     *int
	QueueingStrategy string
	WithinCQ         string
	PriorityClasses  []PriorityClassDef
	ConfigObj        *common.OrderedObj
}

// AddWorkerBaseInfra adds a worker's Nodes and shared Kueue prerequisites.
func AddWorkerBaseInfra(worker *ClusterEvents, opts WorkerInfraOptions) {
	if opts.ConfigObj != nil {
		worker.AddInfra(*opts.ConfigObj)
	}
	objs := make([]common.OrderedObj, 0, opts.NumNodes+4+len(opts.PriorityClasses))
	for i := range opts.NumNodes {
		objs = append(objs, MakeNode(worker, i, opts.WithTopology, opts.AccelLabel))
	}
	objs = append(objs, sharedKueueObjects(opts.WithTopology, opts.FlavorName, opts.AccelLabel, opts.PriorityClasses)...)
	worker.AddInfra(objs...)
}

// AddStandardWorkerInfra adds worker base infra plus one ClusterQueue / LocalQueue pair.
func AddStandardWorkerInfra(worker *ClusterEvents, opts WorkerInfraOptions) {
	AddWorkerBaseInfra(worker, opts)
	cqName := opts.CQName
	if cqName == "" {
		cqName = DefaultCQ
	}
	lqName := opts.LQName
	if lqName == "" {
		lqName = DefaultLQ
	}
	quotaNodes := opts.NumNodes
	if opts.CQQuotaNodes != nil {
		quotaNodes = *opts.CQQuotaNodes
	}
	q := NodeQuota(quotaNodes)
	worker.AddInfra(
		MakeClusterQueue(ClusterQueueOptions{
			Name:             cqName,
			Quota:            &q,
			FlavorName:       opts.FlavorName,
			QueueingStrategy: opts.QueueingStrategy,
			WithinCQ:         opts.WithinCQ,
		}),
		MakeLocalQueue(lqName, cqName, ""),
	)
}

// ManagerInfraOptions configures AddManagerBaseInfra and AddStandardManagerInfra.
type ManagerInfraOptions struct {
	TPUQuota         int
	WithTopology     bool
	QueueingStrategy string
	WithinCQ         string
	PriorityClasses  []PriorityClassDef
	ConfigObj        *common.OrderedObj
}

// AddManagerBaseInfra adds management Kueue prerequisites and default MultiKueue wiring.
func AddManagerBaseInfra(management *ClusterEvents, workerNames []string, opts ManagerInfraOptions) {
	if opts.ConfigObj != nil {
		management.AddInfra(*opts.ConfigObj)
	}
	objs := sharedKueueObjects(opts.WithTopology, DefaultFlavor, DefaultAccelLabel, opts.PriorityClasses)
	for _, wn := range workerNames {
		objs = append(objs, MakeMultiKueueCluster(wn, nil))
	}
	objs = append(objs, MakeMultiKueueConfig(DefaultMKCfgName, workerNames), MakeAdmissionCheck("", ""))
	management.AddInfra(objs...)
}

// AddStandardManagerInfra adds management base infra plus the default cq-mk / lq-mk pair.
func AddStandardManagerInfra(management *ClusterEvents, workerNames []string, opts ManagerInfraOptions) {
	AddManagerBaseInfra(management, workerNames, opts)
	management.AddInfra(
		MakeClusterQueue(ClusterQueueOptions{
			Name:             DefaultCQ,
			TPUQuota:         opts.TPUQuota,
			CPUQuota:         common.IntPtr(ManagerCQCPUQuota),
			MemGiQuota:       common.IntPtr(ManagerCQMemGiQuota),
			QueueingStrategy: opts.QueueingStrategy,
			WithinCQ:         opts.WithinCQ,
			AdmissionChecks:  []string{DefaultACName},
		}),
		MakeLocalQueue(DefaultLQ, DefaultCQ, ""),
	)
}

// NodeFailureOptions configures AddNodeFailure.
type NodeFailureOptions struct {
	OffsetSec    float64
	TaintKey     string
	TaintEffect  string
	MarkNotReady *bool // Defaults to true when nil.
}

// AddNodeFailure replays an Update event at OffsetSec that marks a worker node
// unschedulable, appends a taint, and optionally marks it Ready=False.
func AddNodeFailure(worker *ClusterEvents, node int, opts NodeFailureOptions) {
	name := worker.NodeName(node)
	var prior *common.OrderedObj
	for i := len(worker.Infra) - 1; i >= 0; i-- {
		pl, ok := worker.Infra[i].GetObj("payload")
		if !ok || pl.GetString("kind") != "Node" {
			continue
		}
		meta, ok := pl.GetObj("metadata")
		if ok && meta.GetString("name") == name {
			prior = &pl
			break
		}
	}
	if prior == nil {
		panic(fmt.Sprintf("%s: cannot fail node %q before the worker's infra defines it", worker.Name, name))
	}
	failed := prior.DeepClone()
	spec, ok := failed.GetObj("spec")
	if !ok {
		spec = common.Obj()
	} else {
		spec = spec.Clone()
	}
	spec.Set("unschedulable", true)

	var taints []common.OrderedObj
	if rawTaints, hasT := spec.Get("taints"); hasT && rawTaints != nil {
		if existing, ok := rawTaints.([]common.OrderedObj); ok {
			for _, t := range existing {
				taints = append(taints, t.Clone())
			}
		}
	}
	newTaint := common.Obj(
		common.K("key", opts.TaintKey),
		common.K("effect", opts.TaintEffect),
	)
	alreadyPresent := false
	for _, t := range taints {
		if common.EqualOrderedObj(t, newTaint) {
			alreadyPresent = true
			break
		}
	}
	if !alreadyPresent {
		taints = append(taints, newTaint)
	}
	spec.Set("taints", taints)
	failed.Set("spec", spec)

	markNotReady := true
	if opts.MarkNotReady != nil {
		markNotReady = *opts.MarkNotReady
	}
	if markNotReady {
		meta, _ := failed.GetObj("metadata")
		anns, _ := meta.GetObj("annotations")
		anns.Set("kueue-optimizer.gke.io/node-failed", "true")
		meta.Set("annotations", anns)
		failed.Set("metadata", meta)

		status, _ := failed.GetObj("status")
		status.Set("conditions", []common.OrderedObj{common.ReadyConditionBool(false, nil)})
		failed.Set("status", status)
	}
	worker.AddInfraAt(opts.OffsetSec, "Update", failed)
}
