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
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

const maxFederationPoolWorkers = 8

// PlaceholderWorkerKubeconfigTemplate is embedded in dry-run MultiKueue worker Secrets.
const PlaceholderWorkerKubeconfigTemplate = "apiVersion: v1\n" +
	"kind: Config\n" +
	"clusters:\n" +
	"- cluster:\n" +
	"    certificate-authority-data: <worker-ca-cert-populated-at-runtime>\n" +
	"    server: https://kwok-kube-apiserver.%s.svc:6443\n" +
	"  name: kwok-%s\n" +
	"contexts:\n" +
	"- context:\n" +
	"    cluster: kwok-%s\n" +
	"    user: kwok-%s-admin\n" +
	"  name: kwok-%s\n" +
	"current-context: kwok-%s\n" +
	"users:\n" +
	"- name: kwok-%s-admin\n" +
	"  user:\n" +
	"    client-certificate-data: <worker-admin-cert-populated-at-runtime>\n" +
	"    client-key-data: <worker-admin-key-populated-at-runtime>\n"

func formatPlaceholderWorkerKubeconfig(chamberNamespace string) string {
	return fmt.Sprintf(
		PlaceholderWorkerKubeconfigTemplate,
		chamberNamespace, chamberNamespace, chamberNamespace,
		chamberNamespace, chamberNamespace, chamberNamespace, chamberNamespace,
	)
}

func sha256Prefix8(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])[:8]
}

// DefaultWorkerSecretName returns a valid <= 63-char DNS-label Secret name for a worker cluster.
func DefaultWorkerSecretName(clusterName string) (string, error) {
	candidate := fmt.Sprintf("multikueue-%s-kubeconfig", clusterName)
	if len(candidate) <= 63 && !strings.ContainsRune(candidate, '.') {
		return schema.ValidateDNSLabel(candidate, fmt.Sprintf("worker '%s' secret name", clusterName))
	}
	digest := sha256Prefix8(clusterName)
	shortBase := schema.SanitizeK8sName(clusterName, 44)
	return schema.ValidateDNSLabel(fmt.Sprintf("mk-%s-%s-kc", shortBase, digest), fmt.Sprintf("worker '%s' secret name", clusterName))
}

// ManagerChamberNamespace returns a valid <= 63-char DNS-label chamber namespace for the manager.
func ManagerChamberNamespace(prefix string) (string, error) {
	raw := prefix + "-mgr"
	if len(raw) <= 63 {
		return schema.ValidateDNSLabel(raw, "manager namespace")
	}
	digest := sha256Prefix8(prefix)
	shortP := schema.SanitizeK8sName(prefix, 63-1-len(digest)-4)
	return schema.ValidateDNSLabel(fmt.Sprintf("%s-%s-mgr", shortP, digest), "manager namespace")
}

// WorkerChamberNamespace returns a valid <= 63-char DNS-label chamber namespace for a worker.
func WorkerChamberNamespace(prefix, clusterName string) (string, error) {
	raw := prefix + "-" + clusterName
	if len(raw) <= 63 && !strings.ContainsRune(raw, '.') {
		return schema.ValidateDNSLabel(raw, fmt.Sprintf("worker '%s' chamber namespace", clusterName))
	}
	var digest, effPrefix string
	if len(prefix) > 52 {
		digest = sha256Prefix8(prefix + "/" + clusterName)
		effPrefix = schema.SanitizeK8sName(prefix, 40)
	} else {
		digest = sha256Prefix8(clusterName)
		effPrefix = prefix
	}
	maxClusterPart := max(1, 63-len(effPrefix)-1-1-len(digest))
	shortC := schema.SanitizeK8sName(clusterName, maxClusterPart)
	return schema.ValidateDNSLabel(fmt.Sprintf("%s-%s-%s", effPrefix, shortC, digest), fmt.Sprintf("worker '%s' chamber namespace", clusterName))
}

// AllocateFederationPortsOptions configures AllocateFederationPorts.
type AllocateFederationPortsOptions struct {
	ManagerNamespace   string
	WorkerNamespaces   []string
	BasePort           int
	BasePrometheusPort *int
	BaseRegistryPort   *int
}

// AllocateFederationPorts derives and collision-checks [apiserver, prometheus, registry] ports
// for manager and all worker chambers.
func AllocateFederationPorts(opts AllocateFederationPortsOptions) ([3]int, [][3]int, error) {
	basePort := opts.BasePort
	if basePort == 0 {
		basePort = schema.DefaultAPIServerPort
	}
	mgrAPIPort, err := schema.ValidateTCPPort(basePort, "Manager apiserver")
	if err != nil {
		return [3]int{}, nil, err
	}
	rawPromPort, err := schema.ComputePrometheusPort(mgrAPIPort, opts.BasePrometheusPort)
	if err != nil {
		return [3]int{}, nil, err
	}
	mgrPromPort, err := schema.ValidateTCPPort(rawPromPort, "Manager Prometheus")
	if err != nil {
		return [3]int{}, nil, err
	}
	mgrRegPort, err := schema.ComputeRegistryPort(mgrAPIPort, opts.BaseRegistryPort)
	if err != nil {
		return [3]int{}, nil, err
	}

	promExplicit := opts.BasePrometheusPort != nil ||
		(mgrAPIPort == schema.DefaultAPIServerPort && strings.TrimSpace(os.Getenv("LOCAL_PROMETHEUS_PORT")) != "")
	regExplicit := opts.BaseRegistryPort != nil ||
		(mgrAPIPort == schema.DefaultAPIServerPort && strings.TrimSpace(os.Getenv("LOCAL_REGISTRY_PORT")) != "")

	const promSpan = 65535 - 1024 + 1
	const regSpan = schema.NodePortMax - schema.NodePortMin + 1

	seenPorts := map[int]string{}
	claimPort := func(port int, owner string) error {
		if prev, exists := seenPorts[port]; exists {
			return fmt.Errorf(
				"port collision across MultiKueue federation: port %d is assigned to both %q and %q. "+
					"Adjust --base-port / --base-prometheus-port / --base-registry-port",
				port, prev, owner,
			)
		}
		seenPorts[port] = owner
		return nil
	}

	if err := claimPort(mgrAPIPort, opts.ManagerNamespace+" apiserver"); err != nil {
		return [3]int{}, nil, err
	}
	if err := claimPort(mgrPromPort, opts.ManagerNamespace+" prometheus"); err != nil {
		return [3]int{}, nil, err
	}
	if err := claimPort(mgrRegPort, opts.ManagerNamespace+" registry"); err != nil {
		return [3]int{}, nil, err
	}

	workerPorts := make([][3]int, 0, len(opts.WorkerNamespaces))
	for i, wNS := range opts.WorkerNamespaces {
		idx := i + 1
		wAPIPort, err := schema.ValidateTCPPort(mgrAPIPort+idx, fmt.Sprintf("Worker %d apiserver", idx))
		if err != nil {
			return [3]int{}, nil, err
		}
		var wPromPort int
		if promExplicit {
			p := mgrPromPort + idx
			rawWProm, err := schema.ComputePrometheusPort(wAPIPort, &p)
			if err != nil {
				return [3]int{}, nil, err
			}
			wPromPort, err = schema.ValidateTCPPort(rawWProm, fmt.Sprintf("Worker %d Prometheus", idx))
			if err != nil {
				return [3]int{}, nil, err
			}
		} else {
			wPromPort = 1024 + ((mgrPromPort-1024+idx)%promSpan+promSpan)%promSpan
		}

		var wRegPort int
		if regExplicit {
			r := mgrRegPort + idx
			wRegPort, err = schema.ComputeRegistryPort(wAPIPort, &r)
			if err != nil {
				return [3]int{}, nil, err
			}
		} else {
			wRegPort = schema.NodePortMin + ((mgrRegPort-schema.NodePortMin+idx)%regSpan+regSpan)%regSpan
		}

		if err := claimPort(wAPIPort, wNS+" apiserver"); err != nil {
			return [3]int{}, nil, err
		}
		if err := claimPort(wPromPort, wNS+" prometheus"); err != nil {
			return [3]int{}, nil, err
		}
		if err := claimPort(wRegPort, wNS+" registry"); err != nil {
			return [3]int{}, nil, err
		}
		workerPorts = append(workerPorts, [3]int{wAPIPort, wPromPort, wRegPort})
	}
	return [3]int{mgrAPIPort, mgrPromPort, mgrRegPort}, workerPorts, nil
}

// WorkerChamberSpec defines topology and simulated node capacity for one MultiKueue worker chamber.
type WorkerChamberSpec struct {
	ClusterName      string
	ChamberNamespace string
	APIServerPort    int
	PrometheusPort   int
	RegistryPort     int
	SecretName       string
	NodeCount        int
	NodeCPU          int
	NodeMemoryGB     int
	NodePods         int
}

// TotalCPU returns total CPU cores across all simulated nodes on this worker.
func (w WorkerChamberSpec) TotalCPU() int { return w.NodeCount * w.NodeCPU }

// TotalMemoryGB returns total memory GiB across all simulated nodes on this worker.
func (w WorkerChamberSpec) TotalMemoryGB() int { return w.NodeCount * w.NodeMemoryGB }

// TotalPods returns total pod capacity across all simulated nodes on this worker.
func (w WorkerChamberSpec) TotalPods() int { return w.NodeCount * w.NodePods }

// MultiKueueTopology specifies 1 management chamber + N worker chambers.
type MultiKueueTopology struct {
	ManagerNamespace      string
	ManagerAPIServerPort  int
	ManagerPrometheusPort int
	ManagerRegistryPort   int
	Workers               []WorkerChamberSpec
	WorkloadNamespace     string
	ResourceFlavorName    string
	ClusterQueueName      string
	LocalQueueName        string
	AdmissionCheckName    string
	MultiKueueConfigName  string
	QueueingStrategy      string
	RegistryPortExplicit  bool
}

// WorkerCount returns the number of worker chambers.
func (t *MultiKueueTopology) WorkerCount() int { return len(t.Workers) }

// TotalCPU returns aggregate CPU cores across all worker chambers.
func (t *MultiKueueTopology) TotalCPU() int {
	sum := 0
	for _, w := range t.Workers {
		sum += w.TotalCPU()
	}
	return sum
}

// TotalMemoryGB returns aggregate memory GiB across all worker chambers.
func (t *MultiKueueTopology) TotalMemoryGB() int {
	sum := 0
	for _, w := range t.Workers {
		sum += w.TotalMemoryGB()
	}
	return sum
}

// TotalPods returns aggregate pod capacity across all worker chambers.
func (t *MultiKueueTopology) TotalPods() int {
	sum := 0
	for _, w := range t.Workers {
		sum += w.TotalPods()
	}
	return sum
}

// MinWorkerCPU returns the minimum total CPU across worker chambers.
func (t *MultiKueueTopology) MinWorkerCPU() int {
	if len(t.Workers) == 0 {
		return 0
	}
	m := t.Workers[0].TotalCPU()
	for _, w := range t.Workers[1:] {
		if c := w.TotalCPU(); c < m {
			m = c
		}
	}
	return m
}

// MinWorkerMemoryGB returns the minimum total memory GiB across worker chambers.
func (t *MultiKueueTopology) MinWorkerMemoryGB() int {
	if len(t.Workers) == 0 {
		return 0
	}
	m := t.Workers[0].TotalMemoryGB()
	for _, w := range t.Workers[1:] {
		if c := w.TotalMemoryGB(); c < m {
			m = c
		}
	}
	return m
}

// MinWorkerPods returns the minimum total pod capacity across worker chambers.
func (t *MultiKueueTopology) MinWorkerPods() int {
	if len(t.Workers) == 0 {
		return 0
	}
	m := t.Workers[0].TotalPods()
	for _, w := range t.Workers[1:] {
		if c := w.TotalPods(); c < m {
			m = c
		}
	}
	return m
}

// MultiKueueTopologyOptions configures BuildMultiKueueTopology.
type MultiKueueTopologyOptions struct {
	WorkerCount          int
	NamespacePrefix      string
	ManagerNamespace     string
	WorkerNamespaces     []string
	WorkerClusterNames   []string
	BasePort             int
	BasePrometheusPort   *int
	BaseRegistryPort     *int
	NodesPerWorker       int
	NodeCPU              int
	NodeMemoryGB         int
	NodePods             int
	WorkloadNamespace    string
	ResourceFlavorName   string
	ClusterQueueName     string
	LocalQueueName       string
	AdmissionCheckName   string
	MultiKueueConfigName string
	QueueingStrategy     string
}

// BuildMultiKueueTopology constructs and validates a 1-manager + N-worker MultiKueueTopology.
func BuildMultiKueueTopology(opts MultiKueueTopologyOptions) (*MultiKueueTopology, error) {
	if opts.WorkerCount < 1 {
		return nil, fmt.Errorf("worker_count must be >= 1, got %d", opts.WorkerCount)
	}
	nodesPerWorker := opts.NodesPerWorker
	if nodesPerWorker == 0 {
		nodesPerWorker = 8
	}
	nodeCPU := opts.NodeCPU
	if nodeCPU == 0 {
		nodeCPU = 4
	}
	nodeMemGB := opts.NodeMemoryGB
	if nodeMemGB == 0 {
		nodeMemGB = 16
	}
	nodePods := opts.NodePods
	if nodePods == 0 {
		nodePods = 110
	}
	if nodesPerWorker < 1 || nodeCPU < 1 || nodeMemGB < 1 || nodePods < 1 {
		return nil, fmt.Errorf("worker node geometry must have positive nodes_per_worker, node_cpu, node_memory_gb, and node_pods")
	}

	prefix := opts.NamespacePrefix
	if prefix == "" {
		prefix = schema.DefaultMultiKueueNamespacePrefix
	}
	cleanPrefix, err := schema.ValidateDNSLabel(prefix, "namespace prefix")
	if err != nil {
		return nil, err
	}

	var mgrNS string
	if strings.TrimSpace(opts.ManagerNamespace) != "" {
		mgrNS, err = schema.ValidateDNSLabel(opts.ManagerNamespace, "manager namespace")
	} else {
		mgrNS, err = ManagerChamberNamespace(cleanPrefix)
	}
	if err != nil {
		return nil, err
	}

	defOr := func(v, d string) string {
		if strings.TrimSpace(v) == "" {
			return d
		}
		return v
	}
	wlNS, err := schema.ValidateDNSLabel(defOr(opts.WorkloadNamespace, "ai-lab"), "workload namespace")
	if err != nil {
		return nil, err
	}
	rfName, err := schema.ValidateDNSLabel(defOr(opts.ResourceFlavorName, schema.DefaultFlavorName), "resource flavor name")
	if err != nil {
		return nil, err
	}
	cqName, err := schema.ValidateDNSLabel(defOr(opts.ClusterQueueName, "ai-lab-cq"), "cluster queue name")
	if err != nil {
		return nil, err
	}
	lqName, err := schema.ValidateDNSLabel(defOr(opts.LocalQueueName, "ai-lab-lq"), "local queue name")
	if err != nil {
		return nil, err
	}
	acName, err := schema.ValidateDNSLabel(defOr(opts.AdmissionCheckName, schema.DefaultMultiKueueAdmissionCheckName), "admission check name")
	if err != nil {
		return nil, err
	}
	cfgName, err := schema.ValidateDNSLabel(defOr(opts.MultiKueueConfigName, schema.DefaultMultiKueueConfigName), "MultiKueueConfig name")
	if err != nil {
		return nil, err
	}
	normStrategy, err := schema.NormalizeQueueingStrategy(defOr(opts.QueueingStrategy, "StrictFIFO"))
	if err != nil {
		return nil, err
	}

	if opts.WorkerNamespaces != nil && len(opts.WorkerNamespaces) != opts.WorkerCount {
		return nil, fmt.Errorf("expected %d worker namespace(s), got %d: %v", opts.WorkerCount, len(opts.WorkerNamespaces), opts.WorkerNamespaces)
	}
	if opts.WorkerClusterNames != nil && len(opts.WorkerClusterNames) != opts.WorkerCount {
		return nil, fmt.Errorf("expected %d worker cluster name(s), got %d: %v", opts.WorkerCount, len(opts.WorkerClusterNames), opts.WorkerClusterNames)
	}

	padWidth := 2
	if opts.WorkerCount >= 100 {
		padWidth = 3
	}
	type wMeta struct {
		cluster string
		ns      string
		secret  string
	}
	workerMetas := make([]wMeta, 0, opts.WorkerCount)
	workerNSList := make([]string, 0, opts.WorkerCount)
	seenNS := map[string]bool{mgrNS: true}
	seenClusters := map[string]bool{}

	for idx := 1; idx <= opts.WorkerCount; idx++ {
		cRaw := fmt.Sprintf("worker-%0*d", padWidth, idx)
		if opts.WorkerClusterNames != nil {
			cRaw = opts.WorkerClusterNames[idx-1]
		}
		cName, err := schema.ValidateDNSSubdomain(cRaw, fmt.Sprintf("worker-%d cluster name", idx))
		if err != nil {
			return nil, err
		}
		if schema.ReservedWorkerClusterNames[cName] {
			return nil, fmt.Errorf("worker cluster name %q is reserved for the management cluster", cName)
		}
		if seenClusters[cName] {
			return nil, fmt.Errorf("duplicate worker cluster name: %q", cName)
		}
		seenClusters[cName] = true

		var wNS string
		if opts.WorkerNamespaces != nil {
			wNS, err = schema.ValidateDNSLabel(opts.WorkerNamespaces[idx-1], fmt.Sprintf("worker-%d chamber namespace", idx))
		} else {
			wNS, err = WorkerChamberNamespace(cleanPrefix, fmt.Sprintf("worker-%0*d", padWidth, idx))
		}
		if err != nil {
			return nil, err
		}
		if seenNS[wNS] {
			return nil, fmt.Errorf("duplicate chamber namespace across federation: %q", wNS)
		}
		seenNS[wNS] = true

		secName, err := DefaultWorkerSecretName(cName)
		if err != nil {
			return nil, err
		}
		workerMetas = append(workerMetas, wMeta{cluster: cName, ns: wNS, secret: secName})
		workerNSList = append(workerNSList, wNS)
	}

	mgrPorts, workerPorts, err := AllocateFederationPorts(AllocateFederationPortsOptions{
		ManagerNamespace:   mgrNS,
		WorkerNamespaces:   workerNSList,
		BasePort:           opts.BasePort,
		BasePrometheusPort: opts.BasePrometheusPort,
		BaseRegistryPort:   opts.BaseRegistryPort,
	})
	if err != nil {
		return nil, err
	}

	workers := make([]WorkerChamberSpec, len(workerMetas))
	for i, wm := range workerMetas {
		workers[i] = WorkerChamberSpec{
			ClusterName:      wm.cluster,
			ChamberNamespace: wm.ns,
			APIServerPort:    workerPorts[i][0],
			PrometheusPort:   workerPorts[i][1],
			RegistryPort:     workerPorts[i][2],
			SecretName:       wm.secret,
			NodeCount:        nodesPerWorker,
			NodeCPU:          nodeCPU,
			NodeMemoryGB:     nodeMemGB,
			NodePods:         nodePods,
		}
	}

	return &MultiKueueTopology{
		ManagerNamespace:      mgrNS,
		ManagerAPIServerPort:  mgrPorts[0],
		ManagerPrometheusPort: mgrPorts[1],
		ManagerRegistryPort:   mgrPorts[2],
		Workers:               workers,
		WorkloadNamespace:     wlNS,
		ResourceFlavorName:    rfName,
		ClusterQueueName:      cqName,
		LocalQueueName:        lqName,
		AdmissionCheckName:    acName,
		MultiKueueConfigName:  cfgName,
		QueueingStrategy:      normStrategy,
		RegistryPortExplicit:  opts.BaseRegistryPort != nil,
	}, nil
}

func buildChamberQueueBundleDocs(
	topology *MultiKueueTopology,
	totalCPU, totalMemoryGB, totalPods int,
	enableFairSharing bool,
	fairSharingWeight any,
	admissionChecks []string,
) ([]map[string]any, error) {
	var docs []map[string]any
	if topology.WorkloadNamespace != "default" {
		docs = append(docs, BuildNamespaceManifest(topology.WorkloadNamespace, schema.MultiKueuePartOfLabelValue, false, nil))
	}
	docs = append(docs, BuildResourceFlavorManifest(topology.ResourceFlavorName, nil))
	cqDoc, err := BuildClusterQueueManifest(ClusterQueueOptions{
		Name:       topology.ClusterQueueName,
		FlavorName: topology.ResourceFlavorName,
		Resources: []ClusterQueueResource{
			{Name: "cpu", NominalQuota: strconv.Itoa(totalCPU)},
			{Name: "memory", NominalQuota: fmt.Sprintf("%dGi", totalMemoryGB)},
			{Name: "pods", NominalQuota: strconv.Itoa(totalPods)},
		},
		QueueingStrategy:  topology.QueueingStrategy,
		EnablePreemption:  true,
		EnableFairSharing: enableFairSharing,
		FairSharingWeight: fairSharingWeight,
		AdmissionChecks:   admissionChecks,
	})
	if err != nil {
		return nil, err
	}
	docs = append(docs, cqDoc)
	docs = append(docs, BuildLocalQueueManifest(topology.LocalQueueName, topology.WorkloadNamespace, topology.ClusterQueueName))
	return docs, nil
}

// BuildWorkerChamberManifests builds (nodeDocs, queueDocs) for a single MultiKueue worker chamber.
func BuildWorkerChamberManifests(
	topology *MultiKueueTopology,
	worker WorkerChamberSpec,
	enableFairSharing bool,
	fairSharingWeight any,
) ([]map[string]any, []map[string]any, error) {
	nodeDocs := make([]map[string]any, 0, worker.NodeCount)
	for i := 0; i < worker.NodeCount; i++ {
		nodeDocs = append(nodeDocs, BuildKWOKNodeManifest(KWOKNodeOptions{
			Name:          fmt.Sprintf("kwok-node-%d", i),
			NodeIdx:       i,
			CPU:           worker.NodeCPU,
			MemGi:         worker.NodeMemoryGB,
			Pods:          worker.NodePods,
			Role:          "agent",
			UseLegacyCIDR: true,
		}))
	}
	queueDocs, err := buildChamberQueueBundleDocs(
		topology, worker.TotalCPU(), worker.TotalMemoryGB(), worker.TotalPods(),
		enableFairSharing, fairSharingWeight, nil,
	)
	if err != nil {
		return nil, nil, err
	}
	return nodeDocs, queueDocs, nil
}

// BuildManagerChamberManifests builds (multikueueDocs, queueDocs) for the MultiKueue management chamber.
func BuildManagerChamberManifests(
	topology *MultiKueueTopology,
	workerKubeconfigs map[string]string,
	enableFairSharing bool,
	fairSharingWeight any,
) ([]map[string]any, []map[string]any, error) {
	var mkDocs []map[string]any
	clusterNames := make([]string, 0, len(topology.Workers))
	for _, w := range topology.Workers {
		clusterNames = append(clusterNames, w.ClusterName)
		kcText := ""
		if workerKubeconfigs != nil {
			kcText = workerKubeconfigs[w.ClusterName]
		}
		if kcText == "" {
			kcText = formatPlaceholderWorkerKubeconfig(w.ChamberNamespace)
		}
		mkDocs = append(mkDocs, BuildMultiKueueKubeconfigSecretManifest(w.SecretName, kcText, "kueue-system"))
		mkDocs = append(mkDocs, BuildMultiKueueClusterManifest(w.ClusterName, w.SecretName))
	}
	mkCfg, err := BuildMultiKueueConfigManifest(topology.MultiKueueConfigName, clusterNames)
	if err != nil {
		return nil, nil, err
	}
	mkDocs = append(mkDocs, mkCfg)
	mkDocs = append(mkDocs, BuildMultiKueueAdmissionCheckManifest(topology.AdmissionCheckName, topology.MultiKueueConfigName, ""))

	queueDocs, err := buildChamberQueueBundleDocs(
		topology, topology.TotalCPU(), topology.TotalMemoryGB(), topology.TotalPods(),
		enableFairSharing, fairSharingWeight, []string{topology.AdmissionCheckName},
	)
	if err != nil {
		return nil, nil, err
	}
	return mkDocs, queueDocs, nil
}
