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

// Package schema provides shared constants, schema contract definitions,
// parsers, deterministic Kubernetes YAML/JSONL utilities, and scenario indexing
// primitives for kueue-optimizer chambers and runners.
package schema

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"strings"
)

//go:embed contract.json
var ContractJSON []byte

// SchemaContract defines the shared schema contract loaded from
// contract.json (kept byte-for-byte identical to scraper/contract.json).
type SchemaContract struct {
	EventTypes               []string `json:"eventTypes"`
	ExecutionEventTypes      []string `json:"executionEventTypes"`
	WorkloadStates           []string `json:"workloadStates"`
	InterruptionReasons      []string `json:"interruptionReasons"`
	CoreSystemNamespaces     []string `json:"coreSystemNamespaces"`
	DefaultNamespace         string   `json:"defaultNamespace"`
	ChamberInfraNamespace    string   `json:"chamberInfraNamespace"`
	LeakedRuntimeAnnotations []string `json:"leakedRuntimeAnnotations"`
}

// LoadSchemaContract parses a raw contract.json payload into a SchemaContract.
func LoadSchemaContract(raw []byte) (SchemaContract, error) {
	var c SchemaContract
	if err := json.Unmarshal(raw, &c); err != nil {
		return SchemaContract{}, fmt.Errorf("failed to parse contract.json: %w", err)
	}
	return c, nil
}

func mustLoadSchemaContract(raw []byte) SchemaContract {
	c, err := LoadSchemaContract(raw)
	if err != nil {
		panic(err.Error())
	}
	return c
}

// PreservedSystemNamespaces returns the set of built-in Kubernetes, controller,
// and chamber system namespaces preserved in plaintext under anonymization.
func (c SchemaContract) PreservedSystemNamespaces() map[string]bool {
	ns := make(map[string]bool, len(c.CoreSystemNamespaces)+2)
	for _, name := range c.CoreSystemNamespaces {
		if name != "" {
			ns[name] = true
		}
	}
	if c.DefaultNamespace != "" {
		ns[c.DefaultNamespace] = true
	}
	if c.ChamberInfraNamespace != "" {
		ns[c.ChamberInfraNamespace] = true
	}
	return ns
}

// SystemNamespacesWithoutDefault returns the built-in system and chamber
// namespaces (excluding defaultNamespace).
func (c SchemaContract) SystemNamespacesWithoutDefault() map[string]bool {
	ns := make(map[string]bool, len(c.CoreSystemNamespaces)+1)
	for _, name := range c.CoreSystemNamespaces {
		if name != "" && name != c.DefaultNamespace {
			ns[name] = true
		}
	}
	if c.ChamberInfraNamespace != "" && c.ChamberInfraNamespace != c.DefaultNamespace {
		ns[c.ChamberInfraNamespace] = true
	}
	return ns
}

// LeakedRuntimeAnnotationKeys returns the lowercase set of chamber runtime
// annotation keys that must never appear in scenario traces.
func (c SchemaContract) LeakedRuntimeAnnotationKeys() map[string]bool {
	keys := make(map[string]bool, len(c.LeakedRuntimeAnnotations))
	for _, key := range c.LeakedRuntimeAnnotations {
		if lower := strings.ToLower(strings.TrimSpace(key)); lower != "" {
			keys[lower] = true
		}
	}
	return keys
}

func stringSet(items []string, extra ...string) map[string]bool {
	out := make(map[string]bool, len(items)+len(extra))
	for _, item := range items {
		out[item] = true
	}
	for _, item := range extra {
		out[item] = true
	}
	return out
}

// Contract is parsed once during package initialization from embedded contract.json.
var Contract = mustLoadSchemaContract(ContractJSON)

// Contract-derived namespace names and lookup sets.
var (
	ChamberInfraNamespace       = Contract.ChamberInfraNamespace
	DefaultInfraPodsNamespace   = ChamberInfraNamespace
	DefaultNamespace            = Contract.DefaultNamespace
	CoreSystemNamespaces        = stringSet(Contract.CoreSystemNamespaces)
	SystemNamespaces            = stringSet(Contract.CoreSystemNamespaces, Contract.DefaultNamespace)
	SatSystemNamespaces         = stringSet(Contract.CoreSystemNamespaces, Contract.ChamberInfraNamespace)
	LeakedRuntimeAnnotations    = stringSet(Contract.LeakedRuntimeAnnotations)
	ContractEventTypes          = stringSet(Contract.EventTypes)
	ContractExecutionEventTypes = stringSet(Contract.ExecutionEventTypes)
	ContractWorkloadStates      = stringSet(Contract.WorkloadStates)
	ContractInterruptionReasons = stringSet(Contract.InterruptionReasons)
)

// Core chamber and MultiKueue defaults.
const (
	DefaultChamberNamespace               = "kueue-optimizer-chamber-01"
	DefaultMultiKueueNamespacePrefix      = "kueue-optimizer-mk"
	DefaultMultiKueueAdmissionCheckName   = "multikueue-ac"
	DefaultMultiKueueConfigName           = "multikueue-cfg"
	DefaultMultiKueueWorkerLostTimeoutSec = 900.0 // 15m default in Kueue
	DefaultMultiKueueGCIntervalSec        = 60.0
	DefaultMultiKueueMinWorkerLostWallSec = 1.0
	DefaultMultiKueueMinGCIntervalWallSec = 1.0
	DefaultMultiKueueOrigin               = "multikueue"
	DefaultMultiKueueDispatcherName       = "kueue.x-k8s.io/multikueue-dispatcher-all-at-once"
	// ManagerSnapshotKey identifies the MultiKueue management cluster in snapshot and metrics maps.
	ManagerSnapshotKey = "__manager__"

	DefaultFlavorName   = "default-flavor"
	DefaultTopologyName = "default-topology"
	DefaultPauseImage   = "registry.k8s.io/pause:3.10"
	DefaultKueueImage   = "us-central1-docker.pkg.dev/k8s-staging-images/kueue/kueue:main@sha256:689c862a73a247156da7b9c8781e637dd9fad69c127a25b0e47316427c68a1eb"

	DefaultAPIServerPort       = 16443
	DefaultPrometheusBasePort  = 19090
	DefaultRegistryBasePort    = 30500
	NodePortMin                = 30000
	NodePortMax                = 32767
	DefaultRegistryMemoryLimit = "4Gi"

	DefaultResourceProfile               = "default"
	DefaultKueuePprofPort                = 6060
	DefaultScrapeInterval                = "10s"
	DefaultFallbackExecSec               = 10.0
	DefaultInterruptedDurationMultiplier = 1.5
	// MaxK8sNameLen is the safe maximum generated Kubernetes object name length (< 63-char DNS label limit).
	MaxK8sNameLen = 62

	ChamberNamespaceLabelKey   = "kueue-optimizer.gke.io/chamber"
	ChamberNamespaceLabelValue = "true"
	ChamberPartOfLabelValue    = "kueue-optimizer"
	MultiKueuePartOfLabelValue = "kueue-optimizer-multikueue"

	CABundlePlaceholder = "__KWOK_CA_BUNDLE__"
	// LegacyMetricsReaderToken is the fallback token for pre-existing chambers deployed before
	// per-chamber random token generation; new chambers generate a 256-bit random token.
	LegacyMetricsReaderToken = "kwok-metrics-reader-token"
	// MetricsTokenCSV is the legacy static token.csv fallback, bound strictly to read-only
	// nonResourceURLs /metrics via ClusterRole/kueue-metrics-reader in kueue-bootstrap.yaml.
	MetricsTokenCSV = LegacyMetricsReaderToken + ",kwok-metrics-reader,1001,\"kwok-metrics-readers\"\n"
	PKISecretName   = "kwok-pki"
)

// ComponentResourceSpec defines container requests, memory limits, optional GOMEMLIMIT,
// and (for kwok-etcd) aligned tmpfs sizeLimit and --quota-backend-bytes for a single
// chamber control-plane Deployment profile override. Hard CPU limits are intentionally
// omitted across profiles to match deploy/base/*.yaml and avoid CFS burst throttling.
type ComponentResourceSpec struct {
	Requests              map[string]string
	Limits                map[string]string
	GoMemLimit            string
	EtcdTmpfsSizeLimit    string
	EtcdQuotaBackendBytes string
}

// Shared chamber profile, manifest, CRD, integration, and label collections.
var (
	ValidResourceProfiles          = []string{"default", "small"}
	ValidComponentResourceProfiles = []string{"small", "default", "large", "xlarge"}

	// ComponentResourceProfiles defines independent sizing profiles for kwok-kube-apiserver,
	// kwok-etcd, and kueue-controller-manager so operators can size control-plane components
	// separately from the Kueue controller under evaluation.
	// Every kwok-etcd tier keeps EtcdQuotaBackendBytes < EtcdTmpfsSizeLimit and
	// GoMemLimit + EtcdTmpfsSizeLimit <= Limits["memory"] so etcd's quota alarm triggers
	// cleanly before tmpfs ENOSPC or cgroup OOMKill.
	ComponentResourceProfiles = map[string]map[string]ComponentResourceSpec{
		"kwok-kube-apiserver": {
			"small": {
				Requests:   map[string]string{"cpu": "150m", "memory": "256Mi"},
				Limits:     map[string]string{"memory": "4Gi"},
				GoMemLimit: "3GiB",
			},
			"default": {
				Requests:   map[string]string{"cpu": "1350m", "memory": "2765Mi"},
				Limits:     map[string]string{"memory": "21Gi"},
				GoMemLimit: "9GiB",
			},
			"large": {
				Requests:   map[string]string{"cpu": "4", "memory": "8Gi"},
				Limits:     map[string]string{"memory": "24Gi"},
				GoMemLimit: "18GiB",
			},
			"xlarge": {
				Requests:   map[string]string{"cpu": "8", "memory": "16Gi"},
				Limits:     map[string]string{"memory": "32Gi"},
				GoMemLimit: "26GiB",
			},
		},
		"kwok-etcd": {
			"small": {
				Requests:              map[string]string{"cpu": "100m", "memory": "128Mi"},
				Limits:                map[string]string{"memory": "2Gi"},
				GoMemLimit:            "768MiB",
				EtcdTmpfsSizeLimit:    "1Gi",
				EtcdQuotaBackendBytes: "805306368", // 768MiB (< 1Gi tmpfs; 768MiB + 1Gi < 2Gi limit)
			},
			"default": {
				Requests:              map[string]string{"cpu": "675m", "memory": "1382Mi"},
				Limits:                map[string]string{"memory": "11059Mi"},
				GoMemLimit:            "3GiB",
				EtcdTmpfsSizeLimit:    "6Gi",
				EtcdQuotaBackendBytes: "5368709120", // 5GiB (< 6Gi tmpfs; 3GiB + 6Gi < 11059Mi limit)
			},
			"large": {
				Requests:              map[string]string{"cpu": "2", "memory": "4Gi"},
				Limits:                map[string]string{"memory": "16Gi"},
				GoMemLimit:            "5GiB",
				EtcdTmpfsSizeLimit:    "9Gi",
				EtcdQuotaBackendBytes: "8589934592", // 8GiB (< 9Gi tmpfs; 5GiB + 9Gi < 16Gi limit)
			},
			"xlarge": {
				Requests:              map[string]string{"cpu": "4", "memory": "8Gi"},
				Limits:                map[string]string{"memory": "24Gi"},
				GoMemLimit:            "8GiB",
				EtcdTmpfsSizeLimit:    "12Gi",
				EtcdQuotaBackendBytes: "10737418240", // 10GiB (< 12Gi tmpfs; 8GiB + 12Gi < 24Gi limit)
			},
		},
		"kueue-controller-manager": {
			"small": {
				Requests:   map[string]string{"cpu": "100m", "memory": "128Mi"},
				Limits:     map[string]string{"memory": "4Gi"},
				GoMemLimit: "2GiB",
			},
			"default": {
				Requests:   map[string]string{"cpu": "1350m", "memory": "1382Mi"},
				Limits:     map[string]string{"memory": "11059Mi"},
				GoMemLimit: "2560MiB",
			},
			"large": {
				Requests:   map[string]string{"cpu": "4", "memory": "4Gi"},
				Limits:     map[string]string{"memory": "16Gi"},
				GoMemLimit: "12GiB",
			},
			"xlarge": {
				Requests:   map[string]string{"cpu": "8", "memory": "8Gi"},
				Limits:     map[string]string{"memory": "24Gi"},
				GoMemLimit: "18GiB",
			},
		},
	}

	// SmallChamberResourceRequests defines compact per-deployment container resource
	// requests for constrained host clusters (750m CPU / 1,216Mi RAM per chamber).
	SmallChamberResourceRequests = map[string]map[string]string{
		"kwok-etcd":                    {"cpu": "100m", "memory": "128Mi"},
		"kwok-kube-apiserver":          {"cpu": "150m", "memory": "256Mi"},
		"kwok-kube-controller-manager": {"cpu": "75m", "memory": "128Mi"},
		"kwok-kube-scheduler":          {"cpu": "75m", "memory": "128Mi"},
		"kwok-controller":              {"cpu": "75m", "memory": "128Mi"},
		"jobset-controller-manager":    {"cpu": "100m", "memory": "128Mi"},
		"kueue-controller-manager":     {"cpu": "100m", "memory": "128Mi"},
		"prometheus":                   {"cpu": "50m", "memory": "128Mi"},
		"kwok-registry":                {"cpu": "25m", "memory": "64Mi"},
	}

	// SmallSinglePodChamberContainerRequests defines compact per-container resource requests
	// for Deployment/kwok-chamber under --single-pod --resource-profile small (850m / 1,344Mi).
	SmallSinglePodChamberContainerRequests = map[string]map[string]string{
		"etcd":                    {"cpu": "100m", "memory": "128Mi"},
		"kube-apiserver":          {"cpu": "150m", "memory": "256Mi"},
		"kube-controller-manager": {"cpu": "75m", "memory": "128Mi"},
		"kube-scheduler":          {"cpu": "75m", "memory": "128Mi"},
		"kwok-controller":         {"cpu": "75m", "memory": "128Mi"},
		"jobset":                  {"cpu": "100m", "memory": "128Mi"},
		"manager":                 {"cpu": "100m", "memory": "128Mi"},
		"prometheus":              {"cpu": "50m", "memory": "128Mi"},
		"registry":                {"cpu": "25m", "memory": "64Mi"},
		"testrunner":              {"cpu": "100m", "memory": "128Mi"},
	}

	DefaultFairSharingPreemptionStrategies = []string{
		"LessThanOrEqualToFinalShare",
		"LessThanInitialShare",
	}

	// ReservedWorkerClusterNames holds names reserved for the MultiKueue management cluster.
	ReservedWorkerClusterNames = map[string]bool{
		"management": true,
		"manager":    true,
	}

	PKIRequiredKeys = []string{
		"ca.crt",
		"ca.key",
		"admin.crt",
		"admin.key",
		"kubeconfig",
		"external-kubeconfig",
	}

	CABundleManifestFiles = []string{
		"jobset-bootstrap.yaml",
		"jobset-crds.json",
		"kueue-bootstrap.yaml",
		"kueue-crds.yaml",
		"kueue-workloads-crd.json",
	}

	SinglePodChamberDeploymentName = "kwok-chamber"

	SinglePodChamberDeployments = []string{
		"deployment/kwok-chamber",
	}

	SinglePodChamberCoreHealthComponents = map[string]string{
		"chamber": "kwok-chamber",
	}

	ChamberDeployments = []string{
		"deployment/kwok-registry",
		"deployment/kwok-etcd",
		"deployment/kwok-kube-apiserver",
		"deployment/kwok-kube-controller-manager",
		"deployment/kwok-kube-scheduler",
		"deployment/kwok-controller",
		"deployment/jobset-controller-manager",
		"deployment/kueue-controller-manager",
		"deployment/prometheus",
	}

	ChamberCoreHealthComponents = map[string]string{
		"etcd":                      "kwok-etcd",
		"kube-apiserver":            "kwok-kube-apiserver",
		"kube-controller-manager":   "kwok-kube-controller-manager",
		"kube-scheduler":            "kwok-kube-scheduler",
		"kwok-controller":           "kwok-controller",
		"jobset-controller-manager": "jobset-controller-manager",
		"kueue-controller-manager":  "kueue-controller-manager",
		"prometheus":                "prometheus",
	}

	RequiredKWOKCRDs = []string{
		"stages.kwok.x-k8s.io",
		"jobsets.jobset.x-k8s.io",
		"resourceflavors.kueue.x-k8s.io",
		"clusterqueues.kueue.x-k8s.io",
		"localqueues.kueue.x-k8s.io",
		"workloads.kueue.x-k8s.io",
		"admissionchecks.kueue.x-k8s.io",
		"cohorts.kueue.x-k8s.io",
		"topologies.kueue.x-k8s.io",
		"workloadpriorityclasses.kueue.x-k8s.io",
	}

	MultiKueueCRDs = []string{
		"admissionchecks.kueue.x-k8s.io",
		"multikueueconfigs.kueue.x-k8s.io",
		"multikueueclusters.kueue.x-k8s.io",
	}

	ChamberInstalledIntegrationFrameworks = []string{
		"batch/job",
		"jobset.x-k8s.io/jobset",
		"pod",
		"deployment",
		"statefulset",
	}

	ReservedPodLabels = map[string]bool{
		"job-name":                           true,
		"batch.kubernetes.io/job-name":       true,
		"controller-uid":                     true,
		"batch.kubernetes.io/controller-uid": true,
		"kueue.x-k8s.io/queue-name":          true,
		"kueue.x-k8s.io/priority-class":      true,
	}
)
