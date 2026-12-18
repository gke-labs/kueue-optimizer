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
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"go.yaml.in/yaml/v3"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// ChamberExtension schema and wiring constants.
const (
	ExtensionAPIVersion              = "kueue-optimizer.gke.io/v1alpha1"
	ExtensionKind                    = "ChamberExtension"
	ExtensionKubectlImage            = "registry.k8s.io/kubectl:v1.36.4"
	DefaultExtensionTLSCertMountPath = "/tmp/k8s-webhook-server/serving-certs"
	ChamberKubeconfigPath            = "/etc/kubernetes/pki/kubeconfig"

	extCRDApplyInitContainer  = "apply-ext-crds"
	extCRDWaitInitContainer   = "wait-ext-crds"
	extBootstrapInitContainer = "apply-ext-bootstrap"
)

type chamberExtensionDoc struct {
	APIVersion string                   `yaml:"apiVersion"`
	Kind       string                   `yaml:"kind"`
	Metadata   *chamberExtensionMeta    `yaml:"metadata"`
	Spec       *chamberExtensionSpecDoc `yaml:"spec"`
}

type chamberExtensionMeta struct {
	Name        string            `yaml:"name"`
	Labels      map[string]string `yaml:"labels,omitempty"`
	Annotations map[string]string `yaml:"annotations,omitempty"`
}

type chamberExtensionSpecDoc struct {
	CRDs               []string                   `yaml:"crds"`
	BootstrapManifests []string                   `yaml:"bootstrapManifests"`
	Manifests          []string                   `yaml:"manifests"`
	Deployments        []string                   `yaml:"deployments"`
	AdmissionChecks    *rawAdmissionCheckPolicy   `yaml:"admissionChecks"`
	Metrics            []rawExtensionMetricsEntry `yaml:"metrics"`
	TLSCertMountPath   string                     `yaml:"tlsCertMountPath"`
}

type rawAdmissionCheckPolicy struct {
	PreserveControllers   []string                 `yaml:"preserveControllers"`
	PreserveNames         []string                 `yaml:"preserveNames"`
	AttachToClusterQueues []rawAdmissionAttachRule `yaml:"attachToClusterQueues"`
}

type rawAdmissionAttachRule struct {
	Name          string   `yaml:"name"`
	ClusterQueues []string `yaml:"clusterQueues"`
	OnFlavors     []string `yaml:"onFlavors"`
}

type rawExtensionMetricsEntry struct {
	Service   string `yaml:"service"`
	Port      int    `yaml:"port"`
	Scheme    string `yaml:"scheme"`
	Path      string `yaml:"path"`
	JobName   string `yaml:"jobName"`
	AuthToken bool   `yaml:"authToken"`
}

var (
	// AllowedHostKinds lists the host-cluster resource kinds permitted inside spec.deployments.
	AllowedHostKinds = map[string]bool{
		"Deployment": true,
		"Service":    true,
		"ConfigMap":  true,
		"Secret":     true,
	}

	// DisallowedHostRBACKinds lists cluster/RBAC kinds explicitly rejected in spec.deployments.
	DisallowedHostRBACKinds = map[string]bool{
		"ClusterRole":              true,
		"ClusterRoleBinding":       true,
		"Role":                     true,
		"RoleBinding":              true,
		"ServiceAccount":           true,
		"Namespace":                true,
		"CustomResourceDefinition": true,
	}

	// CoreChamberResourceNames lists reserved host-namespace resource names belonging to the core chamber.
	CoreChamberResourceNames = buildCoreChamberResourceNames()
)

func buildCoreChamberResourceNames() map[string]bool {
	names := map[string]bool{
		"kwok-prometheus":              true,
		"registry":                     true,
		"kwok-registry":                true,
		"kwok-pki":                     true,
		"kwok-kueue":                   true,
		"kwok-jobset":                  true,
		"kwok-config":                  true,
		"kwok-crds":                    true,
		"kwok-bootstrap":               true,
		"kueue-manager-config":         true,
		"kueue-crds":                   true,
		"kueue-workloads-crd":          true,
		"kueue-bootstrap":              true,
		"jobset-manager-config":        true,
		"jobset-crds":                  true,
		"jobset-bootstrap":             true,
		"prometheus-config":            true,
		schema.DefaultChamberNamespace: true,
	}
	for k, v := range schema.ChamberCoreHealthComponents {
		names[k] = true
		names[v] = true
	}
	return names
}

// AdmissionCheckAttachRule describes an AdmissionCheck to attach to scenario ClusterQueues.
type AdmissionCheckAttachRule struct {
	Name          string
	ClusterQueues []string
	OnFlavors     []string
}

// DefinedAdmissionCheck records an (AdmissionCheck name, controllerName) defined in an extension.
type DefinedAdmissionCheck struct {
	Name           string
	ControllerName string
}

// ExtensionAdmissionCheckPolicy combines AdmissionCheck preservation and attachment policies across extensions.
type ExtensionAdmissionCheckPolicy struct {
	PreserveControllers map[string]bool
	PreserveNames       map[string]bool
	AttachRules         []AdmissionCheckAttachRule
	DefinedChecks       []DefinedAdmissionCheck
}

// IsActive reports whether any preservation or attachment rule is configured.
func (p ExtensionAdmissionCheckPolicy) IsActive() bool {
	return len(p.PreserveControllers) > 0 || len(p.PreserveNames) > 0 || len(p.AttachRules) > 0
}

// AttachedCheckNames returns the set of AdmissionCheck names referenced by AttachRules.
func (p ExtensionAdmissionCheckPolicy) AttachedCheckNames() map[string]bool {
	out := make(map[string]bool, len(p.AttachRules))
	for _, r := range p.AttachRules {
		out[r.Name] = true
	}
	return out
}

// PreservedDefinedCheckNames returns names of extension-defined checks matching PreserveNames or PreserveControllers.
func (p ExtensionAdmissionCheckPolicy) PreservedDefinedCheckNames() map[string]bool {
	out := make(map[string]bool)
	for _, dc := range p.DefinedChecks {
		if p.PreserveNames[dc.Name] || (dc.ControllerName != "" && p.PreserveControllers[dc.ControllerName]) {
			out[dc.Name] = true
		}
	}
	return out
}

// ExtensionMetricsTarget defines a Prometheus scrape endpoint exposed by an extension host Service.
type ExtensionMetricsTarget struct {
	Service   string
	Port      int
	Scheme    string
	Path      string
	JobName   string
	AuthToken bool
}

// ExtensionImageOverride represents a parsed `--extension-image [EXT:]DEPLOYMENT[/CONTAINER]=IMAGE` flag.
type ExtensionImageOverride struct {
	ExtensionName  string
	DeploymentName string
	ContainerName  string
	Image          string
}

// VirtualWebhookService identifies a virtual-cluster webhook Service (namespace, name).
type VirtualWebhookService struct {
	Namespace string
	Name      string
}

// ChamberExtension is a validated ChamberExtension bundle loaded from disk.
type ChamberExtension struct {
	Name                   string
	SourcePath             string
	CRDDocs                []*unstructured.Unstructured
	CRDNames               []string
	BootstrapManifestDocs  []*unstructured.Unstructured
	ManifestDocs           []*unstructured.Unstructured
	AdmissionCheckNames    []string
	VirtualWebhookServices []VirtualWebhookService
	HostDocs               []*unstructured.Unstructured
	DeploymentNames        []string
	ServiceNames           []string
	AdmissionCheckPolicy   ExtensionAdmissionCheckPolicy
	MetricsTargets         []ExtensionMetricsTarget
	TLSCertMountPath       string
	OverriddenContainers   map[[2]string]bool
}

// LoadChamberExtension loads and validates a single ChamberExtension YAML bundle from a file or directory.
func LoadChamberExtension(rawPath string) (*ChamberExtension, error) {
	extFile, err := resolveExtensionFile(rawPath)
	if err != nil {
		return nil, err
	}
	baseDir := filepath.Dir(extFile)
	rawBytes, err := os.ReadFile(extFile)
	if err != nil {
		return nil, fmt.Errorf("read ChamberExtension %q: %w", extFile, err)
	}
	dec := yaml.NewDecoder(bytes.NewReader(rawBytes))
	dec.KnownFields(true)
	var doc chamberExtensionDoc
	if err := dec.Decode(&doc); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, fmt.Errorf("ChamberExtension file %q must contain exactly one YAML mapping document", extFile)
		}
		return nil, fmt.Errorf("failed to parse ChamberExtension file %q: %w", extFile, err)
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		if err != nil {
			return nil, fmt.Errorf("failed to parse ChamberExtension file %q: %w", extFile, err)
		}
		if extra != nil {
			return nil, fmt.Errorf("ChamberExtension file %q must contain exactly one YAML mapping document", extFile)
		}
	}

	if doc.APIVersion != ExtensionAPIVersion {
		return nil, fmt.Errorf("ChamberExtension %q: apiVersion must be %q (got %q)", extFile, ExtensionAPIVersion, doc.APIVersion)
	}
	if doc.Kind != ExtensionKind {
		return nil, fmt.Errorf("ChamberExtension %q: kind must be %q (got %q)", extFile, ExtensionKind, doc.Kind)
	}
	if doc.Metadata == nil {
		return nil, fmt.Errorf("ChamberExtension %q: metadata must be a mapping", extFile)
	}
	extName, err := schema.ValidateDNSLabel(doc.Metadata.Name, fmt.Sprintf("ChamberExtension '%s' metadata.name", extFile))
	if err != nil {
		return nil, err
	}
	if doc.Spec == nil {
		return nil, fmt.Errorf("ChamberExtension %q: spec must be a mapping", extFile)
	}

	tlsMountPath := strings.TrimSpace(doc.Spec.TLSCertMountPath)
	if tlsMountPath == "" {
		tlsMountPath = DefaultExtensionTLSCertMountPath
	}
	if !strings.HasPrefix(tlsMountPath, "/") {
		return nil, fmt.Errorf("extension %q: spec.tlsCertMountPath must be an absolute container path", extName)
	}

	crdDocs, err := loadManifestList(baseDir, doc.Spec.CRDs, "spec.crds")
	if err != nil {
		return nil, err
	}
	crdNames := make([]string, 0, len(crdDocs))
	for _, d := range crdDocs {
		if d.GetKind() != "CustomResourceDefinition" {
			return nil, fmt.Errorf("extension %q: spec.crds must contain only CustomResourceDefinition objects (got %q)", extName, schema.FormatScalar(d.Object["kind"]))
		}
		crdName, err := schema.ValidateDNSSubdomain(d.GetName(), fmt.Sprintf("extension '%s' CRD metadata.name", extName))
		if err != nil {
			return nil, err
		}
		crdNames = append(crdNames, crdName)
	}

	bootstrapDocs, err := loadManifestList(baseDir, doc.Spec.BootstrapManifests, "spec.bootstrapManifests")
	if err != nil {
		return nil, err
	}
	manifestDocs, err := loadManifestList(baseDir, doc.Spec.Manifests, "spec.manifests")
	if err != nil {
		return nil, err
	}

	allVirtualDocs := make([]*unstructured.Unstructured, 0, len(bootstrapDocs)+len(manifestDocs))
	allVirtualDocs = append(allVirtualDocs, bootstrapDocs...)
	allVirtualDocs = append(allVirtualDocs, manifestDocs...)

	var acNames []string
	acNameSeen := map[string]bool{}
	definedSet := map[DefinedAdmissionCheck]bool{}
	var definedChecks []DefinedAdmissionCheck
	for _, d := range allVirtualDocs {
		if d.GetKind() != "AdmissionCheck" {
			continue
		}
		acName, err := schema.ValidateDNSSubdomain(d.GetName(), fmt.Sprintf("extension '%s' AdmissionCheck metadata.name", extName))
		if err != nil {
			return nil, err
		}
		rawCtrl, _, _ := unstructured.NestedFieldNoCopy(d.Object, "spec", "controllerName")
		ctrlName := strings.TrimSpace(schema.FormatScalar(rawCtrl))
		dc := DefinedAdmissionCheck{Name: acName, ControllerName: ctrlName}
		if !definedSet[dc] {
			definedSet[dc] = true
			definedChecks = append(definedChecks, dc)
		}
		if !acNameSeen[acName] {
			acNameSeen[acName] = true
			acNames = append(acNames, acName)
		}
	}

	virtualWebhookServices, err := extractVirtualWebhookServices(allVirtualDocs, extName)
	if err != nil {
		return nil, err
	}

	rawHostDocs, err := loadManifestList(baseDir, doc.Spec.Deployments, "spec.deployments")
	if err != nil {
		return nil, err
	}
	hostDocs, depNames, svcNames, err := validateAndNormalizeHostDocs(extName, rawHostDocs, len(crdDocs) > 0, len(bootstrapDocs) > 0)
	if err != nil {
		return nil, err
	}

	acPolicy, err := parseAdmissionCheckPolicy(extName, doc.Spec.AdmissionChecks, definedChecks)
	if err != nil {
		return nil, err
	}
	metricsTargets, err := parseMetricsTargets(extName, doc.Spec.Metrics)
	if err != nil {
		return nil, err
	}
	svcSet := make(map[string]bool, len(svcNames))
	for _, s := range svcNames {
		svcSet[s] = true
	}
	for _, mt := range metricsTargets {
		if !svcSet[mt.Service] {
			avail := "none"
			if len(svcNames) > 0 {
				avail = strings.Join(svcNames, ", ")
			}
			return nil, fmt.Errorf("extension %q: spec.metrics service %q does not match any host Service in spec.deployments (%s)", extName, mt.Service, avail)
		}
	}

	return &ChamberExtension{
		Name:                   extName,
		SourcePath:             extFile,
		CRDDocs:                crdDocs,
		CRDNames:               crdNames,
		BootstrapManifestDocs:  bootstrapDocs,
		ManifestDocs:           manifestDocs,
		AdmissionCheckNames:    acNames,
		VirtualWebhookServices: virtualWebhookServices,
		HostDocs:               hostDocs,
		DeploymentNames:        depNames,
		ServiceNames:           svcNames,
		AdmissionCheckPolicy:   acPolicy,
		MetricsTargets:         metricsTargets,
		TLSCertMountPath:       tlsMountPath,
		OverriddenContainers:   map[[2]string]bool{},
	}, nil
}

// LoadChamberExtensions loads multiple ChamberExtensions, enforces cross-extension uniqueness,
// and applies any `--extension-image` overrides.
func LoadChamberExtensions(paths []string, imageOverrides []string) ([]*ChamberExtension, error) {
	if len(paths) == 0 {
		if len(imageOverrides) > 0 {
			return nil, fmt.Errorf("--extension-image requires at least one --extension to be specified")
		}
		return nil, nil
	}
	loaded := make([]*ChamberExtension, 0, len(paths))
	seenExtNames := map[string]bool{}
	seenHostRes := map[[2]string]string{}
	for _, p := range paths {
		ext, err := LoadChamberExtension(p)
		if err != nil {
			return nil, err
		}
		if seenExtNames[ext.Name] {
			return nil, fmt.Errorf("duplicate ChamberExtension name %q loaded from %q", ext.Name, ext.SourcePath)
		}
		seenExtNames[ext.Name] = true
		for _, doc := range ext.HostDocs {
			key := [2]string{doc.GetKind(), doc.GetName()}
			if prevExt, exists := seenHostRes[key]; exists {
				return nil, fmt.Errorf("host resource %s/%s in extension %q collides with extension %q", key[0], key[1], ext.Name, prevExt)
			}
			seenHostRes[key] = ext.Name
		}
		loaded = append(loaded, ext)
	}
	return ApplyExtensionImageOverrides(loaded, imageOverrides)
}

// MergeAdmissionCheckPolicies merges AdmissionCheck preservation and attachment policies across extensions.
func MergeAdmissionCheckPolicies(extensions []*ChamberExtension) ExtensionAdmissionCheckPolicy {
	merged := ExtensionAdmissionCheckPolicy{
		PreserveControllers: map[string]bool{},
		PreserveNames:       map[string]bool{},
	}
	seenDefined := map[DefinedAdmissionCheck]bool{}
	for _, ext := range extensions {
		if ext == nil {
			continue
		}
		pol := ext.AdmissionCheckPolicy
		for c := range pol.PreserveControllers {
			merged.PreserveControllers[c] = true
		}
		for n := range pol.PreserveNames {
			merged.PreserveNames[n] = true
		}
		merged.AttachRules = append(merged.AttachRules, pol.AttachRules...)
		for _, dc := range pol.DefinedChecks {
			if !seenDefined[dc] {
				seenDefined[dc] = true
				merged.DefinedChecks = append(merged.DefinedChecks, dc)
			}
		}
	}
	return merged
}

// CollectExtensionPKISANs collects extra DNS SANs for extension host Services and virtual-cluster webhook Services.
func CollectExtensionPKISANs(extensions []*ChamberExtension, chamberNamespace string) ([]string, error) {
	nsChamber, err := schema.ValidateDNSLabel(chamberNamespace, "chamber namespace")
	if err != nil {
		return nil, err
	}
	var sans []string
	seen := map[string]bool{}
	addSvc := func(svc, ns string) {
		for _, entry := range serviceDNSSANs(svc, ns) {
			if !seen[entry] {
				seen[entry] = true
				sans = append(sans, entry)
			}
		}
	}
	for _, ext := range extensions {
		if ext == nil {
			continue
		}
		for _, svc := range ext.ServiceNames {
			addSvc(svc, nsChamber)
		}
		for _, vwh := range ext.VirtualWebhookServices {
			addSvc(vwh.Name, vwh.Namespace)
		}
	}
	return sans, nil
}
