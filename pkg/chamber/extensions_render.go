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
	"strings"

	"go.yaml.in/yaml/v3"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

type promStaticConfigYAML struct {
	Labels  map[string]string `yaml:"labels"`
	Targets []string          `yaml:"targets"`
}

type promTLSConfigYAML struct {
	CAFile     string `yaml:"ca_file"`
	ServerName string `yaml:"server_name"`
}

type promAuthorizationYAML struct {
	CredentialsFile string `yaml:"credentials_file"`
	Type            string `yaml:"type"`
}

type promScrapeConfigYAML struct {
	Authorization  *promAuthorizationYAML `yaml:"authorization,omitempty"`
	JobName        string                 `yaml:"job_name"`
	MetricsPath    string                 `yaml:"metrics_path"`
	Scheme         string                 `yaml:"scheme"`
	ScrapeInterval string                 `yaml:"scrape_interval"`
	StaticConfigs  []promStaticConfigYAML `yaml:"static_configs"`
	TLSConfig      *promTLSConfigYAML     `yaml:"tls_config,omitempty"`
}

type kustomizeConfigMapGenYAML struct {
	Files []string `yaml:"files"`
	Name  string   `yaml:"name"`
}

func injectExtensionContainerWiring(ctr *corev1.Container, tlsCertMountPath string, resolvedImages map[string]string) {
	rawImg := strings.TrimSpace(ctr.Image)
	if rawImg != "" {
		if rewritten, ok := resolvedImages[rawImg]; ok && rewritten != "" {
			ctr.Image = rewritten
			if strings.HasPrefix(rewritten, "localhost:") {
				ctr.ImagePullPolicy = corev1.PullAlways
			}
		}
	}

	hasKubeconfig := false
	for i := range ctr.Env {
		if ctr.Env[i].Name == "KUBECONFIG" {
			hasKubeconfig = true
			break
		}
	}
	if !hasKubeconfig {
		ctr.Env = append(ctr.Env, corev1.EnvVar{
			Name:  "KUBECONFIG",
			Value: ChamberKubeconfigPath,
		})
	}

	existingPaths := make(map[string]bool, len(ctr.VolumeMounts))
	for i := range ctr.VolumeMounts {
		existingPaths[ctr.VolumeMounts[i].MountPath] = true
	}
	if !existingPaths["/etc/kubernetes/pki"] {
		ctr.VolumeMounts = append(ctr.VolumeMounts, corev1.VolumeMount{
			Name:      "kwok-pki",
			MountPath: "/etc/kubernetes/pki",
			ReadOnly:  true,
		})
	}
	if tlsCertMountPath != "" && !existingPaths[tlsCertMountPath] {
		ctr.VolumeMounts = append(ctr.VolumeMounts, corev1.VolumeMount{
			Name:      "kwok-tls-certs",
			MountPath: tlsCertMountPath,
			ReadOnly:  true,
		})
	}
}

func kubectlInitContainer(name string, kubectlArgs []string, manifestVolName, manifestMountPath string) corev1.Container {
	args := make([]string, 0, len(kubectlArgs)+2)
	args = append(args, "--kubeconfig="+ChamberKubeconfigPath, "--cache-dir=/tmp/kube-cache")
	args = append(args, kubectlArgs...)
	return corev1.Container{
		Name:            name,
		Image:           ExtensionKubectlImage,
		ImagePullPolicy: corev1.PullIfNotPresent,
		Args:            args,
		SecurityContext: &corev1.SecurityContext{
			RunAsNonRoot:             ptr.To(true),
			RunAsUser:                ptr.To(int64(65532)),
			RunAsGroup:               ptr.To(int64(65532)),
			AllowPrivilegeEscalation: ptr.To(false),
			ReadOnlyRootFilesystem:   ptr.To(true),
			Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
			SeccompProfile:           &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
		},
		Resources: corev1.ResourceRequirements{
			Requests: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("50m"),
				corev1.ResourceMemory: resource.MustParse("64Mi"),
			},
		},
		VolumeMounts: []corev1.VolumeMount{
			{Name: "kwok-pki", MountPath: "/etc/kubernetes/pki", ReadOnly: true},
			{Name: manifestVolName, MountPath: manifestMountPath, ReadOnly: true},
			{Name: "tmp", MountPath: "/tmp"},
		},
	}
}

func buildExtCRDInitContainers() []corev1.Container {
	return []corev1.Container{
		kubectlInitContainer(
			extCRDApplyInitContainer,
			[]string{"apply", "--server-side", "--force-conflicts", "-f", "/etc/manifests/ext-crds/"},
			"ext-crds",
			"/etc/manifests/ext-crds",
		),
		kubectlInitContainer(
			extCRDWaitInitContainer,
			[]string{"wait", "--for=condition=Established", "--timeout=120s", "-f", "/etc/manifests/ext-crds/"},
			"ext-crds",
			"/etc/manifests/ext-crds",
		),
	}
}

func buildExtBootstrapInitContainer() corev1.Container {
	return kubectlInitContainer(
		extBootstrapInitContainer,
		[]string{"apply", "--server-side", "--force-conflicts", "-f", "/etc/manifests/ext-bootstrap/"},
		"ext-bootstrap",
		"/etc/manifests/ext-bootstrap",
	)
}

func wireExtensionDeployment(
	dep *appsv1.Deployment,
	ext *ChamberExtension,
	hasCRDs, hasBootstrap bool,
	crdCMName, bootstrapCMName string,
	resolvedImages map[string]string,
) {
	if dep.Labels == nil {
		dep.Labels = map[string]string{}
	}
	dep.Labels["app.kubernetes.io/part-of"] = schema.ChamberPartOfLabelValue
	dep.Labels["kueue-optimizer.gke.io/extension"] = ext.Name

	if dep.Spec.Template.Annotations == nil {
		dep.Spec.Template.Annotations = map[string]string{}
	}
	if _, exists := dep.Spec.Template.Annotations["cluster-autoscaler.kubernetes.io/safe-to-evict"]; !exists {
		dep.Spec.Template.Annotations["cluster-autoscaler.kubernetes.io/safe-to-evict"] = "false"
	}

	if dep.Spec.Template.Labels == nil {
		dep.Spec.Template.Labels = map[string]string{}
	}
	dep.Spec.Template.Labels["app.kubernetes.io/part-of"] = schema.ChamberPartOfLabelValue
	dep.Spec.Template.Labels["kueue-optimizer.gke.io/extension"] = ext.Name
	if dep.Name != "" {
		dep.Spec.Template.Labels["kueue-optimizer.gke.io/deployment"] = dep.Name
	}

	podSpec := &dep.Spec.Template.Spec
	podSpec.ServiceAccountName = ""
	podSpec.DeprecatedServiceAccount = ""
	podSpec.AutomountServiceAccountToken = ptr.To(false)
	if podSpec.SecurityContext == nil {
		podSpec.SecurityContext = &corev1.PodSecurityContext{}
	}
	if podSpec.SecurityContext.FSGroup == nil {
		switch {
		case podSpec.SecurityContext.RunAsGroup != nil:
			podSpec.SecurityContext.FSGroup = ptr.To(*podSpec.SecurityContext.RunAsGroup)
		case podSpec.SecurityContext.RunAsUser != nil:
			podSpec.SecurityContext.FSGroup = ptr.To(*podSpec.SecurityContext.RunAsUser)
		default:
			podSpec.SecurityContext.FSGroup = ptr.To(int64(65532))
		}
	}

	existingVols := make(map[string]bool, len(podSpec.Volumes))
	for i := range podSpec.Volumes {
		existingVols[podSpec.Volumes[i].Name] = true
	}
	if !existingVols["kwok-pki"] {
		podSpec.Volumes = append(podSpec.Volumes, corev1.Volume{
			Name: "kwok-pki",
			VolumeSource: corev1.VolumeSource{
				Secret: &corev1.SecretVolumeSource{
					SecretName:  "kwok-pki",
					DefaultMode: ptr.To(int32(0o440)),
				},
			},
		})
	}
	if !existingVols["kwok-tls-certs"] {
		podSpec.Volumes = append(podSpec.Volumes, corev1.Volume{
			Name: "kwok-tls-certs",
			VolumeSource: corev1.VolumeSource{
				Secret: &corev1.SecretVolumeSource{
					SecretName:  "kwok-pki",
					DefaultMode: ptr.To(int32(0o440)),
					Items: []corev1.KeyToPath{
						{Key: "ca.crt", Path: "ca.crt"},
						{Key: "admin.crt", Path: "tls.crt"},
						{Key: "admin.key", Path: "tls.key"},
					},
				},
			},
		})
	}
	if hasCRDs && !existingVols["ext-crds"] {
		podSpec.Volumes = append(podSpec.Volumes, corev1.Volume{
			Name: "ext-crds",
			VolumeSource: corev1.VolumeSource{
				ConfigMap: &corev1.ConfigMapVolumeSource{
					LocalObjectReference: corev1.LocalObjectReference{Name: crdCMName},
				},
			},
		})
	}
	if hasBootstrap && !existingVols["ext-bootstrap"] {
		podSpec.Volumes = append(podSpec.Volumes, corev1.Volume{
			Name: "ext-bootstrap",
			VolumeSource: corev1.VolumeSource{
				ConfigMap: &corev1.ConfigMapVolumeSource{
					LocalObjectReference: corev1.LocalObjectReference{Name: bootstrapCMName},
				},
			},
		})
	}
	if (hasCRDs || hasBootstrap) && !existingVols["tmp"] {
		podSpec.Volumes = append(podSpec.Volumes, corev1.Volume{
			Name: "tmp",
			VolumeSource: corev1.VolumeSource{
				EmptyDir: &corev1.EmptyDirVolumeSource{},
			},
		})
	}

	for i := range podSpec.Containers {
		injectExtensionContainerWiring(&podSpec.Containers[i], ext.TLSCertMountPath, resolvedImages)
	}
	for i := range podSpec.InitContainers {
		injectExtensionContainerWiring(&podSpec.InitContainers[i], ext.TLSCertMountPath, resolvedImages)
	}
	var prependInits []corev1.Container
	if hasCRDs {
		prependInits = append(prependInits, buildExtCRDInitContainers()...)
	}
	if hasBootstrap {
		prependInits = append(prependInits, buildExtBootstrapInitContainer())
	}
	if len(prependInits) > 0 {
		podSpec.InitContainers = append(prependInits, podSpec.InitContainers...)
	}
}

// RenderExtensionHostManifests renders host-cluster manifests for ext wired with chamber PKI,
// KUBECONFIG, TLS serving cert mounts, automountServiceAccountToken=false, image rewrites,
// and non-root (65532) kubectl CRD/bootstrap initContainers.
func RenderExtensionHostManifests(ext *ChamberExtension, resolvedImages map[string]string) ([]*unstructured.Unstructured, error) {
	if ext == nil {
		return nil, nil
	}
	hasCRDs := len(ext.CRDDocs) > 0
	hasBootstrap := len(ext.BootstrapManifestDocs) > 0
	crdCMName := fmt.Sprintf("ext-%s-crds", ext.Name)
	bootstrapCMName := fmt.Sprintf("ext-%s-bootstrap", ext.Name)

	rendered := make([]*unstructured.Unstructured, 0, len(ext.HostDocs))
	for _, doc := range ext.HostDocs {
		if doc == nil {
			continue
		}
		if doc.GetKind() == "Deployment" {
			dep, err := schema.FromUnstructured[appsv1.Deployment](doc)
			if err != nil {
				return nil, fmt.Errorf("extension %q host Deployment %q: decode failed: %w", ext.Name, doc.GetName(), err)
			}
			if dep == nil {
				return nil, fmt.Errorf("extension %q host Deployment %q: decoded nil Deployment", ext.Name, doc.GetName())
			}
			wireExtensionDeployment(dep, ext, hasCRDs, hasBootstrap, crdCMName, bootstrapCMName, resolvedImages)
			updated, err := schema.ObjectToUnstructuredForSSA(dep, false)
			if err != nil {
				return nil, fmt.Errorf("extension %q host Deployment %q: encode failed: %w", ext.Name, doc.GetName(), err)
			}
			if updated == nil {
				return nil, fmt.Errorf("extension %q host Deployment %q: encoded nil Deployment", ext.Name, doc.GetName())
			}
			rendered = append(rendered, updated)
			continue
		}
		cp := schema.CloneUnstructured(doc)
		labels := cp.GetLabels()
		if labels == nil {
			labels = map[string]string{}
		}
		labels["app.kubernetes.io/part-of"] = schema.ChamberPartOfLabelValue
		labels["kueue-optimizer.gke.io/extension"] = ext.Name
		cp.SetLabels(labels)
		rendered = append(rendered, cp)
	}
	return rendered, nil
}

// PatchPrometheusExtensionScrapes appends extension Service scrape_configs to chamber Prometheus config YAML.
func PatchPrometheusExtensionScrapes(promPath string, extensions []*ChamberExtension) error {
	type extTarget struct {
		extName string
		tgt     ExtensionMetricsTarget
	}
	var targets []extTarget
	for _, ext := range extensions {
		if ext == nil {
			continue
		}
		for _, tgt := range ext.MetricsTargets {
			targets = append(targets, extTarget{extName: ext.Name, tgt: tgt})
		}
	}
	if len(targets) == 0 {
		return nil
	}

	return mutateYAMLMappingFile(promPath, "", func(root *yaml.Node) error {
		interval := "10s"
		if globalNode, gIdx := mappingGet(root, "global"); gIdx >= 0 && globalNode.Kind == yaml.MappingNode {
			if siNode, siIdx := mappingGet(globalNode, "scrape_interval"); siIdx >= 0 && siNode.Value != "" {
				interval = siNode.Value
			}
		}

		scrapeSeq := mappingEnsureSeq(root, "scrape_configs")
		existingJobs := map[string]bool{}
		for _, item := range scrapeSeq.Content {
			if item.Kind == yaml.MappingNode {
				if jn, jIdx := mappingGet(item, "job_name"); jIdx >= 0 && jn.Value != "" {
					existingJobs[jn.Value] = true
				}
			}
		}

		for _, et := range targets {
			if existingJobs[et.tgt.JobName] {
				return fmt.Errorf("duplicate Prometheus job_name %q in %s", et.tgt.JobName, promPath)
			}
			existingJobs[et.tgt.JobName] = true
			entry := promScrapeConfigYAML{
				JobName:        et.tgt.JobName,
				ScrapeInterval: interval,
				MetricsPath:    et.tgt.Path,
				Scheme:         et.tgt.Scheme,
				StaticConfigs: []promStaticConfigYAML{
					{
						Targets: []string{fmt.Sprintf("%s:%d", et.tgt.Service, et.tgt.Port)},
						Labels: map[string]string{
							"component": "extension-" + et.extName,
							"extension": et.extName,
						},
					},
				},
			}
			if et.tgt.Scheme == "https" {
				entry.TLSConfig = &promTLSConfigYAML{
					CAFile:     "/etc/kubernetes/pki/ca.crt",
					ServerName: et.tgt.Service,
				}
			}
			if et.tgt.AuthToken {
				entry.Authorization = &promAuthorizationYAML{
					Type:            "Bearer",
					CredentialsFile: "/etc/kubernetes/pki/metrics-reader-token",
				}
			}
			node, encErr := encodeValueToNode(entry)
			if encErr != nil {
				return fmt.Errorf("encode Prometheus job %q: %w", et.tgt.JobName, encErr)
			}
			scrapeSeq.Content = append(scrapeSeq.Content, node)
		}
		return nil
	})
}

// PatchKustomizationExtensions registers extension host manifest files and CRD/bootstrap
// ConfigMaps in base/kustomization.yaml.
func PatchKustomizationExtensions(kustPath string, extensionResourceFiles []string, crdConfigMaps [][2]string) error {
	if len(extensionResourceFiles) == 0 && len(crdConfigMaps) == 0 {
		return nil
	}
	return mutateYAMLMappingFile(kustPath, "", func(root *yaml.Node) error {
		resSeq := mappingEnsureSeq(root, "resources")
		existingRes := map[string]bool{}
		for _, r := range resSeq.Content {
			existingRes[r.Value] = true
		}
		for _, rf := range extensionResourceFiles {
			if !existingRes[rf] {
				resSeq.Content = append(resSeq.Content, scalarStrNode(rf))
				existingRes[rf] = true
			}
		}

		cmSeq := mappingEnsureSeq(root, "configMapGenerator")
		existingCMs := map[string]bool{}
		for _, cm := range cmSeq.Content {
			if cm.Kind == yaml.MappingNode {
				if nNode, idx := mappingGet(cm, "name"); idx >= 0 && nNode.Value != "" {
					existingCMs[nNode.Value] = true
				}
			}
		}
		for _, pair := range crdConfigMaps {
			cmName, relFile := pair[0], pair[1]
			if existingCMs[cmName] {
				continue
			}
			cmNode, encErr := encodeValueToNode(kustomizeConfigMapGenYAML{
				Name:  cmName,
				Files: []string{relFile},
			})
			if encErr != nil {
				return fmt.Errorf("encode configMapGenerator %q: %w", cmName, encErr)
			}
			cmSeq.Content = append(cmSeq.Content, cmNode)
			existingCMs[cmName] = true
		}
		return nil
	})
}

// SubstituteCABundleInDocs substitutes __KWOK_CA_BUNDLE__ and caBundle fields inside virtual manifest documents.
func SubstituteCABundleInDocs(docs []*unstructured.Unstructured, caPEM []byte) ([]*unstructured.Unstructured, error) {
	if len(docs) == 0 {
		return nil, nil
	}
	rawYAML, err := DumpYAMLDocs(docs)
	if err != nil {
		return nil, err
	}
	replaced, _ := InjectCABundleText(rawYAML, caPEM)
	return schema.ParseYAMLUnstructured(replaced)
}

// RenderExtensionBootstrapYAML orders Namespace docs first, substitutes __KWOK_CA_BUNDLE__,
// and serializes multi-document YAML for ext-<name>-bootstrap ConfigMap.
func RenderExtensionBootstrapYAML(docs []*unstructured.Unstructured, caPEM []byte) (string, error) {
	if len(docs) == 0 {
		return "", nil
	}
	rawYAML, err := DumpYAMLDocs(schema.OrderNamespacesFirst(docs))
	if err != nil {
		return "", err
	}
	replaced, _ := InjectCABundleText(rawYAML, caPEM)
	return replaced, nil
}

// SerializeExtensionFiles serializes a loaded ChamberExtension into a self-contained directory
// map (relative filename -> YAML bytes) that LoadChamberExtension can re-load inside an isolated
// in-cluster workspace without depending on host relative paths.
func SerializeExtensionFiles(ext *ChamberExtension) (map[string][]byte, error) {
	if ext == nil {
		return nil, fmt.Errorf("extension must not be nil")
	}
	files := make(map[string][]byte)
	spec := &chamberExtensionSpecDoc{
		TLSCertMountPath: ext.TLSCertMountPath,
	}
	if len(ext.CRDDocs) > 0 {
		raw, err := DumpYAMLDocs(ext.CRDDocs)
		if err != nil {
			return nil, fmt.Errorf("serialize extension %q crds: %w", ext.Name, err)
		}
		files["crds.yaml"] = []byte(raw)
		spec.CRDs = []string{"crds.yaml"}
	}
	if len(ext.BootstrapManifestDocs) > 0 {
		raw, err := DumpYAMLDocs(ext.BootstrapManifestDocs)
		if err != nil {
			return nil, fmt.Errorf("serialize extension %q bootstrapManifests: %w", ext.Name, err)
		}
		files["bootstrap.yaml"] = []byte(raw)
		spec.BootstrapManifests = []string{"bootstrap.yaml"}
	}
	if len(ext.ManifestDocs) > 0 {
		raw, err := DumpYAMLDocs(ext.ManifestDocs)
		if err != nil {
			return nil, fmt.Errorf("serialize extension %q manifests: %w", ext.Name, err)
		}
		files["manifests.yaml"] = []byte(raw)
		spec.Manifests = []string{"manifests.yaml"}
	}
	if len(ext.HostDocs) > 0 {
		raw, err := DumpYAMLDocs(ext.HostDocs)
		if err != nil {
			return nil, fmt.Errorf("serialize extension %q deployments: %w", ext.Name, err)
		}
		files["deployments.yaml"] = []byte(raw)
		spec.Deployments = []string{"deployments.yaml"}
	}
	if ext.AdmissionCheckPolicy.IsActive() {
		rawAC := &rawAdmissionCheckPolicy{
			PreserveControllers: schema.SortedKeys(ext.AdmissionCheckPolicy.PreserveControllers),
			PreserveNames:       schema.SortedKeys(ext.AdmissionCheckPolicy.PreserveNames),
		}
		for _, r := range ext.AdmissionCheckPolicy.AttachRules {
			rawAC.AttachToClusterQueues = append(rawAC.AttachToClusterQueues, rawAdmissionAttachRule{
				Name:          r.Name,
				ClusterQueues: r.ClusterQueues,
				OnFlavors:     r.OnFlavors,
			})
		}
		spec.AdmissionChecks = rawAC
	}
	for _, mt := range ext.MetricsTargets {
		spec.Metrics = append(spec.Metrics, rawExtensionMetricsEntry{
			Service:   mt.Service,
			Port:      mt.Port,
			Scheme:    mt.Scheme,
			Path:      mt.Path,
			JobName:   mt.JobName,
			AuthToken: mt.AuthToken,
		})
	}
	doc := chamberExtensionDoc{
		APIVersion: ExtensionAPIVersion,
		Kind:       ExtensionKind,
		Metadata:   &chamberExtensionMeta{Name: ext.Name},
		Spec:       spec,
	}
	extYAML, err := yaml.Marshal(&doc)
	if err != nil {
		return nil, fmt.Errorf("marshal ChamberExtension %q: %w", ext.Name, err)
	}
	files["extension.yaml"] = extYAML
	return files, nil
}
