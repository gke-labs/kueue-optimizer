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

package main

import (
	"encoding/json"
	"log"
	"strings"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func isNonDeploymentLeakedAnnotation(lowerKey string) bool {
	return lowerKey == KueueOptimizerLongRunningPodAnnot || lowerKey == KueueOptimizerInfiniteDurationAnnot
}

func stripLongRunningAnnotation(meta *metav1.ObjectMeta) {
	if meta == nil || len(meta.Annotations) == 0 {
		return
	}
	for k := range meta.Annotations {
		if isNonDeploymentLeakedAnnotation(strings.ToLower(k)) {
			delete(meta.Annotations, k)
		}
	}
	if len(meta.Annotations) == 0 {
		meta.Annotations = nil
	}
}

func stripKueueAdmissionInjectedFields(meta *metav1.ObjectMeta, spec *corev1.PodSpec, stripLongRunning bool) {
	if meta != nil {
		if len(meta.Annotations) > 0 {
			for k := range meta.Annotations {
				lk := strings.ToLower(k)
				if kueueAdmissionInjectedTemplateKeys[lk] || (stripLongRunning && isNonDeploymentLeakedAnnotation(lk)) {
					delete(meta.Annotations, k)
				}
			}
			if len(meta.Annotations) == 0 {
				meta.Annotations = nil
			}
		}
		if len(meta.Labels) > 0 {
			for k := range meta.Labels {
				if kueueAdmissionInjectedTemplateKeys[strings.ToLower(k)] {
					delete(meta.Labels, k)
				}
			}
			if len(meta.Labels) == 0 {
				meta.Labels = nil
			}
		}
	}
	if spec != nil && len(spec.SchedulingGates) > 0 {
		kept := spec.SchedulingGates[:0]
		for _, g := range spec.SchedulingGates {
			if strings.ToLower(g.Name) == KueueTopologyGateName {
				continue
			}
			kept = append(kept, g)
		}
		if len(kept) > 0 {
			spec.SchedulingGates = kept
		} else {
			spec.SchedulingGates = nil
		}
	}
}

func stripKueueAdmissionInjectedTemplateFields(tpl *corev1.PodTemplateSpec, stripLongRunning bool) {
	if tpl == nil {
		return
	}
	stripKueueAdmissionInjectedFields(&tpl.ObjectMeta, &tpl.Spec, stripLongRunning)
}

func sanitizeTemplateObjectMeta(meta *metav1.ObjectMeta, hasher SensitiveDataHasher) {
	SanitizeWorkflowObjectMeta(meta, hasher)
}

// SanitizeWorkflowObjectMeta sanitizes top-level ObjectMeta on workflow objects.
func SanitizeWorkflowObjectMeta(meta *metav1.ObjectMeta, hasher SensitiveDataHasher) {
	hasher = effectiveHasher(hasher)
	meta.ManagedFields = nil
	meta.Finalizers = nil
	if hasher.IsEnabled() {
		meta.UID = ""
	}
	meta.Name = hasher.HashName(meta.Name)
	if meta.Namespace != "" {
		registerProtectedName(hasher, "Namespace", meta.Namespace)
		meta.Namespace = hashKindName(hasher, "Namespace", meta.Namespace)
	}
	if meta.GenerateName != "" {
		meta.GenerateName = hasher.HashName(meta.GenerateName)
	}
	meta.Annotations = FilterAnnotations(meta.Annotations, hasher)
	meta.Labels = SanitizeLabels(meta.Labels, hasher)
	meta.OwnerReferences = SanitizeOwnerReferences(meta.OwnerReferences, hasher)
}

func scrubSecurityContextFields(
	seccomp **corev1.SeccompProfile,
	appArmor **corev1.AppArmorProfile,
	seLinux **corev1.SELinuxOptions,
	windows **corev1.WindowsSecurityContextOptions,
) {
	if *seccomp != nil && ((*seccomp).Type == corev1.SeccompProfileTypeLocalhost || (*seccomp).LocalhostProfile != nil) {
		*seccomp = nil
	}
	if *appArmor != nil && ((*appArmor).Type == corev1.AppArmorProfileTypeLocalhost || (*appArmor).LocalhostProfile != nil) {
		*appArmor = nil
	}
	*seLinux = nil
	*windows = nil
}

func sanitizePodSecurityContext(sc *corev1.PodSecurityContext) {
	if sc == nil {
		return
	}
	scrubSecurityContextFields(&sc.SeccompProfile, &sc.AppArmorProfile, &sc.SELinuxOptions, &sc.WindowsOptions)
	sc.Sysctls = nil
}

func sanitizeContainerSecurityContext(sc *corev1.SecurityContext) {
	if sc == nil {
		return
	}
	scrubSecurityContextFields(&sc.SeccompProfile, &sc.AppArmorProfile, &sc.SELinuxOptions, &sc.WindowsOptions)
}

// SanitizePodSpec strips business-specific fields and hashes sensitive label selectors, tolerations, and container names in a PodSpec:
//   - Replaces container images with pauseImage and clears Command, Args, WorkingDir, Ports, TerminationMessagePath, and DRA resource claims
//   - Hashes container names (and ephemeral targetContainerName) and SchedulingGroup.PodGroupName when --hash-names is enabled
//   - Removes container probes (LivenessProbe, ReadinessProbe, StartupProbe), Lifecycle hooks, ReadinessGates, and non-Kueue SchedulingGates
//   - Clears localhost SeccompProfile/AppArmorProfile paths, SELinuxOptions, Sysctls, and WindowsOptions on Pod and container SecurityContexts
//   - Clears ServiceAccountName (and DeprecatedServiceAccount), Hostname, HostnameOverride, Subdomain, HostAliases, and DNSConfig
//   - Removes Volumes, VolumeMounts, VolumeDevices, and ResourceClaims
//   - Removes Secrets (ImagePullSecrets, secret env/volumes)
//   - Removes Environment variables (Env and EnvFrom)
//   - Sanitizes NodeSelector, Tolerations, Affinity (NodeAffinity, PodAffinity, PodAntiAffinity), and TopologySpreadConstraints
//   - Anonymizes Spec.NodeName when --full-anonymization is enabled
func SanitizePodSpec(spec *corev1.PodSpec, pauseImage string, hasher SensitiveDataHasher) {
	if spec == nil {
		return
	}
	hasher = effectiveHasher(hasher)
	if pauseImage == "" {
		pauseImage = DefaultPauseImage
	}
	spec.Volumes = nil
	spec.ResourceClaims = nil
	if spec.Resources != nil {
		spec.Resources.Claims = nil
	}
	spec.ImagePullSecrets = nil
	spec.ServiceAccountName = ""
	spec.DeprecatedServiceAccount = ""
	spec.SchedulerName = ""
	spec.Hostname = ""
	spec.HostnameOverride = nil
	spec.Subdomain = ""
	spec.HostAliases = nil
	spec.DNSConfig = nil
	spec.ReadinessGates = nil
	spec.EvictionResponders = nil
	if len(spec.SchedulingGates) > 0 {
		kept := make([]corev1.PodSchedulingGate, 0, len(spec.SchedulingGates))
		for _, g := range spec.SchedulingGates {
			if strings.HasPrefix(strings.ToLower(g.Name), "kueue.x-k8s.io/") {
				kept = append(kept, g)
			}
		}
		if len(kept) > 0 {
			spec.SchedulingGates = kept
		} else {
			spec.SchedulingGates = nil
		}
	}
	if spec.SchedulingGroup != nil && spec.SchedulingGroup.PodGroupName != nil && *spec.SchedulingGroup.PodGroupName != "" {
		hashed := hasher.HashName(*spec.SchedulingGroup.PodGroupName)
		spec.SchedulingGroup.PodGroupName = &hashed
	}
	sanitizePodSecurityContext(spec.SecurityContext)
	if spec.NodeName != "" {
		spec.NodeName = hashKindName(hasher, "Node", spec.NodeName)
	}
	if spec.PriorityClassName != "" {
		spec.PriorityClassName = hashKindName(hasher, "PriorityClass", spec.PriorityClassName)
	}
	if spec.RuntimeClassName != nil && *spec.RuntimeClassName != "" {
		hashedRC := hashKindName(hasher, "RuntimeClass", *spec.RuntimeClassName)
		spec.RuntimeClassName = &hashedRC
	}
	spec.NodeSelector = SanitizeNodeLabels(spec.NodeSelector, hasher)
	spec.Tolerations = SanitizeTolerations(spec.Tolerations, hasher)
	spec.Affinity = SanitizeAffinity(spec.Affinity, hasher)
	if len(spec.TopologySpreadConstraints) > 0 {
		keptTSC := make([]corev1.TopologySpreadConstraint, 0, len(spec.TopologySpreadConstraints))
		for i := range spec.TopologySpreadConstraints {
			tsc := spec.TopologySpreadConstraints[i]
			if tsc.TopologyKey != "" && deniedNodeLabelKeys[strings.ToLower(tsc.TopologyKey)] {
				continue
			}
			tsc.LabelSelector = SanitizeLabelSelector(tsc.LabelSelector, hasher)
			if tsc.TopologyKey != "" {
				tsc.TopologyKey = hashLabelKeyIfNeeded(hasher, tsc.TopologyKey)
			}
			if len(tsc.MatchLabelKeys) > 0 {
				keptKeys := make([]string, 0, len(tsc.MatchLabelKeys))
				for _, k := range tsc.MatchLabelKeys {
					if deniedNodeLabelKeys[strings.ToLower(k)] {
						continue
					}
					keptKeys = append(keptKeys, hashLabelKeyIfNeeded(hasher, k))
				}
				if len(keptKeys) > 0 {
					tsc.MatchLabelKeys = keptKeys
				} else {
					tsc.MatchLabelKeys = nil
				}
			}
			keptTSC = append(keptTSC, tsc)
		}
		if len(keptTSC) > 0 {
			spec.TopologySpreadConstraints = keptTSC
		} else {
			spec.TopologySpreadConstraints = nil
		}
	}

	for i := range spec.Containers {
		sanitizeContainer(&spec.Containers[i], pauseImage, hasher)
	}
	for i := range spec.InitContainers {
		sanitizeContainer(&spec.InitContainers[i], pauseImage, hasher)
	}
	for i := range spec.EphemeralContainers {
		sanitizeEphemeralContainer(&spec.EphemeralContainers[i], pauseImage, hasher)
	}
}

func sanitizeContainer(c *corev1.Container, pauseImage string, hasher SensitiveDataHasher) {
	c.Name = hasher.HashName(c.Name)
	c.Image = pauseImage
	c.Command = nil
	c.Args = nil
	c.WorkingDir = ""
	c.Ports = nil
	c.TerminationMessagePath = ""
	c.Resources.Claims = nil
	c.Env = nil
	c.EnvFrom = nil
	c.VolumeMounts = nil
	c.VolumeDevices = nil
	c.LivenessProbe = nil
	c.ReadinessProbe = nil
	c.StartupProbe = nil
	c.Lifecycle = nil
	sanitizeContainerSecurityContext(c.SecurityContext)
}

func sanitizeEphemeralContainer(c *corev1.EphemeralContainer, pauseImage string, hasher SensitiveDataHasher) {
	sanitizeContainer((*corev1.Container)(&c.EphemeralContainerCommon), pauseImage, hasher)
	if c.TargetContainerName != "" {
		c.TargetContainerName = hasher.HashName(c.TargetContainerName)
	}
}

func sanitizePodTemplateSpec(tpl *corev1.PodTemplateSpec, pauseImage string, hasher SensitiveDataHasher, stripLongRunning bool) {
	if tpl == nil {
		return
	}
	// Strip admission-injected runtime fields BEFORE hashing metadata so discarded values
	// never pollute --dictionary-file.
	stripKueueAdmissionInjectedTemplateFields(tpl, stripLongRunning)
	sanitizeTemplateObjectMeta(&tpl.ObjectMeta, hasher)
	SanitizePodSpec(&tpl.Spec, pauseImage, hasher)
}

// SanitizePodTemplateSpec sanitizes both the template ObjectMeta and PodSpec, and strips
// Kueue admission-injected runtime fields (kueue.x-k8s.io/topology gate, workload/queue/podset
// template metadata) and non-Deployment chamber hold markers.
func SanitizePodTemplateSpec(tpl *corev1.PodTemplateSpec, pauseImage string, hasher SensitiveDataHasher) {
	sanitizePodTemplateSpec(tpl, pauseImage, hasher, true)
}

func toMapWithoutStatus(obj any) map[string]any {
	raw, err := json.Marshal(obj)
	if err != nil {
		log.Printf("WARN failed to marshal sanitized object %T: %v", obj, err)
		return nil
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		log.Printf("WARN failed to unmarshal sanitized object %T: %v", obj, err)
		return nil
	}
	delete(m, "status")
	return m
}
