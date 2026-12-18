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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	schedulingv1alpha3 "k8s.io/api/scheduling/v1alpha3"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"
	leaderworkersetv1 "sigs.k8s.io/lws/api/leaderworkerset/v1"
)

func sanitizeTopologyConstraints(in []schedulingv1alpha3.TopologyConstraint, hasher SensitiveDataHasher) []schedulingv1alpha3.TopologyConstraint {
	if len(in) == 0 {
		return nil
	}
	kept := make([]schedulingv1alpha3.TopologyConstraint, 0, len(in))
	for _, tc := range in {
		if tc.Key == "" || deniedNodeLabelKeys[strings.ToLower(tc.Key)] {
			continue
		}
		tc.Key = hashLabelKeyIfNeeded(hasher, tc.Key)
		kept = append(kept, tc)
	}
	if len(kept) == 0 {
		return nil
	}
	return kept
}

func sanitizePodGroupSchedulingConstraints(c *schedulingv1alpha3.WorkloadPodGroupSchedulingConstraints, hasher SensitiveDataHasher) *schedulingv1alpha3.WorkloadPodGroupSchedulingConstraints {
	if c == nil {
		return nil
	}
	c.Topology = sanitizeTopologyConstraints(c.Topology, hasher)
	if len(c.Topology) == 0 {
		return nil
	}
	return c
}

func sanitizeCompositeSchedulingConstraints(c *schedulingv1alpha3.WorkloadCompositePodGroupSchedulingConstraints, hasher SensitiveDataHasher) *schedulingv1alpha3.WorkloadCompositePodGroupSchedulingConstraints {
	if c == nil {
		return nil
	}
	c.Topology = sanitizeTopologyConstraints(c.Topology, hasher)
	if len(c.Topology) == 0 {
		return nil
	}
	return c
}

func sanitizeJobSpec(spec *batchv1.JobSpec, pauseImage string, hasher SensitiveDataHasher) {
	if spec == nil {
		return
	}
	hasher = effectiveHasher(hasher)
	spec.Selector = SanitizeLabelSelector(spec.Selector, hasher)
	if spec.Scheduling != nil {
		spec.Scheduling.ResourceClaims = nil
		spec.Scheduling.SchedulingConstraints = sanitizePodGroupSchedulingConstraints(spec.Scheduling.SchedulingConstraints, hasher)
	}
	if spec.PodFailurePolicy != nil {
		for i := range spec.PodFailurePolicy.Rules {
			rule := &spec.PodFailurePolicy.Rules[i]
			if rule.OnExitCodes != nil && rule.OnExitCodes.ContainerName != nil && *rule.OnExitCodes.ContainerName != "" {
				hashed := hasher.HashName(*rule.OnExitCodes.ContainerName)
				rule.OnExitCodes.ContainerName = &hashed
			}
		}
	}
	SanitizePodTemplateSpec(&spec.Template, pauseImage, hasher)
}

// SanitizeJob sanitizes a batch/v1 Job for workflows.json.
func SanitizeJob(job *batchv1.Job, pauseImage string, hasher SensitiveDataHasher) map[string]any {
	if job == nil {
		return nil
	}
	hasher = effectiveHasher(hasher)
	shallow := *job
	shallow.ManagedFields = nil
	shallow.Status = batchv1.JobStatus{}
	cp := shallow.DeepCopy()
	cp.TypeMeta = metav1.TypeMeta{APIVersion: "batch/v1", Kind: "Job"}
	SanitizeWorkflowObjectMeta(&cp.ObjectMeta, hasher)
	stripLongRunningAnnotation(&cp.ObjectMeta)
	sanitizeJobSpec(&cp.Spec, pauseImage, hasher)
	return toMapWithoutStatus(cp)
}

// SanitizeJobSet sanitizes a jobset.x-k8s.io/v1alpha2 JobSet for workflows.json.
func SanitizeJobSet(js *jobsetv1alpha2.JobSet, pauseImage string, hasher SensitiveDataHasher) map[string]any {
	if js == nil {
		return nil
	}
	hasher = effectiveHasher(hasher)
	shallow := *js
	shallow.ManagedFields = nil
	shallow.Status = jobsetv1alpha2.JobSetStatus{}
	cp := shallow.DeepCopy()
	cp.TypeMeta = metav1.TypeMeta{APIVersion: jobsetv1alpha2.GroupVersion.String(), Kind: "JobSet"}
	SanitizeWorkflowObjectMeta(&cp.ObjectMeta, hasher)
	stripLongRunningAnnotation(&cp.ObjectMeta)
	cp.Spec.VolumeClaimPolicies = nil
	if cp.Spec.Network != nil {
		cp.Spec.Network.Subdomain = ""
	}
	if cp.Spec.Coordinator != nil {
		if hasher.IsEnabled() {
			// JobSet's coordinator label "<jobset>-<rj>-<j>-<p>.<jobset>" must be <= 63 bytes,
			// which a 34-char h-<32-hex> JobSet name cannot satisfy (2*34 > 63). Coordinator is
			// purely an app-networking endpoint annotation and unused by Kueue scheduling.
			cp.Spec.Coordinator = nil
		}
	}
	if cp.Spec.SuccessPolicy != nil {
		for i, name := range cp.Spec.SuccessPolicy.TargetReplicatedJobs {
			cp.Spec.SuccessPolicy.TargetReplicatedJobs[i] = hasher.HashPodSetName(name)
		}
	}
	if cp.Spec.FailurePolicy != nil {
		for i := range cp.Spec.FailurePolicy.Rules {
			rule := &cp.Spec.FailurePolicy.Rules[i]
			// Always strip failure message regex patterns (proprietary app logs, unused by pause-container replay).
			rule.OnJobFailureMessagePatterns = nil
			if hasher.IsEnabled() && rule.Name != "" {
				// JobSet FailurePolicyRule.Name requires ^[A-Za-z]([A-Za-z0-9_,:]*[A-Za-z0-9_])?$ (no hyphens).
				rule.Name = hashFailurePolicyRuleName(hasher, rule.Name)
			}
			for j, name := range rule.TargetReplicatedJobs {
				rule.TargetReplicatedJobs[j] = hasher.HashPodSetName(name)
			}
		}
	}
	if cp.Spec.Scheduling != nil {
		cp.Spec.Scheduling.SchedulingConstraints = sanitizeCompositeSchedulingConstraints(cp.Spec.Scheduling.SchedulingConstraints, hasher)
		for i := range cp.Spec.Scheduling.ReplicatedJobs {
			rjs := &cp.Spec.Scheduling.ReplicatedJobs[i]
			for j, name := range rjs.TargetReplicatedJobs {
				rjs.TargetReplicatedJobs[j] = hasher.HashPodSetName(name)
			}
			rjs.SchedulingConstraints = sanitizeCompositeSchedulingConstraints(rjs.SchedulingConstraints, hasher)
			if rjs.Job != nil {
				rjs.Job.ResourceClaims = nil
				rjs.Job.SchedulingConstraints = sanitizePodGroupSchedulingConstraints(rjs.Job.SchedulingConstraints, hasher)
			}
		}
	}
	for i := range cp.Spec.ReplicatedJobs {
		rj := &cp.Spec.ReplicatedJobs[i]
		rj.Name = hasher.HashPodSetName(rj.Name)
		if rj.GroupName != "" {
			rj.GroupName = hasher.HashPodSetName(rj.GroupName)
		}
		for j := range rj.DependsOn {
			rj.DependsOn[j].Name = hasher.HashPodSetName(rj.DependsOn[j].Name)
		}
		sanitizeTemplateObjectMeta(&rj.Template.ObjectMeta, hasher)
		stripLongRunningAnnotation(&rj.Template.ObjectMeta)
		sanitizeJobSpec(&rj.Template.Spec, pauseImage, hasher)
	}
	cp.Status = jobsetv1alpha2.JobSetStatus{}
	return toMapWithoutStatus(cp)
}

// SanitizeLeaderWorkerSet sanitizes a leaderworkerset.x-k8s.io/v1 LeaderWorkerSet for workflows.json.
func SanitizeLeaderWorkerSet(lws *leaderworkersetv1.LeaderWorkerSet, pauseImage string, hasher SensitiveDataHasher) map[string]any {
	if lws == nil {
		return nil
	}
	hasher = effectiveHasher(hasher)
	shallow := *lws
	shallow.ManagedFields = nil
	shallow.Status = leaderworkersetv1.LeaderWorkerSetStatus{}
	cp := shallow.DeepCopy()
	cp.TypeMeta = metav1.TypeMeta{APIVersion: leaderworkersetv1.GroupVersion.String(), Kind: "LeaderWorkerSet"}
	SanitizeWorkflowObjectMeta(&cp.ObjectMeta, hasher)
	stripLongRunningAnnotation(&cp.ObjectMeta)
	cp.Spec.LeaderWorkerTemplate.VolumeClaimTemplates = nil
	if cp.Spec.PlacementPolicy != nil {
		pp := cp.Spec.PlacementPolicy
		if pp.Topology != "" {
			if deniedNodeLabelKeys[strings.ToLower(pp.Topology)] {
				pp.Topology = ""
				pp.Type = leaderworkersetv1.PlacementNone
			} else {
				pp.Topology = hashLabelKeyIfNeeded(hasher, pp.Topology)
			}
		}
		if pp.SubGroup != nil && pp.SubGroup.Topology != "" {
			if deniedNodeLabelKeys[strings.ToLower(pp.SubGroup.Topology)] {
				pp.SubGroup = nil
			} else {
				pp.SubGroup.Topology = hashLabelKeyIfNeeded(hasher, pp.SubGroup.Topology)
			}
		}
		if pp.Topology == "" && pp.SubGroup == nil {
			cp.Spec.PlacementPolicy = nil
		}
	}
	if cp.Spec.Scheduling != nil {
		cp.Spec.Scheduling.SchedulingConstraints = sanitizeCompositeSchedulingConstraints(cp.Spec.Scheduling.SchedulingConstraints, hasher)
		if cp.Spec.Scheduling.Replica != nil {
			cp.Spec.Scheduling.Replica.SchedulingConstraints = sanitizeCompositeSchedulingConstraints(cp.Spec.Scheduling.Replica.SchedulingConstraints, hasher)
			if cp.Spec.Scheduling.Replica.Leader != nil {
				cp.Spec.Scheduling.Replica.Leader.ResourceClaims = nil
				cp.Spec.Scheduling.Replica.Leader.SchedulingConstraints = sanitizePodGroupSchedulingConstraints(cp.Spec.Scheduling.Replica.Leader.SchedulingConstraints, hasher)
			}
			if cp.Spec.Scheduling.Replica.Worker != nil {
				cp.Spec.Scheduling.Replica.Worker.ResourceClaims = nil
				cp.Spec.Scheduling.Replica.Worker.SchedulingConstraints = sanitizePodGroupSchedulingConstraints(cp.Spec.Scheduling.Replica.Worker.SchedulingConstraints, hasher)
			}
		}
	}
	if cp.Spec.LeaderWorkerTemplate.LeaderTemplate != nil {
		SanitizePodTemplateSpec(cp.Spec.LeaderWorkerTemplate.LeaderTemplate, pauseImage, hasher)
	}
	SanitizePodTemplateSpec(&cp.Spec.LeaderWorkerTemplate.WorkerTemplate, pauseImage, hasher)
	cp.Status = leaderworkersetv1.LeaderWorkerSetStatus{}
	return toMapWithoutStatus(cp)
}

// ComputePodTemplateRevisionHash returns a deterministic privacy-preserving revision digest
// ("th-<16-hex>") of a PodTemplateSpec prior to image/command/env sanitization so Deployment
// rolling upgrades remain observable in workflows.json and trigger authentic ReplicaSet rollouts
// during chamber replay without leaking container images, arguments, or environment variables.
// When any enabled SensitiveDataHasher is provided, the digest is derived through an unrecorded
// keyed hash (never falling back to unsalted SHA-256 and never polluting the dictionary).
func ComputePodTemplateRevisionHash(tpl *corev1.PodTemplateSpec, hasher SensitiveDataHasher) string {
	if tpl == nil {
		return ""
	}
	hasher = effectiveHasher(hasher)
	cp := *tpl
	cp.ObjectMeta.ManagedFields = nil
	cp.ObjectMeta.CreationTimestamp = metav1.Time{}
	rawBytes, err := json.Marshal(&cp)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(rawBytes)
	if hasher.IsEnabled() {
		hashed := hashUnrecordedName(hasher, "deployment-template:"+hex.EncodeToString(sum[:]))
		if trimmed, ok := strings.CutPrefix(hashed, "h-"); ok && len(trimmed) >= 16 {
			return "th-" + trimmed[:16]
		}
		finalSum := sha256.Sum256([]byte(hashed))
		return "th-" + hex.EncodeToString(finalSum[:8])
	}
	return "th-" + hex.EncodeToString(sum[:8])
}

// SanitizeDeployment sanitizes an apps/v1 Deployment for workflows.json while stamping
// kueue-optimizer.gke.io/template-hash on spec.template.metadata.annotations so rolling
// upgrades across image/command/env changes survive sanitization.
func SanitizeDeployment(deploy *appsv1.Deployment, pauseImage string, hasher SensitiveDataHasher) map[string]any {
	if deploy == nil {
		return nil
	}
	hasher = effectiveHasher(hasher)
	shallow := *deploy
	shallow.ManagedFields = nil
	shallow.Status = appsv1.DeploymentStatus{}
	cp := shallow.DeepCopy()
	cp.TypeMeta = metav1.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"}
	tplHash := ComputePodTemplateRevisionHash(&cp.Spec.Template, hasher)
	SanitizeWorkflowObjectMeta(&cp.ObjectMeta, hasher)
	cp.Spec.Selector = SanitizeLabelSelector(cp.Spec.Selector, hasher)
	// Preserve kueue-optimizer.gke.io/long-running-pod on Deployments while stripping admission-injected Kueue fields.
	sanitizePodTemplateSpec(&cp.Spec.Template, pauseImage, hasher, false)
	if tplHash != "" {
		if cp.Spec.Template.Annotations == nil {
			cp.Spec.Template.Annotations = make(map[string]string, 1)
		}
		cp.Spec.Template.Annotations[KueueOptimizerTemplateHashAnnot] = tplHash
	}
	cp.Status = appsv1.DeploymentStatus{}
	return toMapWithoutStatus(cp)
}

func sanitizeServiceSpec(spec *corev1.ServiceSpec, hasher SensitiveDataHasher) {
	if spec == nil {
		return
	}
	spec.Selector = SanitizeLabels(spec.Selector, hasher)
	spec.Ports = nil
	if spec.ClusterIP != corev1.ClusterIPNone {
		spec.ClusterIP = ""
	}
	if len(spec.ClusterIPs) != 1 || spec.ClusterIPs[0] != corev1.ClusterIPNone {
		spec.ClusterIPs = nil
	}
	spec.ExternalIPs = nil
	spec.LoadBalancerIP = ""
	spec.LoadBalancerSourceRanges = nil
	spec.LoadBalancerClass = nil
	spec.ExternalName = ""
	if spec.Type == corev1.ServiceTypeExternalName {
		spec.Type = corev1.ServiceTypeClusterIP
	}
}

func sanitizeRayClusterSpec(spec *rayv1.RayClusterSpec, pauseImage string, hasher SensitiveDataHasher) {
	if spec == nil {
		return
	}
	hasher = effectiveHasher(hasher)
	if pauseImage == "" {
		pauseImage = DefaultPauseImage
	}
	spec.HeadServiceAnnotations = FilterAnnotations(spec.HeadServiceAnnotations, hasher)
	if spec.AutoscalerOptions != nil {
		if spec.AutoscalerOptions.Image != nil && *spec.AutoscalerOptions.Image != "" {
			img := pauseImage
			spec.AutoscalerOptions.Image = &img
		}
		spec.AutoscalerOptions.Command = nil
		spec.AutoscalerOptions.Args = nil
		spec.AutoscalerOptions.Env = nil
		spec.AutoscalerOptions.EnvFrom = nil
		spec.AutoscalerOptions.VolumeMounts = nil
		sanitizeContainerSecurityContext(spec.AutoscalerOptions.SecurityContext)
		if spec.AutoscalerOptions.Resources != nil {
			spec.AutoscalerOptions.Resources.Claims = nil
		}
	}
	if spec.HistoryServerOptions != nil && spec.HistoryServerOptions.CollectorOptions != nil {
		co := spec.HistoryServerOptions.CollectorOptions
		if co.Image != nil && *co.Image != "" {
			img := pauseImage
			co.Image = &img
		}
		co.Env = nil
		sanitizeContainerSecurityContext(co.SecurityContext)
		if co.Resources != nil {
			co.Resources.Claims = nil
		}
	}
	spec.GcsFaultToleranceOptions = nil
	if spec.AuthOptions != nil {
		spec.AuthOptions.SecretName = nil
	}
	spec.NetworkPolicy = nil
	spec.HeadGroupSpec.RayStartParams = nil
	spec.HeadGroupSpec.Resources = nil
	spec.HeadGroupSpec.EnableIngress = nil
	spec.HeadGroupSpec.IngressOptions = nil
	spec.HeadGroupSpec.Labels = SanitizeLabels(spec.HeadGroupSpec.Labels, hasher)
	if spec.HeadGroupSpec.HeadService != nil {
		SanitizeWorkflowObjectMeta(&spec.HeadGroupSpec.HeadService.ObjectMeta, hasher)
		sanitizeServiceSpec(&spec.HeadGroupSpec.HeadService.Spec, hasher)
		spec.HeadGroupSpec.HeadService.Status = corev1.ServiceStatus{}
	}
	SanitizePodTemplateSpec(&spec.HeadGroupSpec.Template, pauseImage, hasher)
	for i := range spec.WorkerGroupSpecs {
		w := &spec.WorkerGroupSpecs[i]
		w.GroupName = hasher.HashPodSetName(w.GroupName)
		w.RayStartParams = nil
		w.Resources = nil
		w.ScaleStrategy = rayv1.ScaleStrategy{}
		w.LabelRefs = nil
		w.Labels = SanitizeLabels(w.Labels, hasher)
		SanitizePodTemplateSpec(&w.Template, pauseImage, hasher)
	}
}

// SanitizeRayJob sanitizes a ray.io/v1 RayJob for workflows.json.
func SanitizeRayJob(rj *rayv1.RayJob, pauseImage string, hasher SensitiveDataHasher) map[string]any {
	if rj == nil {
		return nil
	}
	hasher = effectiveHasher(hasher)
	shallow := *rj
	shallow.ManagedFields = nil
	shallow.Status = rayv1.RayJobStatus{}
	cp := shallow.DeepCopy()
	cp.TypeMeta = metav1.TypeMeta{APIVersion: rayv1.GroupVersion.String(), Kind: "RayJob"}
	SanitizeWorkflowObjectMeta(&cp.ObjectMeta, hasher)
	stripLongRunningAnnotation(&cp.ObjectMeta)
	cp.Spec.Entrypoint = ""
	cp.Spec.EntrypointResources = ""
	cp.Spec.RuntimeEnvYAML = ""
	cp.Spec.JobId = ""
	cp.Spec.Metadata = nil
	cp.Spec.ClusterSelector = SanitizeLabels(cp.Spec.ClusterSelector, hasher)
	if cp.Spec.SubmitterPodTemplate != nil {
		SanitizePodTemplateSpec(cp.Spec.SubmitterPodTemplate, pauseImage, hasher)
	}
	sanitizeRayClusterSpec(cp.Spec.RayClusterSpec, pauseImage, hasher)
	return toMapWithoutStatus(cp)
}

// SanitizeRayCluster sanitizes a ray.io/v1 RayCluster for workflows.json.
func SanitizeRayCluster(rc *rayv1.RayCluster, pauseImage string, hasher SensitiveDataHasher) map[string]any {
	if rc == nil {
		return nil
	}
	hasher = effectiveHasher(hasher)
	shallow := *rc
	shallow.ManagedFields = nil
	shallow.Status = rayv1.RayClusterStatus{}
	cp := shallow.DeepCopy()
	cp.TypeMeta = metav1.TypeMeta{APIVersion: rayv1.GroupVersion.String(), Kind: "RayCluster"}
	SanitizeWorkflowObjectMeta(&cp.ObjectMeta, hasher)
	stripLongRunningAnnotation(&cp.ObjectMeta)
	sanitizeRayClusterSpec(&cp.Spec, pauseImage, hasher)
	return toMapWithoutStatus(cp)
}

// SanitizeStandaloneKueuePod sanitizes a standalone Kueue-managed v1/Pod for workflows.json.
func SanitizeStandaloneKueuePod(pod *corev1.Pod, pauseImage string, hasher SensitiveDataHasher) map[string]any {
	if pod == nil {
		return nil
	}
	hasher = effectiveHasher(hasher)
	shallow := *pod
	shallow.ManagedFields = nil
	shallow.Status = corev1.PodStatus{}
	cp := shallow.DeepCopy()
	cp.TypeMeta = metav1.TypeMeta{APIVersion: "v1", Kind: "Pod"}
	// Strip admission-injected fields BEFORE hashing metadata so discarded keys never pollute the dictionary.
	stripKueueAdmissionInjectedFields(&cp.ObjectMeta, &cp.Spec, true)
	SanitizeWorkflowObjectMeta(&cp.ObjectMeta, hasher)
	SanitizePodSpec(&cp.Spec, pauseImage, hasher)
	return toMapWithoutStatus(cp)
}
