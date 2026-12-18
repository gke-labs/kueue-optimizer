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
	"maps"
	"reflect"
	"slices"
	"sort"
	"strings"
	"testing"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
)

func TestPodSpecProbesLifecycleAndIdentitySanitization(t *testing.T) {
	secretProbe := &corev1.Probe{
		ProbeHandler: corev1.ProbeHandler{
			Exec: &corev1.ExecAction{Command: []string{"/bin/check", testSecretValue}},
			HTTPGet: &corev1.HTTPGetAction{
				Path:        "/" + testSecretValue,
				HTTPHeaders: []corev1.HTTPHeader{{Name: "Authorization", Value: testSecretValue}},
			},
		},
	}
	secretLifecycle := &corev1.Lifecycle{
		PostStart: &corev1.LifecycleHandler{
			Exec: &corev1.ExecAction{Command: []string{"/bin/post-start", testSecretValue}},
		},
		PreStop: &corev1.LifecycleHandler{
			HTTPGet: &corev1.HTTPGetAction{
				HTTPHeaders: []corev1.HTTPHeader{{Name: "X-Auth-Token", Value: testSecretValue}},
			},
		},
	}

	spec := &corev1.PodSpec{
		ServiceAccountName:       testSecretValue,
		DeprecatedServiceAccount: testSecretValue,
		Hostname:                 testSecretValue,
		HostnameOverride:         ptr.To(testSecretValue),
		Subdomain:                testSecretValue,
		HostAliases:              []corev1.HostAlias{{IP: testSecretIP, Hostnames: []string{testSecretValue}}},
		DNSConfig:                &corev1.PodDNSConfig{Nameservers: []string{testSecretIP}, Searches: []string{testSecretValue}},
		Containers: []corev1.Container{
			{
				Name:           "main",
				Image:          testSecretImage,
				LivenessProbe:  secretProbe.DeepCopy(),
				ReadinessProbe: secretProbe.DeepCopy(),
				StartupProbe:   secretProbe.DeepCopy(),
				Lifecycle:      secretLifecycle.DeepCopy(),
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")},
				},
			},
		},
		InitContainers: []corev1.Container{
			{
				Name:           "init",
				Image:          testSecretImage,
				LivenessProbe:  secretProbe.DeepCopy(),
				ReadinessProbe: secretProbe.DeepCopy(),
				StartupProbe:   secretProbe.DeepCopy(),
				Lifecycle:      secretLifecycle.DeepCopy(),
			},
		},
		EphemeralContainers: []corev1.EphemeralContainer{
			{
				EphemeralContainerCommon: corev1.EphemeralContainerCommon{
					Name:           "debug",
					Image:          testSecretImage,
					LivenessProbe:  secretProbe.DeepCopy(),
					ReadinessProbe: secretProbe.DeepCopy(),
					StartupProbe:   secretProbe.DeepCopy(),
					Lifecycle:      secretLifecycle.DeepCopy(),
				},
			},
		},
	}

	SanitizePodSpec(spec, DefaultPauseImage, NewSensitiveDataHasher(nil, nil))

	for _, f := range []struct {
		name  string
		value string
	}{
		{"ServiceAccountName", spec.ServiceAccountName},
		{"DeprecatedServiceAccount", spec.DeprecatedServiceAccount},
		{"Hostname", spec.Hostname},
		{"Subdomain", spec.Subdomain},
	} {
		if f.value != "" {
			t.Errorf("expected PodSpec.%s to be cleared, got %q", f.name, f.value)
		}
	}
	if spec.HostnameOverride != nil {
		t.Errorf("expected PodSpec.HostnameOverride to be nil, got %q", *spec.HostnameOverride)
	}
	if len(spec.HostAliases) > 0 {
		t.Errorf("expected PodSpec.HostAliases to be nil, got %v", spec.HostAliases)
	}
	if spec.DNSConfig != nil {
		t.Errorf("expected PodSpec.DNSConfig to be nil, got %v", spec.DNSConfig)
	}

	for _, c := range append(slices.Clone(spec.Containers), spec.InitContainers...) {
		for _, f := range []struct {
			name  string
			isNil bool
		}{
			{"LivenessProbe", c.LivenessProbe == nil},
			{"ReadinessProbe", c.ReadinessProbe == nil},
			{"StartupProbe", c.StartupProbe == nil},
			{"Lifecycle", c.Lifecycle == nil},
		} {
			if !f.isNil {
				t.Errorf("container %q expected %s to be nil", c.Name, f.name)
			}
		}
	}
	for _, ec := range spec.EphemeralContainers {
		for _, f := range []struct {
			name  string
			isNil bool
		}{
			{"LivenessProbe", ec.LivenessProbe == nil},
			{"ReadinessProbe", ec.ReadinessProbe == nil},
			{"StartupProbe", ec.StartupProbe == nil},
			{"Lifecycle", ec.Lifecycle == nil},
		} {
			if !f.isNil {
				t.Errorf("ephemeralContainer %q expected %s to be nil", ec.Name, f.name)
			}
		}
	}
	if gotCPU := spec.Containers[0].Resources.Requests[corev1.ResourceCPU]; !gotCPU.Equal(resource.MustParse("1")) {
		t.Errorf("expected container CPU request to be preserved, got %v", gotCPU)
	}
}

func TestComputePodResourceRequest(t *testing.T) {
	container := func(name string, requests corev1.ResourceList) corev1.Container {
		return corev1.Container{Name: name, Resources: corev1.ResourceRequirements{Requests: requests}}
	}
	sidecar := func(name string, requests corev1.ResourceList) corev1.Container {
		c := container(name, requests)
		c.RestartPolicy = new(corev1.ContainerRestartPolicyAlways)
		return c
	}
	cpu := func(v string) corev1.ResourceList {
		return corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(v)}
	}
	cpuMem := func(c, m string) corev1.ResourceList {
		return corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(c), corev1.ResourceMemory: resource.MustParse(m)}
	}

	tests := []struct {
		name string
		pod  *corev1.Pod
		want corev1.ResourceList
	}{
		{
			name: "nil pod has no requests",
			pod:  nil,
			want: corev1.ResourceList{},
		},
		{
			name: "sidecar listed after an init container does not add to its peak",
			pod: &corev1.Pod{Spec: corev1.PodSpec{
				InitContainers: []corev1.Container{container("init", cpuMem("4", "1Gi")), sidecar("sidecar", cpuMem("1", "2Gi"))},
				Containers:     []corev1.Container{container("main", cpuMem("1", "1Gi"))},
			}},
			want: cpuMem("4", "3Gi"),
		},
		{
			name: "sidecar listed before an init container adds to its peak",
			pod: &corev1.Pod{Spec: corev1.PodSpec{
				InitContainers: []corev1.Container{sidecar("sidecar", cpu("1")), container("init", cpu("4"))},
				Containers:     []corev1.Container{container("main", cpu("1"))},
			}},
			want: cpu("5"),
		},
		{
			name: "sidecar adds to the regular containers",
			pod: &corev1.Pod{Spec: corev1.PodSpec{
				InitContainers: []corev1.Container{sidecar("sidecar", cpu("2"))},
				Containers:     []corev1.Container{container("main", cpu("1"))},
			}},
			want: cpu("3"),
		},
		{
			name: "pod overhead is added",
			pod: &corev1.Pod{Spec: corev1.PodSpec{
				Containers: []corev1.Container{container("main", cpu("1"))},
				Overhead:   cpu("250m"),
			}},
			want: cpu("1250m"),
		},
		{
			name: "zero overhead entry adds no resource",
			pod: &corev1.Pod{Spec: corev1.PodSpec{
				Containers: []corev1.Container{container("main", cpu("1"))},
				Overhead:   corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("0")},
			}},
			want: cpu("1"),
		},
		{
			name: "pod-level request sets its resource",
			pod: &corev1.Pod{Spec: corev1.PodSpec{
				Containers: []corev1.Container{container("main", cpuMem("1", "1Gi"))},
				Resources:  &corev1.ResourceRequirements{Requests: cpu("4")},
			}},
			want: cpuMem("4", "1Gi"),
		},
	}

	asStrings := func(l corev1.ResourceList) map[corev1.ResourceName]string {
		out := make(map[corev1.ResourceName]string, len(l))
		for rName, qty := range l {
			out[rName] = qty.String()
		}
		return out
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, want := asStrings(ComputePodResourceRequest(tc.pod)), asStrings(tc.want)
			if !maps.Equal(got, want) {
				t.Errorf("ComputePodResourceRequest() = %v, want %v", got, want)
			}
		})
	}
}

func TestSanitizeRayClusterSpecClearsKubeRayV18Fields(t *testing.T) {
	newSpec := func() rayv1.RayClusterSpec {
		return rayv1.RayClusterSpec{
			IdleTerminationOptions: &rayv1.IdleTerminationOptions{
				TimeoutSeconds: ptr.To(int32(300)),
			},
			HeadGroupSpec: rayv1.HeadGroupSpec{
				Template: corev1.PodTemplateSpec{
					Spec: corev1.PodSpec{
						Containers: []corev1.Container{{Name: "head", Image: testSecretImage}},
					},
				},
			},
			WorkerGroupSpecs: []rayv1.WorkerGroupSpec{
				{
					GroupName: "workers",
					ScaleStrategy: rayv1.ScaleStrategy{
						WorkersToDelete: []string{"leak-worker-pod-0"},
						ScaleGate:       []rayv1.ScaleGate{{Type: "leak-gate.example.com/hold"}},
					},
					LabelRefs: []rayv1.LabelRef{
						{
							Name: "leak-ray-label",
							ValueFrom: rayv1.LabelRefSource{
								NodeRef: rayv1.NodeFieldRef{
									FieldPath: "metadata.labels['leak-topology.example.com/rack']",
								},
							},
						},
					},
					Template: corev1.PodTemplateSpec{
						Spec: corev1.PodSpec{
							Containers: []corev1.Container{{Name: "worker", Image: testSecretImage}},
						},
					},
				},
			},
			HistoryServerOptions: &rayv1.HistoryServerOptions{
				CollectorOptions: &rayv1.CollectorOptions{
					Image: ptr.To(testSecretImage),
					SecurityContext: &corev1.SecurityContext{
						RunAsNonRoot: ptr.To(true),
						SELinuxOptions: &corev1.SELinuxOptions{
							User:  "leak_selinux_u",
							Level: "s0:c123,c456",
						},
						SeccompProfile: &corev1.SeccompProfile{
							Type:             corev1.SeccompProfileTypeLocalhost,
							LocalhostProfile: ptr.To("profiles/leak-seccomp.json"),
						},
						WindowsOptions: &corev1.WindowsSecurityContextOptions{
							GMSACredentialSpecName: ptr.To("leak-gmsa-spec"),
						},
					},
				},
			},
		}
	}

	cases := []struct {
		name     string
		sanitize func() map[string]any
	}{
		{
			name: "RayCluster",
			sanitize: func() map[string]any {
				spec := newSpec()
				return SanitizeRayCluster(&rayv1.RayCluster{
					ObjectMeta: metav1.ObjectMeta{Name: "rc-v18", Namespace: "ai-lab"},
					Spec:       spec,
				}, DefaultPauseImage, nil)
			},
		},
		{
			name: "RayJob",
			sanitize: func() map[string]any {
				spec := newSpec()
				return SanitizeRayJob(&rayv1.RayJob{
					ObjectMeta: metav1.ObjectMeta{Name: "rj-v18", Namespace: "ai-lab"},
					Spec:       rayv1.RayJobSpec{RayClusterSpec: &spec},
				}, DefaultPauseImage, nil)
			},
		},
	}

	forbidden := []string{
		"leak-",
		"leak_selinux",
		"scaleGate",
		"labelRefs",
		"seLinuxOptions",
		"windowsOptions",
		"localhostProfile",
	}
	required := []string{
		`"runAsNonRoot":true`,
		`"timeoutSeconds":300`,
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw, err := json.Marshal(tc.sanitize())
			if err != nil {
				t.Fatalf("json.Marshal(%s): %v", tc.name, err)
			}
			got := string(raw)
			for _, f := range forbidden {
				if strings.Contains(got, f) {
					t.Errorf("%s leaked %q in %s", tc.name, f, got)
				}
			}
			for _, req := range required {
				if !strings.Contains(got, req) {
					t.Errorf("%s missing expected %q in %s", tc.name, req, got)
				}
			}
		})
	}
}

func TestRayAPIFieldSetReviewedForSanitization(t *testing.T) {
	checks := []struct {
		typ  reflect.Type
		want []string
	}{
		{
			typ: reflect.TypeOf(rayv1.RayClusterSpec{}),
			want: []string{
				"AuthOptions",
				"AutoscalerOptions",
				"EnableInTreeAutoscaling",
				"GcsFaultToleranceOptions",
				"HeadGroupSpec",
				"HeadServiceAnnotations",
				"HistoryServerOptions",
				"IdleSuspend",
				"IdleTerminationOptions",
				"ManagedBy",
				"NetworkPolicy",
				"RayVersion",
				"Suspend",
				"TLSOptions",
				"UpgradeStrategy",
				"WorkerGroupSpecs",
			},
		},
		{
			typ: reflect.TypeOf(rayv1.HeadGroupSpec{}),
			want: []string{
				"EnableIngress",
				"HeadService",
				"IngressOptions",
				"Labels",
				"RayStartParams",
				"Resources",
				"ServiceType",
				"Template",
			},
		},
		{
			typ: reflect.TypeOf(rayv1.WorkerGroupSpec{}),
			want: []string{
				"GroupName",
				"IdleTimeoutSeconds",
				"LabelRefs",
				"Labels",
				"MaxReplicas",
				"MinReplicas",
				"NumOfHosts",
				"Priority",
				"RayStartParams",
				"Replicas",
				"Resources",
				"ScaleStrategy",
				"Suspend",
				"Template",
			},
		},
		{
			typ: reflect.TypeOf(rayv1.ScaleStrategy{}),
			want: []string{
				"ScaleGate",
				"WorkersToDelete",
			},
		},
		{
			typ: reflect.TypeOf(rayv1.AutoscalerOptions{}),
			want: []string{
				"Args",
				"Command",
				"Env",
				"EnvFrom",
				"IdleTimeoutSeconds",
				"Image",
				"ImagePullPolicy",
				"Resources",
				"SecurityContext",
				"UpscalingMode",
				"Version",
				"VolumeMounts",
			},
		},
		{
			typ:  reflect.TypeOf(rayv1.HistoryServerOptions{}),
			want: []string{"CollectorOptions"},
		},
		{
			typ: reflect.TypeOf(rayv1.CollectorOptions{}),
			want: []string{
				"Env",
				"Image",
				"ImagePullPolicy",
				"Resources",
				"SecurityContext",
			},
		},
		{
			typ: reflect.TypeOf(rayv1.AuthOptions{}),
			want: []string{
				"EnableK8sTokenAuth",
				"Mode",
				"SecretName",
			},
		},
		{
			typ:  reflect.TypeOf(rayv1.TLSOptions{}),
			want: []string{"Enabled"},
		},
		{
			typ: reflect.TypeOf(rayv1.IdleTerminationOptions{}),
			want: []string{
				"Policy",
				"TimeoutSeconds",
			},
		},
		{
			typ: reflect.TypeOf(rayv1.RayJobSpec{}),
			want: []string{
				"ActiveDeadlineSeconds",
				"BackoffLimit",
				"ClusterSelector",
				"DeletionStrategy",
				"Entrypoint",
				"EntrypointNumCpus",
				"EntrypointNumGpus",
				"EntrypointResources",
				"JobId",
				"ManagedBy",
				"Metadata",
				"PreRunningDeadlineSeconds",
				"RayClusterSpec",
				"RuntimeEnvYAML",
				"ShutdownAfterJobFinishes",
				"SubmissionMode",
				"SubmitterConfig",
				"SubmitterPodTemplate",
				"Suspend",
				"TTLSecondsAfterFinished",
			},
		},
		{
			typ:  reflect.TypeOf(rayv1.SubmitterConfig{}),
			want: []string{"BackoffLimit"},
		},
		{
			typ: reflect.TypeOf(rayv1.DeletionStrategy{}),
			want: []string{
				"DeletionRules",
				"OnFailure",
				"OnSuccess",
			},
		},
	}

	for _, tc := range checks {
		t.Run(tc.typ.Name(), func(t *testing.T) {
			got := make([]string, 0, tc.typ.NumField())
			for i := 0; i < tc.typ.NumField(); i++ {
				got = append(got, tc.typ.Field(i).Name)
			}
			sort.Strings(got)
			want := append([]string(nil), tc.want...)
			sort.Strings(want)
			if !slices.Equal(got, want) {
				t.Errorf("KubeRay API changed: review the new fields in sanitizeRayClusterSpec / SanitizeRayJob for sensitive content, then update this list (got=%v want=%v)", got, want)
			}
		})
	}
}
