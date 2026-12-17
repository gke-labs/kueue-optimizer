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
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	kubefake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/utils/ptr"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	kueuefake "sigs.k8s.io/kueue/client-go/clientset/versioned/fake"
	leaderworkersetv1 "sigs.k8s.io/lws/api/leaderworkerset/v1"
)

func TestWorkflowsSanitizationAndRecording(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = leaderworkersetv1.AddToScheme(scheme)
	_ = rayv1.AddToScheme(scheme)
	dynClient := dynamicfake.NewSimpleDynamicClient(scheme)

	scraper := newTestScraper(t, Config{
		HashNames:       true,
		ExtraHashLabels: []string{"corp.io/custom-hashed"},
	}, nil, nil, dynClient)

	createTime := metav1.NewTime(time.Date(2026, 10, 30, 10, 5, 0, 0, time.UTC))

	secretPodTemplate := corev1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{
			Annotations: map[string]string{
				"kueue-optimizer.gke.io/pod-execution-time-seconds": "20",
				"corp.internal/secret-note":                         testSecretValue,
			},
			Labels: map[string]string{
				KueueQueueLabel:         "team-a-lq",
				"owner":                 testSecretEmail,
				"team":                  testSecretValue,
				"customer":              testSecretValue,
				"corp.io/custom-hashed": testSecretValue,
			},
		},
		Spec: corev1.PodSpec{
			ServiceAccountName:       testSecretValue,
			DeprecatedServiceAccount: testSecretValue,
			Hostname:                 testSecretValue,
			HostnameOverride:         ptr.To(testSecretValue),
			Subdomain:                testSecretValue,
			Volumes:                  []corev1.Volume{{Name: testSecretValue}},
			ImagePullSecrets:         []corev1.LocalObjectReference{{Name: testSecretValue}},
			Containers: []corev1.Container{
				{
					Name:         "worker",
					Image:        testSecretImage,
					Command:      []string{testSecretValue},
					Args:         []string{testSecretValue},
					Env:          []corev1.EnvVar{{Name: "API_KEY", Value: testSecretValue}},
					EnvFrom:      []corev1.EnvFromSource{{Prefix: testSecretValue}},
					VolumeMounts: []corev1.VolumeMount{{Name: testSecretValue, MountPath: "/mnt"}},
					LivenessProbe: &corev1.Probe{
						ProbeHandler: corev1.ProbeHandler{
							Exec: &corev1.ExecAction{Command: []string{testSecretValue}},
						},
					},
					ReadinessProbe: &corev1.Probe{
						ProbeHandler: corev1.ProbeHandler{
							HTTPGet: &corev1.HTTPGetAction{
								HTTPHeaders: []corev1.HTTPHeader{{Name: "Authorization", Value: testSecretValue}},
							},
						},
					},
					StartupProbe: &corev1.Probe{
						ProbeHandler: corev1.ProbeHandler{
							Exec: &corev1.ExecAction{Command: []string{testSecretValue}},
						},
					},
					Lifecycle: &corev1.Lifecycle{
						PostStart: &corev1.LifecycleHandler{
							Exec: &corev1.ExecAction{Command: []string{testSecretValue}},
						},
						PreStop: &corev1.LifecycleHandler{
							Exec: &corev1.ExecAction{Command: []string{testSecretValue}},
						},
					},
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU: resource.MustParse("2"),
						},
					},
				},
			},
		},
	}

	// 1. Job
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:              testSecretNamePrefix + "batch-job",
			Namespace:         "ai-lab",
			CreationTimestamp: createTime,
			Labels:            map[string]string{KueueQueueLabel: "team-a-lq"},
			Annotations: map[string]string{
				"business.org/project":             testSecretValue,
				"k8s.client-domain.com/owner":      testSecretEmail,
				"kubernetes.io/change-cause":       "kubectl apply -f " + testSecretValue + " --record",
				corev1.LastAppliedConfigAnnotation: `{"apiVersion":"batch/v1","kind":"Job","metadata":{"annotations":{"k8s.client-domain.com/owner":"` + testSecretEmail + `"}},"spec":{"template":{"spec":{"containers":[{"image":"` + testSecretImage + `","env":[{"name":"API_SECRET","value":"` + testSecretValue + `"}]}]}}}}`,
				"k8s.io/keep-me":                   "true",
			},
		},
		Spec: batchv1.JobSpec{
			Template: secretPodTemplate,
		},
	}
	scraper.handleJobWatchEvent(watch.Added, job)

	// 2. JobSet
	js := &jobsetv1alpha2.JobSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:              testSecretNamePrefix + "jobset",
			Namespace:         "ai-lab",
			CreationTimestamp: createTime,
			Labels:            map[string]string{KueueQueueLabel: "team-a-lq"},
			Annotations: map[string]string{
				"business.org/owner":                  testSecretEmail,
				"kueue-optimizer.gke.io/pod-count":    "4",
				"kueue.x-k8s.io/workload-slice-name":  testSecretNamePrefix + "jobset",
				KueueWorkloadSliceReplacementForAnnot: testSecretNamePrefix + "old-jobset",
			},
		},
		Spec: jobsetv1alpha2.JobSetSpec{
			VolumeClaimPolicies: []jobsetv1alpha2.VolumeClaimPolicy{{}},
			Network: &jobsetv1alpha2.Network{
				EnableDNSHostnames: ptr.To(true),
				Subdomain:          testSecretNamePrefix + "custom-subdomain",
			},
			ReplicatedJobs: []jobsetv1alpha2.ReplicatedJob{
				{
					Name:     "workers",
					Replicas: 1,
					Template: batchv1.JobTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{
							Annotations: map[string]string{
								"business.corp/custom": testSecretValue,
								"kubernetes.io/info":   "keep-me",
							},
						},
						Spec: batchv1.JobSpec{
							Template: secretPodTemplate,
						},
					},
				},
			},
		},
	}
	scraper.handleJobSetWatchEvent(watch.Added, js)

	// 3. LeaderWorkerSet
	lws := &leaderworkersetv1.LeaderWorkerSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:              testSecretNamePrefix + "lws",
			Namespace:         "ai-lab",
			CreationTimestamp: createTime,
			Labels:            map[string]string{KueueQueueLabel: "team-a-lq"},
		},
		Spec: leaderworkersetv1.LeaderWorkerSetSpec{
			Replicas: ptr.To[int32](2),
			LeaderWorkerTemplate: leaderworkersetv1.LeaderWorkerTemplate{
				LeaderTemplate:       secretPodTemplate.DeepCopy(),
				WorkerTemplate:       secretPodTemplate,
				VolumeClaimTemplates: []corev1.PersistentVolumeClaim{{ObjectMeta: metav1.ObjectMeta{Name: testSecretValue}}},
			},
		},
	}
	scraper.handleLeaderWorkerSetWatchEvent(watch.Added, lws)

	// 4. Deployment
	deployTpl := secretPodTemplate
	deployTpl.Labels = map[string]string{
		KueueQueueLabel:          "team-a-lq",
		"app":                    testSecretNamePrefix + "deployment",
		"app.kubernetes.io/name": testSecretNamePrefix + "deployment",
		"owner":                  testSecretEmail,
		"corp.io/custom-hashed":  testSecretValue,
	}
	deployTpl.Spec.TopologySpreadConstraints = []corev1.TopologySpreadConstraint{
		{
			MaxSkew:           1,
			TopologyKey:       "kubernetes.io/hostname",
			WhenUnsatisfiable: corev1.DoNotSchedule,
			LabelSelector: &metav1.LabelSelector{
				MatchLabels: map[string]string{
					"app":   testSecretNamePrefix + "deployment",
					"owner": testSecretEmail,
				},
			},
		},
	}
	deploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:              testSecretNamePrefix + "deployment",
			Namespace:         "ai-lab",
			CreationTimestamp: createTime,
			Labels: map[string]string{
				KueueQueueLabel:          "team-a-lq",
				"app":                    testSecretNamePrefix + "deployment",
				"app.kubernetes.io/name": testSecretNamePrefix + "deployment",
				"customer":               testSecretValue,
			},
		},
		Spec: appsv1.DeploymentSpec{
			Selector: &metav1.LabelSelector{
				MatchLabels: map[string]string{
					"app":   testSecretNamePrefix + "deployment",
					"owner": testSecretEmail,
				},
			},
			Template: deployTpl,
		},
	}
	scraper.handleDeploymentWatchEvent(watch.Added, deploy)

	// 5. RayJob
	rj := &rayv1.RayJob{
		ObjectMeta: metav1.ObjectMeta{
			Name:              testSecretNamePrefix + "rayjob",
			Namespace:         "ai-lab",
			CreationTimestamp: createTime,
			Labels:            map[string]string{KueueQueueLabel: "team-a-lq"},
		},
		Spec: rayv1.RayJobSpec{
			Entrypoint:           testSecretValue,
			RuntimeEnvYAML:       testSecretValue,
			JobId:                testSecretNamePrefix + "custom-job-id",
			Metadata:             map[string]string{"owner": testSecretEmail},
			ClusterSelector:      map[string]string{"ray.io/cluster": testSecretNamePrefix + "raycluster", "owner": testSecretEmail},
			SubmitterPodTemplate: secretPodTemplate.DeepCopy(),
			RayClusterSpec: &rayv1.RayClusterSpec{
				AutoscalerOptions: &rayv1.AutoscalerOptions{
					Image:        ptr.To(testSecretImage),
					Command:      []string{testSecretValue},
					Args:         []string{testSecretValue},
					Env:          []corev1.EnvVar{{Name: "TOKEN", Value: testSecretValue}},
					EnvFrom:      []corev1.EnvFromSource{{Prefix: testSecretValue}},
					VolumeMounts: []corev1.VolumeMount{{Name: testSecretValue, MountPath: "/mnt"}},
					Resources: &corev1.ResourceRequirements{
						Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("500m")},
					},
				},
				HistoryServerOptions: &rayv1.HistoryServerOptions{
					CollectorOptions: &rayv1.CollectorOptions{
						Image: ptr.To(testSecretImage),
						Env:   []corev1.EnvVar{{Name: "COLLECTOR_KEY", Value: testSecretValue}},
					},
				},
				GcsFaultToleranceOptions: &rayv1.GcsFaultToleranceOptions{
					RedisAddress:             testSecretIP + ":6379",
					ExternalStorageNamespace: testSecretValue,
					RedisUsername:            &rayv1.RedisCredential{Value: testSecretValue},
					RedisPassword:            &rayv1.RedisCredential{Value: testSecretValue},
				},
				AuthOptions: &rayv1.AuthOptions{
					Mode:       rayv1.AuthModeToken,
					SecretName: ptr.To(testSecretValue),
				},
				HeadGroupSpec: rayv1.HeadGroupSpec{
					Labels:        map[string]string{"owner": testSecretEmail, "corp.io/custom-hashed": testSecretValue},
					EnableIngress: ptr.To(true),
					IngressOptions: &rayv1.IngressOptions{
						Host: ptr.To(testSecretValue),
						Path: ptr.To("/" + testSecretValue),
						TLS:  []networkingv1.IngressTLS{{Hosts: []string{testSecretValue}, SecretName: testSecretValue}},
					},
					HeadService: &corev1.Service{
						ObjectMeta: metav1.ObjectMeta{Name: testSecretNamePrefix + "ray-head-svc"},
						Spec: corev1.ServiceSpec{
							Selector:                 map[string]string{"ray.io/cluster": testSecretNamePrefix + "raycluster", "owner": testSecretEmail},
							ClusterIP:                testSecretIP,
							ClusterIPs:               []string{testSecretIP},
							ExternalIPs:              []string{testSecretIP},
							LoadBalancerIP:           testSecretIP,
							LoadBalancerSourceRanges: []string{testSecretCIDR},
							ExternalName:             testSecretValue,
						},
					},
					RayStartParams: map[string]string{
						testSecretValue:  "1",
						"redis-password": testSecretValue,
					},
					Template: secretPodTemplate,
				},
			},
		},
	}
	scraper.handleRayJobWatchEvent(watch.Added, rj)

	// 6. RayCluster (including headless HeadService with ClusterIP="None" preserved)
	rc := &rayv1.RayCluster{
		ObjectMeta: metav1.ObjectMeta{
			Name:              testSecretNamePrefix + "raycluster",
			Namespace:         "ai-lab",
			CreationTimestamp: createTime,
			Labels:            map[string]string{KueueQueueLabel: "team-a-lq"},
		},
		Spec: rayv1.RayClusterSpec{
			HeadGroupSpec: rayv1.HeadGroupSpec{
				Labels:         map[string]string{"owner": testSecretEmail},
				RayStartParams: map[string]string{"redis-password": testSecretValue},
				HeadService: &corev1.Service{
					ObjectMeta: metav1.ObjectMeta{Name: testSecretNamePrefix + "headless-svc"},
					Spec: corev1.ServiceSpec{
						ClusterIP:  corev1.ClusterIPNone,
						ClusterIPs: []string{corev1.ClusterIPNone},
					},
				},
				Template: secretPodTemplate,
			},
			WorkerGroupSpecs: []rayv1.WorkerGroupSpec{
				{
					GroupName:      "gpu-group",
					Labels:         map[string]string{"team": testSecretValue},
					RayStartParams: map[string]string{"token": testSecretValue},
					Template:       secretPodTemplate,
				},
			},
		},
	}
	scraper.handleRayClusterWatchEvent(watch.Added, rc)

	// 7. Standalone Kueue-managed Pod (should be recorded) vs Job-owned Pod (should NOT be recorded in workflows.json)
	standalonePod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              testSecretNamePrefix + "standalone-kueue-pod",
			Namespace:         "ai-lab",
			CreationTimestamp: createTime,
			Labels:            map[string]string{KueueQueueLabel: "team-a-lq"},
			Annotations:       secretPodTemplate.Annotations,
		},
		Spec: secretPodTemplate.Spec,
	}
	scraper.handlePodWatchEvent(watch.Added, standalonePod)

	jobOwnedPod := standalonePod.DeepCopy()
	jobOwnedPod.Name = testSecretNamePrefix + "job-owned-pod"
	jobOwnedPod.OwnerReferences = []metav1.OwnerReference{
		{APIVersion: "batch/v1", Kind: "Job", Name: testSecretNamePrefix + "batch-job"},
	}
	scraper.handlePodWatchEvent(watch.Added, jobOwnedPod)

	// Also verify unstructured conversion for Dynamic watchers (LWS, RayJob, RayCluster).
	uMap, _ := runtime.DefaultUnstructuredConverter.ToUnstructured(lws)
	scraper.handleLeaderWorkerSetUnstructured(watch.Modified, &unstructured.Unstructured{Object: uMap})

	rawWorkflows, err := os.ReadFile(scraper.cfg.WorkflowsFile)
	if err != nil {
		t.Fatalf("read workflows.json: %v", err)
	}
	wfEvents := readJSONLines[WorkflowEvent](t, rawWorkflows)

	if len(wfEvents) != 7 {
		t.Fatalf("expected 7 workflow events (Job, JobSet, LWS, Deployment, RayJob, RayCluster, standalone Pod), got %d", len(wfEvents))
	}

	for _, ev := range wfEvents {
		if ev.EventType == "" || ev.EventType[0] < 'A' || ev.EventType[0] > 'Z' {
			t.Errorf("expected eventType to start with uppercase letter, got %q", ev.EventType)
		}
		if ev.WorkloadState != WorkloadStateAdmitted && ev.WorkloadState != WorkloadStateAdmissionInProgress && ev.WorkloadState != WorkloadStateNotAdmitted {
			t.Errorf("%s expected valid workloadState, got %q", ev.Payload.ObjectKind, ev.WorkloadState)
		}
		if ev.Payload.LocalQueueName != "team-a-lq" {
			t.Errorf("%s expected localQueueName 'team-a-lq', got %q", ev.Payload.ObjectKind, ev.Payload.LocalQueueName)
		}
		if ev.Payload.CreationTime.IsZero() {
			t.Errorf("%s expected non-zero creationTime", ev.Payload.ObjectKind)
		}
		if len(ev.Payload.Name) != 34 || !strings.HasPrefix(ev.Payload.Name, "h-") {
			t.Errorf("%s expected 34-char h-<32-hex> HMAC-SHA256 hashed name, got %q", ev.Payload.ObjectKind, ev.Payload.Name)
		}
	}

	wfStr := string(rawWorkflows)
	// Verify none of the predefined sensitive sentinel constants or raw names leaked into workflows.json.
	for _, secret := range testForbiddenSubstrings {
		if strings.Contains(wfStr, secret) {
			t.Errorf("workflows.json leaked sensitive information %q:\n%s", secret, wfStr)
		}
	}

	// Verify pause image and k8s/kubernetes/k8s-x annotations WERE preserved.
	for _, expected := range []string{
		DefaultPauseImage,
		"kueue-optimizer.gke.io/pod-execution-time-seconds",
		"k8s.io/keep-me",
		"kubernetes.io/info",
		"team-a-lq",
		`"clusterIP":"None"`,
	} {
		if !strings.Contains(wfStr, expected) {
			t.Errorf("workflows.json missing expected sanitized value %q:\n%s", expected, wfStr)
		}
	}
}

func TestSuppressOrphanDeletedForUnseenPreT0TerminalWorkflows(t *testing.T) {
	t0 := time.Date(2026, 11, 25, 9, 15, 0, 0, time.UTC)

	tests := []struct {
		name string
		run  func(s *Scraper)
	}{
		{
			name: "pre-t0 terminal Job deleted later emits no orphan Deleted",
			run: func(s *Scraper) {
				job := &batchv1.Job{
					ObjectMeta: metav1.ObjectMeta{
						Name:              "old-finished",
						Namespace:         "ai-lab",
						CreationTimestamp: metav1.NewTime(t0.Add(-time.Hour)),
						Labels:            map[string]string{KueueQueueLabel: "lq-main"},
					},
					Spec: batchv1.JobSpec{
						Suspend: ptr.To(false),
						Template: corev1.PodTemplateSpec{
							Spec: corev1.PodSpec{
								RestartPolicy: corev1.RestartPolicyNever,
								Containers:    []corev1.Container{{Name: "c", Image: "pause:3.10"}},
							},
						},
					},
					Status: batchv1.JobStatus{
						Conditions: []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}},
					},
				}
				// Skipped during initial sync, then GC'd later via watch.Deleted.
				s.handleJobWatchEventAt(watch.Added, job, t0, true)
				s.handleJobWatchEventAt(watch.Deleted, job, t0.Add(10*time.Second), false)
			},
		},
		{
			name: "unseen Deployment deleted via watch emits no orphan Deleted",
			run: func(s *Scraper) {
				deploy := &appsv1.Deployment{
					ObjectMeta: metav1.ObjectMeta{
						Name:              "unseen-deploy",
						Namespace:         "ai-lab",
						CreationTimestamp: metav1.NewTime(t0),
						Labels:            map[string]string{KueueQueueLabel: "lq-main"},
					},
					Spec: appsv1.DeploymentSpec{
						Replicas: ptr.To[int32](1),
						Template: corev1.PodTemplateSpec{
							Spec: corev1.PodSpec{
								Containers: []corev1.Container{{Name: "c", Image: "pause:3.10"}},
							},
						},
					},
				}
				s.handleDeploymentWatchEventAt(watch.Deleted, deploy, t0.Add(5*time.Second))
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			s := newTestScraper(t, Config{}, nil, nil, nil)
			tc.run(s)

			rawWf, err := os.ReadFile(s.cfg.WorkflowsFile)
			if err != nil {
				t.Fatalf("read workflows.json: %v", err)
			}
			evs := readJSONLines[WorkflowEvent](t, rawWf)
			if len(evs) != 0 {
				t.Fatalf("expected 0 workflow events (no orphan Deleted), got %d:\n%s", len(evs), string(rawWf))
			}
		})
	}
}

func TestSimpleWorkflowPreCheckRunsOnLockedBeforeParentCheck(t *testing.T) {
	t0 := time.Date(2026, 12, 11, 6, 0, 0, 0, time.UTC)

	t.Run("out-of-order RayCluster before RayJob links child Pods to RayJob and Workload", func(t *testing.T) {
		s := newTestScraper(t, Config{}, nil, nil, nil)
		rc := &rayv1.RayCluster{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "rj-parent-raycluster-abcde",
				Namespace:         "ai-lab",
				UID:               "rc-uid-1",
				CreationTimestamp: metav1.NewTime(t0),
				OwnerReferences:   []metav1.OwnerReference{{APIVersion: rayv1.GroupVersion.String(), Kind: "RayJob", Name: "rj-parent", Controller: ptr.To(true)}},
			},
			Spec: rayv1.RayClusterSpec{
				Suspend: ptr.To(false),
				HeadGroupSpec: rayv1.HeadGroupSpec{
					Template: corev1.PodTemplateSpec{
						Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "ray-head", Image: DefaultPauseImage}}},
					},
				},
			},
		}
		rj := &rayv1.RayJob{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "rj-parent",
				Namespace:         "ai-lab",
				UID:               "rj-uid-1",
				CreationTimestamp: metav1.NewTime(t0),
				Labels:            map[string]string{KueueQueueLabel: "lq-a"},
			},
			Spec: rayv1.RayJobSpec{Suspend: false},
		}
		wl := &kueuev1beta2.Workload{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "rayjob-rj-parent-11111",
				Namespace:         "ai-lab",
				UID:               "wl-uid-rj",
				CreationTimestamp: metav1.NewTime(t0),
				OwnerReferences:   []metav1.OwnerReference{{APIVersion: rayv1.GroupVersion.String(), Kind: "RayJob", Name: "rj-parent", Controller: ptr.To(true)}},
			},
			Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-a"},
			Status: kueuev1beta2.WorkloadStatus{
				Admission:  &kueuev1beta2.Admission{ClusterQueue: "cq-a"},
				Conditions: []metav1.Condition{{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0.Add(time.Second))}},
			},
		}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "rj-parent-raycluster-abcde-head-xyz",
				Namespace:         "ai-lab",
				UID:               "pod-uid-rj",
				CreationTimestamp: metav1.NewTime(t0.Add(2 * time.Second)),
				Labels:            map[string]string{"ray.io/cluster": rc.Name, "ray.io/node-type": "head"},
				OwnerReferences:   []metav1.OwnerReference{{APIVersion: rayv1.GroupVersion.String(), Kind: "RayCluster", Name: rc.Name, Controller: ptr.To(true)}},
			},
			Spec: corev1.PodSpec{
				NodeName:   "n1",
				Containers: []corev1.Container{{Name: "ray-head", Image: DefaultPauseImage}},
			},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}

		// Out-of-order watch arrival: child RayCluster arrives before parent RayJob.
		s.handleRayClusterWatchEventAt(watch.Added, rc, t0)
		s.handleRayJobWatchEventAt(watch.Added, rj, t0.Add(time.Second), false)
		s.handleWorkloadWatchEventAt(watch.Added, wl, t0.Add(2*time.Second))
		s.handlePodWatchEventAt(watch.Added, pod, t0.Add(3*time.Second), false)

		evs := readJSONLines[InfraEvent](t, mustReadFile(t, s.cfg.InfraFile))
		if len(evs) != 1 || evs[0].Payload == nil {
			t.Fatalf("expected 1 Pod InfraEvent, got %d: %+v", len(evs), evs)
		}
		plBytes, _ := json.Marshal(evs[0].Payload)
		var pl ScrapedPodPayload
		if err := json.Unmarshal(plBytes, &pl); err != nil {
			t.Fatalf("unmarshal Pod payload: %v", err)
		}
		if pl.OwnerKind != "RayJob" || pl.OwnerName != "rj-parent" || pl.WorkloadName != "rayjob-rj-parent-11111" {
			t.Fatalf("Pod linkage = (ownerKind=%q ownerName=%q workloadName=%q), want (RayJob, rj-parent, rayjob-rj-parent-11111)", pl.OwnerKind, pl.OwnerName, pl.WorkloadName)
		}
	})

	t.Run("out-of-order Job before JobSet links child Pods to JobSet and Workload", func(t *testing.T) {
		s := newTestScraper(t, Config{}, nil, nil, nil)
		job := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "js-parent-workers-0",
				Namespace:         "ai-lab",
				UID:               "job-uid-js",
				CreationTimestamp: metav1.NewTime(t0),
				OwnerReferences:   []metav1.OwnerReference{{APIVersion: jobsetv1alpha2.GroupVersion.String(), Kind: "JobSet", Name: "js-parent", Controller: ptr.To(true)}},
			},
			Spec: batchv1.JobSpec{
				Suspend:  ptr.To(false),
				Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: DefaultPauseImage}}}},
			},
		}
		js := &jobsetv1alpha2.JobSet{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "js-parent",
				Namespace:         "ai-lab",
				UID:               "js-uid-1",
				CreationTimestamp: metav1.NewTime(t0),
				Labels:            map[string]string{KueueQueueLabel: "lq-a"},
			},
			Spec: jobsetv1alpha2.JobSetSpec{
				Suspend: ptr.To(false),
				ReplicatedJobs: []jobsetv1alpha2.ReplicatedJob{{
					Name: "workers",
					Template: batchv1.JobTemplateSpec{
						Spec: batchv1.JobSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: DefaultPauseImage}}}}},
					},
				}},
			},
		}
		wl := &kueuev1beta2.Workload{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "jobset-js-parent-11111",
				Namespace:         "ai-lab",
				UID:               "wl-uid-js",
				CreationTimestamp: metav1.NewTime(t0),
				OwnerReferences:   []metav1.OwnerReference{{APIVersion: jobsetv1alpha2.GroupVersion.String(), Kind: "JobSet", Name: "js-parent", Controller: ptr.To(true)}},
			},
			Spec: kueuev1beta2.WorkloadSpec{QueueName: "lq-a"},
			Status: kueuev1beta2.WorkloadStatus{
				Admission:  &kueuev1beta2.Admission{ClusterQueue: "cq-a"},
				Conditions: []metav1.Condition{{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0.Add(time.Second))}},
			},
		}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "js-parent-workers-0-0-abc",
				Namespace:         "ai-lab",
				UID:               "pod-uid-js",
				CreationTimestamp: metav1.NewTime(t0.Add(2 * time.Second)),
				Labels:            map[string]string{"batch.kubernetes.io/job-name": job.Name},
				OwnerReferences:   []metav1.OwnerReference{{APIVersion: "batch/v1", Kind: "Job", Name: job.Name, Controller: ptr.To(true)}},
			},
			Spec: corev1.PodSpec{
				NodeName:   "n1",
				Containers: []corev1.Container{{Name: "c", Image: DefaultPauseImage}},
			},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}

		// Out-of-order watch arrival: child Job arrives before parent JobSet.
		s.handleJobWatchEventAt(watch.Added, job, t0, false)
		s.handleJobSetWatchEventAt(watch.Added, js, t0.Add(time.Second), false)
		s.handleWorkloadWatchEventAt(watch.Added, wl, t0.Add(2*time.Second))
		s.handlePodWatchEventAt(watch.Added, pod, t0.Add(3*time.Second), false)

		evs := readJSONLines[InfraEvent](t, mustReadFile(t, s.cfg.InfraFile))
		if len(evs) != 1 || evs[0].Payload == nil {
			t.Fatalf("expected 1 Pod InfraEvent, got %d: %+v", len(evs), evs)
		}
		plBytes, _ := json.Marshal(evs[0].Payload)
		var pl ScrapedPodPayload
		if err := json.Unmarshal(plBytes, &pl); err != nil {
			t.Fatalf("unmarshal Pod payload: %v", err)
		}
		if pl.OwnerKind != "JobSet" || pl.OwnerName != "js-parent" || pl.WorkloadName != "jobset-js-parent-11111" {
			t.Fatalf("Pod linkage = (ownerKind=%q ownerName=%q workloadName=%q), want (JobSet, js-parent, jobset-js-parent-11111)", pl.OwnerKind, pl.OwnerName, pl.WorkloadName)
		}
	})

	t.Run("Phase-A non-Kueue child Job and RayCluster watch.Deleted cleans map entries without leak", func(t *testing.T) {
		nonKueueJob := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Name:            "nk-js-job-0",
				Namespace:       "ai-lab",
				UID:             "nk-job-uid",
				OwnerReferences: []metav1.OwnerReference{{APIVersion: jobsetv1alpha2.GroupVersion.String(), Kind: "JobSet", Name: "nk-js", Controller: ptr.To(true)}},
			},
			Spec: batchv1.JobSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: DefaultPauseImage}}}}},
		}
		nonKueueRC := &rayv1.RayCluster{
			ObjectMeta: metav1.ObjectMeta{
				Name:            "nk-rj-rc",
				Namespace:       "ai-lab",
				UID:             "nk-rc-uid",
				OwnerReferences: []metav1.OwnerReference{{APIVersion: rayv1.GroupVersion.String(), Kind: "RayJob", Name: "nk-rj", Controller: ptr.To(true)}},
			},
			Spec: rayv1.RayClusterSpec{
				HeadGroupSpec: rayv1.HeadGroupSpec{
					Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "ray-head", Image: DefaultPauseImage}}}},
				},
			},
		}
		rcUnstructured, err := runtime.DefaultUnstructuredConverter.ToUnstructured(nonKueueRC)
		if err != nil {
			t.Fatalf("to unstructured: %v", err)
		}
		rcU := &unstructured.Unstructured{Object: rcUnstructured}
		rcU.SetGroupVersionKind(rayv1.GroupVersion.WithKind("RayCluster"))

		kubeClient := kubefake.NewSimpleClientset(
			&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ai-lab"}},
			nonKueueJob,
		)
		scheme := runtime.NewScheme()
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
			rayClusterGVR: "RayClusterList",
			rayJobGVR:     "RayJobList",
			lwsGVR:        "LeaderWorkerSetList",
		}, rcU)
		s := newTestScraper(t, Config{}, kubeClient, kueuefake.NewSimpleClientset(), dynClient)

		_ = s.collectInitialStartupPhaseA(context.Background())
		s.mu.Lock()
		gotJS := s.jobToJobSet["ai-lab/nk-js-job-0"]
		gotRJ := s.rayClusterToRayJob["ai-lab/nk-rj-rc"]
		s.mu.Unlock()
		if gotJS != "nk-js" || gotRJ != "nk-rj" {
			t.Fatalf("expected Phase A to index non-Kueue child links, got jobToJobSet=%q rayClusterToRayJob=%q", gotJS, gotRJ)
		}

		s.handleJobWatchEventAt(watch.Deleted, nonKueueJob, t0.Add(5*time.Second), false)
		s.handleRayClusterWatchEventAt(watch.Deleted, nonKueueRC, t0.Add(5*time.Second))

		s.mu.Lock()
		_, leakedJob := s.jobToJobSet["ai-lab/nk-js-job-0"]
		_, leakedRC := s.rayClusterToRayJob["ai-lab/nk-rj-rc"]
		s.mu.Unlock()
		if leakedJob || leakedRC {
			t.Fatalf("expected Phase-A non-Kueue child entries deleted on watch.Deleted, got leakedJob=%v leakedRC=%v", leakedJob, leakedRC)
		}
	})
}
