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
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kubefake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/utils/ptr"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"
	jobsetfake "sigs.k8s.io/jobset/client-go/clientset/versioned/fake"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	kueuefake "sigs.k8s.io/kueue/client-go/clientset/versioned/fake"
)

const (
	fullAnonRawNSAlpha        = testSecretNamePrefix + "ns-alpha"
	fullAnonRawNSBeta         = testSecretNamePrefix + "ns-beta"
	fullAnonRawPostNS         = testSecretNamePrefix + "ns-post-t0"
	fullAnonRawCQAlpha        = testSecretNamePrefix + "cq-alpha"
	fullAnonRawCQBeta         = testSecretNamePrefix + "cq-beta"
	fullAnonRawPostCQ         = testSecretNamePrefix + "cq-post-t0"
	fullAnonRawCohort         = testSecretNamePrefix + "cohort-ml"
	fullAnonRawParentCohort   = testSecretNamePrefix + "cohort-root"
	fullAnonRawLQAlpha        = testSecretNamePrefix + "lq-alpha"
	fullAnonRawLQBeta         = testSecretNamePrefix + "lq-beta"
	fullAnonRawPostLQ         = testSecretNamePrefix + "lq-post-t0"
	fullAnonRawFlavorGPU      = testSecretNamePrefix + "flavor-h100"
	fullAnonRawFlavorTPU      = testSecretNamePrefix + "flavor-tpu7x"
	fullAnonRawTopology       = testSecretNamePrefix + "topo-rack"
	fullAnonRawUnrefTopology  = testSecretNamePrefix + "topo-unref"
	fullAnonRawNode0          = testSecretNamePrefix + "node-0"
	fullAnonRawNodePool       = testSecretNamePrefix + "pool-h100"
	fullAnonRawReservation    = testSecretNamePrefix + "resv-alpha"
	fullAnonRawJobSetName     = testSecretNamePrefix + "js-train"
	fullAnonRawJobSetRJ       = testSecretNamePrefix + "trainer"
	fullAnonRawFailRule       = testSecretNamePrefix + "failrule"
	fullAnonRawJobSetWl       = testSecretNamePrefix + "wl-js-train"
	fullAnonRawJobSetPod      = testSecretNamePrefix + "pod-js-0"
	fullAnonRawJobName        = testSecretNamePrefix + "job-eval"
	fullAnonRawJobWl          = testSecretNamePrefix + "wl-job-eval"
	fullAnonRawJobPod         = testSecretNamePrefix + "pod-eval-0"
	fullAnonRawPostJob        = testSecretNamePrefix + "job-post-t0"
	fullAnonRawDeployName     = testSecretNamePrefix + "deploy-serve"
	fullAnonRawDeployRS       = testSecretNamePrefix + "deploy-serve-rs1"
	fullAnonRawDeployWl       = testSecretNamePrefix + "wl-deploy-serve"
	fullAnonRawDeployPod      = testSecretNamePrefix + "pod-serve-0"
	fullAnonRawSysInfraPod    = testSecretNamePrefix + "infra-bg-pod"
	fullAnonRawKubeSysPod     = testSecretNamePrefix + "coredns-0"
	fullAnonRawSensitiveTeam  = testSecretNamePrefix + "org-team-alpha"
	fullAnonRawSharedSaltSeed = "shared-full-anonymization-unit-test-salt-987654321"
)

type fullAnonymizationFixtures struct {
	kubeClient   *kubefake.Clientset
	kueueClient  *kueuefake.Clientset
	jobsetClient *jobsetfake.Clientset
	cqAlpha      *kueuev1beta2.ClusterQueue
	lqAlpha      *kueuev1beta2.LocalQueue
	jobObj       *batchv1.Job
	jobWl        *kueuev1beta2.Workload
}

func buildFullAnonymizationFixtures(t *testing.T, t0 time.Time) *fullAnonymizationFixtures {
	t.Helper()

	// Namespaces (both tenant and preserved system namespaces).
	nsAlpha := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: fullAnonRawNSAlpha,
			Labels: map[string]string{
				"kubernetes.io/metadata.name":           fullAnonRawNSAlpha,
				"name":                                  fullAnonRawNSAlpha,
				"app.kubernetes.io/name":                fullAnonRawNSAlpha,
				"kustomize.toolkit.fluxcd.io/namespace": fullAnonRawNSAlpha,
				"team":                                  fullAnonRawSensitiveTeam,
				"cloud.google.com/gke-cluster-name":     "internal-prod-cluster",
			},
		},
	}
	nsBeta := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: fullAnonRawNSBeta,
			Labels: map[string]string{
				"kubernetes.io/metadata.name": fullAnonRawNSBeta,
			},
		},
	}
	nsInfra := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "infra-pods"}}
	nsDefault := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "default"}}
	nsKubeSys := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "kube-system"}}

	node0 := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: fullAnonRawNode0,
			Labels: map[string]string{
				"type":                              "kwok",
				"accelerator":                       "h100",
				"kubernetes.io/hostname":            fullAnonRawNode0,
				"cloud.google.com/gke-nodepool":     fullAnonRawNodePool,
				"cloud.google.com/reservation-name": fullAnonRawReservation,
				"topology.kubernetes.io/zone":       "us-central1-a",
				"dedicated":                         fullAnonRawNSAlpha,
				"dedicated-host":                    fullAnonRawNode0,
				"topo-hint":                         fullAnonRawUnrefTopology,
			},
		},
		Spec: corev1.NodeSpec{
			Taints: []corev1.Taint{{
				Key:    "dedicated",
				Value:  fullAnonRawNSAlpha,
				Effect: corev1.TaintEffectNoSchedule,
			}},
		},
		Status: corev1.NodeStatus{
			Capacity: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("64"),
				corev1.ResourceMemory: resource.MustParse("256Gi"),
				"nvidia.com/gpu":      resource.MustParse("8"),
			},
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("64"),
				corev1.ResourceMemory: resource.MustParse("256Gi"),
				"nvidia.com/gpu":      resource.MustParse("8"),
			},
		},
	}

	topoRack := &kueuev1beta2.Topology{
		ObjectMeta: metav1.ObjectMeta{Name: fullAnonRawTopology},
		Spec: kueuev1beta2.TopologySpec{
			Levels: []kueuev1beta2.TopologyLevel{{NodeLabel: "kubernetes.io/hostname"}},
		},
	}
	topoUnref := &kueuev1beta2.Topology{
		ObjectMeta: metav1.ObjectMeta{Name: fullAnonRawUnrefTopology},
		Spec: kueuev1beta2.TopologySpec{
			Levels: []kueuev1beta2.TopologyLevel{{NodeLabel: "kubernetes.io/hostname"}},
		},
	}
	rfGPU := &kueuev1beta2.ResourceFlavor{
		ObjectMeta: metav1.ObjectMeta{Name: fullAnonRawFlavorGPU, Labels: map[string]string{"owner": fullAnonRawSensitiveTeam}},
		Spec: kueuev1beta2.ResourceFlavorSpec{
			NodeLabels:   map[string]string{"accelerator": "h100", "cloud.google.com/gke-nodepool": fullAnonRawNodePool},
			TopologyName: ptr.To(kueuev1beta2.TopologyReference(fullAnonRawTopology)),
		},
	}
	rfTPU := &kueuev1beta2.ResourceFlavor{
		ObjectMeta: metav1.ObjectMeta{Name: fullAnonRawFlavorTPU},
		Spec:       kueuev1beta2.ResourceFlavorSpec{NodeLabels: map[string]string{"accelerator": "tpu7x"}},
	}
	cohort := &kueuev1beta2.Cohort{
		ObjectMeta: metav1.ObjectMeta{Name: fullAnonRawCohort},
		Spec: kueuev1beta2.CohortSpec{
			ParentName: kueuev1beta2.CohortReference(fullAnonRawParentCohort),
			ResourceGroups: []kueuev1beta2.ResourceGroup{{
				CoveredResources: []corev1.ResourceName{"cpu"},
				Flavors: []kueuev1beta2.FlavorQuotas{{
					Name: kueuev1beta2.ResourceFlavorReference(fullAnonRawFlavorGPU),
					Resources: []kueuev1beta2.ResourceQuota{{
						Name:         "cpu",
						NominalQuota: resource.MustParse("16"),
					}},
				}},
			}},
		},
	}
	cqAlpha := &kueuev1beta2.ClusterQueue{
		ObjectMeta: metav1.ObjectMeta{Name: fullAnonRawCQAlpha},
		Spec: kueuev1beta2.ClusterQueueSpec{
			CohortName: kueuev1beta2.CohortReference(fullAnonRawCohort),
			NamespaceSelector: &metav1.LabelSelector{
				MatchLabels: map[string]string{
					"kubernetes.io/metadata.name":           fullAnonRawNSAlpha,
					"name":                                  fullAnonRawNSAlpha,
					"app.kubernetes.io/name":                fullAnonRawNSAlpha,
					"kustomize.toolkit.fluxcd.io/namespace": fullAnonRawNSAlpha,
					"team":                                  fullAnonRawSensitiveTeam,
				},
				MatchExpressions: []metav1.LabelSelectorRequirement{
					{
						Key:      "kubernetes.io/metadata.name",
						Operator: metav1.LabelSelectorOpIn,
						Values:   []string{fullAnonRawNSAlpha, fullAnonRawNSBeta, "default"},
					},
					{
						Key:      "kustomize.toolkit.fluxcd.io/namespace",
						Operator: metav1.LabelSelectorOpIn,
						Values:   []string{fullAnonRawNSAlpha, "default"},
					},
				},
			},
			ResourceGroups: []kueuev1beta2.ResourceGroup{{
				CoveredResources: []corev1.ResourceName{"cpu", "nvidia.com/gpu"},
				Flavors: []kueuev1beta2.FlavorQuotas{{
					Name: kueuev1beta2.ResourceFlavorReference(fullAnonRawFlavorGPU),
					Resources: []kueuev1beta2.ResourceQuota{
						{Name: "cpu", NominalQuota: resource.MustParse("32")},
						{Name: "nvidia.com/gpu", NominalQuota: resource.MustParse("4")},
					},
				}},
			}},
			AdmissionChecksStrategy: &kueuev1beta2.AdmissionChecksStrategy{
				AdmissionChecks: []kueuev1beta2.AdmissionCheckStrategyRule{{
					Name:      "mk-check",
					OnFlavors: []kueuev1beta2.ResourceFlavorReference{kueuev1beta2.ResourceFlavorReference(fullAnonRawFlavorGPU)},
				}},
			},
		},
	}
	cqBeta := &kueuev1beta2.ClusterQueue{
		ObjectMeta: metav1.ObjectMeta{Name: fullAnonRawCQBeta},
		Spec: kueuev1beta2.ClusterQueueSpec{
			CohortName:        kueuev1beta2.CohortReference(fullAnonRawCohort),
			NamespaceSelector: &metav1.LabelSelector{},
			ResourceGroups: []kueuev1beta2.ResourceGroup{{
				CoveredResources: []corev1.ResourceName{"cpu", "google.com/tpu"},
				Flavors: []kueuev1beta2.FlavorQuotas{{
					Name: kueuev1beta2.ResourceFlavorReference(fullAnonRawFlavorTPU),
					Resources: []kueuev1beta2.ResourceQuota{
						{Name: "cpu", NominalQuota: resource.MustParse("32")},
						{Name: "google.com/tpu", NominalQuota: resource.MustParse("4")},
					},
				}},
			}},
		},
	}
	lqAlpha := &kueuev1beta2.LocalQueue{
		ObjectMeta: metav1.ObjectMeta{Name: fullAnonRawLQAlpha, Namespace: fullAnonRawNSAlpha},
		Spec:       kueuev1beta2.LocalQueueSpec{ClusterQueue: kueuev1beta2.ClusterQueueReference(fullAnonRawCQAlpha)},
	}
	lqBeta := &kueuev1beta2.LocalQueue{
		ObjectMeta: metav1.ObjectMeta{Name: fullAnonRawLQBeta, Namespace: fullAnonRawNSBeta},
		Spec:       kueuev1beta2.LocalQueueSpec{ClusterQueue: kueuev1beta2.ClusterQueueReference(fullAnonRawCQBeta)},
	}

	jsObj := &jobsetv1alpha2.JobSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:              fullAnonRawJobSetName,
			Namespace:         fullAnonRawNSAlpha,
			CreationTimestamp: metav1.NewTime(t0.Add(-5 * time.Second)),
			Labels: map[string]string{
				KueueQueueLabel: fullAnonRawLQAlpha,
				"team":          fullAnonRawSensitiveTeam,
			},
			Annotations: map[string]string{
				KueueQueueLabel: fullAnonRawLQAlpha,
			},
		},
		Spec: jobsetv1alpha2.JobSetSpec{
			Suspend: ptr.To(false),
			SuccessPolicy: &jobsetv1alpha2.SuccessPolicy{
				Operator:             jobsetv1alpha2.OperatorAll,
				TargetReplicatedJobs: []string{fullAnonRawJobSetRJ, "worker"},
			},
			FailurePolicy: &jobsetv1alpha2.FailurePolicy{
				MaxRestarts: 1,
				Rules: []jobsetv1alpha2.FailurePolicyRule{{
					Name:                 fullAnonRawFailRule,
					Action:               jobsetv1alpha2.FailJobSet,
					TargetReplicatedJobs: []string{fullAnonRawJobSetRJ},
				}},
			},
			ReplicatedJobs: []jobsetv1alpha2.ReplicatedJob{{
				Name:     fullAnonRawJobSetRJ,
				Replicas: 1,
				Template: batchv1.JobTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{
						Labels: map[string]string{KueueQueueLabel: fullAnonRawLQAlpha},
					},
					Spec: batchv1.JobSpec{
						Template: corev1.PodTemplateSpec{
							ObjectMeta: metav1.ObjectMeta{
								Labels: map[string]string{"app": fullAnonRawJobSetName, KueueQueueLabel: fullAnonRawLQAlpha},
							},
							Spec: corev1.PodSpec{
								RestartPolicy: corev1.RestartPolicyNever,
								Affinity: &corev1.Affinity{
									PodAffinity: &corev1.PodAffinity{
										RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{{
											TopologyKey: "kubernetes.io/hostname",
											Namespaces:  []string{fullAnonRawNSAlpha, "default"},
											NamespaceSelector: &metav1.LabelSelector{
												MatchLabels: map[string]string{"kubernetes.io/metadata.name": fullAnonRawNSAlpha},
											},
											LabelSelector: &metav1.LabelSelector{
												MatchLabels: map[string]string{KueueQueueLabel: fullAnonRawLQAlpha},
											},
										}},
									},
								},
								Containers: []corev1.Container{{
									Name:    "trainer-ctr",
									Image:   testSecretImage,
									Command: []string{"python", "-c", testSecretValue},
									Resources: corev1.ResourceRequirements{
										Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")},
									},
								}},
							},
						},
					},
				},
			}},
		},
	}
	jsWl := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              fullAnonRawJobSetWl,
			Namespace:         fullAnonRawNSAlpha,
			UID:               "uid-js-wl",
			CreationTimestamp: metav1.NewTime(t0.Add(-5 * time.Second)),
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "jobset.x-k8s.io/v1alpha2",
				Kind:       "JobSet",
				Name:       fullAnonRawJobSetName,
				Controller: ptr.To(true),
			}},
		},
		Spec: kueuev1beta2.WorkloadSpec{
			QueueName: kueuev1beta2.LocalQueueName(fullAnonRawLQAlpha),
			PodSets:   []kueuev1beta2.PodSet{{Name: kueuev1beta2.PodSetReference(fullAnonRawJobSetRJ), Count: 1}},
		},
		Status: kueuev1beta2.WorkloadStatus{
			Admission: &kueuev1beta2.Admission{
				ClusterQueue: kueuev1beta2.ClusterQueueReference(fullAnonRawCQAlpha),
				PodSetAssignments: []kueuev1beta2.PodSetAssignment{{
					Name:  kueuev1beta2.PodSetReference(fullAnonRawJobSetRJ),
					Count: ptr.To(int32(1)),
					Flavors: map[corev1.ResourceName]kueuev1beta2.ResourceFlavorReference{
						"cpu":            kueuev1beta2.ResourceFlavorReference(fullAnonRawFlavorGPU),
						"nvidia.com/gpu": kueuev1beta2.ResourceFlavorReference(fullAnonRawFlavorGPU),
					},
					TopologyAssignment: &kueuev1beta2.TopologyAssignment{
						Levels: []string{"kubernetes.io/hostname"},
						Slices: []kueuev1beta2.TopologyAssignmentSlice{{
							DomainCount:    1,
							ValuesPerLevel: []kueuev1beta2.TopologyAssignmentSliceLevelValues{{Universal: ptr.To(fullAnonRawNode0)}},
							PodCounts:      kueuev1beta2.TopologyAssignmentSlicePodCounts{Universal: ptr.To[int32](1)},
						}},
					},
				}},
			},
			UnhealthyNodes: []kueuev1beta2.UnhealthyNode{{Name: fullAnonRawNode0}},
			Conditions: []metav1.Condition{{
				Type:               kueuev1beta2.WorkloadAdmitted,
				Status:             metav1.ConditionTrue,
				Reason:             "Admitted",
				Message:            "admitted in " + fullAnonRawCQAlpha,
				LastTransitionTime: metav1.NewTime(t0.Add(-4 * time.Second)),
			}},
		},
	}
	jsPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      fullAnonRawJobSetPod,
			Namespace: fullAnonRawNSAlpha,
			Labels: map[string]string{
				"jobset.sigs.k8s.io/jobset-name":        fullAnonRawJobSetName,
				"jobset.sigs.k8s.io/replicatedjob-name": fullAnonRawJobSetRJ,
				KueueQueueLabel:                         fullAnonRawLQAlpha,
			},
			Annotations: map[string]string{
				KueueWorkloadAnnot: fullAnonRawJobSetWl,
			},
		},
		Spec: corev1.PodSpec{
			NodeName: fullAnonRawNode0,
			Containers: []corev1.Container{{
				Name:  "trainer-ctr",
				Image: testSecretImage,
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")},
				},
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}

	jobObj := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:              fullAnonRawJobName,
			Namespace:         fullAnonRawNSBeta,
			CreationTimestamp: metav1.NewTime(t0.Add(2 * time.Second)),
			Labels: map[string]string{
				"kueue.x-k8s.io/cluster-queue-name": fullAnonRawCQBeta,
				"kueue.x-k8s.io/local-queue-name":   fullAnonRawLQBeta,
			},
			Annotations: map[string]string{
				KueueQueueLabel:                     fullAnonRawLQBeta,
				"kueue.x-k8s.io/cluster-queue-name": fullAnonRawCQBeta,
			},
		},
		Spec: batchv1.JobSpec{
			Suspend: ptr.To(true),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: fullAnonRawNSBeta,
					Labels: map[string]string{
						"kueue.x-k8s.io/cluster-queue-name": fullAnonRawCQBeta,
						"kueue.x-k8s.io/local-queue-name":   fullAnonRawLQBeta,
						"dedicated":                         fullAnonRawNSAlpha,
					},
					Annotations: map[string]string{
						"k8s.io/pinned-host": fullAnonRawNode0,
					},
				},
				Spec: corev1.PodSpec{
					RestartPolicy: corev1.RestartPolicyNever,
					NodeSelector: map[string]string{
						"kubernetes.io/hostname":        fullAnonRawNode0,
						"cloud.google.com/gke-nodepool": fullAnonRawNodePool,
						"dedicated-host":                fullAnonRawNode0,
					},
					Affinity: &corev1.Affinity{
						NodeAffinity: &corev1.NodeAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
								NodeSelectorTerms: []corev1.NodeSelectorTerm{{
									MatchFields: []corev1.NodeSelectorRequirement{{
										Key:      "metadata.name",
										Operator: corev1.NodeSelectorOpIn,
										Values:   []string{fullAnonRawNode0},
									}},
								}},
							},
						},
					},
					Tolerations: []corev1.Toleration{{
						Key:      "dedicated",
						Operator: corev1.TolerationOpEqual,
						Value:    fullAnonRawNSAlpha,
						Effect:   corev1.TaintEffectNoSchedule,
					}},
					Containers: []corev1.Container{{
						Name:  "eval",
						Image: testSecretImage,
						Resources: corev1.ResourceRequirements{
							Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")},
						},
					}},
				},
			},
		},
	}
	jobWl := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              fullAnonRawJobWl,
			Namespace:         fullAnonRawNSBeta,
			UID:               "uid-job-wl",
			CreationTimestamp: metav1.NewTime(t0.Add(2 * time.Second)),
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1",
				Kind:       "Job",
				Name:       fullAnonRawJobName,
				Controller: ptr.To(true),
			}},
		},
		Spec: kueuev1beta2.WorkloadSpec{
			QueueName: kueuev1beta2.LocalQueueName(fullAnonRawLQBeta),
			PodSets:   []kueuev1beta2.PodSet{{Name: "main", Count: 1}},
		},
		Status: kueuev1beta2.WorkloadStatus{
			Admission: &kueuev1beta2.Admission{
				ClusterQueue: kueuev1beta2.ClusterQueueReference(fullAnonRawCQBeta),
				PodSetAssignments: []kueuev1beta2.PodSetAssignment{{
					Name:  "main",
					Count: ptr.To(int32(1)),
					Flavors: map[corev1.ResourceName]kueuev1beta2.ResourceFlavorReference{
						"cpu": kueuev1beta2.ResourceFlavorReference(fullAnonRawFlavorTPU),
					},
				}},
			},
			Conditions: []metav1.Condition{
				{
					Type:               kueuev1beta2.WorkloadAdmitted,
					Status:             metav1.ConditionTrue,
					Reason:             "Admitted",
					Message:            "admitted",
					LastTransitionTime: metav1.NewTime(t0.Add(3 * time.Second)),
				},
			},
		},
	}
	jobPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      fullAnonRawJobPod,
			Namespace: fullAnonRawNSBeta,
			Labels:    map[string]string{"batch.kubernetes.io/job-name": fullAnonRawJobName},
			Annotations: map[string]string{
				KueueWorkloadAnnot: fullAnonRawJobWl,
			},
		},
		Spec: corev1.PodSpec{
			NodeName: fullAnonRawNode0,
			Containers: []corev1.Container{{
				Name:  "eval",
				Image: testSecretImage,
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")},
				},
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}

	deployObj := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:              fullAnonRawDeployName,
			Namespace:         fullAnonRawNSBeta,
			UID:               "uid-deploy",
			CreationTimestamp: metav1.NewTime(t0.Add(-2 * time.Second)),
			Labels:            map[string]string{KueueQueueLabel: fullAnonRawLQBeta, "app": fullAnonRawDeployName},
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: ptr.To(int32(1)),
			Selector: &metav1.LabelSelector{
				MatchLabels: map[string]string{"app": fullAnonRawDeployName, KueueQueueLabel: fullAnonRawLQBeta},
			},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{"app": fullAnonRawDeployName, KueueQueueLabel: fullAnonRawLQBeta},
					Annotations: map[string]string{
						KueueOptimizerDeploymentNameAnnot:            fullAnonRawDeployName,
						"kueue-optimizer.gke.io/original-owner-name": fullAnonRawJobName,
					},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{
						Name:    "srv",
						Image:   testSecretImage,
						Command: []string{"serve", testSecretValue},
						Resources: corev1.ResourceRequirements{
							Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")},
						},
					}},
				},
			},
		},
	}
	deployRS := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      fullAnonRawDeployRS,
			Namespace: fullAnonRawNSBeta,
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1",
				Kind:       "Deployment",
				Name:       fullAnonRawDeployName,
				UID:        "uid-deploy",
				Controller: ptr.To(true),
			}},
		},
	}
	deployPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      fullAnonRawDeployPod,
			Namespace: fullAnonRawNSBeta,
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1",
				Kind:       "ReplicaSet",
				Name:       fullAnonRawDeployRS,
				Controller: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{
			NodeName: fullAnonRawNode0,
			Containers: []corev1.Container{{
				Name:  "srv",
				Image: testSecretImage,
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")},
				},
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	deployWl := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:              fullAnonRawDeployWl,
			Namespace:         fullAnonRawNSBeta,
			UID:               "uid-deploy-wl",
			CreationTimestamp: metav1.NewTime(t0.Add(-2 * time.Second)),
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "v1",
				Kind:       "Pod",
				Name:       fullAnonRawDeployPod,
			}},
		},
		Spec: kueuev1beta2.WorkloadSpec{
			QueueName: kueuev1beta2.LocalQueueName(fullAnonRawLQBeta),
			PodSets:   []kueuev1beta2.PodSet{{Name: "main", Count: 1}},
		},
		Status: kueuev1beta2.WorkloadStatus{
			Admission: &kueuev1beta2.Admission{
				ClusterQueue: kueuev1beta2.ClusterQueueReference(fullAnonRawCQBeta),
				PodSetAssignments: []kueuev1beta2.PodSetAssignment{{
					Name:  "main",
					Count: ptr.To(int32(1)),
					Flavors: map[corev1.ResourceName]kueuev1beta2.ResourceFlavorReference{
						"cpu": kueuev1beta2.ResourceFlavorReference(fullAnonRawFlavorTPU),
					},
				}},
			},
			Conditions: []metav1.Condition{{
				Type:               kueuev1beta2.WorkloadAdmitted,
				Status:             metav1.ConditionTrue,
				Reason:             "Admitted",
				LastTransitionTime: metav1.NewTime(t0.Add(-1 * time.Second)),
			}},
		},
	}

	infraBgPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: fullAnonRawSysInfraPod, Namespace: "infra-pods"},
		Spec: corev1.PodSpec{
			NodeName:   fullAnonRawNode0,
			Containers: []corev1.Container{{Name: "pause", Image: DefaultPauseImage}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	kubeSysPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: fullAnonRawKubeSysPod, Namespace: "kube-system"},
		Spec: corev1.PodSpec{
			NodeName:   fullAnonRawNode0,
			Containers: []corev1.Container{{Name: "coredns", Image: testSecretImage}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}

	kubeClient := kubefake.NewSimpleClientset(
		nsAlpha, nsBeta, nsInfra, nsDefault, nsKubeSys,
		node0, deployObj, deployRS, deployPod, jsPod, jobObj, jobPod, infraBgPod, kubeSysPod,
	)
	kueueClient := kueuefake.NewSimpleClientset(rfGPU, rfTPU, topoRack, topoUnref, cohort, cqAlpha, cqBeta, lqAlpha, lqBeta, jsWl, jobWl, deployWl)
	jobsetClient := jobsetfake.NewSimpleClientset(jsObj)

	return &fullAnonymizationFixtures{
		kubeClient:   kubeClient,
		kueueClient:  kueueClient,
		jobsetClient: jobsetClient,
		cqAlpha:      cqAlpha,
		lqAlpha:      lqAlpha,
		jobObj:       jobObj,
		jobWl:        jobWl,
	}
}
