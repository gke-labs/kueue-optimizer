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
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	kubefake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	kueuefake "sigs.k8s.io/kueue/client-go/clientset/versioned/fake"
)

func TestMultiKueueSanitizationStripsCredentialsAndConnections(t *testing.T) {
	hasher := NewSensitiveDataHasher([]string{"corp.io/*"}, []byte("fixed-unit-test-hash-salt-123456"))

	// 1. MultiKueueCluster with Secret kubeconfig, Path kubeconfig, ClusterProfileRef, status endpoint error, and cloud labels.
	mcSecret := &kueuev1beta2.MultiKueueCluster{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "worker-01",
			UID:        "11112222-3333-4444-5555-666677778888",
			Finalizers: []string{"kueue.x-k8s.io/resource-in-use"},
			Labels: map[string]string{
				"cloud.google.com/gke-cluster-name": "internal-prod-cluster-xyz",
				"topology.gke.io/cluster":           "gke-internal-1",
				"project.cloud.google.com/id":       "secret-gcp-project-999",
				"tenant":                            testSecretValue,
				"topology.kubernetes.io/region":     "us-central1",
			},
			Annotations: map[string]string{
				"kubectl.kubernetes.io/last-applied-configuration": `{"secret":"kubeconfig"}`,
				"kueue.x-k8s.io/multikueue-origin-uid":             "raw-origin-uid",
				"custom.internal.io/endpoint":                      "https://10.128.99.42:6443",
				"kueue.x-k8s.io/scheduling-hint":                   "keep-me",
			},
		},
		Spec: kueuev1beta2.MultiKueueClusterSpec{
			ClusterSource: kueuev1beta2.ClusterSource{
				KubeConfig: &kueuev1beta2.KubeConfig{
					Location:     "worker-01-secret-kubeconfig",
					LocationType: kueuev1beta2.SecretLocationType,
				},
				ClusterProfileRef: &kueuev1beta2.ClusterProfileReference{
					Name: "secret-cluster-profile",
				},
			},
		},
		Status: kueuev1beta2.MultiKueueClusterStatus{
			Conditions: []metav1.Condition{
				{
					Type:    "Active",
					Status:  metav1.ConditionFalse,
					Reason:  "ClientConnectionFailed",
					Message: "dial tcp https://10.128.99.42:6443: x509 certificate token bearer-abc",
				},
			},
		},
	}
	mcMap := SanitizeMultiKueueCluster(mcSecret, hasher)
	if _, hasSpec := mcMap["spec"]; hasSpec {
		t.Errorf("SanitizeMultiKueueCluster must omit spec, got %+v", mcMap["spec"])
	}
	if _, hasStatus := mcMap["status"]; hasStatus {
		t.Errorf("SanitizeMultiKueueCluster must omit status, got %+v", mcMap["status"])
	}
	mcMeta, ok := mcMap["metadata"].(map[string]any)
	if !ok || mcMeta["name"] != "worker-01" {
		t.Fatalf("SanitizeMultiKueueCluster unexpected metadata: %+v", mcMap["metadata"])
	}
	mcLabels, _ := mcMeta["labels"].(map[string]any)
	if mcLabels["topology.kubernetes.io/region"] != "us-central1" || mcLabels["tenant"] != hasher.HashName(testSecretValue) {
		t.Errorf("SanitizeMultiKueueCluster unexpected labels: %+v", mcLabels)
	}
	mcBytes, err := json.Marshal(mcMap)
	if err != nil {
		t.Fatalf("json.Marshal(mcMap): %v", err)
	}
	mcJSON := string(mcBytes)
	for _, forbidden := range []string{
		"clusterSource", "kubeConfig", "clusterProfileRef", "worker-01-secret-kubeconfig",
		"secret-cluster-profile", "Secret", "10.128.99.42", "bearer-abc", `"status"`, `"spec"`,
		"internal-prod-cluster-xyz", "gke-internal-1", "secret-gcp-project-999", testSecretValue,
		"11112222-3333", "finalizers", "raw-origin-uid", "custom.internal.io",
	} {
		if strings.Contains(mcJSON, forbidden) {
			t.Errorf("SanitizeMultiKueueCluster leaked %q in %s", forbidden, mcJSON)
		}
	}
	if !strings.Contains(mcJSON, `"name":"worker-01"`) || !strings.Contains(mcJSON, "us-central1") || !strings.Contains(mcJSON, `"keep-me"`) {
		t.Errorf("SanitizeMultiKueueCluster lost expected plain cluster name or scheduling metadata: %s", mcJSON)
	}

	// 2. MultiKueueCluster with Path locationType.
	mcPath := &kueuev1beta2.MultiKueueCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "worker-02"},
		Spec: kueuev1beta2.MultiKueueClusterSpec{
			ClusterSource: kueuev1beta2.ClusterSource{
				KubeConfig: &kueuev1beta2.KubeConfig{
					Location:     "/etc/kueue/secrets/worker-02.kubeconfig",
					LocationType: kueuev1beta2.PathLocationType,
				},
			},
		},
	}
	mcPathBytes, err := json.Marshal(SanitizeMultiKueueCluster(mcPath, NoopHasher{}))
	if err != nil {
		t.Fatalf("json.Marshal(mcPath): %v", err)
	}
	if strings.Contains(string(mcPathBytes), "worker-02.kubeconfig") || strings.Contains(string(mcPathBytes), "clusterSource") {
		t.Errorf("SanitizeMultiKueueCluster leaked kubeconfig path: %s", mcPathBytes)
	}

	// 3. MultiKueueConfig keeps plain worker cluster list even under --hash-names.
	mkCfg := &kueuev1beta2.MultiKueueConfig{
		ObjectMeta: metav1.ObjectMeta{Name: "mk-cfg"},
		Spec: kueuev1beta2.MultiKueueConfigSpec{
			Clusters: []string{"worker-01", "worker-02"},
		},
	}
	mkCfgBytes, err := json.Marshal(SanitizeMultiKueueConfig(mkCfg, hasher))
	if err != nil {
		t.Fatalf("json.Marshal(mkCfg): %v", err)
	}
	mkCfgJSON := string(mkCfgBytes)
	if !strings.Contains(mkCfgJSON, `"clusters":["worker-01","worker-02"]`) || !strings.Contains(mkCfgJSON, `"name":"mk-cfg"`) {
		t.Errorf("SanitizeMultiKueueConfig unexpected output: %s", mkCfgJSON)
	}

	// 4. AdmissionCheck uses a fail-closed (apiGroup, kind) allowlist:
	//    - kueue.x-k8s.io/MultiKueueConfig: kept plain
	//    - kueue.x-k8s.io/ProvisioningRequestConfig: kept with name hashed under --hash-names
	//    - Secret/ConfigMap/ClusterProfile and third-party CRDs: stripped
	acSafe := &kueuev1beta2.AdmissionCheck{
		ObjectMeta: metav1.ObjectMeta{Name: "multikueue-ac"},
		Spec: kueuev1beta2.AdmissionCheckSpec{
			ControllerName: kueuev1beta2.MultiKueueControllerName,
			Parameters: &kueuev1beta2.AdmissionCheckParametersReference{
				APIGroup: "kueue.x-k8s.io",
				Kind:     "MultiKueueConfig",
				Name:     "mk-cfg",
			},
		},
		Status: kueuev1beta2.AdmissionCheckStatus{
			Conditions: []metav1.Condition{{Type: "Active", Status: metav1.ConditionTrue, Message: "internal-msg"}},
		},
	}
	acSafeMap := SanitizeAdmissionCheck(acSafe, hasher)
	acSafeSpec, _ := acSafeMap["spec"].(map[string]any)
	acSafeParams, _ := acSafeSpec["parameters"].(map[string]any)
	if acSafeParams["name"] != "mk-cfg" || acSafeParams["kind"] != "MultiKueueConfig" {
		t.Errorf("SanitizeAdmissionCheck unexpected MultiKueueConfig parameters: %+v", acSafeParams)
	}
	acSafeBytes, err := json.Marshal(acSafeMap)
	if err != nil {
		t.Fatalf("json.Marshal(acSafe): %v", err)
	}
	acSafeJSON := string(acSafeBytes)
	if !strings.Contains(acSafeJSON, `"controllerName":"kueue.x-k8s.io/multikueue"`) || !strings.Contains(acSafeJSON, `"name":"mk-cfg"`) {
		t.Errorf("SanitizeAdmissionCheck missing scheduling spec: %s", acSafeJSON)
	}
	if strings.Contains(acSafeJSON, `"status"`) || strings.Contains(acSafeJSON, "internal-msg") {
		t.Errorf("SanitizeAdmissionCheck leaked status: %s", acSafeJSON)
	}

	acProv := &kueuev1beta2.AdmissionCheck{
		ObjectMeta: metav1.ObjectMeta{Name: "provreq-ac"},
		Spec: kueuev1beta2.AdmissionCheckSpec{
			ControllerName: "kueue.x-k8s.io/provisioning-request",
			Parameters: &kueuev1beta2.AdmissionCheckParametersReference{
				APIGroup: "kueue.x-k8s.io",
				Kind:     "ProvisioningRequestConfig",
				Name:     "secret-dws-template-cfg",
			},
		},
	}
	acProvHashed := SanitizeAdmissionCheck(acProv, hasher)
	provParamsHashed, _ := acProvHashed["spec"].(map[string]any)["parameters"].(map[string]any)
	if provParamsHashed["name"] != hasher.HashName("secret-dws-template-cfg") {
		t.Errorf("expected ProvisioningRequestConfig parameters.name to be hashed to %q, got %+v", hasher.HashName("secret-dws-template-cfg"), provParamsHashed)
	}
	acProvPlain := SanitizeAdmissionCheck(acProv, NoopHasher{})
	provParamsPlain, _ := acProvPlain["spec"].(map[string]any)["parameters"].(map[string]any)
	if provParamsPlain["name"] != "secret-dws-template-cfg" {
		t.Errorf("expected ProvisioningRequestConfig parameters.name plain under NoopHasher, got %+v", provParamsPlain)
	}

	for _, bad := range []struct {
		apiGroup string
		kind     string
	}{
		{"", "Secret"},
		{"", "ConfigMap"},
		{"multicluster.x-k8s.io", "ClusterProfile"},
		{"secrets-store.csi.x-k8s.io", "SecretProviderClass"},
		{"external-secrets.io", "ExternalSecret"},
		{"external-secrets.io", "ClusterSecretStore"},
		{"corp.example.com", "CustomAuthConfig"},
		{"corp.example.com", "MultiKueueConfig"}, // wrong apiGroup must be rejected
	} {
		acBad := &kueuev1beta2.AdmissionCheck{
			ObjectMeta: metav1.ObjectMeta{Name: "bad-ac"},
			Spec: kueuev1beta2.AdmissionCheckSpec{
				ControllerName: "custom.io/check",
				Parameters: &kueuev1beta2.AdmissionCheckParametersReference{
					APIGroup: bad.apiGroup,
					Kind:     bad.kind,
					Name:     "sensitive-ref-" + strings.ToLower(bad.kind),
				},
			},
		}
		acBadMap := SanitizeAdmissionCheck(acBad, hasher)
		if specMap, ok := acBadMap["spec"].(map[string]any); ok {
			if _, hasParams := specMap["parameters"]; hasParams {
				t.Errorf("SanitizeAdmissionCheck did not strip %s/%s parameter ref: %+v", bad.apiGroup, bad.kind, specMap)
			}
		}
		acBadBytes, err := json.Marshal(acBadMap)
		if err != nil {
			t.Fatalf("json.Marshal(acBad): %v", err)
		}
		if strings.Contains(string(acBadBytes), "parameters") || strings.Contains(string(acBadBytes), "sensitive-ref") {
			t.Errorf("SanitizeAdmissionCheck leaked %s/%s parameter ref: %s", bad.apiGroup, bad.kind, acBadBytes)
		}
	}

	// 5. Configuration multiKueue sanitization keeps scheduling fields and strips clusterProfile/execConfig.
	cfgYAML := `
apiVersion: config.kueue.x-k8s.io/v1beta2
kind: Configuration
clientConnection:
  qps: 100
multiKueue:
  gcInterval: 1m
  origin: prod-mk
  workerLostTimeout: 15m
  dispatcherName: kueue.x-k8s.io/multikueue-dispatcher-incremental
  externalFrameworks:
    - name: TrainJob.trainer.kubeflow.org/v1alpha1
  incrementalDispatcherConfig:
    stepSize: 2
  clusterProfile:
    accessProviders:
      - name: gke-secret-provider
        execConfig:
          command: /usr/bin/gke-gcloud-auth-plugin
          args: ["--cluster=https://10.128.99.42"]
    credentialsProviders:
      - name: legacy-cred
`
	sanCfg, ok := SanitizeKueueConfigurationYAML(cfgYAML)
	if !ok {
		t.Fatalf("SanitizeKueueConfigurationYAML returned ok=false")
	}
	sanCfgBytes, err := json.Marshal(sanCfg)
	if err != nil {
		t.Fatalf("json.Marshal(sanCfg): %v", err)
	}
	sanCfgJSON := string(sanCfgBytes)
	for _, want := range []string{"prod-mk", "multikueue-dispatcher-incremental", "workerLostTimeout", "gcInterval", "stepSize", "TrainJob"} {
		if !strings.Contains(sanCfgJSON, want) {
			t.Errorf("SanitizeKueueConfigurationYAML missing %q in %s", want, sanCfgJSON)
		}
	}
	for _, leak := range []string{"clusterProfile", "accessProviders", "credentialsProviders", "execConfig", "gke-gcloud-auth-plugin", "10.128.99.42", "clientConnection"} {
		if strings.Contains(sanCfgJSON, leak) {
			t.Errorf("SanitizeKueueConfigurationYAML leaked %q in %s", leak, sanCfgJSON)
		}
	}
}

func TestMultiKueueInfraScrapingAndZeroSecretReads(t *testing.T) {
	t0 := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)

	for _, hashNames := range []bool{false, true} {
		t.Run(fmt.Sprintf("hashNames=%t", hashNames), func(t *testing.T) {
			kubeClient := kubefake.NewSimpleClientset(
				&corev1.Secret{
					ObjectMeta: metav1.ObjectMeta{Name: "worker-01-kubeconfig", Namespace: "kueue-system"},
					Data:       map[string][]byte{"kubeconfig": []byte("server: https://10.128.99.42:6443 token: super-secret-token")},
				},
				&corev1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{Name: "worker-connection-cm", Namespace: "kueue-system"},
					Data:       map[string]string{"kubeconfig": "token: another-secret"},
				},
				&corev1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{Name: DefaultKueueConfigMapName, Namespace: DefaultKueueNamespace},
					Data: map[string]string{
						"controller_manager_config.yaml": `
apiVersion: config.kueue.x-k8s.io/v1beta2
kind: Configuration
multiKueue:
  origin: fleet-mgr
  dispatcherName: kueue.x-k8s.io/multikueue-dispatcher-all-at-once
  clusterProfile:
    accessProviders:
      - name: secret-provider
        execConfig:
          command: /secret/auth
`,
					},
				},
			)

			kueueClient := kueuefake.NewSimpleClientset(
				&kueuev1beta2.AdmissionCheck{
					ObjectMeta: metav1.ObjectMeta{Name: "multikueue-ac"},
					Spec: kueuev1beta2.AdmissionCheckSpec{
						ControllerName: kueuev1beta2.MultiKueueControllerName,
						Parameters: &kueuev1beta2.AdmissionCheckParametersReference{
							APIGroup: "kueue.x-k8s.io",
							Kind:     "MultiKueueConfig",
							Name:     "multikueue-cfg",
						},
					},
				},
				&kueuev1beta2.MultiKueueConfig{
					ObjectMeta: metav1.ObjectMeta{Name: "multikueue-cfg"},
					Spec: kueuev1beta2.MultiKueueConfigSpec{
						Clusters: []string{"worker-01", "worker-02"},
					},
				},
				&kueuev1beta2.MultiKueueCluster{
					ObjectMeta: metav1.ObjectMeta{Name: "worker-01"},
					Spec: kueuev1beta2.MultiKueueClusterSpec{
						ClusterSource: kueuev1beta2.ClusterSource{
							KubeConfig: &kueuev1beta2.KubeConfig{
								Location:     "worker-01-kubeconfig",
								LocationType: kueuev1beta2.SecretLocationType,
							},
						},
					},
					Status: kueuev1beta2.MultiKueueClusterStatus{
						Conditions: []metav1.Condition{{Type: "Active", Status: metav1.ConditionTrue, Message: "Connected https://10.128.99.42:6443"}},
					},
				},
				&kueuev1beta2.ClusterQueue{
					ObjectMeta: metav1.ObjectMeta{Name: "fleet-cq"},
					Spec: kueuev1beta2.ClusterQueueSpec{
						AdmissionChecksStrategy: &kueuev1beta2.AdmissionChecksStrategy{
							AdmissionChecks: []kueuev1beta2.AdmissionCheckStrategyRule{
								{Name: "multikueue-ac"},
							},
						},
					},
				},
			)

			// Seed a ClusterProfile in dynamicClient to assert the scraper NEVER reads clusterprofiles.
			dynScheme := runtime.NewScheme()
			clusterProfileGVR := schema.GroupVersionResource{Group: "multicluster.x-k8s.io", Version: "v1alpha1", Resource: "clusterprofiles"}
			dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
				dynScheme,
				map[schema.GroupVersionResource]string{
					clusterProfileGVR: "ClusterProfileList",
					lwsGVR:            "LeaderWorkerSetList",
					rayJobGVR:         "RayJobList",
					rayClusterGVR:     "RayClusterList",
				},
				&unstructured.Unstructured{
					Object: map[string]any{
						"apiVersion": "multicluster.x-k8s.io/v1alpha1",
						"kind":       "ClusterProfile",
						"metadata":   map[string]any{"name": "worker-01-profile", "namespace": "kueue-system"},
						"spec":       map[string]any{"displayName": "secret-cluster-profile"},
					},
				},
			)

			scraper := newTestScraper(t, Config{
				ClusterName: "management",
				HashNames:   hashNames,
				HashSalt:    []byte("fixed-unit-test-hash-salt-123456"),
			}, kubeClient, kueueClient, dynClient)
			scrapeOnceAtForTest(context.Background(), scraper, t0)

			// Simulate watch Update & Deleted on MultiKueueCluster / MultiKueueConfig.
			scraper.handleInfraObjectWatchEventAt(
				watch.Modified,
				"MultiKueueConfig",
				"multikueue-cfg",
				"multikueue-cfg",
				"",
				SanitizeMultiKueueConfig(&kueuev1beta2.MultiKueueConfig{
					ObjectMeta: metav1.ObjectMeta{Name: "multikueue-cfg"},
					Spec:       kueuev1beta2.MultiKueueConfigSpec{Clusters: []string{"worker-01"}},
				}, scraper.hasher),
				t0.Add(5*time.Second),
			)
			scraper.handleInfraObjectWatchEventAt(
				watch.Deleted,
				"MultiKueueCluster",
				"worker-01",
				"worker-01",
				"",
				SanitizeMultiKueueCluster(&kueuev1beta2.MultiKueueCluster{ObjectMeta: metav1.ObjectMeta{Name: "worker-01"}}, scraper.hasher),
				t0.Add(6*time.Second),
			)
			scraper.syncLogs()

			// Assert NEVER accessed Secrets, ClusterProfiles, or non-kueue-manager-config ConfigMaps.
			for _, act := range kubeClient.Actions() {
				if act.GetResource().Resource == "secrets" {
					t.Fatalf("scraper must NEVER issue API actions on secrets, saw %s", act.GetVerb())
				}
				if act.GetResource().Resource == "configmaps" {
					if getAct, ok := act.(k8stesting.GetAction); ok && getAct.GetName() != DefaultKueueConfigMapName {
						t.Fatalf("scraper accessed unexpected ConfigMap %q", getAct.GetName())
					}
					if act.GetVerb() == "list" || act.GetVerb() == "watch" {
						t.Fatalf("scraper must not list or watch arbitrary ConfigMaps")
					}
				}
			}
			for _, act := range dynClient.Actions() {
				if act.GetResource().Resource == "clusterprofiles" {
					t.Fatalf("scraper must NEVER issue API actions on clusterprofiles, saw %s", act.GetVerb())
				}
			}

			rawInfra, err := os.ReadFile(scraper.cfg.InfraFile)
			if err != nil {
				t.Fatalf("read infra.json: %v", err)
			}
			if strings.Contains(string(rawInfra), "super-secret-token") || strings.Contains(string(rawInfra), "worker-01-kubeconfig") || strings.Contains(string(rawInfra), "secret-cluster-profile") || strings.Contains(string(rawInfra), "10.128.99.42") || strings.Contains(string(rawInfra), "clusterSource") || strings.Contains(string(rawInfra), "clusterProfile") {
				t.Fatalf("infra.json leaked credential/connection data:\n%s", rawInfra)
			}

			events := readJSONLines[InfraEvent](t, rawInfra)
			seenKinds := map[string]int{}
			for _, ev := range events {
				if ev.ClusterName != "management" {
					t.Errorf("expected infra event clusterName='management', got %q", ev.ClusterName)
				}
				m, _ := ev.Payload.(map[string]any)
				k, _ := m["kind"].(string)
				seenKinds[k]++
			}
			for _, reqKind := range []string{"Configuration", "ClusterQueue", "AdmissionCheck", "MultiKueueConfig", "MultiKueueCluster"} {
				if seenKinds[reqKind] == 0 {
					t.Errorf("expected %s event(s) in infra.json, counts=%v", reqKind, seenKinds)
				}
			}
			if seenKinds["MultiKueueConfig"] != 2 || seenKinds["MultiKueueCluster"] != 2 {
				t.Errorf("expected initial New + watch Update/Deleted for MultiKueue CRs, got counts=%v", seenKinds)
			}
		})
	}

	// Verify DisableKueueConfig (e.g., --kueue-namespace "" or --kueue-configmap "") issues zero ConfigMap or Deployment reads.
	t.Run("disableKueueConfig", func(t *testing.T) {
		kubeClient := kubefake.NewSimpleClientset(
			&corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: DefaultKueueConfigMapName, Namespace: DefaultKueueNamespace},
				Data:       map[string]string{"controller_manager_config.yaml": "apiVersion: config.kueue.x-k8s.io/v1beta2\nkind: Configuration\n"},
			},
		)
		s := newTestScraper(t, Config{DisableKueueConfig: true}, kubeClient, nil, nil)
		s.scrapeKueueConfiguration(context.Background(), t0)
		for _, act := range kubeClient.Actions() {
			if act.GetResource().Resource == "configmaps" || act.GetResource().Resource == "deployments" {
				t.Fatalf("expected zero configmaps/deployments reads when DisableKueueConfig=true, saw %s %s", act.GetVerb(), act.GetResource().Resource)
			}
		}
	})
}
