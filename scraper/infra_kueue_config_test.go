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
	"bytes"
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	schedulingv1alpha3 "k8s.io/api/scheduling/v1alpha3"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	kubefake "k8s.io/client-go/kubernetes/fake"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	leaderworkersetv1 "sigs.k8s.io/lws/api/leaderworkerset/v1"
)

func (s *Scraper) scrapeKueueConfiguration(ctx context.Context, now time.Time) {
	payload, rawNSLS, shouldReconcile := s.fetchKueueConfiguration(ctx)
	if !shouldReconcile {
		return
	}
	s.reconcileFetchedKueueConfiguration(payload, rawNSLS, now)
}

func TestScrapeAndSanitizeKueueConfiguration(t *testing.T) {
	rawYAML := `apiVersion: config.kueue.x-k8s.io/v1beta2
kind: Configuration
namespace: ` + testSecretValue + `
health:
  healthProbeBindAddress: :8081
metrics:
  bindAddress: :8443
  enableClusterQueueResources: true
webhook:
  port: 9443
leaderElection:
  leaderElect: true
  resourceName: ` + testSecretValue + `
internalCertManagement:
  enable: true
  webhookSecretName: ` + testSecretValue + `
clientConnection:
  qps: 50
  burst: 100
manageJobsWithoutQueueName: true
fairSharing:
  preemptionStrategies:
  - LessThanOrEqualToFinalShare
admissionFairSharing:
  usageHalfLifeTime: 20s
  usageSamplingInterval: 1s
  resourceWeights:
    google.com/tpu: 1
    cpu: 0
waitForPodsReady:
  timeout: 30s
  blockAdmission: true
featureGates:
  TASReplaceMultipleFailedNodes: true
`
	sanitized, ok := SanitizeKueueConfigurationYAML(rawYAML)
	if !ok {
		t.Fatalf("expected SanitizeKueueConfigurationYAML to accept valid Configuration YAML")
	}
	encoded, err := json.Marshal(sanitized)
	if err != nil {
		t.Fatalf("marshal sanitized Configuration: %v", err)
	}
	for _, secret := range testForbiddenSubstrings {
		if strings.Contains(string(encoded), secret) {
			t.Errorf("sanitized Configuration leaked %q: %s", secret, string(encoded))
		}
	}
	for _, forbiddenKey := range []string{"namespace", "health", "metrics", "webhook", "leaderElection", "internalCertManagement", "clientConnection"} {
		if _, exists := sanitized[forbiddenKey]; exists {
			t.Errorf("expected internal field %q to be stripped from sanitized Configuration: %s", forbiddenKey, string(encoded))
		}
	}
	for _, wantKey := range []string{"fairSharing", "admissionFairSharing", "waitForPodsReady", "featureGates", "manageJobsWithoutQueueName"} {
		if _, exists := sanitized[wantKey]; !exists {
			t.Errorf("expected scheduling policy field %q to be retained in sanitized Configuration: %s", wantKey, string(encoded))
		}
	}

	// Legacy v1beta1 fairSharing.enable: false must normalize to fairSharing omitted,
	// and legacy waitForPodsReady.enable: false must set featureGates.DisableWaitForPodsReady=true.
	legacyDisabledYAML := `apiVersion: config.kueue.x-k8s.io/v1beta1
kind: Configuration
fairSharing:
  enable: false
  preemptionStrategies:
  - LessThanOrEqualToFinalShare
waitForPodsReady:
  enable: false
  timeout: 10m
`
	legacySanitized, ok := SanitizeKueueConfigurationYAML(legacyDisabledYAML)
	if !ok {
		t.Fatalf("expected legacy v1beta1 Configuration to parse")
	}
	if _, hasFS := legacySanitized["fairSharing"]; hasFS {
		t.Errorf("expected legacy fairSharing.enable=false to omit fairSharing, got %+v", legacySanitized)
	}
	if _, hasWFPR := legacySanitized["waitForPodsReady"]; hasWFPR {
		t.Errorf("expected legacy waitForPodsReady.enable=false to omit waitForPodsReady, got %+v", legacySanitized)
	}
	fgSan, _ := legacySanitized["featureGates"].(map[string]any)
	if fgSan["DisableWaitForPodsReady"] != true {
		t.Errorf("expected legacy waitForPodsReady.enable=false to set featureGates.DisableWaitForPodsReady=true, got %+v", legacySanitized)
	}

	// Integration test: missing ConfigMap is a graceful no-op; adding/updating/deleting emits New -> suppressed -> Update -> Deleted.
	t0 := time.Date(2026, 11, 22, 3, 0, 0, 0, time.UTC)
	scraper := newTestScraper(t, Config{}, nil, nil, nil)
	scraper.scrapeKueueConfiguration(context.Background(), t0)

	cm := testKueueConfigMap(rawYAML)
	if _, err := scraper.kubeClient.CoreV1().ConfigMaps(DefaultKueueNamespace).Create(context.Background(), cm, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create kueue-manager-config: %v", err)
	}
	scraper.scrapeKueueConfiguration(context.Background(), t0.Add(5*time.Second))
	// Identical tick must not emit a duplicate event.
	scraper.scrapeKueueConfiguration(context.Background(), t0.Add(10*time.Second))

	// Update ConfigMap to globally disable FairSharing and AdmissionFairSharing.
	cmDisabled := cm.DeepCopy()
	cmDisabled.Data["controller_manager_config.yaml"] = "apiVersion: config.kueue.x-k8s.io/v1beta2\nkind: Configuration\nmetrics:\n  bindAddress: :8443\n"
	if _, err := scraper.kubeClient.CoreV1().ConfigMaps(DefaultKueueNamespace).Update(context.Background(), cmDisabled, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("update kueue-manager-config: %v", err)
	}
	scraper.scrapeKueueConfiguration(context.Background(), t0.Add(15*time.Second))

	// Delete ConfigMap -> emits Deleted.
	if err := scraper.kubeClient.CoreV1().ConfigMaps(DefaultKueueNamespace).Delete(context.Background(), DefaultKueueConfigMapName, metav1.DeleteOptions{}); err != nil {
		t.Fatalf("delete kueue-manager-config: %v", err)
	}
	scraper.scrapeKueueConfiguration(context.Background(), t0.Add(20*time.Second))
	_ = scraper.infraLog.Sync()

	evs := readInfraEvents(t, scraper)
	if len(evs) != 3 {
		t.Fatalf("expected [New, Update, Deleted] Configuration events, got %d:\n%s", len(evs), dumpEvents(t, evs))
	}
	if evs[0].EventType != EventNew || evs[1].EventType != EventUpdate || evs[2].EventType != EventDeleted {
		t.Errorf("unexpected Configuration event sequence:\n%s", dumpEvents(t, evs))
	}
	updMap, ok := evs[1].Payload.(map[string]any)
	if !ok {
		t.Fatalf("expected Update payload map, got %T", evs[1].Payload)
	}
	if _, hasFS := updMap["fairSharing"]; hasFS {
		t.Errorf("expected Update payload to omit fairSharing when disabled globally, got %+v", updMap)
	}
}

func TestScrapePriorityClassesDeploymentFeatureGatesAndInfraWatch(t *testing.T) {
	scraper := newTestScraper(t, Config{}, nil, nil, nil)
	t0 := time.Date(2026, 11, 22, 12, 0, 0, 0, time.UTC)

	// Custom ConfigMap name discovered from Deployment --config volume + --feature-gates CLI override.
	customCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "custom-kueue-cfg", Namespace: DefaultKueueNamespace},
		Data: map[string]string{
			"config.yaml": "apiVersion: config.kueue.x-k8s.io/v1beta2\nkind: Configuration\nmanageJobsWithoutQueueName: true\n",
		},
	}
	deploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "kueue-controller-manager", Namespace: DefaultKueueNamespace},
		Spec: appsv1.DeploymentSpec{
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					Volumes: []corev1.Volume{
						{
							Name:         "cfg-vol",
							VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: "custom-kueue-cfg"}}},
						},
					},
					Containers: []corev1.Container{
						{
							Name:         "manager",
							Args:         []string{"--config=/etc/custom/config.yaml", "--feature-gates=TopologyAwareScheduling=true,MultiKueue=false"},
							VolumeMounts: []corev1.VolumeMount{{Name: "cfg-vol", MountPath: "/etc/custom"}},
						},
					},
				},
			},
		},
	}
	_, _ = scraper.kubeClient.CoreV1().ConfigMaps(DefaultKueueNamespace).Create(context.Background(), customCM, metav1.CreateOptions{})
	_, _ = scraper.kubeClient.AppsV1().Deployments(DefaultKueueNamespace).Create(context.Background(), deploy, metav1.CreateOptions{})

	// System PriorityClass is skipped; user PriorityClass is recorded.
	_, _ = scraper.kubeClient.SchedulingV1().PriorityClasses().Create(context.Background(), &schedulingv1.PriorityClass{
		ObjectMeta: metav1.ObjectMeta{Name: "system-node-critical"},
		Value:      2000001000,
	}, metav1.CreateOptions{})
	_, _ = scraper.kubeClient.SchedulingV1().PriorityClasses().Create(context.Background(), &schedulingv1.PriorityClass{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-high-prio"},
		Value:      5000,
	}, metav1.CreateOptions{})

	scraper.scrapeKueueConfiguration(context.Background(), t0)
	scraper.scrapePriorityClasses(context.Background(), t0)

	// Real-time ClusterQueue watch update when nominalQuota changes.
	cq1 := testCQ("cq-dyn", func(c *kueuev1beta2.ClusterQueue) { c.Spec.CohortName = "main-cohort" })
	cq2 := cq1.DeepCopy()
	cq2.Spec.CohortName = "expanded-cohort"
	scraper.handleInfraObjectWatchEventAt(watch.Added, "ClusterQueue", "cq-dyn", "cq-dyn", "", SanitizeClusterQueue(cq1, scraper.hasher), t0.Add(1*time.Second))
	scraper.handleInfraObjectWatchEventAt(watch.Modified, "ClusterQueue", "cq-dyn", "cq-dyn", "", SanitizeClusterQueue(cq1, scraper.hasher), t0.Add(2*time.Second))
	scraper.handleInfraObjectWatchEventAt(watch.Modified, "ClusterQueue", "cq-dyn", "cq-dyn", "", SanitizeClusterQueue(cq2, scraper.hasher), t0.Add(3*time.Second))
	_ = scraper.infraLog.Sync()

	evs := readInfraEvents(t, scraper)
	if len(evs) != 4 {
		t.Fatalf("expected 4 infra events [Configuration(New), PriorityClass(New), ClusterQueue(New), ClusterQueue(Update)], got %d:\n%s", len(evs), dumpEvents(t, evs))
	}
	cfgMap, _ := evs[0].Payload.(map[string]any)
	fgMap, _ := cfgMap["featureGates"].(map[string]any)
	if fgMap["TopologyAwareScheduling"] != true || fgMap["MultiKueue"] != false || cfgMap["manageJobsWithoutQueueName"] != true {
		t.Errorf("unexpected merged Configuration payload: %+v", cfgMap)
	}
	if evs[3].EventType != EventUpdate {
		t.Errorf("expected ClusterQueue Update event, got:\n%s", dumpEvents(t, evs[3]))
	}
}

func TestSanitizeKueueConfigurationV1Beta1OmittedEnableDefaults(t *testing.T) {
	// 1. v1beta1 with omitted enable on both fairSharing and waitForPodsReady -> both disabled.
	omittedEnableYAML := `apiVersion: config.kueue.x-k8s.io/v1beta1
kind: Configuration
fairSharing:
  preemptionStrategies:
  - LessThanOrEqualToFinalShare
waitForPodsReady:
  timeout: 5m
`
	san, ok := SanitizeKueueConfigurationYAML(omittedEnableYAML)
	if !ok {
		t.Fatalf("expected v1beta1 Configuration to parse")
	}
	if _, hasFS := san["fairSharing"]; hasFS {
		t.Errorf("expected v1beta1 fairSharing without enable=true to be omitted, got %+v", san)
	}
	if _, hasWFPR := san["waitForPodsReady"]; hasWFPR {
		t.Errorf("expected v1beta1 waitForPodsReady without enable=true to be omitted, got %+v", san)
	}
	fg, _ := san["featureGates"].(map[string]any)
	if fg["DisableWaitForPodsReady"] != true {
		t.Errorf("expected v1beta1 waitForPodsReady without enable=true to set DisableWaitForPodsReady=true, got %+v", san)
	}

	// 2. v1beta1 with no waitForPodsReady block at all -> DisableWaitForPodsReady=true.
	minimalV1Beta1 := `apiVersion: config.kueue.x-k8s.io/v1beta1
kind: Configuration
`
	sanMin, ok := SanitizeKueueConfigurationYAML(minimalV1Beta1)
	if !ok {
		t.Fatalf("expected minimal v1beta1 Configuration to parse")
	}
	fgMin, _ := sanMin["featureGates"].(map[string]any)
	if fgMin["DisableWaitForPodsReady"] != true {
		t.Errorf("expected minimal v1beta1 Configuration to set DisableWaitForPodsReady=true, got %+v", sanMin)
	}

	// 3. v1beta1 with explicit enable: true -> both retained cleanly and DisableWaitForPodsReady not set.
	enabledV1Beta1 := `apiVersion: config.kueue.x-k8s.io/v1beta1
kind: Configuration
fairSharing:
  enable: true
waitForPodsReady:
  enable: true
  timeout: 5m
`
	sanEn, ok := SanitizeKueueConfigurationYAML(enabledV1Beta1)
	if !ok {
		t.Fatalf("expected enabled v1beta1 Configuration to parse")
	}
	if _, hasFS := sanEn["fairSharing"]; !hasFS {
		t.Errorf("expected fairSharing.enable=true to retain fairSharing, got %+v", sanEn)
	}
	wfprEn, _ := sanEn["waitForPodsReady"].(map[string]any)
	if wfprEn["timeout"] != "5m" {
		t.Errorf("expected waitForPodsReady.enable=true to retain timeout=5m, got %+v", sanEn)
	}
	if _, hasEnableKey := wfprEn["enable"]; hasEnableKey {
		t.Errorf("expected deprecated enable key stripped from v1beta2 output, got %+v", wfprEn)
	}
	if fgEn, _ := sanEn["featureGates"].(map[string]any); fgEn["DisableWaitForPodsReady"] == true {
		t.Errorf("did not expect DisableWaitForPodsReady=true when enable=true, got %+v", sanEn)
	}
}

func TestEmptyKueueNamespaceOrConfigMapDisablesConfigurationScraping(t *testing.T) {
	tests := []struct {
		name             string
		args             []string
		wantNamespace    string
		wantConfigMap    string
		wantDisabled     bool
		wantConfigEvents int
	}{
		{
			name:             "default flags scrape kueue-system/kueue-manager-config",
			args:             nil,
			wantNamespace:    DefaultKueueNamespace,
			wantConfigMap:    DefaultKueueConfigMapName,
			wantDisabled:     false,
			wantConfigEvents: 1,
		},
		{
			name:             "explicit empty --kueue-namespace disables Configuration scraping",
			args:             []string{"--kueue-namespace="},
			wantNamespace:    "",
			wantConfigMap:    DefaultKueueConfigMapName,
			wantDisabled:     true,
			wantConfigEvents: 0,
		},
		{
			name:             "explicit empty --kueue-configmap disables Configuration scraping",
			args:             []string{"--kueue-configmap="},
			wantNamespace:    DefaultKueueNamespace,
			wantConfigMap:    "",
			wantDisabled:     true,
			wantConfigEvents: 0,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var errBuf bytes.Buffer
			fullArgs := append([]string{"--output-dir", t.TempDir()}, tc.args...)
			cfg, _, _, err := parseFlags("cluster-scraper", fullArgs, &errBuf)
			if err != nil {
				t.Fatalf("parseFlags(%v) error: %v", tc.args, err)
			}
			if cfg.KueueNamespace != tc.wantNamespace || cfg.KueueConfigMapName != tc.wantConfigMap || cfg.DisableKueueConfig != tc.wantDisabled {
				t.Fatalf("parsed cfg = {ns:%q cm:%q disabled:%v}, want {ns:%q cm:%q disabled:%v}",
					cfg.KueueNamespace, cfg.KueueConfigMapName, cfg.DisableKueueConfig,
					tc.wantNamespace, tc.wantConfigMap, tc.wantDisabled)
			}

			cm := testKueueConfigMap("apiVersion: config.kueue.x-k8s.io/v1beta2\nkind: Configuration\nmanageJobsWithoutQueueName: true\n")
			kubeClient := kubefake.NewSimpleClientset(cm)
			s := newTestScraper(t, cfg, kubeClient, nil, nil)
			if s.cfg.KueueNamespace != tc.wantNamespace {
				t.Fatalf("NewScraper mutated KueueNamespace to %q, want %q", s.cfg.KueueNamespace, tc.wantNamespace)
			}

			s.scrapeKueueConfiguration(context.Background(), time.Date(2026, 11, 25, 9, 0, 0, 0, time.UTC))

			evs := readInfraEvents(t, s)
			if len(evs) != tc.wantConfigEvents {
				t.Fatalf("expected %d Configuration events, got %d:\n%s", tc.wantConfigEvents, len(evs), dumpEvents(t, evs))
			}
		})
	}
}

func TestParseKueueConfigurationYAMLTableDriven(t *testing.T) {
	tests := []struct {
		name            string
		rawYAML         string
		wantOK          bool
		wantFairShare   bool
		wantDisableWPR  bool
		wantHasSelector bool
		wantMKKeys      []string
		forbidMKKeys    []string
	}{
		{
			name:    "empty or non-Configuration rejected",
			rawYAML: "apiVersion: v1\nkind: ConfigMap\n",
			wantOK:  false,
		},
		{
			name: "v1beta1 omitted enable flags default off",
			rawYAML: `
apiVersion: config.kueue.x-k8s.io/v1beta1
kind: Configuration
fairSharing: {}
`,
			wantOK:         true,
			wantFairShare:  false,
			wantDisableWPR: true,
		},
		{
			name: "v1beta2 fairSharing and waitForPodsReady active without enable field and strips clusterProfile",
			rawYAML: `
apiVersion: config.kueue.x-k8s.io/v1beta2
kind: Configuration
fairSharing: {}
waitForPodsReady:
  timeout: 30s
managedJobsNamespaceSelector:
  matchLabels:
    team: ml
multiKueue:
  gcInterval: 10s
  origin: mk-prod
  clusterProfile:
    credentialsProviders:
      - name: secret-provider
clientConnection:
  qps: 100
`,
			wantOK:          true,
			wantFairShare:   true,
			wantDisableWPR:  false,
			wantHasSelector: true,
			wantMKKeys:      []string{"gcInterval", "origin"},
			forbidMKKeys:    []string{"clusterProfile"},
		},
		{
			name: "v1beta2 explicit empty managedJobsNamespaceSelector matches all namespaces",
			rawYAML: `
apiVersion: config.kueue.x-k8s.io/v1beta2
kind: Configuration
managedJobsNamespaceSelector: {}
`,
			wantOK:          true,
			wantHasSelector: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, sel, rawLS, ok := parseKueueConfigurationYAML(tc.rawYAML)
			if ok != tc.wantOK {
				t.Fatalf("ok = %v, want %v (got=%v)", ok, tc.wantOK, got)
			}
			if !ok {
				return
			}
			if tc.wantHasSelector && rawLS == nil {
				t.Fatalf("expected raw managedJobsNamespaceSelector LabelSelector when wantHasSelector=true")
			}
			if tc.wantHasSelector {
				san, sanOK := SanitizeKueueConfigurationYAML(tc.rawYAML)
				if !sanOK {
					t.Fatalf("SanitizeKueueConfigurationYAML returned false")
				}
				if _, exists := san["managedJobsNamespaceSelector"]; !exists {
					t.Errorf("expected managedJobsNamespaceSelector preserved in SanitizeKueueConfigurationYAML: %+v", san)
				}
			}
			if strings.Contains(tc.name, "empty managedJobsNamespaceSelector") {
				if sel == nil || !sel.Matches(labels.Set{"kubernetes.io/metadata.name": "kube-system"}) {
					t.Fatalf("expected explicit {} selector to match kube-system, got sel=%v", sel)
				}
			}
			_, hasFS := got["fairSharing"]
			if hasFS != tc.wantFairShare {
				t.Errorf("has fairSharing = %v, want %v (%+v)", hasFS, tc.wantFairShare, got)
			}
			fg, _ := got["featureGates"].(map[string]any)
			disWPR, _ := fg["DisableWaitForPodsReady"].(bool)
			if disWPR != tc.wantDisableWPR {
				t.Errorf("DisableWaitForPodsReady = %v, want %v (fg=%+v)", disWPR, tc.wantDisableWPR, fg)
			}
			if (sel != nil) != tc.wantHasSelector {
				t.Errorf("selector non-nil = %v, want %v", sel != nil, tc.wantHasSelector)
			}
			mk, _ := got["multiKueue"].(map[string]any)
			for _, k := range tc.wantMKKeys {
				if _, exists := mk[k]; !exists {
					t.Errorf("expected multiKueue key %q in %+v", k, mk)
				}
			}
			for _, k := range tc.forbidMKKeys {
				if _, exists := mk[k]; exists {
					t.Errorf("forbidden multiKueue key %q leaked in %+v", k, mk)
				}
			}
			if _, hasClientConn := got["clientConnection"]; hasClientConn {
				t.Errorf("expected clientConnection stripped, got %+v", got)
			}
		})
	}
}

func TestStartupManagedJobsNSSelectorHashesProtectedNamesAtT0(t *testing.T) {
	ctx := context.Background()
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "org-ml-research",
			Labels: map[string]string{"tenant-scope": "org-ml-research"},
		},
	}
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "kueue-manager-config",
			Namespace: "kueue-system",
		},
		Data: map[string]string{
			"controller_manager_config.yaml": `apiVersion: config.kueue.x-k8s.io/v1beta2
kind: Configuration
managedJobsNamespaceSelector:
  matchLabels:
    tenant-scope: org-ml-research
`,
		},
	}
	kube := kubefake.NewSimpleClientset(ns, cm)
	s := newTestScraper(t, Config{
		HashNames:         true,
		FullAnonymization: true,
		HashSalt:          []byte("test-salt-t0-selector"),
	}, kube, nil, nil)

	snap := s.collectInitialStartupPhaseA(ctx)
	if !snap.hasConfig || snap.configPayload == nil {
		t.Fatalf("expected configPayload captured during startup Phase A")
	}
	rawJSON, err := json.Marshal(snap.configPayload)
	if err != nil {
		t.Fatalf("marshal configPayload: %v", err)
	}
	if strings.Contains(string(rawJSON), "org-ml-research") {
		t.Fatalf("plaintext protected namespace leaked into managedJobsNamespaceSelector at t0: %s", string(rawJSON))
	}
	wantHash := s.hasher.HashName("org-ml-research")
	if !strings.Contains(string(rawJSON), wantHash) {
		t.Fatalf("expected managedJobsNamespaceSelector to contain hashed protected name %q, got: %s", wantHash, string(rawJSON))
	}

	// Verify Node hashing stays referentially consistent with kubernetes.io/hostname policy:
	// - plain under --hash-names alone
	// - hashed under --hash-names --hash-all-labels (matching hashed kubernetes.io/hostname)
	// - plain under --hash-names --hash-all-labels --allow-plain-labels=kubernetes.io/hostname
	// - hashed under --full-anonymization
	sPlainNodes := newTestScraper(t, Config{
		HashNames: true,
		HashSalt:  []byte("test-salt-nodes-plain"),
	}, nil, nil, nil)
	if got := hashKindName(sPlainNodes.hasher, "Node", "gke-pool-node-01"); got != "gke-pool-node-01" {
		t.Fatalf("expected Node name plaintext under --hash-names alone, got %q", got)
	}
	sAllLabels := newTestScraper(t, Config{
		HashNames:     true,
		HashAllLabels: true,
		HashSalt:      []byte("test-salt-nodes-all-labels"),
	}, nil, nil, nil)
	if got := hashKindName(sAllLabels.hasher, "Node", "gke-pool-node-01"); got != sAllLabels.hasher.HashName("gke-pool-node-01") {
		t.Fatalf("expected Node name hashed under --hash-names --hash-all-labels to match kubernetes.io/hostname, got %q", got)
	}
	sAllowHost := newTestScraper(t, Config{
		HashNames:        true,
		HashAllLabels:    true,
		AllowPlainLabels: []string{"kubernetes.io/hostname"},
		HashSalt:         []byte("test-salt-nodes-allow-host"),
	}, nil, nil, nil)
	if got := hashKindName(sAllowHost.hasher, "Node", "gke-pool-node-01"); got != "gke-pool-node-01" {
		t.Fatalf("expected Node name plaintext when kubernetes.io/hostname is allowlisted, got %q", got)
	}
	if got := hashKindName(s.hasher, "Node", "gke-pool-node-01"); got == "gke-pool-node-01" {
		t.Fatalf("expected Node name to be hashed under --full-anonymization")
	}
}

func TestPass3ScraperOrderingAndLabelKeyLeaks(t *testing.T) {
	ctx := context.Background()
	salt := []byte("pass3-scraper-test-salt-123456")

	// 1. scrapeOnceAt must register Node names BEFORE sanitizing Configuration.managedJobsNamespaceSelector.
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "secret-tpu-node-99"}}
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "kueue-manager-config", Namespace: "kueue-system"},
		Data: map[string]string{
			"controller_manager_config.yaml": "apiVersion: config.kueue.x-k8s.io/v1beta2\nkind: Configuration\nmanagedJobsNamespaceSelector:\n  matchLabels:\n    pin-node: secret-tpu-node-99\n",
		},
	}
	kube := kubefake.NewSimpleClientset(node, cm)
	s := newTestScraper(t, Config{
		HashNames:         true,
		FullAnonymization: true,
		HashSalt:          salt,
	}, kube, nil, nil)
	s.ScrapeOnce(ctx)
	infraBytes, err := os.ReadFile(s.infraLog.path)
	if err != nil {
		t.Fatalf("read infra.json: %v", err)
	}
	if strings.Contains(string(infraBytes), "secret-tpu-node-99") {
		t.Fatalf("scrapeOnceAt leaked protected Node name into infra.json:\n%s", string(infraBytes))
	}
	if !strings.Contains(string(infraBytes), s.hasher.HashName("secret-tpu-node-99")) {
		t.Fatalf("scrapeOnceAt did not hash protected Node name in managedJobsNamespaceSelector")
	}

	// 2. SanitizePodSpec clears SchedulerName and drops denied TopologySpreadConstraints/PodAffinityTerm keys.
	hKeys := NewSensitiveDataHasherWithOptions(HasherOptions{
		FullAnonymization:  true,
		LabelAllowlistMode: true,
		HashLabelKeys:      true,
		Salt:               salt,
	})
	ps := &corev1.PodSpec{
		SchedulerName: "corp-internal-scheduler",
		TopologySpreadConstraints: []corev1.TopologySpreadConstraint{
			{MaxSkew: 1, TopologyKey: "topology.gke.io/cluster", WhenUnsatisfiable: corev1.DoNotSchedule},
			{MaxSkew: 1, TopologyKey: "corp.io/rack", WhenUnsatisfiable: corev1.DoNotSchedule},
		},
		Affinity: &corev1.Affinity{
			PodAntiAffinity: &corev1.PodAntiAffinity{
				RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{
					{TopologyKey: "topology.gke.io/cluster"},
					{TopologyKey: "corp.io/rack"},
				},
			},
		},
		Containers: []corev1.Container{{Name: "c", Image: "img"}},
	}
	SanitizePodSpec(ps, DefaultPauseImage, hKeys)
	if ps.SchedulerName != "" {
		t.Errorf("PodSpec.SchedulerName leaked: %q", ps.SchedulerName)
	}
	if len(ps.TopologySpreadConstraints) != 1 || !strings.HasPrefix(ps.TopologySpreadConstraints[0].TopologyKey, "k-") {
		t.Errorf("TopologySpreadConstraints not sanitized properly: %+v", ps.TopologySpreadConstraints)
	}
	if ps.Affinity == nil || ps.Affinity.PodAntiAffinity == nil ||
		len(ps.Affinity.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution) != 1 ||
		!strings.HasPrefix(ps.Affinity.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution[0].TopologyKey, "k-") {
		t.Errorf("PodAntiAffinity not sanitized properly: %+v", ps.Affinity)
	}

	// 3. LWS placementPolicy and K8s 1.35+ schedulingConstraints.topology strip denied keys & hash custom keys.
	lws := &leaderworkersetv1.LeaderWorkerSet{
		ObjectMeta: metav1.ObjectMeta{Name: "lws-1", Namespace: "team-a"},
		Spec: leaderworkersetv1.LeaderWorkerSetSpec{
			PlacementPolicy: &leaderworkersetv1.PlacementPolicy{
				Type:     leaderworkersetv1.PlacementExclusiveTopology,
				Topology: "corp.io/block",
				SubGroup: &leaderworkersetv1.SubGroupPlacementPolicy{
					Type:     leaderworkersetv1.PlacementExclusiveTopology,
					Topology: "topology.gke.io/cluster",
				},
			},
			Scheduling: &leaderworkersetv1.LeaderWorkerSetScheduling{
				SchedulingConstraints: &schedulingv1alpha3.WorkloadCompositePodGroupSchedulingConstraints{
					Topology: []schedulingv1alpha3.TopologyConstraint{
						{Key: "topology.gke.io/cluster"},
						{Key: "corp.io/rack"},
					},
				},
			},
		},
	}
	lwsDoc := SanitizeLeaderWorkerSet(lws, DefaultPauseImage, hKeys)
	lwsRaw, _ := json.Marshal(lwsDoc)
	if strings.Contains(string(lwsRaw), "corp.io/block") || strings.Contains(string(lwsRaw), "corp.io/rack") || strings.Contains(string(lwsRaw), "topology.gke.io/cluster") {
		t.Errorf("SanitizeLeaderWorkerSet leaked raw/denied topology keys: %s", string(lwsRaw))
	}

	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: "j-1", Namespace: "team-a"},
		Spec: batchv1.JobSpec{
			Scheduling: &batchv1.JobSchedulingConfiguration{
				SchedulingConstraints: &schedulingv1alpha3.WorkloadPodGroupSchedulingConstraints{
					Topology: []schedulingv1alpha3.TopologyConstraint{
						{Key: "topology.gke.io/cluster"},
						{Key: "corp.io/slice"},
					},
				},
			},
		},
	}
	jobDoc := SanitizeJob(job, DefaultPauseImage, hKeys)
	jobRaw, _ := json.Marshal(jobDoc)
	if strings.Contains(string(jobRaw), "corp.io/slice") || strings.Contains(string(jobRaw), "topology.gke.io/cluster") {
		t.Errorf("SanitizeJob leaked raw/denied schedulingConstraints topology key: %s", string(jobRaw))
	}
}

func TestPass4ScraperNodeExtraHashLabelsBannerWatchGapAndStageListClearUnavailable(t *testing.T) {
	ctx := context.Background()
	salt := []byte("pass4-scraper-test-salt-123456")

	// 1. --extra-hash-labels kubernetes.io/hostname and kubernetes.io/* MUST hash Node names consistently.
	for _, extra := range [][]string{{"kubernetes.io/hostname"}, {"kubernetes.io/*"}} {
		h := NewSensitiveDataHasherWithOptions(HasherOptions{
			Salt:        salt,
			ExtraLabels: extra,
		})
		if got := h.HashNameForKind("Node", "gke-pool-node-01"); got != h.HashName("gke-pool-node-01") {
			t.Errorf("ExtraLabels=%v: HashNameForKind(Node) = %q, want hashed %q", extra, got, h.HashName("gke-pool-node-01"))
		}
	}

	// 2. PrintStartupBanner must NOT list Nodes under "Objects NEVER hashed" when --hash-all-labels
	// or --extra-hash-labels kubernetes.io/hostname is enabled (without --full-anonymization).
	for _, cfg := range []Config{
		{HashNames: true, HashAllLabels: true},
		{HashNames: true, ExtraHashLabels: []string{"kubernetes.io/hostname"}},
	} {
		var buf bytes.Buffer
		PrintStartupBanner(&buf, cfg)
		banner := buf.String()
		if strings.Contains(banner, "Objects NEVER hashed (plain names) : Namespaces, Nodes") {
			t.Errorf("banner wrongly listed Nodes as NEVER hashed for cfg=%+v:\n%s", cfg, banner)
		}
		if !strings.Contains(banner, "RayClusters, Nodes\n") {
			t.Errorf("banner omitted Nodes from hashed objects for cfg=%+v:\n%s", cfg, banner)
		}
	}

	// 3. Watch gap across attempt #1 eviction -> attempt #2 re-admission + finish:
	// FullExecution MUST use attempt #2's Admitted.LastTransitionTime (20s, NOT 70s from attempt #1)
	// and MUST clear attempt #1's stale unhealthyNodes!
	s := newTestScraper(t, Config{HashNames: false}, nil, nil, nil)
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	wl1 := testWorkload("team-a", "wl-gap",
		withWlCreated(t0),
		withWlOwner("batch/v1", "Job", "job-gap", true),
		withWlQueue("lq-main"),
		withWlAdmitted("cq-main", t0),
	)
	wl1.UID = "uid-gap"
	s.handleWorkloadWatchEventAt(watch.Added, wl1, t0)

	// Attempt #1 evicted at t0+10s with an unhealthy node.
	wl1Evict := wl1.DeepCopy()
	wl1Evict.Status.UnhealthyNodes = []kueuev1beta2.UnhealthyNode{{Name: "bad-node-attempt-1"}}
	wl1Evict.Status.Conditions = []metav1.Condition{
		{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionFalse, Reason: "Evicted", LastTransitionTime: metav1.NewTime(t0.Add(10 * time.Second))},
		{Type: kueuev1beta2.WorkloadEvicted, Status: metav1.ConditionTrue, Reason: "Preempted", LastTransitionTime: metav1.NewTime(t0.Add(10 * time.Second))},
	}
	s.handleWorkloadWatchEventAt(watch.Modified, wl1Evict, t0.Add(10*time.Second))

	// Watch gap skips attempt #2's Admitted event at t0+50s; next observed event is attempt #2
	// Finished=True at t0+70s with Admitted=True (LastTransitionTime=t0+50s), latched Evicted=True
	// (so block 1 is skipped and block 3 must resolve attempt #2's admittedAt directly), and empty UnhealthyNodes.
	wl2Done := wl1.DeepCopy()
	wl2Done.Status.UnhealthyNodes = nil
	wl2Done.Status.Conditions = []metav1.Condition{
		{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0.Add(50 * time.Second))},
		{Type: kueuev1beta2.WorkloadEvicted, Status: metav1.ConditionTrue, Reason: "Preempted", LastTransitionTime: metav1.NewTime(t0.Add(10 * time.Second))},
		{Type: kueuev1beta2.WorkloadFinished, Status: metav1.ConditionTrue, Reason: kueuev1beta2.WorkloadFinishedReasonSucceeded, LastTransitionTime: metav1.NewTime(t0.Add(70 * time.Second))},
	}
	s.handleWorkloadWatchEventAt(watch.Modified, wl2Done, t0.Add(70*time.Second))

	execRaw, err := os.ReadFile(s.execTimeLog.path)
	if err != nil {
		t.Fatalf("read execTimeLog: %v", err)
	}
	var fullEv *ExecutionTimeEvent
	for _, line := range strings.Split(strings.TrimSpace(string(execRaw)), "\n") {
		if line == "" {
			continue
		}
		var ev ExecutionTimeEvent
		if err := json.Unmarshal([]byte(line), &ev); err != nil {
			t.Fatalf("unmarshal exec event: %v", err)
		}
		if ev.EventType == ExecutionEventFull {
			cp := ev
			fullEv = &cp
		}
	}
	if fullEv == nil {
		t.Fatalf("expected FullExecution event, got:\n%s", string(execRaw))
	}
	if fullEv.Payload.ExecutionDurationSeconds == nil || *fullEv.Payload.ExecutionDurationSeconds != 20.0 {
		t.Errorf("FullExecution duration = %v, want 20.0 (attempt #2 t0+50s -> t0+70s, not 70.0 from attempt #1)", fullEv.Payload.ExecutionDurationSeconds)
	}
	if len(fullEv.Payload.UnhealthyNodes) != 0 {
		t.Errorf("FullExecution leaked attempt #1 unhealthyNodes into attempt #2: %v", fullEv.Payload.UnhealthyNodes)
	}

	// 4. stageList clears loggedUnavailable/unavailableUntil on successful list.
	s.logUnavailableOnce("Topology", "listing", apierrors.NewNotFound(schema.GroupResource{Resource: "topologies"}, ""))
	s.mu.Lock()
	wasUnavail := s.loggedUnavailable["Topology"]
	s.mu.Unlock()
	if !wasUnavail {
		t.Fatalf("expected Topology marked unavailable before stageList success")
	}
	binding := newKueueInfraBinding(s, kueueInfraSpec[kueuev1beta2.Topology, *kueuev1beta2.Topology]{
		kind: "Topology",
		list: func(context.Context) ([]kueuev1beta2.Topology, string, error) {
			return nil, "10", nil
		},
	}, nil)
	if _, ok := binding.stageList(ctx, t0); !ok {
		t.Fatalf("expected stageList to succeed")
	}
	s.mu.Lock()
	stillUnavail := s.loggedUnavailable["Topology"]
	s.mu.Unlock()
	if stillUnavail {
		t.Errorf("stageList did not clear loggedUnavailable[Topology] upon successful list")
	}
}

func TestPass5ScraperFixes(t *testing.T) {
	// 1. (Item 7a) Legacy .x-k8s.io JobSet/LWS exclusive-topology annotations MUST rewrite label-key
	// values under --hash-label-keys just like the .sigs.k8s.io variants.
	hasher := NewSensitiveDataHasherWithOptions(HasherOptions{
		Salt:               []byte("pass5-label-key-hash-salt-000000"),
		FullAnonymization:  true,
		LabelAllowlistMode: true,
		HashLabelKeys:      true,
	})
	wantHashedKey := hashLabelKeyIfNeeded(hasher, "corp.example.com/rack-id")
	if wantHashedKey == "corp.example.com/rack-id" {
		t.Fatalf("expected custom topology key to be hashed under HashLabelKeys=true")
	}
	inAnns := map[string]string{
		"alpha.jobset.x-k8s.io/exclusive-topology":             "corp.example.com/rack-id",
		"leaderworkerset.x-k8s.io/exclusive-topology":          "corp.example.com/rack-id",
		"leaderworkerset.x-k8s.io/subgroup-exclusive-topology": "corp.example.com/rack-id",
	}
	gotAnns := FilterAnnotations(inAnns, hasher)
	for k := range inAnns {
		if got := gotAnns[k]; got != wantHashedKey {
			t.Errorf("annotation %q = %q, want hashed label key %q", k, got, wantHashedKey)
		}
	}

	// 2. (Item 7b) Watch-gap across attempt #1 eviction -> attempt #2 standard Kueue revocation
	// (Admitted=False) in BOTH PartialExecution and FullExecution:
	// must reset unhealthyNodes / podSetAssignments and compute attempt #2 duration from
	// AccumulatedPastExecutionTimeSeconds delta instead of leaking attempt #1's lastAdmittedTime.
	s := newTestScraper(t, Config{HashNames: false}, nil, nil, nil)
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	// (a) FullExecution after watch gap with Admitted=False (revoked on finish):
	wlFull := testWorkload("team-a", "wl-gap-revoked-full",
		withWlCreated(t0),
		withWlOwner("batch/v1", "Job", "job-gap-full", true),
		withWlQueue("lq-main"),
		withWlAdmitted("cq-main", t0),
	)
	wlFull.UID = "uid-gap-full"
	wlFull.Status.Admission = &kueuev1beta2.Admission{
		ClusterQueue:      "cq-main",
		PodSetAssignments: []kueuev1beta2.PodSetAssignment{{Name: "attempt-1-ps"}},
	}
	s.handleWorkloadWatchEventAt(watch.Added, wlFull, t0)

	past10 := int32(10)
	wlFullEvict := wlFull.DeepCopy()
	wlFullEvict.Status.UnhealthyNodes = []kueuev1beta2.UnhealthyNode{{Name: "bad-node-attempt-1"}}
	wlFullEvict.Status.AccumulatedPastExecutionTimeSeconds = &past10
	wlFullEvict.Status.Conditions = []metav1.Condition{
		{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionFalse, Reason: "Evicted", LastTransitionTime: metav1.NewTime(t0.Add(10 * time.Second))},
		{Type: kueuev1beta2.WorkloadEvicted, Status: metav1.ConditionTrue, Reason: "Preempted", LastTransitionTime: metav1.NewTime(t0.Add(10 * time.Second))},
	}
	s.handleWorkloadWatchEventAt(watch.Modified, wlFullEvict, t0.Add(10*time.Second))

	// Watch gap skips attempt #2 admission at t0+50s; finishes cleanly at t0+70s with Admitted=False
	// and AccumulatedPastExecutionTimeSeconds=30 (delta=20s for attempt #2).
	past30 := int32(30)
	wlFullDone := wlFull.DeepCopy()
	wlFullDone.Status.UnhealthyNodes = nil
	wlFullDone.Status.Admission = nil
	wlFullDone.Status.AccumulatedPastExecutionTimeSeconds = &past30
	wlFullDone.Status.Conditions = []metav1.Condition{
		{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionFalse, Reason: "Finished", LastTransitionTime: metav1.NewTime(t0.Add(70 * time.Second))},
		{Type: kueuev1beta2.WorkloadFinished, Status: metav1.ConditionTrue, Reason: kueuev1beta2.WorkloadFinishedReasonSucceeded, LastTransitionTime: metav1.NewTime(t0.Add(70 * time.Second))},
	}
	s.handleWorkloadWatchEventAt(watch.Modified, wlFullDone, t0.Add(70*time.Second))

	// (b) PartialExecution (attempt #2 evicted with Admitted=False across watch gap):
	wlPart := testWorkload("team-a", "wl-gap-revoked-part",
		withWlCreated(t0),
		withWlOwner("batch/v1", "Job", "job-gap-part", true),
		withWlQueue("lq-main"),
		withWlAdmitted("cq-main", t0),
	)
	wlPart.UID = "uid-gap-part"
	s.handleWorkloadWatchEventAt(watch.Added, wlPart, t0)

	wlPartEv1 := wlPart.DeepCopy()
	wlPartEv1.Status.UnhealthyNodes = []kueuev1beta2.UnhealthyNode{{Name: "stale-node-1"}}
	wlPartEv1.Status.AccumulatedPastExecutionTimeSeconds = &past10
	wlPartEv1.Status.Conditions = []metav1.Condition{
		{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionFalse, Reason: "Evicted", LastTransitionTime: metav1.NewTime(t0.Add(10 * time.Second))},
		{Type: kueuev1beta2.WorkloadEvicted, Status: metav1.ConditionTrue, Reason: "Preempted", LastTransitionTime: metav1.NewTime(t0.Add(10 * time.Second))},
	}
	s.handleWorkloadWatchEventAt(watch.Modified, wlPartEv1, t0.Add(10*time.Second))

	past35 := int32(35)
	wlPartEv2 := wlPart.DeepCopy()
	wlPartEv2.Status.UnhealthyNodes = nil
	wlPartEv2.Status.AccumulatedPastExecutionTimeSeconds = &past35
	wlPartEv2.Status.Conditions = []metav1.Condition{
		{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionFalse, Reason: "Evicted", LastTransitionTime: metav1.NewTime(t0.Add(75 * time.Second))},
		{Type: kueuev1beta2.WorkloadEvicted, Status: metav1.ConditionTrue, Reason: "Preempted", LastTransitionTime: metav1.NewTime(t0.Add(75 * time.Second))},
	}
	s.handleWorkloadWatchEventAt(watch.Modified, wlPartEv2, t0.Add(75*time.Second))

	execRaw, err := os.ReadFile(s.execTimeLog.path)
	if err != nil {
		t.Fatalf("read execTimeLog: %v", err)
	}
	var gotFullEv *ExecutionTimeEvent
	var partEvs2 []ExecutionTimeEvent
	for _, line := range strings.Split(strings.TrimSpace(string(execRaw)), "\n") {
		if line == "" {
			continue
		}
		var ev ExecutionTimeEvent
		if err := json.Unmarshal([]byte(line), &ev); err != nil {
			t.Fatalf("unmarshal exec event: %v", err)
		}
		if ev.Payload.WorkloadName == "wl-gap-revoked-full" && ev.EventType == ExecutionEventFull {
			cp := ev
			gotFullEv = &cp
		}
		if ev.Payload.WorkloadName == "wl-gap-revoked-part" && ev.EventType == ExecutionEventPartial {
			partEvs2 = append(partEvs2, ev)
		}
	}
	if gotFullEv == nil || gotFullEv.Payload.ExecutionDurationSeconds == nil || *gotFullEv.Payload.ExecutionDurationSeconds != 20.0 {
		t.Errorf("Admitted=False watch-gap FullExecution duration mismatch: %+v (want 20.0)", gotFullEv)
	} else {
		if len(gotFullEv.Payload.UnhealthyNodes) != 0 {
			t.Errorf("Admitted=False watch-gap FullExecution leaked attempt #1 unhealthyNodes: %v", gotFullEv.Payload.UnhealthyNodes)
		}
		if len(gotFullEv.Payload.PodSetAssignments) != 0 {
			t.Errorf("Admitted=False watch-gap FullExecution leaked attempt #1 podSetAssignments: %+v", gotFullEv.Payload.PodSetAssignments)
		}
	}
	if len(partEvs2) != 2 {
		t.Fatalf("expected 2 PartialExecution events for wl-gap-revoked-part, got %d", len(partEvs2))
	}
	p2 := partEvs2[1]
	if p2.Payload.ExecutionDurationSeconds == nil || *p2.Payload.ExecutionDurationSeconds != 25.0 {
		t.Errorf("attempt #2 Admitted=False watch-gap PartialExecution duration = %v, want 25.0", p2.Payload.ExecutionDurationSeconds)
	}
	if len(p2.Payload.UnhealthyNodes) != 0 {
		t.Errorf("attempt #2 Admitted=False watch-gap PartialExecution leaked attempt #1 unhealthyNodes: %v", p2.Payload.UnhealthyNodes)
	}

	// 3. (Item 14) PrintStartupBanner accuracy when hashing is disabled or custom --extra-hash-labels override defaults.
	var noHashBuf bytes.Buffer
	PrintStartupBanner(&noHashBuf, Config{HashNames: false, FullAnonymization: false})
	if strings.Contains(noHashBuf.String(), "Objects with SHA-256 hashed names  : Workloads") {
		t.Errorf("banner with HashNames=false wrongly listed hashed objects:\n%s", noHashBuf.String())
	}

	var extraPoolBuf bytes.Buffer
	PrintStartupBanner(&extraPoolBuf, Config{HashNames: true, ExtraHashLabels: []string{"cloud.google.com/gke-nodepool"}})
	extraPoolStr := extraPoolBuf.String()
	if strings.Contains(extraPoolStr, "cloud.google.com/gke-nodepool, topology.kubernetes.io/{region,zone}, and MultiKueueCluster.metadata.name stay plaintext") ||
		!strings.Contains(extraPoolStr, "cloud.google.com/gke-nodepool values are hashed") {
		t.Errorf("banner with --extra-hash-labels cloud.google.com/gke-nodepool lied about plaintext:\n%s", extraPoolStr)
	}

	var extraTopoBuf bytes.Buffer
	PrintStartupBanner(&extraTopoBuf, Config{FullAnonymization: true, ExtraHashLabels: []string{"topology.kubernetes.io/*"}})
	extraTopoStr := extraTopoBuf.String()
	if strings.Contains(extraTopoStr, "topology.kubernetes.io/{region,zone} and MultiKueueCluster.metadata.name stay plaintext") ||
		!strings.Contains(extraTopoStr, "MultiKueueCluster.metadata.name stays plaintext") {
		t.Errorf("banner with --full-anonymization --extra-hash-labels topology.kubernetes.io/* lied about plaintext:\n%s", extraTopoStr)
	}
}

func TestPass6GracefulEvictionRevocationNoPhantomAttempt(t *testing.T) {
	s := newTestScraper(t, Config{HashNames: false}, nil, nil, nil)
	t0 := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)

	// Case 1: Standard Kueue graceful preemption (t=0 Admitted -> t=10 Evicted=True while Admitted=True,
	// Accum=0 -> t=12 Admitted=False LTT=t=12 Accum=12 -> t=15 Finished=True OwnerNotFound while queued).
	// Must emit ONLY 1 PartialExecution (10s) and zero phantom attempt #2!
	wlGracefulDel := testWorkload("team-a", "wl-graceful-del",
		withWlCreated(t0),
		withWlOwner("batch/v1", "Job", "job-graceful-del", true),
		withWlQueue("lq-main"),
		withWlAdmitted("cq-main", t0),
	)
	wlGracefulDel.UID = "uid-graceful-del"
	s.handleWorkloadWatchEventAt(watch.Added, wlGracefulDel, t0)

	wlGracefulEv := wlGracefulDel.DeepCopy()
	wlGracefulEv.Status.Conditions = []metav1.Condition{
		{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0)},
		{Type: kueuev1beta2.WorkloadEvicted, Status: metav1.ConditionTrue, Reason: "Preempted", LastTransitionTime: metav1.NewTime(t0.Add(10 * time.Second))},
	}
	s.handleWorkloadWatchEventAt(watch.Modified, wlGracefulEv, t0.Add(10*time.Second))

	past12 := int32(12)
	wlGracefulRev := wlGracefulDel.DeepCopy()
	wlGracefulRev.Status.Admission = nil
	wlGracefulRev.Status.AccumulatedPastExecutionTimeSeconds = &past12
	wlGracefulRev.Status.Conditions = []metav1.Condition{
		{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionFalse, Reason: "Evicted", LastTransitionTime: metav1.NewTime(t0.Add(12 * time.Second))},
		{Type: kueuev1beta2.WorkloadEvicted, Status: metav1.ConditionTrue, Reason: "Preempted", LastTransitionTime: metav1.NewTime(t0.Add(10 * time.Second))},
	}
	s.handleWorkloadWatchEventAt(watch.Modified, wlGracefulRev, t0.Add(12*time.Second))

	wlGracefulOwnerGone := wlGracefulRev.DeepCopy()
	wlGracefulOwnerGone.Status.Conditions = append(wlGracefulOwnerGone.Status.Conditions, metav1.Condition{
		Type:               kueuev1beta2.WorkloadFinished,
		Status:             metav1.ConditionTrue,
		Reason:             kueuev1beta2.WorkloadFinishedReasonOwnerNotFound,
		LastTransitionTime: metav1.NewTime(t0.Add(15 * time.Second)),
	})
	s.handleWorkloadWatchEventAt(watch.Modified, wlGracefulOwnerGone, t0.Add(15*time.Second))

	// Case 2: Same graceful preemption where the t=12 revocation event was ALSO skipped by a watch gap
	// before t=15 Finished=True OwnerNotFound. Must still emit ONLY 1 PartialExecution (10s)!
	wlGracefulSkipRev := testWorkload("team-a", "wl-graceful-skip-rev",
		withWlCreated(t0),
		withWlOwner("batch/v1", "Job", "job-graceful-skip-rev", true),
		withWlQueue("lq-main"),
		withWlAdmitted("cq-main", t0),
	)
	wlGracefulSkipRev.UID = "uid-graceful-skip-rev"
	s.handleWorkloadWatchEventAt(watch.Added, wlGracefulSkipRev, t0)

	wlSkipEv := wlGracefulSkipRev.DeepCopy()
	wlSkipEv.Status.Conditions = []metav1.Condition{
		{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0)},
		{Type: kueuev1beta2.WorkloadEvicted, Status: metav1.ConditionTrue, Reason: "Preempted", LastTransitionTime: metav1.NewTime(t0.Add(10 * time.Second))},
	}
	s.handleWorkloadWatchEventAt(watch.Modified, wlSkipEv, t0.Add(10*time.Second))

	wlSkipDel := wlGracefulSkipRev.DeepCopy()
	wlSkipDel.Status.Admission = nil
	wlSkipDel.Status.AccumulatedPastExecutionTimeSeconds = &past12
	wlSkipDel.Status.Conditions = []metav1.Condition{
		{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionFalse, Reason: "Evicted", LastTransitionTime: metav1.NewTime(t0.Add(12 * time.Second))},
		{Type: kueuev1beta2.WorkloadEvicted, Status: metav1.ConditionTrue, Reason: "Preempted", LastTransitionTime: metav1.NewTime(t0.Add(10 * time.Second))},
		{Type: kueuev1beta2.WorkloadFinished, Status: metav1.ConditionTrue, Reason: kueuev1beta2.WorkloadFinishedReasonOwnerNotFound, LastTransitionTime: metav1.NewTime(t0.Add(15 * time.Second))},
	}
	s.handleWorkloadWatchEventAt(watch.Modified, wlSkipDel, t0.Add(15*time.Second))

	// Case 3: Graceful eviction (t=10) -> revocation (t=12, Accum=12) -> watch gap skips attempt #2
	// re-admission -> attempt #2 finishes cleanly (t=70, Accum=32) -> FullExecution duration = 20s (32-12)!
	wlGracefulFull2 := testWorkload("team-a", "wl-graceful-full2",
		withWlCreated(t0),
		withWlOwner("batch/v1", "Job", "job-graceful-full2", true),
		withWlQueue("lq-main"),
		withWlAdmitted("cq-main", t0),
	)
	wlGracefulFull2.UID = "uid-graceful-full2"
	s.handleWorkloadWatchEventAt(watch.Added, wlGracefulFull2, t0)

	wlGF2Ev := wlGracefulFull2.DeepCopy()
	wlGF2Ev.Status.Conditions = []metav1.Condition{
		{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0)},
		{Type: kueuev1beta2.WorkloadEvicted, Status: metav1.ConditionTrue, Reason: "Preempted", LastTransitionTime: metav1.NewTime(t0.Add(10 * time.Second))},
	}
	s.handleWorkloadWatchEventAt(watch.Modified, wlGF2Ev, t0.Add(10*time.Second))

	wlGF2Rev := wlGracefulFull2.DeepCopy()
	wlGF2Rev.Status.Admission = nil
	wlGF2Rev.Status.AccumulatedPastExecutionTimeSeconds = &past12
	wlGF2Rev.Status.Conditions = []metav1.Condition{
		{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionFalse, Reason: "Evicted", LastTransitionTime: metav1.NewTime(t0.Add(12 * time.Second))},
		{Type: kueuev1beta2.WorkloadEvicted, Status: metav1.ConditionTrue, Reason: "Preempted", LastTransitionTime: metav1.NewTime(t0.Add(10 * time.Second))},
	}
	s.handleWorkloadWatchEventAt(watch.Modified, wlGF2Rev, t0.Add(12*time.Second))

	past32 := int32(32)
	wlGF2Done := wlGracefulFull2.DeepCopy()
	wlGF2Done.Status.Admission = nil
	wlGF2Done.Status.AccumulatedPastExecutionTimeSeconds = &past32
	wlGF2Done.Status.Conditions = []metav1.Condition{
		{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionFalse, Reason: "Finished", LastTransitionTime: metav1.NewTime(t0.Add(70 * time.Second))},
		{Type: kueuev1beta2.WorkloadEvicted, Status: metav1.ConditionFalse, Reason: "Requeued", LastTransitionTime: metav1.NewTime(t0.Add(50 * time.Second))},
		{Type: kueuev1beta2.WorkloadFinished, Status: metav1.ConditionTrue, Reason: kueuev1beta2.WorkloadFinishedReasonSucceeded, LastTransitionTime: metav1.NewTime(t0.Add(70 * time.Second))},
	}
	s.handleWorkloadWatchEventAt(watch.Modified, wlGF2Done, t0.Add(70*time.Second))

	// Case 4: Graceful eviction (t=10) -> revocation (t=12, Accum=12) -> watch gap skips attempt #2
	// re-admission -> attempt #2 evicted (t=75, Accum=37) -> PartialExecution #2 duration = 25s (37-12)!
	wlGracefulPart2 := testWorkload("team-a", "wl-graceful-part2",
		withWlCreated(t0),
		withWlOwner("batch/v1", "Job", "job-graceful-part2", true),
		withWlQueue("lq-main"),
		withWlAdmitted("cq-main", t0),
	)
	wlGracefulPart2.UID = "uid-graceful-part2"
	s.handleWorkloadWatchEventAt(watch.Added, wlGracefulPart2, t0)

	wlGP2Ev1 := wlGracefulPart2.DeepCopy()
	wlGP2Ev1.Status.Conditions = []metav1.Condition{
		{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Admitted", LastTransitionTime: metav1.NewTime(t0)},
		{Type: kueuev1beta2.WorkloadEvicted, Status: metav1.ConditionTrue, Reason: "Preempted", LastTransitionTime: metav1.NewTime(t0.Add(10 * time.Second))},
	}
	s.handleWorkloadWatchEventAt(watch.Modified, wlGP2Ev1, t0.Add(10*time.Second))

	wlGP2Rev1 := wlGracefulPart2.DeepCopy()
	wlGP2Rev1.Status.Admission = nil
	wlGP2Rev1.Status.AccumulatedPastExecutionTimeSeconds = &past12
	wlGP2Rev1.Status.Conditions = []metav1.Condition{
		{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionFalse, Reason: "Evicted", LastTransitionTime: metav1.NewTime(t0.Add(12 * time.Second))},
		{Type: kueuev1beta2.WorkloadEvicted, Status: metav1.ConditionTrue, Reason: "Preempted", LastTransitionTime: metav1.NewTime(t0.Add(10 * time.Second))},
	}
	s.handleWorkloadWatchEventAt(watch.Modified, wlGP2Rev1, t0.Add(12*time.Second))

	past37 := int32(37)
	wlGP2Ev2 := wlGracefulPart2.DeepCopy()
	wlGP2Ev2.Status.Admission = nil
	wlGP2Ev2.Status.AccumulatedPastExecutionTimeSeconds = &past37
	wlGP2Ev2.Status.Conditions = []metav1.Condition{
		{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionFalse, Reason: "Evicted", LastTransitionTime: metav1.NewTime(t0.Add(75 * time.Second))},
		{Type: kueuev1beta2.WorkloadEvicted, Status: metav1.ConditionTrue, Reason: "Preempted", LastTransitionTime: metav1.NewTime(t0.Add(75 * time.Second))},
	}
	s.handleWorkloadWatchEventAt(watch.Modified, wlGP2Ev2, t0.Add(75*time.Second))

	raw, err := os.ReadFile(s.execTimeLog.path)
	if err != nil {
		t.Fatalf("read execTimeLog: %v", err)
	}
	byWL := map[string][]ExecutionTimeEvent{}
	for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		if line == "" {
			continue
		}
		var ev ExecutionTimeEvent
		if err := json.Unmarshal([]byte(line), &ev); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		byWL[ev.Payload.WorkloadName] = append(byWL[ev.Payload.WorkloadName], ev)
	}

	// Verify Cases 1 & 2: exactly 1 PartialExecution (10s), zero phantom attempt #2!
	for _, name := range []string{"wl-graceful-del", "wl-graceful-skip-rev"} {
		var partials []ExecutionTimeEvent
		for _, ev := range byWL[name] {
			if ev.EventType == ExecutionEventPartial {
				partials = append(partials, ev)
			}
		}
		if len(partials) != 1 {
			t.Fatalf("%s: expected exactly 1 PartialExecution (no phantom attempt #2), got %d: %+v", name, len(partials), partials)
		}
		if partials[0].Payload.ExecutionDurationSeconds == nil || *partials[0].Payload.ExecutionDurationSeconds != 10.0 {
			t.Errorf("%s: PartialExecution[0] dur = %v, want 10.0", name, partials[0].Payload.ExecutionDurationSeconds)
		}
	}

	// Verify Case 3: FullExecution duration = 20s (32 - 12).
	var fullEv *ExecutionTimeEvent
	for i := range byWL["wl-graceful-full2"] {
		if byWL["wl-graceful-full2"][i].EventType == ExecutionEventFull {
			fullEv = &byWL["wl-graceful-full2"][i]
		}
	}
	if fullEv == nil || fullEv.Payload.ExecutionDurationSeconds == nil || *fullEv.Payload.ExecutionDurationSeconds != 20.0 {
		t.Fatalf("wl-graceful-full2 FullExecution = %+v, want duration 20.0", fullEv)
	}

	// Verify Case 4: PartialExecution #2 duration = 25s (37 - 12).
	var part2 []ExecutionTimeEvent
	for _, ev := range byWL["wl-graceful-part2"] {
		if ev.EventType == ExecutionEventPartial {
			part2 = append(part2, ev)
		}
	}
	if len(part2) != 2 || part2[1].Payload.ExecutionDurationSeconds == nil || *part2[1].Payload.ExecutionDurationSeconds != 25.0 {
		t.Fatalf("wl-graceful-part2 PartialExecutions = %+v, want 2 partials with #2 duration 25.0", part2)
	}
}

func TestPass7EvictionReasonChangeAndWatchGapInterrupt(t *testing.T) {
	t0 := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)

	t.Run("queued Evicted=True Reason change with same LTT does not emit phantom 0s PartialExecution", func(t *testing.T) {
		s := newTestScraper(t, Config{}, nil, nil, nil)
		wl := testWorkload("team-a", "wl-reason-change",
			withWlUID("uid-reason-change"),
			withWlCreated(t0),
			withWlOwner("batch/v1", "Job", "job-reason-change", true),
			withWlQueue("lq-main"),
			withWlAdmitted("cq-main", t0),
		)
		s.handleWorkloadWatchEventAt(watch.Added, wl, t0)

		past10 := int32(10)
		ev1 := wl.DeepCopy()
		ev1.Status.Admission = nil
		ev1.Status.AccumulatedPastExecutionTimeSeconds = &past10
		ev1.Status.Conditions = []metav1.Condition{
			wlCond(kueuev1beta2.WorkloadAdmitted, metav1.ConditionFalse, "NoReservation", t0.Add(10*time.Second)),
			wlCond(kueuev1beta2.WorkloadEvicted, metav1.ConditionTrue, kueuev1beta2.WorkloadEvictedByPodsReadyTimeout, t0.Add(10*time.Second)),
		}
		s.handleWorkloadWatchEventAt(watch.Modified, ev1, t0.Add(10*time.Second))

		// Kueue updates Evicted Reason while queued without changing Status=True or LTT.
		ev2 := ev1.DeepCopy()
		ev2.Status.Conditions = []metav1.Condition{
			wlCond(kueuev1beta2.WorkloadAdmitted, metav1.ConditionFalse, "NoReservation", t0.Add(10*time.Second)),
			wlCond(kueuev1beta2.WorkloadEvicted, metav1.ConditionTrue, "DeactivatedDueToRequeuingLimitExceeded", t0.Add(10*time.Second)),
		}
		s.handleWorkloadWatchEventAt(watch.Modified, ev2, t0.Add(12*time.Second))

		// Subsequent OwnerNotFound while still queued must also emit no second PartialExecution.
		fin := ev2.DeepCopy()
		fin.Status.Conditions = append(fin.Status.Conditions,
			wlCond(kueuev1beta2.WorkloadFinished, metav1.ConditionTrue, kueuev1beta2.WorkloadFinishedReasonOwnerNotFound, t0.Add(15*time.Second)))
		s.handleWorkloadWatchEventAt(watch.Modified, fin, t0.Add(15*time.Second))

		var partials []ExecutionTimeEvent
		for _, ev := range readExecEvents(t, s) {
			if ev.EventType == ExecutionEventPartial {
				partials = append(partials, ev)
			}
		}
		if len(partials) != 1 {
			t.Fatalf("expected strictly 1 PartialExecution, got %d:\n%s", len(partials), dumpEvents(t, partials))
		}
		if partials[0].Payload.InterruptionCount != 1 || partials[0].Payload.ExecutionDurationSeconds == nil || *partials[0].Payload.ExecutionDurationSeconds != 10 {
			t.Fatalf("unexpected PartialExecution[0]:\n%s", dumpEvents(t, partials[0]))
		}
	})

	t.Run("graceful eviction revocation with Evicted Reason change does not emit phantom PartialExecution", func(t *testing.T) {
		s := newTestScraper(t, Config{}, nil, nil, nil)
		wl := testWorkload("team-a", "wl-graceful-reason",
			withWlUID("uid-graceful-reason"),
			withWlCreated(t0),
			withWlOwner("batch/v1", "Job", "job-graceful-reason", true),
			withWlQueue("lq-main"),
			withWlAdmitted("cq-main", t0),
		)
		s.handleWorkloadWatchEventAt(watch.Added, wl, t0)

		ev1 := wl.DeepCopy()
		ev1.Status.Conditions = []metav1.Condition{
			wlCond(kueuev1beta2.WorkloadAdmitted, metav1.ConditionTrue, "Admitted", t0),
			wlCond(kueuev1beta2.WorkloadEvicted, metav1.ConditionTrue, kueuev1beta2.WorkloadEvictedByPodsReadyTimeout, t0.Add(10*time.Second)),
		}
		s.handleWorkloadWatchEventAt(watch.Modified, ev1, t0.Add(10*time.Second))

		past12 := int32(12)
		rev := wl.DeepCopy()
		rev.Status.Admission = nil
		rev.Status.AccumulatedPastExecutionTimeSeconds = &past12
		rev.Status.Conditions = []metav1.Condition{
			wlCond(kueuev1beta2.WorkloadAdmitted, metav1.ConditionFalse, "Evicted", t0.Add(12*time.Second)),
			wlCond(kueuev1beta2.WorkloadEvicted, metav1.ConditionTrue, "DeactivatedDueToRequeuingLimitExceeded", t0.Add(10*time.Second)),
		}
		s.handleWorkloadWatchEventAt(watch.Modified, rev, t0.Add(12*time.Second))

		var partials []ExecutionTimeEvent
		for _, ev := range readExecEvents(t, s) {
			if ev.EventType == ExecutionEventPartial {
				partials = append(partials, ev)
			}
		}
		if len(partials) != 1 || partials[0].Payload.InterruptionCount != 1 {
			t.Fatalf("expected strictly 1 PartialExecution, got %d:\n%s", len(partials), dumpEvents(t, partials))
		}
	})

	t.Run("later Evicted LTT without re-admission or new accumulated time does not emit phantom PartialExecution", func(t *testing.T) {
		s := newTestScraper(t, Config{}, nil, nil, nil)
		wl := testWorkload("team-a", "wl-stale-accum",
			withWlUID("uid-stale-accum"),
			withWlCreated(t0),
			withWlOwner("batch/v1", "Job", "job-stale-accum", true),
			withWlQueue("lq-main"),
			withWlAdmitted("cq-main", t0),
		)
		s.handleWorkloadWatchEventAt(watch.Added, wl, t0)

		past10 := int32(10)
		ev1 := wl.DeepCopy()
		ev1.Status.Admission = nil
		ev1.Status.AccumulatedPastExecutionTimeSeconds = &past10
		ev1.Status.Conditions = []metav1.Condition{
			wlCond(kueuev1beta2.WorkloadAdmitted, metav1.ConditionFalse, "NoReservation", t0.Add(10*time.Second)),
			wlCond(kueuev1beta2.WorkloadEvicted, metav1.ConditionTrue, kueuev1beta2.WorkloadEvictedByPodsReadyTimeout, t0.Add(10*time.Second)),
		}
		s.handleWorkloadWatchEventAt(watch.Modified, ev1, t0.Add(10*time.Second))

		ev2 := ev1.DeepCopy()
		ev2.Status.Conditions = []metav1.Condition{
			wlCond(kueuev1beta2.WorkloadAdmitted, metav1.ConditionFalse, "NoReservation", t0.Add(10*time.Second)),
			wlCond(kueuev1beta2.WorkloadEvicted, metav1.ConditionTrue, "DeactivatedDueToRequeuingLimitExceeded", t0.Add(14*time.Second)),
		}
		s.handleWorkloadWatchEventAt(watch.Modified, ev2, t0.Add(14*time.Second))

		var partials []ExecutionTimeEvent
		for _, ev := range readExecEvents(t, s) {
			if ev.EventType == ExecutionEventPartial {
				partials = append(partials, ev)
			}
		}
		if len(partials) != 1 || partials[0].Payload.InterruptionCount != 1 {
			t.Fatalf("expected strictly 1 PartialExecution, got %d:\n%s", len(partials), dumpEvents(t, partials))
		}
	})

	t.Run("watch-gap graceful eviction resets sawNotAdmittedSinceInterrupt to prevent phantom PartialExecution #3", func(t *testing.T) {
		s := newTestScraper(t, Config{}, nil, nil, nil)
		wl := testWorkload("team-a", "wl-gap-graceful-2",
			withWlUID("uid-gap-graceful-2"),
			withWlCreated(t0),
			withWlOwner("batch/v1", "Job", "job-gap-graceful-2", true),
			withWlQueue("lq-main"),
			withWlAdmitted("cq-main", t0),
		)
		s.handleWorkloadWatchEventAt(watch.Added, wl, t0)

		// Attempt #1 evicted + revoked at t+10s -> sawNotAdmittedSinceInterrupt=true.
		past10 := int32(10)
		ev1 := wl.DeepCopy()
		ev1.Status.Admission = nil
		ev1.Status.AccumulatedPastExecutionTimeSeconds = &past10
		ev1.Status.Conditions = []metav1.Condition{
			wlCond(kueuev1beta2.WorkloadAdmitted, metav1.ConditionFalse, "Evicted", t0.Add(10*time.Second)),
			wlCond(kueuev1beta2.WorkloadEvicted, metav1.ConditionTrue, kueuev1beta2.WorkloadEvictedByPreemption, t0.Add(10*time.Second)),
		}
		s.handleWorkloadWatchEventAt(watch.Modified, ev1, t0.Add(10*time.Second))

		// Watch gap skips attempt #2 Admitted=True at t+50s; delivers graceful eviction at t+60s while Admitted=True.
		ev2 := wl.DeepCopy()
		ev2.Status.AccumulatedPastExecutionTimeSeconds = &past10
		ev2.Status.Conditions = []metav1.Condition{
			wlCond(kueuev1beta2.WorkloadAdmitted, metav1.ConditionTrue, "Admitted", t0.Add(50*time.Second)),
			wlCond(kueuev1beta2.WorkloadEvicted, metav1.ConditionTrue, kueuev1beta2.WorkloadEvictedByPreemption, t0.Add(60*time.Second)),
		}
		s.handleWorkloadWatchEventAt(watch.Modified, ev2, t0.Add(60*time.Second))

		// Watch gap misses attempt #2 revocation at t+62s; Evicted clears and OwnerNotFound fires at t+70s.
		past22 := int32(22)
		fin := wl.DeepCopy()
		fin.Status.Admission = nil
		fin.Status.AccumulatedPastExecutionTimeSeconds = &past22
		fin.Status.Conditions = []metav1.Condition{
			wlCond(kueuev1beta2.WorkloadAdmitted, metav1.ConditionFalse, "Evicted", t0.Add(62*time.Second)),
			wlCond(kueuev1beta2.WorkloadEvicted, metav1.ConditionFalse, "QuotaReserved", t0.Add(70*time.Second)),
			wlCond(kueuev1beta2.WorkloadFinished, metav1.ConditionTrue, kueuev1beta2.WorkloadFinishedReasonOwnerNotFound, t0.Add(70*time.Second)),
		}
		s.handleWorkloadWatchEventAt(watch.Modified, fin, t0.Add(70*time.Second))

		var partials []ExecutionTimeEvent
		for _, ev := range readExecEvents(t, s) {
			if ev.EventType == ExecutionEventPartial {
				partials = append(partials, ev)
			}
		}
		if len(partials) != 2 {
			t.Fatalf("expected strictly 2 PartialExecution events (no phantom #3), got %d:\n%s", len(partials), dumpEvents(t, partials))
		}
		for i, p := range partials {
			if p.Payload.ExecutionDurationSeconds == nil || *p.Payload.ExecutionDurationSeconds != 10 {
				t.Errorf("partials[%d] duration = %v, want 10", i, p.Payload.ExecutionDurationSeconds)
			}
		}
	})

	t.Run("watch-gap same-second graceful eviction resets sawNotAdmittedSinceInterrupt to prevent duplicate Admitted", func(t *testing.T) {
		s := newTestScraper(t, Config{}, nil, nil, nil)
		wl := testWorkload("team-a", "wl-gap-dup-admit",
			withWlUID("uid-gap-dup-admit"),
			withWlCreated(t0),
			withWlOwner("batch/v1", "Job", "job-gap-dup-admit", true),
			withWlQueue("lq-main"),
			withWlAdmitted("cq-main", t0),
		)
		s.handleWorkloadWatchEventAt(watch.Added, wl, t0)

		past10 := int32(10)
		ev1 := wl.DeepCopy()
		ev1.Status.Admission = nil
		ev1.Status.AccumulatedPastExecutionTimeSeconds = &past10
		ev1.Status.Conditions = []metav1.Condition{
			wlCond(kueuev1beta2.WorkloadAdmitted, metav1.ConditionFalse, "Evicted", t0.Add(10*time.Second)),
			wlCond(kueuev1beta2.WorkloadEvicted, metav1.ConditionTrue, kueuev1beta2.WorkloadEvictedByPreemption, t0.Add(10*time.Second)),
		}
		s.handleWorkloadWatchEventAt(watch.Modified, ev1, t0.Add(10*time.Second))

		// Attempt #2 admitted and evicted in the same second (t+50s) across a watch gap.
		ev2 := wl.DeepCopy()
		ev2.Status.AccumulatedPastExecutionTimeSeconds = &past10
		ev2.Status.Conditions = []metav1.Condition{
			wlCond(kueuev1beta2.WorkloadAdmitted, metav1.ConditionTrue, "Admitted", t0.Add(50*time.Second)),
			wlCond(kueuev1beta2.WorkloadEvicted, metav1.ConditionTrue, kueuev1beta2.WorkloadEvictedByPreemption, t0.Add(50*time.Second)),
		}
		s.handleWorkloadWatchEventAt(watch.Modified, ev2, t0.Add(50*time.Second))

		// Evicted clears while still admitted on attempt #2 with unchanged LTT=t+50s.
		cleared := wl.DeepCopy()
		cleared.Status.AccumulatedPastExecutionTimeSeconds = &past10
		cleared.Status.Conditions = []metav1.Condition{
			wlCond(kueuev1beta2.WorkloadAdmitted, metav1.ConditionTrue, "Admitted", t0.Add(50*time.Second)),
			wlCond(kueuev1beta2.WorkloadEvicted, metav1.ConditionFalse, "Requeued", t0.Add(51*time.Second)),
		}
		s.handleWorkloadWatchEventAt(watch.Modified, cleared, t0.Add(51*time.Second))

		var admits int
		for _, ev := range readExecEvents(t, s) {
			if ev.EventType == ExecutionEventAdmitted {
				admits++
			}
		}
		if admits != 1 {
			t.Fatalf("expected 1 Admitted event (no duplicate after consumed interruption), got %d:\n%s", admits, dumpEvents(t, readExecEvents(t, s)))
		}
	})
}

func TestPass7NonStalePodRelistWithTerminatedReplacement(t *testing.T) {
	t0 := time.Date(2026, 3, 2, 12, 0, 0, 0, time.UTC)

	t.Run("emits EventDeleted for replaced active Pod without using replacement end time", func(t *testing.T) {
		s := newTestScraper(t, Config{}, nil, nil, nil)
		oldPod := testPod("ai-lab", "worker-0", withPodUID("uid-old"), withPodRV("10"), withPodRunning("node-old"))
		s.handlePodWatchEventAt(watch.Added, oldPod, t0, false)
		oldPodUpdated := oldPod.DeepCopy()
		oldPodUpdated.ResourceVersion = "11"
		s.handlePodWatchEventAt(watch.Modified, oldPodUpdated, t0.Add(5*time.Second), false)

		// Replacement uid-new ran on node-new and terminated with FinishedAt=t0+14s during a watch gap.
		replacementEnd := t0.Add(14 * time.Second)
		newTerm := testPod("ai-lab", "worker-0", withPodUID("uid-new"), withPodRV("25"), withPodRunning("node-new"), withPodPhase(corev1.PodSucceeded))
		newTerm.Status.ContainerStatuses = []corev1.ContainerStatus{
			{
				Name: "main",
				State: corev1.ContainerState{
					Terminated: &corev1.ContainerStateTerminated{FinishedAt: metav1.NewTime(replacementEnd)},
				},
			},
		}

		relistAt := t0.Add(20 * time.Second)
		s.scrapeScheduledAndRunningPodsWithSnapshot(context.Background(), relistAt, relistAt, 25, []corev1.Pod{*newTerm})

		s.mu.Lock()
		_, stillTracked := s.podStates["ai-lab/worker-0"]
		tomb, hasTomb := s.deletedPods["ai-lab/worker-0"]
		_, hasUIDTomb := s.deletedPodUIDs["uid-old"]
		s.mu.Unlock()
		if stillTracked {
			t.Fatalf("expected replaced active Pod uid-old to be evicted from podStates")
		}
		if !hasTomb || tomb.uid != "uid-old" || !hasUIDTomb {
			t.Fatalf("expected tombstone for uid-old, got hasTomb=%v tomb=%+v hasUIDTomb=%v", hasTomb, tomb, hasUIDTomb)
		}

		evs := readInfraEvents(t, s)
		if len(evs) != 2 || evs[0].EventType != EventNew || evs[1].EventType != EventDeleted {
			t.Fatalf("expected [New, Deleted], got:\n%s", dumpEvents(t, evs))
		}
		if !evs[1].Timestamp.Equal(relistAt) {
			t.Errorf("EventDeleted timestamp = %v, want %v (not replacement end %v)", evs[1].Timestamp, relistAt, replacementEnd)
		}
		delMap := evs[1].Payload.(map[string]any)
		if gotPlacement, _ := delMap["placement"].(string); gotPlacement != "node-old" {
			t.Errorf("EventDeleted placement = %q, want %q", gotPlacement, "node-old")
		}
		gotDelTime, err := time.Parse(time.RFC3339Nano, delMap["deletionTime"].(string))
		if err != nil || !gotDelTime.Equal(relistAt) {
			t.Errorf("EventDeleted deletionTime = %q (err=%v), want %v", delMap["deletionTime"], err, relistAt)
		}
	})

	t.Run("clamps missing Pod EventDeleted timestamp to lastEventTime when eventNow lags", func(t *testing.T) {
		s := newTestScraper(t, Config{}, nil, nil, nil)
		oldPod := testPod("ai-lab", "worker-1", withPodUID("uid-old-1"), withPodRV("10"), withPodRunning("node-old"))
		s.handlePodWatchEventAt(watch.Added, oldPod, t0, false)
		lastEvAt := t0.Add(15 * time.Second)
		oldPodUpdated := oldPod.DeepCopy()
		oldPodUpdated.ResourceVersion = "12"
		s.handlePodWatchEventAt(watch.Modified, oldPodUpdated, lastEvAt, false)

		newTerm := testPod("ai-lab", "worker-1", withPodUID("uid-new-1"), withPodRV("30"), withPodRunning("node-new"), withPodPhase(corev1.PodSucceeded))
		newTerm.Status.ContainerStatuses = []corev1.ContainerStatus{
			{
				Name: "main",
				State: corev1.ContainerState{
					Terminated: &corev1.ContainerStateTerminated{FinishedAt: metav1.NewTime(t0.Add(99 * time.Second))},
				},
			},
		}
		// listRV=30 > st.lastRV=12 so snapshot is non-stale even if now=t0+10s lags behind lastEvAt=t0+15s.
		s.scrapeScheduledAndRunningPodsWithSnapshot(context.Background(), t0.Add(10*time.Second), t0.Add(10*time.Second), 30, []corev1.Pod{*newTerm})

		evs := readInfraEvents(t, s)
		if len(evs) != 2 || evs[1].EventType != EventDeleted {
			t.Fatalf("expected [New, Deleted], got:\n%s", dumpEvents(t, evs))
		}
		if !evs[1].Timestamp.Equal(lastEvAt) {
			t.Errorf("EventDeleted timestamp = %v, want clamped lastEventTime %v", evs[1].Timestamp, lastEvAt)
		}
	})
}
