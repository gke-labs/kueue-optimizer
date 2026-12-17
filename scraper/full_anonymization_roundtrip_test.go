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
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/utils/ptr"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
)

func TestFullAnonymizationScrapeConsistencyAndDictionaryRoundTrip(t *testing.T) {
	t0 := time.Date(2026, 8, 1, 9, 0, 0, 0, time.UTC)
	tmpDir := t.TempDir()
	dictDir := t.TempDir()
	dictPath := filepath.Join(dictDir, "anon.dict")
	readyPath := filepath.Join(dictDir, "scraper.ready")

	fix := buildFullAnonymizationFixtures(t, t0)

	infraLog, err := NewJSONEventLog(filepath.Join(tmpDir, "infra.json"))
	if err != nil {
		t.Fatalf("NewJSONEventLog infra: %v", err)
	}
	wfLog, err := NewJSONEventLog(filepath.Join(tmpDir, "workflows.json"))
	if err != nil {
		t.Fatalf("NewJSONEventLog workflows: %v", err)
	}
	execLog, err := NewJSONEventLog(filepath.Join(tmpDir, "execution-time.json"))
	if err != nil {
		t.Fatalf("NewJSONEventLog exec: %v", err)
	}

	saltSum := sha256.Sum256([]byte(fullAnonRawSharedSaltSeed))
	cfg := Config{
		Interval:           40 * time.Millisecond,
		HashNames:          true,
		FullAnonymization:  true,
		DictionaryFile:     dictPath,
		ReadyFile:          readyPath,
		HashSalt:           saltSum[:],
		InfraFile:          filepath.Join(tmpDir, "infra.json"),
		WorkflowsFile:      filepath.Join(tmpDir, "workflows.json"),
		ExecutionTimeFile:  filepath.Join(tmpDir, "execution-time.json"),
		DisableKueueConfig: true,
	}
	scraper := NewScraper(cfg, fix.kubeClient, fix.kueueClient, fix.jobsetClient, nil, infraLog, wfLog, execLog)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- scraper.Run(ctx) }()

	deadline := time.Now().Add(5 * time.Second)
	readySeen := false
	for time.Now().Before(deadline) {
		if _, err := os.Stat(readyPath); err == nil && scraper.infraLog.Count() >= 10 && scraper.workflowsLog.Count() >= 3 && scraper.execTimeLog.Count() >= 3 {
			readySeen = true
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !readySeen {
		t.Fatalf("timed out waiting for t0 readiness marker and initial logs")
	}
	t0DictBytes, err := os.ReadFile(dictPath)
	if err != nil || !strings.Contains(string(t0DictBytes), fullAnonRawNSAlpha) {
		t.Fatalf("expected t0 dictionary on disk right after ready marker, err=%v content=%q", err, string(t0DictBytes))
	}

	finishedJobWl := fix.jobWl.DeepCopy()
	finishedJobWl.Status.Conditions = append(finishedJobWl.Status.Conditions, metav1.Condition{
		Type:               kueuev1beta2.WorkloadFinished,
		Status:             metav1.ConditionTrue,
		Reason:             "Succeeded",
		Message:            "job " + fullAnonRawJobName + " finished",
		LastTransitionTime: metav1.NewTime(t0.Add(11 * time.Second)),
	})
	if _, err := fix.kueueClient.KueueV1beta2().Workloads(fullAnonRawNSBeta).UpdateStatus(ctx, finishedJobWl, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("UpdateStatus finished fix.jobWl: %v", err)
	}
	deadlineFull := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadlineFull) {
		if scraper.execTimeLog.Count() >= 4 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Emit workflow Update & Deleted events for fix.jobObj (verifying Namespace/LocalQueueName anonymization on Update/Delete).
	updJob := fix.jobObj.DeepCopy()
	updJob.ResourceVersion = "10"
	updJob.Spec.Parallelism = ptr.To(int32(2))
	if _, err := fix.kubeClient.BatchV1().Jobs(fullAnonRawNSBeta).Update(ctx, updJob, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("Update fix.jobObj: %v", err)
	}

	// Create new post-t0 infra + workflow objects and assert mid-run dictionary append BEFORE shutdown.
	postNS := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: fullAnonRawPostNS}}
	postCQ := &kueuev1beta2.ClusterQueue{ObjectMeta: metav1.ObjectMeta{Name: fullAnonRawPostCQ}}
	postLQ := &kueuev1beta2.LocalQueue{
		ObjectMeta: metav1.ObjectMeta{Name: fullAnonRawPostLQ, Namespace: fullAnonRawPostNS},
		Spec:       kueuev1beta2.LocalQueueSpec{ClusterQueue: kueuev1beta2.ClusterQueueReference(fullAnonRawPostCQ)},
	}
	postJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:              fullAnonRawPostJob,
			Namespace:         fullAnonRawPostNS,
			CreationTimestamp: metav1.NewTime(t0.Add(15 * time.Second)),
			Labels:            map[string]string{KueueQueueLabel: fullAnonRawPostLQ, "dedicated": fullAnonRawPostNS},
		},
		Spec: fix.jobObj.Spec,
	}
	if _, err := fix.kubeClient.CoreV1().Namespaces().Create(ctx, postNS, metav1.CreateOptions{}); err != nil {
		t.Fatalf("Create postNS: %v", err)
	}
	if _, err := fix.kueueClient.KueueV1beta2().ClusterQueues().Create(ctx, postCQ, metav1.CreateOptions{}); err != nil {
		t.Fatalf("Create postCQ: %v", err)
	}
	if _, err := fix.kueueClient.KueueV1beta2().LocalQueues(fullAnonRawPostNS).Create(ctx, postLQ, metav1.CreateOptions{}); err != nil {
		t.Fatalf("Create postLQ: %v", err)
	}
	if _, err := fix.kubeClient.BatchV1().Jobs(fullAnonRawPostNS).Create(ctx, postJob, metav1.CreateOptions{}); err != nil {
		t.Fatalf("Create postJob: %v", err)
	}

	midRunUpdated := false
	deadlinePost := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadlinePost) {
		curDict, _ := os.ReadFile(dictPath)
		s := string(curDict)
		if scraper.workflowsLog.Count() >= 5 &&
			strings.Contains(s, fullAnonRawPostNS) &&
			strings.Contains(s, fullAnonRawPostCQ) &&
			strings.Contains(s, fullAnonRawPostLQ) &&
			strings.Contains(s, fullAnonRawPostJob) {
			midRunUpdated = true
			if !strings.HasPrefix(s, string(t0DictBytes)) {
				t.Errorf("expected post-t0 dictionary update to preserve t0 prefix cleanly")
			}
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !midRunUpdated {
		curDict, _ := os.ReadFile(dictPath)
		t.Fatalf("dictionary file was not updated mid-run after t0 objects arrived; dict=%q", string(curDict))
	}

	if err := fix.kubeClient.BatchV1().Jobs(fullAnonRawNSBeta).Delete(ctx, fullAnonRawJobName, metav1.DeleteOptions{}); err != nil {
		t.Fatalf("Delete fix.jobObj: %v", err)
	}
	deadlineDel := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadlineDel) {
		if scraper.workflowsLog.Count() >= 6 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	cancel()
	if err := <-done; err != nil {
		t.Fatalf("scraper.Run returned error: %v", err)
	}
	if err := errors.Join(infraLog.Close(), wfLog.Close(), execLog.Close()); err != nil {
		t.Fatalf("closing event logs: %v", err)
	}

	rawInfra, _ := os.ReadFile(cfg.InfraFile)
	rawWf, _ := os.ReadFile(cfg.WorkflowsFile)
	rawExec, _ := os.ReadFile(cfg.ExecutionTimeFile)
	rawDict, err := os.ReadFile(dictPath)
	if err != nil {
		t.Fatalf("read dictionary file: %v", err)
	}

	// Verify 0600 permissions on dictionary file.
	dictInfo, err := os.Stat(dictPath)
	if err != nil {
		t.Fatalf("stat dictionary file: %v", err)
	}
	if dictInfo.Mode().Perm() != 0o600 {
		t.Errorf("expected dictionary permissions 0600, got %o", dictInfo.Mode().Perm())
	}

	assertFullAnonNoPlaintextLeakage(t, rawInfra, rawWf, rawExec)
	origToAnon := assertFullAnonDictionaryCompleteness(t, rawDict, rawInfra, rawWf, rawExec)
	assertFullAnonReferentialIntegrity(t, rawInfra, rawWf, rawExec, origToAnon)
	assertPlainHashNamesPreservesInfra(t, saltSum[:], fix.cqAlpha, fix.lqAlpha)
}

func assertFullAnonNoPlaintextLeakage(t *testing.T, rawInfra, rawWf, rawExec []byte) {
	t.Helper()
	// 1. Assert zero plaintext leakage across all 3 NDJSON logs (every testSecret* & raw infra identifier).
	secretTokens := []string{
		fullAnonRawNSAlpha, fullAnonRawNSBeta, fullAnonRawPostNS, fullAnonRawCQAlpha, fullAnonRawCQBeta, fullAnonRawPostCQ, fullAnonRawCohort, fullAnonRawParentCohort,
		fullAnonRawLQAlpha, fullAnonRawLQBeta, fullAnonRawPostLQ, fullAnonRawFlavorGPU, fullAnonRawFlavorTPU, fullAnonRawTopology, fullAnonRawUnrefTopology,
		fullAnonRawNode0, fullAnonRawNodePool, fullAnonRawReservation,
		fullAnonRawJobSetName, fullAnonRawJobSetRJ, fullAnonRawFailRule, fullAnonRawJobSetWl, fullAnonRawJobSetPod,
		fullAnonRawJobName, fullAnonRawJobWl, fullAnonRawJobPod, fullAnonRawPostJob, fullAnonRawDeployName, fullAnonRawDeployRS, fullAnonRawDeployWl, fullAnonRawDeployPod,
		fullAnonRawSysInfraPod, fullAnonRawKubeSysPod, fullAnonRawSensitiveTeam, testSecretValue, testSecretImage,
		"internal-prod-cluster",
	}
	for fname, content := range map[string]string{
		"infra.json":          string(rawInfra),
		"workflows.json":      string(rawWf),
		"execution-time.json": string(rawExec),
	} {
		for _, tok := range secretTokens {
			if strings.Contains(content, tok) {
				t.Errorf("%s leaked plaintext token %q\n%s", fname, tok, content)
			}
		}
	}
}

func assertFullAnonDictionaryCompleteness(t *testing.T, rawDict, rawInfra, rawWf, rawExec []byte) map[string]string {
	t.Helper()
	// 2. Assert dictionary format and completeness for deanonymization.
	if strings.Contains(string(rawDict), "deployment-template:") {
		t.Errorf("dictionary file polluted with internal deployment-template digest key:\n%s", string(rawDict))
	}
	anonToOrig := make(map[string]string)
	origToAnon := make(map[string]string)
	for _, line := range strings.Split(strings.TrimSuffix(string(rawDict), "\n"), "\n") {
		fields := strings.SplitN(line, " ", 2)
		if len(fields) != 2 || fields[0] == "" || fields[1] == "" {
			t.Fatalf("invalid dictionary line %q", line)
		}
		anonToOrig[fields[0]] = fields[1]
		origToAnon[fields[1]] = fields[0]
	}
	mustMapped := []string{
		fullAnonRawNSAlpha, fullAnonRawNSBeta, fullAnonRawCQAlpha, fullAnonRawCQBeta, fullAnonRawCohort, fullAnonRawParentCohort,
		fullAnonRawLQAlpha, fullAnonRawLQBeta, fullAnonRawPostLQ, fullAnonRawFlavorGPU, fullAnonRawFlavorTPU, fullAnonRawTopology, fullAnonRawUnrefTopology,
		fullAnonRawNode0, fullAnonRawNodePool, fullAnonRawReservation,
		fullAnonRawJobSetName, fullAnonRawJobSetRJ, fullAnonRawFailRule, fullAnonRawJobSetWl, fullAnonRawJobSetPod,
		fullAnonRawJobName, fullAnonRawJobWl, fullAnonRawJobPod, fullAnonRawPostJob, fullAnonRawDeployName, fullAnonRawDeployWl, fullAnonRawDeployPod,
		fullAnonRawSysInfraPod, fullAnonRawSensitiveTeam,
		fullAnonRawNSAlpha, fullAnonRawNSBeta, fullAnonRawPostNS, fullAnonRawCQAlpha, fullAnonRawCQBeta, fullAnonRawPostCQ,
	}
	for _, orig := range mustMapped {
		anon, ok := origToAnon[orig]
		if !ok || anon == "" || anon == orig {
			t.Errorf("dictionary missing mapping for %q (got %q)", orig, anon)
			continue
		}
		if len(validation.IsDNS1123Label(anon)) > 0 && !strings.HasPrefix(anon, "h_") && !strings.HasPrefix(anon, "r-") {
			t.Errorf("anonymized name %q for %q is not a valid DNS label", anon, orig)
		}
	}
	// Verify NO <original> token from the dictionary appears anywhere in the 3 trace JSON files.
	for _, orig := range func() []string {
		vals := make([]string, 0, len(origToAnon))
		for k := range origToAnon {
			vals = append(vals, k)
		}
		return vals
	}() {
		for fname, content := range map[string]string{
			"infra.json":          string(rawInfra),
			"workflows.json":      string(rawWf),
			"execution-time.json": string(rawExec),
		} {
			if strings.Contains(content, orig) {
				t.Errorf("%s contains plaintext dictionary original %q", fname, orig)
			}
		}
	}
	for _, preserved := range []string{"default", "infra-pods", "kube-system", "worker", "main"} {
		if _, leaked := origToAnon[preserved]; leaked {
			t.Errorf("preserved token %q should NOT appear anonymized in dictionary", preserved)
		}
	}
	if _, mapped := origToAnon[fullAnonRawKubeSysPod]; mapped {
		t.Errorf("out-of-scope pod %q should NOT appear in dictionary", fullAnonRawKubeSysPod)
	}
	return origToAnon
}

func assertFullAnonReferentialIntegrity(t *testing.T, rawInfra, rawWf, rawExec []byte, origToAnon map[string]string) {
	t.Helper()
	// 3. Assert cross-file referential integrity across infra.json, workflows.json, execution-time.json.
	infraEvs := readJSONLines[map[string]any](t, rawInfra)
	seenNS := make(map[string]map[string]any)
	seenCQ := make(map[string]map[string]any)
	seenLQ := make(map[string]map[string]any)
	seenRF := make(map[string]map[string]any)
	seenTopologies := make(map[string]map[string]any)
	seenCohort := make(map[string]map[string]any)
	seenNodes := make(map[string]map[string]any)
	seenPods := make(map[string]map[string]any)
	for _, ev := range infraEvs {
		pl := ev["payload"].(map[string]any)
		kind, _ := pl["kind"].(string)
		switch kind {
		case "Node":
			meta := pl["metadata"].(map[string]any)
			seenNodes[meta["name"].(string)] = pl
		case "Namespace":
			meta := pl["metadata"].(map[string]any)
			seenNS[meta["name"].(string)] = pl
		case "ClusterQueue":
			meta := pl["metadata"].(map[string]any)
			seenCQ[meta["name"].(string)] = pl
		case "LocalQueue":
			meta := pl["metadata"].(map[string]any)
			seenLQ[meta["namespace"].(string)+"/"+meta["name"].(string)] = pl
		case "ResourceFlavor":
			meta := pl["metadata"].(map[string]any)
			seenRF[meta["name"].(string)] = pl
		case "Topology":
			meta := pl["metadata"].(map[string]any)
			seenTopologies[meta["name"].(string)] = pl
		case "Cohort":
			meta := pl["metadata"].(map[string]any)
			seenCohort[meta["name"].(string)] = pl
		case "Pod":
			if ev["eventType"] == string(EventNew) {
				seenPods[pl["name"].(string)] = pl
			}
		}
	}

	// Tenant namespaces anonymized; in-scope preserved system namespaces kept; out-of-scope kube-system omitted.
	for _, sysNS := range []string{"default", "infra-pods"} {
		if seenNS[sysNS] == nil {
			t.Errorf("expected preserved system Namespace %q in infra.json", sysNS)
		}
	}
	if seenNS["kube-system"] != nil {
		t.Errorf("expected out-of-scope Namespace \"kube-system\" to be omitted from infra.json, got %+v", seenNS["kube-system"])
	}
	anonNSAlpha := origToAnon[fullAnonRawNSAlpha]
	anonNSBeta := origToAnon[fullAnonRawNSBeta]
	nsAlphaLabels := (seenNS[anonNSAlpha]["metadata"].(map[string]any))["labels"].(map[string]any)
	for _, k := range []string{"kubernetes.io/metadata.name", "name", "app.kubernetes.io/name", "kustomize.toolkit.fluxcd.io/namespace"} {
		if nsAlphaLabels[k] != anonNSAlpha {
			t.Errorf("Namespace label %s = %v, want %q", k, nsAlphaLabels[k], anonNSAlpha)
		}
	}
	if nsAlphaLabels["team"] != origToAnon[fullAnonRawSensitiveTeam] {
		t.Errorf("Namespace label team = %v, want %q", nsAlphaLabels["team"], origToAnon[fullAnonRawSensitiveTeam])
	}

	// Node name, hostname/nodepool/reservation labels, and dedicated label/taint matching protected NS name are hashed identically.
	anonNode0 := origToAnon[fullAnonRawNode0]
	anonNodePool := origToAnon[fullAnonRawNodePool]
	anonReservation := origToAnon[fullAnonRawReservation]
	gotNode := seenNodes[anonNode0]
	if gotNode == nil {
		t.Fatalf("missing anonymized Node %q in infra.json", anonNode0)
	}
	nodeLabels := (gotNode["metadata"].(map[string]any))["labels"].(map[string]any)
	if nodeLabels["kubernetes.io/hostname"] != anonNode0 {
		t.Errorf("Node label kubernetes.io/hostname = %v, want %q", nodeLabels["kubernetes.io/hostname"], anonNode0)
	}
	if nodeLabels["cloud.google.com/gke-nodepool"] != anonNodePool {
		t.Errorf("Node label cloud.google.com/gke-nodepool = %v, want %q", nodeLabels["cloud.google.com/gke-nodepool"], anonNodePool)
	}
	if nodeLabels["cloud.google.com/reservation-name"] != anonReservation {
		t.Errorf("Node label cloud.google.com/reservation-name = %v, want %q", nodeLabels["cloud.google.com/reservation-name"], anonReservation)
	}
	if nodeLabels["topology.kubernetes.io/zone"] != "us-central1-a" {
		t.Errorf("Node label topology.kubernetes.io/zone = %v, want \"us-central1-a\"", nodeLabels["topology.kubernetes.io/zone"])
	}
	if nodeLabels["dedicated"] != anonNSAlpha {
		t.Errorf("Node label dedicated = %v, want %q", nodeLabels["dedicated"], anonNSAlpha)
	}
	if nodeLabels["dedicated-host"] != anonNode0 {
		t.Errorf("Node label dedicated-host = %v, want %q", nodeLabels["dedicated-host"], anonNode0)
	}
	anonUnrefTopology := origToAnon[fullAnonRawUnrefTopology]
	if nodeLabels["topo-hint"] != anonUnrefTopology {
		t.Errorf("Node label topo-hint = %v, want %q (Phase A Topology pre-registration)", nodeLabels["topo-hint"], anonUnrefTopology)
	}
	nodeTaintVal := (((gotNode["spec"].(map[string]any))["taints"].([]any))[0].(map[string]any))["value"]
	if nodeTaintVal != anonNSAlpha {
		t.Errorf("Node taint dedicated value = %v, want %q", nodeTaintVal, anonNSAlpha)
	}

	// ResourceFlavors, Topologies, Cohort, ClusterQueues, and LocalQueues cross-reference identically.
	anonRFGPU := origToAnon[fullAnonRawFlavorGPU]
	anonRFTPU := origToAnon[fullAnonRawFlavorTPU]
	anonTopology := origToAnon[fullAnonRawTopology]
	if seenRF[anonRFGPU] == nil || seenRF[anonRFTPU] == nil {
		t.Fatalf("missing anonymized ResourceFlavors in infra.json: seen=%v", seenRF)
	}
	if seenTopologies[anonTopology] == nil || seenTopologies[anonUnrefTopology] == nil {
		t.Fatalf("missing anonymized Topologies (%q, %q) in infra.json: seen=%v", anonTopology, anonUnrefTopology, seenTopologies)
	}
	rfGPUSpec := seenRF[anonRFGPU]["spec"].(map[string]any)
	if rfGPUSpec["topologyName"] != anonTopology {
		t.Errorf("ResourceFlavor topologyName = %v, want %q", rfGPUSpec["topologyName"], anonTopology)
	}
	if rfGPUNodeLbls := rfGPUSpec["nodeLabels"].(map[string]any); rfGPUNodeLbls["cloud.google.com/gke-nodepool"] != anonNodePool {
		t.Errorf("ResourceFlavor nodeLabels[gke-nodepool] = %v, want %q", rfGPUNodeLbls["cloud.google.com/gke-nodepool"], anonNodePool)
	}
	anonCohort := origToAnon[fullAnonRawCohort]
	cohortDoc := seenCohort[anonCohort]
	if cohortDoc == nil {
		t.Fatalf("missing anonymized Cohort %q", anonCohort)
	}
	cohortSpec := cohortDoc["spec"].(map[string]any)
	if cohortSpec["parentName"] != origToAnon[fullAnonRawParentCohort] {
		t.Errorf("Cohort parentName = %v, want %q", cohortSpec["parentName"], origToAnon[fullAnonRawParentCohort])
	}
	anonCQAlpha := origToAnon[fullAnonRawCQAlpha]
	cqAlphaSpec := seenCQ[anonCQAlpha]["spec"].(map[string]any)
	if cqAlphaSpec["cohortName"] != anonCohort {
		t.Errorf("ClusterQueue cohortName = %v, want %q", cqAlphaSpec["cohortName"], anonCohort)
	}
	nsSel := cqAlphaSpec["namespaceSelector"].(map[string]any)
	ml := nsSel["matchLabels"].(map[string]any)
	for _, k := range []string{"kubernetes.io/metadata.name", "name", "app.kubernetes.io/name", "kustomize.toolkit.fluxcd.io/namespace"} {
		if ml[k] != anonNSAlpha {
			t.Errorf("ClusterQueue namespaceSelector matchLabels[%s] = %v, want %q", k, ml[k], anonNSAlpha)
		}
	}
	if ml["team"] != origToAnon[fullAnonRawSensitiveTeam] {
		t.Errorf("ClusterQueue namespaceSelector matchLabels[team] = %v, want %q", ml["team"], origToAnon[fullAnonRawSensitiveTeam])
	}
	exprs := nsSel["matchExpressions"].([]any)
	me0 := exprs[0].(map[string]any)["values"].([]any)
	if me0[0] != anonNSAlpha || me0[1] != anonNSBeta || me0[2] != "default" {
		t.Errorf("ClusterQueue namespaceSelector matchExpressions[0] values = %v", me0)
	}
	me1 := exprs[1].(map[string]any)["values"].([]any)
	if me1[0] != anonNSAlpha || me1[1] != "default" {
		t.Errorf("ClusterQueue namespaceSelector matchExpressions[1] values = %v", me1)
	}
	cqFlavors := (((cqAlphaSpec["resourceGroups"].([]any)[0].(map[string]any))["flavors"].([]any))[0].(map[string]any))["name"]
	if cqFlavors != anonRFGPU {
		t.Errorf("ClusterQueue ResourceGroup flavor = %v, want %q", cqFlavors, anonRFGPU)
	}
	acOnFlavors := (((cqAlphaSpec["admissionChecksStrategy"].(map[string]any))["admissionChecks"].([]any)[0].(map[string]any))["onFlavors"].([]any))[0]
	if acOnFlavors != anonRFGPU {
		t.Errorf("ClusterQueue AdmissionChecksStrategy onFlavors[0] = %v, want %q", acOnFlavors, anonRFGPU)
	}

	anonCQBeta := origToAnon[fullAnonRawCQBeta]
	anonLQAlpha := origToAnon[fullAnonRawLQAlpha]
	anonLQBeta := origToAnon[fullAnonRawLQBeta]
	lqAlphaDoc := seenLQ[anonNSAlpha+"/"+anonLQAlpha]
	if lqAlphaDoc == nil || (lqAlphaDoc["spec"].(map[string]any))["clusterQueue"] != anonCQAlpha {
		t.Errorf("LocalQueue lqAlpha cross-reference mismatch: %+v", lqAlphaDoc)
	}
	anonPostCQ := origToAnon[fullAnonRawPostCQ]
	anonPostNS := origToAnon[fullAnonRawPostNS]
	anonPostLQ := origToAnon[fullAnonRawPostLQ]
	if seenCQ[anonPostCQ] == nil || seenLQ[anonPostNS+"/"+anonPostLQ] == nil {
		t.Errorf("missing post-t0 anonymized CQ/LQ in infra.json: seenCQ=%v seenLQ=%v", seenCQ[anonPostCQ] != nil, seenLQ[anonPostNS+"/"+anonPostLQ] != nil)
	}

	// Pods in infra.json: tenant pods in anonymized namespaces; infra-pods & kube-system preserved; placements anonymized.
	if p := seenPods[origToAnon[fullAnonRawJobSetPod]]; p == nil || p["namespace"] != anonNSAlpha || p["workloadName"] != origToAnon[fullAnonRawJobSetWl] || p["placement"] != anonNode0 {
		t.Errorf("JobSet pod payload mismatch: %+v", p)
	}
	if p := seenPods[origToAnon[fullAnonRawSysInfraPod]]; p == nil || p["namespace"] != "infra-pods" || p["placement"] != anonNode0 {
		t.Errorf("infra-pods pod namespace/placement mismatch: %+v", p)
	}
	if p := seenPods["unmanaged-pods-"+anonNode0]; p == nil || p["namespace"] != "infra-pods" || p["placement"] != anonNode0 || p["aggregatedPodCount"] != float64(1) {
		t.Errorf("kube-system aggregate pod payload mismatch: %+v", p)
	}
	if origToAnon[fullAnonRawKubeSysPod] != "" && seenPods[origToAnon[fullAnonRawKubeSysPod]] != nil {
		t.Errorf("expected kube-system pod NOT to appear per-pod: %+v", seenPods[origToAnon[fullAnonRawKubeSysPod]])
	}

	// Workflows in workflows.json reference anonymized queues, namespaces, selectors, templates, Update & Deleted events.
	wfEvs := readJSONLines[map[string]any](t, rawWf)
	wfByKey := make(map[string]map[string]any)
	var sawJobUpdate, sawJobDeleted, sawPostJobNew bool
	for _, ev := range wfEvs {
		pl := ev["payload"].(map[string]any)
		evType, _ := ev["eventType"].(string)
		wfByKey[evType+"/"+pl["objectKind"].(string)+"/"+pl["name"].(string)] = pl
		if pl["objectKind"] == "Job" && pl["name"] == origToAnon[fullAnonRawJobName] {
			switch evType {
			case string(EventUpdate):
				sawJobUpdate = true
				if pl["namespace"] != anonNSBeta || pl["localQueueName"] != anonLQBeta {
					t.Errorf("Job Update event leaked raw namespace/lq: %+v", pl)
				}
			case string(EventDeleted):
				sawJobDeleted = true
				if pl["namespace"] != anonNSBeta || pl["localQueueName"] != anonLQBeta {
					t.Errorf("Job Deleted event leaked raw namespace/lq: %+v", pl)
				}
			}
		}
		if pl["objectKind"] == "Job" && pl["name"] == origToAnon[fullAnonRawPostJob] && evType == string(EventNew) {
			sawPostJobNew = true
			if pl["namespace"] != anonPostNS || pl["localQueueName"] != anonPostLQ {
				t.Errorf("Post-t0 Job New event mismatch: %+v", pl)
			}
		}
	}
	if !sawJobUpdate || !sawJobDeleted || !sawPostJobNew {
		t.Fatalf("missing workflow lifecycle events: sawJobUpdate=%v sawJobDeleted=%v sawPostJobNew=%v", sawJobUpdate, sawJobDeleted, sawPostJobNew)
	}
	gotJS := wfByKey[string(EventNew)+"/JobSet/"+origToAnon[fullAnonRawJobSetName]]
	if gotJS["namespace"] != anonNSAlpha || gotJS["localQueueName"] != anonLQAlpha || gotJS["name"] != origToAnon[fullAnonRawJobSetName] {
		t.Errorf("JobSet WorkflowPayload mismatch: %+v", gotJS)
	}
	jsRawObj := gotJS["object"].(map[string]any)
	jsMeta := jsRawObj["metadata"].(map[string]any)
	if jsMeta["namespace"] != anonNSAlpha {
		t.Errorf("JobSet object.metadata.namespace = %v, want %q", jsMeta["namespace"], anonNSAlpha)
	}
	if jsLbl := jsMeta["labels"].(map[string]any); jsLbl[KueueQueueLabel] != anonLQAlpha {
		t.Errorf("JobSet queue label = %v, want %q", jsLbl[KueueQueueLabel], anonLQAlpha)
	}
	if jsAnn := jsMeta["annotations"].(map[string]any); jsAnn[KueueQueueLabel] != anonLQAlpha {
		t.Errorf("JobSet queue annotation = %v, want %q", jsAnn[KueueQueueLabel], anonLQAlpha)
	}
	jsSpecMap := jsRawObj["spec"].(map[string]any)
	failRule := (((jsSpecMap["failurePolicy"].(map[string]any))["rules"].([]any))[0]).(map[string]any)
	if failRule["name"] != origToAnon[fullAnonRawFailRule] {
		t.Errorf("JobSet failurePolicy rule name = %v, want %q", failRule["name"], origToAnon[fullAnonRawFailRule])
	}
	rj0 := (jsSpecMap["replicatedJobs"].([]any))[0].(map[string]any)
	if rj0["name"] != origToAnon[fullAnonRawJobSetRJ] {
		t.Errorf("JobSet replicatedJob name = %v, want %q", rj0["name"], origToAnon[fullAnonRawJobSetRJ])
	}
	podTerm := (((((((rj0["template"].(map[string]any))["spec"].(map[string]any))["template"].(map[string]any))["spec"].(map[string]any))["affinity"].(map[string]any))["podAffinity"].(map[string]any))["requiredDuringSchedulingIgnoredDuringExecution"].([]any))[0].(map[string]any)
	termNS := podTerm["namespaces"].([]any)
	if termNS[0] != anonNSAlpha || termNS[1] != "default" {
		t.Errorf("PodAffinityTerm.Namespaces = %v, want [%q, \"default\"]", termNS, anonNSAlpha)
	}
	termNSSel := (podTerm["namespaceSelector"].(map[string]any))["matchLabels"].(map[string]any)
	if termNSSel["kubernetes.io/metadata.name"] != anonNSAlpha {
		t.Errorf("PodAffinityTerm.NamespaceSelector = %v, want %q", termNSSel, anonNSAlpha)
	}
	termLblSel := (podTerm["labelSelector"].(map[string]any))["matchLabels"].(map[string]any)
	if termLblSel[KueueQueueLabel] != anonLQAlpha {
		t.Errorf("PodAffinityTerm.LabelSelector = %v, want %q", termLblSel, anonLQAlpha)
	}

	gotJobNew := wfByKey[string(EventNew)+"/Job/"+origToAnon[fullAnonRawJobName]]
	jobTopMeta := (gotJobNew["object"].(map[string]any))["metadata"].(map[string]any)
	jobTopLbls := jobTopMeta["labels"].(map[string]any)
	jobTopAnns := jobTopMeta["annotations"].(map[string]any)
	if jobTopLbls["kueue.x-k8s.io/cluster-queue-name"] != anonCQBeta ||
		jobTopLbls["kueue.x-k8s.io/local-queue-name"] != anonLQBeta ||
		jobTopAnns["kueue.x-k8s.io/cluster-queue-name"] != anonCQBeta {
		t.Errorf("Job top-level queue labels/annotations mismatch: lbls=%+v anns=%+v", jobTopLbls, jobTopAnns)
	}
	jobTpl := ((gotJobNew["object"].(map[string]any))["spec"].(map[string]any))["template"].(map[string]any)
	jobTplMeta := jobTpl["metadata"].(map[string]any)
	if jobTplMeta["namespace"] != anonNSBeta {
		t.Errorf("Job PodTemplate metadata.namespace = %v, want %q", jobTplMeta["namespace"], anonNSBeta)
	}
	jobTplLbls := jobTplMeta["labels"].(map[string]any)
	if jobTplLbls["dedicated"] != anonNSAlpha {
		t.Errorf("Job PodTemplate labels mismatch: %+v", jobTplLbls)
	}
	jobTplAnns := jobTplMeta["annotations"].(map[string]any)
	if jobTplAnns["k8s.io/pinned-host"] != anonNode0 {
		t.Errorf("Job PodTemplate annotation k8s.io/pinned-host = %v, want %q", jobTplAnns["k8s.io/pinned-host"], anonNode0)
	}
	jobTplSpec := jobTpl["spec"].(map[string]any)
	jobTplNodeSel := jobTplSpec["nodeSelector"].(map[string]any)
	if jobTplNodeSel["kubernetes.io/hostname"] != anonNode0 ||
		jobTplNodeSel["cloud.google.com/gke-nodepool"] != anonNodePool ||
		jobTplNodeSel["dedicated-host"] != anonNode0 {
		t.Errorf("Job PodTemplate nodeSelector mismatch: %+v", jobTplNodeSel)
	}
	jobMatchFields := ((((((jobTplSpec["affinity"].(map[string]any))["nodeAffinity"].(map[string]any))["requiredDuringSchedulingIgnoredDuringExecution"].(map[string]any))["nodeSelectorTerms"].([]any))[0].(map[string]any))["matchFields"].([]any))[0].(map[string]any)
	if vals := jobMatchFields["values"].([]any); len(vals) != 1 || vals[0] != anonNode0 {
		t.Errorf("Job PodTemplate nodeAffinity matchFields = %v, want [%q]", vals, anonNode0)
	}
	jobTplTol := ((jobTplSpec["tolerations"].([]any))[0]).(map[string]any)
	if jobTplTol["value"] != anonNSAlpha {
		t.Errorf("Job PodTemplate toleration dedicated value = %v, want %q", jobTplTol["value"], anonNSAlpha)
	}

	gotDep := wfByKey[string(EventNew)+"/Deployment/"+origToAnon[fullAnonRawDeployName]]
	depObjMap := gotDep["object"].(map[string]any)
	depSel := (((depObjMap["spec"].(map[string]any))["selector"].(map[string]any))["matchLabels"].(map[string]any))
	if depSel[KueueQueueLabel] != anonLQBeta || depSel["app"] != origToAnon[fullAnonRawDeployName] {
		t.Errorf("Deployment selector mismatch: %v", depSel)
	}
	depTplAnn := (((depObjMap["spec"].(map[string]any))["template"].(map[string]any))["metadata"].(map[string]any))["annotations"].(map[string]any)
	if depTplAnn[KueueOptimizerDeploymentNameAnnot] != origToAnon[fullAnonRawDeployName] {
		t.Errorf("Deployment template annotation %s = %v, want %q", KueueOptimizerDeploymentNameAnnot, depTplAnn[KueueOptimizerDeploymentNameAnnot], origToAnon[fullAnonRawDeployName])
	}
	if _, leaked := depTplAnn["kueue-optimizer.gke.io/original-owner-name"]; leaked {
		t.Errorf("Deployment template leaked original-owner-name annotation: %v", depTplAnn)
	}

	// ExecutionTimeEvents reference anonymized namespaces, localQueues, clusterQueues, and flavors.
	execEvs := readJSONLines[ExecutionTimeEvent](t, rawExec)
	var sawJSExec, sawJobFullExec bool
	for _, ev := range execEvs {
		switch ev.Payload.WorkloadName {
		case origToAnon[fullAnonRawJobSetWl]:
			sawJSExec = true
			if ev.Payload.Namespace != anonNSAlpha ||
				ev.Payload.LocalQueueName != anonLQAlpha ||
				ev.Payload.ClusterQueueName != anonCQAlpha ||
				ev.Payload.PodSetAssignments[0].Flavors["nvidia.com/gpu"] != kueuev1beta2.ResourceFlavorReference(anonRFGPU) {
				t.Errorf("JobSet ExecutionTimePayload mismatch: %+v", ev.Payload)
			}
			if !slices.Equal(ev.Payload.UnhealthyNodes, []string{anonNode0}) {
				t.Errorf("JobSet ExecutionTimePayload.UnhealthyNodes = %v, want [%q]", ev.Payload.UnhealthyNodes, anonNode0)
			}
			if ta := ev.Payload.PodSetAssignments[0].TopologyAssignment; ta == nil ||
				len(ta.Slices) == 0 ||
				ta.Slices[0].ValuesPerLevel[0].Universal == nil ||
				*ta.Slices[0].ValuesPerLevel[0].Universal != anonNode0 {
				t.Errorf("JobSet ExecutionTimePayload TopologyAssignment hostname mismatch: %+v", ta)
			}
		case origToAnon[fullAnonRawJobWl]:
			if ev.EventType == ExecutionEventFull {
				sawJobFullExec = true
			}
			if ev.Payload.Namespace != anonNSBeta ||
				ev.Payload.LocalQueueName != anonLQBeta ||
				ev.Payload.ClusterQueueName != anonCQBeta ||
				ev.Payload.PodSetAssignments[0].Flavors["cpu"] != kueuev1beta2.ResourceFlavorReference(anonRFTPU) {
				t.Errorf("Job ExecutionTimePayload mismatch: %+v", ev.Payload)
			}
		}
	}
	if !sawJSExec || !sawJobFullExec {
		t.Fatalf("missing expected ExecutionTimeEvents: sawJSExec=%v sawJobFullExec=%v", sawJSExec, sawJobFullExec)
	}
}

func assertPlainHashNamesPreservesInfra(t *testing.T, salt []byte, cqAlpha *kueuev1beta2.ClusterQueue, lqAlpha *kueuev1beta2.LocalQueue) {
	t.Helper()
	// 4. Plain --hash-names (FullAnonymization=false) MUST leave CQ/LQ/RF/Cohort/NS plaintext.
	plainInfraHasher := NewSensitiveDataHasherWithOptions(HasherOptions{
		Salt:              salt,
		FullAnonymization: false,
	})
	plainCQ := SanitizeClusterQueue(cqAlpha, plainInfraHasher)
	if (plainCQ["metadata"].(map[string]any))["name"] != fullAnonRawCQAlpha {
		t.Errorf("plain --hash-names must NOT hash ClusterQueue name: got %v", plainCQ["metadata"])
	}
	plainLQ := SanitizeLocalQueue(lqAlpha, plainInfraHasher)
	if meta := plainLQ["metadata"].(map[string]any); meta["name"] != fullAnonRawLQAlpha || meta["namespace"] != fullAnonRawNSAlpha {
		t.Errorf("plain --hash-names must NOT hash LocalQueue name/ns: got %v", meta)
	}
}
