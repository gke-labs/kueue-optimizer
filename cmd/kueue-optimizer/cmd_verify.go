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
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

const verifyRootUsage = `kueue-optimizer verify — Offline manifest and E2E verification checks

Usage:
  kueue-optimizer verify <check> [flags]

Checks:
  kustomize          Render chamber build & build-base offline and validate >= 20 K8s YAML docs
  scraper-manifests  Render scraper Kustomize overlays & copy-pod.yaml offline and assert required resources
  self-test          Verify any of the 131 self-test scenarios (st01-st101, mk01-mk30) from --metrics-json-out
  self-test-pair     Verify a controlled A/B self-test pair (e.g. st06:st07, st11:st12, mk16:mk17)
  e2e-st02           Verify st02 saturation & plain scraper E2E run artifacts
  e2e-st96           Verify st96 Cohort reclaim & full-anonymization E2E run artifacts
  e2e-ext-st96       Verify mock AdmissionCheck extension E2E run artifacts
  e2e-mk01           Verify mk01 MultiKueue 1+2 federation E2E metrics report`

var verifySubcommands = map[string]subcommandHandler{
	"kustomize":         runVerifyKustomize,
	"scraper-manifests": runVerifyScraperManifests,
	"self-test":         runVerifySelfTest,
	"self-test-pair":    runVerifySelfTestPair,
	"e2e-st02":          runVerifyE2EST02,
	"e2e-st96":          runVerifyE2EST96,
	"e2e-ext-st96":      runVerifyE2EExtST96,
	"e2e-mk01":          runVerifyE2EMK01,
}

func runVerifyCmd(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	return dispatchSubcommand(ctx, "verify check", verifyRootUsage, args, stdout, stderr, verifySubcommands)
}

func runVerifyKustomize(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	deployDir := ""

	fs := newFlagSet("verify kustomize")
	fs.StringVar(&deployDir, "deploy-dir", "", "Path to chamber deploy directory (default: auto-detected deploy/)")

	const usage = "Usage:\n  kueue-optimizer verify kustomize [--deploy-dir <dir>]"
	if done, code := parseFlagsStrict(fs, args, stdout, stderr, usage, 0); done {
		return code
	}

	if strings.TrimSpace(deployDir) == "" {
		resolved, _, err := chamber.ResolveDeployDirE()
		if err != nil {
			fmt.Fprintf(stderr, "ERROR: %v\n", err)
			return 1
		}
		deployDir = resolved
	}

	absDeploy, err := filepath.Abs(deployDir)
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: resolve deploy dir %q: %v\n", deployDir, err)
		return 1
	}

	targets := []struct {
		name             string
		withSampleQueues bool
		singlePod        bool
		minDocs          int
	}{
		{name: "build", withSampleQueues: true, singlePod: false, minDocs: 20},
		{name: "build-base", withSampleQueues: false, singlePod: false, minDocs: 20},
		{name: "build-single-pod", withSampleQueues: false, singlePod: true, minDocs: 15},
	}

	for _, tgt := range targets {
		if err := verifySingleKustomizeTarget(ctx, absDeploy, tgt.name, tgt.withSampleQueues, tgt.singlePod, tgt.minDocs, stdout); err != nil {
			fmt.Fprintf(stderr, "ERROR: %v\n", err)
			return 1
		}
	}
	return 0
}

func verifySingleKustomizeTarget(ctx context.Context, absDeploy, targetName string, withSampleQueues, singlePod bool, minDocs int, stdout io.Writer) error {
	mgr, err := chamber.NewChamberManager(chamber.ChamberOptions{
		DeployDir: absDeploy,
		RootDir:   filepath.Dir(absDeploy),
		SinglePod: singlePod,
	})
	if err != nil {
		return fmt.Errorf("%s: initialize ChamberManager: %w", targetName, err)
	}
	defer mgr.Close()

	baseDst, err := mgr.PrepareTmpDeployDir(ctx, chamber.PrepareDeployOptions{
		IncludeOverlays:   withSampleQueues,
		PreferClusterPKI:  false,
		CheckClusterPorts: false,
	})
	if err != nil {
		return fmt.Errorf("%s: prepare deploy dir: %w", targetName, err)
	}
	renderDir := baseDst
	if withSampleQueues {
		renderDir = filepath.Dir(baseDst)
	}
	raw, err := mgr.RenderKustomizeManifests(ctx, renderDir)
	if err != nil {
		return fmt.Errorf("%s: render kustomize: %w", targetName, err)
	}
	if strings.Contains(raw, "Note:") {
		return fmt.Errorf("unexpected non-YAML Note: line on stdout of %s", targetName)
	}
	docs, err := schema.ParseYAMLUnstructured(raw)
	if err != nil {
		return fmt.Errorf("%s: parse rendered YAML: %w", targetName, err)
	}
	if len(docs) < minDocs {
		return fmt.Errorf("expected >= %d rendered YAML docs from %s, got %d", minDocs, targetName, len(docs))
	}
	for i, doc := range docs {
		if doc == nil || strings.TrimSpace(doc.GetAPIVersion()) == "" || strings.TrimSpace(doc.GetKind()) == "" {
			return fmt.Errorf("malformed manifest document #%d in %s: missing apiVersion or kind", i+1, targetName)
		}
	}
	fmt.Fprintf(stdout, "OK: %s rendered %d valid YAML documents.\n", targetName, len(docs))
	return nil
}

func runVerifyScraperManifests(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	scraperDeployDir := ""

	fs := newFlagSet("verify scraper-manifests")
	fs.StringVar(&scraperDeployDir, "scraper-deploy-dir", "",
		"Path to scraper deploy directory (default: auto-detected scraper/deploy)")

	const usage = "Usage:\n  kueue-optimizer verify scraper-manifests [--scraper-deploy-dir <dir>]"
	if done, code := parseFlagsStrict(fs, args, stdout, stderr, usage, 0); done {
		return code
	}

	if strings.TrimSpace(scraperDeployDir) == "" {
		_, repoRoot, err := chamber.ResolveDeployDirE()
		if err != nil {
			fmt.Fprintf(stderr, "ERROR: %v\n", err)
			return 1
		}
		scraperDeployDir = filepath.Join(repoRoot, "scraper", "deploy")
	}

	absScraperDeploy, err := filepath.Abs(scraperDeployDir)
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: resolve scraper deploy dir %q: %v\n", scraperDeployDir, err)
		return 1
	}

	relTargets := []string{
		"",
		filepath.Join("overlays", "job"),
		filepath.Join("overlays", "deployment"),
		filepath.Join("overlays", "full-anonymization"),
	}

	requiredObjects := []struct {
		key  k8sObjKey
		desc string
	}{
		{
			key:  k8sObjKey{kind: "Role", namespace: "kueue-system", name: "kueue-cluster-scraper-config"},
			desc: "kueue-system Role 'kueue-cluster-scraper-config' missing or re-namespaced",
		},
		{
			key:  k8sObjKey{kind: "RoleBinding", namespace: "kueue-system", name: "kueue-cluster-scraper-config"},
			desc: "kueue-system RoleBinding 'kueue-cluster-scraper-config' missing or re-namespaced",
		},
		{
			key:  k8sObjKey{kind: "PersistentVolumeClaim", namespace: "kueue-scraper", name: "kueue-scraper-data"},
			desc: "PVC 'kueue-scraper/kueue-scraper-data' missing",
		},
	}

	for _, rel := range relTargets {
		targetDir := absScraperDeploy
		disp := "scraper/deploy"
		if rel != "" {
			targetDir = filepath.Join(absScraperDeploy, rel)
			disp = "scraper/deploy/" + filepath.ToSlash(rel)
		}
		raw, err := k8sclient.RenderKustomize(ctx, targetDir)
		if err != nil {
			fmt.Fprintf(stderr, "ERROR: render %s: %v\n", disp, err)
			return 1
		}
		docs, err := schema.ParseYAMLUnstructured(raw)
		if err != nil {
			fmt.Fprintf(stderr, "ERROR: parse rendered YAML for %s: %v\n", disp, err)
			return 1
		}
		if len(docs) < 7 {
			fmt.Fprintf(stderr, "ERROR: expected >= 7 docs in %s, got %d\n", disp, len(docs))
			return 1
		}
		seen := make(map[k8sObjKey]bool, len(docs))
		for _, doc := range docs {
			if key, kErr := extractObjKey(doc); kErr == nil {
				seen[key] = true
			}
		}
		for _, req := range requiredObjects {
			if !seen[req.key] {
				fmt.Fprintf(stderr, "ERROR: %s in %s\n", req.desc, disp)
				return 1
			}
		}
		fmt.Fprintf(stdout, "OK: %s rendered %d valid YAML documents.\n", disp, len(docs))
	}

	copyPodPath := filepath.Join(absScraperDeploy, "copy-pod.yaml")
	rawCopyPod, err := os.ReadFile(copyPodPath)
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: read %s: %v\n", copyPodPath, err)
		return 1
	}
	cpDocs, err := schema.ParseYAMLUnstructured(string(rawCopyPod))
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: parse %s: %v\n", copyPodPath, err)
		return 1
	}
	if len(cpDocs) != 1 || cpDocs[0] == nil || cpDocs[0].GetKind() != "Pod" {
		fmt.Fprintf(stderr, "ERROR: expected %s to contain exactly 1 Pod document, got %d\n", copyPodPath, len(cpDocs))
		return 1
	}
	fmt.Fprintln(stdout, "OK: scraper/deploy/copy-pod.yaml validated.")
	return 0
}
