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

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
)

const upstreamManifestsRootUsage = `kueue-optimizer upstream-manifests — Upstream KWOK/Kueue/JobSet manifest transforms & Kustomize patching

Usage:
  kueue-optimizer upstream-manifests <subcommand> [flags]

Subcommands:
  set-namespace          Update namespace and optional Prometheus scrape interval across Kustomize manifests
  patch-kwok-config      Patch KWOK controller parallelism options in place
  render-kwok-nodes      Render 0..256 simulated KWOK Node YAML manifests
  update-kwok-heartbeat  Replace Stage/node-heartbeat-with-lease in kwok-stages.yaml from upstream YAML
  transform-kueue        Split and transform upstream Kueue kustomize config/default output
  transform-jobset       Split and transform upstream JobSet kustomize config/default output`

var upstreamManifestsSubcommands = map[string]subcommandHandler{
	"set-namespace":         runUpstreamSetNamespace,
	"patch-kwok-config":     runUpstreamPatchKWOKConfig,
	"render-kwok-nodes":     runUpstreamRenderKWOKNodes,
	"update-kwok-heartbeat": runUpstreamUpdateKWOKHeartbeat,
	"transform-kueue":       runUpstreamTransformKueue,
	"transform-jobset":      runUpstreamTransformJobSet,
}

func runUpstreamManifestsCmd(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	return dispatchSubcommand(ctx, "upstream-manifests subcommand", upstreamManifestsRootUsage, args, stdout, stderr, upstreamManifestsSubcommands)
}

func runUpstreamSetNamespace(_ context.Context, args []string, stdout, stderr io.Writer) int {
	deployDir, namespace, scrapeInterval := "", "", ""
	fs := newFlagSet("upstream-manifests set-namespace", io.Discard)
	fs.StringVar(&deployDir, "deploy-dir", "", "Path to deploy directory containing base/ and overlays/ (required)")
	fs.StringVar(&namespace, "namespace", "", "Target RFC 1123 DNS-label namespace (required)")
	fs.StringVar(&scrapeInterval, "scrape-interval", "", "Optional Prometheus scrape interval override")

	const usage = "Usage:\n  kueue-optimizer upstream-manifests set-namespace --deploy-dir <path> --namespace <ns> [--scrape-interval <dur>]"
	if done, code := parseFlagsStrict(fs, args, stdout, stderr, usage, 0, "deploy-dir", "namespace"); done {
		return code
	}
	if err := chamber.SetNamespace(deployDir, namespace, scrapeInterval); err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}
	return 0
}

func runUpstreamPatchKWOKConfig(_ context.Context, args []string, stdout, stderr io.Writer) int {
	configPath := ""
	fs := newFlagSet("upstream-manifests patch-kwok-config", io.Discard)
	fs.StringVar(&configPath, "config-path", "", "Path to kwok.yaml config file (required)")

	const usage = "Usage:\n  kueue-optimizer upstream-manifests patch-kwok-config --config-path <path>"
	if done, code := parseFlagsStrict(fs, args, stdout, stderr, usage, 0, "config-path"); done {
		return code
	}
	if err := chamber.PatchKWOKConfig(configPath); err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}
	return 0
}

func runUpstreamRenderKWOKNodes(_ context.Context, args []string, stdout, stderr io.Writer) int {
	nodeCount, nodeCPU, nodeMemGB := 0, 0, 0
	outPath := ""

	fs := newFlagSet("upstream-manifests render-kwok-nodes", io.Discard)
	fs.IntVar(&nodeCount, "node-count", 0, "Number of simulated KWOK nodes (0..256, required)")
	fs.IntVar(&nodeCPU, "node-cpu", 0, "CPUs per KWOK node (> 0, required)")
	fs.IntVar(&nodeMemGB, "node-memory-gb", 0, "Memory in GiB per KWOK node (> 0, required)")
	fs.StringVar(&outPath, "out", "", "Optional output file path (defaults to stdout)")

	const usage = "Usage:\n  kueue-optimizer upstream-manifests render-kwok-nodes --node-count <n> --node-cpu <n> --node-memory-gb <n> [--out <path>]"
	if done, code := parseFlagsStrict(fs, args, stdout, stderr, usage, 0,
		"node-count", "node-cpu", "node-memory-gb"); done {
		return code
	}
	rendered, err := chamber.RenderKWOKNodes(nodeCount, nodeCPU, nodeMemGB)
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}
	if outPath != "" {
		if err := os.WriteFile(outPath, []byte(rendered), 0o644); err != nil {
			fmt.Fprintf(stderr, "ERROR: write %q: %v\n", outPath, err)
			return 1
		}
		return 0
	}
	_, _ = io.WriteString(stdout, rendered)
	return 0
}

func runUpstreamUpdateKWOKHeartbeat(_ context.Context, args []string, stdout, stderr io.Writer) int {
	stagesPath, heartbeatPath := "", ""
	fs := newFlagSet("upstream-manifests update-kwok-heartbeat", io.Discard)
	fs.StringVar(&stagesPath, "stages-path", "", "Path to kwok-stages.yaml to update in place (required)")
	fs.StringVar(&heartbeatPath, "heartbeat-path", "", "Path to upstream heartbeat-with-lease YAML (defaults to stdin; '-' = stdin)")

	const usage = "Usage:\n  kueue-optimizer upstream-manifests update-kwok-heartbeat --stages-path <path> [--heartbeat-path <path>]"
	if done, code := parseFlagsStrict(fs, args, stdout, stderr, usage, 0, "stages-path"); done {
		return code
	}

	var rawHB []byte
	var err error
	if heartbeatPath == "" || heartbeatPath == "-" {
		rawHB, err = io.ReadAll(os.Stdin)
	} else {
		rawHB, err = os.ReadFile(heartbeatPath)
	}
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: read upstream heartbeat YAML: %v\n", err)
		return 1
	}
	if err := chamber.UpdateKWOKHeartbeat(stagesPath, string(rawHB)); err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}
	return 0
}

func runUpstreamTransformKueue(_ context.Context, args []string, stdout, stderr io.Writer) int {
	var opts chamber.TransformKueueOptions
	fs := newFlagSet("upstream-manifests transform-kueue", io.Discard)
	req := bindTransformManifestFlags(
		fs,
		&opts.RawManifestPath, &opts.CABundle, &opts.ExternalName,
		&opts.OutConfigPath, &opts.OutCRDsPath, &opts.OutBootstrapPath,
		"Kueue",
		"Output path for controller_manager_config.yaml (required)",
		"Output path for non-workload CRDs YAML (required)",
		"Output path for kueue-bootstrap.yaml (required)",
	)
	fs.StringVar(&opts.OutWorkloadsCRDPath, "out-workloads-crd", "", "Output path for workloads CRD JSON (required)")
	req = append(req, "out-workloads-crd")

	const usage = "Usage:\n  kueue-optimizer upstream-manifests transform-kueue --raw-manifest <p> --ca-bundle <s> --external-name <s> --out-config <p> --out-crds <p> --out-workloads-crd <p> --out-bootstrap <p>"
	if done, code := parseFlagsStrict(fs, args, stdout, stderr, usage, 0, req...); done {
		return code
	}
	if err := chamber.TransformKueue(opts); err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}
	return 0
}

func runUpstreamTransformJobSet(_ context.Context, args []string, stdout, stderr io.Writer) int {
	var opts chamber.TransformJobSetOptions
	fs := newFlagSet("upstream-manifests transform-jobset", io.Discard)
	req := bindTransformManifestFlags(
		fs,
		&opts.RawManifestPath, &opts.CABundle, &opts.ExternalName,
		&opts.OutConfigPath, &opts.OutCRDsPath, &opts.OutBootstrapPath,
		"JobSet",
		"Output path for jobset_controller_manager_config.yaml (required)",
		"Output path for JobSet CRDs JSON (required)",
		"Output path for jobset-bootstrap.yaml (required)",
	)

	const usage = "Usage:\n  kueue-optimizer upstream-manifests transform-jobset --raw-manifest <p> --ca-bundle <s> --external-name <s> --out-config <p> --out-crds <p> --out-bootstrap <p>"
	if done, code := parseFlagsStrict(fs, args, stdout, stderr, usage, 0, req...); done {
		return code
	}
	if err := chamber.TransformJobSet(opts); err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}
	return 0
}
