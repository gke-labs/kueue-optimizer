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
	"path/filepath"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

const chamberRootUsage = `kueue-optimizer chamber — Chamber PKI & Kustomize staging and lifecycle utility

Usage:
  kueue-optimizer chamber <subcommand> [flags]

Subcommands:
  render            Render chamber Kustomize manifests to stdout
  apply             Apply chamber manifests to the host cluster via Server-Side Apply
  delete            Tear down a chamber namespace (verifies chamber ownership label)
  cleanup           Alias for delete
  local-kubeconfig  Write local chamber kubeconfig from cluster Secret/kwok-pki`

func runChamberCmd(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprintln(stderr, chamberRootUsage)
		return 2
	}
	sub := args[0]
	rest := args[1:]
	switch sub {
	case "-h", "--help", "help":
		if sub == "help" && len(rest) > 0 {
			return runChamberCmd(ctx, append([]string{rest[0], "--help"}, rest[1:]...), stdout, stderr)
		}
		fmt.Fprintln(stdout, chamberRootUsage)
		return 0
	case "render", "apply":
		return runChamberRenderOrApply(ctx, sub, rest, stdout, stderr)
	case "delete", "cleanup":
		return runChamberDelete(ctx, sub, rest, stdout, stderr)
	case "local-kubeconfig":
		return runChamberLocalKubeconfig(ctx, rest, stdout, stderr)
	default:
		fmt.Fprintf(stderr, "ERROR: unknown chamber subcommand %q\n\n%s\n", sub, chamberRootUsage)
		return 2
	}
}

func runChamberRenderOrApply(ctx context.Context, cmd string, args []string, stdout, stderr io.Writer) int {
	defaultPort, err := schema.EnvInt("LOCAL_APISERVER_PORT", schema.DefaultAPIServerPort)
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 2
	}
	ns := schema.EnvStr("NAMESPACE", schema.DefaultChamberNamespace)
	port := defaultPort
	var regPort *int
	regMem := schema.EnvStr("REGISTRY_MEMORY_LIMIT", schema.DefaultRegistryMemoryLimit)
	profile := schema.EnvStr("CHAMBER_RESOURCE_PROFILE", schema.DefaultResourceProfile)
	scrapeInterval := schema.EnvStr("PROMETHEUS_SCRAPE_INTERVAL", schema.DefaultScrapeInterval)
	withSampleQueues := false
	adhocOnly := false
	fairSharing := schema.EnvBool("FAIR_SHARING", true)

	fs := newFlagSet("chamber "+cmd, io.Discard)
	fs.StringVarP(&ns, "namespace", "n", ns, "Target host cluster chamber namespace")
	fs.IntVar(&port, "port", port, "Local apiserver port offset used to derive default registry NodePort")
	addOptIntFlag(fs, &regPort, "registry-port", "", "Explicit Kubernetes NodePort (30000..32767) for kwok-registry")
	fs.StringVar(&regMem, "registry-memory-limit", regMem, "tmpfs sizeLimit and memory limit for kwok-registry")
	addResourceProfileFlag(fs, &profile, "")
	fs.StringVar(&scrapeInterval, "scrape-interval", scrapeInterval, "Prometheus scrape interval (e.g. '10s', '2s')")
	fs.BoolVar(&withSampleQueues, "with-sample-queues", false, "Include overlays/with-sample-queues + root kustomization.yaml")
	fs.BoolVar(&adhocOnly, "adhoc-only", false, "Force ad-hoc PKI generation and skip cluster port checks on render")
	addBoolPairFlag(fs, &fairSharing, "fair-sharing", fairSharing, "Enable Preemption-Based Fair Sharing in Kueue config")

	usage := fmt.Sprintf("Usage:\n  kueue-optimizer chamber %s [flags]", cmd)
	if done, code := parseFlags(fs, args, stdout, stderr, usage); done {
		return code
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "ERROR: unexpected positional arguments: %v\n", fs.Args())
		return 2
	}
	normProfile, err := validateChoice("--resource-profile", profile, schema.ValidResourceProfiles, true)
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 2
	}

	mgr, err := chamber.NewChamberManager(chamber.ChamberOptions{
		ChamberNamespace:    ns,
		APIServerPort:       port,
		RegistryPort:        regPort,
		RegistryMemoryLimit: regMem,
		ResourceProfile:     normProfile,
		ScrapeInterval:      scrapeInterval,
		EnableFairSharing:   &fairSharing,
	})
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}
	defer mgr.Close()

	if cmd == "apply" {
		if _, err := mgr.EnsureNamespaceSafeForApply(ctx, false); err != nil {
			fmt.Fprintf(stderr, "ERROR: %v\n", err)
			return 1
		}
	}

	baseDst, err := mgr.PrepareTmpDeployDir(ctx, chamber.PrepareDeployOptions{
		IncludeOverlays:   withSampleQueues,
		PreferClusterPKI:  !adhocOnly,
		CheckClusterPorts: cmd == "apply" || !adhocOnly,
	})
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}
	targetDir := baseDst
	if withSampleQueues {
		targetDir = filepath.Dir(baseDst)
	}

	if cmd == "render" {
		rendered, err := mgr.RenderKustomizeManifests(ctx, targetDir)
		if err != nil {
			fmt.Fprintf(stderr, "ERROR: %v\n", err)
			return 1
		}
		_, _ = io.WriteString(stdout, rendered)
		return 0
	}

	if _, err := mgr.EnsureNamespaceSafeForApply(ctx, true); err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}
	if err := mgr.ApplyChamberManifests(ctx, targetDir); err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}
	return 0
}

func runChamberDelete(ctx context.Context, cmd string, args []string, stdout, stderr io.Writer) int {
	ns := schema.EnvStr("NAMESPACE", schema.DefaultChamberNamespace)
	fs := newFlagSet("chamber "+cmd, io.Discard)
	fs.StringVarP(&ns, "namespace", "n", ns, "Target host cluster chamber namespace to delete")

	usage := fmt.Sprintf("Usage:\n  kueue-optimizer chamber %s [flags]", cmd)
	if done, code := parseFlags(fs, args, stdout, stderr, usage); done {
		return code
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "ERROR: unexpected positional arguments: %v\n", fs.Args())
		return 2
	}

	mgr, err := chamber.NewChamberManager(chamber.ChamberOptions{ChamberNamespace: ns})
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}
	defer mgr.Close()
	if err := mgr.CleanupChamber(ctx); err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}
	return 0
}

func runChamberLocalKubeconfig(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	defaultPort, err := schema.EnvInt("LOCAL_APISERVER_PORT", schema.DefaultAPIServerPort)
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 2
	}
	ns := schema.EnvStr("NAMESPACE", schema.DefaultChamberNamespace)
	port := defaultPort
	outPath := ""

	fs := newFlagSet("chamber local-kubeconfig", io.Discard)
	fs.StringVarP(&ns, "namespace", "n", ns, "Target host cluster chamber namespace")
	fs.IntVar(&port, "port", port, "Localhost apiserver port rewritten into kubeconfig server URL")
	fs.StringVar(&outPath, "out", "", "Output kubeconfig file path (default: KUBECONFIG_OUT env or <root>/kwok-<ns>.kubeconfig)")

	const usage = "Usage:\n  kueue-optimizer chamber local-kubeconfig [flags]"
	if done, code := parseFlags(fs, args, stdout, stderr, usage); done {
		return code
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "ERROR: unexpected positional arguments: %v\n", fs.Args())
		return 2
	}

	mgr, err := chamber.NewChamberManager(chamber.ChamberOptions{
		ChamberNamespace: ns,
		APIServerPort:    port,
		KubeconfigOut:    outPath,
	})
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}
	defer mgr.Close()

	kcPath, err := mgr.WriteLocalKubeconfig(ctx, true, false)
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}
	fmt.Fprintf(stdout, "Wrote %s (PKI source: cluster, server: https://127.0.0.1:%d)\n", kcPath, port)
	return 0
}
