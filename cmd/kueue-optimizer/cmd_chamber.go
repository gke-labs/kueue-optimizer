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
	return dispatchSubcommand(ctx, "chamber subcommand", chamberRootUsage, args, stdout, stderr, map[string]subcommandHandler{
		"render": func(c context.Context, a []string, o, e io.Writer) int {
			return runChamberRenderOrApply(c, "render", a, o, e)
		},
		"apply": func(c context.Context, a []string, o, e io.Writer) int {
			return runChamberRenderOrApply(c, "apply", a, o, e)
		},
		"delete": func(c context.Context, a []string, o, e io.Writer) int { return runChamberDelete(c, "delete", a, o, e) },
		"cleanup": func(c context.Context, a []string, o, e io.Writer) int {
			return runChamberDelete(c, "cleanup", a, o, e)
		},
		"local-kubeconfig": runChamberLocalKubeconfig,
	})
}

func runChamberRenderOrApply(ctx context.Context, cmd string, args []string, stdout, stderr io.Writer) int {
	scrapeInterval := schema.EnvStr("PROMETHEUS_SCRAPE_INTERVAL", schema.DefaultScrapeInterval)
	withSampleQueues := false
	adhocOnly := false
	fairSharing := schema.EnvBool("FAIR_SHARING", true)
	apiServerProfile := schema.EnvStr("APISERVER_RESOURCE_PROFILE", "")
	etcdProfile := schema.EnvStr("ETCD_RESOURCE_PROFILE", "")
	kueueProfile := schema.EnvStr("KUEUE_RESOURCE_PROFILE", "")
	kueueFeatureGatesRaw := schema.EnvStr("KUEUE_FEATURE_GATES", "")
	strictFeatureGates := schema.EnvBool("STRICT_FEATURE_GATES", false)
	singlePod := schema.EnvBool("CHAMBER_SINGLE_POD", false)
	enablePprof := false

	fs := newFlagSet("chamber " + cmd)
	target, err := bindRegistryTargetFlags(fs, "")
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 2
	}
	fs.StringVar(&scrapeInterval, "scrape-interval", scrapeInterval, "Prometheus scrape interval (e.g. '10s', '2s')")
	fs.StringVar(&apiServerProfile, "apiserver-resource-profile", apiServerProfile, "Override kwok-kube-apiserver sizing: 'small', 'default', 'large', or 'xlarge'")
	fs.StringVar(&etcdProfile, "etcd-resource-profile", etcdProfile, "Override kwok-etcd sizing: 'small', 'default', 'large', or 'xlarge'")
	fs.StringVar(&kueueProfile, "kueue-resource-profile", kueueProfile, "Override kueue-controller-manager sizing: 'small', 'default', 'large', or 'xlarge'")
	fs.StringVar(&kueueFeatureGatesRaw, "kueue-feature-gates", kueueFeatureGatesRaw, "Comma-separated Kueue feature gates (e.g. 'TopologyAwareScheduling=true,AdmissionFairSharing=true')")
	fs.BoolVar(&strictFeatureGates, "strict-feature-gates", strictFeatureGates, "Fail fast on unsupported/deprecated Kueue feature gates instead of stripping")
	fs.BoolVar(&singlePod, "single-pod", singlePod, "Opt-in: render/apply single-pod Deployment/kwok-chamber using Native Sidecars and loopback 127.0.0.1 (or CHAMBER_SINGLE_POD env)")
	fs.BoolVar(&enablePprof, "enable-pprof", false, "Enable Kueue pprofBindAddress (:6060) and expose internal pprof Service port")
	fs.BoolVar(&withSampleQueues, "with-sample-queues", false, "Include overlays/with-sample-queues + root kustomization.yaml")
	fs.BoolVar(&adhocOnly, "adhoc-only", false, "Force ad-hoc PKI generation and skip cluster port checks on render")
	addBoolPairFlag(fs, &fairSharing, "fair-sharing", fairSharing, "Enable Preemption-Based Fair Sharing in Kueue config")

	usage := fmt.Sprintf("Usage:\n  kueue-optimizer chamber %s [flags]", cmd)
	if done, code := parseFlagsStrict(fs, args, stdout, stderr, usage, 0); done {
		return code
	}

	opts, err := target.toChamberOptions(stdout, stderr)
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 2
	}
	opts.ScrapeInterval = scrapeInterval
	opts.EnableFairSharing = &fairSharing
	opts.APIServerResourceProfile = apiServerProfile
	opts.EtcdResourceProfile = etcdProfile
	opts.KueueResourceProfile = kueueProfile
	if kueueFeatureGatesRaw != "" {
		fg, err := chamber.ParseFeatureGatesArg(kueueFeatureGatesRaw)
		if err != nil {
			fmt.Fprintf(stderr, "ERROR: %v\n", err)
			return 2
		}
		opts.KueueFeatureGates = fg
	}
	opts.StrictFeatureGates = strictFeatureGates
	opts.SinglePod = singlePod
	opts.EnablePprof = enablePprof

	mgr, err := chamber.NewChamberManager(opts)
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
	fs := newFlagSet("chamber " + cmd)
	fs.StringVarP(&ns, "namespace", "n", ns, "Target host cluster chamber namespace to delete")

	usage := fmt.Sprintf("Usage:\n  kueue-optimizer chamber %s [flags]", cmd)
	if done, code := parseFlagsStrict(fs, args, stdout, stderr, usage, 0); done {
		return code
	}

	mgr, err := chamber.NewChamberManager(chamber.ChamberOptions{
		ChamberNamespace: ns,
		Out:              stdout,
		ErrOut:           stderr,
	})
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

	fs := newFlagSet("chamber local-kubeconfig")
	fs.StringVarP(&ns, "namespace", "n", ns, "Target host cluster chamber namespace")
	fs.IntVar(&port, "port", port, "Localhost apiserver port rewritten into kubeconfig server URL")
	fs.StringVar(&outPath, "out", "", "Output kubeconfig file path (default: KUBECONFIG_OUT env or <root>/kwok-<ns>.kubeconfig)")

	const usage = "Usage:\n  kueue-optimizer chamber local-kubeconfig [flags]"
	if done, code := parseFlagsStrict(fs, args, stdout, stderr, usage, 0); done {
		return code
	}
	if _, err := validateChamberAPIPortAndPrometheus(port); err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 2
	}

	mgr, err := chamber.NewChamberManager(chamber.ChamberOptions{
		ChamberNamespace: ns,
		APIServerPort:    port,
		KubeconfigOut:    outPath,
		Out:              stdout,
		ErrOut:           stderr,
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
	fmt.Fprintf(stdout, "Wrote %s (PKI source: cluster, server: https://127.0.0.1:%d)\n", kcPath, mgr.APIServerPort)
	return 0
}
