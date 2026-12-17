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
	"io"
	"strings"
	"time"

	"github.com/spf13/pflag"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

const registryRootUsage = `kueue-optimizer registry — Manage per-chamber in-memory OCI container image registry (kwok-registry)

Usage:
  kueue-optimizer registry <subcommand> [flags] [args]

Subcommands:
  status        Show chamber registry pod status, NodePort, RAM (tmpfs) usage, and stored images
  stage         Stage only the chamber namespace + in-memory kwok-registry
  push          Tag and push a local Docker image into the chamber's in-memory registry
  build-kueue   Build Kueue from a source directory and push into the chamber's in-memory registry
  delete        Delete an image manifest from the chamber registry and optionally run GC
  gc            Run registry garbage-collect inside deployment/kwok-registry to reclaim tmpfs RAM
  port-forward  Keep a foreground port-forward open on localhost:<registry-port> -> svc/kwok-registry:5000`

type registryTargetOpts struct {
	namespace           string
	port                int
	registryPort        *int
	registryMemoryLimit string
	resourceProfile     string
}

func bindRegistryTargetFlags(fs *pflag.FlagSet) (*registryTargetOpts, error) {
	defaultPort, err := schema.EnvInt("LOCAL_APISERVER_PORT", schema.DefaultAPIServerPort)
	if err != nil {
		return nil, err
	}
	t := &registryTargetOpts{
		namespace:           schema.EnvStr("NAMESPACE", schema.DefaultChamberNamespace),
		port:                defaultPort,
		registryMemoryLimit: schema.EnvStr("REGISTRY_MEMORY_LIMIT", schema.DefaultRegistryMemoryLimit),
		resourceProfile:     schema.EnvStr("CHAMBER_RESOURCE_PROFILE", schema.DefaultResourceProfile),
	}
	fs.StringVarP(&t.namespace, "namespace", "n", t.namespace,
		fmt.Sprintf("Target chamber namespace in the host cluster (default: %s)", schema.DefaultChamberNamespace))
	fs.IntVar(&t.port, "port", t.port,
		fmt.Sprintf("Chamber apiserver port offset used to derive default registry NodePort (default: %d)", schema.DefaultAPIServerPort))
	addOptIntFlag(fs, &t.registryPort, "registry-port", "",
		"Explicit Kubernetes NodePort (30000..32767) & local port-forward port for chamber registry")
	fs.StringVar(&t.registryMemoryLimit, "registry-memory-limit", t.registryMemoryLimit,
		fmt.Sprintf("RAM limit for tmpfs & container memory (default: %s)", schema.DefaultRegistryMemoryLimit))
	addResourceProfileFlag(fs, &t.resourceProfile,
		"Host-cluster container request profile for staged kwok-registry: 'default' or 'small'")
	return t, nil
}

func (t *registryTargetOpts) newChamberManager() (*chamber.ChamberManager, error) {
	normProfile, err := validateChoice("--resource-profile", t.resourceProfile, schema.ValidResourceProfiles, true)
	if err != nil {
		return nil, err
	}
	return chamber.NewChamberManager(chamber.ChamberOptions{
		ChamberNamespace:    t.namespace,
		APIServerPort:       t.port,
		RegistryPort:        t.registryPort,
		RegistryMemoryLimit: t.registryMemoryLimit,
		ResourceProfile:     normProfile,
	})
}

func runRegistryCmd(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprintln(stderr, registryRootUsage)
		return 2
	}
	sub := args[0]
	rest := args[1:]
	switch sub {
	case "-h", "--help", "help":
		if sub == "help" && len(rest) > 0 {
			return runRegistryCmd(ctx, append([]string{rest[0], "--help"}, rest[1:]...), stdout, stderr)
		}
		fmt.Fprintln(stdout, registryRootUsage)
		return 0
	case "status":
		return runRegistryStatus(ctx, rest, stdout, stderr)
	case "stage":
		return runRegistryStage(ctx, rest, stdout, stderr)
	case "push":
		return runRegistryPush(ctx, rest, stdout, stderr)
	case "build-kueue":
		return runRegistryBuildKueue(ctx, rest, stdout, stderr)
	case "delete":
		return runRegistryDelete(ctx, rest, stdout, stderr)
	case "gc":
		return runRegistryGC(ctx, rest, stdout, stderr)
	case "port-forward":
		return runRegistryPortForward(ctx, rest, stdout, stderr)
	default:
		fmt.Fprintf(stderr, "ERROR: unknown registry subcommand %q\n\n%s\n", sub, registryRootUsage)
		return 2
	}
}

func runRegistryStatus(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("registry status", io.Discard)
	target, err := bindRegistryTargetFlags(fs)
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 2
	}
	asJSON := false
	fs.BoolVar(&asJSON, "json", false, "Emit machine-readable JSON output")

	const usage = "Usage:\n  kueue-optimizer registry status [flags]"
	if done, code := parseFlags(fs, args, stdout, stderr, usage); done {
		return code
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "ERROR: unexpected positional arguments: %v\n", fs.Args())
		return 2
	}

	mgr, err := target.newChamberManager()
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}
	defer mgr.Close()

	if _, err := mgr.ResolveClusterRegistryPort(ctx, true); err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}
	host, err := mgr.EnsureHostClient()
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}
	depCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	dep, depErr := host.GetDeployment(depCtx, mgr.ChamberNamespace, "kwok-registry")
	cancel()
	if depErr != nil || dep == nil {
		msg := fmt.Sprintf("No per-chamber registry found in namespace '%s'.", mgr.ChamberNamespace)
		if asJSON {
			raw, _ := json.MarshalIndent(map[string]any{
				"namespace": mgr.ChamberNamespace,
				"running":   false,
				"message":   msg,
			}, "", "  ")
			fmt.Fprintln(stdout, string(raw))
		} else {
			fmt.Fprintln(stdout, msg)
		}
		return 1
	}

	readyReplicas := int(dep.Status.ReadyReplicas)
	memUsage, _ := mgr.GetChamberRegistryMemoryUsage(ctx)
	images := []chamber.RegistryImageEntry{}
	if readyReplicas > 0 {
		if listed, lErr := mgr.ListChamberRegistryImages(ctx); lErr == nil && listed != nil {
			images = listed
		}
	}

	if asJSON {
		payload := map[string]any{
			"namespace":      mgr.ChamberNamespace,
			"running":        readyReplicas > 0,
			"ready_replicas": readyReplicas,
			"endpoint":       fmt.Sprintf("localhost:%d", mgr.RegistryPort),
			"node_port":      mgr.RegistryPort,
			"memory_usage":   memUsage,
			"images":         images,
		}
		raw, _ := json.MarshalIndent(payload, "", "  ")
		fmt.Fprintln(stdout, string(raw))
		return 0
	}

	statusLabel := "NotReady"
	if readyReplicas > 0 {
		statusLabel = "Ready"
	}
	fmt.Fprintln(stdout, "================================================================================")
	fmt.Fprintln(stdout, "  KUEUE-OPTIMIZER PER-CHAMBER IN-MEMORY IMAGE REGISTRY")
	fmt.Fprintln(stdout, "================================================================================")
	fmt.Fprintf(stdout, "  Chamber Namespace  : %s\n", mgr.ChamberNamespace)
	fmt.Fprintf(stdout, "  Status             : %s (readyReplicas=%d)\n", statusLabel, readyReplicas)
	fmt.Fprintf(stdout, "  Endpoint / NodePort: localhost:%d (NodePort %d -> 5000)\n", mgr.RegistryPort, mgr.RegistryPort)
	if memUsage != nil {
		fmt.Fprintf(stdout,
			"  RAM (tmpfs) Usage  : %.2f MiB / %.2f MiB (%s, avail %.2f MiB on %s)\n",
			memUsage.UsedMiB, memUsage.TotalMiB, memUsage.UsePercent, memUsage.AvailableMiB, memUsage.Mountpoint,
		)
	}
	fmt.Fprintf(stdout, "  Stored Images (%d):\n", len(images))
	if len(images) == 0 {
		fmt.Fprintln(stdout, "    (empty)")
	} else {
		for _, img := range images {
			digStr := ""
			if img.Digest != "" {
				digStr = "  [" + img.Digest + "]"
			}
			fmt.Fprintf(stdout, "    - %s%s\n", img.ImageRef, digStr)
		}
	}
	fmt.Fprintln(stdout, "================================================================================")
	return 0
}

func runRegistryStage(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("registry stage", io.Discard)
	target, err := bindRegistryTargetFlags(fs)
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 2
	}
	const usage = "Usage:\n  kueue-optimizer registry stage [flags]"
	if done, code := parseFlags(fs, args, stdout, stderr, usage); done {
		return code
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "ERROR: unexpected positional arguments: %v\n", fs.Args())
		return 2
	}
	mgr, err := target.newChamberManager()
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}
	defer mgr.Close()

	endpoint, err := mgr.StageRegistryOnly(ctx, 180*time.Second)
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}
	fmt.Fprintf(stdout, "Per-chamber registry ready at %s (namespace '%s')\n", endpoint, mgr.ChamberNamespace)
	return 0
}

func runRegistryPush(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("registry push", io.Discard)
	target, err := bindRegistryTargetFlags(fs)
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 2
	}
	repo := "kueue"
	tag := ""
	setKueue := false
	fs.StringVar(&repo, "repo", "kueue", "Target repository name in chamber registry")
	fs.StringVar(&tag, "tag", "", "Target tag in chamber registry (default: source tag or 'adhoc')")
	fs.BoolVar(&setKueue, "set-kueue", false, "Patch and roll out deployment/kueue-controller-manager with the pushed image")

	const usage = "Usage:\n  kueue-optimizer registry push <source-image> [flags]"
	if done, code := parseFlags(fs, args, stdout, stderr, usage); done {
		return code
	}
	if fs.NArg() != 1 {
		fmt.Fprintf(stderr, "ERROR: registry push requires exactly 1 positional <source-image> argument\n")
		return 2
	}
	sourceImage := fs.Arg(0)

	mgr, err := target.newChamberManager()
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}
	defer mgr.Close()

	ref, digest, err := mgr.PushImageToChamberRegistry(ctx, sourceImage, repo, tag, true)
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}
	fullRef := ref
	if digest != "" {
		fullRef = ref + "@" + digest
	}
	if setKueue {
		if _, err := mgr.UpdateKueueImage(ctx, fullRef, tag, 180*time.Second, false); err != nil {
			fmt.Fprintf(stderr, "ERROR: %v\n", err)
			return 1
		}
	}
	fmt.Fprintf(stdout, "Ready image reference: %s\n", fullRef)
	return 0
}

func runRegistryBuildKueue(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("registry build-kueue", io.Discard)
	target, err := bindRegistryTargetFlags(fs)
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 2
	}
	tag := "adhoc"
	dockerfile := ""
	var buildArgs []string
	setKueue := false
	fs.StringVar(&tag, "tag", "adhoc", "Target tag in chamber registry")
	fs.StringVar(&dockerfile, "dockerfile", "", "Optional path to Dockerfile (defaults to <kueue-dir>/Dockerfile)")
	fs.StringArrayVar(&buildArgs, "build-arg", nil, "Optional Docker --build-arg KEY=VAL (may be repeated)")
	fs.BoolVar(&setKueue, "set-kueue", false, "Patch and roll out deployment/kueue-controller-manager with the built image")

	const usage = "Usage:\n  kueue-optimizer registry build-kueue <kueue-dir> [flags]"
	if done, code := parseFlags(fs, args, stdout, stderr, usage); done {
		return code
	}
	if fs.NArg() != 1 {
		fmt.Fprintf(stderr, "ERROR: registry build-kueue requires exactly 1 positional <kueue-dir> argument\n")
		return 2
	}
	kueueDir := fs.Arg(0)

	mgr, err := target.newChamberManager()
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}
	defer mgr.Close()

	ref, digest, err := mgr.BuildAndPushKueueImage(ctx, kueueDir, tag, dockerfile, buildArgs, true)
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}
	fullRef := ref
	if digest != "" {
		fullRef = ref + "@" + digest
	}
	if setKueue {
		if _, err := mgr.UpdateKueueImage(ctx, fullRef, tag, 180*time.Second, false); err != nil {
			fmt.Fprintf(stderr, "ERROR: %v\n", err)
			return 1
		}
	}
	fmt.Fprintf(stdout, "Ready image reference: %s\n", fullRef)
	return 0
}

func runRegistryDelete(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("registry delete", io.Discard)
	target, err := bindRegistryTargetFlags(fs)
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 2
	}
	runGC := true
	addBoolPairFlag(fs, &runGC, "gc", true, "Run registry garbage-collect after manifest deletion (default: true)")

	const usage = "Usage:\n  kueue-optimizer registry delete <image-ref> [flags]"
	if done, code := parseFlags(fs, args, stdout, stderr, usage); done {
		return code
	}
	if fs.NArg() != 1 {
		fmt.Fprintf(stderr, "ERROR: registry delete requires exactly 1 positional <image-ref> argument\n")
		return 2
	}
	imageRef := fs.Arg(0)

	mgr, err := target.newChamberManager()
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}
	defer mgr.Close()

	_, repoPath, _, err := schema.ParseImageRef(imageRef)
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}
	repo := strings.Trim(repoPath, "/")
	if repo == "" {
		fmt.Fprintf(stderr, "ERROR: could not parse repository from %q; expected '<repo>:<tag>'\n", imageRef)
		return 1
	}

	digest, err := mgr.DeleteChamberRegistryImage(ctx, imageRef, false)
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}
	fmt.Fprintf(stdout, "==> Deleted manifest %s@%s from chamber '%s'.\n", repo, digest, mgr.ChamberNamespace)
	if runGC {
		out, gcErr := mgr.GarbageCollectChamberRegistry(ctx, true)
		if gcErr != nil {
			fmt.Fprintf(stderr, "ERROR: %v\n", gcErr)
			return 1
		}
		if trimmed := strings.TrimSpace(out); trimmed != "" {
			fmt.Fprintln(stdout, trimmed)
		}
	}
	return 0
}

func runRegistryGC(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("registry gc", io.Discard)
	target, err := bindRegistryTargetFlags(fs)
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 2
	}
	const usage = "Usage:\n  kueue-optimizer registry gc [flags]"
	if done, code := parseFlags(fs, args, stdout, stderr, usage); done {
		return code
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "ERROR: unexpected positional arguments: %v\n", fs.Args())
		return 2
	}
	mgr, err := target.newChamberManager()
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}
	defer mgr.Close()

	out, err := mgr.GarbageCollectChamberRegistry(ctx, true)
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}
	if trimmed := strings.TrimSpace(out); trimmed != "" {
		fmt.Fprintln(stdout, trimmed)
	}
	return 0
}

func runRegistryPortForward(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("registry port-forward", io.Discard)
	target, err := bindRegistryTargetFlags(fs)
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 2
	}
	const usage = "Usage:\n  kueue-optimizer registry port-forward [flags]"
	if done, code := parseFlags(fs, args, stdout, stderr, usage); done {
		return code
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "ERROR: unexpected positional arguments: %v\n", fs.Args())
		return 2
	}
	mgr, err := target.newChamberManager()
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}
	defer mgr.Close()

	if _, err := mgr.ResolveClusterRegistryPort(ctx, true); err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}
	host, err := mgr.EnsureHostClient()
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}
	fmt.Fprintf(stdout,
		"==> Port-forwarding per-chamber registry in '%s' on http://localhost:%d -> svc/kwok-registry:5000 (Ctrl-C to stop)...\n",
		mgr.ChamberNamespace, mgr.RegistryPort,
	)
	pf, err := host.PortForwardService(ctx, mgr.ChamberNamespace, "kwok-registry", mgr.RegistryPort, 5000)
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}
	defer pf.Close()

	select {
	case <-ctx.Done():
		return 0
	case <-pf.Done():
		if pfErr := pf.Err(); pfErr != nil {
			fmt.Fprintf(stderr, "ERROR: %v\n", pfErr)
			return 1
		}
		return 0
	}
}
