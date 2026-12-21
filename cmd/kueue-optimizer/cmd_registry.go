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
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/pflag"
	apierrors "k8s.io/apimachinery/pkg/api/errors"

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

var registrySubcommands = map[string]subcommandHandler{
	"status":       runRegistryStatus,
	"stage":        runRegistryStage,
	"push":         runRegistryPush,
	"build-kueue":  runRegistryBuildKueue,
	"delete":       runRegistryDelete,
	"gc":           runRegistryGC,
	"port-forward": runRegistryPortForward,
}

func runRegistryCmd(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	return dispatchSubcommand(ctx, "registry subcommand", registryRootUsage, args, stdout, stderr, registrySubcommands)
}

type registryJSONError struct {
	Error     string `json:"error"`
	Namespace string `json:"namespace"`
	Running   bool   `json:"running"`
}

type registryJSONNotFound struct {
	Message   string `json:"message"`
	Namespace string `json:"namespace"`
	Running   bool   `json:"running"`
}

type registryMemoryUsageJSON struct {
	usage *chamber.RegistryMemoryUsage
}

func (m registryMemoryUsageJSON) MarshalJSON() ([]byte, error) {
	if m.usage == nil {
		return []byte("{}"), nil
	}
	return json.Marshal(m.usage)
}

type registryJSONStatus struct {
	Endpoint         string                       `json:"endpoint"`
	Error            *string                      `json:"error,omitempty"`
	Images           []chamber.RegistryImageEntry `json:"images"`
	MemoryUsage      registryMemoryUsageJSON      `json:"memory_usage"`
	MemoryUsageError *string                      `json:"memory_usage_error,omitempty"`
	Namespace        string                       `json:"namespace"`
	NodePort         int                          `json:"node_port"`
	ReadyReplicas    int                          `json:"ready_replicas"`
	Running          bool                         `json:"running"`
}

func writeRegistryJSONError(stdout io.Writer, namespace, errMsg string) {
	raw, _ := json.MarshalIndent(registryJSONError{
		Error:     errMsg,
		Namespace: namespace,
		Running:   false,
	}, "", "  ")
	fmt.Fprintln(stdout, string(raw))
}

// scanRegistryJSONHint scans raw registry-status args before "--" so --json and an
// optional --namespace/-n are still honored if flag binding or parsing fails early.
func scanRegistryJSONHint(args []string) (bool, string) {
	wantJSON := false
	nsHint := ""
	for i := 0; i < len(args); i++ {
		tok := args[i]
		if tok == "--" {
			break
		}
		switch tok {
		case "-n", "--namespace":
			if i+1 < len(args) {
				nsHint = args[i+1]
				i++
			}
			continue
		case "--port", "--registry-port", "--registry-memory-limit", "--resource-profile":
			if i+1 < len(args) {
				i++
			}
			continue
		case "--json":
			wantJSON = true
			continue
		}
		if name, val, ok := strings.Cut(tok, "="); ok {
			switch name {
			case "-n", "--namespace":
				nsHint = val
			case "--json":
				if b, err := strconv.ParseBool(strings.TrimSpace(val)); err == nil {
					wantJSON = b
				}
			}
		} else if strings.HasPrefix(tok, "-n") && len(tok) > 2 {
			nsHint = tok[2:]
		}
	}
	return wantJSON, nsHint
}

func withRegistryManager(
	name string,
	usage string,
	posArgDesc string,
	jsonFlag *bool,
	args []string,
	stdout, stderr io.Writer,
	bindExtra func(fs *cliFlagSet),
	fn func(mgr *chamber.ChamberManager, posArg string) int,
) int {
	wantJSON, nsHint := false, ""
	if jsonFlag != nil {
		wantJSON, nsHint = scanRegistryJSONHint(args)
	}
	parsed := false
	isJSON := func() bool {
		if jsonFlag == nil {
			return false
		}
		if parsed {
			return *jsonFlag
		}
		return wantJSON
	}

	fs := newFlagSet(name)
	var target *registryTargetOpts
	fail := func(code int, msg string) int {
		if isJSON() {
			ns := ""
			switch {
			case target != nil && fs.Changed("namespace"):
				ns = target.namespace
			case nsHint != "":
				ns = nsHint
			case target != nil:
				ns = target.namespace
			default:
				ns = schema.EnvStr("NAMESPACE", schema.DefaultChamberNamespace)
			}
			if strings.TrimSpace(ns) == "" {
				ns = schema.DefaultChamberNamespace
			}
			writeRegistryJSONError(stdout, ns, msg)
		} else {
			fmt.Fprintf(stderr, "ERROR: %s\n", msg)
		}
		return code
	}

	var err error
	target, err = bindRegistryTargetFlags(fs, "Host-cluster container request profile for staged kwok-registry: 'default' or 'small'")
	if err != nil {
		return fail(2, err.Error())
	}
	if bindExtra != nil {
		bindExtra(fs)
	}

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			printFlagUsage(stdout, usage, fs.FlagSet)
			return 0
		}
		return fail(2, err.Error())
	}
	parsed = true

	var posArg string
	if posArgDesc == "" {
		if fs.NArg() > 0 {
			return fail(2, fmt.Sprintf("unexpected positional arguments: %v", fs.Args()))
		}
	} else {
		if fs.NArg() != 1 {
			return fail(2, fmt.Sprintf("%s requires exactly 1 positional %s argument", name, posArgDesc))
		}
		posArg = fs.Arg(0)
	}

	mgrOut, mgrErrOut := stdout, stderr
	if isJSON() {
		mgrOut = io.Discard
	}
	opts, err := target.toChamberOptions(mgrOut, mgrErrOut)
	if err != nil {
		return fail(2, err.Error())
	}
	mgr, err := chamber.NewChamberManager(opts)
	if err != nil {
		return fail(1, err.Error())
	}
	defer mgr.Close()

	return fn(mgr, posArg)
}

func finalizeRegistryImagePush(
	ctx context.Context,
	mgr *chamber.ChamberManager,
	ref, digest, tag string,
	setKueue bool,
	stdout, stderr io.Writer,
) int {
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

func runRegistryGCAndPrint(ctx context.Context, mgr *chamber.ChamberManager, stdout, stderr io.Writer) int {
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

func runRegistryStatus(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	asJSON := false
	const usage = "Usage:\n  kueue-optimizer registry status [flags]"
	return withRegistryManager("registry status", usage, "", &asJSON, args, stdout, stderr,
		func(fs *cliFlagSet) {
			fs.BoolVar(&asJSON, "json", false, "Emit machine-readable JSON output")
		},
		func(mgr *chamber.ChamberManager, _ string) int {
			return runRegistryStatusWithManager(ctx, mgr, asJSON, stdout, stderr)
		},
	)
}

func runRegistryStatusWithManager(ctx context.Context, mgr *chamber.ChamberManager, asJSON bool, stdout, stderr io.Writer) int {
	emitErr := func(errMsg string) int {
		if asJSON {
			writeRegistryJSONError(stdout, mgr.ChamberNamespace, errMsg)
		} else {
			fmt.Fprintf(stderr, "ERROR: %s\n", errMsg)
		}
		return 1
	}

	host, err := mgr.EnsureHostClient()
	if err != nil {
		return emitErr(err.Error())
	}
	depCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	dep, depErr := host.GetDeployment(depCtx, mgr.ChamberNamespace, "kwok-registry")
	cancel()
	if depErr != nil {
		if !apierrors.IsNotFound(depErr) {
			return emitErr(fmt.Sprintf("failed to query kwok-registry deployment in namespace '%s': %v", mgr.ChamberNamespace, depErr))
		}
		spCtx, spCancel := context.WithTimeout(ctx, 15*time.Second)
		spDep, spErr := host.GetDeployment(spCtx, mgr.ChamberNamespace, schema.SinglePodChamberDeploymentName)
		spCancel()
		if spErr == nil {
			dep = spDep
		} else {
			dep = nil
		}
	}
	if dep == nil {
		msg := fmt.Sprintf("No per-chamber registry found in namespace '%s'.", mgr.ChamberNamespace)
		if asJSON {
			raw, _ := json.MarshalIndent(registryJSONNotFound{
				Message:   msg,
				Namespace: mgr.ChamberNamespace,
				Running:   false,
			}, "", "  ")
			fmt.Fprintln(stdout, string(raw))
		} else {
			fmt.Fprintln(stdout, msg)
		}
		return 1
	}

	_ = mgr.AdoptExistingRegistryNodePort(ctx)
	readyReplicas := int(dep.Status.ReadyReplicas)
	var (
		memUsage *chamber.RegistryMemoryUsage
		memErr   error
		listErr  error
	)
	images := []chamber.RegistryImageEntry{}
	if readyReplicas > 0 {
		memUsage, memErr = mgr.GetChamberRegistryMemoryUsage(ctx)
		listed, lErr := mgr.ListChamberRegistryImages(ctx)
		if lErr != nil {
			listErr = lErr
		} else if listed != nil {
			images = listed
		}
	}
	regPort := mgr.EffectiveRegistryPort()

	if asJSON {
		payload := registryJSONStatus{
			Endpoint:      fmt.Sprintf("localhost:%d", regPort),
			Images:        images,
			MemoryUsage:   registryMemoryUsageJSON{usage: memUsage},
			Namespace:     mgr.ChamberNamespace,
			NodePort:      regPort,
			ReadyReplicas: readyReplicas,
			Running:       readyReplicas > 0,
		}
		if readyReplicas > 0 && memErr != nil {
			msg := memErr.Error()
			payload.MemoryUsageError = &msg
		}
		if listErr != nil {
			msg := fmt.Sprintf("failed to list chamber registry images: %v", listErr)
			payload.Error = &msg
		}
		raw, _ := json.MarshalIndent(payload, "", "  ")
		fmt.Fprintln(stdout, string(raw))
		if listErr != nil {
			return 1
		}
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
	fmt.Fprintf(stdout, "  Endpoint / NodePort: localhost:%d (NodePort %d -> 5000)\n", regPort, regPort)
	if memUsage != nil {
		fmt.Fprintf(stdout,
			"  RAM (tmpfs) Usage  : %.2f MiB / %.2f MiB (%s, avail %.2f MiB on %s)\n",
			memUsage.UsedMiB, memUsage.TotalMiB, memUsage.UsePercent, memUsage.AvailableMiB, memUsage.Mountpoint,
		)
	} else if readyReplicas > 0 && memErr != nil {
		fmt.Fprintf(stdout, "  RAM (tmpfs) Usage  : unavailable (%v)\n", memErr)
	}
	if listErr != nil {
		fmt.Fprintf(stdout, "  Stored Images      : unavailable (%v)\n", listErr)
		fmt.Fprintln(stdout, "================================================================================")
		fmt.Fprintf(stderr, "ERROR: failed to list chamber registry images: %v\n", listErr)
		return 1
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
	const usage = "Usage:\n  kueue-optimizer registry stage [flags]"
	return withRegistryManager("registry stage", usage, "", nil, args, stdout, stderr, nil,
		func(mgr *chamber.ChamberManager, _ string) int {
			endpoint, err := mgr.StageRegistryOnly(ctx, 180*time.Second)
			if err != nil {
				fmt.Fprintf(stderr, "ERROR: %v\n", err)
				return 1
			}
			fmt.Fprintf(stdout, "Per-chamber registry ready at %s (namespace '%s')\n", endpoint, mgr.ChamberNamespace)
			return 0
		},
	)
}

func runRegistryPush(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	repo := "kueue"
	tag := ""
	setKueue := false
	const usage = "Usage:\n  kueue-optimizer registry push <source-image> [flags]"
	return withRegistryManager("registry push", usage, "<source-image>", nil, args, stdout, stderr,
		func(fs *cliFlagSet) {
			fs.StringVar(&repo, "repo", "kueue", "Target repository name in chamber registry")
			fs.StringVar(&tag, "tag", "", "Target tag in chamber registry (default: source tag or 'adhoc')")
			fs.BoolVar(&setKueue, "set-kueue", false, "Patch and roll out deployment/kueue-controller-manager with the pushed image")
		},
		func(mgr *chamber.ChamberManager, sourceImage string) int {
			_ = mgr.AdoptExistingRegistryNodePort(ctx)
			ref, digest, err := mgr.PushImageToChamberRegistry(ctx, sourceImage, repo, tag, true)
			if err != nil {
				fmt.Fprintf(stderr, "ERROR: %v\n", err)
				return 1
			}
			return finalizeRegistryImagePush(ctx, mgr, ref, digest, tag, setKueue, stdout, stderr)
		},
	)
}

func runRegistryBuildKueue(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	tag := "adhoc"
	dockerfile := ""
	var buildArgs []string
	setKueue := false
	const usage = "Usage:\n  kueue-optimizer registry build-kueue <kueue-dir> [flags]"
	return withRegistryManager("registry build-kueue", usage, "<kueue-dir>", nil, args, stdout, stderr,
		func(fs *cliFlagSet) {
			fs.StringVar(&tag, "tag", "adhoc", "Target tag in chamber registry")
			fs.StringVar(&dockerfile, "dockerfile", "", "Optional path to Dockerfile (defaults to <kueue-dir>/Dockerfile)")
			fs.StringArrayVar(&buildArgs, "build-arg", nil, "Optional Docker --build-arg KEY=VAL (may be repeated)")
			fs.BoolVar(&setKueue, "set-kueue", false, "Patch and roll out deployment/kueue-controller-manager with the built image")
		},
		func(mgr *chamber.ChamberManager, kueueDir string) int {
			_ = mgr.AdoptExistingRegistryNodePort(ctx)
			ref, digest, err := mgr.BuildAndPushKueueImage(ctx, kueueDir, tag, dockerfile, buildArgs, true)
			if err != nil {
				fmt.Fprintf(stderr, "ERROR: %v\n", err)
				return 1
			}
			return finalizeRegistryImagePush(ctx, mgr, ref, digest, tag, setKueue, stdout, stderr)
		},
	)
}

func runRegistryDelete(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	runGC := true
	const usage = "Usage:\n  kueue-optimizer registry delete <image-ref> [flags]"
	return withRegistryManager("registry delete", usage, "<image-ref>", nil, args, stdout, stderr,
		func(fs *cliFlagSet) {
			addBoolPairFlag(fs, &runGC, "gc", true, "Run registry garbage-collect after manifest deletion (default: true)")
		},
		func(mgr *chamber.ChamberManager, imageRef string) int {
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
			_ = mgr.AdoptExistingRegistryNodePort(ctx)
			digest, err := mgr.DeleteChamberRegistryImage(ctx, imageRef, false)
			if err != nil {
				fmt.Fprintf(stderr, "ERROR: %v\n", err)
				return 1
			}
			fmt.Fprintf(stdout, "==> Deleted manifest %s@%s from chamber '%s'.\n", repo, digest, mgr.ChamberNamespace)
			if runGC {
				return runRegistryGCAndPrint(ctx, mgr, stdout, stderr)
			}
			return 0
		},
	)
}

func runRegistryGC(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	const usage = "Usage:\n  kueue-optimizer registry gc [flags]"
	return withRegistryManager("registry gc", usage, "", nil, args, stdout, stderr, nil,
		func(mgr *chamber.ChamberManager, _ string) int {
			return runRegistryGCAndPrint(ctx, mgr, stdout, stderr)
		},
	)
}

func runRegistryPortForward(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	const usage = "Usage:\n  kueue-optimizer registry port-forward [flags]"
	return withRegistryManager("registry port-forward", usage, "", nil, args, stdout, stderr, nil,
		func(mgr *chamber.ChamberManager, _ string) int {
			host, err := mgr.EnsureHostClient()
			if err != nil {
				fmt.Fprintf(stderr, "ERROR: %v\n", err)
				return 1
			}
			regPort := mgr.AdoptExistingRegistryNodePort(ctx)
			fmt.Fprintf(stdout,
				"==> Port-forwarding per-chamber registry in '%s' on http://localhost:%d -> svc/kwok-registry:5000 (Ctrl-C to stop)...\n",
				mgr.ChamberNamespace, regPort,
			)
			pf, err := host.PortForwardService(ctx, mgr.ChamberNamespace, "kwok-registry", regPort, 5000)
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
		},
	)
}
