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
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"

	"github.com/spf13/pflag"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

type subcommandHandler func(ctx context.Context, args []string, stdout, stderr io.Writer) int

// cliFlagSet wraps pflag.FlagSet with single-source-of-truth alias normalization
// (avoiding duplicate flag registrations and ensuring fs.Changed works for any spelling).
type cliFlagSet struct {
	*pflag.FlagSet
	aliases map[string]string
}

// newFlagSet constructs a cliFlagSet with ContinueOnError, insertion-order help output,
// and alias normalization via SetNormalizeFunc.
func newFlagSet(name string) *cliFlagSet {
	fs := pflag.NewFlagSet(name, pflag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.SortFlags = false
	cfs := &cliFlagSet{
		FlagSet: fs,
		aliases: make(map[string]string),
	}
	fs.SetNormalizeFunc(func(_ *pflag.FlagSet, flagName string) pflag.NormalizedName {
		if canon, ok := cfs.aliases[flagName]; ok {
			return pflag.NormalizedName(canon)
		}
		return pflag.NormalizedName(flagName)
	})
	return cfs
}

// addAlias registers --<alias> as a normalized alias for --<canonical>.
func (c *cliFlagSet) addAlias(alias, canonical string) {
	c.aliases[alias] = canonical
}

// addBoolPairAlias registers --<alias> and --no-<alias> as normalized aliases for
// --<canonical> and --no-<canonical>.
func (c *cliFlagSet) addBoolPairAlias(alias, canonical string) {
	c.addAlias(alias, canonical)
	c.addAlias("no-"+alias, "no-"+canonical)
}

// optionArity derives a map of flag tokens ("--foo", "-f", plus aliases) to their
// value arity (1 for value-taking flags, 0 for boolean flags) directly from the FlagSet.
func (c *cliFlagSet) optionArity() map[string]int {
	arity := make(map[string]int)
	c.VisitAll(func(f *pflag.Flag) {
		a := 1
		if f.NoOptDefVal != "" {
			a = 0
		}
		arity["--"+f.Name] = a
		if f.Shorthand != "" {
			arity["-"+f.Shorthand] = a
		}
	})
	for alias, canon := range c.aliases {
		if a, ok := arity["--"+canon]; ok {
			arity["--"+alias] = a
		}
	}
	return arity
}

// dispatchSubcommand routes nested CLI subcommands with uniform empty-args,
// -h/--help, "help <subcmd>", and unknown-subcommand handling.
func dispatchSubcommand(
	ctx context.Context,
	noun, usage string,
	args []string,
	stdout, stderr io.Writer,
	handlers map[string]subcommandHandler,
) int {
	trimmedUsage := strings.TrimRight(usage, "\n")
	if len(args) == 0 {
		fmt.Fprintln(stderr, trimmedUsage)
		return 2
	}
	sub, rest := args[0], args[1:]
	switch sub {
	case "-h", "--help":
		fmt.Fprintln(stdout, trimmedUsage)
		return 0
	case "help":
		if len(rest) > 0 {
			return dispatchSubcommand(ctx, noun, usage, append([]string{rest[0], "--help"}, rest[1:]...), stdout, stderr, handlers)
		}
		fmt.Fprintln(stdout, trimmedUsage)
		return 0
	}
	if h, ok := handlers[sub]; ok {
		return h(ctx, rest, stdout, stderr)
	}
	fmt.Fprintf(stderr, "ERROR: unknown %s %q\n\n%s\n", noun, sub, trimmedUsage)
	return 2
}

// parseFlags parses args against fs, writing usage to stdout on -h/--help (exit 0)
// or errors to stderr on invalid input (exit 2). Returns (handled, exitCode).
func parseFlags(fs *cliFlagSet, args []string, stdout, stderr io.Writer, usageHeader string) (bool, int) {
	err := fs.Parse(args)
	if err == nil {
		return false, 0
	}
	if errors.Is(err, pflag.ErrHelp) {
		printFlagUsage(stdout, usageHeader, fs.FlagSet)
		return true, 0
	}
	fmt.Fprintf(stderr, "ERROR: %v\n", err)
	return true, 2
}

// checkRequiredFlags verifies that every named flag was explicitly supplied on fs.
func checkRequiredFlags(fs *cliFlagSet, names ...string) error {
	var missing []string
	for _, n := range names {
		if !fs.Changed(n) {
			missing = append(missing, "--"+n)
		}
	}
	if len(missing) > 0 {
		return fmt.Errorf("missing required flag(s): %s", strings.Join(missing, ", "))
	}
	return nil
}

// parseFlagsStrict parses args against fs, enforces maxPositional (when >= 0),
// and validates that all required flag names were explicitly provided.
func parseFlagsStrict(
	fs *cliFlagSet,
	args []string,
	stdout, stderr io.Writer,
	usageHeader string,
	maxPositional int,
	required ...string,
) (bool, int) {
	if done, code := parseFlags(fs, args, stdout, stderr, usageHeader); done {
		return true, code
	}
	if maxPositional >= 0 && fs.NArg() > maxPositional {
		fmt.Fprintf(stderr, "ERROR: unexpected positional arguments: %v\n", fs.Args())
		return true, 2
	}
	if len(required) > 0 {
		if err := checkRequiredFlags(fs, required...); err != nil {
			fmt.Fprintf(stderr, "ERROR: %v\n", err)
			return true, 2
		}
	}
	return false, 0
}

func printFlagUsage(w io.Writer, header string, fs *pflag.FlagSet) {
	if header != "" {
		fmt.Fprintln(w, strings.TrimRight(header, "\n"))
		fmt.Fprintln(w, "")
	}
	if fs != nil {
		if usages := fs.FlagUsages(); strings.TrimSpace(usages) != "" {
			fmt.Fprintln(w, "Flags:")
			fmt.Fprint(w, usages)
		}
	}
}

// boolFuncFlag implements pflag.Value for paired --foo / --no-foo boolean flags
// backed by getter/setter closures (supporting both concrete bool and tristate *bool).
type boolFuncFlag struct {
	get    func() (val bool, ok bool)
	set    func(bool)
	invert bool
}

func (b *boolFuncFlag) String() string {
	if b.get == nil {
		return "false"
	}
	v, ok := b.get()
	if !ok {
		return "false"
	}
	if b.invert {
		v = !v
	}
	return strconv.FormatBool(v)
}

func (b *boolFuncFlag) Set(raw string) error {
	v, err := strconv.ParseBool(strings.TrimSpace(raw))
	if err != nil {
		return fmt.Errorf("invalid boolean value %q: %w", raw, err)
	}
	if b.invert {
		v = !v
	}
	b.set(v)
	return nil
}

func (b *boolFuncFlag) Type() string { return "bool" }

func registerBoolPair(fs *cliFlagSet, get func() (bool, bool), set func(bool), name, posUsage, negUsage string, def *bool) {
	pos := fs.VarPF(&boolFuncFlag{get: get, set: set}, name, "", posUsage)
	pos.NoOptDefVal = "true"
	neg := fs.VarPF(&boolFuncFlag{get: get, set: set, invert: true}, "no-"+name, "", negUsage)
	neg.NoOptDefVal = "true"
	if def != nil {
		pos.DefValue = strconv.FormatBool(*def)
		neg.DefValue = strconv.FormatBool(!*def)
	}
}

func boolPtrAccessors(dst *bool) (func() (bool, bool), func(bool)) {
	return func() (bool, bool) {
		if dst == nil {
			return false, false
		}
		return *dst, true
	}, func(v bool) { *dst = v }
}

// addBoolOptFlag registers --<name> and --no-<name> backed by the same *bool pointer.
func addBoolOptFlag(fs *cliFlagSet, dst **bool, name, usage string) {
	get := func() (bool, bool) {
		if dst == nil || *dst == nil {
			return false, false
		}
		return **dst, true
	}
	set := func(v bool) { val := v; *dst = &val }
	registerBoolPair(fs, get, set, name, usage, fmt.Sprintf("Disable --%s", name), nil)
}

// addBoolPairFlag registers --<name> and --no-<name> backed by a concrete bool with default def.
func addBoolPairFlag(fs *cliFlagSet, dst *bool, name string, def bool, usage string) {
	*dst = def
	get, set := boolPtrAccessors(dst)
	registerBoolPair(fs, get, set, name, usage, fmt.Sprintf("Disable --%s", name), &def)
}

// constStringFlag sets *dst to val when the bare boolean-style flag is supplied.
type constStringFlag struct {
	dst *string
	val string
}

func (c *constStringFlag) String() string { return "false" }
func (c *constStringFlag) Type() string   { return "bool" }

func (c *constStringFlag) Set(raw string) error {
	b, err := strconv.ParseBool(strings.TrimSpace(raw))
	if err != nil {
		return fmt.Errorf("invalid boolean value %q: %w", raw, err)
	}
	if b {
		*c.dst = c.val
	}
	return nil
}

func addConstStringFlag(fs *cliFlagSet, dst *string, name, val, usage string) {
	f := fs.VarPF(&constStringFlag{dst: dst, val: val}, name, "", usage)
	f.NoOptDefVal = "true"
}

// optScalarFlag implements pflag.Value for optional *T pointer flags (e.g. *int, *float64).
type optScalarFlag[T any] struct {
	dst      **T
	typeName string
	parse    func(string) (T, error)
	format   func(T) string
}

func (o *optScalarFlag[T]) String() string {
	if o.dst == nil || *o.dst == nil {
		return ""
	}
	return o.format(**o.dst)
}

func (o *optScalarFlag[T]) Set(raw string) error {
	v, err := o.parse(strings.TrimSpace(raw))
	if err != nil {
		return err
	}
	*o.dst = &v
	return nil
}

func (o *optScalarFlag[T]) Type() string { return o.typeName }

func addOptIntFlag(fs *cliFlagSet, dst **int, name, shorthand, usage string) {
	fs.VarPF(&optScalarFlag[int]{
		dst:      dst,
		typeName: "int",
		parse: func(s string) (int, error) {
			v, err := strconv.Atoi(s)
			if err != nil {
				return 0, fmt.Errorf("invalid integer value %q: %w", s, err)
			}
			return v, nil
		},
		format: strconv.Itoa,
	}, name, shorthand, usage)
}

func addOptFloat64Flag(fs *cliFlagSet, dst **float64, name, usage string) {
	fs.VarPF(&optScalarFlag[float64]{
		dst:      dst,
		typeName: "float64",
		parse: func(s string) (float64, error) {
			v, err := strconv.ParseFloat(s, 64)
			if err != nil {
				return 0, fmt.Errorf("invalid float value %q: %w", s, err)
			}
			return v, nil
		},
		format: func(v float64) string { return strconv.FormatFloat(v, 'g', -1, 64) },
	}, name, "", usage)
}

// validateChoice verifies val is one of allowed (optionally lowercasing first).
func validateChoice(flagName, val string, allowed []string, caseInsensitive bool) (string, error) {
	v := strings.TrimSpace(val)
	if caseInsensitive {
		v = strings.ToLower(v)
	}
	for _, a := range allowed {
		if v == a {
			return v, nil
		}
	}
	return "", fmt.Errorf("invalid value %q for %s (choose from: %s)", val, flagName, strings.Join(allowed, ", "))
}

type queueingFairSharingTarget struct {
	queueingMode          *string
	fairSharing           **bool
	fairSharingStrategies *string
	admissionFairSharing  **bool
	afsUsageHalfLife      *string
	afsSamplingInterval   *string
	afsResourceWeights    *string
}

func addQueueingAndFairSharingFlags(fs *cliFlagSet, t queueingFairSharingTarget, includeAFS bool) {
	fs.StringVar(t.queueingMode, "queueing-mode", *t.queueingMode,
		"ClusterQueue queueing strategy: StrictFIFO or BestEffortFIFO (aliases: --queueing-strategy, --mode, --strategy)")
	fs.addAlias("queueing-strategy", "queueing-mode")
	fs.addAlias("mode", "queueing-mode")
	fs.addAlias("strategy", "queueing-mode")
	addConstStringFlag(fs, t.queueingMode, "strict-fifo", "StrictFIFO", "Shorthand for --queueing-mode StrictFIFO")
	addConstStringFlag(fs, t.queueingMode, "best-effort", "BestEffortFIFO", "Shorthand for --queueing-mode BestEffortFIFO (alias: --best-effort-fifo)")
	fs.addAlias("best-effort-fifo", "best-effort")

	addBoolOptFlag(fs, t.fairSharing, "fair-sharing",
		"Enable Preemption-Based Fair Sharing in Kueue controller config (--no-fair-sharing disables)")
	fs.StringVar(t.fairSharingStrategies, "fair-sharing-strategies", *t.fairSharingStrategies,
		"Comma-separated Kueue fairSharing.preemptionStrategies override")

	if includeAFS {
		addBoolOptFlag(fs, t.admissionFairSharing, "admission-fair-sharing",
			"Enable or disable Kueue admissionFairSharing in controller_manager_config.yaml")
		fs.StringVar(t.afsUsageHalfLife, "afs-usage-half-life", *t.afsUsageHalfLife,
			"Kueue admissionFairSharing.usageHalfLifeTime (scaled by 1/--speedup)")
		fs.StringVar(t.afsSamplingInterval, "afs-sampling-interval", *t.afsSamplingInterval,
			"Kueue admissionFairSharing.usageSamplingInterval (scaled by 1/--speedup)")
		fs.StringVar(t.afsResourceWeights, "afs-resource-weights", *t.afsResourceWeights,
			"Comma-separated admissionFairSharing.resourceWeights (e.g. 'google.com/tpu=1,cpu=0')")
	}
}

func addResourceProfileFlag(fs *cliFlagSet, dst *string, usage string) {
	if usage == "" {
		usage = fmt.Sprintf(
			"Host-cluster container request profile: 'default' or 'small' (default: %s, or CHAMBER_RESOURCE_PROFILE env)",
			schema.DefaultResourceProfile,
		)
	}
	fs.StringVar(dst, "resource-profile", *dst, usage)
}

type registryTargetOpts struct {
	namespace           string
	port                int
	registryPort        *int
	registryMemoryLimit string
	resourceProfile     string
}

func bindRegistryTargetFlags(fs *cliFlagSet, profileUsage string) (*registryTargetOpts, error) {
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
	addResourceProfileFlag(fs, &t.resourceProfile, profileUsage)
	return t, nil
}

func (t *registryTargetOpts) toChamberOptions(stdout, stderr io.Writer) (chamber.ChamberOptions, error) {
	normProfile, err := validateChoice("--resource-profile", t.resourceProfile, schema.ValidResourceProfiles, true)
	if err != nil {
		return chamber.ChamberOptions{}, err
	}
	return chamber.ChamberOptions{
		ChamberNamespace:    t.namespace,
		APIServerPort:       t.port,
		RegistryPort:        t.registryPort,
		RegistryMemoryLimit: t.registryMemoryLimit,
		ResourceProfile:     normProfile,
		Out:                 stdout,
		ErrOut:              stderr,
	}, nil
}

func (t *registryTargetOpts) newChamberManager(stdout, stderr io.Writer) (*chamber.ChamberManager, error) {
	opts, err := t.toChamberOptions(stdout, stderr)
	if err != nil {
		return nil, err
	}
	return chamber.NewChamberManager(opts)
}

type singleChamberCommonTarget struct {
	namespace           *string
	workloadNamespace   *string
	qfs                 queueingFairSharingTarget
	pauseImage          *string
	scrapeInterval      *string
	scrapeIntervalUsage string
	port                *int
	prometheusPort      **int
	registryPort        **int
	registryMemoryLimit *string
	resourceProfile     *string
	kueueImage          *string
	kueueBuildDir       *string
	kueueFeatureGates   *string
	skipChamberDeploy   *bool
	cleanup             *bool
	cleanupWorkloads    *bool
	dryRun              *bool
}

func bindSingleChamberCommonFlags(fs *cliFlagSet, t singleChamberCommonTarget) {
	fs.StringVarP(t.namespace, "namespace", "n", *t.namespace,
		"Host cluster namespace for the kueue-optimizer chamber")
	fs.StringVar(t.workloadNamespace, "workload-namespace", *t.workloadNamespace,
		"Namespace inside the KWOK cluster for queues and workloads")
	addQueueingAndFairSharingFlags(fs, t.qfs, true)
	fs.StringVar(t.pauseImage, "pause-image", *t.pauseImage, "Container image for simulated KWOK pods")
	scrapeUsage := t.scrapeIntervalUsage
	if scrapeUsage == "" {
		scrapeUsage = "Prometheus scrape interval for Kueue metrics"
	}
	fs.StringVar(t.scrapeInterval, "scrape-interval", *t.scrapeInterval, scrapeUsage)
	fs.IntVar(t.port, "port", *t.port, "Local port for port-forwarding the KWOK kube-apiserver")
	addOptIntFlag(fs, t.prometheusPort, "prometheus-port", "",
		"Local port for port-forwarding chamber Prometheus (default: 19090 + port - 16443)")
	addOptIntFlag(fs, t.registryPort, "registry-port", "",
		"Kubernetes NodePort (30000..32767) & local port-forward port for per-chamber registry")
	fs.StringVar(t.registryMemoryLimit, "registry-memory-limit", *t.registryMemoryLimit,
		"RAM limit (tmpfs sizeLimit & container limit) for per-chamber in-memory image registry")
	addResourceProfileFlag(fs, t.resourceProfile, "")
	fs.StringVar(t.kueueImage, "kueue-image", *t.kueueImage,
		"Override image for kueue-controller-manager (local Docker tag or remote registry ref)")
	fs.StringVar(t.kueueBuildDir, "kueue-build-dir", *t.kueueBuildDir,
		"Local Kueue source checkout to docker-build and push into per-chamber registry")
	fs.StringVar(t.kueueFeatureGates, "kueue-feature-gates", *t.kueueFeatureGates,
		"Comma-separated Kueue feature gate overrides rendered into controller_manager_config.yaml")
	fs.BoolVar(t.skipChamberDeploy, "skip-chamber-deploy", false,
		"Reuse an already-running chamber in --namespace instead of deploying (alias: --reuse-chamber)")
	fs.addAlias("reuse-chamber", "skip-chamber-deploy")
	bindCleanupActionFlags(fs, t.cleanup, t.cleanupWorkloads, t.dryRun)
}

func bindCleanupActionFlags(fs *cliFlagSet, cleanup, cleanupWorkloads, dryRun *bool) {
	fs.BoolVar(cleanup, "cleanup", *cleanup, "Tear down existing chamber(s) and exit (alias: --clean)")
	fs.addAlias("clean", "cleanup")
	fs.BoolVar(cleanupWorkloads, "cleanup-workloads", *cleanupWorkloads, "Delete workloads and Kueue queues in the KWOK cluster and exit (alias: --clean-workloads)")
	fs.addAlias("clean-workloads", "cleanup-workloads")
	fs.BoolVar(dryRun, "dry-run", *dryRun, "Print generated manifests/outline and exit without mutating any cluster")
}

func bindCleanupTailFlags(fs *cliFlagSet, noCleanup, cleanupAfter *bool) {
	fs.BoolVar(noCleanup, "no-cleanup", *noCleanup, "Keep the chamber(s) running after completion instead of tearing down (alias: --keep)")
	fs.addAlias("keep", "no-cleanup")
	fs.BoolVar(cleanupAfter, "cleanup-after", false, "Tear down the chamber(s) after watching workloads complete (overrides NO_CLEANUP env)")
}

type commonDemoNodeQueueTarget struct {
	nodes, nodeCPU, nodeMemoryGB, nodePods   *int
	resourceFlavor, clusterQueue, localQueue *string
}

func bindCommonDemoNodeQueueFlags(fs *cliFlagSet, t commonDemoNodeQueueTarget, withNodesPerWorkerAlias bool) {
	nodesUsage := "Number of simulated KWOK nodes"
	if withNodesPerWorkerAlias {
		nodesUsage += " per worker (alias: --nodes-per-worker)"
	}
	fs.IntVar(t.nodes, "nodes", *t.nodes, nodesUsage)
	if withNodesPerWorkerAlias {
		fs.addAlias("nodes-per-worker", "nodes")
	}
	fs.IntVar(t.nodeCPU, "node-cpu", *t.nodeCPU, "CPUs per simulated KWOK node")
	fs.IntVar(t.nodeMemoryGB, "node-memory-gb", *t.nodeMemoryGB, "Memory (GiB) per simulated KWOK node")
	fs.IntVar(t.nodePods, "node-pods", *t.nodePods, "Max pods per simulated KWOK node")
	fs.StringVar(t.resourceFlavor, "resource-flavor", *t.resourceFlavor, "ResourceFlavor name")
	fs.StringVar(t.clusterQueue, "cluster-queue", *t.clusterQueue, "ClusterQueue name")
	fs.StringVar(t.localQueue, "local-queue", *t.localQueue, "LocalQueue name")
}

type commonDemoJobSetTarget struct {
	jobSets, minPods, maxPods, minCPU, maxCPU, minMemGB, maxMemGB *int
	execSeconds                                                   *string
}

func bindCommonDemoJobSetFlags(fs *cliFlagSet, t commonDemoJobSetTarget) {
	fs.IntVar(t.jobSets, "jobsets", *t.jobSets, "Number of JobSets to create")
	fs.IntVar(t.minPods, "min-pods", *t.minPods, "Minimum pods per JobSet")
	fs.IntVar(t.maxPods, "max-pods", *t.maxPods, "Maximum pods per JobSet")
	fs.IntVar(t.minCPU, "min-cpu", *t.minCPU, "Minimum CPU request per pod")
	fs.IntVar(t.maxCPU, "max-cpu", *t.maxCPU, "Maximum CPU request per pod")
	fs.IntVar(t.minMemGB, "min-mem-gb", *t.minMemGB, "Minimum memory request (GiB) per pod")
	fs.IntVar(t.maxMemGB, "max-mem-gb", *t.maxMemGB, "Maximum memory request (GiB) per pod")
	fs.StringVar(t.execSeconds, "exec-seconds", *t.execSeconds, "Pod execution duration in seconds")
}

type commonMetricsEpochTarget struct {
	workloadNamespace, queueingStrategy *string
	startEpoch, endEpoch, step          *float64
	queryEndEpoch                       *float64
	queryEndEpochOpt                    **float64
	jobSetCount, totalPods              *int
	countsRequired                      bool
}

func bindCommonMetricsEpochFlags(fs *cliFlagSet, t commonMetricsEpochTarget) {
	fs.StringVar(t.workloadNamespace, "workload-namespace", *t.workloadNamespace, "Workload namespace inside KWOK chamber(s)")
	fs.StringVar(t.queueingStrategy, "queueing-strategy", *t.queueingStrategy, "ClusterQueue queueingStrategy (StrictFIFO or BestEffortFIFO)")
	fs.Float64Var(t.startEpoch, "start-epoch", 0, "Evaluation window start Unix epoch seconds (required)")
	fs.Float64Var(t.endEpoch, "end-epoch", 0, "Evaluation window end Unix epoch seconds (required)")
	if t.queryEndEpochOpt != nil {
		addOptFloat64Flag(fs, t.queryEndEpochOpt, "query-end-epoch", "Optional Prometheus query upper bound (after final scrape)")
	} else if t.queryEndEpoch != nil {
		fs.Float64Var(t.queryEndEpoch, "query-end-epoch", 0, "Optional final Prometheus query epoch (after final scrape)")
	}
	fs.Float64Var(t.step, "step", *t.step, "Prometheus range query step in seconds (default: 1.0)")
	suffix := "(display metadata)"
	if t.countsRequired {
		suffix = "(required)"
	}
	fs.IntVar(t.jobSetCount, "jobset-count", 0, "Total number of JobSets / Kueue Workloads "+suffix)
	fs.IntVar(t.totalPods, "total-pods", 0, "Total workload pods across all JobSets "+suffix)
}

func bindTransformManifestFlags(
	fs *cliFlagSet,
	rawManifest, caBundle, externalName, outConfig, outCRDs, outBootstrap *string,
	component, configDesc, crdsDesc, bootstrapDesc string,
) []string {
	fs.StringVar(rawManifest, "raw-manifest", "", fmt.Sprintf("Path to raw %s kustomize YAML (required)", component))
	fs.StringVar(caBundle, "ca-bundle", "", "CA bundle placeholder or base64 value (required)")
	fs.StringVar(externalName, "external-name", "", "ExternalName host for rewritten webhook/metrics Services (required)")
	fs.StringVar(outConfig, "out-config", "", configDesc)
	fs.StringVar(outCRDs, "out-crds", "", crdsDesc)
	fs.StringVar(outBootstrap, "out-bootstrap", "", bootstrapDesc)
	return []string{"raw-manifest", "ca-bundle", "external-name", "out-config", "out-crds", "out-bootstrap"}
}

type genScenarioCheckOpts struct {
	outputDir     string
	rootDir       string
	check         bool
	skipReadmes   bool
	testrunnerCmd string
}

func bindGenScenarioCheckFlags(fs *cliFlagSet, outDirUsage, checkUsage string, withReadmeOpts bool) *genScenarioCheckOpts {
	o := &genScenarioCheckOpts{}
	fs.StringVar(&o.outputDir, "output-dir", "", outDirUsage)
	fs.BoolVar(&o.check, "check", false, checkUsage)
	if withReadmeOpts {
		fs.StringVar(&o.rootDir, "root-dir", "", "Optional repository root override used for relative README links")
		fs.BoolVar(&o.skipReadmes, "skip-readmes", false, "With --check, skip per-scenario/cluster README.md verification")
		fs.StringVar(&o.testrunnerCmd, "testrunner-cmd", "", "Optional testrunner command prefix rendered into suite docs")
	}
	return o
}

// splitCSVPreserveEmpty splits a comma-separated CLI value into trimmed slots preserving empty slots.
// Returns nil when val is blank/whitespace-only.
func splitCSVPreserveEmpty(val string) []string {
	if strings.TrimSpace(val) == "" {
		return nil
	}
	raw := strings.Split(val, ",")
	parts := make([]string, len(raw))
	for i, p := range raw {
		parts[i] = strings.TrimSpace(p)
	}
	return parts
}
