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

package runner

import (
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

type singleChamberPlan struct {
	Bundle               *ScenarioBundle
	ControllerCfg        *ResolvedChamberControllerConfig
	Mgr                  *chamber.ChamberManager
	MaxRunSeconds        *float64
	StatusIntervalSec    float64
	AutoScrapePlannedSec *float64
	ScrapeInterval       string
}

func argvBeforeDoubleDash(rawArgv []string) []string {
	var out []string
	for _, tok := range rawArgv {
		if tok == "--" {
			break
		}
		out = append(out, tok)
	}
	return out
}

// lastBoolFlagInArgv parses positive and inverted boolean CLI flags left-to-right (last flag wins),
// handling bare flags (--flag) and explicit =bool forms (--flag=true / --flag=false).
func lastBoolFlagInArgv(rawArgv, posFlags, negFlags []string) (bool, bool) {
	val := false
	set := false
	for _, tok := range argvBeforeDoubleDash(rawArgv) {
		name, rawVal, hasEq := strings.Cut(tok, "=")
		isPos := slices.Contains(posFlags, name)
		isNeg := !isPos && slices.Contains(negFlags, name)
		if !isPos && !isNeg {
			continue
		}
		parsed := true
		if hasEq {
			b, err := strconv.ParseBool(strings.TrimSpace(rawVal))
			if err != nil {
				continue
			}
			parsed = b
		}
		if isNeg {
			parsed = !parsed
		}
		val = parsed
		set = true
	}
	return val, set
}

func parseDurationFlag(raw, flagName string, defaultSec float64, allowZero bool) (float64, error) {
	if strings.TrimSpace(raw) == "" {
		return defaultSec, nil
	}
	parsed, ok, err := schema.ParseDurationSeconds(raw)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", flagName, err)
	}
	val := defaultSec
	if ok {
		val = parsed
	}
	if math.IsNaN(val) || math.IsInf(val, 0) || val < 0 || (!allowZero && val <= 0) {
		op := "> 0"
		if allowZero {
			op = ">= 0"
		}
		return 0, fmt.Errorf("%s must be finite and %s (got %q)", flagName, op, raw)
	}
	return val, nil
}

type parsedCommonRunFlags struct {
	MaxRunSeconds               *float64
	StatusIntervalSec           float64
	MinPodDurationSec           float64
	DefaultExecSec              float64
	InfinitePodDurationSec      float64
	InitialWindowSec            float64
	OverrideQueueingStrategy    string
	InfraPodsNamespace          string
	InterruptedDurationOverride *schema.InterruptedDurationOverride
}

func parseCommonRunFlags(opts TestrunnerOptions) (parsedCommonRunFlags, error) {
	var out parsedCommonRunFlags
	var err error
	if strings.TrimSpace(opts.QueueingMode) != "" {
		if out.OverrideQueueingStrategy, err = schema.NormalizeQueueingStrategy(opts.QueueingMode); err != nil {
			return out, err
		}
	}
	if out.StatusIntervalSec, err = parseDurationFlag(opts.StatusInterval, "--status-interval", 3.0, false); err != nil {
		return out, err
	}
	if out.MinPodDurationSec, err = parseDurationFlag(opts.MinPodDuration, "--min-pod-duration", 0.1, false); err != nil {
		return out, err
	}
	if out.DefaultExecSec, err = parseDurationFlag(opts.DefaultExecSeconds, "--default-exec-seconds", schema.DefaultFallbackExecSec, false); err != nil {
		return out, err
	}
	if out.InfinitePodDurationSec, err = parseDurationFlag(opts.InfinitePodDuration, "--infinite-pod-duration", DefaultInfinitePodDurationSec, false); err != nil {
		return out, err
	}
	if out.InitialWindowSec, err = parseDurationFlag(opts.InitialWindow, "--initial-window", 1.0, true); err != nil {
		return out, err
	}
	if strings.TrimSpace(opts.Duration) != "" {
		parsed, dErr := parseDurationFlag(opts.Duration, "--duration", 0, false)
		if dErr != nil {
			return out, dErr
		}
		out.MaxRunSeconds = &parsed
	}
	if strings.TrimSpace(opts.InterruptedDurationOverride) != "" {
		if out.InterruptedDurationOverride, err = schema.ParseInterruptedDurationOverride(opts.InterruptedDurationOverride); err != nil {
			return out, err
		}
	}
	out.InfraPodsNamespace = strings.TrimSpace(opts.InfraPodsNamespace)
	if out.InfraPodsNamespace == "" {
		out.InfraPodsNamespace = schema.DefaultInfraPodsNamespace
	}
	return out, nil
}

func resolveAutoScrapeInterval(opts TestrunnerOptions, computePlanned func() float64) (string, *float64) {
	scrapeInterval := schema.NormalizeScrapeInterval(opts.ScrapeInterval)
	if !opts.SkipChamberDeploy && !opts.ScrapeIntervalExplicit && !ScrapeIntervalExplicitlySet(opts.RawArgv, nil) {
		plannedSec := computePlanned()
		chosen := DefaultScrapeInterval(plannedSec, scrapeInterval)
		if chosen != scrapeInterval {
			return chosen, &plannedSec
		}
	}
	return scrapeInterval, nil
}

func buildStartScraperOptions(
	opts TestrunnerOptions,
	scraperBin, kubeconfigPath, outputDir, dictFile, clusterName string,
	env map[string]string,
) StartScraperOptions {
	return StartScraperOptions{
		ScraperBin:          scraperBin,
		KubeconfigPath:      kubeconfigPath,
		OutputDir:           outputDir,
		IntervalSec:         opts.ScrapeIntervalSec,
		HashNames:           opts.ScrapeHashNames,
		FullAnonymization:   opts.ScrapeFullAnonymization,
		StrictAnonymization: opts.ScrapeStrictAnonymization,
		HashAllLabels:       opts.ScrapeHashAllLabels,
		HashLabelKeys:       opts.ScrapeHashLabelKeys,
		AllowPlainLabels:    opts.ScrapeAllowPlainLabels,
		DictionaryFile:      dictFile,
		LeakReportFile:      opts.ScrapeLeakReportFile,
		ClusterName:         clusterName,
		Env:                 env,
	}
}

func countClusterQueueDocs(bundle *ScenarioBundle) int {
	if bundle == nil {
		return 0
	}
	n := 0
	for _, d := range bundle.PrereqAndQueueDocs {
		switch obj := d.(type) {
		case *kueuev1beta2.ClusterQueue:
			if obj != nil {
				n++
			}
		case *unstructured.Unstructured:
			if obj != nil && obj.GetKind() == "ClusterQueue" {
				n++
			}
		}
	}
	return n
}

func loadDefaultChamberKWOKNodes(rootDir string) []*corev1.Node {
	if strings.TrimSpace(rootDir) == "" {
		return nil
	}
	nodesPath := filepath.Join(rootDir, "deploy", "base", "manifests", "kwok-nodes.yaml")
	raw, err := os.ReadFile(nodesPath)
	if err != nil {
		return nil
	}
	docs, err := schema.ParseYAMLUnstructured(string(raw))
	if err != nil {
		return nil
	}
	var out []*corev1.Node
	for _, d := range docs {
		if d != nil && d.GetKind() == "Node" {
			if node, err := schema.FromUnstructured[corev1.Node](d); err == nil && node != nil {
				out = append(out, node)
			}
		}
	}
	return out
}

// ValidateTestrunnerFlagsOptions configures optional environment checks in ValidateTestrunnerFlagsWithOptions.
type ValidateTestrunnerFlagsOptions struct {
	SkipHashSaltEnvCheck bool
}

// ValidateTestrunnerFlags validates cleanup, scraper, extension, and single-cluster vs MultiKueue flag rules.
func ValidateTestrunnerFlags(opts TestrunnerOptions, isMultiKueue bool) error {
	return ValidateTestrunnerFlagsWithOptions(opts, isMultiKueue, ValidateTestrunnerFlagsOptions{})
}

// ValidateTestrunnerFlagsWithOptions validates cleanup, port, scraper, extension, and single-cluster vs
// MultiKueue flag rules, optionally skipping ValidateHashSaltEnv(nil) when vopts.SkipHashSaltEnvCheck is true.
func ValidateTestrunnerFlagsWithOptions(opts TestrunnerOptions, isMultiKueue bool, vopts ValidateTestrunnerFlagsOptions) error {
	if !opts.Cleanup && (math.IsNaN(opts.Speedup) || math.IsInf(opts.Speedup, 0) || opts.Speedup <= 0) {
		return errors.New("--speedup / --time-compression must be a finite number > 0")
	}
	if mode := strings.ToLower(strings.TrimSpace(opts.ExecutionMode)); mode != "" && mode != ExecutionModeInCluster && mode != ExecutionModeLocal {
		return fmt.Errorf("--execution-mode must be %q or %q (got %q)", ExecutionModeInCluster, ExecutionModeLocal, opts.ExecutionMode)
	}
	if opts.Cleanup && opts.CleanupWorkloads {
		return errors.New("--cleanup and --cleanup-workloads cannot be combined.")
	}
	explicitNoCleanup := opts.NoCleanupExplicit
	if !explicitNoCleanup && !opts.RawArgvParsedByCLI && len(opts.RawArgv) > 0 {
		// Last-flag-wins scan over RawArgv so programmatic callers omitting NoCleanupExplicit
		// still catch --no-cleanup/--keep while honoring --no-cleanup=false / --keep=false.
		if val, set := lastBoolFlagInArgv(opts.RawArgv, []string{"--no-cleanup", "--keep"}, nil); set {
			explicitNoCleanup = val
		}
	}
	if opts.CleanupAfter && (explicitNoCleanup || opts.NoCleanup) {
		return errors.New("--cleanup-after and --no-cleanup / --keep cannot be combined.")
	}
	explicitNoWait := opts.WaitForCompletionExplicitFalse
	if !explicitNoWait && !opts.RawArgvParsedByCLI && len(opts.RawArgv) > 0 {
		if val, set := lastBoolFlagInArgv(opts.RawArgv, []string{"--wait-for-completion", "--watch"}, []string{"--no-wait-for-completion", "--no-watch"}); set {
			explicitNoWait = !val
		}
	}
	if !opts.RawArgvParsedByCLI && len(opts.RawArgv) == 0 && !opts.WaitForCompletion {
		explicitNoWait = true
	}
	if opts.CleanupAfter && explicitNoWait {
		return errors.New("--cleanup-after and --no-wait-for-completion / --no-watch cannot be combined.")
	}
	if opts.DryRunLimit < 0 {
		return fmt.Errorf("--dry-run-limit must be >= 0 (got %d).", opts.DryRunLimit)
	}
	if opts.Port != 0 {
		if _, err := schema.ValidateTCPPort(opts.Port, "--port"); err != nil {
			return err
		}
	}
	if opts.PrometheusPort != nil {
		if _, err := schema.ValidateTCPPort(*opts.PrometheusPort, "--prometheus-port"); err != nil {
			return err
		}
	}
	if !opts.Cleanup && !opts.CleanupWorkloads {
		if _, err := parseDurationFlag(opts.ScrapeIntervalSec, "--scrape-interval-sec", 30.0, false); err != nil {
			return err
		}
	}
	if _, err := schema.NormalizeComponentResourceProfile(opts.APIServerResourceProfile, "--apiserver-resource-profile"); err != nil {
		return err
	}
	if _, err := schema.NormalizeComponentResourceProfile(opts.EtcdResourceProfile, "--etcd-resource-profile"); err != nil {
		return err
	}
	if _, err := schema.NormalizeComponentResourceProfile(opts.KueueResourceProfile, "--kueue-resource-profile"); err != nil {
		return err
	}
	if strings.TrimSpace(opts.PprofDuration) != "" {
		if _, err := parseDurationFlag(opts.PprofDuration, "--pprof-duration", DefaultPprofDurationSec, false); err != nil {
			return err
		}
	}
	if strings.TrimSpace(opts.PprofDelay) != "" {
		if _, err := parseDurationFlag(opts.PprofDelay, "--pprof-delay", 0, true); err != nil {
			return err
		}
	}
	scrapeOutRaw := strings.TrimSpace(opts.ScrapeOutputDir)
	scrapeHashEnabled := opts.ScrapeHashNames || opts.ScrapeFullAnonymization || opts.ScrapeStrictAnonymization
	if !vopts.SkipHashSaltEnvCheck && !opts.Cleanup && !opts.CleanupWorkloads && scrapeOutRaw != "" && scrapeHashEnabled {
		if _, err := ValidateHashSaltEnv(nil); err != nil {
			return err
		}
	}
	rawDict := strings.TrimSpace(opts.ScrapeDictionaryFile)
	if rawDict != "" {
		if scrapeOutRaw == "" {
			return errors.New("--scrape-dictionary-file requires --scrape-output-dir to be set.")
		}
		if !scrapeHashEnabled {
			return errors.New("--scrape-dictionary-file requires --scrape-hash-names or --scrape-full-anonymization to be enabled.")
		}
		if _, err := ResolveAndValidateDictionaryPath(rawDict, scrapeOutRaw); err != nil {
			return err
		}
	}

	if len(opts.ExtensionImages) > 0 && len(opts.Extensions) == 0 {
		return errors.New("--extension-image requires at least one --extension to be specified.")
	}
	if len(opts.ExtensionImages) > 0 && opts.SkipChamberDeploy {
		return errors.New(
			"--extension-image cannot be combined with --skip-chamber-deploy because a reused chamber " +
				"keeps the extension images it was deployed with; re-run without --skip-chamber-deploy.",
		)
	}

	if opts.ScrapeStrictAnonymization && scrapeOutRaw == "" {
		return errors.New("--scrape-strict-anonymization requires --scrape-output-dir to be set.")
	}
	if strings.TrimSpace(opts.ScrapeLeakReportFile) != "" && scrapeOutRaw == "" {
		return errors.New("--scrape-leak-report-file requires --scrape-output-dir to be set.")
	}
	if opts.ScrapeHashAllLabels || opts.ScrapeHashLabelKeys || len(opts.ScrapeAllowPlainLabels) > 0 {
		if scrapeOutRaw == "" {
			return errors.New("--scrape-hash-all-labels, --scrape-allow-plain-labels, and --scrape-hash-label-keys require --scrape-output-dir to be set.")
		}
		if !scrapeHashEnabled {
			return errors.New("--scrape-hash-all-labels, --scrape-allow-plain-labels, and --scrape-hash-label-keys require --scrape-hash-names or --scrape-full-anonymization to be enabled.")
		}
	}

	if isMultiKueue {
		if len(opts.Extensions) > 0 || len(opts.ExtensionImages) > 0 {
			return errors.New("--extension and --extension-image currently support single-cluster chambers only and cannot be used with a MultiKueue scenario directory.")
		}
		if opts.SinglePod {
			return errors.New("--single-pod currently supports single-cluster chambers only and cannot be used with a MultiKueue scenario directory.")
		}
		return nil
	}

	var mkAddrFlags []string
	if strings.TrimSpace(opts.NamespacePrefix) != "" {
		mkAddrFlags = append(mkAddrFlags, "--namespace-prefix")
	}
	if opts.BasePort != nil {
		mkAddrFlags = append(mkAddrFlags, "--base-port")
	}
	if opts.BasePrometheusPort != nil {
		mkAddrFlags = append(mkAddrFlags, "--base-prometheus-port")
	}
	if opts.BaseRegistryPort != nil {
		mkAddrFlags = append(mkAddrFlags, "--base-registry-port")
	}
	var mkOtherFlags []string
	if strings.TrimSpace(opts.WorkerLostTimeout) != "" {
		mkOtherFlags = append(mkOtherFlags, "--worker-lost-timeout")
	}
	if strings.TrimSpace(opts.MultiKueueGCInterval) != "" {
		mkOtherFlags = append(mkOtherFlags, "--multikueue-gc-interval")
	}
	if opts.Cleanup && len(mkAddrFlags) > 0 {
		return fmt.Errorf(
			"%s requires a MultiKueue scenario directory (resolved '%s' is not a MultiKueue scenario directory); "+
				"refusing to fall back to single-chamber --cleanup. Pass the MultiKueue scenario directory explicitly.",
			strings.Join(mkAddrFlags, ", "), opts.ScenarioDir,
		)
	}
	allMKFlags := append(mkAddrFlags, mkOtherFlags...)
	if len(allMKFlags) > 0 {
		return fmt.Errorf(
			"%s can only be used with a MultiKueue scenario directory ('%s' is a single-chamber scenario).",
			strings.Join(allMKFlags, ", "), opts.ScenarioDir,
		)
	}
	return nil
}

func planSingleChamberRun(opts TestrunnerOptions) (*singleChamberPlan, error) {
	return planSingleChamberRunWithInCluster(opts, nil)
}

func planSingleChamberRunWithInCluster(opts TestrunnerOptions, workerCfg *InClusterWorkerConfig) (*singleChamberPlan, error) {
	common, err := parseCommonRunFlags(opts)
	if err != nil {
		return nil, err
	}

	extensions, err := chamber.LoadChamberExtensions(opts.Extensions, opts.ExtensionImages)
	if err != nil {
		return nil, err
	}
	acPolicy := chamber.MergeAdmissionCheckPolicies(extensions)
	var acPolicyPtr *chamber.ExtensionAdmissionCheckPolicy
	if acPolicy.IsActive() {
		acPolicyPtr = &acPolicy
	}

	skipInit := opts.SkipInitialOffset
	var intrOverride any
	if common.InterruptedDurationOverride != nil {
		intrOverride = common.InterruptedDurationOverride
	}
	bundle, err := LoadScenarioBundle(LoadScenarioOptions{
		ScenarioDir:                     opts.ScenarioDir,
		InfraPath:                       opts.InfraFile,
		WorkflowsPath:                   opts.WorkflowsFile,
		ExecutionTimePath:               opts.ExecutionTimeFile,
		Speedup:                         opts.Speedup,
		MinPodDurationSec:               common.MinPodDurationSec,
		InfinitePodDurationSec:          common.InfinitePodDurationSec,
		DefaultExecSec:                  common.DefaultExecSec,
		InitialWindowSec:                &common.InitialWindowSec,
		SkipInitialOffset:               &skipInit,
		PauseImageOverride:              opts.PauseImage,
		OverrideWorkloadNamespace:       strings.TrimSpace(opts.WorkloadNamespace),
		OverrideQueueingStrategy:        common.OverrideQueueingStrategy,
		OverrideCQFairSharingPreemption: opts.CQFairSharingPreemption,
		InfraPodsNamespace:              common.InfraPodsNamespace,
		InterruptedDurationMultiplier:   opts.InterruptedDurationMultiplier,
		InterruptedDurationOverride:     intrOverride,
		MissingDurationPolicy:           opts.MissingDurationPolicy,
		AdmissionCheckPolicy:            acPolicyPtr,
	})
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(opts.DisplayScenarioDir) != "" {
		bundle.ScenarioDir = strings.TrimSpace(opts.DisplayScenarioDir)
	}

	scCfg := bundle.KueueConfiguration
	ctrlCfg, err := ResolveChamberControllerConfig(opts, scCfg, common.MaxRunSeconds, false)
	if err != nil {
		return nil, err
	}
	if opts.SkipChamberDeploy && !opts.CleanupWorkloads && (HasCLIControllerOverride(opts, false) || scCfg != nil) {
		return nil, errors.New(
			"Scenario Kueue Configuration statements and controller config CLI flags (--fair-sharing-strategies, " +
				"--admission-fair-sharing*, --wait-for-pods-ready*, --kueue-feature-gates) cannot be combined with " +
				"--skip-chamber-deploy because Kueue's controller configuration is only applied when deploying a chamber.",
		)
	}

	scrapeInterval, autoScrapePlanned := resolveAutoScrapeInterval(opts, func() float64 {
		return PlannedReplaySeconds(bundle, opts.Speedup, common.MaxRunSeconds)
	})
	if workerCfg != nil {
		if strings.TrimSpace(workerCfg.ResolvedScrapeInterval) != "" {
			scrapeInterval = workerCfg.ResolvedScrapeInterval
		}
		autoScrapePlanned = workerCfg.AutoScrapePlannedSec
	}

	chamberOpts := chamber.ChamberOptions{
		ChamberNamespace:         opts.Namespace,
		WorkloadNamespace:        bundle.PrimaryWorkloadNamespace,
		APIServerPort:            opts.Port,
		PrometheusPort:           opts.PrometheusPort,
		ScrapeInterval:           scrapeInterval,
		RegistryPort:             opts.RegistryPort,
		RegistryMemoryLimit:      opts.RegistryMemoryLimit,
		ResourceProfile:          opts.ResourceProfile,
		APIServerResourceProfile: opts.APIServerResourceProfile,
		EtcdResourceProfile:      opts.EtcdResourceProfile,
		KueueResourceProfile:     opts.KueueResourceProfile,
		StrictFeatureGates:       opts.StrictFeatureGates,
		SinglePod:                opts.SinglePod,
		EnablePprof:              strings.TrimSpace(opts.PprofDir) != "",
		KueueImage:               opts.KueueImage,
		KueueBuildDir:            opts.KueueBuildDir,
		Extensions:               extensions,
		DeployDir:                opts.DeployDir,
		RootDir:                  opts.RootDir,
		HostKubeconfigPath:       opts.HostKubeconfigPath,
	}
	if workerCfg != nil {
		chamberOpts.InCluster = true
		chamberOpts.InClusterPKIDir = "/etc/kubernetes/pki"
		chamberOpts.KubeconfigOut = chamber.ChamberKubeconfigPath
		if workerCfg.InSinglePodContainer {
			chamberOpts.InClusterPrometheusURL = "http://127.0.0.1:9090"
		} else {
			chamberOpts.InClusterPrometheusURL = fmt.Sprintf("http://prometheus.%s.svc:9090", opts.Namespace)
		}
		if workerCfg.HostRegistryPort > 0 {
			rp := workerCfg.HostRegistryPort
			chamberOpts.RegistryPort = &rp
		}
	}
	ctrlCfg.ApplyToChamberOptions(&chamberOpts)
	mgr, err := chamber.NewChamberManager(chamberOpts)
	if err != nil {
		return nil, err
	}

	return &singleChamberPlan{
		Bundle:               bundle,
		ControllerCfg:        ctrlCfg,
		Mgr:                  mgr,
		MaxRunSeconds:        common.MaxRunSeconds,
		StatusIntervalSec:    common.StatusIntervalSec,
		AutoScrapePlannedSec: autoScrapePlanned,
		ScrapeInterval:       scrapeInterval,
	}, nil
}

func printSingleChamberDryRun(opts TestrunnerOptions, plan *singleChamberPlan, out io.Writer) {
	plan.Mgr.Close()
	var outlineFS *bool
	if !opts.SkipChamberDeploy {
		v := plan.ControllerCfg.EnableFairSharing
		outlineFS = &v
	}
	PrintDryRunOutput(
		out,
		plan.Bundle,
		ScenarioOutlineOptions{
			Speedup:               opts.Speedup,
			EnableFairSharing:     outlineFS,
			ReusedChamber:         opts.SkipChamberDeploy,
			WaitForPodsReady:      plan.ControllerCfg.WaitForPodsReady,
			FairSharingStrategies: plan.ControllerCfg.FairSharingStrategies,
			AdmissionFairSharing:  plan.ControllerCfg.AdmissionFairSharing,
			ConfigFromScenario:    plan.Bundle.KueueConfiguration != nil,
			Extensions:            plan.Mgr.Extensions,
		},
		plan.ScrapeInterval,
		plan.AutoScrapePlannedSec,
		opts.DryRunLimit,
	)
}
