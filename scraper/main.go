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
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	jobsetclientset "sigs.k8s.io/jobset/client-go/clientset/versioned"
	kueueclientset "sigs.k8s.io/kueue/client-go/clientset/versioned"
)

const (
	// EnvHashSalt configures a shared cross-cluster HMAC salt when --hash-names is enabled.
	EnvHashSalt = "KUEUE_OPTIMIZER_HASH_SALT"
	// EnvReadyFile configures an optional path where an atomic readiness marker is written
	// once initial t0 sync, log fsync, and initial watcher setup complete.
	EnvReadyFile = "KUEUE_OPTIMIZER_READY_FILE"
	// minHashSaltLength enforces minimum entropy for operator-supplied KUEUE_OPTIMIZER_HASH_SALT values.
	minHashSaltLength = 16
)

func parseIntervalArg(raw string) (time.Duration, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 60 * time.Second, nil
	}
	if secs, err := strconv.ParseFloat(raw, 64); err == nil {
		if math.IsNaN(secs) || math.IsInf(secs, 0) || secs <= 0 {
			return 0, fmt.Errorf("interval must be a finite number > 0, got %s", raw)
		}
		maxSecs := float64(math.MaxInt64 / int64(time.Second))
		if secs > maxSecs {
			return 0, fmt.Errorf("interval %s exceeds maximum duration", raw)
		}
		d := time.Duration(secs * float64(time.Second))
		if d <= 0 {
			return 0, fmt.Errorf("interval %s is too small (must be >= 1ns)", raw)
		}
		return d, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("invalid interval %q: %w", raw, err)
	}
	if d <= 0 {
		return 0, fmt.Errorf("interval must be > 0, got %s", d)
	}
	return d, nil
}

func buildRestConfig(kubeconfig string, qps float32, burst int) (*rest.Config, error) {
	if kubeconfig == "" {
		kubeconfig = os.Getenv("KUBECONFIG")
	}
	var (
		cfg *rest.Config
		err error
	)
	if kubeconfig != "" {
		cfg, err = clientcmd.BuildConfigFromFlags("", kubeconfig)
	} else {
		loadingRules := clientcmd.NewDefaultClientConfigLoadingRules()
		cfg, err = clientcmd.NewNonInteractiveDeferredLoadingClientConfig(
			loadingRules,
			&clientcmd.ConfigOverrides{},
		).ClientConfig()
		if err != nil {
			cfg, err = rest.InClusterConfig()
		}
	}
	if err != nil {
		return nil, err
	}
	cfg.QPS = qps
	cfg.Burst = burst
	return cfg, nil
}

type csvLabelsFlag []string

func (f *csvLabelsFlag) String() string {
	return strings.Join(*f, ",")
}

func (f *csvLabelsFlag) Set(raw string) error {
	for part := range strings.SplitSeq(raw, ",") {
		k := strings.ToLower(strings.TrimSpace(part))
		if k != "" && !slices.Contains(*f, k) {
			*f = append(*f, k)
		}
	}
	return nil
}

type allowPlainLabelsFlag struct {
	values []string
	set    bool
}

func (f *allowPlainLabelsFlag) String() string {
	return strings.Join(f.values, ",")
}

func (f *allowPlainLabelsFlag) Set(raw string) error {
	f.set = true
	for part := range strings.SplitSeq(raw, ",") {
		trimmed := strings.TrimSpace(part)
		if trimmed == "" {
			continue
		}
		if _, err := parseLabelAllowlistPattern(trimmed); err != nil {
			return fmt.Errorf("invalid --allow-plain-labels entry %q: %w", trimmed, err)
		}
		if !slices.Contains(f.values, trimmed) {
			f.values = append(f.values, trimmed)
		}
	}
	return nil
}

func canonicalPathForCheck(path string) string {
	cleaned := filepath.Clean(path)
	abs, err := filepath.Abs(cleaned)
	if err != nil {
		return cleaned
	}
	cur := abs
	var suffix []string
	for {
		if resolved, err := filepath.EvalSymlinks(cur); err == nil {
			for i := len(suffix) - 1; i >= 0; i-- {
				resolved = filepath.Join(resolved, suffix[i])
			}
			return filepath.Clean(resolved)
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return abs
		}
		suffix = append(suffix, filepath.Base(cur))
		cur = parent
	}
}

func isPathInsideDir(targetPath, dirPath string) bool {
	if strings.TrimSpace(targetPath) == "" || strings.TrimSpace(dirPath) == "" {
		return false
	}
	targetCanon := canonicalPathForCheck(targetPath)
	dirCanon := canonicalPathForCheck(dirPath)
	rel, err := filepath.Rel(dirCanon, targetCanon)
	if err != nil {
		return false
	}
	return rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(os.PathSeparator)))
}

func parseFlags(progName string, args []string, errOut io.Writer) (Config, float64, int, error) {
	var (
		kubeconfig          string
		clusterName         string
		intervalStr         string
		duration            time.Duration
		hashNames           bool
		sha256Names         bool
		fullAnonymization   bool
		strictAnonymization bool
		hashAllLabels       bool
		hashLabelKeys       bool
		allowPlainLabels    allowPlainLabelsFlag
		dictionaryFile      string
		leakReportFile      string
		pauseImage          string
		extraHashLabels     csvLabelsFlag
		outputDir           string
		sessionSubdir       bool
		checkReadyFile      string
		infraFile           string
		workflowsFile       string
		executionTimeFile   string
		kueueNamespace      string
		kueueConfigMap      string
		qps                 float64
		burst               int
	)

	// Use a dedicated FlagSet instead of flag.CommandLine because transitive Kubernetes
	// dependencies (sigs.k8s.io/controller-runtime/pkg/client/config) register -kubeconfig
	// on flag.CommandLine in init().
	fs := flag.NewFlagSet(progName, flag.ContinueOnError)
	if errOut != nil {
		fs.SetOutput(errOut)
	}
	fs.StringVar(&kubeconfig, "kubeconfig", "", "Path to kubeconfig file (defaults to $KUBECONFIG, ~/.kube/config, or in-cluster config)")
	fs.StringVar(&clusterName, "cluster-name", "", "Optional logical cluster name stamped onto scraped events (e.g. management, worker-01; never reads cloud/kubeconfig metadata)")
	fs.StringVar(&intervalStr, "interval", "60s", "Periodic scrape interval (e.g. 60s or 60; default 60s)")
	fs.StringVar(&intervalStr, "n", "60s", "Shorthand for --interval (periodic scrape interval, default 60s)")
	fs.DurationVar(&duration, "duration", 0, "Optional total run duration (e.g. 5m; 0 runs until interrupted)")
	fs.BoolVar(&hashNames, "hash-names", false, "Replace names of workloads, pods, jobs, jobsets, etc. and sensitive/workload label values with HMAC-SHA256 hashes (ephemeral per-run key or shared KUEUE_OPTIMIZER_HASH_SALT)")
	fs.BoolVar(&sha256Names, "sha256-names", false, "Alias for --hash-names")
	fs.BoolVar(&fullAnonymization, "full-anonymization", false, "Implies --hash-names and also anonymizes ClusterQueues, Cohorts, LocalQueues, ResourceFlavors, Nodes, Topologies, non-system Namespaces, and node hostname/nodepool/subnet/reservation-name label values (updating all workload/queue/node/topology/selector references)")
	fs.BoolVar(&strictAnonymization, "strict-anonymization", false, "Default-deny anonymization mode for external trace sharing: implies --full-anonymization and --hash-all-labels, hashes all non-allowlisted label values (including cloud.google.com/gke-np-default-subnet and Cohort names), hashes custom label/taint/toleration keys outside kubernetes.io/ and kueue.x-k8s.io/, hashes WorkloadPriorityClass/PriorityClass/RuntimeClass names, and emits a post-scrape leak report listing every remaining unhashed string outside standard Kubernetes/Kueue prefixes (incompatible with --extra-hash-labels)")
	fs.BoolVar(&hashAllLabels, "hash-all-labels", false, "Switch label anonymization to allowlist mode: anonymize values of all labels across every domain (including kubernetes.io, k8s.io, x-k8s.io) except minimal built-in control labels and --allow-plain-labels; fails the scrape if nodeAffinity Gt/Lt references a non-allowlisted key (requires --hash-names or --full-anonymization; incompatible with --extra-hash-labels)")
	fs.Var(&allowPlainLabels, "allow-plain-labels", "Comma-separated allowlist of label keys/patterns to keep plain in allowlist mode (implies --hash-all-labels; may be repeated). Entries must be an exact key ('pool', 'topology.kubernetes.io/zone'), an exact-domain wildcard ('<domain>/*', NO subdomains), or an explicit subdomain wildcard ('*.<domain>/*' or '*.<domain>/<name>')")
	fs.BoolVar(&hashLabelKeys, "hash-label-keys", false, "Implies --hash-all-labels and anonymizes both label keys ('k-<32-hex>') and values for every non-allowlisted label consistently across labels, selectors, affinities, taints, tolerations, ResourceFlavors, Topologies, TopologyAssignments, topologyKey, matchLabelKeys/mismatchLabelKeys, and label-key annotations (requires --hash-names or --full-anonymization; incompatible with --extra-hash-labels)")
	fs.StringVar(&dictionaryFile, "dictionary-file", "", "Optional output path writing '<anonymized> <original>' mappings for later deanonymization; resolved relative to the current working directory and must not reside inside --output-dir (requires --hash-names or --full-anonymization)")
	fs.StringVar(&leakReportFile, "leak-report-file", "", "Optional output path writing the post-scrape anonymization leak report (automatically generated and printed to stdout whenever --strict-anonymization is enabled)")
	fs.StringVar(&pauseImage, "pause-image", DefaultPauseImage, "Pause container image used to replace container command lines")
	fs.Var(&extraHashLabels, "extra-hash-labels", "Comma-separated additional list of label keys or <domain>/* patterns to hash in denylist mode when --hash-names or --full-anonymization is enabled (may be repeated; incompatible with --hash-all-labels/--allow-plain-labels/--hash-label-keys)")
	fs.StringVar(&outputDir, "output-dir", ".", "Directory where infra.json, workflows.json, and execution-time.json are created")
	fs.BoolVar(&sessionSubdir, "session-subdir", false, "Create a unique UTC timestamped subdirectory (scrape-YYYYMMDDTHHMMSSZ) inside --output-dir (and suffix --dictionary-file with the session name) for each run so Pod restarts or repeated runs on persistent volumes never truncate earlier traces or dictionaries")
	fs.StringVar(&checkReadyFile, "check-ready-file", "", "Probe whether the readiness marker file written via KUEUE_OPTIMIZER_READY_FILE exists and reports ready=true, then exit 0 (ready) or 1 (not ready); intended for Kubernetes readinessProbe on shell-less images")
	fs.StringVar(&infraFile, "infra-file", "infra.json", "Path (or filename in --output-dir) for infrastructure & pod scrape events")
	fs.StringVar(&workflowsFile, "workflows-file", "workflows.json", "Path (or filename in --output-dir) for workflow creation/update events")
	fs.StringVar(&executionTimeFile, "execution-time-file", "execution-time.json", "Path (or filename in --output-dir) for workload execution time events")
	fs.StringVar(&kueueNamespace, "kueue-namespace", DefaultKueueNamespace, "Namespace containing Kueue's controller ConfigMap (empty string disables Configuration scraping)")
	fs.StringVar(&kueueConfigMap, "kueue-configmap", DefaultKueueConfigMapName, "ConfigMap name holding Kueue's controller_manager_config.yaml (empty string disables Configuration scraping)")
	fs.Float64Var(&qps, "qps", 200.0, "Kubernetes API client QPS limit")
	fs.IntVar(&burst, "burst", 400, "Kubernetes API client burst limit")

	if err := fs.Parse(args); err != nil {
		return Config{}, 0, 0, err
	}

	if trimmedCheckReady := strings.TrimSpace(checkReadyFile); trimmedCheckReady != "" {
		return Config{CheckReadyFile: trimmedCheckReady}, qps, burst, nil
	}

	interval, err := parseIntervalArg(intervalStr)
	if err != nil {
		if errOut != nil {
			_, _ = fmt.Fprintf(errOut, "Invalid scrape interval: %v\n", err)
		}
		return Config{}, 0, 0, fmt.Errorf("invalid scrape interval: %w", err)
	}

	if duration < 0 {
		if errOut != nil {
			_, _ = fmt.Fprintf(errOut, "Invalid --duration %s: must be >= 0\n", duration)
		}
		return Config{}, 0, 0, fmt.Errorf("invalid --duration %s: must be >= 0", duration)
	}

	if math.IsNaN(qps) || math.IsInf(qps, 0) || qps <= 0 || qps > math.MaxFloat32 {
		if errOut != nil {
			_, _ = fmt.Fprintf(errOut, "Invalid --qps %v: must be a finite number > 0 and <= %g\n", qps, float64(math.MaxFloat32))
		}
		return Config{}, 0, 0, fmt.Errorf("invalid --qps %v: must be a finite number > 0 and <= %g", qps, float64(math.MaxFloat32))
	}
	if burst <= 0 {
		if errOut != nil {
			_, _ = fmt.Fprintf(errOut, "Invalid --burst %d: must be > 0\n", burst)
		}
		return Config{}, 0, 0, fmt.Errorf("invalid --burst %d: must be > 0", burst)
	}

	fullAnonEnabled := fullAnonymization || strictAnonymization
	hashEnabled := hashNames || sha256Names || fullAnonEnabled
	allowlistEnabled := hashAllLabels || hashLabelKeys || strictAnonymization || allowPlainLabels.set
	if len(extraHashLabels) > 0 && !hashEnabled {
		if errOut != nil {
			_, _ = fmt.Fprintln(errOut, "--extra-hash-labels requires --hash-names (or --full-anonymization) to be enabled")
		}
		return Config{}, 0, 0, fmt.Errorf("--extra-hash-labels requires --hash-names (or --full-anonymization) to be enabled")
	}
	if allowlistEnabled && !hashEnabled {
		if errOut != nil {
			_, _ = fmt.Fprintln(errOut, "--hash-all-labels, --allow-plain-labels, and --hash-label-keys require --hash-names (or --full-anonymization) to be enabled")
		}
		return Config{}, 0, 0, fmt.Errorf("--hash-all-labels, --allow-plain-labels, and --hash-label-keys require --hash-names (or --full-anonymization) to be enabled")
	}
	if len(extraHashLabels) > 0 && allowlistEnabled {
		if errOut != nil {
			_, _ = fmt.Fprintln(errOut, "--extra-hash-labels cannot be combined with --hash-all-labels, --allow-plain-labels, --hash-label-keys, or --strict-anonymization (choose either denylist or allowlist mode)")
		}
		return Config{}, 0, 0, fmt.Errorf("--extra-hash-labels cannot be combined with --hash-all-labels, --allow-plain-labels, --hash-label-keys, or --strict-anonymization")
	}

	trimmedDict := strings.TrimSpace(dictionaryFile)
	if trimmedDict != "" && !hashEnabled {
		if errOut != nil {
			_, _ = fmt.Fprintln(errOut, "--dictionary-file requires --hash-names (or --sha256-names) or --full-anonymization to be enabled")
		}
		return Config{}, 0, 0, fmt.Errorf("--dictionary-file requires --hash-names or --full-anonymization to be enabled")
	}

	resolveOutputPath := func(dir, file string) string {
		if filepath.IsAbs(file) || dir == "" || dir == "." {
			return file
		}
		return filepath.Join(dir, file)
	}

	effectiveOutputDir := outputDir
	if strings.TrimSpace(effectiveOutputDir) == "" {
		effectiveOutputDir = "."
	}
	infraPath := resolveOutputPath(outputDir, infraFile)
	workflowsPath := resolveOutputPath(outputDir, workflowsFile)
	execTimePath := resolveOutputPath(outputDir, executionTimeFile)
	resolvedDict := ""
	if trimmedDict != "" {
		var err error
		resolvedDict, err = validateDictionaryFilePath(trimmedDict)
		if err != nil {
			if errOut != nil {
				_, _ = fmt.Fprintln(errOut, err.Error())
			}
			return Config{}, 0, 0, err
		}
		if isPathInsideDir(resolvedDict, effectiveOutputDir) ||
			isPathInsideDir(resolvedDict, filepath.Dir(infraPath)) ||
			isPathInsideDir(resolvedDict, filepath.Dir(workflowsPath)) ||
			isPathInsideDir(resolvedDict, filepath.Dir(execTimePath)) {
			if errOut != nil {
				_, _ = fmt.Fprintf(errOut, "--dictionary-file (%s) must not reside inside --output-dir (%s) or trace output directories\n", resolvedDict, effectiveOutputDir)
			}
			return Config{}, 0, 0, fmt.Errorf("--dictionary-file (%s) must not reside inside --output-dir (%s) or trace output directories", resolvedDict, effectiveOutputDir)
		}
	}

	trimmedKueueNS := strings.TrimSpace(kueueNamespace)
	if trimmedKueueNS != "" {
		if errs := validation.IsDNS1123Label(trimmedKueueNS); len(errs) > 0 {
			msg := fmt.Sprintf("invalid --kueue-namespace %q: %s", trimmedKueueNS, strings.Join(errs, "; "))
			if errOut != nil {
				_, _ = fmt.Fprintln(errOut, msg)
			}
			return Config{}, 0, 0, errors.New(msg)
		}
	}
	trimmedKueueCM := strings.TrimSpace(kueueConfigMap)
	disableKueueConfig := trimmedKueueNS == "" || trimmedKueueCM == ""

	cfg := Config{
		Kubeconfig:          kubeconfig,
		ClusterName:         strings.TrimSpace(clusterName),
		Interval:            interval,
		Duration:            duration,
		HashNames:           hashEnabled,
		FullAnonymization:   fullAnonEnabled,
		StrictAnonymization: strictAnonymization,
		HashAllLabels:       allowlistEnabled,
		HashLabelKeys:       hashLabelKeys,
		AllowPlainLabels:    slices.Clone(allowPlainLabels.values),
		DictionaryFile:      resolvedDict,
		LeakReportFile:      strings.TrimSpace(leakReportFile),
		PauseImage:          pauseImage,
		ExtraHashLabels:     []string(extraHashLabels),
		OutputDir:           effectiveOutputDir,
		SessionSubdir:       sessionSubdir,
		InfraFile:           infraPath,
		WorkflowsFile:       workflowsPath,
		ExecutionTimeFile:   execTimePath,
		KueueNamespace:      trimmedKueueNS,
		KueueConfigMapName:  trimmedKueueCM,
		DisableKueueConfig:  disableKueueConfig,
	}
	return cfg, qps, burst, nil
}

// validateDictionaryFilePath verifies that a non-empty --dictionary-file argument names a file
// path rather than a directory or special path segment (".", "..", "/", or trailing separator),
// checking the raw value before filepath.Clean strips trailing separators or dot segments.
func validateDictionaryFilePath(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	sep := string(os.PathSeparator)
	if trimmed == "" ||
		strings.HasSuffix(trimmed, sep) ||
		strings.HasSuffix(trimmed, "/") ||
		strings.HasSuffix(trimmed, sep+".") ||
		strings.HasSuffix(trimmed, "/.") ||
		strings.HasSuffix(trimmed, sep+"..") ||
		strings.HasSuffix(trimmed, "/..") {
		return "", fmt.Errorf("--dictionary-file (%s) must be a file path, not a directory", trimmed)
	}
	cleaned := filepath.Clean(trimmed)
	base := filepath.Base(cleaned)
	if cleaned == "/" || cleaned == sep || base == "" || base == "." || base == ".." || base == "/" || base == sep {
		return "", fmt.Errorf("--dictionary-file (%s) must be a file path, not a directory", trimmed)
	}
	if info, err := os.Stat(cleaned); err == nil && info.IsDir() {
		return "", fmt.Errorf("--dictionary-file (%s) must be a file path, not a directory", cleaned)
	}
	return cleaned, nil
}

// applySessionSubdir creates a unique UTC timestamped subdirectory inside cfg.OutputDir
// when cfg.SessionSubdir is enabled, rebases trace output paths inside cfg.OutputDir into
// that session directory, and atomically reserves a session-suffixed cfg.DictionaryFile (when set)
// so Pod restarts never truncate earlier traces or overwrite earlier per-session dictionaries.
func applySessionSubdir(cfg *Config, now time.Time) error {
	if cfg == nil || !cfg.SessionSubdir {
		return nil
	}
	trimmedDict := strings.TrimSpace(cfg.DictionaryFile)
	cleanedDict := ""
	if trimmedDict != "" {
		var err error
		cleanedDict, err = validateDictionaryFilePath(trimmedDict)
		if err != nil {
			return err
		}
	}
	baseDir := strings.TrimSpace(cfg.OutputDir)
	if baseDir == "" {
		baseDir = "."
	}
	if err := os.MkdirAll(baseDir, 0o755); err != nil {
		return fmt.Errorf("create output directory %s: %w", baseDir, err)
	}
	prefix := "scrape-" + now.UTC().Format("20060102T150405Z")
	var sessionDir string
	var sessionName string
	for attempt := 0; attempt < 1000; attempt++ {
		name := prefix
		if attempt > 0 {
			name = fmt.Sprintf("%s-%d", prefix, attempt)
		}
		cand := filepath.Join(baseDir, name)
		err := os.Mkdir(cand, 0o755)
		if err == nil {
			sessionDir = cand
			sessionName = name
			break
		}
		if !errors.Is(err, os.ErrExist) {
			return fmt.Errorf("create session directory %s: %w", cand, err)
		}
	}
	if sessionDir == "" {
		return fmt.Errorf("failed to allocate unique session subdirectory under %s", baseDir)
	}
	rebase := func(path string) string {
		if path == "" || !isPathInsideDir(path, baseDir) {
			return path
		}
		rel, err := filepath.Rel(canonicalPathForCheck(baseDir), canonicalPathForCheck(path))
		if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(os.PathSeparator)) {
			return path
		}
		return filepath.Join(sessionDir, rel)
	}
	rebasedInfra := rebase(cfg.InfraFile)
	rebasedWorkflows := rebase(cfg.WorkflowsFile)
	rebasedExecTime := rebase(cfg.ExecutionTimeFile)
	sessionDict := cfg.DictionaryFile
	if cleanedDict != "" {
		cleanupSessionDir := func() {
			_ = os.Remove(sessionDir)
		}
		dictDir := filepath.Dir(cleanedDict)
		if dictDir != "" && dictDir != "." {
			if err := os.MkdirAll(dictDir, 0o755); err != nil {
				cleanupSessionDir()
				return fmt.Errorf("create dictionary directory %s: %w", dictDir, err)
			}
		} else {
			dictDir = "."
		}
		dictBase := filepath.Base(cleanedDict)
		ext := filepath.Ext(dictBase)
		stem := strings.TrimSuffix(dictBase, ext)
		if stem == "" {
			stem = dictBase
			ext = ""
		}
		var reservedDict string
		for attempt := 0; attempt < 1000; attempt++ {
			candName := fmt.Sprintf("%s-%s%s", stem, sessionName, ext)
			if attempt > 0 {
				candName = fmt.Sprintf("%s-%s-%d%s", stem, sessionName, attempt, ext)
			}
			cand := filepath.Join(dictDir, candName)
			f, openErr := os.OpenFile(cand, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
			if openErr == nil {
				if closeErr := f.Close(); closeErr != nil {
					_ = os.Remove(cand)
					cleanupSessionDir()
					return fmt.Errorf("close reserved session dictionary file %s: %w", cand, closeErr)
				}
				reservedDict = cand
				break
			}
			if !errors.Is(openErr, os.ErrExist) {
				cleanupSessionDir()
				return fmt.Errorf("reserve session dictionary path %s: %w", cand, openErr)
			}
		}
		if reservedDict == "" {
			cleanupSessionDir()
			return fmt.Errorf("failed to allocate unique session dictionary file alongside %s", cleanedDict)
		}
		sessionDict = reservedDict
	}
	cfg.InfraFile = rebasedInfra
	cfg.WorkflowsFile = rebasedWorkflows
	cfg.ExecutionTimeFile = rebasedExecTime
	cfg.DictionaryFile = sessionDict
	cfg.OutputDir = sessionDir
	return nil
}

// checkReadyMarkerFile validates that path is a regular non-symlink JSON readiness marker
// file containing {"ready": true}. Used by --check-ready-file for shell-less readinessProbes.
func checkReadyMarkerFile(path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		return fmt.Errorf("stat ready marker %s: %w", path, err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return fmt.Errorf("ready marker %s is not a regular file", path)
	}
	f, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("open ready marker %s: %w", path, err)
	}
	defer func() { _ = f.Close() }()
	raw, err := io.ReadAll(io.LimitReader(f, 64*1024))
	if err != nil {
		return fmt.Errorf("read ready marker %s: %w", path, err)
	}
	var marker struct {
		Ready bool `json:"ready"`
	}
	if err := json.Unmarshal(raw, &marker); err != nil {
		return fmt.Errorf("parse ready marker %s: %w", path, err)
	}
	if !marker.Ready {
		return fmt.Errorf("ready marker %s reports ready=false", path)
	}
	return nil
}

// applyEnvConfig reads optional environment variables (KUEUE_OPTIMIZER_HASH_SALT and
// KUEUE_OPTIMIZER_READY_FILE), validates salt hygiene/entropy, and populates cfg.
func applyEnvConfig(cfg *Config, getenv func(string) string, errOut io.Writer) error {
	if cfg == nil || getenv == nil {
		return nil
	}
	if rawSalt := getenv(EnvHashSalt); rawSalt != "" {
		if !cfg.HashNames && !cfg.FullAnonymization && !cfg.StrictAnonymization {
			if errOut != nil {
				_, _ = fmt.Fprintf(errOut, "WARN %s is set while --hash-names/--full-anonymization is disabled; ignoring shared salt\n", EnvHashSalt)
			}
		} else if len(cfg.HashSalt) == 0 {
			trimmed := strings.TrimSpace(rawSalt)
			if trimmed == "" {
				return fmt.Errorf("%s must not be whitespace-only", EnvHashSalt)
			}
			if len(trimmed) < minHashSaltLength {
				return fmt.Errorf("%s must be at least %d non-whitespace characters (e.g. openssl rand -hex 32)", EnvHashSalt, minHashSaltLength)
			}
			sum := sha256.Sum256([]byte(trimmed))
			cfg.HashSalt = sum[:]
			cfg.UsingSharedHashSalt = true
		}
	}
	if readyFile := strings.TrimSpace(getenv(EnvReadyFile)); readyFile != "" && cfg.ReadyFile == "" {
		cfg.ReadyFile = readyFile
	}
	return nil
}

func newBannerPolicyProbeHasher(cfg Config) SensitiveDataHasher {
	return NewSensitiveDataHasherWithOptions(HasherOptions{
		Salt:                []byte("banner-policy-probe-salt-0000000"),
		FullAnonymization:   cfg.FullAnonymization || cfg.StrictAnonymization,
		StrictAnonymization: cfg.StrictAnonymization,
		ExtraLabels:         cfg.ExtraHashLabels,
		LabelAllowlistMode:  cfg.HashAllLabels || len(cfg.AllowPlainLabels) > 0 || cfg.HashLabelKeys || cfg.StrictAnonymization,
		AllowPlainLabels:    cfg.AllowPlainLabels,
		HashLabelKeys:       cfg.HashLabelKeys,
	})
}

func joinEnglishList(items []string) string {
	switch len(items) {
	case 0:
		return ""
	case 1:
		return items[0]
	case 2:
		return items[0] + " and " + items[1]
	default:
		return strings.Join(items[:len(items)-1], ", ") + ", and " + items[len(items)-1]
	}
}

func formatBannerTopologyPlaintextLine(cfg Config, probe SensitiveDataHasher) string {
	hostnameHashed := cfg.FullAnonymization || probe.ShouldHashLabel("kubernetes.io/hostname")
	nodepoolHashed := probe.ShouldHashLabel("cloud.google.com/gke-nodepool")
	resvHashed := probe.ShouldHashLabel("cloud.google.com/reservation-name")
	regionHashed := probe.ShouldHashLabel("topology.kubernetes.io/region")
	zoneHashed := probe.ShouldHashLabel("topology.kubernetes.io/zone")

	var plainFields []string
	if !hostnameHashed {
		plainFields = append(plainFields, "Node.metadata.name")
	}
	if !nodepoolHashed {
		plainFields = append(plainFields, "cloud.google.com/gke-nodepool")
	}
	switch {
	case !regionHashed && !zoneHashed:
		plainFields = append(plainFields, "topology.kubernetes.io/{region,zone}")
	case !regionHashed:
		plainFields = append(plainFields, "topology.kubernetes.io/region")
	case !zoneHashed:
		plainFields = append(plainFields, "topology.kubernetes.io/zone")
	}
	plainFields = append(plainFields, "MultiKueueCluster.metadata.name")

	var hashedFields []string
	if hostnameHashed {
		hashedFields = append(hashedFields, "Node names", "kubernetes.io/hostname")
	}
	if nodepoolHashed {
		hashedFields = append(hashedFields, "cloud.google.com/gke-nodepool")
	}
	if resvHashed {
		hashedFields = append(hashedFields, "cloud.google.com/reservation-name")
	}
	switch {
	case regionHashed && zoneHashed:
		hashedFields = append(hashedFields, "topology.kubernetes.io/{region,zone}")
	case regionHashed:
		hashedFields = append(hashedFields, "topology.kubernetes.io/region")
	case zoneHashed:
		hashedFields = append(hashedFields, "topology.kubernetes.io/zone")
	}

	verb := "stay plaintext"
	if len(plainFields) == 1 {
		verb = "stays plaintext"
	}
	if len(hashedFields) == 0 {
		return fmt.Sprintf("  - Plaintext topology/infra fields    : %s %s (use --extra-hash-labels to hash additional labels)\n", joinEnglishList(plainFields), verb)
	}
	return fmt.Sprintf("  - Plaintext topology/infra fields    : %s %s; %s values are hashed (use --extra-hash-labels for additional labels)\n", joinEnglishList(plainFields), verb, joinEnglishList(hashedFields))
}

// PrintStartupBanner prints the exact scraping configuration, omitted fields,
// and SHA-256 name hashing behavior at startup.
func PrintStartupBanner(w io.Writer, cfg Config) {
	var b strings.Builder
	b.WriteString("================================================================================\n")
	b.WriteString("Kubernetes & Kueue Load Test Cluster Scraper\n")
	b.WriteString("================================================================================\n")
	if cfg.ClusterName != "" {
		b.WriteString(fmt.Sprintf("Cluster Name             : %s\n", cfg.ClusterName))
	}
	b.WriteString(fmt.Sprintf("Periodic Scrape Interval : %s\n", cfg.Interval))
	if cfg.Duration > 0 {
		b.WriteString(fmt.Sprintf("Run Duration Limit       : %s\n", cfg.Duration))
	} else {
		b.WriteString("Run Duration Limit       : until interrupted (SIGINT/SIGTERM)\n")
	}
	b.WriteString(fmt.Sprintf("Pause Container Image    : %s\n", cfg.PauseImage))
	if cfg.DisableKueueConfig {
		b.WriteString("Kueue Configuration Read : disabled (--kueue-namespace / --kueue-configmap empty)\n")
	}
	if len(cfg.ExtraHashLabels) > 0 {
		b.WriteString(fmt.Sprintf("Extra Hashed Labels      : %s\n", strings.Join(cfg.ExtraHashLabels, ", ")))
	}
	allowlistMode := cfg.HashAllLabels || cfg.HashLabelKeys || cfg.StrictAnonymization || len(cfg.AllowPlainLabels) > 0
	if allowlistMode {
		if len(cfg.AllowPlainLabels) > 0 {
			b.WriteString(fmt.Sprintf("Allow Plain Labels       : %s\n", strings.Join(cfg.AllowPlainLabels, ", ")))
		} else {
			b.WriteString("Allow Plain Labels       : <built-in control labels only>\n")
		}
	}
	b.WriteString("\n")
	b.WriteString("Output JSON Event Logs:\n")
	b.WriteString(fmt.Sprintf("  1. %-22s : Nodes, Namespaces, RuntimeClasses, PriorityClasses, Kueue Configuration, ClusterQueues, Cohorts, LocalQueues, ResourceFlavors, Topologies, WorkloadPriorityClasses, AdmissionChecks, MultiKueueConfigs, MultiKueueClusters (name/metadata only), and Scheduled/Running Pods\n", cfg.InfraFile))
	b.WriteString(fmt.Sprintf("  2. %-22s : Jobs, JobSets, LeaderWorkerSets, Kueue-managed Deployments, RayJobs, RayClusters, and standalone Kueue-managed Pods\n", cfg.WorkflowsFile))
	b.WriteString(fmt.Sprintf("  3. %-22s : Kueue Workload admission, partial execution (interrupted), and full execution (completed cleanly)\n", cfg.ExecutionTimeFile))
	if cfg.DictionaryFile != "" {
		b.WriteString(fmt.Sprintf("  *  %-22s : Deanonymization dictionary (<anonymized> <original> per line)\n", cfg.DictionaryFile))
	}
	b.WriteString("\n")
	b.WriteString("Objects Being Scraped:\n")
	b.WriteString("  - Namespace Scope                                        : Only namespaces matching Kueue's managedJobsNamespaceSelector (default: all except kube-system and the Kueue namespace) are scraped; other namespaces contribute only anonymous per-node usage totals\n")
	b.WriteString("  - Nodes (v1/Node)                                        : Sanitized scheduling-relevant spec & status (watch)\n")
	b.WriteString("  - Namespaces (v1/Namespace)                              : Sanitized object information without status (watch)\n")
	b.WriteString("  - RuntimeClasses (node.k8s.io/v1)                        : Sanitized object information without status (periodic)\n")
	b.WriteString("  - PriorityClasses (scheduling.k8s.io/v1)                 : Sanitized object information without description/status (periodic)\n")
	b.WriteString("  - Kueue Configuration (config.kueue.x-k8s.io/v1beta2)    : Scheduling policy only (including MultiKueue dispatcher/origin/timeouts; periodic)\n")
	b.WriteString("  - ClusterQueues (kueue.x-k8s.io/v1beta2)                 : Sanitized object information without status (watch)\n")
	b.WriteString("  - Cohorts (kueue.x-k8s.io/v1beta2)                       : Sanitized object information without status (watch)\n")
	b.WriteString("  - LocalQueues (kueue.x-k8s.io/v1beta2)                   : Sanitized object information without status (watch)\n")
	b.WriteString("  - ResourceFlavors (kueue.x-k8s.io/v1beta2)               : Sanitized object information without status (watch)\n")
	b.WriteString("  - Topologies (kueue.x-k8s.io/v1beta2)                    : Sanitized object information without status (watch)\n")
	b.WriteString("  - WorkloadPriorityClasses (kueue.x-k8s.io/v1beta2)       : Sanitized object information without status (watch)\n")
	b.WriteString("  - AdmissionChecks (kueue.x-k8s.io/v1beta2)               : Sanitized scheduling check spec (allowlisted MultiKueueConfig/ProvisioningRequestConfig refs only; Secret/ConfigMap/ClusterProfile and unknown refs stripped; no status; watch)\n")
	b.WriteString("  - MultiKueueConfigs (kueue.x-k8s.io/v1beta2)             : Worker cluster list without status (watch)\n")
	b.WriteString("  - MultiKueueClusters (kueue.x-k8s.io/v1beta2)            : Worker cluster name & sanitized metadata only (clusterSource & status stripped; Secrets/ClusterProfiles NEVER read; watch)\n")
	b.WriteString("  - Scheduled & Running Pods (v1/Pod)                      : Placement (nodeName), resource request, scheduling time, first notice time, and deletion time (watch)\n")
	b.WriteString("  - Workflow Creations/Updates (via watch)                 : Jobs, JobSets, LeaderWorkerSets, Kueue-managed Deployments, RayJobs, RayClusters, and standalone Kueue-managed Pods (recording creation time, LocalQueue name, and MultiKueue linkage)\n")
	b.WriteString("  - Kueue Workloads (kueue.x-k8s.io/v1beta2, watch)        : Admission timestamp, partial execution, full execution, and MultiKueue cluster assignment/nomination/origin linkage\n")
	b.WriteString("\n")
	b.WriteString("Information Omitted / Sanitized:\n")
	b.WriteString("  - Nodes (in infra.json):\n")
	b.WriteString("      * Retained spec/status: spec.{taints, unschedulable} and status.{capacity, allocatable, conditions, phase}\n")
	b.WriteString("      * Omitted: status.{images, addresses, nodeInfo, volumesInUse, volumesAttached, daemonEndpoints, config, runtimeHandlers, features}, spec.{providerID, podCIDR, podCIDRs, configSource}, metadata.managedFields, cloud/cluster-identifying labels, and disallowed/sensitive annotations (sensitive/--extra-hash-labels label values hashed when --hash-names or --full-anonymization is enabled)\n")
	b.WriteString("  - Queues, Topologies, MultiKueue CRs & Configuration (in infra.json):\n")
	b.WriteString("      * Omitted: all .status subresources, WorkloadPriorityClass/PriorityClass descriptions, Namespace spec.finalizers, metadata.managedFields, cloud/cluster-identifying labels, and disallowed/sensitive annotations\n")
	b.WriteString("      * MultiKueueCluster credentials/connections: spec.clusterSource (kubeConfig location/type & clusterProfileRef) and .status are ALWAYS stripped; Secrets, ClusterProfiles, tokens, and connection ConfigMaps are NEVER read, watched, or stored\n")
	b.WriteString("      * Kueue Configuration: multiKueue.clusterProfile (credentialsProviders, accessProviders, execConfig), TLS, webhook, metrics, leaderElection, and clientConnection settings are ALWAYS stripped\n")
	b.WriteString("  - Scheduled & Running Pods (in infra.json):\n")
	b.WriteString("      * Omitted: ALL fields except placement, resource request, scheduling time, first notice time, deletion time, and sanitized Kueue/MultiKueue linkage\n")
	b.WriteString("      * Specifically omitted: container specs/statuses, images, execution arguments, commands, secrets, volumes, annotations, and labels\n")
	b.WriteString("  - Workflow Objects (Jobs, JobSets, LeaderWorkerSets, Deployments, RayJobs, RayClusters, standalone Kueue Pods in workflows.json):\n")
	b.WriteString(fmt.Sprintf("      * Command line / container image : Replaced with pause container (%s) and command cleared\n", cfg.PauseImage))
	b.WriteString("      * Command line arguments         : Omitted (args, Ray entrypoint/runtimeEnvYAML/rayStartParams cleared)\n")
	b.WriteString("      * Probes & lifecycle hooks       : Omitted (livenessProbe, readinessProbe, startupProbe, lifecycle)\n")
	b.WriteString("      * Pod identity & network names   : Omitted (serviceAccountName, serviceAccount, hostname, hostnameOverride, subdomain, hostAliases, dnsConfig, evictionResponders, JobSet network.subdomain, RayCluster scaleStrategy/labelRefs/HeadService.status/loadBalancerClass)\n")
	b.WriteString("      * Volumes                        : Omitted (volumes, volumeMounts, volumeDevices, volumeClaimTemplates, volumeClaimPolicies)\n")
	b.WriteString("      * Secrets                        : Omitted (imagePullSecrets, secret volumes/env)\n")
	b.WriteString("      * Environment variables          : Omitted (env, envFrom)\n")
	b.WriteString("      * Annotations                    : Omitted unless domain is kubernetes.io, k8s.io, x-k8s.io, or kueue-optimizer.gke.io (excluding cluster.x-k8s.io/*, multicluster.x-k8s.io/*, chamber-internal hold/original-name keys, kubectl.kubernetes.io/last-applied-configuration, and raw kueue.x-k8s.io/multikueue-origin-uid)\n")
	b.WriteString("      * Labels                         : Cloud/cluster-identifying labels stripped; values hashed with HMAC-SHA256 (per-run key or shared KUEUE_OPTIMIZER_HASH_SALT) when --hash-names or --full-anonymization is enabled if key matches sensitive user label list (owner, team, customer, ...), workload-name labels, or --extra-hash-labels (across metadata, selectors, and pod/node affinities)\n")
	b.WriteString("      * Status & managedFields         : Omitted (stored as submitted to the cluster)\n")
	b.WriteString("\n")
	b.WriteString("SHA-256 Name Replacement & Label Hashing (HMAC-SHA256):\n")
	hashEnabled := cfg.HashNames || cfg.FullAnonymization || cfg.StrictAnonymization
	b.WriteString(fmt.Sprintf("  - Enabled                            : %t\n", hashEnabled))
	b.WriteString(fmt.Sprintf("  - Full Anonymization                 : %t\n", cfg.FullAnonymization || cfg.StrictAnonymization))
	if cfg.StrictAnonymization {
		b.WriteString("  - Strict Anonymization               : true (default-deny label values; custom label/taint/toleration keys outside kubernetes.io/ and kueue.x-k8s.io/ hashed; WorkloadPriorityClass/PriorityClass/RuntimeClass hashed; post-scrape leak report enabled)\n")
	}
	if allowlistMode {
		b.WriteString("  - Label Anonymization Mode           : allowlist (--hash-all-labels; all non-allowlisted labels across every domain hashed; nodeAffinity Gt/Lt requires allowlist)\n")
		if cfg.HashLabelKeys {
			b.WriteString("  - Hash Label Keys                    : true\n")
		} else if cfg.StrictAnonymization {
			b.WriteString("  - Hash Label Keys                    : custom keys outside kubernetes.io/ and kueue.x-k8s.io/\n")
		} else {
			b.WriteString("  - Hash Label Keys                    : false\n")
		}
	}
	if hashEnabled {
		if cfg.UsingSharedHashSalt {
			b.WriteString("  - Hash Salt Source                   : shared (KUEUE_OPTIMIZER_HASH_SALT)\n")
		} else {
			b.WriteString("  - Hash Salt Source                   : ephemeral per-run CSPRNG (256-bit)\n")
		}
	}
	if cfg.DictionaryFile != "" {
		b.WriteString(fmt.Sprintf("  - Deanonymization Dictionary         : %s (mode 0600; NOT printed to logs)\n", cfg.DictionaryFile))
	}
	if !hashEnabled {
		b.WriteString("  - Objects with SHA-256 hashed names  : (none — name replacement disabled; all object names stay plaintext)\n")
		b.WriteString("  - Plaintext topology/infra fields    : All topology and infra fields stay plaintext (hashing disabled)\n")
	} else {
		probeHasher := newBannerPolicyProbeHasher(cfg)
		if cfg.StrictAnonymization {
			b.WriteString("  - Objects with SHA-256 hashed names  : Workloads, Pods, Jobs, JobSets, LeaderWorkerSets, Deployments, RayJobs, RayClusters, ClusterQueues, Cohorts, LocalQueues, ResourceFlavors, Nodes, Topologies, non-system Namespaces, WorkloadPriorityClasses, non-system PriorityClasses, and RuntimeClasses\n")
			b.WriteString("  - Objects NEVER hashed (plain names) : AdmissionChecks, MultiKueueConfigs, MultiKueueClusters, built-in system PriorityClasses (system-cluster-critical, system-node-critical), and built-in system Namespaces (default, kube-system, kube-public, kube-node-lease, kueue-system, jobset-system, infra-pods)\n")
			b.WriteString("  - Plaintext topology/infra fields    : Only minimal built-in control labels and --allow-plain-labels stay plaintext (Node names, kubernetes.io/hostname, and cloud.google.com/gke-np-default-subnet are always hashed)\n")
		} else if cfg.FullAnonymization {
			b.WriteString("  - Objects with SHA-256 hashed names  : Workloads, Pods, Jobs, JobSets, LeaderWorkerSets, Deployments, RayJobs, RayClusters, ClusterQueues, Cohorts, LocalQueues, ResourceFlavors, Nodes, Topologies, and non-system Namespaces (plus queue/namespace/node/topology labels & selectors)\n")
			b.WriteString("  - Objects NEVER hashed (plain names) : WorkloadPriorityClasses, RuntimeClasses, PriorityClasses, AdmissionChecks, MultiKueueConfigs, MultiKueueClusters, and built-in system Namespaces (default, kube-system, kube-public, kube-node-lease, kueue-system, jobset-system, infra-pods)\n")
			if allowlistMode {
				b.WriteString("  - Plaintext topology/infra fields    : Only minimal built-in control labels and --allow-plain-labels stay plaintext (Node names and kubernetes.io/hostname are always hashed)\n")
			} else {
				b.WriteString(formatBannerTopologyPlaintextLine(cfg, probeHasher))
			}
		} else {
			nodesHashed := probeHasher.ShouldHashLabel("kubernetes.io/hostname")
			if nodesHashed {
				b.WriteString("  - Objects with SHA-256 hashed names  : Workloads, Pods, Jobs, JobSets, LeaderWorkerSets, Deployments, RayJobs, RayClusters, Nodes\n")
				b.WriteString("  - Objects NEVER hashed (plain names) : Namespaces, ClusterQueues, Cohorts, LocalQueues, ResourceFlavors, Topologies, WorkloadPriorityClasses, RuntimeClasses, PriorityClasses, AdmissionChecks, MultiKueueConfigs, MultiKueueClusters\n")
				if allowlistMode {
					b.WriteString("  - Plaintext topology/infra fields    : Only minimal built-in control labels and --allow-plain-labels stay plaintext across every domain (Node names and kubernetes.io/hostname are hashed unless kubernetes.io/hostname is in --allow-plain-labels)\n")
				} else {
					b.WriteString(formatBannerTopologyPlaintextLine(cfg, probeHasher))
				}
			} else {
				b.WriteString("  - Objects with SHA-256 hashed names  : Workloads, Pods, Jobs, JobSets, LeaderWorkerSets, Deployments, RayJobs, RayClusters\n")
				b.WriteString("  - Objects NEVER hashed (plain names) : Namespaces, Nodes, ClusterQueues, Cohorts, LocalQueues, ResourceFlavors, Topologies, WorkloadPriorityClasses, RuntimeClasses, PriorityClasses, AdmissionChecks, MultiKueueConfigs, MultiKueueClusters\n")
				if allowlistMode {
					b.WriteString("  - Plaintext topology/infra fields    : Only minimal built-in control labels and --allow-plain-labels stay plaintext across every domain (including kubernetes.io, k8s.io, x-k8s.io)\n")
				} else {
					b.WriteString(formatBannerTopologyPlaintextLine(cfg, probeHasher))
				}
			}
		}
	}
	if allowlistMode {
		if cfg.HashLabelKeys {
			b.WriteString("  - Hashed labels (when enabled)       : Both keys ('k-<32-hex>') and values ('h-<32-hex>') of every label not on the built-in control list or --allow-plain-labels\n")
		} else if cfg.StrictAnonymization {
			b.WriteString("  - Hashed labels (when enabled)       : Values ('h-<32-hex>') of every non-allowlisted label, plus keys ('k-<32-hex>') of all custom labels/taints/tolerations outside kubernetes.io/ and kueue.x-k8s.io/\n")
		} else {
			b.WriteString("  - Hashed label values (when enabled) : Values ('h-<32-hex>') of every label not on the built-in control list or --allow-plain-labels\n")
		}
	} else {
		b.WriteString("  - Hashed label values (when enabled) : Sensitive organizational labels (owner, team, customer, ...), workload-referencing labels, and --extra-hash-labels\n")
	}
	b.WriteString("================================================================================\n")
	_, _ = io.WriteString(w, b.String())
}

func runMain(args []string, stdout, stderr io.Writer, getenv func(string) string) int {
	progName := "cluster-scraper"
	var flagArgs []string
	if len(args) > 0 {
		progName = args[0]
		flagArgs = args[1:]
	}
	cfg, qps, burst, err := parseFlags(progName, flagArgs, stderr)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}

	if cfg.CheckReadyFile != "" {
		if err := checkReadyMarkerFile(cfg.CheckReadyFile); err != nil {
			_, _ = fmt.Fprintf(stderr, "Not ready: %v\n", err)
			return 1
		}
		return 0
	}

	if err := applyEnvConfig(&cfg, getenv, stderr); err != nil {
		_, _ = fmt.Fprintf(stderr, "Invalid environment configuration: %v\n", err)
		return 2
	}

	restCfg, err := buildRestConfig(cfg.Kubeconfig, float32(qps), burst)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "Failed to load Kubernetes client configuration: %v\n", err)
		return 1
	}

	kubeClient, err := kubernetes.NewForConfig(restCfg)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "Failed to create Kubernetes client: %v\n", err)
		return 1
	}
	kueueClient, err := kueueclientset.NewForConfig(restCfg)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "Failed to create Kueue client: %v\n", err)
		return 1
	}
	jobsetClient, err := jobsetclientset.NewForConfig(restCfg)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "Failed to create JobSet client: %v\n", err)
		return 1
	}
	dynamicClient, err := dynamic.NewForConfig(restCfg)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "Failed to create dynamic Kubernetes client: %v\n", err)
		return 1
	}

	if err := applySessionSubdir(&cfg, time.Now().UTC()); err != nil {
		_, _ = fmt.Fprintf(stderr, "Failed to create session output subdirectory: %v\n", err)
		return 1
	}

	// Print startup configuration, scraped objects, omitted fields, and SHA-256 hashing status.
	PrintStartupBanner(stdout, cfg)

	infraLog, err := NewJSONEventLog(cfg.InfraFile)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "Failed to initialize %s: %v\n", cfg.InfraFile, err)
		return 1
	}
	defer func() { _ = infraLog.Close() }()

	workflowsLog, err := NewJSONEventLog(cfg.WorkflowsFile)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "Failed to initialize %s: %v\n", cfg.WorkflowsFile, err)
		return 1
	}
	defer func() { _ = workflowsLog.Close() }()

	execTimeLog, err := NewJSONEventLog(cfg.ExecutionTimeFile)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "Failed to initialize %s: %v\n", cfg.ExecutionTimeFile, err)
		return 1
	}
	defer func() { _ = execTimeLog.Close() }()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if cfg.Duration > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, cfg.Duration)
		defer cancel()
	}

	scraper := NewScraper(
		cfg,
		kubeClient,
		kueueClient,
		jobsetClient,
		dynamicClient,
		infraLog,
		workflowsLog,
		execTimeLog,
	)

	if err := scraper.Run(ctx); err != nil {
		_, _ = fmt.Fprintf(stderr, "Scraper terminated with error: %v\n", err)
		return 1
	}

	if err := errors.Join(infraLog.Close(), workflowsLog.Close(), execTimeLog.Close()); err != nil {
		_, _ = fmt.Fprintf(stderr, "Failed to flush and close output event logs: %v\n", err)
		return 1
	}

	if cfg.StrictAnonymization || cfg.LeakReportFile != "" {
		leakRep, err := GenerateLeakReport(
			[]string{cfg.InfraFile, cfg.WorkflowsFile, cfg.ExecutionTimeFile},
			cfg.PauseImage,
		)
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "Failed to generate post-scrape leak report: %v\n", err)
			return 1
		}
		formatted := FormatLeakReport(leakRep)
		_, _ = io.WriteString(stdout, "\n"+formatted)
		if cfg.LeakReportFile != "" {
			if err := writeFileAtomic(cfg.LeakReportFile, []byte(formatted), 0o600); err != nil {
				_, _ = fmt.Fprintf(stderr, "Failed to write leak report %s: %v\n", cfg.LeakReportFile, err)
				return 1
			}
			_, _ = fmt.Fprintf(stdout, "Leak report saved to: %s\n", cfg.LeakReportFile)
		}
	}

	if cfg.DictionaryFile != "" {
		dictCount := DictionaryLen(scraper.hasher)
		_, _ = fmt.Fprintf(
			stdout,
			"\nScraper finished cleanly. Events recorded: %s=%d, %s=%d, %s=%d (dictionary=%s, entries=%d)\n",
			cfg.InfraFile, infraLog.Count(),
			cfg.WorkflowsFile, workflowsLog.Count(),
			cfg.ExecutionTimeFile, execTimeLog.Count(),
			cfg.DictionaryFile, dictCount,
		)
	} else {
		_, _ = fmt.Fprintf(
			stdout,
			"\nScraper finished cleanly. Events recorded: %s=%d, %s=%d, %s=%d\n",
			cfg.InfraFile, infraLog.Count(),
			cfg.WorkflowsFile, workflowsLog.Count(),
			cfg.ExecutionTimeFile, execTimeLog.Count(),
		)
	}
	return 0
}

func main() {
	os.Exit(runMain(os.Args, os.Stdout, os.Stderr, os.Getenv))
}
