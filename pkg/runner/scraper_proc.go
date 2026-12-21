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
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

const (
	// HashSaltEnv is the environment variable passed to cluster-scraper for deterministic name hashing.
	HashSaltEnv = "KUEUE_OPTIMIZER_HASH_SALT"
	// ReadyFileEnv is the environment variable pointing to the scraper t0 readiness marker file.
	ReadyFileEnv = "KUEUE_OPTIMIZER_READY_FILE"
	// MinHashSaltLen is the minimum required non-whitespace length for HashSaltEnv.
	MinHashSaltLen = 16
)

// ScraperOutputFiles lists trace/log filenames cleared before launching a cluster-scraper instance.
var ScraperOutputFiles = []string{"infra.json", "workflows.json", "execution-time.json", "scraper.log"}

// ScraperProcessHandle wraps one running cluster-scraper subprocess and its associated files.
type ScraperProcessHandle struct {
	OutputDir string
	Cmd       *exec.Cmd
	LogFile   *os.File
	ReadyFile string

	done     chan struct{}
	mu       sync.Mutex
	exited   bool
	exitCode int
	waitErr  error
}

// Exited reports whether the subprocess has exited, along with its exit code.
func (s *ScraperProcessHandle) Exited() (bool, int) {
	if s == nil {
		return true, 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.exited, s.exitCode
}

// Done returns a channel closed when the subprocess terminates.
func (s *ScraperProcessHandle) Done() <-chan struct{} {
	return s.done
}

// StartScraperOptions configures StartClusterScraper.
type StartScraperOptions struct {
	ScraperBin          string
	KubeconfigPath      string
	OutputDir           string
	IntervalSec         string
	HashNames           bool
	FullAnonymization   bool
	StrictAnonymization bool
	HashAllLabels       bool
	HashLabelKeys       bool
	AllowPlainLabels    []string
	DictionaryFile      string
	LeakReportFile      string
	ClusterName         string
	Env                 map[string]string
}

// ResolveScraperBinary returns the absolute path to cluster-scraper, failing with build instructions if missing.
func ResolveScraperBinary(rawPath string) (string, error) {
	absPath, err := filepath.Abs(rawPath)
	if err != nil {
		return "", fmt.Errorf("resolve cluster-scraper path %q: %w", rawPath, err)
	}
	info, err := os.Stat(absPath)
	if err != nil || info.IsDir() {
		return "", fmt.Errorf("cluster-scraper binary not found at %s; build it with 'make scraper-build'", absPath)
	}
	return absPath, nil
}

// ValidateHashSaltEnv validates optional KUEUE_OPTIMIZER_HASH_SALT, requiring >= 16 non-whitespace chars when set.
func ValidateHashSaltEnv(env map[string]string) (string, error) {
	var raw string
	var ok bool
	if env == nil {
		raw, ok = os.LookupEnv(HashSaltEnv)
	} else {
		raw, ok = env[HashSaltEnv]
	}
	if !ok {
		return "", nil
	}
	stripped := strings.TrimSpace(raw)
	if stripped == "" {
		return "", nil
	}
	if len(stripped) < MinHashSaltLen {
		return "", fmt.Errorf(
			"%s must be at least %d non-whitespace characters (got %d; e.g. openssl rand -hex 32)",
			HashSaltEnv, MinHashSaltLen, len(stripped),
		)
	}
	return stripped, nil
}

// SharedHashSaltEnv returns an environment map where several scrapers share the same KUEUE_OPTIMIZER_HASH_SALT.
func SharedHashSaltEnv(baseEnv map[string]string, enforceMinLength bool) (map[string]string, error) {
	env := make(map[string]string)
	if baseEnv == nil {
		for _, kv := range os.Environ() {
			if k, v, ok := strings.Cut(kv, "="); ok {
				env[k] = v
			}
		}
	} else {
		for k, v := range baseEnv {
			env[k] = v
		}
	}
	stripped := strings.TrimSpace(env[HashSaltEnv])
	if stripped != "" && enforceMinLength && len(stripped) < MinHashSaltLen {
		return nil, fmt.Errorf(
			"%s must be at least %d non-whitespace characters (got %d; e.g. openssl rand -hex 32)",
			HashSaltEnv, MinHashSaltLen, len(stripped),
		)
	}
	if stripped == "" {
		var buf [32]byte
		if _, err := rand.Read(buf[:]); err != nil {
			return nil, fmt.Errorf("generate random hash salt: %w", err)
		}
		stripped = hex.EncodeToString(buf[:])
	}
	env[HashSaltEnv] = stripped
	return env, nil
}

// ResolveAndValidateDictionaryPath resolves dictionaryFile and ensures it does not reside inside outputDir.
func ResolveAndValidateDictionaryPath(dictionaryFile, outputDir string) (string, error) {
	raw := strings.TrimSpace(dictionaryFile)
	if raw == "" {
		return "", errors.New("dictionary_file must not be empty")
	}
	dictPath, err := filepath.Abs(raw)
	if err != nil {
		return "", err
	}
	outResolved, err := filepath.Abs(outputDir)
	if err != nil {
		return "", err
	}
	rel, err := filepath.Rel(outResolved, dictPath)
	if err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf(
			"--scrape-dictionary-file (%s) must not reside inside --scrape-output-dir (%s)",
			dictPath, outResolved,
		)
	}
	if info, statErr := os.Stat(dictPath); statErr == nil && info.IsDir() {
		return "", fmt.Errorf("--scrape-dictionary-file (%s) must be a file path, not an existing directory", dictPath)
	}
	return dictPath, nil
}

func deriveMultiKueueSuffixedPath(basePath, baseLabel, clusterKey string) (string, error) {
	rawBase := strings.TrimSpace(basePath)
	if rawBase == "" {
		return "", fmt.Errorf("%s must not be empty", baseLabel)
	}
	cleanKey := strings.TrimSpace(clusterKey)
	if cleanKey == "" {
		return "", errors.New("cluster_key must not be empty")
	}
	resolved, err := filepath.Abs(rawBase)
	if err != nil {
		return "", err
	}
	ext := filepath.Ext(resolved)
	base := filepath.Base(resolved)
	stem := strings.TrimSuffix(base, ext)
	return filepath.Join(filepath.Dir(resolved), fmt.Sprintf("%s.%s%s", stem, cleanKey, ext)), nil
}

// MultiKueueClusterDictionaryPath derives a per-cluster dictionary path next to baseDictionary.
func MultiKueueClusterDictionaryPath(baseDictionary, clusterKey string) (string, error) {
	return deriveMultiKueueSuffixedPath(baseDictionary, "base_dictionary", clusterKey)
}

// MultiKueueClusterLeakReportPath derives a per-cluster anonymization leak-report path next to baseLeakReport.
func MultiKueueClusterLeakReportPath(baseLeakReport, clusterKey string) (string, error) {
	return deriveMultiKueueSuffixedPath(baseLeakReport, "base_leak_report", clusterKey)
}

// StartClusterScraper clears stale trace files in OutputDir and starts one cluster-scraper subprocess.
func StartClusterScraper(opts StartScraperOptions) (*ScraperProcessHandle, error) {
	allowEntries := make([]string, 0, len(opts.AllowPlainLabels))
	for _, entry := range opts.AllowPlainLabels {
		if trimmed := strings.TrimSpace(entry); trimmed != "" {
			allowEntries = append(allowEntries, trimmed)
		}
	}
	allowlistRequested := opts.HashAllLabels || opts.HashLabelKeys || len(opts.AllowPlainLabels) > 0
	hashAny := opts.HashNames || opts.FullAnonymization || opts.StrictAnonymization
	if allowlistRequested && !hashAny {
		return nil, errors.New(
			"--scrape-hash-all-labels, --scrape-allow-plain-labels, and --scrape-hash-label-keys " +
				"require --scrape-hash-names, --scrape-full-anonymization, or --scrape-strict-anonymization",
		)
	}
	dictPath := ""
	if strings.TrimSpace(opts.DictionaryFile) != "" {
		if !hashAny {
			return nil, errors.New("--scrape-dictionary-file requires --scrape-hash-names, --scrape-full-anonymization, or --scrape-strict-anonymization")
		}
		var err error
		dictPath, err = ResolveAndValidateDictionaryPath(opts.DictionaryFile, opts.OutputDir)
		if err != nil {
			return nil, err
		}
	}

	if err := os.MkdirAll(opts.OutputDir, 0o755); err != nil {
		return nil, err
	}
	for _, stale := range ScraperOutputFiles {
		_ = os.Remove(filepath.Join(opts.OutputDir, stale))
	}
	if dictPath != "" {
		if err := os.MkdirAll(filepath.Dir(dictPath), 0o755); err != nil {
			return nil, err
		}
		_ = os.Remove(dictPath)
	}

	args := []string{
		"--kubeconfig", opts.KubeconfigPath,
		"--output-dir", opts.OutputDir,
		"--interval", opts.IntervalSec,
		"--qps", "500",
		"--burst", "1000",
	}
	if opts.ClusterName != "" {
		args = append(args, "--cluster-name", opts.ClusterName)
	}
	if opts.StrictAnonymization {
		args = append(args, "--strict-anonymization")
	} else if opts.FullAnonymization {
		args = append(args, "--full-anonymization")
	} else if opts.HashNames {
		args = append(args, "--hash-names")
	}
	if opts.HashAllLabels || (len(opts.AllowPlainLabels) > 0 && len(allowEntries) == 0 && !opts.HashLabelKeys) {
		args = append(args, "--hash-all-labels")
	}
	if opts.HashLabelKeys {
		args = append(args, "--hash-label-keys")
	}
	for _, entry := range allowEntries {
		args = append(args, "--allow-plain-labels", entry)
	}
	if dictPath != "" {
		args = append(args, "--dictionary-file", dictPath)
	}
	if lr := strings.TrimSpace(opts.LeakReportFile); lr != "" {
		if err := os.MkdirAll(filepath.Dir(lr), 0o755); err != nil {
			return nil, err
		}
		_ = os.Remove(lr)
		args = append(args, "--leak-report-file", lr)
	}

	readyTmp, err := os.CreateTemp("", "kueue-optimizer-scraper-ready-*.ready")
	if err != nil {
		return nil, fmt.Errorf("create scraper ready marker: %w", err)
	}
	readyFile := readyTmp.Name()
	_ = readyTmp.Close()

	childEnvMap := make(map[string]string)
	if opts.Env == nil {
		for _, kv := range os.Environ() {
			if k, v, ok := strings.Cut(kv, "="); ok {
				childEnvMap[k] = v
			}
		}
	} else {
		for k, v := range opts.Env {
			childEnvMap[k] = v
		}
	}
	if rawSalt, exists := childEnvMap[HashSaltEnv]; exists {
		stripped := strings.TrimSpace(rawSalt)
		if stripped != "" {
			if hashAny && len(stripped) < MinHashSaltLen {
				_ = os.Remove(readyFile)
				return nil, fmt.Errorf(
					"%s must be at least %d non-whitespace characters (got %d; e.g. openssl rand -hex 32)",
					HashSaltEnv, MinHashSaltLen, len(stripped),
				)
			}
			childEnvMap[HashSaltEnv] = stripped
		} else {
			delete(childEnvMap, HashSaltEnv)
		}
	}
	childEnvMap[ReadyFileEnv] = readyFile

	childEnv := make([]string, 0, len(childEnvMap))
	for k, v := range childEnvMap {
		childEnv = append(childEnv, k+"="+v)
	}

	logPath := filepath.Join(opts.OutputDir, "scraper.log")
	logFH, err := os.Create(logPath)
	if err != nil {
		_ = os.Remove(readyFile)
		return nil, fmt.Errorf("open scraper log %s: %w", logPath, err)
	}

	cmd := exec.Command(opts.ScraperBin, args...)
	cmd.Stdout = logFH
	cmd.Stderr = logFH
	cmd.Env = childEnv
	if err := cmd.Start(); err != nil {
		_ = logFH.Close()
		_ = os.Remove(readyFile)
		return nil, fmt.Errorf("start cluster-scraper: %w", err)
	}

	handle := &ScraperProcessHandle{
		OutputDir: opts.OutputDir,
		Cmd:       cmd,
		LogFile:   logFH,
		ReadyFile: readyFile,
		done:      make(chan struct{}),
	}
	go func() {
		waitErr := cmd.Wait()
		code := 0
		if waitErr != nil {
			var exitErr *exec.ExitError
			if errors.As(waitErr, &exitErr) {
				code = exitCodeFromExitError(exitErr)
			} else {
				code = 1
			}
		}
		handle.mu.Lock()
		handle.exited = true
		handle.exitCode = code
		handle.waitErr = waitErr
		handle.mu.Unlock()
		close(handle.done)
	}()
	return handle, nil
}

func isReadyFilePopulated(readyFile string) bool {
	if readyFile == "" {
		return false
	}
	info, err := os.Stat(readyFile)
	if err != nil || info.IsDir() {
		return false
	}
	return info.Size() > 0
}

// WaitForScraperT0Barrier waits until cluster-scraper finishes its initial t0 List+ScrapeOnce sync.
func WaitForScraperT0Barrier(
	ctx context.Context,
	handle *ScraperProcessHandle,
	expectedNodes, expectedCQs, expectedMultiKueueClusters int,
	timeout time.Duration,
) error {
	return waitForScraperT0Barrier(ctx, handle, expectedNodes, expectedCQs, expectedMultiKueueClusters, timeout, 7500*time.Millisecond)
}

func waitForScraperT0Barrier(
	ctx context.Context,
	handle *ScraperProcessHandle,
	expectedNodes, expectedCQs, expectedMultiKueueClusters int,
	timeout, jsonlFallbackQuiescence time.Duration,
) error {
	if timeout <= 0 {
		timeout = 45 * time.Second
	}
	infraPath := filepath.Join(handle.OutputDir, "infra.json")
	expectedByKind := map[string]int{
		"Node":              max(0, expectedNodes),
		"ClusterQueue":      max(0, expectedCQs),
		"MultiKueueCluster": max(0, expectedMultiKueueClusters),
	}
	allZeroExpected := expectedByKind["Node"] == 0 &&
		expectedByKind["ClusterQueue"] == 0 &&
		expectedByKind["MultiKueueCluster"] == 0

	counts := map[string]int{
		"Node":              0,
		"ClusterQueue":      0,
		"MultiKueueCluster": 0,
	}
	totalEvents := 0
	var fileOffset int64
	lastGrowth := time.Now()

	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if ctx != nil && ctx.Err() != nil {
			return ctx.Err()
		}
		if exited, rc := handle.Exited(); exited {
			return fmt.Errorf(
				"cluster-scraper exited prematurely with code %d; inspect %s",
				rc, filepath.Join(handle.OutputDir, "scraper.log"),
			)
		}
		if isReadyFilePopulated(handle.ReadyFile) {
			return nil
		}
		if info, err := os.Stat(infraPath); err == nil && !info.IsDir() {
			curSize := info.Size()
			if curSize < fileOffset {
				fileOffset = 0
				for k := range counts {
					counts[k] = 0
				}
				totalEvents = 0
			}
			if curSize > fileOffset {
				if f, openErr := os.Open(infraPath); openErr == nil {
					if _, seekErr := f.Seek(fileOffset, 0); seekErr == nil {
						rawChunk := make([]byte, curSize-fileOffset)
						n, _ := f.Read(rawChunk)
						rawChunk = rawChunk[:n]
						var consumed int64
						pos := 0
						for pos < len(rawChunk) {
							nl := bytes.IndexAny(rawChunk[pos:], "\n\r")
							var lineBytes []byte
							hasLineEnd := false
							if nl >= 0 {
								end := pos + nl + 1
								if rawChunk[pos+nl] == '\r' && end < len(rawChunk) && rawChunk[end] == '\n' {
									end++
								}
								lineBytes = rawChunk[pos:end]
								pos = end
								hasLineEnd = true
							} else {
								lineBytes = rawChunk[pos:]
								pos = len(rawChunk)
							}
							trimmed := strings.TrimSpace(string(lineBytes))
							if trimmed == "" {
								consumed += int64(len(lineBytes))
								continue
							}
							var ev struct {
								EventType any             `json:"eventType"`
								Payload   json.RawMessage `json:"payload"`
							}
							if err := json.Unmarshal([]byte(trimmed), &ev); err != nil {
								if hasLineEnd {
									consumed += int64(len(lineBytes))
									continue
								}
								break
							}
							consumed += int64(len(lineBytes))
							evType := schema.FormatScalar(ev.EventType)
							if evType != "" && evType != "New" {
								continue
							}
							totalEvents++
							if len(ev.Payload) > 0 {
								var payload struct {
									Kind any `json:"kind"`
								}
								if json.Unmarshal(ev.Payload, &payload) == nil {
									kind := schema.FormatScalar(payload.Kind)
									if _, tracked := counts[kind]; tracked {
										counts[kind]++
									}
								}
							}
						}
						if consumed > 0 {
							fileOffset += consumed
							lastGrowth = time.Now()
						}
					}
					_ = f.Close()
				}
			}

			countsMet := counts["Node"] >= expectedByKind["Node"] &&
				counts["ClusterQueue"] >= expectedByKind["ClusterQueue"] &&
				counts["MultiKueueCluster"] >= expectedByKind["MultiKueueCluster"]
			if (!allZeroExpected || totalEvents > 0) && countsMet {
				if time.Since(lastGrowth) >= jsonlFallbackQuiescence {
					return nil
				}
			}
		}
		var ctxDone <-chan struct{}
		if ctx != nil {
			ctxDone = ctx.Done()
		}
		select {
		case <-ctxDone:
			return ctx.Err()
		case <-handle.Done():
		case <-time.After(100 * time.Millisecond):
		}
	}
	return fmt.Errorf("timed out after %.0fs waiting for cluster-scraper t0 barrier in %s", timeout.Seconds(), handle.OutputDir)
}

// StopClusterScrapers sends SIGTERM to all scrapers so they flush traces, escalating to SIGKILL after grace.
// Context cancellation short-circuits the settle and grace waits so forced teardown stays responsive.
func StopClusterScrapers(ctx context.Context, scrapers []*ScraperProcessHandle, settle, grace time.Duration) {
	if len(scrapers) == 0 {
		return
	}
	if settle > 0 {
		_ = schema.SleepContext(ctx, settle)
	}
	for _, s := range scrapers {
		if s == nil || s.Cmd == nil || s.Cmd.Process == nil {
			continue
		}
		if exited, _ := s.Exited(); !exited {
			_ = s.Cmd.Process.Signal(syscall.SIGTERM)
		}
	}
	if grace < 0 {
		grace = 0
	}
	var ctxDone <-chan struct{}
	if ctx != nil {
		ctxDone = ctx.Done()
	}
	deadline := time.Now().Add(grace)
	var needsKill []*ScraperProcessHandle
	for _, s := range scrapers {
		if s == nil {
			continue
		}
		if exited, _ := s.Exited(); exited {
			continue
		}
		if ctx != nil && ctx.Err() != nil {
			needsKill = append(needsKill, s)
			continue
		}
		rem := time.Until(deadline)
		if rem <= 0 {
			needsKill = append(needsKill, s)
			continue
		}
		timer := time.NewTimer(rem)
		select {
		case <-s.Done():
			timer.Stop()
		case <-ctxDone:
			timer.Stop()
			needsKill = append(needsKill, s)
		case <-timer.C:
			needsKill = append(needsKill, s)
		}
	}

	var killed []*ScraperProcessHandle
	for _, s := range needsKill {
		if exited, _ := s.Exited(); !exited && s.Cmd != nil && s.Cmd.Process != nil {
			_ = s.Cmd.Process.Kill()
			killed = append(killed, s)
		}
	}
	if len(killed) > 0 {
		killDeadline := time.Now().Add(5 * time.Second)
		for _, s := range killed {
			rem := time.Until(killDeadline)
			if rem <= 0 {
				break
			}
			timer := time.NewTimer(rem)
			select {
			case <-s.Done():
				timer.Stop()
			case <-timer.C:
			}
		}
	}

	for _, s := range scrapers {
		if s == nil {
			continue
		}
		if s.LogFile != nil {
			_ = s.LogFile.Close()
		}
		if s.ReadyFile != "" {
			_ = os.Remove(s.ReadyFile)
		}
	}
}

// CheckScraperExitCodes returns an error if any stopped cluster-scraper exited with a non-zero code.
func CheckScraperExitCodes(scrapers []*ScraperProcessHandle) error {
	var failures []string
	for _, s := range scrapers {
		if s == nil {
			continue
		}
		exited, rc := s.Exited()
		if !exited || rc == 0 {
			continue
		}
		logPath := filepath.Join(s.OutputDir, "scraper.log")
		detail := ""
		if raw, err := os.ReadFile(logPath); err == nil {
			rawLines := strings.Split(string(raw), "\n")
			var lines []string
			for _, ln := range rawLines {
				if trimmed := strings.TrimSpace(ln); trimmed != "" {
					lines = append(lines, trimmed)
				}
			}
			for i := len(lines) - 1; i >= 0; i-- {
				low := strings.ToLower(lines[i])
				if strings.Contains(low, "terminated with error") || strings.Contains(low, "error") {
					detail = fmt.Sprintf(" (%s)", lines[i])
					break
				}
			}
			if detail == "" && len(lines) > 0 {
				detail = fmt.Sprintf(" (%s)", lines[len(lines)-1])
			}
		}
		failures = append(failures, fmt.Sprintf("cluster-scraper (%s) exited with code %d%s; inspect %s", s.OutputDir, rc, detail, logPath))
	}
	if len(failures) > 0 {
		return errors.New(strings.Join(failures, "; "))
	}
	return nil
}
