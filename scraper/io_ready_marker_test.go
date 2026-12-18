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
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/watch"
	kubefake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

func TestRunPropagatesOutputLogWriteSyncAndCloseIOErrors(t *testing.T) {
	t.Run("mid-run watch write error triggers cancelRun and aborts Run promptly", func(t *testing.T) {
		kubeClient := kubefake.NewSimpleClientset()
		fw := watch.NewFake()
		watchReady := make(chan struct{})
		var readyOnce sync.Once
		kubeClient.PrependWatchReactor("nodes", func(action k8stesting.Action) (bool, watch.Interface, error) {
			readyOnce.Do(func() { close(watchReady) })
			return true, fw, nil
		})

		s := newTestScraper(t, Config{Interval: time.Hour}, kubeClient, nil, nil)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		runDone := make(chan error, 1)
		go func() {
			runDone <- s.Run(ctx)
		}()

		select {
		case <-watchReady:
		case err := <-runDone:
			t.Fatalf("Run exited prematurely during startup before watchers became live: %v", err)
		case <-ctx.Done():
			t.Fatalf("timed out waiting for node watcher to start")
		}

		if err := s.ioError(); err != nil {
			t.Fatalf("expected healthy startup with nil ioError, got %v", err)
		}

		// Break infraLog fd ONLY after startup succeeded and watchers are live.
		s.infraLog.mu.Lock()
		closeErr := s.infraLog.file.Close()
		s.infraLog.mu.Unlock()
		if closeErr != nil {
			t.Fatalf("close underlying infraLog fd: %v", closeErr)
		}

		// Emit a live watch event; the resulting Append failure must call cancelRun() and abort Run().
		fw.Add(testNode("node-io-fail", withNodeRV("10"), withNodePhase("Running")))

		select {
		case err := <-runDone:
			if err == nil {
				t.Fatalf("expected Run to return non-nil I/O error when mid-run watch write fails, got nil")
			}
			if ctx.Err() != nil {
				t.Fatalf("expected Run to abort via internal cancelRun before parent ctx expired, got ctx.Err()=%v", ctx.Err())
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("Run did not abort promptly after mid-run watch write failure")
		}
	})

	t.Run("post-startup shutdown syncLogs error propagates from Run", func(t *testing.T) {
		kubeClient := kubefake.NewSimpleClientset()
		fw := watch.NewFake()
		watchReady := make(chan struct{})
		var readyOnce sync.Once
		kubeClient.PrependWatchReactor("nodes", func(action k8stesting.Action) (bool, watch.Interface, error) {
			readyOnce.Do(func() { close(watchReady) })
			return true, fw, nil
		})

		s := newTestScraper(t, Config{Interval: time.Hour}, kubeClient, nil, nil)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		runDone := make(chan error, 1)
		go func() {
			runDone <- s.Run(ctx)
		}()

		select {
		case <-watchReady:
		case err := <-runDone:
			t.Fatalf("Run exited prematurely during startup before watchers became live: %v", err)
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting for node watcher to start")
		}

		if err := s.ioError(); err != nil {
			t.Fatalf("expected healthy startup with nil ioError, got %v", err)
		}

		// Break execTimeLog fd after startup succeeded, right before cancelling ctx so shutdown syncLogs() fails.
		s.execTimeLog.mu.Lock()
		closeErr := s.execTimeLog.file.Close()
		s.execTimeLog.mu.Unlock()
		if closeErr != nil {
			t.Fatalf("close underlying execTimeLog fd: %v", closeErr)
		}

		cancel()

		select {
		case err := <-runDone:
			if err == nil {
				t.Fatalf("expected Run to return non-nil I/O error when shutdown syncLogs fails, got nil")
			}
			if !strings.Contains(err.Error(), "sync") {
				t.Fatalf("expected shutdown sync error mentioning sync, got: %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("Run did not exit promptly after context cancellation")
		}
	})

	t.Run("JSONEventLog Close returns underlying sync/close error", func(t *testing.T) {
		logPath := filepath.Join(t.TempDir(), "close-err.json")
		l, err := NewJSONEventLog(logPath)
		if err != nil {
			t.Fatalf("NewJSONEventLog: %v", err)
		}
		// Close underlying fd so JSONEventLog.Close() hits both Sync() and Close() OS errors.
		if err := l.file.Close(); err != nil {
			t.Fatalf("close underlying fd: %v", err)
		}
		if err := l.Close(); err == nil {
			t.Fatalf("expected JSONEventLog.Close() to return non-nil error on broken fd")
		}
		if l.Err() == nil {
			t.Fatalf("expected JSONEventLog.Err() to record close error")
		}
		// Subsequent Close() is idempotent.
		if err := l.Close(); err != nil {
			t.Fatalf("expected second Close() to be nil, got %v", err)
		}
	})
}

func TestSessionSubdirAndCollisionHandling(t *testing.T) {
	baseDir := t.TempDir()
	extExec := filepath.Join(t.TempDir(), "custom-exec.json")
	dictPath := filepath.Join(t.TempDir(), "dict.txt")
	var stderr bytes.Buffer

	cfg1, _, _, err := parseFlags("cluster-scraper", []string{
		"--output-dir", baseDir,
		"--session-subdir",
		"--execution-time-file", extExec,
		"--hash-names",
		"--dictionary-file", dictPath,
	}, &stderr)
	if err != nil {
		t.Fatalf("parseFlags failed: %v (stderr=%s)", err, stderr.String())
	}
	if !cfg1.SessionSubdir || cfg1.OutputDir != baseDir {
		t.Fatalf("expected SessionSubdir=true OutputDir=%q, got SessionSubdir=%v OutputDir=%q", baseDir, cfg1.SessionSubdir, cfg1.OutputDir)
	}

	ts := time.Date(2026, 12, 9, 15, 30, 0, 0, time.UTC)
	if err := applySessionSubdir(&cfg1, ts); err != nil {
		t.Fatalf("applySessionSubdir #1 failed: %v", err)
	}
	wantDir1 := filepath.Join(baseDir, "scrape-20261209T153000Z")
	if cfg1.OutputDir != wantDir1 {
		t.Fatalf("OutputDir = %q, want %q", cfg1.OutputDir, wantDir1)
	}
	if cfg1.InfraFile != filepath.Join(wantDir1, "infra.json") {
		t.Errorf("InfraFile = %q, want %q", cfg1.InfraFile, filepath.Join(wantDir1, "infra.json"))
	}
	if cfg1.WorkflowsFile != filepath.Join(wantDir1, "workflows.json") {
		t.Errorf("WorkflowsFile = %q, want %q", cfg1.WorkflowsFile, filepath.Join(wantDir1, "workflows.json"))
	}
	if cfg1.ExecutionTimeFile != extExec {
		t.Errorf("external ExecutionTimeFile should not be rebased: got %q, want %q", cfg1.ExecutionTimeFile, extExec)
	}
	wantDict1 := filepath.Join(filepath.Dir(dictPath), "dict-scrape-20261209T153000Z.txt")
	if cfg1.DictionaryFile != wantDict1 {
		t.Errorf("DictionaryFile #1 = %q, want per-session %q", cfg1.DictionaryFile, wantDict1)
	}

	// Second call at the exact same UTC second must allocate -1 for BOTH session subdir and dictionary
	// so restarts on persistent volumes never overwrite earlier per-session dictionaries.
	cfg2, _, _, err := parseFlags("cluster-scraper", []string{
		"--output-dir", baseDir,
		"--session-subdir",
		"--hash-names",
		"--dictionary-file", dictPath,
	}, &stderr)
	if err != nil {
		t.Fatalf("parseFlags #2 failed: %v", err)
	}
	if err := applySessionSubdir(&cfg2, ts); err != nil {
		t.Fatalf("applySessionSubdir #2 failed: %v", err)
	}
	wantDir2 := filepath.Join(baseDir, "scrape-20261209T153000Z-1")
	if cfg2.OutputDir != wantDir2 {
		t.Fatalf("OutputDir #2 = %q, want %q", cfg2.OutputDir, wantDir2)
	}
	wantDict2 := filepath.Join(filepath.Dir(dictPath), "dict-scrape-20261209T153000Z-1.txt")
	if cfg2.DictionaryFile != wantDict2 {
		t.Errorf("DictionaryFile #2 = %q, want per-session %q", cfg2.DictionaryFile, wantDict2)
	}

	// Dictionary inside --output-dir must still be rejected with --session-subdir.
	stderr.Reset()
	if _, _, _, err := parseFlags("cluster-scraper", []string{
		"--output-dir", baseDir,
		"--session-subdir",
		"--hash-names",
		"--dictionary-file", filepath.Join(baseDir, "dict.txt"),
	}, &stderr); err == nil {
		t.Fatalf("expected parseFlags to reject --dictionary-file inside --output-dir")
	}
}

func TestCheckReadyMarkerFileCLI(t *testing.T) {
	tmp := t.TempDir()
	missing := filepath.Join(tmp, "missing.json")
	var outBuf, errBuf bytes.Buffer
	emptyEnv := func(string) string { return "" }
	if code := runMain([]string{"cluster-scraper", "--check-ready-file", missing}, &outBuf, &errBuf, emptyEnv); code != 1 {
		t.Fatalf("expected exit 1 for missing ready file, got %d", code)
	}

	notReady := filepath.Join(tmp, "not-ready.json")
	if err := os.WriteFile(notReady, []byte(`{"ready":false}`), 0o600); err != nil {
		t.Fatalf("write notReady: %v", err)
	}
	errBuf.Reset()
	if code := runMain([]string{"cluster-scraper", "--check-ready-file", notReady}, &outBuf, &errBuf, emptyEnv); code != 1 {
		t.Fatalf("expected exit 1 for ready=false, got %d", code)
	}

	badJSON := filepath.Join(tmp, "bad.json")
	if err := os.WriteFile(badJSON, []byte(`not-json`), 0o600); err != nil {
		t.Fatalf("write badJSON: %v", err)
	}
	errBuf.Reset()
	if code := runMain([]string{"cluster-scraper", "--check-ready-file", badJSON}, &outBuf, &errBuf, emptyEnv); code != 1 {
		t.Fatalf("expected exit 1 for malformed JSON, got %d", code)
	}

	readyPath := filepath.Join(tmp, "ready.json")
	if err := writeReadyMarkerFile(readyPath, time.Now().UTC(), "prod-a"); err != nil {
		t.Fatalf("writeReadyMarkerFile: %v", err)
	}
	errBuf.Reset()
	outBuf.Reset()
	if code := runMain([]string{"cluster-scraper", "--check-ready-file", readyPath}, &outBuf, &errBuf, emptyEnv); code != 0 {
		t.Fatalf("expected exit 0 for valid ready marker, got %d (stderr=%q)", code, errBuf.String())
	}
	if outBuf.Len() != 0 {
		t.Errorf("expected silent stdout on --check-ready-file success, got %q", outBuf.String())
	}

	// Symlink to ready marker must be rejected.
	linkPath := filepath.Join(tmp, "link.json")
	if err := os.Symlink(readyPath, linkPath); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	errBuf.Reset()
	if code := runMain([]string{"cluster-scraper", "--check-ready-file", linkPath}, &outBuf, &errBuf, emptyEnv); code != 1 {
		t.Fatalf("expected exit 1 for symlink ready marker, got %d", code)
	}
}

func TestScraperRunRemovesStaleReadyFileBeforeSync(t *testing.T) {
	readyPath := filepath.Join(t.TempDir(), "ready.json")
	staleTime := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	if err := writeReadyMarkerFile(readyPath, staleTime, "stale"); err != nil {
		t.Fatalf("write stale ready marker: %v", err)
	}

	s := newTestScraper(t, Config{
		Interval:    5 * time.Second,
		ClusterName: "fresh",
		ReadyFile:   readyPath,
	}, nil, nil, nil)

	// Pre-canceled context exits immediately without writing a new ready marker; the stale one must be gone.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := s.Run(ctx); err != nil {
		t.Fatalf("Scraper.Run: %v", err)
	}
	if _, err := os.Stat(readyPath); !os.IsNotExist(err) {
		t.Fatalf("expected stale ReadyFile to be removed before Phase A, stat err=%v", err)
	}
}

func TestScraperRunWithoutReadyFile(t *testing.T) {
	kubeClient := kubefake.NewSimpleClientset(
		testNode("node-initial", withNodeRV("1"), withNodePhase("Running")),
	)
	fw := watch.NewFake()
	watchReady := make(chan struct{})
	var readyOnce sync.Once
	kubeClient.PrependWatchReactor("nodes", func(action k8stesting.Action) (bool, watch.Interface, error) {
		readyOnce.Do(func() { close(watchReady) })
		return true, fw, nil
	})

	s := newTestScraper(t, Config{
		Interval:           time.Hour,
		ClusterName:        "no-ready-file",
		DisableKueueConfig: true,
		ReadyFile:          "",
	}, kubeClient, nil, nil)
	if s.cfg.ReadyFile != "" {
		t.Fatalf("expected empty ReadyFile, got %q", s.cfg.ReadyFile)
	}

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() {
		runDone <- s.Run(ctx)
	}()

	// Wait for initial t0 infra event and live watch stream using log counts (no ReadyFile).
	waitFor(t, 5*time.Second, "initial t0 Node event in infra.json", func() bool {
		return len(readInfraEvents(t, s)) >= 1
	})
	select {
	case <-watchReady:
	case err := <-runDone:
		cancel()
		t.Fatalf("Run exited prematurely before node watch opened: %v", err)
	case <-time.After(5 * time.Second):
		cancel()
		t.Fatalf("timed out waiting for node watch stream")
	}

	fw.Add(testNode("node-live", withNodeRV("2"), withNodePhase("Running")))
	waitFor(t, 5*time.Second, "live watched Node event in infra.json", func() bool {
		return len(readInfraEvents(t, s)) >= 2
	})

	cancel()
	select {
	case err := <-runDone:
		if err != nil {
			t.Fatalf("Scraper.Run with ReadyFile==\"\" returned error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("Scraper.Run did not exit promptly after cancellation")
	}

	evs := readInfraEvents(t, s)
	if len(evs) != 2 {
		t.Fatalf("expected 2 Node infra events (initial + live), got %d:\n%s", len(evs), dumpEvents(t, evs))
	}
	entries, err := os.ReadDir(filepath.Dir(s.cfg.InfraFile))
	if err != nil {
		t.Fatalf("os.ReadDir: %v", err)
	}
	for _, e := range entries {
		if strings.Contains(e.Name(), "ready") {
			t.Errorf("unexpected ready marker file %q created when ReadyFile==\"\"", e.Name())
		}
	}
}

func TestSessionSubdirDictionaryReservationAndCleanup(t *testing.T) {
	ts := time.Date(2026, 12, 18, 14, 0, 0, 0, time.UTC)

	t.Run("concurrent same-second calls reserve distinct 0600 files and syncDictionary writes cleanly", func(t *testing.T) {
		sharedDictDir := filepath.Join(t.TempDir(), "nested-dicts")
		dictBase := filepath.Join(sharedDictDir, "mapping.dict")
		const workers = 16
		results := make([]string, workers)
		errs := make([]error, workers)
		start := make(chan struct{})
		var wg sync.WaitGroup
		for i := 0; i < workers; i++ {
			wg.Add(1)
			outDir := t.TempDir()
			go func(idx int, dir string) {
				defer wg.Done()
				<-start
				cfg := Config{
					OutputDir:         dir,
					SessionSubdir:     true,
					InfraFile:         filepath.Join(dir, "infra.json"),
					WorkflowsFile:     filepath.Join(dir, "workflows.json"),
					ExecutionTimeFile: filepath.Join(dir, "execution-time.json"),
					DictionaryFile:    dictBase,
				}
				if err := applySessionSubdir(&cfg, ts); err != nil {
					errs[idx] = err
					return
				}
				results[idx] = cfg.DictionaryFile
			}(i, outDir)
		}
		close(start)
		wg.Wait()

		seen := make(map[string]bool, workers)
		for i := 0; i < workers; i++ {
			if errs[i] != nil {
				t.Fatalf("worker %d applySessionSubdir failed: %v", i, errs[i])
			}
			if results[i] == "" {
				t.Fatalf("worker %d returned empty DictionaryFile", i)
			}
			if seen[results[i]] {
				t.Fatalf("duplicate reserved dictionary path %q", results[i])
			}
			seen[results[i]] = true
			info, err := os.Lstat(results[i])
			if err != nil {
				t.Fatalf("Lstat reserved dict %q: %v", results[i], err)
			}
			if !info.Mode().IsRegular() || info.Mode().Perm() != 0o600 || info.Size() != 0 {
				t.Errorf("reserved dict %q: mode=%v size=%d, want regular 0600 empty file", results[i], info.Mode(), info.Size())
			}
		}

		// Verify initial writeDictionaryFileAtomic and incremental appendDictionaryEntries work on a reserved empty file.
		s := newTestScraper(t, Config{
			HashNames:      true,
			DictionaryFile: results[0],
			HashSalt:       []byte("pass7-dict-reservation-salt-0000"),
		}, nil, nil, nil)
		_ = s.hasher.HashNameForKind("Job", "job-one")
		if err := s.syncDictionary(); err != nil {
			t.Fatalf("initial syncDictionary on reserved file failed: %v", err)
		}
		_ = s.hasher.HashNameForKind("Job", "job-two")
		if err := s.syncDictionary(); err != nil {
			t.Fatalf("incremental syncDictionary on reserved file failed: %v", err)
		}
		raw, err := os.ReadFile(results[0])
		if err != nil {
			t.Fatalf("ReadFile reserved dict: %v", err)
		}
		content := string(raw)
		if !strings.Contains(content, "job-one") || !strings.Contains(content, "job-two") {
			t.Errorf("expected both job-one and job-two in dictionary, got:\n%s", content)
		}
	})

	t.Run("rejects directory and special paths without leaving orphaned sessionDir", func(t *testing.T) {
		existingDir := t.TempDir()
		for _, bad := range []string{".", "..", "/", existingDir, existingDir + string(os.PathSeparator)} {
			baseDir := t.TempDir()
			origInfra := filepath.Join(baseDir, "infra.json")
			cfg := Config{
				OutputDir:      baseDir,
				SessionSubdir:  true,
				InfraFile:      origInfra,
				DictionaryFile: bad,
			}
			if err := applySessionSubdir(&cfg, ts); err == nil {
				t.Errorf("applySessionSubdir(%q): expected error, got nil", bad)
			}
			entries, err := os.ReadDir(baseDir)
			if err != nil {
				t.Fatalf("ReadDir(%q): %v", baseDir, err)
			}
			if len(entries) != 0 {
				t.Errorf("applySessionSubdir(%q) left orphaned entries in %s: %v", bad, baseDir, entries)
			}
			if cfg.OutputDir != baseDir || cfg.InfraFile != origInfra {
				t.Errorf("applySessionSubdir(%q) mutated cfg on failure: %+v", bad, cfg)
			}
		}
	})

	t.Run("removes newly created sessionDir when dictionary allocation fails", func(t *testing.T) {
		baseDir := t.TempDir()
		blockerFile := filepath.Join(t.TempDir(), "not-a-dir")
		if err := os.WriteFile(blockerFile, []byte("x"), 0o600); err != nil {
			t.Fatalf("WriteFile blocker: %v", err)
		}
		origInfra := filepath.Join(baseDir, "infra.json")
		cfg := Config{
			OutputDir:      baseDir,
			SessionSubdir:  true,
			InfraFile:      origInfra,
			DictionaryFile: filepath.Join(blockerFile, "dict.txt"),
		}
		if err := applySessionSubdir(&cfg, ts); err == nil {
			t.Fatalf("expected applySessionSubdir to fail when dictionary parent is a regular file")
		}
		entries, err := os.ReadDir(baseDir)
		if err != nil {
			t.Fatalf("ReadDir: %v", err)
		}
		if len(entries) != 0 {
			t.Fatalf("expected orphaned sessionDir to be removed, found: %v", entries)
		}
		if cfg.OutputDir != baseDir || cfg.InfraFile != origInfra {
			t.Errorf("expected cfg to remain unmutated on failure, got: %+v", cfg)
		}
	})
}
