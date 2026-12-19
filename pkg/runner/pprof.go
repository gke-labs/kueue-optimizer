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
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

const (
	// DefaultPprofDurationSec is the default CPU pprof sampling window during steady-state replay.
	DefaultPprofDurationSec = 60.0
	pprofSnapshotTimeout    = 20 * time.Second
)

// PprofCaptureTarget identifies one chamber's Kueue controller to profile.
type PprofCaptureTarget struct {
	ClusterName     string
	Manager         *chamber.ChamberManager
	OutDir          string
	BaseURLOverride string // optional test hook bypassing service DNS / port-forward
}

// PprofCaptureSummary is persisted as pprof-summary.json inside each target's output directory.
type PprofCaptureSummary struct {
	ChamberNamespace string           `json:"chamberNamespace"`
	ClusterName      string           `json:"clusterName,omitempty"`
	StartedAt        string           `json:"startedAt"`
	CompletedAt      string           `json:"completedAt"`
	DelaySec         float64          `json:"delaySec"`
	CPUDurationSec   int              `json:"cpuDurationSec"`
	Files            map[string]int64 `json:"files"`
	Warnings         []string         `json:"warnings,omitempty"`
}

// PprofCaptureHandle manages asynchronous steady-state pprof collection for one or more chambers.
type PprofCaptureHandle struct {
	mu          sync.Mutex
	replayEndCh chan struct{}
	endOnce     sync.Once
	cancelCPU   context.CancelFunc
	wg          sync.WaitGroup
	out         io.Writer
	errOut      io.Writer
	summaries   []PprofCaptureSummary
}

// ResolvePprofTiming computes effective steady-state pprof delay and CPU sampling duration
// given CLI overrides and planned replay wall-clock duration.
func ResolvePprofTiming(rawDuration, rawDelay string, plannedWallSec float64, maxRunSeconds *float64) (delay, cpuDur time.Duration, err error) {
	durSec := DefaultPprofDurationSec
	if strings.TrimSpace(rawDuration) != "" {
		durSec, err = parseDurationFlag(rawDuration, "--pprof-duration", DefaultPprofDurationSec, false)
		if err != nil {
			return 0, 0, err
		}
	}

	effPlanned := plannedWallSec
	if maxRunSeconds != nil && *maxRunSeconds > 0 && (effPlanned <= 0 || *maxRunSeconds < effPlanned) {
		effPlanned = *maxRunSeconds
	}

	var delaySec float64
	if strings.TrimSpace(rawDelay) != "" {
		delaySec, err = parseDurationFlag(rawDelay, "--pprof-delay", 0, true)
		if err != nil {
			return 0, 0, err
		}
	} else if effPlanned >= 20.0 {
		delaySec = math.Min(15.0, effPlanned*0.2)
	}

	// Clamp CPU profile duration to remaining planned window when bounded so cpu.pprof
	// finishes cleanly before the replay ends.
	if effPlanned > 0 {
		avail := effPlanned - delaySec - 1.0
		if avail >= 5.0 && durSec > avail {
			durSec = math.Floor(avail)
		} else if avail < 5.0 && effPlanned >= 3.0 {
			delaySec = 0
			durSec = math.Max(1.0, math.Min(durSec, math.Floor(effPlanned-1.0)))
		}
	}
	if durSec < 1.0 {
		durSec = 1.0
	}
	return time.Duration(delaySec * float64(time.Second)), time.Duration(durSec * float64(time.Second)), nil
}

func newPprofHTTPClient() *http.Client {
	var tr *http.Transport
	if dt, ok := http.DefaultTransport.(*http.Transport); ok && dt != nil {
		tr = dt.Clone()
	} else {
		tr = &http.Transport{}
	}
	tr.Proxy = nil
	return &http.Client{Transport: tr}
}

func fetchPprofEndpoint(ctx context.Context, client *http.Client, url string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, readErr := io.ReadAll(resp.Body)
	if readErr != nil {
		return nil, readErr
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		snippet := strings.TrimSpace(string(body))
		if len(snippet) > 200 {
			snippet = snippet[:200] + "..."
		}
		return nil, fmt.Errorf("HTTP %d from %s: %s", resp.StatusCode, url, snippet)
	}
	return body, nil
}

func resolveTargetPprofBaseURL(ctx context.Context, target PprofCaptureTarget) (baseURL string, cleanup func(), err error) {
	if u := strings.TrimRight(strings.TrimSpace(target.BaseURLOverride), "/"); u != "" {
		return u, func() {}, nil
	}
	mgr := target.Manager
	if mgr == nil {
		return "", func() {}, fmt.Errorf("pprof target manager is nil")
	}
	if mgr.InCluster {
		if strings.HasPrefix(mgr.EffectivePrometheusURL(), "http://127.0.0.1:") {
			return fmt.Sprintf("http://127.0.0.1:%d", schema.DefaultKueuePprofPort), func() {}, nil
		}
		return fmt.Sprintf("http://kwok-kueue.%s.svc:%d", mgr.ChamberNamespace, schema.DefaultKueuePprofPort), func() {}, nil
	}
	host, err := mgr.EnsureHostClient()
	if err != nil {
		return "", func() {}, err
	}
	pfCtx, pfCancel := context.WithTimeout(ctx, 15*time.Second)
	pf, err := host.PortForwardService(pfCtx, mgr.ChamberNamespace, "kwok-kueue", 0, schema.DefaultKueuePprofPort)
	pfCancel()
	if err != nil {
		return "", func() {}, fmt.Errorf("port-forward kwok-kueue:%d in %q: %w", schema.DefaultKueuePprofPort, mgr.ChamberNamespace, err)
	}
	return fmt.Sprintf("http://127.0.0.1:%d", pf.LocalPort()), pf.Close, nil
}

// StartPprofCapture begins asynchronous steady-state pprof collection (CPU, heap, allocs, goroutine)
// across all targets and returns a handle that should be finalized via Finish() right after replay.
func StartPprofCapture(
	ctx context.Context,
	targets []PprofCaptureTarget,
	delay, cpuDur time.Duration,
	out, errOut io.Writer,
) *PprofCaptureHandle {
	if len(targets) == 0 {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	cpuCtx, cancelCPU := context.WithCancel(ctx)
	h := &PprofCaptureHandle{
		replayEndCh: make(chan struct{}),
		cancelCPU:   cancelCPU,
		out:         out,
		errOut:      errOut,
	}
	cpuSec := max(1, int(math.Round(cpuDur.Seconds())))
	if out != nil {
		fmt.Fprintf(out, "==> Scheduled steady-state Kueue pprof capture (delay=%s, cpu=%ds, targets=%d)...\n",
			delay.Round(time.Millisecond), cpuSec, len(targets))
	}

	for _, t := range targets {
		target := t
		h.wg.Add(1)
		go func() {
			defer h.wg.Done()
			summary := h.captureOne(ctx, cpuCtx, target, delay, cpuSec)
			h.mu.Lock()
			h.summaries = append(h.summaries, summary)
			h.mu.Unlock()
		}()
	}
	return h
}

func (h *PprofCaptureHandle) captureOne(
	parentCtx, cpuCtx context.Context,
	target PprofCaptureTarget,
	delay time.Duration,
	cpuSec int,
) PprofCaptureSummary {
	ns := ""
	if target.Manager != nil {
		ns = target.Manager.ChamberNamespace
	}
	summary := PprofCaptureSummary{
		ChamberNamespace: ns,
		ClusterName:      target.ClusterName,
		DelaySec:         delay.Seconds(),
		CPUDurationSec:   cpuSec,
		Files:            make(map[string]int64),
	}

	// Wait for steady-state delay or early replay completion.
	replayEndedBeforeStart := false
	if delay > 0 {
		timer := time.NewTimer(delay)
		select {
		case <-timer.C:
		case <-h.replayEndCh:
			timer.Stop()
			replayEndedBeforeStart = true
		case <-parentCtx.Done():
			timer.Stop()
			summary.Warnings = append(summary.Warnings, "pprof capture cancelled before delay elapsed")
			return summary
		}
	}

	summary.StartedAt = time.Now().UTC().Format(time.RFC3339)
	if err := os.MkdirAll(target.OutDir, 0o755); err != nil {
		summary.Warnings = append(summary.Warnings, fmt.Sprintf("create pprof output dir %q: %v", target.OutDir, err))
		return summary
	}

	// Use WithoutCancel for connection/snapshots so instant heap/allocs/goroutine profiles still
	// succeed cleanly right at replay end before chamber teardown.
	snapBaseCtx := context.WithoutCancel(parentCtx)
	baseURL, cleanupPF, err := resolveTargetPprofBaseURL(snapBaseCtx, target)
	if err != nil {
		summary.Warnings = append(summary.Warnings, fmt.Sprintf("connect to Kueue pprof endpoint: %v", err))
		h.writeSummary(target.OutDir, &summary)
		return summary
	}
	defer cleanupPF()

	httpClient := newPprofHTTPClient()
	defer httpClient.CloseIdleConnections()

	writeProfile := func(fileName string, data []byte) {
		if len(data) == 0 {
			return
		}
		dst := filepath.Join(target.OutDir, fileName)
		if wErr := os.WriteFile(dst, data, 0o644); wErr != nil {
			summary.Warnings = append(summary.Warnings, fmt.Sprintf("write %s: %v", fileName, wErr))
			return
		}
		summary.Files[fileName] = int64(len(data))
	}

	// 1. CPU profile during active steady-state replay.
	if !replayEndedBeforeStart {
		reqCtx, reqCancel := context.WithTimeout(cpuCtx, time.Duration(cpuSec)*time.Second+30*time.Second)
		data, pErr := fetchPprofEndpoint(reqCtx, httpClient, fmt.Sprintf("%s/debug/pprof/profile?seconds=%d", baseURL, cpuSec))
		reqCancel()
		if pErr != nil {
			if cpuCtx.Err() != nil {
				summary.Warnings = append(summary.Warnings, "CPU profile interrupted because replay completed before pprof duration elapsed")
			} else {
				summary.Warnings = append(summary.Warnings, fmt.Sprintf("fetch CPU profile: %v", pErr))
			}
		} else {
			writeProfile("cpu.pprof", data)
		}
	} else {
		summary.Warnings = append(summary.Warnings, "replay finished before steady-state pprof delay elapsed; captured heap/allocs/goroutine snapshots only")
	}

	// 2. Instant heap, allocs, and goroutine snapshots.
	for _, snap := range []struct {
		file string
		path string
	}{
		{file: "heap.pprof", path: "/debug/pprof/heap"},
		{file: "allocs.pprof", path: "/debug/pprof/allocs"},
		{file: "goroutine.pprof", path: "/debug/pprof/goroutine"},
	} {
		reqCtx, reqCancel := context.WithTimeout(snapBaseCtx, pprofSnapshotTimeout)
		data, pErr := fetchPprofEndpoint(reqCtx, httpClient, baseURL+snap.path)
		reqCancel()
		if pErr != nil {
			summary.Warnings = append(summary.Warnings, fmt.Sprintf("fetch %s: %v", snap.file, pErr))
			continue
		}
		writeProfile(snap.file, data)
	}

	summary.CompletedAt = time.Now().UTC().Format(time.RFC3339)
	h.writeSummary(target.OutDir, &summary)
	return summary
}

func (h *PprofCaptureHandle) writeSummary(outDir string, summary *PprofCaptureSummary) {
	if summary.CompletedAt == "" {
		summary.CompletedAt = time.Now().UTC().Format(time.RFC3339)
	}
	raw, err := json.MarshalIndent(summary, "", "  ")
	if err != nil {
		return
	}
	_ = os.WriteFile(filepath.Join(outDir, "pprof-summary.json"), append(raw, '\n'), 0o644)
}

// Finish signals replay completion, waits briefly for any in-flight CPU profile to flush,
// cancels overrunning CPU profiles so instant heap/allocs/goroutine snapshots complete before
// chamber teardown, and logs captured profile files.
func (h *PprofCaptureHandle) Finish(waitGrace time.Duration) []PprofCaptureSummary {
	if h == nil {
		return nil
	}
	h.endOnce.Do(func() {
		close(h.replayEndCh)
	})
	if waitGrace <= 0 {
		waitGrace = 5 * time.Second
	}
	done := make(chan struct{})
	go func() {
		h.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(waitGrace):
		h.cancelCPU()
		select {
		case <-done:
		case <-time.After(30 * time.Second):
		}
	}

	h.mu.Lock()
	res := append([]PprofCaptureSummary(nil), h.summaries...)
	h.mu.Unlock()

	for _, s := range res {
		if len(s.Files) > 0 && h.out != nil {
			files := schema.SortedKeys(s.Files)
			label := s.ChamberNamespace
			if s.ClusterName != "" {
				label = s.ClusterName + " (" + s.ChamberNamespace + ")"
			}
			fmt.Fprintf(h.out, "==> Captured pprof profile(s) for %s: %s\n", label, strings.Join(files, ", "))
		}
		for _, w := range s.Warnings {
			if h.errOut != nil {
				fmt.Fprintf(h.errOut, "WARNING: pprof (%s): %s\n", s.ChamberNamespace, w)
			}
		}
	}
	return res
}

// Unused import guard for k8sclient if refactored.
var _ = (*k8sclient.ServicePortForward)(nil)
