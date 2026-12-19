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
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
)

func TestResolvePprofTiming(t *testing.T) {
	// Bounded 40s replay with default 60s pprof clamps CPU duration and picks auto delay = 8s.
	max40 := 40.0
	delay, dur, err := ResolvePprofTiming("", "", 120.0, &max40)
	if err != nil {
		t.Fatalf("ResolvePprofTiming: %v", err)
	}
	if delay != 8*time.Second {
		t.Errorf("delay = %v, want 8s", delay)
	}
	if dur != 31*time.Second {
		t.Errorf("dur = %v, want 31s", dur)
	}

	// Explicit duration & delay respected on long replay.
	delay, dur, err = ResolvePprofTiming("45s", "10s", 300.0, nil)
	if err != nil {
		t.Fatalf("ResolvePprofTiming explicit: %v", err)
	}
	if delay != 10*time.Second || dur != 45*time.Second {
		t.Errorf("got delay=%v dur=%v, want 10s/45s", delay, dur)
	}
}

func TestStartAndFinishPprofCapture(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/debug/pprof/profile":
			_, _ = w.Write([]byte("CPU-PPROF-DATA"))
		case "/debug/pprof/heap":
			_, _ = w.Write([]byte("HEAP-PPROF-DATA"))
		case "/debug/pprof/allocs":
			_, _ = w.Write([]byte("ALLOCS-PPROF-DATA"))
		case "/debug/pprof/goroutine":
			_, _ = w.Write([]byte("GOROUTINE-PPROF-DATA"))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	outDir := filepath.Join(t.TempDir(), "pprof-arm-a")
	mgr, err := chamber.NewChamberManager(chamber.ChamberOptions{
		ChamberNamespace: "ch-pprof",
		InCluster:        true,
	})
	if err != nil {
		t.Fatalf("NewChamberManager: %v", err)
	}
	defer mgr.Close()

	var out, errOut bytes.Buffer
	h := StartPprofCapture(context.Background(), []PprofCaptureTarget{
		{
			ClusterName:     "single",
			Manager:         mgr,
			OutDir:          outDir,
			BaseURLOverride: srv.URL,
		},
	}, 0, 1*time.Second, &out, &errOut)
	summaries := h.Finish(5 * time.Second)
	if len(summaries) != 1 {
		t.Fatalf("expected 1 summary, got %d", len(summaries))
	}
	for _, fn := range []string{"cpu.pprof", "heap.pprof", "allocs.pprof", "goroutine.pprof", "pprof-summary.json"} {
		data, err := os.ReadFile(filepath.Join(outDir, fn))
		if err != nil || len(data) == 0 {
			t.Errorf("expected non-empty %s: err=%v len=%d", fn, err, len(data))
		}
	}
	rawSum, err := os.ReadFile(filepath.Join(outDir, "pprof-summary.json"))
	if err != nil {
		t.Fatal(err)
	}
	var parsed PprofCaptureSummary
	if err := json.Unmarshal(rawSum, &parsed); err != nil {
		t.Fatalf("unmarshal pprof-summary.json: %v", err)
	}
	if len(parsed.Files) != 4 {
		t.Errorf("expected 4 files in summary, got %v", parsed.Files)
	}
	if !strings.Contains(out.String(), "cpu.pprof") {
		t.Errorf("expected log summary mentioning cpu.pprof, got %q", out.String())
	}
}
