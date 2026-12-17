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

package demo

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/metrics"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func renderMultiKueueDryRun(stdout io.Writer, v *ValidatedMultiKueueDemo) error {
	topo := v.Topology
	mgrMKDocs, mgrQDocs, err := chamber.BuildManagerChamberManifests(topo, nil, v.EnableFairSharing, nil)
	if err != nil {
		return err
	}
	_, _ = fmt.Fprintf(stdout, "# === MultiKueue Topology: 1 manager ('%s', port=%d) + %d workers ===\n", topo.ManagerNamespace, topo.ManagerAPIServerPort, topo.WorkerCount())
	for _, w := range topo.Workers {
		_, _ = fmt.Fprintf(
			stdout,
			"# Worker '%s': chamber='%s', port=%d, prom=%d, reg=%d, capacity=%dx(%dCPU/%dGi) = %d CPU / %dGi\n",
			w.ClusterName, w.ChamberNamespace, w.APIServerPort, w.PrometheusPort, w.RegistryPort,
			w.NodeCount, w.NodeCPU, w.NodeMemoryGB, w.TotalCPU(), w.TotalMemoryGB(),
		)
	}
	_, _ = fmt.Fprintln(stdout, "# === Manager MultiKueue Resources (placeholder kubeconfigs rendered offline) ===")
	_, _ = io.WriteString(stdout, schema.DocsToPrettyYAML(mgrMKDocs))
	_, _ = fmt.Fprintln(stdout, "---")
	_, _ = fmt.Fprintf(stdout, "# === Manager Queues (%s, totalQuota=%d CPU / %dGi RAM, AdmissionCheck='%s') ===\n", topo.QueueingStrategy, topo.TotalCPU(), topo.TotalMemoryGB(), topo.AdmissionCheckName)
	_, _ = io.WriteString(stdout, schema.DocsToPrettyYAML(mgrQDocs))

	firstW := topo.Workers[0]
	wNodeDocs, wQDocs, err := chamber.BuildWorkerChamberManifests(topo, firstW, v.EnableFairSharing, nil)
	if err != nil {
		return err
	}
	_, _ = fmt.Fprintln(stdout, "---")
	_, _ = fmt.Fprintf(stdout, "# === Sample Worker '%s' Nodes (%dx %d CPU / %dGi RAM) ===\n", firstW.ClusterName, firstW.NodeCount, firstW.NodeCPU, firstW.NodeMemoryGB)
	_, _ = io.WriteString(stdout, schema.DocsToPrettyYAML(wNodeDocs))
	_, _ = fmt.Fprintln(stdout, "---")
	_, _ = fmt.Fprintf(stdout, "# === Sample Worker '%s' Queues ===\n", firstW.ClusterName)
	_, _ = io.WriteString(stdout, schema.DocsToPrettyYAML(wQDocs))

	if !v.Options.SetupOnly && v.Options.JobSets > 0 {
		jobsetDocs, totalPods, err := BuildDemoJobSetsForTopology(topo, v.Options)
		if err != nil {
			return err
		}
		_, _ = fmt.Fprintln(stdout, "---")
		_, _ = fmt.Fprintf(
			stdout,
			"# === %d JobSets submitted to Manager (%d pods total, clamped to fit per-worker %d CPU / %dGi) ===\n",
			v.Options.JobSets, totalPods, topo.MinWorkerCPU(), topo.MinWorkerMemoryGB(),
		)
		_, _ = io.WriteString(stdout, schema.DocsToPrettyYAML(jobsetDocs))
	}
	return nil
}

func captureAndReportMultiKueueMetrics(
	ctx context.Context,
	fed *chamber.MultiKueueFederation,
	v *ValidatedMultiKueueDemo,
	h multiKueueRuntimeHooks,
	startEpoch, endEpoch float64,
	jobSetCount, totalPods int,
	stdout, stderr io.Writer,
) error {
	topo := v.Topology
	endSnaps := h.captureEndSnapshots(ctx, fed, endEpoch)

	type prepEntry struct {
		snapKey      string
		clusterLabel string
		mgr          *chamber.ChamberManager
	}
	ordered := fed.OrderedWorkers()
	entries := make([]prepEntry, 0, 1+len(ordered))
	entries = append(entries, prepEntry{snapKey: "__manager__", clusterLabel: "manager", mgr: fed.Manager})
	for _, ow := range ordered {
		entries = append(entries, prepEntry{snapKey: ow.Spec.ClusterName, clusterLabel: ow.Spec.ClusterName, mgr: ow.Manager})
	}

	_, _ = fmt.Fprintln(stdout, "==> Waiting concurrently for final Prometheus scrapes across chambers...")

	type prepResult struct {
		entry       prepEntry
		promURL     string
		promError   string
		scrapeEpoch float64
	}
	prepared := make([]prepResult, len(entries))
	sem := make(chan struct{}, min(len(entries), maxMultiKueuePrepWorkers))
	var (
		wg    sync.WaitGroup
		errMu sync.Mutex
	)
	for i, e := range entries {
		wg.Add(1)
		sem <- struct{}{}
		go func(idx int, ent prepEntry) {
			defer wg.Done()
			defer func() { <-sem }()
			scrapeEp, err := h.waitForPromScrape(ctx, ent.mgr, endEpoch)
			if err != nil {
				errMu.Lock()
				_, _ = fmt.Fprintf(stderr, "WARNING: Prometheus scrape wait failed for chamber '%s' (%s): %v\n", ent.mgr.ChamberNamespace, ent.snapKey, err)
				errMu.Unlock()
				prepared[idx] = prepResult{
					entry:       ent,
					promURL:     "",
					promError:   err.Error(),
					scrapeEpoch: endEpoch,
				}
				return
			}
			prepared[idx] = prepResult{
				entry:       ent,
				promURL:     fmt.Sprintf("http://127.0.0.1:%d", ent.mgr.PrometheusPort),
				promError:   "",
				scrapeEpoch: float64(scrapeEp),
			}
		}(i, e)
	}
	wg.Wait()

	queryEndEpoch := endEpoch + 1.0
	for _, p := range prepared {
		if p.scrapeEpoch+1.0 > queryEndEpoch {
			queryEndEpoch = p.scrapeEpoch + 1.0
		}
	}

	var mgrTarget *metrics.WorkerTarget
	workerTargets := make([]metrics.WorkerTarget, 0, len(ordered))
	for _, p := range prepared {
		snapObj := endSnaps[p.entry.snapKey]
		kcPath := ""
		if snapObj == nil && p.entry.mgr.KubeconfigPath != "" {
			if info, err := os.Stat(p.entry.mgr.KubeconfigPath); err == nil && !info.IsDir() {
				kcPath = p.entry.mgr.KubeconfigPath
			}
		}
		target := metrics.WorkerTarget{
			ClusterName:      p.entry.clusterLabel,
			ChamberNamespace: p.entry.mgr.ChamberNamespace,
			PrometheusURL:    p.promURL,
			KubeconfigPath:   kcPath,
			Snapshot:         snapObj,
			PrometheusError:  p.promError,
		}
		if p.entry.snapKey == "__manager__" {
			tCopy := target
			mgrTarget = &tCopy
		} else {
			workerTargets = append(workerTargets, target)
		}
	}

	bundle, err := h.collectMetrics(ctx, metrics.MultiKueueCollectOptions{
		WorkerTargets:     workerTargets,
		ManagerTarget:     mgrTarget,
		StartEpoch:        startEpoch,
		EndEpoch:          endEpoch,
		QueryEndEpoch:     &queryEndEpoch,
		Step:              1.0,
		RootDir:           v.Options.RootDir,
		HostKubeconfig:    v.Options.HostKubeconfigPath,
		PromClientFactory: v.Options.PromClientFactory,
		LogOut:            stdout,
		ErrOut:            stderr,
	})
	if err != nil {
		return err
	}

	// Preserve immediate end snapshots (clearing stale-fallback flags).
	if mgrSnap := endSnaps["__manager__"]; mgrSnap != nil && bundle.Manager != nil {
		bundle.Manager.Snapshot = mgrSnap
		bundle.Manager.SnapshotIsStale = false
	}
	for _, ow := range ordered {
		if wSnap := endSnaps[ow.Spec.ClusterName]; wSnap != nil {
			if wp := bundle.Workers[ow.Spec.ClusterName]; wp != nil {
				wp.Snapshot = wSnap
				wp.SnapshotIsStale = false
			}
		}
	}

	report := h.computeReport(bundle, metrics.MultiKueueReportOptions{
		ManagerNamespace:  topo.ManagerNamespace,
		WorkloadNamespace: topo.WorkloadNamespace,
		QueueingStrategy:  topo.QueueingStrategy,
		JobSetCount:       jobSetCount,
		TotalPods:         totalPods,
	})
	h.printReport(stdout, report)

	if jsonOut := strings.TrimSpace(v.Options.MetricsJSONOut); jsonOut != "" {
		absOut := jsonOut
		if resolved, absErr := filepath.Abs(jsonOut); absErr == nil {
			absOut = resolved
		}
		if err := h.writeReportJSON(absOut, report); err != nil {
			return err
		}
		_, _ = fmt.Fprintf(stdout, "Wrote MultiKueue metrics JSON to %s\n", absOut)
	}
	return nil
}

func federationNamespaceList(topo *chamber.MultiKueueTopology) []string {
	nsList := make([]string, 0, 1+len(topo.Workers))
	nsList = append(nsList, topo.ManagerNamespace)
	for _, w := range topo.Workers {
		nsList = append(nsList, w.ChamberNamespace)
	}
	return nsList
}

func printMultiKueueKeepInstructions(stdout io.Writer, fed *chamber.MultiKueueFederation) {
	topo := fed.Topology
	_, _ = fmt.Fprintln(stdout, "")
	_, _ = fmt.Fprintf(stdout, "MultiKueue chambers kept running (manager='%s'):\n", topo.ManagerNamespace)
	_, _ = fmt.Fprintln(stdout, "  Note: background port-forwards stopped on exit; restart port-forwarding before running kubectl.")
	_, _ = fmt.Fprintf(stdout, "  Manager KUBECONFIG=%s\n", fed.Manager.KubeconfigPath)
	_, _ = fmt.Fprintf(stdout, "  make port-forward NAMESPACE=%s LOCAL_APISERVER_PORT=%d\n", topo.ManagerNamespace, topo.ManagerAPIServerPort)
	workerNSs := make([]string, 0, len(topo.Workers))
	for _, ow := range fed.OrderedWorkers() {
		workerNSs = append(workerNSs, ow.Spec.ChamberNamespace)
		_, _ = fmt.Fprintf(stdout, "  Worker '%s': ns=%s, port=%d, kubeconfig=%s\n", ow.Spec.ClusterName, ow.Spec.ChamberNamespace, ow.Spec.APIServerPort, ow.Manager.KubeconfigPath)
		_, _ = fmt.Fprintf(stdout, "    make port-forward NAMESPACE=%s LOCAL_APISERVER_PORT=%d\n", ow.Spec.ChamberNamespace, ow.Spec.APIServerPort)
	}
	_, _ = fmt.Fprintln(stdout, "")
	_, _ = fmt.Fprintln(stdout, "To inspect MultiKueue clusters, queues, and workloads on management (after restarting port-forward):")
	_, _ = fmt.Fprintf(stdout, "  kubectl --kubeconfig=%s get multikueueclusters,admissionchecks,clusterqueues\n", fed.Manager.KubeconfigPath)
	_, _ = fmt.Fprintf(stdout, "  kubectl --kubeconfig=%s -n %s get jobsets,workloads\n", fed.Manager.KubeconfigPath, topo.WorkloadNamespace)
	_, _ = fmt.Fprintln(stdout, "")
	_, _ = fmt.Fprintln(stdout, "To clean up all federation chambers when done:")
	_, _ = fmt.Fprintf(
		stdout,
		"  kueue-optimizer multikueue-demo --cleanup --workers %d --manager-namespace %s --worker-namespaces %s\n",
		topo.WorkerCount(), topo.ManagerNamespace, strings.Join(workerNSs, ","),
	)
}
