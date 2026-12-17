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

package chamber

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func metaName(doc map[string]any) string {
	return strVal(mapVal(doc["metadata"])["name"])
}

func deletePathsParallel(ctx context.Context, cc *k8sclient.ChamberClient, paths []string) {
	if len(paths) == 0 {
		return
	}
	if len(paths) == 1 {
		_, _, _ = cc.APIRequest(ctx, http.MethodDelete, paths[0], nil, "", k8sclient.DefaultRequestOptions())
		return
	}
	limit := min(24, len(paths))
	ch := make(chan string, len(paths))
	for _, p := range paths {
		ch <- p
	}
	close(ch)
	var wg sync.WaitGroup
	wg.Add(limit)
	for range limit {
		go func() {
			defer wg.Done()
			for p := range ch {
				_, _, _ = cc.APIRequest(ctx, http.MethodDelete, p, nil, "", k8sclient.DefaultRequestOptions())
			}
		}()
	}
	wg.Wait()
}

func deleteCollectionByPath(
	ctx context.Context,
	cc *k8sclient.ChamberClient,
	listPath string,
	deletePathFn func(map[string]any) string,
) int {
	items, err := cc.ListItems(ctx, listPath, k8sclient.DefaultRequestOptions())
	if err != nil || len(items) == 0 {
		return 0
	}
	var paths []string
	for _, obj := range items {
		if p := deletePathFn(obj); p != "" {
			paths = append(paths, p)
		}
	}
	if len(paths) == 0 {
		return 0
	}
	deletePathsParallel(ctx, cc, paths)
	return len(paths)
}

// WaitCollectionEmpty polls listPath until no items satisfy predicate (or timeout expires).
func WaitCollectionEmpty(
	ctx context.Context,
	cc *k8sclient.ChamberClient,
	listPath string,
	predicate func(map[string]any) bool,
	timeout time.Duration,
	warnLabel, chamberNS string,
) bool {
	if timeout < 0 {
		timeout = 0
	}
	deadline := time.Now().Add(timeout)
	for {
		items, err := cc.ListItems(ctx, listPath, k8sclient.DefaultRequestOptions())
		if err == nil {
			remaining := 0
			for _, it := range items {
				if predicate == nil || predicate(it) {
					remaining++
				}
			}
			if remaining == 0 {
				return true
			}
		}
		if time.Now().After(deadline) {
			if warnLabel != "" {
				fmt.Fprintf(
					os.Stderr,
					"    WARNING: Timed out after %.0fs waiting for %s to clear in chamber '%s'; remaining objects may block downstream deletion.\n",
					timeout.Seconds(), warnLabel, chamberNS,
				)
			}
			return false
		}
		timer := time.NewTimer(250 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return false
		case <-timer.C:
		}
	}
}

// ClearManagerMultiKueueCRsOptions configures ClearManagerMultiKueueCRs.
type ClearManagerMultiKueueCRsOptions struct {
	KnownSecretNames         []string
	DeleteAllQueues          bool
	AdmissionCheckName       string
	MultiKueueConfigName     string
	WorkerClusterNames       []string
	WaitTimeout              time.Duration
	DeleteClusterQueuesFirst bool
}

// ClearManagerMultiKueueCRs deletes MultiKueue CRs and worker kubeconfig Secrets on a manager chamber.
func ClearManagerMultiKueueCRs(ctx context.Context, mgr *ChamberManager, opts ClearManagerMultiKueueCRsOptions) error {
	cc := mgr.ChamberClient()
	if cc == nil {
		return fmt.Errorf("chamber %q is not connected", mgr.ChamberNamespace)
	}
	waitTimeout := opts.WaitTimeout
	if waitTimeout <= 0 {
		waitTimeout = 15 * time.Second
	}
	const api = "/apis/kueue.x-k8s.io/v1beta2"

	if opts.DeleteAllQueues {
		if opts.DeleteClusterQueuesFirst {
			cqPath := api + "/clusterqueues"
			if deleteCollectionByPath(ctx, cc, cqPath, func(o map[string]any) string {
				if n := metaName(o); n != "" {
					return cqPath + "/" + n
				}
				return ""
			}) > 0 {
				WaitCollectionEmpty(ctx, cc, cqPath, nil, min(waitTimeout, 15*time.Second), "ClusterQueues", mgr.ChamberNamespace)
			}
		}
		for _, col := range []string{"admissionchecks", "multikueueconfigs", "multikueueclusters"} {
			listPath := api + "/" + col
			if deleteCollectionByPath(ctx, cc, listPath, func(o map[string]any) string {
				if n := metaName(o); n != "" {
					return listPath + "/" + n
				}
				return ""
			}) > 0 {
				WaitCollectionEmpty(ctx, cc, listPath, nil, min(waitTimeout, 10*time.Second), col, mgr.ChamberNamespace)
			}
		}

		secretNames := map[string]bool{}
		for _, s := range opts.KnownSecretNames {
			if s != "" {
				secretNames[s] = true
			}
		}
		if secs, err := cc.ListItems(ctx, "/api/v1/namespaces/kueue-system/secrets", k8sclient.DefaultRequestOptions()); err == nil {
			for _, sec := range secs {
				meta := mapVal(sec["metadata"])
				name := strVal(meta["name"])
				if name == "" {
					continue
				}
				partOf := strVal(mapVal(meta["labels"])["app.kubernetes.io/part-of"])
				if secretNames[name] ||
					partOf == schema.MultiKueuePartOfLabelValue ||
					partOf == "kueue-optimizer-testrunner" ||
					strings.HasPrefix(name, "multikueue-") ||
					strings.HasSuffix(name, "-kubeconfig") ||
					(strings.HasPrefix(name, "mk-") && strings.HasSuffix(name, "-kc")) {
					secretNames[name] = true
				}
			}
		}
		sortedSecs := make([]string, 0, len(secretNames))
		for sn := range secretNames {
			sortedSecs = append(sortedSecs, sn)
		}
		sort.Strings(sortedSecs)
		for _, sn := range sortedSecs {
			_ = cc.DeleteObj(ctx, "v1", "Secret", "kueue-system", sn, true)
		}
		return nil
	}

	if opts.AdmissionCheckName != "" {
		_ = cc.DeleteObj(ctx, "kueue.x-k8s.io/v1beta2", "AdmissionCheck", "", opts.AdmissionCheckName, true)
		target := opts.AdmissionCheckName
		WaitCollectionEmpty(ctx, cc, api+"/admissionchecks", func(o map[string]any) bool {
			return metaName(o) == target
		}, min(waitTimeout, 10*time.Second), fmt.Sprintf("AdmissionCheck '%s'", target), mgr.ChamberNamespace)
	}
	if opts.MultiKueueConfigName != "" {
		_ = cc.DeleteObj(ctx, "kueue.x-k8s.io/v1beta2", "MultiKueueConfig", "", opts.MultiKueueConfigName, true)
		target := opts.MultiKueueConfigName
		WaitCollectionEmpty(ctx, cc, api+"/multikueueconfigs", func(o map[string]any) bool {
			return metaName(o) == target
		}, min(waitTimeout, 10*time.Second), fmt.Sprintf("MultiKueueConfig '%s'", target), mgr.ChamberNamespace)
	}
	if len(opts.WorkerClusterNames) > 0 {
		targets := map[string]bool{}
		for _, cname := range opts.WorkerClusterNames {
			if cname != "" {
				targets[cname] = true
				_ = cc.DeleteObj(ctx, "kueue.x-k8s.io/v1beta2", "MultiKueueCluster", "", cname, true)
			}
		}
		if len(targets) > 0 {
			WaitCollectionEmpty(ctx, cc, api+"/multikueueclusters", func(o map[string]any) bool {
				return targets[metaName(o)]
			}, min(waitTimeout, 10*time.Second), "MultiKueueClusters", mgr.ChamberNamespace)
		}
	}

	scopedSecrets := map[string]bool{}
	for _, s := range opts.KnownSecretNames {
		if s != "" {
			scopedSecrets[s] = true
		}
	}
	lblSel := url.QueryEscape("app.kubernetes.io/part-of=" + schema.MultiKueuePartOfLabelValue)
	if secs, err := cc.ListItems(ctx, "/api/v1/namespaces/kueue-system/secrets?labelSelector="+lblSel, k8sclient.DefaultRequestOptions()); err == nil {
		for _, sec := range secs {
			if sn := metaName(sec); sn != "" {
				scopedSecrets[sn] = true
			}
		}
	}
	sortedSecs := make([]string, 0, len(scopedSecrets))
	for sn := range scopedSecrets {
		sortedSecs = append(sortedSecs, sn)
	}
	sort.Strings(sortedSecs)
	for _, sn := range sortedSecs {
		_ = cc.DeleteObj(ctx, "v1", "Secret", "kueue-system", sn, true)
	}
	return nil
}

// CleanupChamberKueueResourcesOptions configures CleanupChamberKueueResourcesViaAPI.
type CleanupChamberKueueResourcesOptions struct {
	WorkloadNamespace       string
	ExtraNamespaces         []string
	IsManager               bool
	DeleteAllQueues         bool
	ClusterQueueName        string
	LocalQueueName          string
	ResourceFlavorName      string
	AdmissionCheckName      string
	MultiKueueConfigName    string
	WorkerClusterNames      []string
	WorkerSecretNames       []string
	DeleteNamespace         bool
	BackgroundPropagation   bool
	IncludeDefaultNamespace bool
	WaitTimeout             time.Duration
}

// CleanupChamberKueueResourcesViaAPI performs 5-wave dependency-ordered cleanup over HTTPS API
// to prevent Kueue finalizer deadlocks across workloads, queues, MultiKueue CRs, and flavors.
func CleanupChamberKueueResourcesViaAPI(ctx context.Context, mgr *ChamberManager, opts CleanupChamberKueueResourcesOptions) error {
	cc := mgr.ChamberClient()
	if cc == nil {
		return fmt.Errorf("chamber %q is not connected", mgr.ChamberNamespace)
	}
	waitTimeout := opts.WaitTimeout
	if waitTimeout <= 0 {
		waitTimeout = 30 * time.Second
	}
	const api = "/apis/kueue.x-k8s.io/v1beta2"
	wlNS := opts.WorkloadNamespace

	targetNamespaces := map[string]bool{}
	if wlNS != "" && !schema.CoreSystemNamespaces[wlNS] {
		targetNamespaces[wlNS] = true
	}
	for _, ns := range opts.ExtraNamespaces {
		if ns != "" && !schema.CoreSystemNamespaces[ns] {
			targetNamespaces[ns] = true
		}
	}
	if opts.DeleteAllQueues {
		if nsItems, err := cc.ListItems(ctx, "/api/v1/namespaces", k8sclient.DefaultRequestOptions()); err == nil {
			for _, nsObj := range nsItems {
				if n := metaName(nsObj); n != "" && !schema.SystemNamespaces[n] {
					targetNamespaces[n] = true
				}
			}
		}
		for _, col := range []string{"workloads", "localqueues"} {
			if items, err := cc.ListItems(ctx, api+"/"+col, k8sclient.DefaultRequestOptions()); err == nil {
				for _, item := range items {
					nsVal := strings.TrimSpace(strVal(mapVal(item["metadata"])["namespace"]))
					if nsVal != "" && !schema.CoreSystemNamespaces[nsVal] {
						targetNamespaces[nsVal] = true
					}
				}
			}
		}
		if opts.IncludeDefaultNamespace {
			targetNamespaces["default"] = true
		}
	}

	sortedNS := make([]string, 0, len(targetNamespaces))
	for ns := range targetNamespaces {
		sortedNS = append(sortedNS, ns)
	}
	sort.Strings(sortedNS)

	bg := ""
	if opts.BackgroundPropagation {
		bg = "?propagationPolicy=Background"
	}

	// Wave 1: Delete parent workloads -> child Jobs/ReplicaSets -> Pods + wait Pods empty.
	waves := [][]string{
		{
			"/apis/jobset.x-k8s.io/v1alpha2/namespaces/%s/jobsets" + bg,
			"/apis/apps/v1/namespaces/%s/deployments" + bg,
			"/apis/apps/v1/namespaces/%s/statefulsets" + bg,
		},
		{
			"/apis/batch/v1/namespaces/%s/jobs" + bg,
			"/apis/apps/v1/namespaces/%s/replicasets" + bg,
		},
		{
			"/api/v1/namespaces/%s/pods",
		},
	}
	for _, wave := range waves {
		var paths []string
		for _, ns := range sortedNS {
			for _, tmpl := range wave {
				paths = append(paths, fmt.Sprintf(tmpl, ns))
			}
		}
		deletePathsParallel(ctx, cc, paths)
	}
	if opts.DeleteAllQueues {
		WaitCollectionEmpty(ctx, cc, "/api/v1/pods", func(p map[string]any) bool {
			ns := strVal(mapVal(p["metadata"])["namespace"])
			if ns == "" {
				ns = "default"
			}
			return targetNamespaces[ns]
		}, min(waitTimeout, 10*time.Second), "workload Pods", mgr.ChamberNamespace)
	} else if wlNS != "" {
		WaitCollectionEmpty(ctx, cc, fmt.Sprintf("/api/v1/namespaces/%s/pods", wlNS), nil, min(waitTimeout, 10*time.Second), "", mgr.ChamberNamespace)
	}

	// Wave 2: Delete Workloads + wait empty.
	wlPaths := make([]string, 0, len(sortedNS))
	for _, ns := range sortedNS {
		wlPaths = append(wlPaths, fmt.Sprintf("%s/namespaces/%s/workloads", api, ns))
	}
	deletePathsParallel(ctx, cc, wlPaths)
	if opts.DeleteAllQueues {
		WaitCollectionEmpty(ctx, cc, api+"/workloads", func(w map[string]any) bool {
			ns := strVal(mapVal(w["metadata"])["namespace"])
			if ns == "" {
				ns = "default"
			}
			return targetNamespaces[ns]
		}, min(waitTimeout, 15*time.Second), "Workloads", mgr.ChamberNamespace)
	} else if wlNS != "" {
		WaitCollectionEmpty(ctx, cc, fmt.Sprintf("%s/namespaces/%s/workloads", api, wlNS), nil, min(waitTimeout, 15*time.Second), "", mgr.ChamberNamespace)
	}

	// Wave 3: Delete LocalQueues -> ClusterQueues + wait ClusterQueues empty.
	if opts.DeleteAllQueues {
		lqPaths := make([]string, 0, len(sortedNS))
		for _, ns := range sortedNS {
			lqPaths = append(lqPaths, fmt.Sprintf("%s/namespaces/%s/localqueues", api, ns))
		}
		deletePathsParallel(ctx, cc, lqPaths)
		if opts.BackgroundPropagation {
			WaitCollectionEmpty(ctx, cc, api+"/localqueues", func(lq map[string]any) bool {
				ns := strVal(mapVal(lq["metadata"])["namespace"])
				if ns == "" {
					ns = "default"
				}
				return targetNamespaces[ns]
			}, min(waitTimeout, 10*time.Second), "LocalQueues", mgr.ChamberNamespace)
		}
		if deleteCollectionByPath(ctx, cc, api+"/clusterqueues", func(o map[string]any) string {
			if n := metaName(o); n != "" {
				return api + "/clusterqueues/" + n
			}
			return ""
		}) > 0 {
			WaitCollectionEmpty(ctx, cc, api+"/clusterqueues", nil, min(waitTimeout, 15*time.Second), "ClusterQueues", mgr.ChamberNamespace)
		}
	} else {
		if opts.LocalQueueName != "" {
			_ = cc.DeleteObj(ctx, "kueue.x-k8s.io/v1beta2", "LocalQueue", wlNS, opts.LocalQueueName, true)
		}
		if opts.ClusterQueueName != "" {
			_ = cc.DeleteObj(ctx, "kueue.x-k8s.io/v1beta2", "ClusterQueue", "", opts.ClusterQueueName, true)
			deadline := time.Now().Add(min(waitTimeout, 15*time.Second))
			for time.Now().Before(deadline) {
				stCQ, _, _ := cc.APIRequest(ctx, http.MethodGet, api+"/clusterqueues/"+opts.ClusterQueueName, nil, "", k8sclient.DefaultRequestOptions())
				if stCQ == http.StatusNotFound {
					break
				}
				timer := time.NewTimer(250 * time.Millisecond)
				select {
				case <-ctx.Done():
					timer.Stop()
					return ctx.Err()
				case <-timer.C:
				}
			}
		}
	}

	// Wave 4: On manager, delete MultiKueue CRs and kubeconfig Secrets.
	if opts.IsManager {
		if err := ClearManagerMultiKueueCRs(ctx, mgr, ClearManagerMultiKueueCRsOptions{
			KnownSecretNames:         opts.WorkerSecretNames,
			DeleteAllQueues:          opts.DeleteAllQueues,
			AdmissionCheckName:       opts.AdmissionCheckName,
			MultiKueueConfigName:     opts.MultiKueueConfigName,
			WorkerClusterNames:       opts.WorkerClusterNames,
			WaitTimeout:              waitTimeout,
			DeleteClusterQueuesFirst: false,
		}); err != nil {
			return err
		}
	}

	// Wave 5: Delete ResourceFlavors, TAS/scheduling prereqs, and optional workload Namespace.
	if opts.DeleteAllQueues {
		rfPath := api + "/resourceflavors"
		if deleteCollectionByPath(ctx, cc, rfPath, func(o map[string]any) string {
			if n := metaName(o); n != "" {
				return rfPath + "/" + n
			}
			return ""
		}) > 0 {
			WaitCollectionEmpty(ctx, cc, rfPath, nil, min(waitTimeout, 10*time.Second), "ResourceFlavors", mgr.ChamberNamespace)
		}
		for _, listPath := range []string{
			api + "/topologies",
			api + "/cohorts",
			api + "/workloadpriorityclasses",
			"/apis/node.k8s.io/v1/runtimeclasses",
		} {
			lp := listPath
			deleteCollectionByPath(ctx, cc, lp, func(o map[string]any) string {
				if n := metaName(o); n != "" {
					return lp + "/" + n
				}
				return ""
			})
		}
		const pcPath = "/apis/scheduling.k8s.io/v1/priorityclasses"
		deleteCollectionByPath(ctx, cc, pcPath, func(o map[string]any) string {
			n := metaName(o)
			if n != "" && !strings.HasPrefix(n, "system-") {
				return pcPath + "/" + n
			}
			return ""
		})
	} else if opts.ResourceFlavorName != "" {
		_ = cc.DeleteObj(ctx, "kueue.x-k8s.io/v1beta2", "ResourceFlavor", "", opts.ResourceFlavorName, true)
	}

	if opts.DeleteNamespace && wlNS != "" && wlNS != "default" {
		_ = cc.DeleteObj(ctx, "v1", "Namespace", "", wlNS, true)
	}
	return nil
}

// CleanupMultiKueueWorkloadsViaAPI cleans workloads, queues, and MultiKueue CRs across all federation chambers.
func CleanupMultiKueueWorkloadsViaAPI(
	ctx context.Context,
	federation *MultiKueueFederation,
	deleteNamespace bool,
	waitTimeout time.Duration,
) []string {
	topo := federation.Topology
	type target struct {
		cm    *ChamberManager
		isMgr bool
	}
	targets := make([]target, 0, 1+len(topo.Workers))
	targets = append(targets, target{cm: federation.Manager, isMgr: true})
	for _, ow := range federation.OrderedWorkers() {
		targets = append(targets, target{cm: ow.Manager, isMgr: false})
	}
	workerClusters := make([]string, len(topo.Workers))
	workerSecrets := make([]string, len(topo.Workers))
	for i, w := range topo.Workers {
		workerClusters[i] = w.ClusterName
		workerSecrets[i] = w.SecretName
	}

	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		errs []string
	)
	for _, t := range targets {
		wg.Add(1)
		go func(t target) {
			defer wg.Done()
			if _, err := t.cm.EnsureKWOKConnection(ctx, false); err != nil {
				mu.Lock()
				errs = append(errs, fmt.Sprintf("%s: %v", t.cm.ChamberNamespace, err))
				mu.Unlock()
				return
			}
			o := CleanupChamberKueueResourcesOptions{
				WorkloadNamespace:  topo.WorkloadNamespace,
				IsManager:          t.isMgr,
				DeleteAllQueues:    false,
				ClusterQueueName:   topo.ClusterQueueName,
				LocalQueueName:     topo.LocalQueueName,
				ResourceFlavorName: topo.ResourceFlavorName,
				DeleteNamespace:    deleteNamespace,
				WaitTimeout:        waitTimeout,
			}
			if t.isMgr {
				o.AdmissionCheckName = topo.AdmissionCheckName
				o.MultiKueueConfigName = topo.MultiKueueConfigName
				o.WorkerClusterNames = workerClusters
				o.WorkerSecretNames = workerSecrets
			}
			if err := CleanupChamberKueueResourcesViaAPI(ctx, t.cm, o); err != nil {
				mu.Lock()
				errs = append(errs, fmt.Sprintf("%s: %v", t.cm.ChamberNamespace, err))
				mu.Unlock()
			}
		}(t)
	}
	wg.Wait()
	sort.Strings(errs)
	return errs
}
