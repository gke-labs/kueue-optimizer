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
	"errors"
	"fmt"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func deletePathsParallel(ctx context.Context, cc *k8sclient.ChamberClient, paths []string) error {
	if len(paths) == 0 {
		return nil
	}
	var (
		mu   sync.Mutex
		errs []error
	)
	if err := schema.RunBounded(ctx, paths, 24, func(c context.Context, p string) error {
		if dErr := cc.DeleteCollection(c, p, false); dErr != nil {
			if c.Err() != nil {
				return dErr
			}
			mu.Lock()
			errs = append(errs, dErr)
			mu.Unlock()
		}
		return nil
	}); err != nil {
		mu.Lock()
		errs = append(errs, err)
		mu.Unlock()
	}
	return errors.Join(errs...)
}

func deleteCollectionByPath(
	ctx context.Context,
	cc *k8sclient.ChamberClient,
	listPath string,
	listTimeout time.Duration,
	deletePathFn func(map[string]any) string,
) (int, error) {
	listCtx, cancel := context.WithTimeout(ctx, max(listTimeout, 15*time.Second))
	items, err := cc.ListItems(listCtx, listPath, k8sclient.DefaultRequestOptions())
	cancel()
	if err != nil {
		if k8sclient.IsStatusNotFound(err) {
			return 0, nil
		}
		return 0, err
	}
	if len(items) == 0 {
		return 0, nil
	}
	var paths []string
	for _, obj := range items {
		if p := deletePathFn(obj); p != "" {
			paths = append(paths, p)
		}
	}
	if len(paths) == 0 {
		return 0, nil
	}
	return len(paths), deletePathsParallel(ctx, cc, paths)
}

func deleteAllByName(ctx context.Context, cc *k8sclient.ChamberClient, listPath string, listTimeout time.Duration) (int, error) {
	return deleteCollectionByPath(ctx, cc, listPath, listTimeout, func(o map[string]any) string {
		if n := schema.MetaName(o); n != "" {
			return listPath + "/" + url.PathEscape(n)
		}
		return ""
	})
}

func nameEquals(target string) func(map[string]any) bool {
	return func(o map[string]any) bool {
		return schema.MetaName(o) == target
	}
}

func deleteSecretsSorted(ctx context.Context, cc *k8sclient.ChamberClient, secretNames map[string]bool) error {
	var errs []error
	for _, sn := range schema.SortedKeys(secretNames) {
		if err := cc.DeleteObj(ctx, "v1", "Secret", "kueue-system", sn, true); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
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
	for attempt := 0; ; attempt++ {
		if ctx.Err() != nil {
			return false
		}
		rem := time.Until(deadline)
		if attempt > 0 && rem <= 0 {
			break
		}
		reqTimeout := 5 * time.Second
		if rem > 0 && rem < reqTimeout {
			reqTimeout = rem
		}
		reqCtx, cancel := context.WithTimeout(ctx, reqTimeout)
		items, err := cc.ListItems(reqCtx, listPath, k8sclient.FastFailRequestOptions(reqTimeout))
		cancel()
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
		rem = time.Until(deadline)
		if rem <= 0 {
			break
		}
		if err := schema.SleepContext(ctx, min(250*time.Millisecond, rem)); err != nil {
			return false
		}
	}
	if warnLabel != "" {
		chamberWarnf(
			os.Stderr,
			"    WARNING: Timed out after %.0fs waiting for %s to clear in chamber '%s'; remaining objects may block downstream deletion.\n",
			timeout.Seconds(), warnLabel, chamberNS,
		)
	}
	return false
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
	var errs []error
	recordErr := func(err error) {
		if err != nil {
			errs = append(errs, err)
		}
	}

	if opts.DeleteAllQueues {
		if opts.DeleteClusterQueuesFirst {
			cqPath := api + "/clusterqueues"
			n, err := deleteAllByName(ctx, cc, cqPath, waitTimeout)
			recordErr(err)
			if n > 0 {
				WaitCollectionEmpty(ctx, cc, cqPath, nil, min(waitTimeout, 15*time.Second), "ClusterQueues", mgr.ChamberNamespace)
			}
		}
		for _, col := range []string{"admissionchecks", "multikueueconfigs", "multikueueclusters"} {
			listPath := api + "/" + col
			n, err := deleteAllByName(ctx, cc, listPath, waitTimeout)
			recordErr(err)
			if n > 0 {
				WaitCollectionEmpty(ctx, cc, listPath, nil, min(waitTimeout, 10*time.Second), col, mgr.ChamberNamespace)
			}
		}

		secretNames := map[string]bool{}
		for _, s := range opts.KnownSecretNames {
			if s != "" {
				secretNames[s] = true
			}
		}
		listCtx, listCancel := context.WithTimeout(ctx, max(waitTimeout, 15*time.Second))
		secs, err := cc.ListItems(listCtx, "/api/v1/namespaces/kueue-system/secrets", k8sclient.DefaultRequestOptions())
		listCancel()
		if err != nil {
			if !k8sclient.IsStatusNotFound(err) {
				recordErr(err)
			}
		} else {
			for _, sec := range secs {
				name := schema.MetaName(sec)
				if name == "" {
					continue
				}
				partOf := schema.AnyToString(schema.MetaLabels(sec)["app.kubernetes.io/part-of"])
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
		recordErr(deleteSecretsSorted(ctx, cc, secretNames))
		return errors.Join(errs...)
	}

	if opts.AdmissionCheckName != "" {
		recordErr(cc.DeleteObj(ctx, "kueue.x-k8s.io/v1beta2", "AdmissionCheck", "", opts.AdmissionCheckName, true))
		WaitCollectionEmpty(ctx, cc, api+"/admissionchecks", nameEquals(opts.AdmissionCheckName),
			min(waitTimeout, 10*time.Second), fmt.Sprintf("AdmissionCheck '%s'", opts.AdmissionCheckName), mgr.ChamberNamespace)
	}
	if opts.MultiKueueConfigName != "" {
		recordErr(cc.DeleteObj(ctx, "kueue.x-k8s.io/v1beta2", "MultiKueueConfig", "", opts.MultiKueueConfigName, true))
		WaitCollectionEmpty(ctx, cc, api+"/multikueueconfigs", nameEquals(opts.MultiKueueConfigName),
			min(waitTimeout, 10*time.Second), fmt.Sprintf("MultiKueueConfig '%s'", opts.MultiKueueConfigName), mgr.ChamberNamespace)
	}
	if len(opts.WorkerClusterNames) > 0 {
		targets := map[string]bool{}
		for _, cname := range opts.WorkerClusterNames {
			if cname != "" {
				targets[cname] = true
				recordErr(cc.DeleteObj(ctx, "kueue.x-k8s.io/v1beta2", "MultiKueueCluster", "", cname, true))
			}
		}
		if len(targets) > 0 {
			WaitCollectionEmpty(ctx, cc, api+"/multikueueclusters", func(o map[string]any) bool {
				return targets[schema.MetaName(o)]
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
	listCtx, listCancel := context.WithTimeout(ctx, max(waitTimeout, 15*time.Second))
	secs, err := cc.ListItems(listCtx, "/api/v1/namespaces/kueue-system/secrets?labelSelector="+lblSel, k8sclient.DefaultRequestOptions())
	listCancel()
	if err != nil {
		if !k8sclient.IsStatusNotFound(err) {
			recordErr(err)
		}
	} else {
		for _, sec := range secs {
			if sn := schema.MetaName(sec); sn != "" {
				scopedSecrets[sn] = true
			}
		}
	}
	recordErr(deleteSecretsSorted(ctx, cc, scopedSecrets))
	return errors.Join(errs...)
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
	var errs []error
	recordErr := func(err error) {
		if err != nil {
			errs = append(errs, err)
		}
	}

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
		listCtx, listCancel := context.WithTimeout(ctx, max(waitTimeout, 15*time.Second))
		nsItems, err := cc.ListItems(listCtx, "/api/v1/namespaces", k8sclient.DefaultRequestOptions())
		listCancel()
		if err != nil {
			if !k8sclient.IsStatusNotFound(err) {
				recordErr(err)
			}
		} else {
			for _, nsObj := range nsItems {
				if n := schema.MetaName(nsObj); n != "" && !schema.SystemNamespaces[n] {
					targetNamespaces[n] = true
				}
			}
		}
		for _, col := range []string{"workloads", "localqueues"} {
			cCtx, cCancel := context.WithTimeout(ctx, max(waitTimeout, 15*time.Second))
			items, lErr := cc.ListItems(cCtx, api+"/"+col, k8sclient.DefaultRequestOptions())
			cCancel()
			if lErr != nil {
				if !k8sclient.IsStatusNotFound(lErr) {
					recordErr(lErr)
				}
				continue
			}
			for _, item := range items {
				nsVal := strings.TrimSpace(schema.MetaNamespace(item))
				if nsVal != "" && !schema.CoreSystemNamespaces[nsVal] {
					targetNamespaces[nsVal] = true
				}
			}
		}
		if opts.IncludeDefaultNamespace {
			targetNamespaces["default"] = true
		}
	}

	sortedNS := schema.SortedKeys(targetNamespaces)
	inTargetNS := func(obj map[string]any) bool {
		return targetNamespaces[defaultObjNamespace(obj)]
	}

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
			escNS := url.PathEscape(ns)
			for _, tmpl := range wave {
				paths = append(paths, fmt.Sprintf(tmpl, escNS))
			}
		}
		recordErr(deletePathsParallel(ctx, cc, paths))
	}
	if opts.DeleteAllQueues {
		WaitCollectionEmpty(ctx, cc, "/api/v1/pods", inTargetNS, min(waitTimeout, 10*time.Second), "workload Pods", mgr.ChamberNamespace)
	} else if wlNS != "" {
		WaitCollectionEmpty(ctx, cc, fmt.Sprintf("/api/v1/namespaces/%s/pods", url.PathEscape(wlNS)), nil, min(waitTimeout, 10*time.Second), "", mgr.ChamberNamespace)
	}

	// Wave 2: Delete Workloads + wait empty.
	wlPaths := make([]string, 0, len(sortedNS))
	for _, ns := range sortedNS {
		wlPaths = append(wlPaths, fmt.Sprintf("%s/namespaces/%s/workloads", api, url.PathEscape(ns)))
	}
	recordErr(deletePathsParallel(ctx, cc, wlPaths))
	if opts.DeleteAllQueues {
		WaitCollectionEmpty(ctx, cc, api+"/workloads", inTargetNS, min(waitTimeout, 15*time.Second), "Workloads", mgr.ChamberNamespace)
	} else if wlNS != "" {
		WaitCollectionEmpty(ctx, cc, fmt.Sprintf("%s/namespaces/%s/workloads", api, url.PathEscape(wlNS)), nil, min(waitTimeout, 15*time.Second), "", mgr.ChamberNamespace)
	}

	// Wave 3: Delete LocalQueues -> ClusterQueues + wait ClusterQueues empty.
	if opts.DeleteAllQueues {
		lqPaths := make([]string, 0, len(sortedNS))
		for _, ns := range sortedNS {
			lqPaths = append(lqPaths, fmt.Sprintf("%s/namespaces/%s/localqueues", api, url.PathEscape(ns)))
		}
		recordErr(deletePathsParallel(ctx, cc, lqPaths))
		if opts.BackgroundPropagation {
			WaitCollectionEmpty(ctx, cc, api+"/localqueues", inTargetNS, min(waitTimeout, 10*time.Second), "LocalQueues", mgr.ChamberNamespace)
		}
		n, err := deleteAllByName(ctx, cc, api+"/clusterqueues", waitTimeout)
		recordErr(err)
		if n > 0 {
			WaitCollectionEmpty(ctx, cc, api+"/clusterqueues", nil, min(waitTimeout, 15*time.Second), "ClusterQueues", mgr.ChamberNamespace)
		}
	} else {
		if opts.LocalQueueName != "" {
			recordErr(cc.DeleteObj(ctx, "kueue.x-k8s.io/v1beta2", "LocalQueue", wlNS, opts.LocalQueueName, true))
		}
		if opts.ClusterQueueName != "" {
			recordErr(cc.DeleteObj(ctx, "kueue.x-k8s.io/v1beta2", "ClusterQueue", "", opts.ClusterQueueName, true))
			WaitCollectionEmpty(ctx, cc, api+"/clusterqueues", nameEquals(opts.ClusterQueueName),
				min(waitTimeout, 15*time.Second), "", mgr.ChamberNamespace)
			if err := ctx.Err(); err != nil {
				recordErr(err)
				return errors.Join(errs...)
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
			recordErr(err)
			if ctx.Err() != nil {
				return errors.Join(errs...)
			}
		}
	}

	// Wave 5: Delete ResourceFlavors, TAS/scheduling prereqs, and optional workload Namespace.
	if opts.DeleteAllQueues {
		rfPath := api + "/resourceflavors"
		n, err := deleteAllByName(ctx, cc, rfPath, waitTimeout)
		recordErr(err)
		if n > 0 {
			WaitCollectionEmpty(ctx, cc, rfPath, nil, min(waitTimeout, 10*time.Second), "ResourceFlavors", mgr.ChamberNamespace)
		}
		for _, listPath := range []string{
			api + "/topologies",
			api + "/cohorts",
			api + "/workloadpriorityclasses",
			"/apis/node.k8s.io/v1/runtimeclasses",
		} {
			_, lErr := deleteAllByName(ctx, cc, listPath, waitTimeout)
			recordErr(lErr)
		}
		const pcPath = "/apis/scheduling.k8s.io/v1/priorityclasses"
		_, pcErr := deleteCollectionByPath(ctx, cc, pcPath, waitTimeout, func(o map[string]any) string {
			n := schema.MetaName(o)
			if n != "" && !strings.HasPrefix(n, "system-") {
				return pcPath + "/" + n
			}
			return ""
		})
		recordErr(pcErr)
	} else if opts.ResourceFlavorName != "" {
		recordErr(cc.DeleteObj(ctx, "kueue.x-k8s.io/v1beta2", "ResourceFlavor", "", opts.ResourceFlavorName, true))
	}

	if opts.DeleteNamespace && wlNS != "" && wlNS != "default" {
		recordErr(cc.DeleteObj(ctx, "v1", "Namespace", "", wlNS, true))
	}
	return errors.Join(errs...)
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
		mu   sync.Mutex
		errs []string
	)
	_ = schema.RunBounded(context.Background(), targets, clampFederationWorkers(len(targets), 0), func(_ context.Context, t target) error {
		if _, err := t.cm.EnsureKWOKConnection(ctx, false); err != nil {
			mu.Lock()
			errs = append(errs, fmt.Sprintf("%s: %v", t.cm.ChamberNamespace, err))
			mu.Unlock()
			return nil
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
		return nil
	})
	slices.Sort(errs)
	return errs
}
