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
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// IsMultiKueueScenarioDir returns true when scenarioDir contains management/infra.json and >= 1 worker dir with infra.json.
func IsMultiKueueScenarioDir(scenarioDir string) bool {
	if strings.TrimSpace(scenarioDir) == "" {
		return false
	}
	mgrInfra := filepath.Join(scenarioDir, ManagementClusterKey, "infra.json")
	info, err := os.Stat(mgrInfra)
	if err != nil || info.IsDir() {
		return false
	}
	entries, err := os.ReadDir(scenarioDir)
	if err != nil {
		return false
	}
	for _, ent := range entries {
		if !ent.IsDir() || strings.HasPrefix(ent.Name(), ".") || ent.Name() == ManagementClusterKey {
			continue
		}
		wInfra := filepath.Join(scenarioDir, ent.Name(), "infra.json")
		if wInfo, wErr := os.Stat(wInfra); wErr == nil && !wInfo.IsDir() {
			return true
		}
	}
	return false
}

// EnsureMultiKueueClusterKubeconfig ensures a MultiKueueCluster doc specifies spec.clusterSource.kubeConfig pointing to secretName.
// Always strips spec.clusterSource.clusterProfileRef to satisfy Kueue's ExactlyOneOf CEL rule.
func EnsureMultiKueueClusterKubeconfig(doc map[string]any, secretName string, forceSecretName bool) map[string]any {
	if doc == nil || asString(doc["kind"]) != "MultiKueueCluster" || secretName == "" {
		return doc
	}
	spec := ensureMap(doc, "spec")
	cs := ensureMap(spec, "clusterSource")
	delete(cs, "clusterProfileRef")
	kc := asMap(cs["kubeConfig"])
	if forceSecretName || kc == nil || asString(kc["locationType"]) != "Secret" || strings.TrimSpace(asString(kc["location"])) == "" {
		cs["kubeConfig"] = map[string]any{
			"locationType": "Secret",
			"location":     secretName,
		}
	}
	return doc
}

// iterMultiKueueClusterInfraEvents streams only MultiKueueCluster events from infra.json without loading the whole file.
func iterMultiKueueClusterInfraEvents(infraPath string) ([]map[string]any, error) {
	f, err := os.Open(infraPath)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	var events []map[string]any
	reader := bufio.NewReaderSize(f, 256*1024)
	checkedFirst := false
	for {
		line, readErr := reader.ReadString('\n')
		trimmed := strings.TrimSpace(line)
		if trimmed != "" {
			if !checkedFirst {
				checkedFirst = true
				if strings.HasPrefix(trimmed, "[") {
					allEvs, err := schema.LoadJSONLEvents(infraPath, false)
					if err != nil {
						return nil, err
					}
					for _, ev := range allEvs {
						if pl := asMap(ev["payload"]); pl != nil && asString(pl["kind"]) == "MultiKueueCluster" {
							events = append(events, ev)
						}
					}
					return events, nil
				}
			}
			if strings.Contains(trimmed, "MultiKueueCluster") {
				var ev map[string]any
				if err := json.Unmarshal([]byte(trimmed), &ev); err != nil {
					return nil, err
				}
				if ev != nil {
					events = append(events, ev)
				}
			}
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return nil, readErr
		}
	}
	return events, nil
}

type discoveredWorkerDir struct {
	ClusterName string
	Directory   string
	SecretName  string
}

func discoverClusterDirs(scenarioDir string, mgrInfraEvents []map[string]any) (string, []discoveredWorkerDir, error) {
	resolved, err := filepath.Abs(scenarioDir)
	if err != nil {
		return "", nil, err
	}
	mgrDir := filepath.Join(resolved, ManagementClusterKey)
	mgrInfraPath := filepath.Join(mgrDir, "infra.json")
	if info, statErr := os.Stat(mgrInfraPath); statErr != nil || info.IsDir() {
		return "", nil, fmt.Errorf("MultiKueue scenario directory '%s' is missing 'management/infra.json'", resolved)
	}

	entries, err := os.ReadDir(resolved)
	if err != nil {
		return "", nil, err
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name() < entries[j].Name() })

	workerDirsByName := make(map[string]string)
	for _, ent := range entries {
		if !ent.IsDir() || strings.HasPrefix(ent.Name(), ".") || ent.Name() == ManagementClusterKey {
			continue
		}
		childPath := filepath.Join(resolved, ent.Name())
		if info, statErr := os.Stat(filepath.Join(childPath, "infra.json")); statErr != nil || info.IsDir() {
			continue
		}
		cName, vErr := schema.ValidateDNSSubdomain(ent.Name(), fmt.Sprintf("MultiKueue worker directory '%s'", ent.Name()))
		if vErr != nil {
			return "", nil, vErr
		}
		if schema.ReservedWorkerClusterNames[cName] {
			return "", nil, fmt.Errorf("MultiKueue worker directory '%s' uses a name reserved for the management cluster", ent.Name())
		}
		workerDirsByName[cName] = childPath
	}
	if len(workerDirsByName) == 0 {
		return "", nil, fmt.Errorf("MultiKueue scenario directory '%s' must contain at least one worker subdirectory with infra.json", resolved)
	}

	events := mgrInfraEvents
	if events == nil {
		events, err = iterMultiKueueClusterInfraEvents(mgrInfraPath)
		if err != nil {
			return "", nil, err
		}
	}

	secretByCluster := make(map[string]string)
	var orderedNames []string
	seenNames := make(map[string]bool)
	for _, ev := range events {
		if asString(ev["eventType"]) == "Deleted" {
			continue
		}
		pl := asMap(ev["payload"])
		if pl == nil || asString(pl["kind"]) != "MultiKueueCluster" {
			continue
		}
		rawName := strings.TrimSpace(asString(asMap(pl["metadata"])["name"]))
		if rawName == "" {
			continue
		}
		cName, vErr := schema.ValidateDNSSubdomain(rawName, "MultiKueueCluster metadata.name")
		if vErr != nil {
			return "", nil, vErr
		}
		if !seenNames[cName] {
			seenNames[cName] = true
			orderedNames = append(orderedNames, cName)
		}
		kcBlk := asMap(asMap(asMap(pl["spec"])["clusterSource"])["kubeConfig"])
		locType := strings.TrimSpace(asString(kcBlk["locationType"]))
		loc := strings.TrimSpace(asString(kcBlk["location"]))
		if loc != "" && (locType == "" || locType == "Secret") {
			validSec, sErr := schema.ValidateDNSSubdomain(loc, fmt.Sprintf("MultiKueueCluster '%s' kubeConfig.location", cName))
			if sErr != nil {
				return "", nil, sErr
			}
			secretByCluster[cName] = validSec
		}
	}

	var missing []string
	for _, cName := range orderedNames {
		if _, ok := workerDirsByName[cName]; !ok {
			missing = append(missing, cName)
		}
	}
	if len(missing) > 0 {
		return "", nil, fmt.Errorf(
			"management/infra.json references MultiKueueCluster(s) %v without matching worker subdirectories in '%s'",
			missing, resolved,
		)
	}

	for _, cName := range sortedMapKeys(workerDirsByName) {
		if !seenNames[cName] {
			seenNames[cName] = true
			orderedNames = append(orderedNames, cName)
		}
	}

	workers := make([]discoveredWorkerDir, 0, len(orderedNames))
	for _, cName := range orderedNames {
		secName := secretByCluster[cName]
		if secName == "" {
			var sErr error
			secName, sErr = chamber.DefaultWorkerSecretName(cName)
			if sErr != nil {
				return "", nil, sErr
			}
		}
		workers = append(workers, discoveredWorkerDir{
			ClusterName: cName,
			Directory:   workerDirsByName[cName],
			SecretName:  secName,
		})
	}
	return mgrDir, workers, nil
}

// PlanMultiKueueChambersOptions configures PlanMultiKueueChambers.
type PlanMultiKueueChambersOptions struct {
	NamespacePrefix    string
	BasePort           int
	BasePrometheusPort *int
	BaseRegistryPort   *int
	MgrInfraEvents     []map[string]any
}

// PlanMultiKueueChambers derives chamber namespaces and localhost ports for management (first) and all workers.
func PlanMultiKueueChambers(scenarioDir string, opts PlanMultiKueueChambersOptions) ([]ChamberAddress, error) {
	if opts.NamespacePrefix == "" {
		opts.NamespacePrefix = schema.DefaultMultiKueueNamespacePrefix
	}
	if opts.BasePort == 0 {
		opts.BasePort = schema.DefaultAPIServerPort
	}
	mgrDir, workers, err := discoverClusterDirs(scenarioDir, opts.MgrInfraEvents)
	if err != nil {
		return nil, err
	}
	prefix, err := schema.ValidateDNSLabel(opts.NamespacePrefix, "namespace prefix")
	if err != nil {
		return nil, err
	}
	mgrNS, err := chamber.ManagerChamberNamespace(prefix)
	if err != nil {
		return nil, err
	}

	seenNS := map[string]bool{mgrNS: true}
	workerNSS := make([]string, 0, len(workers))
	for _, w := range workers {
		wNS, err := chamber.WorkerChamberNamespace(prefix, w.ClusterName)
		if err != nil {
			return nil, err
		}
		if seenNS[wNS] {
			return nil, fmt.Errorf("duplicate chamber namespace across federation: '%s'", wNS)
		}
		seenNS[wNS] = true
		workerNSS = append(workerNSS, wNS)
	}

	mgrPorts, workerPorts, err := chamber.AllocateFederationPorts(chamber.AllocateFederationPortsOptions{
		ManagerNamespace:   mgrNS,
		WorkerNamespaces:   workerNSS,
		BasePort:           opts.BasePort,
		BasePrometheusPort: opts.BasePrometheusPort,
		BaseRegistryPort:   opts.BaseRegistryPort,
	})
	if err != nil {
		return nil, err
	}

	addresses := make([]ChamberAddress, 0, 1+len(workers))
	addresses = append(addresses, ChamberAddress{
		ClusterKey:       ManagementClusterKey,
		Directory:        mgrDir,
		ChamberNamespace: mgrNS,
		APIServerPort:    mgrPorts[0],
		PrometheusPort:   mgrPorts[1],
		RegistryPort:     mgrPorts[2],
	})
	for i, w := range workers {
		addresses = append(addresses, ChamberAddress{
			ClusterKey:       w.ClusterName,
			Directory:        w.Directory,
			ChamberNamespace: workerNSS[i],
			APIServerPort:    workerPorts[i][0],
			PrometheusPort:   workerPorts[i][1],
			RegistryPort:     workerPorts[i][2],
			SecretName:       w.SecretName,
		})
	}
	return addresses, nil
}

// LoadMultiKueueOptions configures LoadMultiKueueScenarioBundle.
type LoadMultiKueueOptions struct {
	NamespacePrefix                 string
	BasePort                        int
	BasePrometheusPort              *int
	BaseRegistryPort                *int
	Speedup                         float64
	MinPodDurationSec               float64
	InfinitePodDurationSec          float64
	DefaultExecSec                  float64
	InitialWindowSec                *float64
	SkipInitialOffset               bool
	PauseImageOverride              string
	OverrideWorkloadNamespace       string
	OverrideQueueingStrategy        string
	OverrideCQFairSharingPreemption bool
	InfraPodsNamespace              string
	InterruptedDurationMultiplier   *float64
	InterruptedDurationOverride     *schema.InterruptedDurationOverride
	MissingDurationPolicy           string
	ErrOut                          io.Writer
}

// LoadMultiKueueScenarioBundle loads and synchronizes 1 management chamber + N worker chambers.
func LoadMultiKueueScenarioBundle(scenarioDir string, opts LoadMultiKueueOptions) (*MultiKueueScenarioBundle, error) {
	resolvedDir, err := filepath.Abs(scenarioDir)
	if err != nil {
		return nil, err
	}
	mgrDir := filepath.Join(resolvedDir, ManagementClusterKey)
	if info, statErr := os.Stat(filepath.Join(mgrDir, "infra.json")); statErr != nil || info.IsDir() {
		return nil, fmt.Errorf("MultiKueue scenario directory '%s' is missing 'management/infra.json'", resolvedDir)
	}

	mgrPreloaded, err := PreloadScenarioInputs(mgrDir, "", "", "")
	if err != nil {
		return nil, err
	}
	addresses, err := PlanMultiKueueChambers(resolvedDir, PlanMultiKueueChambersOptions{
		NamespacePrefix:    opts.NamespacePrefix,
		BasePort:           opts.BasePort,
		BasePrometheusPort: opts.BasePrometheusPort,
		BaseRegistryPort:   opts.BaseRegistryPort,
		MgrInfraEvents:     mgrPreloaded.InfraEvents,
	})
	if err != nil {
		return nil, err
	}
	mgrAddr, workerAddrs := addresses[0], addresses[1:]
	workerOrder := make([]string, len(workerAddrs))
	secretByWorker := make(map[string]string, len(workerAddrs))
	for i, a := range workerAddrs {
		workerOrder[i] = a.ClusterKey
		secretByWorker[a.ClusterKey] = a.SecretName
	}

	preloaded := map[string]*PreloadedScenarioInputs{ManagementClusterKey: mgrPreloaded}
	for _, a := range workerAddrs {
		p, err := PreloadScenarioInputs(a.Directory, "", "", "")
		if err != nil {
			return nil, err
		}
		preloaded[a.ClusterKey] = p
	}

	var globalT0Override *float64
	for _, p := range preloaded {
		if ep, ok := p.FirstEpoch(); ok {
			if globalT0Override == nil || ep < *globalT0Override {
				v := ep
				globalT0Override = &v
			}
		}
	}

	skipInit := opts.SkipInitialOffset
	loadOne := func(addr ChamberAddress, effStartOverride *float64) (*ScenarioBundle, error) {
		return LoadScenarioBundle(LoadScenarioOptions{
			ScenarioDir:                     addr.Directory,
			Speedup:                         opts.Speedup,
			MinPodDurationSec:               opts.MinPodDurationSec,
			InfinitePodDurationSec:          opts.InfinitePodDurationSec,
			DefaultExecSec:                  opts.DefaultExecSec,
			InitialWindowSec:                opts.InitialWindowSec,
			SkipInitialOffset:               &skipInit,
			PauseImageOverride:              opts.PauseImageOverride,
			OverrideWorkloadNamespace:       opts.OverrideWorkloadNamespace,
			OverrideQueueingStrategy:        opts.OverrideQueueingStrategy,
			OverrideCQFairSharingPreemption: opts.OverrideCQFairSharingPreemption,
			InfraPodsNamespace:              opts.InfraPodsNamespace,
			InterruptedDurationMultiplier:   opts.InterruptedDurationMultiplier,
			InterruptedDurationOverride:     opts.InterruptedDurationOverride,
			MissingDurationPolicy:           opts.MissingDurationPolicy,
			PreserveMultiKueue:              true,
			GlobalT0EpochOverride:           globalT0Override,
			GlobalEffectiveStartOverride:    effStartOverride,
			IsMultiKueueWorker:              addr.ClusterKey != ManagementClusterKey,
			PreloadedInputs:                 preloaded[addr.ClusterKey],
		})
	}

	bundles := make(map[string]*ScenarioBundle, len(addresses))
	for _, a := range addresses {
		b, err := loadOne(a, nil)
		if err != nil {
			return nil, err
		}
		bundles[a.ClusterKey] = b
	}

	globalT0Epoch := 0.0
	if globalT0Override != nil {
		globalT0Epoch = *globalT0Override
	} else {
		first := true
		for _, b := range bundles {
			if first || b.T0Epoch < globalT0Epoch {
				globalT0Epoch = b.T0Epoch
				first = false
			}
		}
	}

	// 3-pass global effective_start_epoch convergence across all chambers.
	globalEffStart := bundles[ManagementClusterKey].T0Epoch
	if opts.SkipInitialOffset {
		for pass := 0; pass < 3; pass++ {
			foundEarliest := false
			minEarliest := 0.0
			for _, b := range bundles {
				if ep, ok := earliestPostT0Epoch(b); ok {
					if !foundEarliest || ep < minEarliest {
						minEarliest = ep
						foundEarliest = true
					}
				}
			}
			targetEffStart := globalT0Epoch
			if foundEarliest && minEarliest > targetEffStart {
				targetEffStart = minEarliest
			}
			reloadedAny := false
			for _, a := range addresses {
				if math.Abs(bundles[a.ClusterKey].EffectiveStartEpoch-targetEffStart) > 1e-6 {
					tCopy := targetEffStart
					b, err := loadOne(a, &tCopy)
					if err != nil {
						return nil, err
					}
					bundles[a.ClusterKey] = b
					reloadedAny = true
				}
			}
			globalEffStart = targetEffStart
			if !reloadedAny {
				break
			}
		}
	}

	mgrBundle := bundles[ManagementClusterKey]
	for mkcName, mkcDoc := range mgrBundle.MultiKueueClusters {
		if sec, ok := secretByWorker[mkcName]; ok {
			EnsureMultiKueueClusterKubeconfig(mkcDoc, sec, true)
		}
	}
	for _, doc := range mgrBundle.PrereqAndQueueDocs {
		if asString(doc["kind"]) == "MultiKueueCluster" {
			mkcName := asString(asMap(doc["metadata"])["name"])
			if sec, ok := secretByWorker[mkcName]; ok {
				EnsureMultiKueueClusterKubeconfig(doc, sec, true)
			}
		}
	}
	for i := range mgrBundle.ScheduledInfraEvents {
		ie := &mgrBundle.ScheduledInfraEvents[i]
		if ie.ObjectKind == "MultiKueueCluster" && ie.Manifest != nil {
			if sec, ok := secretByWorker[ie.Name]; ok {
				EnsureMultiKueueClusterKubeconfig(ie.Manifest, sec, true)
			}
		}
	}

	wrkBundles := make(map[string]*ScenarioBundle, len(workerOrder))
	for _, wName := range workerOrder {
		wrkBundles[wName] = bundles[wName]
	}

	mgrOrigin := schema.DefaultMultiKueueOrigin
	if mgrBundle.KueueConfiguration != nil && mgrBundle.KueueConfiguration.MultiKueueRaw != nil {
		if o := strings.TrimSpace(asString(mgrBundle.KueueConfiguration.MultiKueueRaw["origin"])); o != "" {
			mgrOrigin = o
		}
	}
	initialLinks, linkedWorkerKeys, mgmtLocalIWLs := matchInitialLinks(mgrBundle, wrkBundles, workerOrder, mgrOrigin, opts.ErrOut)

	workerSpecs := make([]chamber.WorkerChamberSpec, 0, len(workerAddrs))
	workerBundleMap := make(map[string]*MultiKueueWorkerBundle, len(workerAddrs))
	for _, a := range workerAddrs {
		wb := wrkBundles[a.ClusterKey]
		nCnt, nCPU, nMem, nPods := summarizeWorkerNodeGeometry(wb.Nodes)
		wSpec := chamber.WorkerChamberSpec{
			ClusterName:      a.ClusterKey,
			ChamberNamespace: a.ChamberNamespace,
			APIServerPort:    a.APIServerPort,
			PrometheusPort:   a.PrometheusPort,
			RegistryPort:     a.RegistryPort,
			SecretName:       a.SecretName,
			NodeCount:        nCnt,
			NodeCPU:          nCPU,
			NodeMemoryGB:     nMem,
			NodePods:         nPods,
		}
		workerSpecs = append(workerSpecs, wSpec)
		linked := linkedWorkerKeys[a.ClusterKey]
		var localIWLs []InitialWorkloadPodGroup
		for _, iwl := range wb.InitialWorkloads {
			if linked[[2]string{iwl.Namespace, iwl.WorkloadName}] {
				continue
			}
			if iwl.MultiKueueOrigin != "" || iwl.PrebuiltWorkloadName != "" || iwl.MultiKueueOriginUID != "" {
				if opts.ErrOut != nil {
					ownerLbl := iwl.OwnerName
					if ownerLbl == "" {
						ownerLbl = iwl.WorkloadName
					}
					fmt.Fprintf(
						opts.ErrOut,
						"WARNING: Worker '%s' t0 workload '%s/%s' carries MultiKueue metadata (origin=%q, prebuilt=%q, origin_uid=%q) but matched no management t0 workload; skipping local bootstrap to avoid duplication.\n",
						a.ClusterKey, iwl.Namespace, ownerLbl, iwl.MultiKueueOrigin, iwl.PrebuiltWorkloadName, iwl.MultiKueueOriginUID,
					)
				}
				continue
			}
			localIWLs = append(localIWLs, iwl)
		}
		workerBundleMap[a.ClusterKey] = &MultiKueueWorkerBundle{
			ClusterName:           a.ClusterKey,
			Bundle:                wb,
			WorkerSpec:            wSpec,
			LocalInitialWorkloads: localIWLs,
		}
	}

	primaryLQ := ""
	for _, doc := range mgrBundle.PrereqAndQueueDocs {
		if asString(doc["kind"]) == "LocalQueue" {
			meta := asMap(doc["metadata"])
			ns := asString(meta["namespace"])
			if ns == "" {
				ns = "default"
			}
			if ns == mgrBundle.PrimaryWorkloadNamespace {
				primaryLQ = asString(meta["name"])
				break
			}
		}
	}
	if primaryLQ == "" {
		for _, doc := range mgrBundle.PrereqAndQueueDocs {
			if asString(doc["kind"]) == "LocalQueue" {
				primaryLQ = asString(asMap(doc["metadata"])["name"])
				break
			}
		}
	}
	if primaryLQ == "" {
		primaryLQ = "default-lq"
	}

	primaryRF := ""
	for _, doc := range mgrBundle.PrereqAndQueueDocs {
		if asString(doc["kind"]) == "ResourceFlavor" {
			if name := asString(asMap(doc["metadata"])["name"]); name != "" {
				primaryRF = name
				break
			}
		}
	}
	if primaryRF == "" {
		primaryRF = schema.DefaultFlavorName
	}

	var mkACCands []string
	for name, doc := range mgrBundle.AdmissionChecks {
		if asString(asMap(doc["spec"])["controllerName"]) == MultiKueueControllerName {
			mkACCands = append(mkACCands, name)
		}
	}
	sort.Strings(mkACCands)
	acName := schema.DefaultMultiKueueAdmissionCheckName
	if len(mkACCands) > 0 {
		acName = mkACCands[0]
	}

	mkCfgNames := sortedMapKeys(mgrBundle.MultiKueueConfigs)
	cfgName := schema.DefaultMultiKueueConfigName
	if len(mkCfgNames) > 0 {
		cfgName = mkCfgNames[0]
	}

	cqName := "default-cq"
	if len(mgrBundle.ClusterQueueNames) > 0 {
		cqName = mgrBundle.ClusterQueueNames[0]
	}

	topology := &chamber.MultiKueueTopology{
		ManagerNamespace:      mgrAddr.ChamberNamespace,
		ManagerAPIServerPort:  mgrAddr.APIServerPort,
		ManagerPrometheusPort: mgrAddr.PrometheusPort,
		ManagerRegistryPort:   mgrAddr.RegistryPort,
		Workers:               workerSpecs,
		WorkloadNamespace:     mgrBundle.PrimaryWorkloadNamespace,
		ResourceFlavorName:    primaryRF,
		ClusterQueueName:      cqName,
		LocalQueueName:        primaryLQ,
		AdmissionCheckName:    acName,
		MultiKueueConfigName:  cfgName,
		QueueingStrategy:      mgrBundle.QueueingStrategy,
		RegistryPortExplicit:  opts.BaseRegistryPort != nil,
	}

	globalTEnd := globalT0Epoch
	for _, b := range bundles {
		if b.TEndEpoch > globalTEnd {
			globalTEnd = b.TEndEpoch
		}
	}

	return &MultiKueueScenarioBundle{
		ScenarioDir:                     resolvedDir,
		Management:                      mgrBundle,
		Workers:                         workerBundleMap,
		WorkerOrder:                     workerOrder,
		Topology:                        topology,
		InitialLinks:                    initialLinks,
		ManagementLocalInitialWorkloads: mgmtLocalIWLs,
		GlobalT0Epoch:                   globalT0Epoch,
		GlobalEffectiveStartEpoch:       globalEffStart,
		GlobalTEndEpoch:                 globalTEnd,
	}, nil
}
