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

package multikueue

import (
	"cmp"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"unicode"

	"github.com/gke-labs/kueue-optimizer/internal/scenariogen/common"
)

// ExpectedScenarioIDs lists the canonical 30 scenario IDs mk01..mk30.
var ExpectedScenarioIDs = func() []string {
	ids := make([]string, 30)
	for i := range 30 {
		ids[i] = fmt.Sprintf("mk%02d", i+1)
	}
	return ids
}()

var slugRe = regexp.MustCompile(`^[a-z0-9]+(-[a-z0-9]+)*$`)

// ValidateOptions provides optional external validators so internal/scenariogen/multikueue
// stays decoupled from pkg/chamber and pkg/runner.
type ValidateOptions struct {
	// ValidateCmdFlagsFn, when non-nil, validates shell-split spec.CmdFlags tokens.
	ValidateCmdFlagsFn func(tokens []string) error
	// ValidateConfigFn, when non-nil, validates each Kueue Configuration payload.
	ValidateConfigFn func(cfg map[string]any, sourceDesc string) error
}

type tripleKey struct {
	ns   string
	kind string
	name string
}

type nsNameKey struct {
	ns   string
	name string
}

func infraObjects(cluster *ClusterEvents, kind string) []common.OrderedObj {
	var out []common.OrderedObj
	for _, ev := range cluster.Infra {
		pl, ok := ev.GetObj("payload")
		if ok && pl.GetString("kind") == kind {
			out = append(out, pl)
		}
	}
	return out
}

func objSliceField(obj common.OrderedObj, key string) []common.OrderedObj {
	v, ok := obj.Get(key)
	if !ok || v == nil {
		return nil
	}
	switch x := v.(type) {
	case []common.OrderedObj:
		return x
	case []any:
		out := make([]common.OrderedObj, 0, len(x))
		for _, elem := range x {
			if o, ok := elem.(common.OrderedObj); ok {
				out = append(out, o)
			}
		}
		return out
	default:
		return nil
	}
}

func stringSliceField(obj common.OrderedObj, key string) []string {
	v, ok := obj.Get(key)
	if !ok || v == nil {
		return nil
	}
	switch x := v.(type) {
	case []string:
		return x
	case []any:
		out := make([]string, 0, len(x))
		for _, elem := range x {
			if s, ok := elem.(string); ok {
				out = append(out, s)
			}
		}
		return out
	default:
		return nil
	}
}

func metaName(obj common.OrderedObj) string {
	meta, _ := obj.GetObj("metadata")
	return meta.GetString("name")
}

func metaNS(obj common.OrderedObj, fallback string) string {
	meta, _ := obj.GetObj("metadata")
	ns := meta.GetString("namespace")
	if ns == "" {
		return fallback
	}
	return ns
}

func queueAndPriorityProblems(cluster *ClusterEvents, opts *ValidateOptions) []string {
	var problems []string
	topologies := make(map[string]bool)
	for _, topo := range infraObjects(cluster, "Topology") {
		topologies[metaName(topo)] = true
	}
	flavors := infraObjects(cluster, "ResourceFlavor")
	flavorNames := make(map[string]bool, len(flavors))
	for _, rf := range flavors {
		flavorNames[metaName(rf)] = true
	}
	cohorts := infraObjects(cluster, "Cohort")
	cohortNames := make(map[string]bool, len(cohorts))
	for _, co := range cohorts {
		cohortNames[metaName(co)] = true
	}
	cqs := infraObjects(cluster, "ClusterQueue")
	cqNames := make(map[string]bool, len(cqs))
	for _, cq := range cqs {
		cqNames[metaName(cq)] = true
	}
	acNames := make(map[string]bool)
	for _, ac := range infraObjects(cluster, "AdmissionCheck") {
		acNames[metaName(ac)] = true
	}

	// Topology -> ResourceFlavor -> Cohort / ClusterQueue -> LocalQueue referential integrity.
	for _, rf := range flavors {
		spec, _ := rf.GetObj("spec")
		topo := spec.GetString("topologyName")
		if topo != "" && !topologies[topo] {
			problems = append(problems, fmt.Sprintf("ResourceFlavor '%s' references undefined Topology '%s'", metaName(rf), topo))
		}
	}

	for _, co := range cohorts {
		spec, _ := co.GetObj("spec")
		for _, rg := range objSliceField(spec, "resourceGroups") {
			for _, fl := range objSliceField(rg, "flavors") {
				flName := fl.GetString("name")
				if !flavorNames[flName] {
					problems = append(problems, fmt.Sprintf("Cohort '%s' references undefined ResourceFlavor '%s'", metaName(co), flName))
				}
			}
		}
	}

	for _, cq := range cqs {
		cqName := metaName(cq)
		cqSpec, _ := cq.GetObj("spec")
		if cohortRef := cqSpec.GetString("cohortName"); cohortRef != "" && !cohortNames[cohortRef] {
			problems = append(problems, fmt.Sprintf("ClusterQueue '%s' references undefined Cohort '%s'", cqName, cohortRef))
		}
		for _, rg := range objSliceField(cqSpec, "resourceGroups") {
			for _, fl := range objSliceField(rg, "flavors") {
				flName := fl.GetString("name")
				if !flavorNames[flName] {
					problems = append(problems, fmt.Sprintf("ClusterQueue '%s' references undefined ResourceFlavor '%s'", cqName, flName))
				}
			}
		}
		acStrat, _ := cqSpec.GetObj("admissionChecksStrategy")
		for _, acEntry := range objSliceField(acStrat, "admissionChecks") {
			acName := acEntry.GetString("name")
			if !acNames[acName] {
				problems = append(problems, fmt.Sprintf("ClusterQueue '%s' references undefined AdmissionCheck '%s'", cqName, acName))
			}
		}
	}

	lqToCQ := make(map[nsNameKey]string)
	for _, lq := range infraObjects(cluster, "LocalQueue") {
		lqNS := metaNS(lq, DefaultNS)
		lqName := metaName(lq)
		spec, _ := lq.GetObj("spec")
		cqRef := spec.GetString("clusterQueue")
		lqToCQ[nsNameKey{ns: lqNS, name: lqName}] = cqRef
		if !cqNames[cqRef] {
			problems = append(problems, fmt.Sprintf("LocalQueue '%s/%s' references undefined ClusterQueue '%s'", lqNS, lqName, cqRef))
		}
	}

	priorities := make(map[string]int)
	for _, pc := range infraObjects(cluster, "WorkloadPriorityClass") {
		if val, ok := pc.GetInt("value"); ok {
			priorities[metaName(pc)] = val
		}
	}

	for _, cfg := range infraObjects(cluster, "Configuration") {
		if opts != nil && opts.ValidateConfigFn != nil {
			if err := opts.ValidateConfigFn(cfg.ToMap(), fmt.Sprintf("%s Configuration", cluster.Name)); err != nil {
				problems = append(problems, err.Error())
			}
		}
		if afs, ok := cfg.GetObj("admissionFairSharing"); ok {
			if rw, ok := afs.GetObj("resourceWeights"); ok {
				for _, kv := range rw {
					if b, isBool := kv.Value.(bool); isBool {
						problems = append(problems, fmt.Sprintf("Configuration.admissionFairSharing.resourceWeights[%q] must be numeric, not bool: %v", kv.Key, b))
					}
				}
			}
		}
	}

	wfKeys := make(map[tripleKey]bool)
	for _, ev := range cluster.Workflows {
		pl, _ := ev.GetObj("payload")
		wfNS := pl.GetString("namespace")
		if wfNS == "" {
			wfNS = DefaultNS
		}
		wfKind := pl.GetString("objectKind")
		wfName := pl.GetString("name")
		wfLQ := pl.GetString("localQueueName")
		wfKeys[tripleKey{ns: wfNS, kind: wfKind, name: wfName}] = true

		obj, _ := pl.GetObj("object")
		meta, _ := obj.GetObj("metadata")
		labels, _ := meta.GetObj("labels")
		prio := labels.GetString("kueue.x-k8s.io/priority-class")
		if _, ok := lqToCQ[nsNameKey{ns: wfNS, name: wfLQ}]; !ok {
			problems = append(problems, fmt.Sprintf("workflow '%s/%s' targets undefined LocalQueue '%s/%s'", wfNS, wfName, wfNS, wfLQ))
		}
		if prio == "" {
			problems = append(problems, fmt.Sprintf("workflow '%s/%s' is missing label 'kueue.x-k8s.io/priority-class'", wfNS, wfName))
		} else if _, ok := priorities[prio]; !ok {
			problems = append(problems, fmt.Sprintf("workflow '%s/%s' uses undefined WorkloadPriorityClass '%s'", wfNS, wfName, prio))
		}
	}

	execKeys := make(map[tripleKey]bool)
	for _, ev := range cluster.ExecTimes {
		pl, _ := ev.GetObj("payload")
		exNS := pl.GetString("namespace")
		if exNS == "" {
			exNS = DefaultNS
		}
		lq := pl.GetString("localQueueName")
		cq := pl.GetString("clusterQueueName")
		prio := pl.GetString("priorityClassName")
		ownerKind := pl.GetString("ownerKind")
		ownerName := pl.GetString("ownerName")
		tk := tripleKey{ns: exNS, kind: ownerKind, name: ownerName}
		execKeys[tk] = true

		if lqToCQ[nsNameKey{ns: exNS, name: lq}] != cq {
			problems = append(problems, fmt.Sprintf("execution record of '%s/%s' pairs LocalQueue '%s/%s' with ClusterQueue '%s'", exNS, ownerName, exNS, lq, cq))
		}
		prioVal, hasPrio := priorities[prio]
		if !hasPrio {
			problems = append(problems, fmt.Sprintf("execution record of '%s/%s' uses undefined WorkloadPriorityClass '%s'", exNS, ownerName, prio))
		} else if pl.Has("priority") {
			if recPrio, ok := pl.GetInt("priority"); !ok || recPrio != prioVal {
				rawPrio, _ := pl.Get("priority")
				problems = append(problems, fmt.Sprintf("execution record of '%s/%s' has priority %v, but WorkloadPriorityClass '%s' is %d", exNS, ownerName, rawPrio, prio, prioVal))
			}
		}
		if !wfKeys[tk] {
			problems = append(problems, fmt.Sprintf("execution record references '%s/%s/%s' not found in workflows.json", exNS, ownerKind, ownerName))
		}
	}

	var missing []tripleKey
	for k := range wfKeys {
		if !execKeys[k] {
			missing = append(missing, k)
		}
	}
	slices.SortFunc(missing, compareTripleKey)
	for _, mk := range missing {
		problems = append(problems, fmt.Sprintf("workflow '%s/%s/%s' has no record in execution-time.json", mk.ns, mk.kind, mk.name))
	}
	return problems
}

func compareTripleKey(a, b tripleKey) int {
	if c := cmp.Compare(a.ns, b.ns); c != 0 {
		return c
	}
	if c := cmp.Compare(a.kind, b.kind); c != 0 {
		return c
	}
	return cmp.Compare(a.name, b.name)
}

func podPlacementProblems(worker *ClusterEvents) []string {
	nodeSet := make(map[string]bool)
	for _, node := range infraObjects(worker, "Node") {
		nodeSet[metaName(node)] = true
	}
	sortedNodes := make([]string, 0, len(nodeSet))
	for n := range nodeSet {
		sortedNodes = append(sortedNodes, n)
	}
	slices.Sort(sortedNodes)

	occupant := make(map[string]string)
	var problems []string
	for _, ev := range worker.Infra {
		pl, ok := ev.GetObj("payload")
		if !ok || pl.GetString("kind") != "Pod" || ev.GetString("eventType") != "New" {
			continue
		}
		place := pl.GetString("placement")
		podName := pl.GetString("name")
		if !nodeSet[place] {
			problems = append(problems, fmt.Sprintf("Pod '%s' placement '%s' not found in worker Nodes %v", podName, place, sortedNodes))
		} else if existing, taken := occupant[place]; taken {
			problems = append(problems, fmt.Sprintf("Pods '%s' and '%s' are both pinned to node '%s' at t0", existing, podName, place))
		} else {
			occupant[place] = podName
		}
	}
	return problems
}

func multiKueueCrossClusterProblems(spec *MultiKueueScenarioSpec) []string {
	var problems []string
	mgmt := spec.Management
	mkcNames := make(map[string]bool)
	for _, mkc := range infraObjects(mgmt, "MultiKueueCluster") {
		mkcNames[metaName(mkc)] = true
	}

	mkcfgClusters := make(map[string][]string)
	for _, cfg := range infraObjects(mgmt, "MultiKueueConfig") {
		cfgName := metaName(cfg)
		cfgSpec, _ := cfg.GetObj("spec")
		cList := stringSliceField(cfgSpec, "clusters")
		mkcfgClusters[cfgName] = cList
		if len(cList) == 0 {
			problems = append(problems, fmt.Sprintf("management: MultiKueueConfig '%s' has an empty clusters list", cfgName))
		}
		for _, cName := range cList {
			if !mkcNames[cName] {
				problems = append(problems, fmt.Sprintf("management: MultiKueueConfig '%s' references undefined MultiKueueCluster '%s'", cfgName, cName))
			}
		}
	}

	acToWorkers := make(map[string][]string)
	for _, ac := range infraObjects(mgmt, "AdmissionCheck") {
		acName := metaName(ac)
		acSpec, _ := ac.GetObj("spec")
		params, _ := acSpec.GetObj("parameters")
		if params.GetString("kind") == "MultiKueueConfig" {
			cfgRef := params.GetString("name")
			if workers, ok := mkcfgClusters[cfgRef]; !ok {
				problems = append(problems, fmt.Sprintf("management: AdmissionCheck '%s' references undefined MultiKueueConfig '%s'", acName, cfgRef))
			} else {
				acToWorkers[acName] = workers
			}
		}
	}

	cqToWorkers := make(map[string]map[string]bool)
	for _, cq := range infraObjects(mgmt, "ClusterQueue") {
		cqName := metaName(cq)
		cqSpec, _ := cq.GetObj("spec")
		acStrat, _ := cqSpec.GetObj("admissionChecksStrategy")
		wSet := make(map[string]bool)
		for _, acEntry := range objSliceField(acStrat, "admissionChecks") {
			for _, wn := range acToWorkers[acEntry.GetString("name")] {
				wSet[wn] = true
			}
		}
		if len(wSet) > 0 {
			cqToWorkers[cqName] = wSet
		}
	}

	workerLQs := make(map[string]map[nsNameKey]bool, len(spec.Workers))
	for wn, w := range spec.Workers {
		lqs := make(map[nsNameKey]bool)
		for _, lq := range infraObjects(w, "LocalQueue") {
			lqs[nsNameKey{ns: metaNS(lq, DefaultNS), name: metaName(lq)}] = true
		}
		workerLQs[wn] = lqs
	}
	for _, lq := range infraObjects(mgmt, "LocalQueue") {
		lqKey := nsNameKey{ns: metaNS(lq, DefaultNS), name: metaName(lq)}
		lqSpec, _ := lq.GetObj("spec")
		cqRef := lqSpec.GetString("clusterQueue")
		targets := make([]string, 0, len(cqToWorkers[cqRef]))
		for wn := range cqToWorkers[cqRef] {
			targets = append(targets, wn)
		}
		slices.Sort(targets)
		for _, wn := range targets {
			if lqs, ok := workerLQs[wn]; ok && !lqs[lqKey] {
				problems = append(problems, fmt.Sprintf("%s: missing LocalQueue '%s/%s' required by management ClusterQueue '%s'", wn, lqKey.ns, lqKey.name, cqRef))
			}
		}
	}

	mgmtT0Assigned := make(map[tripleKey]string)
	for _, ev := range mgmt.ExecTimes {
		if ev.GetString("eventType") != "Admitted" {
			continue
		}
		pl, _ := ev.GetObj("payload")
		ns := pl.GetString("namespace")
		if ns == "" {
			ns = DefaultNS
		}
		key := tripleKey{ns: ns, kind: pl.GetString("ownerKind"), name: pl.GetString("ownerName")}
		if assigned := pl.GetString("assignedClusterName"); assigned != "" {
			mgmtT0Assigned[key] = assigned
		}
	}

	mgmtT0Wfs := make(map[tripleKey]bool)
	for _, ev := range mgmt.Workflows {
		if ev.GetString("workloadState") != "Admitted" {
			continue
		}
		pl, _ := ev.GetObj("payload")
		ns := pl.GetString("namespace")
		if ns == "" {
			ns = DefaultNS
		}
		mgmtT0Wfs[tripleKey{ns: ns, kind: pl.GetString("objectKind"), name: pl.GetString("name")}] = true
	}

	workerT0MKWfs := make(map[string]map[tripleKey]bool, len(spec.Workers))
	for _, wn := range spec.WorkerNames() {
		w := spec.Workers[wn]
		wSet := make(map[tripleKey]bool)
		for _, ev := range w.Workflows {
			if ev.GetString("workloadState") != "Admitted" {
				continue
			}
			pl, _ := ev.GetObj("payload")
			obj, _ := pl.GetObj("object")
			meta, _ := obj.GetObj("metadata")
			labels, _ := meta.GetObj("labels")
			if labels.GetString("kueue.x-k8s.io/multikueue-origin") != "" {
				ns := pl.GetString("namespace")
				if ns == "" {
					ns = DefaultNS
				}
				wSet[tripleKey{ns: ns, kind: pl.GetString("objectKind"), name: pl.GetString("name")}] = true
			}
		}
		workerT0MKWfs[wn] = wSet
	}

	sortedMgmtKeys := make([]tripleKey, 0, len(mgmtT0Wfs))
	for k := range mgmtT0Wfs {
		sortedMgmtKeys = append(sortedMgmtKeys, k)
	}
	slices.SortFunc(sortedMgmtKeys, compareTripleKey)
	for _, key := range sortedMgmtKeys {
		targetW := mgmtT0Assigned[key]
		if targetW == "" || spec.Workers[targetW] == nil {
			problems = append(problems, fmt.Sprintf("management: t0 workload '%s/%s/%s' has invalid assignedClusterName '%s'", key.ns, key.kind, key.name, targetW))
		} else if !workerT0MKWfs[targetW][key] {
			problems = append(problems, fmt.Sprintf("%s: missing t0 MultiKueue worker counterpart for management workload '%s/%s/%s'", targetW, key.ns, key.kind, key.name))
		}
	}

	for _, wn := range spec.WorkerNames() {
		wKeys := make([]tripleKey, 0, len(workerT0MKWfs[wn]))
		for k := range workerT0MKWfs[wn] {
			wKeys = append(wKeys, k)
		}
		slices.SortFunc(wKeys, compareTripleKey)
		for _, key := range wKeys {
			if !mgmtT0Wfs[key] || mgmtT0Assigned[key] != wn {
				problems = append(problems, fmt.Sprintf("%s: t0 MultiKueue workload '%s/%s/%s' is not linked to management assignedClusterName='%s'", wn, key.ns, key.kind, key.name, wn))
			}
		}
	}
	return problems
}

func scenarioProblems(spec *MultiKueueScenarioSpec, byID map[string]*MultiKueueScenarioSpec, opts *ValidateOptions) []string {
	var problems []string
	if !slugRe.MatchString(spec.Slug) {
		problems = append(problems, fmt.Sprintf("slug '%s' must be lowercase kebab-case", spec.Slug))
	}

	if spec.CmdFlags != "" {
		tokens, err := shlexSplit(spec.CmdFlags)
		if err != nil {
			problems = append(problems, fmt.Sprintf("invalid cmd_flags %q: %v", spec.CmdFlags, err))
		} else if opts != nil && opts.ValidateCmdFlagsFn != nil {
			if flagErr := opts.ValidateCmdFlagsFn(tokens); flagErr != nil {
				problems = append(problems, fmt.Sprintf("invalid cmd_flags %q: %v", spec.CmdFlags, flagErr))
			}
		}
	}

	workerNames := spec.WorkerNames()
	if len(workerNames) < 2 || len(workerNames) > 4 {
		problems = append(problems, fmt.Sprintf("worker count must be 2-4, got %d", len(workerNames)))
	}
	expectedWorkers := make([]string, len(workerNames))
	for i := range workerNames {
		expectedWorkers[i] = fmt.Sprintf("worker-%02d", i+1)
	}
	if !slices.Equal(workerNames, expectedWorkers) {
		problems = append(problems, fmt.Sprintf("workers must be named worker-01..worker-NN in order, got %v", workerNames))
	}
	if spec.Management == nil || spec.Management.Name != Management {
		gotName := ""
		if spec.Management != nil {
			gotName = spec.Management.Name
		}
		problems = append(problems, fmt.Sprintf("management events are named '%s', expected '%s'", gotName, Management))
	}
	for _, wn := range workerNames {
		if w, ok := spec.Workers[wn]; !ok || w == nil || w.Name != wn {
			got := ""
			if w != nil {
				got = w.Name
			}
			problems = append(problems, fmt.Sprintf("workers['%s'] holds events named '%s'", wn, got))
		}
	}

	if spec.PairedWith != "" {
		twin := byID[spec.PairedWith]
		if twin == nil || twin == spec {
			problems = append(problems, fmt.Sprintf("paired_with '%s' is not another scenario id", spec.PairedWith))
		} else if twin.PairedWith != spec.ScenarioID {
			problems = append(problems, fmt.Sprintf("paired_with '%s' is not reciprocal (%s is paired with '%s')", spec.PairedWith, twin.ScenarioID, twin.PairedWith))
		}
	}

	regSet := make(map[string]bool)
	for _, mkc := range infraObjects(spec.Management, "MultiKueueCluster") {
		regSet[metaName(mkc)] = true
	}
	registered := make([]string, 0, len(regSet))
	for n := range regSet {
		registered = append(registered, n)
	}
	slices.Sort(registered)
	sortedWorkers := slices.Clone(workerNames)
	slices.Sort(sortedWorkers)
	if !slices.Equal(registered, sortedWorkers) {
		problems = append(problems, fmt.Sprintf("management registers MultiKueueClusters %v, but workers are %v", registered, sortedWorkers))
	}

	for _, cluster := range spec.Clusters() {
		for _, p := range queueAndPriorityProblems(cluster, opts) {
			problems = append(problems, fmt.Sprintf("%s: %s", cluster.Name, p))
		}
	}
	for _, wn := range workerNames {
		if w := spec.Workers[wn]; w != nil {
			for _, p := range podPlacementProblems(w) {
				problems = append(problems, fmt.Sprintf("%s: %s", w.Name, p))
			}
		}
	}
	problems = append(problems, multiKueueCrossClusterProblems(spec)...)
	return problems
}

// ValidateScenarios checks all suite-level, per-cluster, and cross-cluster invariants
// across the 30 MultiKueue scenarios, returning a multi-line error on any violation.
func ValidateScenarios(specs []*MultiKueueScenarioSpec, opts *ValidateOptions) error {
	var problems []string
	ids := make([]string, len(specs))
	slugCounts := make(map[string]int, len(specs))
	byID := make(map[string]*MultiKueueScenarioSpec, len(specs))
	for i, s := range specs {
		ids[i] = s.ScenarioID
		slugCounts[s.Slug]++
		byID[s.ScenarioID] = s
	}
	if !slices.Equal(ids, ExpectedScenarioIDs) {
		problems = append(problems, fmt.Sprintf("scenario ids must be exactly mk01..mk30 with no gaps or duplicates, got %v", ids))
	}
	var dupSlugs []string
	for slug, cnt := range slugCounts {
		if cnt > 1 {
			dupSlugs = append(dupSlugs, slug)
		}
	}
	slices.Sort(dupSlugs)
	if len(dupSlugs) > 0 {
		problems = append(problems, fmt.Sprintf("duplicate scenario slugs: %v", dupSlugs))
	}

	for _, spec := range specs {
		for _, p := range scenarioProblems(spec, byID, opts) {
			problems = append(problems, fmt.Sprintf("%s: %s", spec.ScenarioID, p))
		}
	}
	if len(problems) > 0 {
		var b strings.Builder
		b.WriteString("Invalid MultiKueue self-test suite:\n")
		for i, p := range problems {
			if i > 0 {
				b.WriteByte('\n')
			}
			b.WriteString("  - ")
			b.WriteString(p)
		}
		return fmt.Errorf("%s", b.String())
	}
	return nil
}

// BuildAll30Scenarios constructs, sorts, and validates all 30 scenarios (mk01-mk30).
func BuildAll30Scenarios(opts *ValidateOptions) ([]*MultiKueueScenarioSpec, error) {
	all := make([]*MultiKueueScenarioSpec, 0, 30)
	all = append(all, BuildCore15Scenarios()...)
	all = append(all, BuildAdvanced15Scenarios()...)
	slices.SortFunc(all, func(a, b *MultiKueueScenarioSpec) int {
		return cmp.Compare(a.ScenarioID, b.ScenarioID)
	})
	if err := ValidateScenarios(all, opts); err != nil {
		return nil, err
	}
	return all, nil
}

// shlexSplit performs POSIX-style shell word splitting (matching Python shlex.split).
func shlexSplit(input string) ([]string, error) {
	var tokens []string
	var cur strings.Builder
	inToken := false
	inSingle := false
	inDouble := false
	escaped := false

	for _, r := range input {
		if escaped {
			cur.WriteRune(r)
			inToken = true
			escaped = false
			continue
		}
		if inSingle {
			if r == '\'' {
				inSingle = false
			} else {
				cur.WriteRune(r)
			}
			continue
		}
		if inDouble {
			switch r {
			case '"':
				inDouble = false
			case '\\':
				escaped = true
			default:
				cur.WriteRune(r)
			}
			continue
		}
		switch {
		case r == '\\':
			escaped = true
			inToken = true
		case r == '\'':
			inSingle = true
			inToken = true
		case r == '"':
			inDouble = true
			inToken = true
		case unicode.IsSpace(r):
			if inToken {
				tokens = append(tokens, cur.String())
				cur.Reset()
				inToken = false
			}
		default:
			cur.WriteRune(r)
			inToken = true
		}
	}
	if escaped {
		return nil, fmt.Errorf("no escaped character")
	}
	if inSingle || inDouble {
		return nil, fmt.Errorf("no closing quotation")
	}
	if inToken {
		tokens = append(tokens, cur.String())
	}
	return tokens, nil
}
