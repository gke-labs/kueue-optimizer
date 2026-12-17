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
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"os"
	"path/filepath"
	"sort"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// LoadScenarioBundle indexes execution-time.json first, then loads infra.json and workflows.json
// into a fully aligned ScenarioBundle.
func LoadScenarioBundle(opts LoadScenarioOptions) (*ScenarioBundle, error) {
	applyLoadScenarioDefaults(&opts)

	if math.IsNaN(opts.Speedup) || math.IsInf(opts.Speedup, 0) || opts.Speedup <= 0 {
		return nil, fmt.Errorf("speedup must be finite and > 0 (got %v).", opts.Speedup)
	}
	if math.IsNaN(opts.MinPodDurationSec) || math.IsInf(opts.MinPodDurationSec, 0) || opts.MinPodDurationSec <= 0 {
		return nil, fmt.Errorf("min_pod_duration_sec must be finite and > 0 (got %v).", opts.MinPodDurationSec)
	}
	if math.IsNaN(opts.DefaultExecSec) || math.IsInf(opts.DefaultExecSec, 0) || opts.DefaultExecSec <= 0 {
		return nil, fmt.Errorf("default_exec_sec must be finite and > 0 (got %v).", opts.DefaultExecSec)
	}
	if math.IsNaN(opts.InfinitePodDurationSec) || math.IsInf(opts.InfinitePodDurationSec, 0) || opts.InfinitePodDurationSec <= 0 {
		return nil, fmt.Errorf("infinite_pod_duration_sec must be finite and > 0 (got %v).", opts.InfinitePodDurationSec)
	}
	initialWindowSec := *opts.InitialWindowSec
	if math.IsNaN(initialWindowSec) || math.IsInf(initialWindowSec, 0) || initialWindowSec < 0 {
		return nil, fmt.Errorf("initial_window_sec must be finite and >= 0 (got %v).", initialWindowSec)
	}
	if opts.InterruptedDurationMultiplier != nil {
		m := *opts.InterruptedDurationMultiplier
		if math.IsNaN(m) || math.IsInf(m, 0) || m <= 1.0 {
			return nil, fmt.Errorf(
				"--interrupted-duration-multiplier must be > 1.0 so interrupted workloads replay longer than their interrupted recording (got %v).",
				m,
			)
		}
	}
	parsedOverride, err := schema.ParseInterruptedDurationOverride(opts.InterruptedDurationOverride)
	if err != nil {
		return nil, err
	}

	infraPodsNS, err := schema.ValidateDNSLabel(opts.InfraPodsNamespace, "infra_pods_namespace")
	if err != nil {
		return nil, err
	}
	overrideWLNS := opts.OverrideWorkloadNamespace
	if overrideWLNS != "" {
		overrideWLNS, err = schema.ValidateDNSLabel(overrideWLNS, "override_workload_namespace")
		if err != nil {
			return nil, err
		}
	}

	inputs := opts.PreloadedInputs
	if inputs == nil {
		inputs, err = PreloadScenarioInputs(opts.ScenarioDir, opts.InfraPath, opts.WorkflowsPath, opts.ExecutionTimePath)
		if err != nil {
			return nil, err
		}
	}

	localT0Epoch, t0ISO, tEndEpoch, tEndISO := computeTimelineBounds(
		inputs.InfraEventEpochs, inputs.WorkflowEventEpochs, inputs.ExecIndex,
	)
	t0Epoch := localT0Epoch
	if opts.GlobalT0EpochOverride != nil {
		t0Epoch = *opts.GlobalT0EpochOverride
		if tEndEpoch < t0Epoch {
			tEndEpoch = t0Epoch
			tEndISO = schema.FormatEpochISO(&tEndEpoch, true)
		}
		t0ISO = schema.FormatEpochISO(&t0Epoch, true)
	}

	pi, err := parseInfraResources(inputs.InfraEvents, inputs.InfraEventEpochs, inputs.InfraPath, parseInfraOptions{
		T0Epoch:                         t0Epoch,
		InitialWindowSec:                initialWindowSec,
		Speedup:                         opts.Speedup,
		OverrideWorkloadNamespace:       overrideWLNS,
		OverrideQueueingStrategy:        opts.OverrideQueueingStrategy,
		OverrideCQFairSharingPreemption: opts.OverrideCQFairSharingPreemption,
		PreserveMultiKueue:              opts.PreserveMultiKueue,
		InitialWindowAnchorEpoch:        &localT0Epoch,
		IsMultiKueueWorker:              opts.IsMultiKueueWorker,
		InfraPodsNamespace:              infraPodsNS,
		AdmissionCheckPolicy:            opts.AdmissionCheckPolicy,
	})
	if err != nil {
		return nil, err
	}

	kueueCfg := pi.KueueConfiguration
	if kueueCfg == nil {
		standaloneCfgPath := filepath.Join(inputs.ScenarioDir, "kueue-config.json")
		if rawBytes, readErr := os.ReadFile(standaloneCfgPath); readErr == nil {
			var doc map[string]any
			if err := json.Unmarshal(rawBytes, &doc); err != nil {
				return nil, fmt.Errorf("parse %s: %w", standaloneCfgPath, err)
			}
			kueueCfg, err = chamber.ParseKueueConfigurationPayload(doc, standaloneCfgPath)
			if err != nil {
				return nil, err
			}
		}
	}
	manageWithoutQueue := kueueCfg != nil && kueueCfg.ManageJobsWithoutQueueName != nil && *kueueCfg.ManageJobsWithoutQueueName

	knownParents := schema.CollectKnownParentWorkflows(inputs.WorkflowEvents, overrideWLNS)
	earliestAdmitByNS, err := schema.CollectNotAdmittedWorkflowAdmitEpochs(inputs.WorkflowEvents, knownParents, overrideWLNS, true)
	if err != nil {
		return nil, err
	}

	wfRes, err := scheduleWorkflows(inputs.WorkflowEvents, inputs.WorkflowEventEpochs, knownParents, inputs.ExecIndex, scheduleWorkflowsOptions{
		T0Epoch:                       t0Epoch,
		LocalT0Epoch:                  &localT0Epoch,
		Speedup:                       opts.Speedup,
		MinPodDurationSec:             opts.MinPodDurationSec,
		DefaultExecSec:                opts.DefaultExecSec,
		PauseImageOverride:            opts.PauseImageOverride,
		OverrideWorkloadNamespace:     overrideWLNS,
		InterruptedDurationMultiplier: opts.InterruptedDurationMultiplier,
		InterruptedDurationOverride:   parsedOverride,
		ManageJobsWithoutQueueName:    manageWithoutQueue,
		PreserveMultiKueue:            opts.PreserveMultiKueue,
		IsMultiKueueWorker:            opts.IsMultiKueueWorker,
	})
	if err != nil {
		return nil, err
	}

	skipInitialOffset := *opts.SkipInitialOffset
	initialJumpRawSec := 0.0
	initialJumpWallSec := 0.0
	if opts.GlobalEffectiveStartOverride != nil {
		initialJumpRawSec = max(0.0, *opts.GlobalEffectiveStartOverride-t0Epoch)
		initialJumpWallSec = initialJumpRawSec / opts.Speedup
	} else if skipInitialOffset && (len(wfRes.ScheduledWorkflows) > 0 || len(pi.ScheduledInfraEvents) > 0 || len(wfRes.ScheduledUpdates) > 0 || len(wfRes.ScheduledDeletions) > 0) {
		var candRawOffsets []float64
		if len(wfRes.ScheduledWorkflows) > 0 {
			foundNotAdm := false
			for _, w := range wfRes.ScheduledWorkflows {
				if w.TriggerReason == "initial_not_admitted" || w.TriggerReason == "post_t0_fast_admitted" {
					candRawOffsets = append(candRawOffsets, max(0.0, w.RawOffsetFromT0Sec))
					foundNotAdm = true
					break
				}
			}
			if !foundNotAdm && len(wfRes.AdmittedCandidates) == 0 {
				candRawOffsets = append(candRawOffsets, max(0.0, wfRes.ScheduledWorkflows[0].RawOffsetFromT0Sec))
			}
		}
		if len(pi.ScheduledInfraEvents) > 0 {
			candRawOffsets = append(candRawOffsets, max(0.0, pi.ScheduledInfraEvents[0].RawOffsetFromT0Sec))
		}
		if len(wfRes.ScheduledUpdates) > 0 {
			candRawOffsets = append(candRawOffsets, max(0.0, wfRes.ScheduledUpdates[0].RawOffsetFromT0Sec))
		}
		schedWFDelKeys := map[OwnerKey]bool{}
		for _, w := range wfRes.ScheduledWorkflows {
			schedWFDelKeys[OwnerKey{Namespace: w.Namespace, Kind: w.ObjectKind, Name: w.Name, IncarnationIndex: w.IncarnationIndex}] = true
			if w.ObjectKind == "Pod" {
				if pgN := getPodMetaAnnotationOrLabel(asMap(w.Manifest["metadata"]), "kueue.x-k8s.io/pod-group-name"); pgN != "" {
					schedWFDelKeys[OwnerKey{Namespace: w.Namespace, Kind: "PodGroup", Name: pgN, IncarnationIndex: w.IncarnationIndex}] = true
				}
			}
		}
		for _, d := range wfRes.ScheduledDeletions {
			if schedWFDelKeys[OwnerKey{Namespace: d.Namespace, Kind: d.ObjectKind, Name: d.Name, IncarnationIndex: d.IncarnationIndex}] {
				candRawOffsets = append(candRawOffsets, max(0.0, d.RawOffsetFromT0Sec))
				break
			}
		}
		if len(candRawOffsets) > 0 {
			initialJumpRawSec = candRawOffsets[0]
			for _, v := range candRawOffsets[1:] {
				if v < initialJumpRawSec {
					initialJumpRawSec = v
				}
			}
		}
		initialJumpWallSec = initialJumpRawSec / opts.Speedup
	}

	effectiveStartEpoch := t0Epoch + initialJumpRawSec
	effectiveStartISO := schema.FormatEpochISO(&effectiveStartEpoch, true)

	baseScheduledWorkflows := cloneScheduledWorkflows(wfRes.ScheduledWorkflows)
	baseScheduledUpdates := cloneScheduledUpdates(wfRes.ScheduledUpdates)
	baseScheduledDeletions := cloneScheduledDeletions(wfRes.ScheduledDeletions)
	baseInfraEvents := append([]ScheduledInfraEvent(nil), pi.ScheduledInfraEvents...)
	baseLQsByKey := make(map[schema.NamespaceNameKey]map[string]any, len(pi.LQsByKey))
	maps.Copy(baseLQsByKey, pi.LQsByKey)

	type buildPassResult struct {
		initWLs    []InitialWorkloadPodGroup
		initDeps   []InitialDeploymentBootstrap
		initPods   []InitialPodSpec
		schedWFs   []ScheduledWorkflow
		schedUpds  []ScheduledWorkflowUpdate
		schedDels  []ScheduledWorkflowDeletion
		expiredCnt int
		missWarns  []string
		impCnt     int
	}

	buildForEffectiveStart := func(effStartEp float64) (*buildPassResult, error) {
		pi.ScheduledInfraEvents = append([]ScheduledInfraEvent(nil), baseInfraEvents...)
		pi.LQsByKey = make(map[schema.NamespaceNameKey]map[string]any, len(baseLQsByKey))
		maps.Copy(pi.LQsByKey, baseLQsByKey)

		schedWFsIn := cloneScheduledWorkflows(baseScheduledWorkflows)
		schedDelsIn := cloneScheduledDeletions(baseScheduledDeletions)
		buildOpts := initialBuildOptions{
			T0Epoch:                       t0Epoch,
			LocalT0Epoch:                  &localT0Epoch,
			EffectiveStartEpoch:           effStartEp,
			InitialWindowSec:              initialWindowSec,
			Speedup:                       opts.Speedup,
			MinPodDurationSec:             opts.MinPodDurationSec,
			InfinitePodDurationSec:        opts.InfinitePodDurationSec,
			DefaultExecSec:                opts.DefaultExecSec,
			PauseImageOverride:            opts.PauseImageOverride,
			OverrideWorkloadNamespace:     overrideWLNS,
			InfraPodsNamespace:            infraPodsNS,
			InterruptedDurationMultiplier: opts.InterruptedDurationMultiplier,
			InterruptedDurationOverride:   parsedOverride,
			ManageJobsWithoutQueueName:    manageWithoutQueue,
			PreserveMultiKueue:            opts.PreserveMultiKueue,
			IsMultiKueueWorker:            opts.IsMultiKueueWorker,
		}
		suppressedNamesRun := make(map[string]map[string]bool, len(wfRes.SuppressedWorkerMKNamesByNS))
		for k, v := range wfRes.SuppressedWorkerMKNamesByNS {
			cp := make(map[string]bool, len(v))
			maps.Copy(cp, v)
			suppressedNamesRun[k] = cp
		}

		initWLs, initDeps, initPods, schedWFsOut, expiredCnt, err := buildInitialWorkloadsAndPods(
			pi, wfRes.AdmittedCandidates, schedWFsIn, schedDelsIn, earliestAdmitByNS,
			inputs.ExecIndex, buildOpts, wfRes.SuppressedWorkerMKKeys, suppressedNamesRun,
		)
		if err != nil {
			return nil, err
		}

		type depIncKey struct {
			ns   string
			name string
			inc  int
		}
		liveDepIncs := map[depIncKey]bool{}
		for _, w := range schedWFsOut {
			if w.ObjectKind == "Deployment" {
				liveDepIncs[depIncKey{ns: w.Namespace, name: w.Name, inc: w.IncarnationIndex}] = true
			}
		}
		for _, d := range initDeps {
			liveDepIncs[depIncKey{ns: d.Namespace, name: d.Name, inc: d.IncarnationIndex}] = true
		}
		var schedUpdsOut []ScheduledWorkflowUpdate
		for _, u := range baseScheduledUpdates {
			if u.ObjectKind != "Deployment" || liveDepIncs[depIncKey{ns: u.Namespace, name: u.Name, inc: u.IncarnationIndex}] {
				schedUpdsOut = append(schedUpdsOut, u)
			}
		}

		liveDelTargets := map[OwnerKey]bool{}
		for _, w := range schedWFsOut {
			liveDelTargets[OwnerKey{Namespace: w.Namespace, Kind: w.ObjectKind, Name: w.Name, IncarnationIndex: w.IncarnationIndex}] = true
			if w.ObjectKind == "Pod" {
				if pgN := getPodMetaAnnotationOrLabel(asMap(w.Manifest["metadata"]), "kueue.x-k8s.io/pod-group-name"); pgN != "" {
					liveDelTargets[OwnerKey{Namespace: w.Namespace, Kind: "PodGroup", Name: pgN, IncarnationIndex: w.IncarnationIndex}] = true
				}
			}
		}
		for _, d := range initDeps {
			liveDelTargets[OwnerKey{Namespace: d.Namespace, Kind: "Deployment", Name: d.Name, IncarnationIndex: d.IncarnationIndex}] = true
		}
		var schedDelsOut []ScheduledWorkflowDeletion
		for _, d := range schedDelsIn {
			if d.InitialWorkloadName != "" || liveDelTargets[OwnerKey{Namespace: d.Namespace, Kind: d.ObjectKind, Name: d.Name, IncarnationIndex: d.IncarnationIndex}] {
				schedDelsOut = append(schedDelsOut, d)
			}
		}

		missWarns, impCnt, err := applyMissingDurationPolicy(
			schedWFsOut, inputs.ExecIndex, opts.MissingDurationPolicy, opts.DefaultExecSec,
			opts.Speedup, opts.MinPodDurationSec, opts.InterruptedDurationMultiplier, parsedOverride, overrideWLNS,
		)
		if err != nil {
			return nil, err
		}

		schedulePostT0NonKueuePods(pi, schedWFsOut, initWLs, initDeps, initPods, buildOpts, suppressedNamesRun)

		sort.Slice(schedWFsOut, func(i, j int) bool {
			ri := roundTo(schedWFsOut[i].RawOffsetFromT0Sec, 6)
			rj := roundTo(schedWFsOut[j].RawOffsetFromT0Sec, 6)
			if ri != rj {
				return ri < rj
			}
			if schedWFsOut[i].CreationEpoch != schedWFsOut[j].CreationEpoch {
				return schedWFsOut[i].CreationEpoch < schedWFsOut[j].CreationEpoch
			}
			return schedWFsOut[i].Seq < schedWFsOut[j].Seq
		})

		return &buildPassResult{
			initWLs:    initWLs,
			initDeps:   initDeps,
			initPods:   initPods,
			schedWFs:   schedWFsOut,
			schedUpds:  schedUpdsOut,
			schedDels:  schedDelsOut,
			expiredCnt: expiredCnt,
			missWarns:  missWarns,
			impCnt:     impCnt,
		}, nil
	}

	res, err := buildForEffectiveStart(effectiveStartEpoch)
	if err != nil {
		return nil, err
	}

	if opts.GlobalEffectiveStartOverride != nil && initialJumpRawSec > 0.0 {
		shiftScheduledEventOffsets(res.schedWFs, pi.ScheduledInfraEvents, res.schedUpds, res.schedDels, initialJumpRawSec, opts.Speedup)
	} else if opts.GlobalEffectiveStartOverride == nil && skipInitialOffset &&
		(len(res.schedWFs) > 0 || len(pi.ScheduledInfraEvents) > 0 || len(res.schedUpds) > 0 || len(res.schedDels) > 0) {
		rebuildCount := 0
		maxRebuilds := max(16, len(wfRes.AdmittedCandidates)+2)
		seenJumps := map[float64]bool{roundTo(initialJumpRawSec, 6): true}
		for {
			var recalcOffsets []float64
			if len(res.schedWFs) > 0 {
				recalcOffsets = append(recalcOffsets, max(0.0, res.schedWFs[0].RawOffsetFromT0Sec))
			}
			if len(pi.ScheduledInfraEvents) > 0 {
				recalcOffsets = append(recalcOffsets, max(0.0, pi.ScheduledInfraEvents[0].RawOffsetFromT0Sec))
			}
			if len(res.schedUpds) > 0 {
				recalcOffsets = append(recalcOffsets, max(0.0, res.schedUpds[0].RawOffsetFromT0Sec))
			}
			if len(res.schedDels) > 0 {
				schedWFDelKeysR := map[OwnerKey]bool{}
				for _, w := range res.schedWFs {
					schedWFDelKeysR[OwnerKey{Namespace: w.Namespace, Kind: w.ObjectKind, Name: w.Name, IncarnationIndex: w.IncarnationIndex}] = true
					if w.ObjectKind == "Pod" {
						if pgN := getPodMetaAnnotationOrLabel(asMap(w.Manifest["metadata"]), "kueue.x-k8s.io/pod-group-name"); pgN != "" {
							schedWFDelKeysR[OwnerKey{Namespace: w.Namespace, Kind: "PodGroup", Name: pgN, IncarnationIndex: w.IncarnationIndex}] = true
						}
					}
				}
				for _, d := range res.schedDels {
					if d.InitialWorkloadName == "" && schedWFDelKeysR[OwnerKey{Namespace: d.Namespace, Kind: d.ObjectKind, Name: d.Name, IncarnationIndex: d.IncarnationIndex}] {
						recalcOffsets = append(recalcOffsets, max(0.0, d.RawOffsetFromT0Sec))
						break
					}
				}
			}
			recalcJump := 0.0
			if len(recalcOffsets) > 0 {
				recalcJump = recalcOffsets[0]
				for _, v := range recalcOffsets[1:] {
					if v < recalcJump {
						recalcJump = v
					}
				}
			}
			if math.Abs(recalcJump-initialJumpRawSec) <= 1e-6 {
				break
			}
			recalcKey := roundTo(recalcJump, 6)
			if seenJumps[recalcKey] || rebuildCount >= maxRebuilds {
				return nil, fmt.Errorf(
					"%s: initial time jump did not settle after %d rebuilds (last two candidates: +%.3fs and +%.3fs); rerun with --no-skip-initial-offset",
					inputs.ScenarioDir, rebuildCount, initialJumpRawSec, recalcJump,
				)
			}
			seenJumps[recalcKey] = true
			rebuildCount++
			initialJumpRawSec = recalcJump
			initialJumpWallSec = initialJumpRawSec / opts.Speedup
			effectiveStartEpoch = t0Epoch + initialJumpRawSec
			effectiveStartISO = schema.FormatEpochISO(&effectiveStartEpoch, true)
			res, err = buildForEffectiveStart(effectiveStartEpoch)
			if err != nil {
				return nil, err
			}
		}
		shiftScheduledEventOffsets(res.schedWFs, pi.ScheduledInfraEvents, res.schedUpds, res.schedDels, initialJumpRawSec, opts.Speedup)
	}

	sortScheduledWorkflows(res.schedWFs)
	promotedFastKeys := map[[3]string]bool{}
	for _, w := range res.schedWFs {
		if w.TriggerReason == "post_t0_fast_admitted" {
			promotedFastKeys[[3]string{w.Namespace, w.ObjectKind, w.Name}] = true
		}
	}
	skippedAdmitted := wfRes.SkippedAdmitted
	if len(promotedFastKeys) > 0 {
		filtered := make([][3]string, 0, len(skippedAdmitted))
		for _, k := range skippedAdmitted {
			if !promotedFastKeys[k] {
				filtered = append(filtered, k)
			}
		}
		skippedAdmitted = filtered
	}
	sort.Slice(res.schedUpds, func(i, j int) bool {
		if res.schedUpds[i].TargetWallOffsetSec != res.schedUpds[j].TargetWallOffsetSec {
			return res.schedUpds[i].TargetWallOffsetSec < res.schedUpds[j].TargetWallOffsetSec
		}
		return res.schedUpds[i].Seq < res.schedUpds[j].Seq
	})
	sort.Slice(res.schedDels, func(i, j int) bool {
		if res.schedDels[i].TargetWallOffsetSec != res.schedDels[j].TargetWallOffsetSec {
			return res.schedDels[i].TargetWallOffsetSec < res.schedDels[j].TargetWallOffsetSec
		}
		return res.schedDels[i].Seq < res.schedDels[j].Seq
	})

	prereqAndQueueDocs, workloadNamespaces, err := synthesizeReferencedObjects(
		pi, res.initWLs, res.initDeps, res.initPods, res.schedWFs, res.schedUpds, infraPodsNS,
	)
	if err != nil {
		return nil, err
	}

	var nonInfraLQNSS []string
	for k := range pi.LQsByKey {
		if k.Namespace != "" && k.Namespace != infraPodsNS {
			nonInfraLQNSS = append(nonInfraLQNSS, k.Namespace)
		}
	}
	sort.Strings(nonInfraLQNSS)
	var nonInfraNSS []string
	for _, ns := range workloadNamespaces {
		if ns != infraPodsNS {
			nonInfraNSS = append(nonInfraNSS, ns)
		}
	}
	primaryNS := overrideWLNS
	if primaryNS == "" && len(res.schedWFs) > 0 {
		primaryNS = res.schedWFs[0].Namespace
	}
	if primaryNS == "" && len(res.initWLs) > 0 {
		primaryNS = res.initWLs[0].Namespace
	}
	if primaryNS == "" && len(res.initDeps) > 0 {
		primaryNS = res.initDeps[0].Namespace
	}
	if primaryNS == "" && len(nonInfraLQNSS) > 0 {
		primaryNS = nonInfraLQNSS[0]
	}
	if primaryNS == "" && len(nonInfraNSS) > 0 {
		primaryNS = nonInfraNSS[0]
	}
	if primaryNS == "" && len(workloadNamespaces) > 0 {
		primaryNS = workloadNamespaces[0]
	}

	detectedStrategy := opts.OverrideQueueingStrategy
	if detectedStrategy == "" {
		detectedStrategy = "StrictFIFO"
	}
	for _, cqName := range sortedMapKeys(pi.CQsByName) {
		if stVal := asString(asMap(pi.CQsByName[cqName]["spec"])["queueingStrategy"]); stVal != "" {
			detectedStrategy = stVal
			break
		}
	}

	allCQSet := map[string]bool{}
	for k := range pi.CQsByName {
		allCQSet[k] = true
	}
	for k := range pi.PostT0CQNames {
		allCQSet[k] = true
	}
	allCQNames := sortedMapKeys(allCQSet)

	nodesList := make([]map[string]any, 0, len(pi.NodesByName))
	for _, nName := range pi.NodeOrder {
		if doc, ok := pi.NodesByName[nName]; ok {
			nodesList = append(nodesList, doc)
		}
	}
	nsList := make([]map[string]any, 0, len(pi.NamespacesByName))
	for _, nsName := range sortedMapKeys(pi.NamespacesByName) {
		nsList = append(nsList, pi.NamespacesByName[nsName])
	}

	acCopy := make(map[string]map[string]any, len(pi.AdmissionChecksByName))
	maps.Copy(acCopy, pi.AdmissionChecksByName)
	mkCfgCopy := make(map[string]map[string]any, len(pi.MultiKueueConfigsByName))
	maps.Copy(mkCfgCopy, pi.MultiKueueConfigsByName)
	mkClCopy := make(map[string]map[string]any, len(pi.MultiKueueClustersByName))
	maps.Copy(mkClCopy, pi.MultiKueueClustersByName)

	return &ScenarioBundle{
		ScenarioDir:                     inputs.ScenarioDir,
		InfraPath:                       inputs.InfraPath,
		WorkflowsPath:                   inputs.WorkflowsPath,
		ExecutionTimePath:               inputs.ExecutionTimePath,
		ExecIndex:                       inputs.ExecIndex,
		T0Epoch:                         t0Epoch,
		T0ISO:                           t0ISO,
		EffectiveStartEpoch:             effectiveStartEpoch,
		EffectiveStartISO:               effectiveStartISO,
		InitialJumpRawSec:               initialJumpRawSec,
		InitialJumpWallSec:              initialJumpWallSec,
		ExpiredInitialPodsCount:         res.expiredCnt,
		TEndEpoch:                       tEndEpoch,
		TEndISO:                         tEndISO,
		InfraEventCount:                 len(inputs.InfraEvents),
		WorkflowEventCount:              len(inputs.WorkflowEvents),
		Nodes:                           nodesList,
		Namespaces:                      nsList,
		PrereqAndQueueDocs:              prereqAndQueueDocs,
		InitialPods:                     res.initPods,
		ScheduledWorkflows:              res.schedWFs,
		SkippedAlreadyAdmittedWorkflows: skippedAdmitted,
		SkippedChildWorkflows:           wfRes.SkippedChildCount,
		WorkloadNamespaces:              workloadNamespaces,
		PrimaryWorkloadNamespace:        primaryNS,
		InfraPodsNamespace:              infraPodsNS,
		ClusterQueueNames:               allCQNames,
		QueueingStrategy:                detectedStrategy,
		InitialWorkloads:                res.initWLs,
		InitialDeployments:              res.initDeps,
		ScheduledInfraEvents:            pi.ScheduledInfraEvents,
		ScheduledWorkflowUpdates:        res.schedUpds,
		ScheduledWorkflowDeletions:      res.schedDels,
		InterruptedDurationMultiplier:   opts.InterruptedDurationMultiplier,
		InterruptedDurationOverride:     parsedOverride,
		KueueConfiguration:              kueueCfg,
		MissingDurationWarnings:         res.missWarns,
		ImputedDurationCount:            res.impCnt,
		AdmissionChecks:                 acCopy,
		MultiKueueConfigs:               mkCfgCopy,
		MultiKueueClusters:              mkClCopy,
	}, nil
}
