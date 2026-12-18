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
	"fmt"
	"path/filepath"
	"time"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// LoadScenarioOptions configures LoadScenarioBundle.
type LoadScenarioOptions struct {
	ScenarioDir                     string
	InfraPath                       string
	WorkflowsPath                   string
	ExecutionTimePath               string
	Speedup                         float64
	MinPodDurationSec               float64
	InfinitePodDurationSec          float64
	DefaultExecSec                  float64
	InitialWindowSec                *float64
	SkipInitialOffset               *bool
	PauseImageOverride              string
	OverrideWorkloadNamespace       string
	OverrideQueueingStrategy        string
	OverrideCQFairSharingPreemption bool
	InfraPodsNamespace              string
	InterruptedDurationMultiplier   *float64
	InterruptedDurationOverride     any // string | float64 | map[string]any | *schema.InterruptedDurationOverride
	MissingDurationPolicy           string
	PreserveMultiKueue              bool
	GlobalT0EpochOverride           *float64
	GlobalEffectiveStartOverride    *float64
	IsMultiKueueWorker              bool
	PreloadedInputs                 *PreloadedScenarioInputs
	AdmissionCheckPolicy            *chamber.ExtensionAdmissionCheckPolicy
	defaultsApplied                 bool
}

// DefaultLoadScenarioOptions returns LoadScenarioOptions pre-populated with canonical defaults.
// When constructed via DefaultLoadScenarioOptions, setting positive numeric fields explicitly to 0
// fails LoadScenarioBundle validation instead of silently reverting to defaults.
func DefaultLoadScenarioOptions() LoadScenarioOptions {
	iw := 1.0
	skip := true
	return LoadScenarioOptions{
		Speedup:                1.0,
		MinPodDurationSec:      0.1,
		InfinitePodDurationSec: DefaultInfinitePodDurationSec,
		DefaultExecSec:         schema.DefaultFallbackExecSec,
		InitialWindowSec:       &iw,
		SkipInitialOffset:      &skip,
		InfraPodsNamespace:     schema.DefaultInfraPodsNamespace,
		MissingDurationPolicy:  "impute",
		defaultsApplied:        true,
	}
}

// PreloadScenarioInputs parses and validates a scenario directory's JSONL trace files once for reuse.
func PreloadScenarioInputs(scenarioDir, infraPath, workflowsPath, executionTimePath string) (*PreloadedScenarioInputs, error) {
	resolvedDir, err := resolveCleanPath(scenarioDir)
	if err != nil {
		return nil, fmt.Errorf("resolve scenario_dir %q: %w", scenarioDir, err)
	}
	resolveFile := func(explicit, defName string) (string, error) {
		if explicit != "" {
			return resolveCleanPath(explicit)
		}
		return resolveCleanPath(filepath.Join(resolvedDir, defName))
	}
	infFile, err := resolveFile(infraPath, "infra.json")
	if err != nil {
		return nil, err
	}
	wfFile, err := resolveFile(workflowsPath, "workflows.json")
	if err != nil {
		return nil, err
	}
	exFile, err := resolveFile(executionTimePath, "execution-time.json")
	if err != nil {
		return nil, err
	}

	execIndex, err := schema.IndexExecutionTimes(exFile, true, true)
	if err != nil {
		return nil, err
	}
	infraEvents, err := schema.LoadJSONLEvents(infFile, false)
	if err != nil {
		return nil, err
	}
	workflowEvents, err := schema.LoadJSONLEvents(wfFile, false)
	if err != nil {
		return nil, err
	}
	infraEventEpochs := make([]float64, len(infraEvents))
	for i, ev := range infraEvents {
		ep, err := requireEventEpoch(ev, infFile, i)
		if err != nil {
			return nil, err
		}
		infraEventEpochs[i] = ep
	}
	workflowEventEpochs := make([]float64, len(workflowEvents))
	for i, ev := range workflowEvents {
		ep, err := requireEventEpoch(ev, wfFile, i)
		if err != nil {
			return nil, err
		}
		workflowEventEpochs[i] = ep
	}
	if err := ValidateWorkflowEvents(workflowEvents, wfFile); err != nil {
		return nil, err
	}
	return &PreloadedScenarioInputs{
		ScenarioDir:         resolvedDir,
		InfraPath:           infFile,
		WorkflowsPath:       wfFile,
		ExecutionTimePath:   exFile,
		ExecIndex:           execIndex,
		InfraEvents:         infraEvents,
		WorkflowEvents:      workflowEvents,
		InfraEventEpochs:    infraEventEpochs,
		WorkflowEventEpochs: workflowEventEpochs,
	}, nil
}

func computeTimelineBounds(
	infraEventEpochs, workflowEventEpochs []float64,
	execIndex *schema.ExecutionTimeIndex,
) (float64, string, float64, string) {
	hasFirst := false
	var firstEp float64
	hasLast := false
	var lastEp float64
	considerFirst := func(v float64) {
		if !hasFirst || v < firstEp {
			firstEp = v
			hasFirst = true
		}
	}
	considerLast := func(v float64) {
		if !hasLast || v > lastEp {
			lastEp = v
			hasLast = true
		}
	}
	for _, ep := range infraEventEpochs {
		considerFirst(ep)
		considerLast(ep)
	}
	for _, ep := range workflowEventEpochs {
		considerFirst(ep)
		considerLast(ep)
	}
	if execIndex != nil {
		for _, wInfo := range execIndex.ByWorkloadName {
			for _, ep := range wInfo.AdmittedEpochs {
				considerLast(ep)
			}
			for _, ep := range wInfo.PreemptedEpochs {
				considerLast(ep)
			}
			for _, ep := range wInfo.InterruptedEpochs {
				considerLast(ep)
			}
		}
	}
	t0Epoch := float64(time.Now().UnixNano()) / 1e9
	if hasFirst {
		t0Epoch = firstEp
	}
	tEndEpoch := t0Epoch
	if hasLast && lastEp > tEndEpoch {
		tEndEpoch = lastEp
	}
	return t0Epoch, schema.FormatEpochISO(&t0Epoch, true), tEndEpoch, schema.FormatEpochISO(&tEndEpoch, true)
}

func applyLoadScenarioDefaults(opts *LoadScenarioOptions) {
	if !opts.defaultsApplied {
		if opts.Speedup == 0 {
			opts.Speedup = 1.0
		}
		if opts.MinPodDurationSec == 0 {
			opts.MinPodDurationSec = 0.1
		}
		if opts.InfinitePodDurationSec == 0 {
			opts.InfinitePodDurationSec = DefaultInfinitePodDurationSec
		}
		if opts.DefaultExecSec == 0 {
			opts.DefaultExecSec = schema.DefaultFallbackExecSec
		}
	}
	if opts.InitialWindowSec == nil {
		iw := 1.0
		opts.InitialWindowSec = &iw
	}
	if opts.SkipInitialOffset == nil {
		t := true
		opts.SkipInitialOffset = &t
	}
	if opts.InfraPodsNamespace == "" {
		opts.InfraPodsNamespace = schema.DefaultInfraPodsNamespace
	}
	if opts.MissingDurationPolicy == "" {
		opts.MissingDurationPolicy = "impute"
	}
}

func collectScheduledWorkflowDeletionKeys(wfs []ScheduledWorkflow) map[OwnerKey]bool {
	out := make(map[OwnerKey]bool, len(wfs))
	for _, w := range wfs {
		out[OwnerKey{Namespace: w.Namespace, Kind: w.ObjectKind, Name: w.Name, IncarnationIndex: w.IncarnationIndex}] = true
		if pgN := itemPodGroupName(w); pgN != "" {
			out[OwnerKey{Namespace: w.Namespace, Kind: "PodGroup", Name: pgN, IncarnationIndex: w.IncarnationIndex}] = true
		}
	}
	return out
}

func expandPostT0FastLWSDeletions(schedWFs []ScheduledWorkflow, schedDels []ScheduledWorkflowDeletion) []ScheduledWorkflowDeletion {
	if len(schedDels) == 0 || len(schedWFs) == 0 {
		return schedDels
	}
	expandedReplicasByOwner := map[OwnerKey][]ScheduledWorkflow{}
	for _, w := range schedWFs {
		if w.ObjectKind == "LeaderWorkerSet" && w.CanonicalOwnerName != "" && w.CanonicalOwnerName != w.Name {
			ok := OwnerKey{Namespace: w.Namespace, Kind: w.ObjectKind, Name: w.CanonicalOwnerName, IncarnationIndex: w.IncarnationIndex}
			expandedReplicasByOwner[ok] = append(expandedReplicasByOwner[ok], w)
		}
	}
	if len(expandedReplicasByOwner) == 0 {
		return schedDels
	}
	nextDelSeq := 0
	for _, d := range schedDels {
		if d.Seq >= nextDelSeq {
			nextDelSeq = d.Seq + 1
		}
	}
	expandedDels := make([]ScheduledWorkflowDeletion, 0, len(schedDels))
	for _, d := range schedDels {
		ok := OwnerKey{Namespace: d.Namespace, Kind: d.ObjectKind, Name: d.Name, IncarnationIndex: d.IncarnationIndex}
		if reps := expandedReplicasByOwner[ok]; d.ObjectKind == "LeaderWorkerSet" && d.InitialWorkloadName == "" && len(reps) > 1 {
			for i, repSW := range reps {
				cp := d
				if i > 0 {
					cp.Seq = nextDelSeq
					nextDelSeq++
				}
				repApplied := asString(asMap(repSW.Manifest["metadata"])["name"])
				if repApplied == "" {
					repApplied = repSW.Name
				}
				cp.Name = repSW.Name
				cp.CanonicalOwnerName = repSW.CanonicalOwnerName
				cp.AppliedName = repApplied
				expandedDels = append(expandedDels, cp)
			}
			continue
		}
		expandedDels = append(expandedDels, d)
	}
	return expandedDels
}

func cloneScheduledDeletions(in []ScheduledWorkflowDeletion) []ScheduledWorkflowDeletion {
	out := make([]ScheduledWorkflowDeletion, len(in))
	for i, d := range in {
		if len(d.InitialWorkloadNames) > 0 {
			d.InitialWorkloadNames = append([]string(nil), d.InitialWorkloadNames...)
		}
		out[i] = d
	}
	return out
}
