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

package samplescrape

import (
	"cmp"
	"fmt"
	"math"
	"slices"
	"strconv"

	"github.com/gke-labs/kueue-optimizer/internal/scenariogen/common"
)

// WorkloadSpec holds the sampled parameters for one synthetic JobSet workload.
type WorkloadSpec struct {
	Priority string
	Nodes    int
	Queue    QueueDef
	MinD     int
	MaxD     int
	Duration int
	Arrival  float64
	Pinned   bool
}

func sampleClampedLognormal(rng *common.PyRand, median, sigma float64, low, high int) int {
	val := rng.LognormVariate(math.Log(median), sigma)
	clamped := math.Max(float64(low), math.Min(float64(high), val))
	return int(math.RoundToEven(clamped))
}

func sampleArrivalSec(rng *common.PyRand, isHero bool) float64 {
	if isHero {
		return common.RoundDecimal(rng.Uniform(180.0, float64(WindowSeconds-1800)), 3)
	}
	for {
		t := rng.Uniform(0.0, float64(WindowSeconds))
		phase := 2.0 * math.Pi * t / float64(WindowSeconds)
		intensity := 1.0 + 0.30*math.Sin(phase-0.6) + 0.18*math.Sin(3.0*phase)
		if rng.Uniform(0.0, 1.50) <= intensity {
			return common.RoundDecimal(t, 3)
		}
	}
}

func calibrateDurations(records []WorkloadSpec, rng *common.PyRand) error {
	minLowIdx := -1
	maxHeroIdx := -1
	for i := range records {
		if records[i].Priority == "low" && records[i].Nodes == 1 {
			if minLowIdx == -1 || records[i].Duration < records[minLowIdx].Duration {
				minLowIdx = i
			}
		}
		if records[i].Priority == "herojob" {
			if maxHeroIdx == -1 || records[i].Duration > records[maxHeroIdx].Duration {
				maxHeroIdx = i
			}
		}
	}
	if minLowIdx == -1 || maxHeroIdx == -1 {
		return fmt.Errorf("missing boundary exemplars: minLowIdx=%d maxHeroIdx=%d", minLowIdx, maxHeroIdx)
	}
	records[minLowIdx].Duration = MinDurationSec
	records[minLowIdx].Pinned = true
	records[maxHeroIdx].Duration = MaxDurationSec
	records[maxHeroIdx].Pinned = true

	for range 12 {
		cur := 0
		for i := range records {
			cur += records[i].Nodes * records[i].Duration
		}
		diff := TargetNodeSeconds - cur
		if diff >= -5000 && diff <= 5000 {
			break
		}
		adjustableSum := 0
		for i := range records {
			r := &records[i]
			if r.Pinned {
				continue
			}
			if (diff > 0 && r.Duration < r.MaxD) || (diff < 0 && r.Duration > r.MinD) {
				adjustableSum += r.Nodes * r.Duration
			}
		}
		if adjustableSum <= 0 {
			return fmt.Errorf("cannot scale durations to meet TargetNodeSeconds")
		}
		factor := 1.0 + float64(diff)/float64(adjustableSum)
		for i := range records {
			r := &records[i]
			if r.Pinned {
				continue
			}
			newD := int(math.RoundToEven(float64(r.Duration) * factor))
			if newD < r.MinD {
				newD = r.MinD
			} else if newD > r.MaxD {
				newD = r.MaxD
			}
			r.Duration = newD
		}
	}

	cur := 0
	for i := range records {
		cur += records[i].Nodes * records[i].Duration
	}
	diff := TargetNodeSeconds - cur
	oneNodeIndices := make([]int, 0, TotalWorkloads)
	for i := range records {
		if records[i].Nodes == 1 && !records[i].Pinned {
			oneNodeIndices = append(oneNodeIndices, i)
		}
	}
	common.Shuffle(rng, oneNodeIndices)
	idxPtr := 0
	for diff != 0 {
		r := &records[oneNodeIndices[idxPtr%len(oneNodeIndices)]]
		idxPtr++
		if diff > 0 && r.Duration < r.MaxD {
			step := min(diff, r.MaxD-r.Duration, 5)
			r.Duration += step
			diff -= step
		} else if diff < 0 && r.Duration > r.MinD {
			step := min(-diff, r.Duration-r.MinD, 5)
			r.Duration -= step
			diff += step
		}
		if idxPtr >= len(oneNodeIndices)*500 {
			return fmt.Errorf("exact calibration failed with residual diff=%d", diff)
		}
	}

	finalSum := 0
	for i := range records {
		if records[i].Duration < MinDurationSec || records[i].Duration > MaxDurationSec {
			return fmt.Errorf("duration %d out of [%d, %d]", records[i].Duration, MinDurationSec, MaxDurationSec)
		}
		finalSum += records[i].Nodes * records[i].Duration
	}
	if finalSum != TargetNodeSeconds {
		return fmt.Errorf("calibrated node-seconds %d != target %d", finalSum, TargetNodeSeconds)
	}
	return nil
}

// BuildWorkloads deterministically generates the 4,000 JobSet workflow events,
// their 8,000 execution-time events, and the underlying WorkloadSpec slice.
func BuildWorkloads() ([]common.OrderedObj, []common.OrderedObj, []WorkloadSpec, error) {
	rng := common.NewPyRand(Seed)

	allCQs := make([]QueueDef, len(QueueDefs))
	copy(allCQs, QueueDefs)
	allCQWeights := make([]float64, len(allCQs))
	var heroCQs []QueueDef
	var heroCQWeights []float64
	for i, q := range allCQs {
		allCQWeights[i] = q.TrafficWeight
		if q.HeroWeight > 0 {
			heroCQs = append(heroCQs, q)
			heroCQWeights = append(heroCQWeights, q.HeroWeight)
		}
	}

	specs := make([]WorkloadSpec, 0, TotalWorkloads)

	// 36 herojob workloads — ALL use superslicing spanning multiple 16-node cubes (2, 4, or 8 cubes).
	heroSizes := make([]int, 0, 36)
	for range 24 {
		heroSizes = append(heroSizes, 32)
	}
	for range 10 {
		heroSizes = append(heroSizes, 64)
	}
	for range 2 {
		heroSizes = append(heroSizes, 128)
	}
	common.Shuffle(rng, heroSizes)
	heroTop2 := []QueueDef{QueueDefs[0], QueueDefs[1]}
	heroTop5Weights := []float64{10, 8, 6, 5, 3}
	for _, nodes := range heroSizes {
		var q QueueDef
		switch nodes {
		case 128:
			q = common.Choice(rng, heroTop2)
		case 64:
			q = common.ChoicesOne(rng, heroCQs[:5], heroTop5Weights)
		default:
			q = common.ChoicesOne(rng, heroCQs, heroCQWeights)
		}
		specs = append(specs, WorkloadSpec{
			Priority: "herojob",
			Nodes:    nodes,
			Queue:    q,
			MinD:     900,
			MaxD:     7200,
			Duration: sampleClampedLognormal(rng, 2350, 0.52, 900, 7200),
			Arrival:  sampleArrivalSec(rng, true),
		})
	}

	// 264 high-priority workloads (1..16 nodes).
	highSizeChoices := []int{1, 2, 4, 8, 16}
	highSizeWeights := []float64{0.15, 0.20, 0.25, 0.25, 0.15}
	for range 264 {
		nodes := common.ChoicesOne(rng, highSizeChoices, highSizeWeights)
		q := common.ChoicesOne(rng, allCQs, allCQWeights)
		specs = append(specs, WorkloadSpec{
			Priority: "high",
			Nodes:    nodes,
			Queue:    q,
			MinD:     600,
			MaxD:     6600,
			Duration: sampleClampedLognormal(rng, 1750, 0.55, 600, 6600),
			Arrival:  sampleArrivalSec(rng, false),
		})
	}

	// 1,100 medium-priority workloads (1..16 nodes).
	medSizeChoices := []int{1, 2, 4, 8, 16}
	medSizeWeights := []float64{0.45, 0.25, 0.18, 0.09, 0.03}
	for range 1100 {
		nodes := common.ChoicesOne(rng, medSizeChoices, medSizeWeights)
		q := common.ChoicesOne(rng, allCQs, allCQWeights)
		specs = append(specs, WorkloadSpec{
			Priority: "medium",
			Nodes:    nodes,
			Queue:    q,
			MinD:     360,
			MaxD:     5400,
			Duration: sampleClampedLognormal(rng, 920, 0.58, 360, 5400),
			Arrival:  sampleArrivalSec(rng, false),
		})
	}

	// 2,600 low-priority workloads (1..8 nodes).
	lowSizeChoices := []int{1, 2, 4, 8}
	lowSizeWeights := []float64{0.68, 0.20, 0.09, 0.03}
	for range 2600 {
		nodes := common.ChoicesOne(rng, lowSizeChoices, lowSizeWeights)
		q := common.ChoicesOne(rng, allCQs, allCQWeights)
		specs = append(specs, WorkloadSpec{
			Priority: "low",
			Nodes:    nodes,
			Queue:    q,
			MinD:     300,
			MaxD:     3600,
			Duration: sampleClampedLognormal(rng, 500, 0.55, 300, 3600),
			Arrival:  sampleArrivalSec(rng, false),
		})
	}

	if len(specs) != TotalWorkloads {
		return nil, nil, nil, fmt.Errorf("expected %d workloads, got %d", TotalWorkloads, len(specs))
	}
	if err := calibrateDurations(specs, rng); err != nil {
		return nil, nil, nil, err
	}

	slices.SortStableFunc(specs, func(a, b WorkloadSpec) int {
		if c := cmp.Compare(a.Arrival, b.Arrival); c != 0 {
			return c
		}
		if c := cmp.Compare(a.Queue.Name, b.Queue.Name); c != 0 {
			return c
		}
		if c := cmp.Compare(a.Priority, b.Priority); c != 0 {
			return c
		}
		return cmp.Compare(-a.Nodes, -b.Nodes)
	})
	specs[0].Arrival = 0.0
	specs[len(specs)-1].Arrival = float64(WindowSeconds)

	if err := verifyTierOrderingAndOverlap(specs); err != nil {
		return nil, nil, nil, err
	}

	wfEvents := make([]common.OrderedObj, 0, len(specs))
	execEvents := make([]common.OrderedObj, 0, len(specs)*2)
	res := common.Obj(
		common.K("cpu", strconv.Itoa(PodCPURequest)),
		common.K("memory", fmt.Sprintf("%dGi", PodMemGiRequest)),
		common.K("google.com/tpu", strconv.Itoa(TPUsPerNode)),
	)

	for i, r := range specs {
		idx := i + 1
		q := r.Queue
		name := fmt.Sprintf("job-%04d", idx)
		uid := common.DetUID(fmt.Sprintf("sample-scrape:jobset:%s/%s", q.Namespace, name))
		wlName := fmt.Sprintf("jobset-%s-%s", name, uid[:5])
		arrTS := FmtTS(r.Arrival)
		endTS := FmtTS(r.Arrival + float64(r.Duration))
		sliceTopo := SliceTopologyByNodes[r.Nodes]
		isSuperslice := r.Nodes > NodesPerCube

		var tasAnns common.OrderedObj
		var sliceMode string
		if isSuperslice {
			tasAnns = common.Obj(
				common.K("kueue.x-k8s.io/podset-required-topology", "cloud.google.com/gce-topology-block"),
				common.K("kueue.x-k8s.io/podset-slice-required-topology", "cloud.google.com/gke-tpu-partition-4x4x4-id"),
				common.K("kueue.x-k8s.io/podset-slice-size", strconv.Itoa(NodesPerCube)),
				common.K("cloud.google.com/gke-tpu-slice-topology", sliceTopo),
			)
			sliceMode = "superslice"
		} else {
			tasAnns = common.Obj(
				common.K("kueue.x-k8s.io/podset-required-topology", SingleSliceLevelByNodes[r.Nodes]),
				common.K("cloud.google.com/gke-tpu-slice-topology", sliceTopo),
			)
			if r.Nodes == NodesPerCube {
				sliceMode = "cube"
			} else {
				sliceMode = "subslice"
			}
		}

		jobsetObj := common.Obj(
			common.K("apiVersion", "jobset.x-k8s.io/v1alpha2"),
			common.K("kind", "JobSet"),
			common.K("metadata", common.Obj(
				common.K("name", name),
				common.K("namespace", q.Namespace),
				common.K("uid", uid),
				common.K("creationTimestamp", arrTS),
				common.K("labels", common.Obj(
					common.K("kueue.x-k8s.io/queue-name", LocalQueueName),
					common.K("kueue.x-k8s.io/priority-class", r.Priority),
					common.K("kueue-optimizer.gke.io/slice-mode", sliceMode),
					common.K("kueue-optimizer.gke.io/tpu-nodes", strconv.Itoa(r.Nodes)),
				)),
				common.K("annotations", tasAnns.Clone()),
			)),
			common.K("spec", common.Obj(
				common.K("suspend", true),
				common.K("replicatedJobs", []common.OrderedObj{
					common.Obj(
						common.K("name", "worker"),
						common.K("replicas", 1),
						common.K("template", common.Obj(
							common.K("metadata", common.Obj(
								common.K("annotations", tasAnns.Clone()),
							)),
							common.K("spec", common.Obj(
								common.K("parallelism", r.Nodes),
								common.K("completions", r.Nodes),
								common.K("backoffLimit", 0),
								common.K("template", common.Obj(
									common.K("metadata", common.Obj(
										common.K("labels", common.Obj(
											common.K("cloud.google.com/gke-tpu-accelerator", "tpu7x"),
										)),
										common.K("annotations", tasAnns.Clone()),
									)),
									common.K("spec", common.Obj(
										common.K("restartPolicy", "Never"),
										common.K("nodeSelector", common.Obj(
											common.K("cloud.google.com/gke-tpu-accelerator", "tpu7x"),
										)),
										common.K("tolerations", []common.OrderedObj{common.KWOKFakeToleration()}),
										common.K("containers", []common.OrderedObj{
											common.Obj(
												common.K("name", "tpu-worker"),
												common.K("image", "registry.k8s.io/pause:3.10"),
												common.K("resources", common.Obj(
													common.K("requests", res.Clone()),
													common.K("limits", res.Clone()),
												)),
											),
										}),
									)),
								)),
							)),
						)),
					),
				}),
			)),
		)
		wfEvents = append(wfEvents, common.Obj(
			common.K("timestamp", arrTS),
			common.K("eventType", "New"),
			common.K("workloadState", "NotAdmitted"),
			common.K("payload", common.Obj(
				common.K("objectKind", "JobSet"),
				common.K("name", name),
				common.K("namespace", q.Namespace),
				common.K("creationTime", arrTS),
				common.K("localQueueName", LocalQueueName),
				common.K("object", jobsetObj),
			)),
		))

		baseExec := common.Obj(
			common.K("workloadName", wlName),
			common.K("namespace", q.Namespace),
			common.K("ownerKind", "JobSet"),
			common.K("ownerName", name),
			common.K("ownerAPIVersion", "jobset.x-k8s.io/v1alpha2"),
			common.K("localQueueName", LocalQueueName),
			common.K("clusterQueueName", q.Name),
			common.K("priority", PriorityValue[r.Priority]),
			common.K("priorityClassName", r.Priority),
			common.K("creationTime", arrTS),
			common.K("admittedTime", arrTS),
		)

		admPayload := baseExec.Clone()
		admPayload.Set("preempted", false)
		admPayload.Set("reason", "Admitted")
		execEvents = append(execEvents, common.Obj(
			common.K("timestamp", arrTS),
			common.K("eventType", "Admitted"),
			common.K("workloadState", "Admitted"),
			common.K("payload", admPayload),
		))

		fullPayload := common.Obj(common.K("executionType", "Full"))
		fullPayload.Merge(baseExec)
		fullPayload.Set("endTime", endTS)
		fullPayload.Set("executionDurationSeconds", common.PyFloat(float64(r.Duration)))
		fullPayload.Set("executionDuration", FmtDuration(r.Duration))
		fullPayload.Set("preempted", false)
		fullPayload.Set("reason", "Succeeded")
		execEvents = append(execEvents, common.Obj(
			common.K("timestamp", endTS),
			common.K("eventType", "FullExecution"),
			common.K("workloadState", "Admitted"),
			common.K("payload", fullPayload),
		))
	}

	return wfEvents, execEvents, specs, nil
}

func verifyTierOrderingAndOverlap(specs []WorkloadSpec) error {
	tierDurs := make(map[string][]int, len(PriorityClasses))
	for _, r := range specs {
		tierDurs[r.Priority] = append(tierDurs[r.Priority], r.Duration)
	}
	tierMeans := make(map[string]float64, len(PriorityClasses))
	for _, pc := range PriorityClasses {
		ds := tierDurs[pc.Name]
		sum := 0
		for _, d := range ds {
			sum += d
		}
		tierMeans[pc.Name] = float64(sum) / float64(len(ds))
	}
	if !(tierMeans["low"] < tierMeans["medium"] && tierMeans["medium"] < tierMeans["high"] && tierMeans["high"] < tierMeans["herojob"]) {
		return fmt.Errorf("tier mean duration ordering violated: %v", tierMeans)
	}
	pairs := [][2]string{{"low", "medium"}, {"medium", "high"}, {"high", "herojob"}}
	for _, pair := range pairs {
		maxLower := slices.Max(tierDurs[pair[0]])
		minHigher := slices.Min(tierDurs[pair[1]])
		if !(maxLower > minHigher) {
			return fmt.Errorf("no duration overlap between %s (max=%d) and %s (min=%d)", pair[0], maxLower, pair[1], minHigher)
		}
	}
	return nil
}
