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
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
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

func roundDecimal(v float64, digits int) float64 {
	scale := math.Pow10(digits)
	return math.Round(v*scale) / scale
}

func weightedChoice[T any](rng *rand.Rand, pop []T, weights []float64) T {
	total := 0.0
	for _, w := range weights {
		total += w
	}
	target := rng.Float64() * total
	acc := 0.0
	for i, w := range weights {
		acc += w
		if target < acc {
			return pop[i]
		}
	}
	return pop[len(pop)-1]
}

func sampleClampedLognormal(rng *rand.Rand, median, sigma float64, low, high int) int {
	// Explicit float64(...) forbids arm64 FMA contraction for cross-arch determinism.
	val := math.Exp(math.Log(median) + float64(sigma*rng.NormFloat64()))
	clamped := math.Max(float64(low), math.Min(float64(high), val))
	return int(math.Round(clamped))
}

func sampleArrivalSec(rng *rand.Rand, isHero bool) float64 {
	if isHero {
		return roundDecimal(180.0+float64(float64(WindowSeconds-1800-180)*rng.Float64()), 3)
	}
	for {
		t := float64(WindowSeconds) * rng.Float64()
		phase := 2.0 * math.Pi * t / float64(WindowSeconds)
		// Explicit float64(...) forbids arm64 FMA contraction so arrival sampling is cross-arch deterministic.
		intensity := 1.0 + float64(0.30*math.Sin(phase-0.6)) + float64(0.18*math.Sin(3.0*phase))
		if 1.50*rng.Float64() <= intensity {
			return roundDecimal(t, 3)
		}
	}
}

func calibrateDurations(records []WorkloadSpec, rng *rand.Rand) error {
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
			return errors.New("cannot scale durations to meet TargetNodeSeconds")
		}
		factor := 1.0 + float64(diff)/float64(adjustableSum)
		for i := range records {
			r := &records[i]
			if r.Pinned {
				continue
			}
			newD := int(math.Round(float64(r.Duration) * factor))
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
	rng.Shuffle(len(oneNodeIndices), func(i, j int) {
		oneNodeIndices[i], oneNodeIndices[j] = oneNodeIndices[j], oneNodeIndices[i]
	})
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
	rng := rand.New(rand.NewPCG(uint64(Seed), uint64(Seed)^0x9e3779b97f4a7c15))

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
	rng.Shuffle(len(heroSizes), func(i, j int) {
		heroSizes[i], heroSizes[j] = heroSizes[j], heroSizes[i]
	})
	heroTop2 := []QueueDef{QueueDefs[0], QueueDefs[1]}
	heroTop5Weights := []float64{10, 8, 6, 5, 3}
	for _, nodes := range heroSizes {
		var q QueueDef
		switch nodes {
		case 128:
			q = heroTop2[rng.IntN(len(heroTop2))]
		case 64:
			q = weightedChoice(rng, heroCQs[:5], heroTop5Weights)
		default:
			q = weightedChoice(rng, heroCQs, heroCQWeights)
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
		nodes := weightedChoice(rng, highSizeChoices, highSizeWeights)
		q := weightedChoice(rng, allCQs, allCQWeights)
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
		nodes := weightedChoice(rng, medSizeChoices, medSizeWeights)
		q := weightedChoice(rng, allCQs, allCQWeights)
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
		nodes := weightedChoice(rng, lowSizeChoices, lowSizeWeights)
		q := weightedChoice(rng, allCQs, allCQWeights)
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
	res := common.MakeResourceMap(PodCPURequest, PodMemGiRequest, TPUsPerNode)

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
									common.K("spec", common.MakeKWOKPodSpec(common.PodSpecOptions{
										RestartPolicy:   "Never",
										NodeSelector:    common.Obj(common.K("cloud.google.com/gke-tpu-accelerator", "tpu7x")),
										NodeSelectorPos: common.NodeSelectorBeforeTolerations,
										ContainerName:   "tpu-worker",
										Resources:       res,
									})),
								)),
							)),
						)),
					),
				}),
			)),
		)
		wfEvents = append(wfEvents, common.MakeWorkflowEvent(arrTS, "New", "NotAdmitted", jobsetObj))
		execEvents = append(execEvents, common.MakeAdmittedAndCompletedExecEvents(common.ExecPairOptions{
			WorkloadName:           wlName,
			Namespace:              q.Namespace,
			OwnerKind:              "JobSet",
			OwnerName:              name,
			OwnerAPIVersion:        "jobset.x-k8s.io/v1alpha2",
			LocalQueueName:         LocalQueueName,
			ClusterQueueName:       q.Name,
			Priority:               common.IntPtr(PriorityValue[r.Priority]),
			PriorityClassName:      r.Priority,
			CreationTime:           arrTS,
			AdmittedTime:           arrTS,
			EndTime:                endTS,
			DurationSec:            float64(r.Duration),
			DurationStr:            FmtDuration(r.Duration),
			IncludePreemptedReason: true,
		})...)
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
