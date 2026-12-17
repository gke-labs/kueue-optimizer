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
	"sort"
	"sync"
)

// runParallel executes fn(i) for i in [0, n) with at most maxWorkers concurrent goroutines.
func runParallel(n, maxWorkers int, fn func(i int)) {
	if n <= 0 {
		return
	}
	if n == 1 || maxWorkers <= 1 {
		for i := 0; i < n; i++ {
			fn(i)
		}
		return
	}
	workers := min(maxWorkers, n)
	jobs := make(chan int, n)
	for i := 0; i < n; i++ {
		jobs <- i
	}
	close(jobs)
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func() {
			defer wg.Done()
			for idx := range jobs {
				fn(idx)
			}
		}()
	}
	wg.Wait()
}

// workflowHeap implements container/heap ordered by (TargetWallOffsetSec, Seq).
type workflowHeap []ScheduledWorkflow

func (h workflowHeap) Len() int { return len(h) }
func (h workflowHeap) Less(i, j int) bool {
	if h[i].TargetWallOffsetSec != h[j].TargetWallOffsetSec {
		return h[i].TargetWallOffsetSec < h[j].TargetWallOffsetSec
	}
	return h[i].Seq < h[j].Seq
}
func (h workflowHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *workflowHeap) Push(x any)   { *h = append(*h, x.(ScheduledWorkflow)) }
func (h *workflowHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[:n-1]
	return item
}

// updateHeap implements container/heap ordered by (TargetWallOffsetSec, Seq).
type updateHeap []ScheduledWorkflowUpdate

func (h updateHeap) Len() int { return len(h) }
func (h updateHeap) Less(i, j int) bool {
	if h[i].TargetWallOffsetSec != h[j].TargetWallOffsetSec {
		return h[i].TargetWallOffsetSec < h[j].TargetWallOffsetSec
	}
	return h[i].Seq < h[j].Seq
}
func (h updateHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *updateHeap) Push(x any)   { *h = append(*h, x.(ScheduledWorkflowUpdate)) }
func (h *updateHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[:n-1]
	return item
}

// deletionHeap implements container/heap ordered by (TargetWallOffsetSec, Seq).
type deletionHeap []ScheduledWorkflowDeletion

func (h deletionHeap) Len() int { return len(h) }
func (h deletionHeap) Less(i, j int) bool {
	if h[i].TargetWallOffsetSec != h[j].TargetWallOffsetSec {
		return h[i].TargetWallOffsetSec < h[j].TargetWallOffsetSec
	}
	return h[i].Seq < h[j].Seq
}
func (h deletionHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *deletionHeap) Push(x any)   { *h = append(*h, x.(ScheduledWorkflowDeletion)) }
func (h *deletionHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[:n-1]
	return item
}

// infraHeap implements container/heap ordered by (TargetWallOffsetSec, Seq).
type infraHeap []ScheduledInfraEvent

func (h infraHeap) Len() int { return len(h) }
func (h infraHeap) Less(i, j int) bool {
	if h[i].TargetWallOffsetSec != h[j].TargetWallOffsetSec {
		return h[i].TargetWallOffsetSec < h[j].TargetWallOffsetSec
	}
	return h[i].Seq < h[j].Seq
}
func (h infraHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *infraHeap) Push(x any)   { *h = append(*h, x.(ScheduledInfraEvent)) }
func (h *infraHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[:n-1]
	return item
}

func logicalWLKey(item ScheduledWorkflow) OwnerKey {
	if pgN := itemPodGroupName(item); pgN != "" {
		return OwnerKey{Namespace: item.Namespace, Kind: "PodGroup", Name: pgN, IncarnationIndex: item.IncarnationIndex}
	}
	return OwnerKey{Namespace: item.Namespace, Kind: item.ObjectKind, Name: item.Name, IncarnationIndex: item.IncarnationIndex}
}

func overdueCreateTSByKey(evHeap workflowHeap, nowEl float64, cancelledUnsub map[OwnerKey]bool) map[OwnerKey]float64 {
	if len(evHeap) == 0 || evHeap[0].TargetWallOffsetSec > nowEl {
		return nil
	}
	out := make(map[OwnerKey]float64)
	for _, w := range evHeap {
		if w.TargetWallOffsetSec > nowEl {
			continue
		}
		k := OwnerKey{Namespace: w.Namespace, Kind: w.ObjectKind, Name: w.Name, IncarnationIndex: w.IncarnationIndex}
		if cancelledUnsub[k] {
			continue
		}
		if cur, ok := out[k]; !ok || w.TargetWallOffsetSec < cur {
			out[k] = w.TargetWallOffsetSec
		}
	}
	return out
}

func isDeletionHeldBehindCreate(ev ScheduledWorkflowDeletion, overdueCreates map[OwnerKey]float64) bool {
	if len(overdueCreates) == 0 || ev.InitialWorkloadName != "" {
		return false
	}
	k := OwnerKey{Namespace: ev.Namespace, Kind: ev.ObjectKind, Name: ev.Name, IncarnationIndex: ev.IncarnationIndex}
	createTS, ok := overdueCreates[k]
	if !ok {
		return false
	}
	return createTS < ev.TargetWallOffsetSec-1e-9
}

func isUpdateHeldBehindCreate(ev ScheduledWorkflowUpdate, overdueCreates map[OwnerKey]float64) bool {
	if len(overdueCreates) == 0 {
		return false
	}
	k := OwnerKey{Namespace: ev.Namespace, Kind: ev.ObjectKind, Name: ev.Name, IncarnationIndex: ev.IncarnationIndex}
	createTS, ok := overdueCreates[k]
	if !ok {
		return false
	}
	return createTS <= ev.TargetWallOffsetSec+1e-9
}

// firstRunnableDeletion returns the heap index of the earliest due deletion not held behind its own pending create, or -1.
func firstRunnableDeletion(h deletionHeap, nowEl float64, overdueCreates map[OwnerKey]float64) int {
	if len(h) == 0 || h[0].TargetWallOffsetSec > nowEl {
		return -1
	}
	if !isDeletionHeldBehindCreate(h[0], overdueCreates) {
		return 0
	}
	type idxEv struct {
		idx int
		ev  ScheduledWorkflowDeletion
	}
	var due []idxEv
	for i, ev := range h {
		if ev.TargetWallOffsetSec <= nowEl {
			due = append(due, idxEv{idx: i, ev: ev})
		}
	}
	sort.Slice(due, func(i, j int) bool {
		if due[i].ev.TargetWallOffsetSec != due[j].ev.TargetWallOffsetSec {
			return due[i].ev.TargetWallOffsetSec < due[j].ev.TargetWallOffsetSec
		}
		return due[i].ev.Seq < due[j].ev.Seq
	})
	for _, cand := range due {
		if !isDeletionHeldBehindCreate(cand.ev, overdueCreates) {
			return cand.idx
		}
	}
	return -1
}

// firstRunnableUpdate returns the heap index of the earliest due update not held behind its own pending create, or -1.
func firstRunnableUpdate(h updateHeap, nowEl float64, overdueCreates map[OwnerKey]float64) int {
	if len(h) == 0 || h[0].TargetWallOffsetSec > nowEl {
		return -1
	}
	if !isUpdateHeldBehindCreate(h[0], overdueCreates) {
		return 0
	}
	type idxEv struct {
		idx int
		ev  ScheduledWorkflowUpdate
	}
	var due []idxEv
	for i, ev := range h {
		if ev.TargetWallOffsetSec <= nowEl {
			due = append(due, idxEv{idx: i, ev: ev})
		}
	}
	sort.Slice(due, func(i, j int) bool {
		if due[i].ev.TargetWallOffsetSec != due[j].ev.TargetWallOffsetSec {
			return due[i].ev.TargetWallOffsetSec < due[j].ev.TargetWallOffsetSec
		}
		return due[i].ev.Seq < due[j].ev.Seq
	})
	for _, cand := range due {
		if !isUpdateHeldBehindCreate(cand.ev, overdueCreates) {
			return cand.idx
		}
	}
	return -1
}
