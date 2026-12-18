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
	"container/heap"
	"context"
	"sort"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// runParallel executes fn(c, i) for i in [0, n) with at most maxWorkers concurrent goroutines,
// honoring ctx cancellation so queued work does not start after cancellation, and returns
// any context cancellation error from schema.RunBounded.
func runParallel(ctx context.Context, n, maxWorkers int, fn func(c context.Context, i int)) error {
	if n <= 0 {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	idxs := make([]int, n)
	for i := range idxs {
		idxs[i] = i
	}
	return schema.RunBounded(ctx, idxs, maxWorkers, func(c context.Context, i int) error {
		if c.Err() != nil {
			return c.Err()
		}
		fn(c, i)
		return nil
	})
}

// minHeap is a generic container/heap priority queue ordered by less.
type minHeap[T any] struct {
	items []T
	less  func(a, b T) bool
}

func newMinHeap[T any](items []T, less func(a, b T) bool) *minHeap[T] {
	h := &minHeap[T]{
		items: append([]T(nil), items...),
		less:  less,
	}
	heap.Init(h)
	return h
}

func (h *minHeap[T]) Len() int           { return len(h.items) }
func (h *minHeap[T]) Less(i, j int) bool { return h.less(h.items[i], h.items[j]) }
func (h *minHeap[T]) Swap(i, j int)      { h.items[i], h.items[j] = h.items[j], h.items[i] }
func (h *minHeap[T]) Push(x any)         { h.items = append(h.items, x.(T)) }
func (h *minHeap[T]) Pop() any {
	n := len(h.items)
	item := h.items[n-1]
	h.items = h.items[:n-1]
	return item
}

func (h *minHeap[T]) Peek() T            { return h.items[0] }
func (h *minHeap[T]) PushItem(v T)       { heap.Push(h, v) }
func (h *minHeap[T]) PopItem() T         { return heap.Pop(h).(T) }
func (h *minHeap[T]) RemoveAt(idx int) T { return heap.Remove(h, idx).(T) }
func (h *minHeap[T]) Items() []T         { return h.items }

func (h *minHeap[T]) Filter(keep func(T) bool) {
	next := h.items[:0]
	for _, item := range h.items {
		if keep(item) {
			next = append(next, item)
		}
	}
	h.items = next
	heap.Init(h)
}

type mkHeapEntry[T any] struct {
	TargetWallOffsetSec float64
	ClusterKey          string
	Seq                 int
	Event               T
}

func lessOffsetSeq(offA float64, seqA int, offB float64, seqB int) bool {
	if offA != offB {
		return offA < offB
	}
	return seqA < seqB
}

type scheduledOffsetSeq interface {
	offsetSeq() (float64, int)
}

func lessScheduled[T scheduledOffsetSeq](a, b T) bool {
	offA, seqA := a.offsetSeq()
	offB, seqB := b.offsetSeq()
	return lessOffsetSeq(offA, seqA, offB, seqB)
}

func lessScheduledWorkflow(a, b ScheduledWorkflow) bool { return lessScheduled(a, b) }

func lessScheduledUpdate(a, b ScheduledWorkflowUpdate) bool { return lessScheduled(a, b) }

func lessScheduledDeletion(a, b ScheduledWorkflowDeletion) bool { return lessScheduled(a, b) }

func lessScheduledInfra(a, b ScheduledInfraEvent) bool { return lessScheduled(a, b) }

func lessMKEntry[T any](a, b mkHeapEntry[T]) bool {
	if a.TargetWallOffsetSec != b.TargetWallOffsetSec {
		return a.TargetWallOffsetSec < b.TargetWallOffsetSec
	}
	if a.ClusterKey != b.ClusterKey {
		return a.ClusterKey < b.ClusterKey
	}
	return a.Seq < b.Seq
}

func logicalWLKey(item ScheduledWorkflow) OwnerKey {
	if pgN := itemPodGroupName(item); pgN != "" {
		return OwnerKey{Namespace: item.Namespace, Kind: "PodGroup", Name: pgN, IncarnationIndex: item.IncarnationIndex}
	}
	return OwnerKey{Namespace: item.Namespace, Kind: item.ObjectKind, Name: item.Name, IncarnationIndex: item.IncarnationIndex}
}

func addOverdueCreates[K comparable](
	out map[K]float64,
	items []ScheduledWorkflow,
	cutoff float64,
	cancelledUnsub map[OwnerKey]bool,
	makeKey func(OwnerKey) K,
) {
	for _, w := range items {
		if w.TargetWallOffsetSec > cutoff {
			continue
		}
		ok := OwnerKey{Namespace: w.Namespace, Kind: w.ObjectKind, Name: w.Name, IncarnationIndex: w.IncarnationIndex}
		if cancelledUnsub[ok] {
			continue
		}
		k := makeKey(ok)
		if cur, exists := out[k]; !exists || w.TargetWallOffsetSec < cur {
			out[k] = w.TargetWallOffsetSec
		}
	}
}

func overdueCreateTSByKey(evHeap *minHeap[ScheduledWorkflow], nowEl float64, cancelledUnsub map[OwnerKey]bool) map[OwnerKey]float64 {
	if evHeap.Len() == 0 || evHeap.Peek().TargetWallOffsetSec > nowEl {
		return nil
	}
	out := make(map[OwnerKey]float64)
	addOverdueCreates(out, evHeap.Items(), nowEl, cancelledUnsub, func(k OwnerKey) OwnerKey { return k })
	return out
}

func isEventHeldBehindCreate[K comparable](key K, targetWallOffsetSec float64, strictBefore bool, overdueCreates map[K]float64) bool {
	if len(overdueCreates) == 0 {
		return false
	}
	createTS, ok := overdueCreates[key]
	if !ok {
		return false
	}
	if strictBefore {
		return createTS < targetWallOffsetSec-1e-9
	}
	return createTS <= targetWallOffsetSec+1e-9
}

func isInitialWorkloadDeletion(d ScheduledWorkflowDeletion) bool {
	return d.InitialWorkloadName != "" || len(d.InitialWorkloadNames) > 0
}

func isDeletionHeldBehindCreate(ev ScheduledWorkflowDeletion, overdueCreates map[OwnerKey]float64) bool {
	if isInitialWorkloadDeletion(ev) {
		return false
	}
	k := OwnerKey{Namespace: ev.Namespace, Kind: ev.ObjectKind, Name: ev.Name, IncarnationIndex: ev.IncarnationIndex}
	return isEventHeldBehindCreate(k, ev.TargetWallOffsetSec, true, overdueCreates)
}

func isUpdateHeldBehindCreate(ev ScheduledWorkflowUpdate, overdueCreates map[OwnerKey]float64) bool {
	k := OwnerKey{Namespace: ev.Namespace, Kind: ev.ObjectKind, Name: ev.Name, IncarnationIndex: ev.IncarnationIndex}
	return isEventHeldBehindCreate(k, ev.TargetWallOffsetSec, false, overdueCreates)
}

// firstRunnableIndex returns the heap index of the earliest due event not held behind a pending create, or -1.
func firstRunnableIndex[T any](h *minHeap[T], nowEl float64, offsetOf func(T) float64, held func(T) bool) int {
	if h.Len() == 0 || offsetOf(h.Peek()) > nowEl {
		return -1
	}
	if !held(h.Peek()) {
		return 0
	}
	type idxEv struct {
		idx int
		ev  T
	}
	var due []idxEv
	for i, ev := range h.items {
		if offsetOf(ev) <= nowEl {
			due = append(due, idxEv{idx: i, ev: ev})
		}
	}
	sort.Slice(due, func(i, j int) bool { return h.less(due[i].ev, due[j].ev) })
	for _, cand := range due {
		if !held(cand.ev) {
			return cand.idx
		}
	}
	return -1
}
