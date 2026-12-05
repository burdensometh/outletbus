package delivery

import (
	"container/heap"
	"time"

	"outletbus/model"
)

// activeStates are the delivery states that may still be claimed. Every
// active delivery has exactly one entry in the schedule index; terminal
// deliveries have none.
func isActive(state model.DeliveryState) bool {
	switch state {
	case model.DeliveryQueued, model.DeliveryRetry, model.DeliveryRetracting, model.DeliveryLeased:
		return true
	default:
		return false
	}
}

// availableAt is the earliest time the delivery can be claimed: a leased
// delivery becomes available when its lease deadline passes, every other
// active state follows its scheduled next attempt time (the zero time means
// immediately due).
func availableAt(d model.Delivery) time.Time {
	if d.State == model.DeliveryLeased {
		return d.LeaseUntil
	}
	return d.NextAttemptAt
}

type scheduleEntry struct {
	id        string
	available time.Time
	at        time.Time // UpdatedAt of the delivery the entry was derived from
}

// scheduleHeap is a min-heap keyed by (available time, stable delivery id).
// Time is the primary key so a claim only walks due entries; the id
// tiebreaker yields a total order that never starves an earlier delivery
// sharing the same availability time.
type scheduleHeap struct {
	entries []scheduleEntry
	pos     map[string]int
}

func newScheduleHeap() *scheduleHeap {
	return &scheduleHeap{pos: map[string]int{}}
}

func (h *scheduleHeap) Len() int { return len(h.entries) }

func (h *scheduleHeap) Less(i, j int) bool {
	if !h.entries[i].available.Equal(h.entries[j].available) {
		return h.entries[i].available.Before(h.entries[j].available)
	}
	return h.entries[i].id < h.entries[j].id
}

func (h *scheduleHeap) Swap(i, j int) {
	h.entries[i], h.entries[j] = h.entries[j], h.entries[i]
	h.pos[h.entries[i].id] = i
	h.pos[h.entries[j].id] = j
}

func (h *scheduleHeap) Push(x any) {
	e := x.(scheduleEntry)
	h.pos[e.id] = len(h.entries)
	h.entries = append(h.entries, e)
}

func (h *scheduleHeap) Pop() any {
	old := h.entries
	n := len(old)
	e := old[n-1]
	h.entries = old[:n-1]
	delete(h.pos, e.id)
	return e
}

func (h *scheduleHeap) peek() scheduleEntry { return h.entries[0] }

// scheduleIndex is the derived ready index for one authoritative snapshot.
// It is purely in-memory and never persisted: Rebuild reconstructs the same
// index from snapshot.Deliveries after a restart or when a different
// snapshot is loaded.
type scheduleIndex struct {
	loadSeq uint64
	bound   bool // whether Rebuild has populated this index for a snapshot
	heap    *scheduleHeap
}

func newScheduleIndex() *scheduleIndex {
	return &scheduleIndex{heap: newScheduleHeap()}
}

// Rebuild replaces the whole index from the authoritative durable state.
func (idx *scheduleIndex) Rebuild(snapshot *model.Snapshot) {
	idx.heap = newScheduleHeap()
	idx.loadSeq = snapshot.LoadSeq
	idx.bound = true
	for id, d := range snapshot.Deliveries {
		if isActive(d.State) {
			heap.Push(idx.heap, scheduleEntry{id: id, available: availableAt(d), at: d.UpdatedAt})
		}
	}
}

// upsert inserts the delivery, replaces its entry when its availability
// changes (retry backoff, lease grant, lease expiry), or removes it once the
// delivery reaches a terminal state.
func (idx *scheduleIndex) upsert(d model.Delivery) {
	if !isActive(d.State) {
		idx.remove(d.ID)
		return
	}
	e := scheduleEntry{id: d.ID, available: availableAt(d), at: d.UpdatedAt}
	if p, ok := idx.heap.pos[d.ID]; ok {
		idx.heap.entries[p] = e
		heap.Fix(idx.heap, p)
		return
	}
	heap.Push(idx.heap, e)
}

func (idx *scheduleIndex) remove(id string) {
	if p, ok := idx.heap.pos[id]; ok {
		heap.Remove(idx.heap, p)
	}
}

// matches reports whether the entry still faithfully represents the live
// delivery in the authoritative snapshot.
func (e scheduleEntry) matches(d model.Delivery) bool {
	return isActive(d.State) && e.at.Equal(d.UpdatedAt) && e.available.Equal(availableAt(d))
}
