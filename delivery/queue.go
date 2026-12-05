package delivery

import (
	"container/heap"
	"fmt"
	"sort"
	"time"

	"outletbus/model"
)

type Queue struct {
	LeaseDuration time.Duration
	BaseBackoff   time.Duration
	MaxAttempts   int

	// index is the derived ready index for the most recently seen snapshot.
	// It is never persisted and is rebuilt from the authoritative state when
	// a different snapshot is loaded (restart, store reload, manual reset).
	index *scheduleIndex

	// scans counts entries popped from the ready index while claiming, i.e.
	// the index-based cost of a claim. Tests use it to prove a claim scales
	// with due deliveries rather than total queue size.
	scans int
}

func New() *Queue {
	return &Queue{LeaseDuration: 30 * time.Second, BaseBackoff: time.Second, MaxAttempts: 4, index: newScheduleIndex()}
}

// ensureIndex returns a ready index matching snapshot, rebuilding it from
// the authoritative durable state whenever the snapshot changed underneath
// us (process restart, new store load) or no index has been built yet.
func (q *Queue) ensureIndex(snapshot *model.Snapshot) *scheduleIndex {
	if q.index == nil {
		q.index = newScheduleIndex()
	}
	if !q.index.bound || q.index.loadSeq != snapshot.LoadSeq {
		q.index.Rebuild(snapshot)
	}
	return q.index
}

// RebuildIndex discards any derived index state and rebuilds it from the
// snapshot's authoritative deliveries. It is safe to call after external
// repairs or in tests that construct a snapshot by hand.
func (q *Queue) RebuildIndex(snapshot *model.Snapshot) {
	if q.index == nil {
		q.index = newScheduleIndex()
	}
	q.index.Rebuild(snapshot)
}

// ScanCount returns the number of ready-index entries inspected while
// claiming since the last ResetScanCount.
func (q *Queue) ScanCount() int { return q.scans }

// ResetScanCount zeroes the claim scan counter.
func (q *Queue) ResetScanCount() { q.scans = 0 }

func (q *Queue) Enqueue(snapshot *model.Snapshot, d model.Delivery) (model.Delivery, error) {
	idx := q.ensureIndex(snapshot)
	if old, ok := snapshot.Deliveries[d.ID]; ok {
		if old.Payload.Digest != d.Payload.Digest || old.Target.ID != d.Target.ID {
			return old, fmt.Errorf("delivery identity conflict")
		}
		return old, nil
	}
	if d.State == "" {
		d.State = model.DeliveryQueued
	}
	snapshot.Deliveries[d.ID] = d
	idx.upsert(d)
	return d, nil
}

func (q *Queue) Claim(snapshot *model.Snapshot, limit int, now time.Time) []model.Delivery {
	idx := q.ensureIndex(snapshot)
	out := []model.Delivery{}
	// Entries popped this pass that are not yet claimable are held aside
	// instead of being pushed straight back, otherwise an entry whose index
	// availability precedes its real eligibility could be re-popped forever.
	deferral := make([]scheduleEntry, 0)
	defer func() {
		for _, e := range deferral {
			heap.Push(idx.heap, e)
		}
	}()
	for len(out) < limit && idx.heap.Len() > 0 {
		head := idx.heap.peek()
		// Everything past the head is no earlier than the head, so once the
		// head is not due there is nothing left to claim in this pass.
		if head.available.After(now) {
			break
		}
		heap.Pop(idx.heap)
		q.scans++
		d, ok := snapshot.Deliveries[head.id]
		if !ok {
			continue // stale entry for a delivery that left the authoritative state
		}
		if !head.matches(d) {
			// The index fell behind the snapshot (e.g. an externally applied
			// repair): resync this entry and re-evaluate it in due order.
			idx.upsert(d)
			continue
		}
		if d.State == model.DeliveryLeased {
			if d.LeaseUntil.After(now) {
				deferral = append(deferral, head) // lease still held; wait for expiry
				continue
			}
			d = q.releaseLease(snapshot, d, now)
		} else if d.NextAttemptAt.After(now) {
			deferral = append(deferral, head) // scheduled attempt still in the future
			continue
		}
		d.State = model.DeliveryLeased
		d.LeaseToken = fmt.Sprintf("lease-%s-%d", d.ID, d.Attempt+1)
		d.LeaseUntil = now.Add(q.LeaseDuration)
		d.UpdatedAt = now
		snapshot.Deliveries[d.ID] = d
		idx.upsert(d)
		out = append(out, d)
	}
	return out
}

func (q *Queue) Succeed(snapshot *model.Snapshot, id, token string, retraction bool, now time.Time) (model.Delivery, error) {
	idx := q.ensureIndex(snapshot)
	d, ok := snapshot.Deliveries[id]
	if !ok {
		return d, fmt.Errorf("unknown delivery")
	}
	if d.State != model.DeliveryLeased || d.LeaseToken != token {
		return d, fmt.Errorf("lease mismatch")
	}
	d.Attempt++
	if retraction {
		d.State = model.DeliveryRetracted
	} else {
		d.State = model.DeliveryDelivered
	}
	d.LeaseToken = ""
	d.LeaseUntil = time.Time{}
	d.UpdatedAt = now
	snapshot.Deliveries[id] = d
	idx.upsert(d)
	return d, nil
}

func (q *Queue) Fail(snapshot *model.Snapshot, id, token, reason string, now time.Time) (model.Delivery, error) {
	idx := q.ensureIndex(snapshot)
	d, ok := snapshot.Deliveries[id]
	if !ok {
		return d, fmt.Errorf("unknown delivery")
	}
	if d.State != model.DeliveryLeased || d.LeaseToken != token {
		return d, fmt.Errorf("lease mismatch")
	}
	d.Attempt++
	d.LastError = reason
	d.LeaseToken = ""
	d.LeaseUntil = time.Time{}
	d.UpdatedAt = now
	if d.Attempt >= q.MaxAttempts {
		d.State = model.DeliveryDead
	} else {
		d.State = model.DeliveryRetry
		shift := d.Attempt - 1
		if shift > 8 {
			shift = 8
		}
		d.NextAttemptAt = now.Add(q.BaseBackoff * time.Duration(1<<shift))
	}
	snapshot.Deliveries[id] = d
	idx.upsert(d)
	return d, nil
}

func (q *Queue) Cancel(snapshot *model.Snapshot, id string, now time.Time) (model.Delivery, error) {
	idx := q.ensureIndex(snapshot)
	d, ok := snapshot.Deliveries[id]
	if !ok {
		return d, fmt.Errorf("unknown delivery")
	}
	if d.State == model.DeliveryDelivered || d.State == model.DeliveryRetracted {
		return d, nil
	}
	d.State = model.DeliveryCancelled
	d.LeaseToken = ""
	d.LeaseUntil = time.Time{}
	d.UpdatedAt = now
	snapshot.Deliveries[id] = d
	idx.upsert(d)
	return d, nil
}

// releaseLease moves an expired lease back to retry without incrementing the
// attempt counter, clears the lease and makes the delivery immediately
// claimable again.
func (q *Queue) releaseLease(snapshot *model.Snapshot, d model.Delivery, now time.Time) model.Delivery {
	d.State = model.DeliveryRetry
	d.LeaseToken = ""
	d.LeaseUntil = time.Time{}
	d.NextAttemptAt = now
	d.UpdatedAt = now
	snapshot.Deliveries[d.ID] = d
	return d
}

// Reconcile expires every lease whose deadline has passed. It uses the ready
// index, so it only inspects entries whose lease deadline is already due
// instead of scanning the whole queue.
func (q *Queue) Reconcile(snapshot *model.Snapshot, now time.Time) {
	idx := q.ensureIndex(snapshot)
	due := make([]scheduleEntry, 0)
	for idx.heap.Len() > 0 {
		head := idx.heap.peek()
		if head.available.After(now) {
			break
		}
		due = append(due, heap.Pop(idx.heap).(scheduleEntry))
	}
	for _, e := range due {
		d, ok := snapshot.Deliveries[e.id]
		if !ok {
			continue
		}
		if !e.matches(d) {
			idx.upsert(d) // self-heal a stale entry and keep the delivery indexed
			continue
		}
		if d.State == model.DeliveryLeased && !d.LeaseUntil.After(now) {
			d = q.releaseLease(snapshot, d, now)
		}
		idx.upsert(d)
	}
}

// FullScanClaimForTest exposes the reference full-scan implementation so
// tests can prove the indexed Claim selects the exact same delivery set.
func (q *Queue) FullScanClaimForTest(snapshot *model.Snapshot, limit int, now time.Time) []model.Delivery {
	return q.fullScanClaim(snapshot, limit, now)
}

// fullScanClaim is the reference implementation: it sorts the whole delivery
// set by the same (availability time, stable id) key the ready index uses and
// scans every delivery, applying identical eligibility rules and state
// transitions. It exists only to prove the indexed Claim selects the exact
// same deliveries in the exact same order without touching the far-future
// backlog.
func (q *Queue) fullScanClaim(snapshot *model.Snapshot, limit int, now time.Time) []model.Delivery {
	all := make([]model.Delivery, 0, len(snapshot.Deliveries))
	for _, d := range snapshot.Deliveries {
		all = append(all, d)
	}
	// Order by the same effective availability the Claim eligibility test
	// uses: an expired lease is not claimable before its next attempt time.
	effectiveAt := func(d model.Delivery) time.Time {
		if d.State == model.DeliveryLeased && d.NextAttemptAt.After(d.LeaseUntil) {
			return d.NextAttemptAt
		}
		return availableAt(d)
	}
	sort.Slice(all, func(i, j int) bool {
		ai, aj := effectiveAt(all[i]), effectiveAt(all[j])
		if !ai.Equal(aj) {
			return ai.Before(aj)
		}
		return all[i].ID < all[j].ID
	})
	out := []model.Delivery{}
	for _, d := range all {
		eligible := d.State == model.DeliveryQueued || d.State == model.DeliveryRetry || d.State == model.DeliveryRetracting || (d.State == model.DeliveryLeased && !d.LeaseUntil.After(now))
		if !eligible {
			continue
		}
		if d.State == model.DeliveryLeased {
			d = q.releaseLease(snapshot, d, now)
		}
		// After an expired lease is released its next attempt is now; other
		// active states wait for their scheduled attempt. This mirrors the
		// indexed Claim exactly.
		if d.NextAttemptAt.After(now) {
			continue
		}
		d.State = model.DeliveryLeased
		d.LeaseToken = fmt.Sprintf("lease-%s-%d", d.ID, d.Attempt+1)
		d.LeaseUntil = now.Add(q.LeaseDuration)
		d.UpdatedAt = now
		snapshot.Deliveries[d.ID] = d
		out = append(out, d)
		if len(out) >= limit {
			return out
		}
	}
	return out
}
