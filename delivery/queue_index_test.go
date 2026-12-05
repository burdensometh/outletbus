package delivery_test

import (
	"fmt"
	"reflect"
	"testing"
	"time"

	"outletbus/delivery"
	"outletbus/model"
)

func queued(id string, next time.Time) model.Delivery {
	return model.Delivery{ID: id, State: model.DeliveryQueued, NextAttemptAt: next, UpdatedAt: next}
}

func retrying(id string, next time.Time) model.Delivery {
	return model.Delivery{ID: id, State: model.DeliveryRetry, NextAttemptAt: next, UpdatedAt: next}
}

func leased(id string, until time.Time) model.Delivery {
	return model.Delivery{ID: id, State: model.DeliveryLeased, LeaseToken: "tok-" + id, LeaseUntil: until, UpdatedAt: until}
}

func idsOf(ds []model.Delivery) []string {
	out := make([]string, len(ds))
	for i, d := range ds {
		out[i] = d.ID
	}
	return out
}

func TestClaimOrdersByAvailabilityThenStableID(t *testing.T) {
	q := delivery.New()
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	s := model.NewSnapshot()
	s.Deliveries["later"] = retrying("later", now.Add(2*time.Second))
	s.Deliveries["b-now"] = queued("b-now", now)
	s.Deliveries["a-now"] = queued("a-now", now)
	s.Deliveries["c-now"] = queued("c-now", now)
	s.Deliveries["held"] = leased("held", now.Add(time.Minute))
	q.RebuildIndex(&s)

	got := idsOf(q.Claim(&s, 10, now))
	// only the three zero-time items are due at now; "later" (now+2s) and the
	// unexpired lease "held" must stay out
	want := []string{"a-now", "b-now", "c-now"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("claim order=%v want %v", got, want)
	}
	if s.Deliveries["held"].State != model.DeliveryLeased {
		t.Fatal("unexpired lease must remain leased")
	}

	// advancing the clock surfaces "later" in availability order
	if got := idsOf(q.Claim(&s, 10, now.Add(2*time.Second))); !reflect.DeepEqual(got, []string{"later"}) {
		t.Fatalf("due-at-later claim=%v", got)
	}
}

func TestClaimDoesNotStarveEarlierIdentity(t *testing.T) {
	// Every delivery becomes available at the same instant; the stable id
	// tiebreaker must keep the earliest identities first across repeated
	// limited claims instead of letting map/heap churn reorder them.
	q := delivery.New()
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	s := model.NewSnapshot()
	const n = 25
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("d-%02d", i)
		s.Deliveries[id] = queued(id, now)
	}
	q.RebuildIndex(&s)

	var got []string
	for len(got) < n {
		batch := q.Claim(&s, 3, now)
		if len(batch) == 0 {
			t.Fatal("claim stalled: earlier deliveries starved")
		}
		got = append(got, idsOf(batch)...)
	}
	for i := 0; i < n; i++ {
		want := fmt.Sprintf("d-%02d", i)
		if got[i] != want {
			t.Fatalf("position %d got %s want %s (full order %v)", i, got[i], want, got)
		}
	}
}

func TestClaimCostScalesWithDueNotTotalQueue(t *testing.T) {
	q := delivery.New()
	base := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

	run := func(total, due, limit int) int {
		s := model.NewSnapshot()
		for i := 0; i < total; i++ {
			id := fmt.Sprintf("far-%05d", i)
			// far-future retries dominate the queue but must not be touched
			s.Deliveries[id] = retrying(id, base.Add(time.Hour))
		}
		for i := 0; i < due; i++ {
			id := fmt.Sprintf("due-%02d", i)
			s.Deliveries[id] = queued(id, base)
		}
		q.RebuildIndex(&s)
		q.ResetScanCount()
		claimed := q.Claim(&s, limit, base)
		if len(claimed) != due {
			t.Fatalf("claimed %d want %d", len(claimed), due)
		}
		return q.ScanCount()
	}

	// With the whole far-future backlog idle, a claim of a handful of due
	// items must inspect roughly that handful, regardless of queue size.
	baseline := run(100, 5, 8)
	t.Logf("fixed 5 due: total=100 -> scans=%d", baseline)
	for _, total := range []int{1_000, 10_000, 50_000} {
		scans := run(total, 5, 8)
		t.Logf("fixed 5 due: total=%d -> scans=%d", total, scans)
		if scans != baseline {
			t.Fatalf("total=%d scans=%d, baseline(total=100)=%d: cost grew with total queue", total, scans, baseline)
		}
		if scans > 5 {
			t.Fatalf("expected ~5 index inspections for 5 due items, got %d", scans)
		}
	}

	// Conversely, growing the due set grows the scan cost with it.
	small := run(10_000, 5, 100)
	large := run(10_000, 50, 100)
	t.Logf("fixed total=10000: due=5 -> scans=%d, due=50 -> scans=%d", small, large)
	if large <= small {
		t.Fatalf("scan cost did not track due set: due=5 -> %d, due=50 -> %d", small, large)
	}
}

func TestLifecycleTransitionsKeepIndexInSync(t *testing.T) {
	q := delivery.New()
	q.LeaseDuration = 24 * time.Hour // leases stay held throughout this scenario
	q.BaseBackoff = time.Millisecond // backoffs fit inside the test window
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	s := model.NewSnapshot()

	enq := func(id string, state model.DeliveryState) {
		d := model.Delivery{ID: id, State: state, NextAttemptAt: now, UpdatedAt: now}
		if _, err := q.Enqueue(&s, d); err != nil {
			t.Fatal(err)
		}
	}
	enq("d1", model.DeliveryQueued)
	enq("d2", model.DeliveryQueued)
	enq("d3", model.DeliveryQueued)
	enq("d4", model.DeliveryQueued)

	claimed := q.Claim(&s, 4, now)
	if len(claimed) != 4 {
		t.Fatalf("claimed %d", len(claimed))
	}
	byID := map[string]model.Delivery{}
	for _, d := range claimed {
		byID[d.ID] = d
	}

	// cancel while leased: must leave the ready index
	if _, err := q.Cancel(&s, "d1", now); err != nil {
		t.Fatal(err)
	}
	if got := q.Claim(&s, 4, now); len(got) != 0 {
		t.Fatalf("cancelled/leased deliveries re-claimable: %v", idsOf(got))
	}

	// fail -> retry with a backoff: index entry moves to the backoff time
	if _, err := q.Fail(&s, "d2", byID["d2"].LeaseToken, "boom", now); err != nil {
		t.Fatal(err)
	}
	if got := q.Claim(&s, 4, now); len(got) != 0 {
		t.Fatalf("backed-off delivery claimed early: %v", idsOf(got))
	}
	later := now.Add(time.Hour)
	// only d2's backoff expires; d3/d4 remain under their (long) leases and
	// cancelled d1 never returns
	got := idsOf(q.Claim(&s, 4, later))
	if !sameSet(got, []string{"d2"}) {
		t.Fatalf("retry not re-indexed at backoff time: %v", got)
	}

	// succeed -> terminal: drops out of the index
	d2 := s.Deliveries["d2"]
	if _, err := q.Succeed(&s, "d2", d2.LeaseToken, false, later); err != nil {
		t.Fatal(err)
	}
	if got := q.Claim(&s, 4, later.Add(time.Hour)); len(got) != 0 {
		t.Fatalf("delivered delivery still indexed: %v", idsOf(got))
	}

	// retraction delivery (reopen via Enqueue) is indexed and succeeds into
	// the retracted terminal state.
	enq("r1", model.DeliveryRetracting)
	retraction := q.Claim(&s, 4, later.Add(time.Hour))
	if len(retraction) != 1 || retraction[0].ID != "r1" {
		t.Fatalf("retraction delivery not claimable: %v", idsOf(retraction))
	}
	if _, err := q.Succeed(&s, "r1", retraction[0].LeaseToken, true, later.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}

	// exhaust attempts -> dead: terminal, out of the index
	enq("d5", model.DeliveryQueued)
	deadline := now.Add(2 * time.Hour)
	for attempt := 0; attempt < q.MaxAttempts; attempt++ {
		deadline = deadline.Add(time.Second) // stay ahead of the exp backoff
		batch := q.Claim(&s, 1, deadline)
		if len(batch) != 1 || batch[0].ID != "d5" {
			t.Fatalf("attempt %d: unexpected claim %v", attempt, idsOf(batch))
		}
		if _, err := q.Fail(&s, "d5", batch[0].LeaseToken, "fail", deadline); err != nil {
			t.Fatal(err)
		}
	}
	if s.Deliveries["d5"].State != model.DeliveryDead {
		t.Fatalf("state=%s want dead", s.Deliveries["d5"].State)
	}
	// d3/d4 are still inside their 24h leases, so no active delivery is due;
	// the dead d5 must never reappear.
	if got := q.Claim(&s, 4, now.Add(3*time.Hour)); len(got) != 0 {
		t.Fatalf("dead delivery still indexed: %v", idsOf(got))
	}
}

func TestLeaseExpiryReindexesAndReconciles(t *testing.T) {
	q := delivery.New()
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	s := model.NewSnapshot()

	// unexpired lease survives reconcile and cannot be claimed
	s.Deliveries["held"] = leased("held", now.Add(time.Minute))
	// expired lease returns to retry and becomes claimable
	s.Deliveries["stale"] = leased("stale", now.Add(-time.Minute))
	q.RebuildIndex(&s)

	q.Reconcile(&s, now)
	if s.Deliveries["held"].State != model.DeliveryLeased {
		t.Fatalf("unexpired lease released: %#v", s.Deliveries["held"])
	}
	if s.Deliveries["stale"].State != model.DeliveryRetry {
		t.Fatalf("expired lease not reconciled: %#v", s.Deliveries["stale"])
	}
	got := idsOf(q.Claim(&s, 4, now))
	if !reflect.DeepEqual(got, []string{"stale"}) {
		t.Fatalf("claim after reconcile=%v", got)
	}

	// direct expiry path inside Claim (no prior Reconcile)
	s2 := model.NewSnapshot()
	s2.Deliveries["stale2"] = leased("stale2", now.Add(-time.Second))
	q.RebuildIndex(&s2)
	got = idsOf(q.Claim(&s2, 4, now))
	if !reflect.DeepEqual(got, []string{"stale2"}) {
		t.Fatalf("expired lease not reclaimed directly: %v", got)
	}
}

func TestIndexRebuildsFromAuthoritativeStateOnRestart(t *testing.T) {
	q := delivery.New()
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	s := model.NewSnapshot()
	s.LoadSeq = 1
	s.Deliveries["a"] = queued("a", now)
	q.RebuildIndex(&s)
	if got := q.Claim(&s, 1, now); len(got) != 1 {
		t.Fatal("initial claim failed")
	}

	// Simulate a restart: a freshly loaded snapshot with new LoadSeq and
	// authoritative state that diverges from the in-memory index (a new due
	// delivery appeared, an old one is now terminal on disk).
	restarted := model.NewSnapshot()
	restarted.LoadSeq = 2
	restarted.Deliveries["a"] = model.Delivery{ID: "a", State: model.DeliveryDelivered, UpdatedAt: now}
	restarted.Deliveries["b"] = queued("b", now)
	restarted.Deliveries["far"] = retrying("far", now.Add(time.Hour))

	got := idsOf(q.Claim(&restarted, 4, now))
	want := []string{"b"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("post-restart claim=%v want %v", got, want)
	}
}

func TestIndexedClaimMatchesFullScanReference(t *testing.T) {
	q := delivery.New()
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	states := []model.DeliveryState{
		model.DeliveryQueued, model.DeliveryRetry, model.DeliveryRetracting,
		model.DeliveryLeased, model.DeliveryDelivered, model.DeliveryCancelled,
		model.DeliveryDead, model.DeliverySuppressed,
	}
	offsets := []time.Duration{-time.Hour, -time.Minute, 0, time.Minute, time.Hour}

	for seed := 0; seed < 200; seed++ {
		base := model.NewSnapshot()
		const n = 40
		for i := 0; i < n; i++ {
			id := fmt.Sprintf("d-%03d", i)
			state := states[(seed*7+i*3)%len(states)]
			offset := offsets[(seed*11+i*5)%len(offsets)]
			d := model.Delivery{ID: id, State: state, UpdatedAt: now}
			if state == model.DeliveryLeased {
				d.LeaseToken = "tok"
				d.LeaseUntil = now.Add(offset)
				d.NextAttemptAt = now.Add(-offset)
			} else {
				d.NextAttemptAt = now.Add(offset)
			}
			base.Deliveries[id] = d
		}

		// Dispatch always reconciles before claiming; mirror that on both
		// sides. Each limit gets independent deep copies so neither claim run
		// mutates the other's view of the authoritative state.
		availability := map[string]time.Time{}
		for id, d := range base.Deliveries {
			availability[id] = availabilityOf(d)
		}
		for _, limit := range []int{1, 5, 100} {
			indexed := deepCopy(base)
			reference := deepCopy(base)
			q.RebuildIndex(&indexed)
			q.Reconcile(&indexed, now)
			q2 := delivery.New()
			q2.Reconcile(&reference, now)

			got := idsOf(q.Claim(&indexed, limit, now))
			want := q2.FullScanClaimForTest(&reference, limit, now)
			if !sameSet(got, idsOf(want)) {
				t.Fatalf("seed=%d limit=%d indexed=%v reference=%v", seed, limit, got, idsOf(want))
			}
			// the indexed order itself must always be (availability, id)
			for i := 1; i < len(got); i++ {
				pa, ca := availability[got[i-1]], availability[got[i]]
				if pa.After(ca) || (pa.Equal(ca) && got[i-1] > got[i]) {
					t.Fatalf("seed=%d limit=%d claim not ordered by (available,id): %v", seed, limit, got)
				}
			}
		}
	}
}

func sameSet(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	seen := map[string]int{}
	for _, s := range a {
		seen[s]++
	}
	for _, s := range b {
		if seen[s] == 0 {
			return false
		}
		seen[s]--
	}
	return true
}

func availabilityOf(d model.Delivery) time.Time {
	if d.State == model.DeliveryLeased {
		if d.NextAttemptAt.After(d.LeaseUntil) {
			return d.NextAttemptAt
		}
		return d.LeaseUntil
	}
	return d.NextAttemptAt
}

func cloneSnapshot(in model.Snapshot) model.Snapshot {
	out := model.NewSnapshot()
	out.LoadSeq = in.LoadSeq
	for k, v := range in.Deliveries {
		out.Deliveries[k] = v
	}
	return out
}

// deepCopy is required when two queues must mutate the same logical state
// independently: a struct copy still shares the Deliveries map.
func deepCopy(in model.Snapshot) model.Snapshot {
	out := model.NewSnapshot()
	out.LoadSeq = in.LoadSeq
	out.Deliveries = map[string]model.Delivery{}
	for k, v := range in.Deliveries {
		out.Deliveries[k] = v
	}
	return out
}

func TestIndexSelfHealsFromExternalSnapshotMutation(t *testing.T) {
	q := delivery.New()
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	s := model.NewSnapshot() // LoadSeq stays zero, as a hand-built snapshot would
	s.Deliveries["a"] = queued("a", now)
	s.Deliveries["b"] = queued("b", now)
	s.Deliveries["c"] = queued("c", now)
	q.RebuildIndex(&s)

	// External repair mutates authoritative state without touching the index:
	// "b" is cancelled directly, "a" is pushed into the far future.
	b := s.Deliveries["b"]
	b.State = model.DeliveryCancelled
	b.UpdatedAt = now.Add(time.Second)
	s.Deliveries["b"] = b
	a := s.Deliveries["a"]
	a.NextAttemptAt = now.Add(time.Hour)
	a.UpdatedAt = now.Add(time.Second)
	s.Deliveries["a"] = a
	// "c" is removed outright, leaving a dangling index entry.
	delete(s.Deliveries, "c")

	got := idsOf(q.Claim(&s, 10, now))
	if !sameSet(got, nil) {
		t.Fatalf("self-heal returned unexpected claims: %v", got)
	}
	later := now.Add(time.Hour)
	got = idsOf(q.Claim(&s, 10, later))
	if !sameSet(got, []string{"a"}) {
		t.Fatalf("resynced entry not claimable at its new time: %v", got)
	}
	if _, ok := s.Deliveries["b"]; ok && s.Deliveries["b"].State == model.DeliveryLeased {
		t.Fatal("cancelled delivery was reclaimed")
	}
}

func TestManualSnapshotWithoutLoadSeqStillIndexed(t *testing.T) {
	q := delivery.New()
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	s := model.NewSnapshot() // zero LoadSeq
	s.Deliveries["a"] = queued("a", now)
	// No explicit RebuildIndex: Claim must build the index lazily itself.
	if got := idsOf(q.Claim(&s, 4, now)); !sameSet(got, []string{"a"}) {
		t.Fatalf("lazy index build failed: %v", got)
	}
}

func BenchmarkClaimFewDueAmongLargeBacklog(b *testing.B) {
	q := delivery.New()
	tick := time.Second
	q.LeaseDuration = tick // leases expire one tick later and re-enter retry
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	s := model.NewSnapshot()
	// 50k far-future retries form the dominant backlog.
	for i := 0; i < 50_000; i++ {
		id := fmt.Sprintf("far-%05d", i)
		s.Deliveries[id] = retrying(id, now.Add(24*time.Hour))
	}
	// 8 hot deliveries are claimed every tick: their leases expire a tick
	// later and Reconcile returns them to retry, immediately due again.
	for i := 0; i < 8; i++ {
		id := fmt.Sprintf("due-%d", i)
		s.Deliveries[id] = queued(id, now)
	}
	q.RebuildIndex(&s)
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		now = now.Add(tick)
		q.Reconcile(&s, now) // only the 8 expired lease entries are inspected
		if got := q.Claim(&s, 8, now); len(got) != 8 {
			b.Fatalf("claimed %d want 8", len(got))
		}
	}
}

// BenchmarkFullScanReferenceSameBacklog measures the old behaviour: every
// dispatch sorts and scans all 50k deliveries even though only 8 are due.
// Run both benchmarks together to see the indexed claim stay flat while the
// full scan pays the whole queue each tick.
func BenchmarkFullScanReferenceSameBacklog(b *testing.B) {
	q := delivery.New()
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	s := model.NewSnapshot()
	for i := 0; i < 50_000; i++ {
		id := fmt.Sprintf("far-%05d", i)
		s.Deliveries[id] = retrying(id, now.Add(24*time.Hour))
	}
	for i := 0; i < 8; i++ {
		id := fmt.Sprintf("due-%d", i)
		s.Deliveries[id] = queued(id, now)
	}
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if got := q.FullScanClaimForTest(&s, 8, now); len(got) != 8 {
			b.Fatalf("claimed %d want 8", len(got))
		}
		// return the leased entries to queued so the next iteration has work
		for j := 0; j < 8; j++ {
			id := fmt.Sprintf("due-%d", j)
			d := s.Deliveries[id]
			d.State = model.DeliveryQueued
			d.LeaseToken = ""
			d.LeaseUntil = time.Time{}
			s.Deliveries[id] = d
		}
	}
}
