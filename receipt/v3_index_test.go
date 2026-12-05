package receipt_test

import (
	"fmt"
	"sort"
	"testing"
	"time"

	"outletbus/model"
	"outletbus/receipt"
)

// v3SeedReceipt builds a deterministic legacy-style receipt set: n receipts
// spread over aggregates/targets and both delivered and retracted states.
func v3SeedReceipts(n int) map[string]model.Receipt {
	keys := []string{"incident/42", "change/7", "alert/9"}
	targets := []string{"mail-a", "hook-a", "inbox-b"}
	out := map[string]model.Receipt{}
	base := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	for i := 0; i < n; i++ {
		key := keys[i%len(keys)]
		target := targets[i%len(targets)]
		state := model.DeliveryDelivered
		if i%4 == 3 {
			state = model.DeliveryRetracted
		}
		id := fmt.Sprintf("rcpt-seed-%04d-%s-%s", i, target, state)
		out[id] = model.Receipt{
			ID:               id,
			DeliveryID:       "del-" + id,
			AggregateKey:     key,
			AggregateVersion: int64(1 + i%3),
			TargetID:         target,
			Kind:             model.ChannelEmail,
			State:            state,
			PayloadDigest:    "digest",
			Attempt:          1,
			CommittedAt:      base.Add(time.Duration(i) * time.Minute),
		}
	}
	return out
}

// v3ScanGroups is an independent reference grouping (plain map scan) used to
// assert the index-backed query path returns identical facts.
func v3ScanGroups(rs map[string]model.Receipt, key string) map[string]struct {
	delivered []string
	retracted []string
} {
	type buckets struct {
		delivered []string
		retracted []string
	}
	g := map[string]*buckets{}
	for _, r := range rs {
		if r.AggregateKey != key {
			continue
		}
		b := g[r.TargetID]
		if b == nil {
			b = &buckets{}
			g[r.TargetID] = b
		}
		switch r.State {
		case model.DeliveryDelivered:
			b.delivered = append(b.delivered, r.ID)
		case model.DeliveryRetracted:
			b.retracted = append(b.retracted, r.ID)
		}
	}
	want := map[string]struct {
		delivered []string
		retracted []string
	}{}
	for t, b := range g {
		sort.Strings(b.delivered)
		sort.Strings(b.retracted)
		want[t] = struct {
			delivered []string
			retracted []string
		}{b.delivered, b.retracted}
	}
	return want
}

func TestV3BackfillBatchCompletesWatermarkAndIndexesEveryReceiptOnce(t *testing.T) {
	s := model.NewSnapshot()
	s.Receipts = v3SeedReceipts(40)
	now := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)

	batches := 0
	var last receipt.BatchReport
	for {
		last = receipt.BackfillBatch(&s, 7, now.Add(time.Duration(batches)*time.Second))
		batches++
		if last.Completed {
			break
		}
		if batches > 100 {
			t.Fatal("backfill did not converge")
		}
	}
	if !s.IndexBackfill.Completed {
		t.Fatal("completion marker not set")
	}
	if last.Indexed != len(s.Receipts) {
		t.Fatalf("indexed=%d receipts=%d", last.Indexed, len(s.Receipts))
	}
	if s.ReceiptIndex.Len() != len(s.Receipts) {
		t.Fatalf("index len=%d want %d", s.ReceiptIndex.Len(), len(s.Receipts))
	}
	if batches < 6 {
		t.Fatalf("expected multiple watermark batches, got %d", batches)
	}

	// Every receipt ID appears exactly once across the index.
	seen := map[string]int{}
	for _, byTarget := range s.ReceiptIndex.Aggregates {
		for _, bucket := range byTarget {
			for _, id := range bucket.Receipts {
				seen[id]++
				if _, ok := s.Receipts[id]; !ok {
					t.Fatalf("index references unknown receipt %s", id)
				}
			}
		}
	}
	if len(seen) != len(s.Receipts) {
		t.Fatalf("unique indexed ids=%d receipts=%d", len(seen), len(s.Receipts))
	}
	for id, n := range seen {
		if n != 1 {
			t.Fatalf("receipt %s indexed %d times (duplicate entries)", id, n)
		}
	}

	// Index-backed GroupByTarget must match the independent scan grouping
	// for every aggregate, on both delivered and retracted sides.
	for _, key := range []string{"incident/42", "change/7", "alert/9"} {
		got := receipt.GroupByTarget(s, key)
		want := v3ScanGroups(s.Receipts, key)
		if len(got) != len(want) {
			t.Fatalf("%s: groups=%d want %d", key, len(got), len(want))
		}
		for _, h := range got {
			w, ok := want[h.TargetID]
			if !ok {
				t.Fatalf("%s: unexpected target %s", key, h.TargetID)
			}
			gotD := make([]string, 0, len(h.Delivered))
			for _, r := range h.Delivered {
				gotD = append(gotD, r.ID)
			}
			gotR := make([]string, 0, len(h.Retracted))
			for _, r := range h.Retracted {
				gotR = append(gotR, r.ID)
			}
			sort.Strings(gotD)
			sort.Strings(gotR)
			if !v3EqualStrings(gotD, w.delivered) || !v3EqualStrings(gotR, w.retracted) {
				t.Fatalf("%s/%s delivered=%v want %v retracted=%v want %v", key, h.TargetID, gotD, w.delivered, gotR, w.retracted)
			}
			if h.LatestDelivery == nil && len(h.Delivered) > 0 {
				t.Fatalf("%s/%s missing latest delivery", key, h.TargetID)
			}
			if h.LatestRetraction == nil && len(h.Retracted) > 0 {
				t.Fatalf("%s/%s missing latest retraction", key, h.TargetID)
			}
		}
	}

	// DeliveredFor / LatestByTarget agree with scan semantics.
	dl := receipt.New()
	if len(dl.DeliveredFor(s, "incident/42")) != v3CountState(s.Receipts, "incident/42", model.DeliveryDelivered) {
		t.Fatal("DeliveredFor index path count mismatch")
	}
	latest := dl.LatestByTarget(s, "incident/42")
	for target, r := range latest {
		var wantLatest model.Receipt
		found := false
		for _, cand := range s.Receipts {
			if cand.AggregateKey != "incident/42" || cand.TargetID != target {
				continue
			}
			if !found || wantLatest.CommittedAt.Before(cand.CommittedAt) {
				wantLatest = cand
				found = true
			}
		}
		if r.ID != wantLatest.ID {
			t.Fatalf("LatestByTarget %s got %s want %s", target, r.ID, wantLatest.ID)
		}
	}
}

func TestV3BackfillReplayAndRebuildDoNotGrowEntries(t *testing.T) {
	s := model.NewSnapshot()
	s.Receipts = v3SeedReceipts(25)
	now := time.Now().UTC()
	for {
		rep := receipt.BackfillBatch(&s, 4, now)
		if rep.Completed {
			break
		}
	}
	before := s.ReceiptIndex.Len()

	// Replaying completed batches and rebuilding from the basis must not
	// create duplicate or extra entries.
	for i := 0; i < 5; i++ {
		rep := receipt.BackfillBatch(&s, 4, now)
		if !rep.Completed || rep.Indexed != before {
			t.Fatalf("replay %d: %+v indexed=%d before=%d", i, rep, rep.Indexed, before)
		}
	}
	if n := receipt.RebuildIndex(&s); n != len(s.Receipts) || n != before {
		t.Fatalf("rebuild entries=%d receipts=%d before=%d", n, len(s.Receipts), before)
	}
	for _, byTarget := range s.ReceiptIndex.Aggregates {
		for _, b := range byTarget {
			seen := map[string]bool{}
			for _, id := range b.Receipts {
				if seen[id] {
					t.Fatalf("duplicate index entry %s", id)
				}
				seen[id] = true
			}
		}
	}
}

func TestV3QueriesScanWhileBackfillPartialAndCoverLowSortingNewSide(t *testing.T) {
	s := model.NewSnapshot()
	s.Receipts = v3SeedReceipts(20)
	now := time.Now().UTC()

	// One small batch leaves the watermark unfinished.
	rep := receipt.BackfillBatch(&s, 5, now)
	if rep.Completed {
		t.Fatal("batch should not complete with 20 receipts and size 5")
	}
	if receipt.IndexReady(s) {
		t.Fatal("index must not be ready while backfill is unfinished")
	}

	// Queries must still see EVERY receipt (both sides), including the 15
	// not-yet-backfilled ones: the scan fallback is authoritative.
	groups := receipt.GroupByTarget(s, "incident/42")
	gotIDs := map[string]bool{}
	for _, h := range groups {
		for _, r := range h.Delivered {
			gotIDs[r.ID] = true
		}
		for _, r := range h.Retracted {
			gotIDs[r.ID] = true
		}
	}
	for id, r := range s.Receipts {
		if r.AggregateKey != "incident/42" {
			continue
		}
		if r.State != model.DeliveryDelivered && r.State != model.DeliveryRetracted {
			continue
		}
		if !gotIDs[id] {
			t.Fatalf("partial-backfill query missed receipt %s (%s)", id, r.State)
		}
	}

	// A concurrently committed retraction whose ID sorts BEFORE the cursor
	// enters the receipt map and the index via the commit path immediately.
	low := model.Receipt{ID: "rcpt-aaaa-retract-new", AggregateKey: "incident/42", TargetID: "mail-a", State: model.DeliveryRetracted, CommittedAt: now}
	s.Receipts[low.ID] = low
	if !receipt.IndexReceipt(&s, low) {
		t.Fatal("new receipt should be added to index")
	}
	if !s.ReceiptIndex.Has("incident/42", "mail-a", low.ID) {
		t.Fatal("concurrent retraction not in correct target bucket")
	}

	// Finish the watermark; the verification pass must fold in any drift and
	// the completed index must cover the new low-sorting receipt too.
	for {
		rep := receipt.BackfillBatch(&s, 5, now.Add(time.Second))
		if rep.Completed {
			break
		}
	}
	if s.ReceiptIndex.Len() != len(s.Receipts) {
		t.Fatalf("final index=%d receipts=%d", s.ReceiptIndex.Len(), len(s.Receipts))
	}
	groups = receipt.GroupByTarget(s, "incident/42")
	found := false
	for _, h := range groups {
		if h.TargetID != "mail-a" {
			continue
		}
		for _, r := range h.Retracted {
			if r.ID == low.ID {
				found = true
			}
		}
	}
	if !found {
		t.Fatal("completed index query missed concurrently added low-sorting retraction")
	}
}

func TestV3IndexReadyCoverageGateFallsBackToScan(t *testing.T) {
	s := model.NewSnapshot()
	s.SchemaVersion = model.SchemaVersionV3
	s.Receipts = v3SeedReceipts(10)
	// A v3-shaped snapshot whose index exists but is empty (e.g. assembled and
	// saved outside the commit/backfill paths) must not be trusted.
	s.ReceiptIndex = model.NewReceiptIndex()
	if receipt.IndexReady(s) {
		t.Fatal("index with 0 entries against 10 receipts must not be ready")
	}
	groups := receipt.GroupByTarget(s, "incident/42")
	if len(groups) == 0 {
		t.Fatal("scan fallback returned no groups for seeded receipts")
	}
	if got, want := v3GroupIDCount(groups), v3CountState(s.Receipts, "incident/42", model.DeliveryDelivered)+v3CountState(s.Receipts, "incident/42", model.DeliveryRetracted); got != want {
		t.Fatalf("fallback groups cover %d receipts, expected %d", got, want)
	}

	// After a wholesale rebuild the coverage gate opens and the index path
	// yields the same grouping.
	if n := receipt.RebuildIndex(&s); n != 10 || !receipt.IndexReady(s) {
		t.Fatalf("rebuild entries=%d ready=%v", n, receipt.IndexReady(s))
	}
	groups2 := receipt.GroupByTarget(s, "incident/42")
	if v3GroupIDCount(groups2) != v3GroupIDCount(groups) {
		t.Fatal("index-backed grouping differs from scan fallback")
	}
}

func v3GroupIDCount(groups []receipt.TargetHistory) int {
	n := 0
	for _, h := range groups {
		n += len(h.Delivered) + len(h.Retracted)
	}
	return n
}

func TestV3CommitMaintainsIndexOnSnapshotWithoutIndex(t *testing.T) {
	l := receipt.New()
	s := model.NewSnapshot()
	// Simulate a decoded v2 snapshot: no index, schema 2.
	s.SchemaVersion = model.SchemaVersionV2
	d := model.Delivery{ID: "send-k-v1-t", AggregateKey: "k", AggregateVersion: 1, Target: model.Target{ID: "t"}, Attempt: 0}
	r, err := l.Commit(&s, d, model.DeliveryDelivered, "remote", "", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if s.ReceiptIndex == nil || !s.ReceiptIndex.Has("k", "t", r.ID) {
		t.Fatal("Commit did not maintain target index")
	}
	// Idempotent re-commit returns the same receipt and adds no entry.
	r2, err := l.Commit(&s, d, model.DeliveryDelivered, "remote", "", time.Now())
	if err != nil || r2.ID != r.ID {
		t.Fatalf("recommit r=%v err=%v", r2, err)
	}
	if s.ReceiptIndex.Len() != 1 {
		t.Fatalf("commit replay grew index to %d", s.ReceiptIndex.Len())
	}
}

func v3EqualStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func v3CountState(rs map[string]model.Receipt, key string, state model.DeliveryState) int {
	n := 0
	for _, r := range rs {
		if r.AggregateKey == key && r.State == state {
			n++
		}
	}
	return n
}
