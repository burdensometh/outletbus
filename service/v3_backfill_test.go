package service_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"outletbus/channel"
	"outletbus/clock"
	"outletbus/fault"
	"outletbus/model"
	"outletbus/receipt"
	"outletbus/service"
	"outletbus/storage"
)

// v3ServiceSeed builds a v2 state file containing legacy receipts (with
// backing deliveries so retraction planning can resolve every target) and
// returns the seeded db path plus a wired service fixture.
type v3ServiceFixture struct {
	svc    *service.Service
	manual *clock.Manual
	sink   *channel.FileSink
	db     string
	root   string
}

func v3SeedService(t *testing.T, nKey int) v3ServiceFixture {
	t.Helper()
	root := t.TempDir()
	db := filepath.Join(root, "state.json")
	receipts := map[string]model.Receipt{}
	targets := []string{"mail-a", "hook-a", "mail-b"}
	base := time.Date(2026, 11, 29, 10, 0, 0, 0, time.UTC)
	for i := 0; i < nKey; i++ {
		target := targets[i%len(targets)]
		state := model.DeliveryDelivered
		if i%5 == 4 {
			state = model.DeliveryRetracted
		}
		id := fmt.Sprintf("rcpt-legacy-%03d-%s-%s", i, target, state)
		r := model.Receipt{
			ID:               id,
			DeliveryID:       "del-legacy-" + id,
			AggregateKey:     "incident/42",
			AggregateVersion: 1,
			TargetID:         target,
			Kind:             model.ChannelEmail,
			State:            state,
			PayloadDigest:    "legacy-digest",
			Attempt:          1,
			CommittedAt:      base.Add(time.Duration(i) * 37 * time.Second),
		}
		receipts[id] = r
	}
	snap := model.NewSnapshot()
	snap.SchemaVersion = model.SchemaVersionV2
	snap.Receipts = receipts
	for _, r := range receipts {
		snap.Deliveries[r.DeliveryID] = model.Delivery{
			ID: r.DeliveryID, AggregateKey: r.AggregateKey, AggregateVersion: r.AggregateVersion,
			Target:    model.Target{ID: r.TargetID, Kind: r.Kind, Address: r.TargetID + "@legacy.test", Enabled: true},
			State:     r.State,
			CreatedAt: r.CommittedAt, UpdatedAt: r.CommittedAt,
		}
	}
	data, err := json.MarshalIndent(snap, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	data = append(data, '\n')
	if err := os.WriteFile(db, data, 0o644); err != nil {
		t.Fatal(err)
	}

	store, err := storage.Open(db, fault.New())
	if err != nil {
		t.Fatal(err)
	}
	sink := channel.NewFileSink(filepath.Join(root, "outbox"))
	channels := channel.NewRegistry()
	channels.Register(model.ChannelEmail, sink)
	channels.Register(model.ChannelWebhook, sink)
	channels.Register(model.ChannelInbox, sink)
	manual := clock.NewManual(time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC))
	svc := service.New(store, channels, manual)
	return v3ServiceFixture{svc: svc, manual: manual, sink: sink, db: db, root: root}
}

// v3GroupedIDs returns the set of receipt IDs visible through GroupByTarget
// for a key (both delivered and retracted sides).
func v3GroupedIDs(t *testing.T, snap model.Snapshot, key string) map[string]bool {
	t.Helper()
	out := map[string]bool{}
	for _, h := range receipt.GroupByTarget(snap, key) {
		for _, r := range h.Delivered {
			out[r.ID] = true
		}
		for _, r := range h.Retracted {
			out[r.ID] = true
		}
	}
	return out
}

// v3ExpectedKeyIDs is the authoritative set of categorizable receipt IDs.
func v3ExpectedKeyIDs(snap model.Snapshot, key string) map[string]bool {
	out := map[string]bool{}
	for id, r := range snap.Receipts {
		if r.AggregateKey == key && (r.State == model.DeliveryDelivered || r.State == model.DeliveryRetracted) {
			out[id] = true
		}
	}
	return out
}

func v3AssertIndexMirrorsReceipts(t *testing.T, snap model.Snapshot) {
	t.Helper()
	if snap.ReceiptIndex == nil {
		t.Fatal("missing receipt index")
	}
	seen := map[string]int{}
	for _, byTarget := range snap.ReceiptIndex.Aggregates {
		for _, b := range byTarget {
			local := map[string]bool{}
			for _, id := range b.Receipts {
				if local[id] {
					t.Fatalf("duplicate index entry %s", id)
				}
				local[id] = true
				seen[id]++
			}
		}
	}
	if len(seen) != len(snap.Receipts) {
		t.Fatalf("index unique=%d receipts=%d", len(seen), len(snap.Receipts))
	}
	for id := range snap.Receipts {
		if seen[id] != 1 {
			t.Fatalf("receipt %s covered %d times", id, seen[id])
		}
	}
}

// TestV3ServiceDeterministicInterleave proves that while the watermark
// backfill is unfinished, new deliveries and retractions are indexed by the
// commit path and every query still sees the complete set from both sides.
func TestV3ServiceDeterministicInterleave(t *testing.T) {
	f := v3SeedService(t, 16)
	if err := f.svc.ConfigureTargets("ops", v3Targets()); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	const key = "incident/42"

	// One watermark batch leaves the backfill clearly in progress.
	step, err := f.svc.BackfillIndexBatch(ctx, 4)
	if err != nil || step.Completed || step.BatchSize != 4 {
		t.Fatalf("initial batch step=%+v err=%v", step, err)
	}
	snap0, err := f.svc.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if snap0.IndexBackfill == nil || snap0.IndexBackfill.Completed {
		t.Fatal("backfill should be pending")
	}
	if snap0.ReceiptIndex.Len() != 4 {
		t.Fatalf("persisted index entries=%d want 4", snap0.ReceiptIndex.Len())
	}
	// Partial backfill: scan-fallback query must already see all legacy facts.
	if got, want := v3GroupedIDs(t, snap0, key), v3ExpectedKeyIDs(snap0, key); !v3SameSet(got, want) {
		t.Fatalf("partial-backfill query missing legacy receipts: got=%v want=%v", got, want)
	}

	// Online traffic during backfill: a fresh publish + delivery.
	if _, err := f.svc.Publish(v3Notice()); err != nil {
		t.Fatal(err)
	}
	if n, err := f.svc.Dispatch(ctx, 8); err != nil || n != 2 {
		t.Fatalf("delivery dispatch n=%d err=%v", n, err)
	}
	// Retraction: pending? both delivered at sink, so retraction deliveries
	// are created for every known target and then dispatched.
	if _, err := f.svc.Retract("n-1", "resolved"); err != nil {
		t.Fatal(err)
	}
	if n, err := f.svc.Dispatch(ctx, 8); err != nil || n != 3 {
		t.Fatalf("retraction dispatch n=%d err=%v", n, err)
	}

	snap1, err := f.svc.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if snap1.IndexBackfill == nil || snap1.IndexBackfill.Completed {
		t.Fatal("backfill must still be unfinished after interleaved writes")
	}
	// Query during backfill must not miss any side: legacy + new delivered +
	// new retracted receipts all appear in groups.
	got := v3GroupedIDs(t, snap1, key)
	want := v3ExpectedKeyIDs(snap1, key)
	if !v3SameSet(got, want) {
		missing, extra := v3Diff(got, want)
		t.Fatalf("during-backfill query mismatch missing=%v extra=%v", missing, extra)
	}

	// Every newly committed receipt is already in its correct target index
	// bucket thanks to the commit-path maintenance.
	newDelivered, newRetracted := 0, 0
	for id, r := range snap1.Receipts {
		if r.AggregateKey != key {
			continue
		}
		switch {
		case strings.HasPrefix(id, "rcpt-send-"):
			newDelivered++
			if !snap1.ReceiptIndex.Has(key, r.TargetID, id) {
				t.Fatalf("new delivery receipt %s not indexed in bucket %s", id, r.TargetID)
			}
		case strings.HasPrefix(id, "rcpt-retract-"):
			newRetracted++
			if !snap1.ReceiptIndex.Has(key, r.TargetID, id) {
				t.Fatalf("new retraction receipt %s not indexed in bucket %s", id, r.TargetID)
			}
		}
	}
	if newDelivered != 2 {
		t.Fatalf("new delivered receipts=%d want 2", newDelivered)
	}
	if newRetracted < 2 {
		t.Fatalf("new retracted receipts=%d want at least 2", newRetracted)
	}

	// The grouped query exposes the new retraction on the retracted side for
	// the configured targets.
	groups := receipt.GroupByTarget(snap1, key)
	sawNewRetraction := false
	for _, h := range groups {
		for _, r := range h.Retracted {
			if strings.HasPrefix(r.ID, "rcpt-retract-") && (h.TargetID == "mail-a" || h.TargetID == "hook-a") {
				sawNewRetraction = true
				if r.RetractsReceipt == "" {
					t.Fatalf("new retraction %s lacks retracts relation", r.ID)
				}
			}
		}
	}
	if !sawNewRetraction {
		t.Fatal("new retraction side missing from grouped query during backfill")
	}

	// Finish the watermark from the persisted cursor.
	rep, err := f.svc.BackfillIndex(ctx, 4)
	if err != nil {
		t.Fatalf("finish backfill: %v", err)
	}
	if !rep.Completed {
		t.Fatal("backfill report not completed")
	}
	snap2, err := f.svc.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if snap2.IndexBackfill == nil || !snap2.IndexBackfill.Completed {
		t.Fatal("completion marker not persisted")
	}
	v3AssertIndexMirrorsReceipts(t, snap2)
	if got, want := v3GroupedIDs(t, snap2, key), v3ExpectedKeyIDs(snap2, key); !v3SameSet(got, want) {
		t.Fatal("index-backed query after completion diverges from authoritative receipts")
	}

	// Repeated backfill processing must not增生 duplicate index entries.
	if _, err := f.svc.BackfillIndex(ctx, 4); err != nil {
		t.Fatal(err)
	}
	snap3, err := f.svc.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	v3AssertIndexMirrorsReceipts(t, snap3)
}

// TestV3ServiceConcurrentBackfillAndWrites races the watermark backfill
// against publish/dispatch/retract traffic and then verifies a complete,
// duplicate-free index. Run with -race in CI.
func TestV3ServiceConcurrentBackfillAndWrites(t *testing.T) {
	f := v3SeedService(t, 40)
	if err := f.svc.ConfigureTargets("ops", v3Targets()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	errCh := make(chan error, 1)
	go func() {
		_, err := f.svc.BackfillIndex(ctx, 2)
		errCh <- err
	}()

	runCycle := func(nID string, rev int64, reason string, wantDelivered, wantRetracted int) {
		t.Helper()
		n := v3Notice()
		n.ID = nID
		n.Revision = rev
		if _, err := f.svc.Publish(n); err != nil {
			t.Fatalf("publish %s: %v", nID, err)
		}
		if got, err := f.svc.Dispatch(context.Background(), 8); err != nil || got != wantDelivered {
			t.Fatalf("dispatch %s delivered n=%d err=%v want %d", nID, got, err, wantDelivered)
		}
		if _, err := f.svc.Retract(nID, reason); err != nil {
			t.Fatalf("retract %s: %v", nID, err)
		}
		f.manual.Advance(time.Second)
		if got, err := f.svc.Dispatch(context.Background(), 8); err != nil || got != wantRetracted {
			t.Fatalf("dispatch %s retractions n=%d err=%v want %d", nID, got, err, wantRetracted)
		}
	}

	runCycle("n-1", 1, "resolved-1", 2, 3)
	runCycle("n-2", 2, "resolved-2", 2, 3)

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("concurrent backfill failed: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("concurrent backfill did not finish")
	}

	snap, err := f.svc.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if snap.IndexBackfill == nil || !snap.IndexBackfill.Completed {
		t.Fatal("backfill not completed after concurrent traffic")
	}
	v3AssertIndexMirrorsReceipts(t, snap)
	for _, key := range []string{"incident/42"} {
		if got, want := v3GroupedIDs(t, snap, key), v3ExpectedKeyIDs(snap, key); !v3SameSet(got, want) {
			missing, extra := v3Diff(got, want)
			t.Fatalf("concurrent scenario query mismatch missing=%v extra=%v", missing, extra)
		}
	}
	stats, err := f.svc.IndexStats()
	if err != nil {
		t.Fatal(err)
	}
	if stats.IndexEntries != stats.Receipts || !stats.Completed {
		t.Fatalf("stats=%+v", stats)
	}
}

func v3SameSet(a, b map[string]bool) bool {
	if len(a) != len(b) {
		return false
	}
	for k := range a {
		if !b[k] {
			return false
		}
	}
	return true
}

func v3Diff(got, want map[string]bool) (missing, extra []string) {
	for id := range want {
		if !got[id] {
			missing = append(missing, id)
		}
	}
	for id := range got {
		if !want[id] {
			extra = append(extra, id)
		}
	}
	return missing, extra
}

// v3Targets is the local fixture (kept independent of the baseline test
// helpers so this file compiles even if the baseline test file is replaced).
func v3Targets() []model.Target {
	return []model.Target{
		{ID: "mail-a", Kind: model.ChannelEmail, Address: "a@example.test", Locale: "zh", Enabled: true},
		{ID: "hook-a", Kind: model.ChannelWebhook, Address: "http://127.0.0.1.invalid", Locale: "en", Enabled: true},
	}
}

// v3Notice is the local notice fixture for the interleaving scenarios.
func v3Notice() model.SourceNotice {
	return model.SourceNotice{
		ID:           "n-1",
		AggregateKey: "incident/42",
		Revision:     1,
		Audience:     "ops",
		Priority:     5,
		Locales: map[string]model.Content{
			"en": {Subject: "Disk alert", Body: "disk is full"},
			"zh": {Subject: "磁盘告警", Body: "磁盘已满"},
		},
		Media:      map[string]string{"card": "card://incident/42"},
		OccurredAt: time.Date(2026, 11, 30, 9, 59, 0, 0, time.UTC),
		State:      model.NoticeOpen,
	}
}
