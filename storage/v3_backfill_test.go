package storage_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"outletbus/fault"
	"outletbus/model"
	"outletbus/receipt"
	"outletbus/storage"
)

// v3StorReceipts builds n deterministic legacy receipts (schema v2 content)
// across three aggregates and three targets, with both delivered and retracted
// states.
func v3StorReceipts(n int) map[string]model.Receipt {
	keys := []string{"incident/42", "change/7", "alert/9"}
	targets := []string{"mail-a", "hook-a", "inbox-b"}
	base := time.Date(2026, 11, 29, 10, 0, 0, 0, time.UTC)
	out := map[string]model.Receipt{}
	for i := 0; i < n; i++ {
		key := keys[i%len(keys)]
		target := targets[i%len(targets)]
		state := model.DeliveryDelivered
		if i%5 == 4 {
			state = model.DeliveryRetracted
		}
		id := fmt.Sprintf("rcpt-v2-%04d-%s-%s", i, target, state)
		out[id] = model.Receipt{
			ID:               id,
			DeliveryID:       "del-v2-" + id,
			AggregateKey:     key,
			AggregateVersion: int64(1 + i%4),
			TargetID:         target,
			Kind:             model.ChannelEmail,
			State:            state,
			PayloadDigest:    "legacy-digest",
			Attempt:          1,
			CommittedAt:      base.Add(time.Duration(i) * 90 * time.Second),
		}
	}
	return out
}

// v3WriteV2State writes a schema_version=2 snapshot with the given receipts
// and returns the exact bytes written.
func v3WriteV2State(t *testing.T, path string, receipts map[string]model.Receipt) []byte {
	t.Helper()
	snap := model.NewSnapshot()
	snap.SchemaVersion = model.SchemaVersionV2
	snap.Receipts = receipts
	data, err := json.MarshalIndent(snap, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	data = append(data, '\n')
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	return data
}

// v3AssertIndexComplete verifies the persisted index mirrors every receipt
// exactly once with no duplicate bucket entries.
func v3AssertIndexComplete(t *testing.T, snap model.Snapshot) {
	t.Helper()
	if snap.ReceiptIndex == nil {
		t.Fatal("v3 snapshot has no receipt index")
	}
	seen := map[string]int{}
	for _, byTarget := range snap.ReceiptIndex.Aggregates {
		for _, bucket := range byTarget {
			if bucket == nil {
				continue
			}
			local := map[string]bool{}
			for _, id := range bucket.Receipts {
				if local[id] {
					t.Fatalf("duplicate index entry %s in bucket %s", id, bucket.TargetID)
				}
				local[id] = true
				seen[id]++
			}
		}
	}
	if len(seen) != len(snap.Receipts) {
		t.Fatalf("index covers %d unique receipts, map has %d", len(seen), len(snap.Receipts))
	}
	for id := range snap.Receipts {
		if seen[id] != 1 {
			t.Fatalf("receipt %s covered %d times", id, seen[id])
		}
	}
}

func v3ReadRawHeader(t *testing.T, path string) struct {
	SchemaVersion int                  `json:"schema_version"`
	IndexBackfill *model.IndexBackfill `json:"index_backfill"`
	ReceiptIndex  *model.ReceiptIndex  `json:"receipt_index"`
} {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var raw struct {
		SchemaVersion int                  `json:"schema_version"`
		IndexBackfill *model.IndexBackfill `json:"index_backfill"`
		ReceiptIndex  *model.ReceiptIndex  `json:"receipt_index"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestV3StorageBackfillWatermarkFaultResumeAndNoDuplicates(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	receipts := v3StorReceipts(33)
	original := v3WriteV2State(t, path, receipts)
	fc := fault.New()
	store, err := storage.Open(path, fc)
	if err != nil {
		t.Fatal(err)
	}

	// The exact pre-v3 bytes are preserved as the rebuildable basis.
	backup := path + ".pre-v3.bak"
	backupBytes, err := os.ReadFile(backup)
	if err != nil {
		t.Fatalf("expected legacy basis backup: %v", err)
	}
	if string(backupBytes) != string(original) {
		t.Fatal("backup does not preserve the original v2 bytes")
	}

	// v2 files remain directly readable and report their stored version.
	loaded, err := store.Load()
	if err != nil {
		t.Fatal(err)
	}
	if loaded.SchemaVersion != model.SchemaVersionV2 {
		t.Fatalf("loaded v2 file reports schema %d", loaded.SchemaVersion)
	}
	if len(loaded.Receipts) != 33 {
		t.Fatalf("receipts=%d want 33", len(loaded.Receipts))
	}

	ctx := context.Background()
	cursorAfterBatch2 := ""
	for batch := 1; batch <= 4; batch++ {
		if batch == 3 {
			// Inject a crash between sync and rename for this batch: the new
			// watermark must NOT become visible, and the temp file remains.
			before, ok, err := store.IndexBackfillStatus()
			if err != nil || !ok {
				t.Fatalf("status before fault: ok=%v err=%v", ok, err)
			}
			cursorAfterBatch2 = before.Cursor
			fc.Arm("store.after-sync-before-rename", 1)
			if _, err := store.BackfillIndexBatch(ctx, 10); err == nil {
				t.Fatal("expected injected pre-rename fault")
			}
			after, _, err := store.IndexBackfillStatus()
			if err != nil {
				t.Fatal(err)
			}
			if after.Cursor != cursorAfterBatch2 || after.Batches != before.Batches {
				t.Fatalf("failed batch advanced watermark: before=%+v after=%+v", before, after)
			}
			if _, err := os.Stat(path + ".tmp"); err != nil {
				t.Fatalf("expected recoverable temp snapshot: %v", err)
			}
			// Retry the same range: idempotent merge, durable progress.
			rep, err := store.BackfillIndexBatch(ctx, 10)
			if err != nil {
				t.Fatalf("retry after fault: %v", err)
			}
			if rep.BatchSize != 10 {
				t.Fatalf("retry batch size=%d want 10", rep.BatchSize)
			}
		} else {
			rep, err := store.BackfillIndexBatch(ctx, 10)
			if err != nil {
				t.Fatalf("batch %d: %v", batch, err)
			}
			if batch < 4 && rep.Completed {
				t.Fatalf("batch %d unexpectedly completed", batch)
			}
			if batch == 1 && rep.Indexed != 10 {
				t.Fatalf("batch1 indexed=%d want 10", rep.Indexed)
			}
		}

		// Every successful step is persisted as v3 with matching watermark.
		raw := v3ReadRawHeader(t, path)
		if raw.SchemaVersion != model.SchemaVersionV3 {
			t.Fatalf("on-disk schema=%d want 3", raw.SchemaVersion)
		}
		if raw.IndexBackfill == nil || raw.ReceiptIndex == nil {
			t.Fatal("v3 file missing index or backfill marker")
		}
		snap, err := store.Load()
		if err != nil {
			t.Fatal(err)
		}
		if snap.IndexBackfill.Cursor == "" && !snap.IndexBackfill.Completed {
			t.Fatal("watermark cursor missing")
		}
	}

	status, ok, err := store.IndexBackfillStatus()
	if err != nil || !ok {
		t.Fatalf("final status ok=%v err=%v", ok, err)
	}
	if !status.Completed {
		t.Fatal("completion marker not durable")
	}
	stats, err := store.IndexStats()
	if err != nil {
		t.Fatal(err)
	}
	if stats.Receipts != 33 || stats.IndexEntries != 33 || !stats.Completed {
		t.Fatalf("stats=%+v", stats)
	}
	snap, _ := store.Load()
	v3AssertIndexComplete(t, snap)

	// The index-backed query path returns the same facts as a scan.
	groups := receipt.GroupByTarget(snap, "incident/42")
	if len(groups) == 0 {
		t.Fatal("indexed GroupByTarget returned no groups")
	}
	scanCount := 0
	for _, r := range snap.Receipts {
		if r.AggregateKey == "incident/42" && (r.State == model.DeliveryDelivered || r.State == model.DeliveryRetracted) {
			scanCount++
		}
	}
	groupCount := 0
	for _, g := range groups {
		groupCount += len(g.Delivered) + len(g.Retracted)
	}
	if groupCount != scanCount {
		t.Fatalf("index groups cover %d receipts, scan has %d", groupCount, scanCount)
	}

	// Re-running the full backfill and individual batches never grows entries.
	rep, err := store.BackfillIndex(ctx, 5)
	if err != nil || !rep.Completed {
		t.Fatalf("rerun BackfillIndex rep=%+v err=%v", rep, err)
	}
	step, err := store.BackfillIndexBatch(ctx, 5)
	if err != nil || !step.Completed || step.Indexed != 33 {
		t.Fatalf("rerun batch step=%+v err=%v", step, err)
	}
	snap, _ = store.Load()
	v3AssertIndexComplete(t, snap)

	// Reopen the store (process restart) on the same file: marker and index
	// survive and no backfill work is duplicated.
	store2, err := storage.Open(path, fault.New())
	if err != nil {
		t.Fatal(err)
	}
	st2, ok, err := store2.IndexBackfillStatus()
	if err != nil || !ok || !st2.Completed {
		t.Fatalf("restart status=%+v ok=%v err=%v", st2, ok, err)
	}
	snap2, err := store2.Load()
	if err != nil {
		t.Fatal(err)
	}
	v3AssertIndexComplete(t, snap2)
}

func TestV3StorageAfterRenameFaultCommitsWatermarkAndResumes(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	v3WriteV2State(t, path, v3StorReceipts(12))
	fc := fault.New()
	store, err := storage.Open(path, fc)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	// Fault fires AFTER rename + directory sync: the batch is committed even
	// though the call returns an error.
	fc.Arm("store.after-rename", 1)
	rep, err := store.BackfillIndexBatch(ctx, 5)
	if err == nil {
		t.Fatal("expected after-rename fault error")
	}
	if rep.Cursor == "" || rep.BatchSize != 5 {
		t.Fatalf("unexpected report %+v", rep)
	}
	status, _, err := store.IndexBackfillStatus()
	if err != nil {
		t.Fatal(err)
	}
	if status.Cursor != rep.Cursor || status.Batches != 1 {
		t.Fatalf("after-rename watermark not durable: status=%+v reportCursor=%s", status, rep.Cursor)
	}
	snap, _ := store.Load()
	if snap.ReceiptIndex.Len() != 5 {
		t.Fatalf("committed index entries=%d want 5", snap.ReceiptIndex.Len())
	}

	// Resume from the durable cursor with a different batch size.
	report, err := store.BackfillIndex(ctx, 4)
	if err != nil {
		t.Fatalf("resume backfill: %v", err)
	}
	if !report.Completed || report.Indexed != 12 {
		t.Fatalf("resume report=%+v", report)
	}
	snap, _ = store.Load()
	v3AssertIndexComplete(t, snap)

	// A reopened handle continues from the completion marker.
	store2, err := storage.Open(path, fault.New())
	if err != nil {
		t.Fatal(err)
	}
	stats, err := store2.IndexStats()
	if err != nil || !stats.Completed || stats.IndexEntries != 12 {
		t.Fatalf("reopened stats=%+v err=%v", stats, err)
	}
}

func TestV3StorageLegacyV2WriteBackUpgradesWithoutLosingBasis(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	receipts := v3StorReceipts(8)
	original := v3WriteV2State(t, path, receipts)
	store, err := storage.Open(path, fault.New())
	if err != nil {
		t.Fatal(err)
	}

	// A normal state write-back (target configuration) on the opened v2 file
	// must persist the mutation and upgrade atomically to v3 while retaining
	// every receipt and the original backup bytes.
	if err := store.Update(func(s *model.Snapshot) error {
		s.Targets["ops"] = []model.Target{{ID: "mail-a", Kind: model.ChannelEmail, Address: "a@example.test", Enabled: true}}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	snap, err := store.Load()
	if err != nil {
		t.Fatal(err)
	}
	if snap.SchemaVersion != model.SchemaVersionV3 {
		t.Fatalf("write-back schema=%d want 3", snap.SchemaVersion)
	}
	if len(snap.Receipts) != 8 {
		t.Fatalf("receipts lost during upgrade: %d", len(snap.Receipts))
	}
	if len(snap.Targets["ops"]) != 1 || snap.Targets["ops"][0].ID != "mail-a" {
		t.Fatalf("target mutation lost: %#v", snap.Targets["ops"])
	}
	if snap.IndexBackfill == nil || snap.IndexBackfill.Completed {
		t.Fatal("expected pending backfill marker after legacy write-back")
	}
	backup, err := os.ReadFile(path + ".pre-v3.bak")
	if err != nil {
		t.Fatal(err)
	}
	if string(backup) != string(original) {
		t.Fatal("legacy basis backup changed")
	}

	// Completing the backfill now indexes the retained basis.
	rep, err := store.BackfillIndex(context.Background(), 3)
	if err != nil || !rep.Completed || rep.Indexed != 8 {
		t.Fatalf("backfill rep=%+v err=%v", rep, err)
	}
	snap, _ = store.Load()
	v3AssertIndexComplete(t, snap)
}

func TestV3StorageFullLoopFaultLeavesWatermarkAndResumes(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	v3WriteV2State(t, path, v3StorReceipts(20))
	fc := fault.New()
	store, err := storage.Open(path, fc)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	// Interrupt the full watermark loop at a pre-rename save point on its
	// first batch: the v2 file (and its absent marker) must remain durable.
	fc.Arm("store.after-sync-before-rename", 1)
	if _, err := store.BackfillIndex(ctx, 4); err == nil {
		t.Fatal("expected injected fault to interrupt full backfill loop")
	}
	st, ok, err := store.IndexBackfillStatus()
	if err != nil {
		t.Fatal(err)
	}
	if ok {
		t.Fatalf("pre-rename interruption must not persist a watermark: %+v", st)
	}

	// The fault hit is consumed; a fresh full run resumes from the unchanged
	// v2 basis and converges with no duplicate entries.
	rep, err := store.BackfillIndex(ctx, 4)
	if err != nil {
		t.Fatalf("resume full backfill: %v", err)
	}
	if !rep.Completed || rep.Indexed != 20 {
		t.Fatalf("resume report=%+v", rep)
	}
	snap, _ := store.Load()
	v3AssertIndexComplete(t, snap)
}

func TestV3StorageReadsRepresentativeV1SampleFromExamples(t *testing.T) {
	rawPath := filepath.Join("..", "examples", "v1-state.json")
	raw, err := os.ReadFile(rawPath)
	if err != nil {
		t.Skipf("example sample not available: %v", err)
	}
	path := filepath.Join(t.TempDir(), "state.json")
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	store, err := storage.Open(path, fault.New())
	if err != nil {
		t.Fatal(err)
	}
	snap, err := store.Load()
	if err != nil {
		t.Fatal(err)
	}
	if snap.SchemaVersion != model.SchemaVersionV2 {
		t.Fatalf("v1 sample migrated schema=%d want in-memory v2", snap.SchemaVersion)
	}
	d, ok := snap.Deliveries["legacy-delivery"]
	if !ok || d.State != model.DeliveryDelivered {
		t.Fatalf("v1 sent->delivered migration failed: %#v", d)
	}
}
