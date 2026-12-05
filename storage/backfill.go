package storage

import (
	"context"
	"time"

	"outletbus/model"
	"outletbus/receipt"
)

// BackfillIndexBatch runs exactly one watermark batch against the durable
// state. The batch (cursor advance + index merges, and the completion marker
// on the final batch) is committed through Store.Update as a single atomic
// snapshot. It is the building block for stepwise/interruptible backfill and
// for tests that interleave new deliveries and retractions between batches.
//
// An injected save fault (the store's after-write/after-sync/after-rename
// points) behaves like a crash: a pre-rename failure leaves the previous
// watermark on disk and the uncommitted temp file behind; an after-rename
// failure has already durable-committed the batch. In both cases retrying the
// batch is safe because index insertion is idempotent.
func (s *Store) BackfillIndexBatch(ctx context.Context, batchSize int) (receipt.BatchReport, error) {
	if err := ctx.Err(); err != nil {
		return receipt.BatchReport{}, err
	}
	var report receipt.BatchReport
	err := s.Update(func(snapshot *model.Snapshot) error {
		report = receipt.BackfillBatch(snapshot, batchSize, time.Now().UTC())
		// Boundary fault points for author-side interleaving control; armed
		// only by tests/operators, inert otherwise. A failure here aborts the
		// transaction before the atomic save, so the old watermark stays.
		if err := s.faults.Check("store.backfill.before-commit"); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return report, err
	}
	// The batch is durable at this point; an injected fault here simulates a
	// crash immediately after commit. The caller resumes from the persisted
	// watermark and replay is idempotent.
	if err := s.faults.Check("store.backfill.after-batch"); err != nil {
		return report, err
	}
	return report, nil
}

// BackfillIndex runs watermark batches until the v3 target index is complete
// or ctx is canceled. Each batch is an independent durable transaction, so
// interrupting the run and calling BackfillIndex again (or restarting the
// process) resumes from the persistent cursor without duplicating entries.
func (s *Store) BackfillIndex(ctx context.Context, batchSize int) (receipt.Report, error) {
	if batchSize <= 0 {
		batchSize = receipt.DefaultBatchSize
	}
	return receipt.BackfillAll(ctx, s, batchSize)
}

// Backfill is the concise entry point for the online v2 -> v3 target-index
// backfill. An optional first argument overrides the watermark batch size.
func (s *Store) Backfill(ctx context.Context, batchSize ...int) (receipt.Report, error) {
	n := 0
	if len(batchSize) > 0 {
		n = batchSize[0]
	}
	return s.BackfillIndex(ctx, n)
}

// RebuildReceiptIndex discards the derived index and rebuilds it wholesale
// from the authoritative receipt map in one atomic transaction. It is an
// operator recovery path; the normal online backfill is watermark-driven.
func (s *Store) RebuildReceiptIndex(ctx context.Context) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	entries := 0
	err := s.Update(func(snapshot *model.Snapshot) error {
		entries = receipt.RebuildIndex(snapshot)
		if snapshot.IndexBackfill == nil {
			snapshot.IndexBackfill = &model.IndexBackfill{Completed: true, CompletedAt: time.Now().UTC()}
		} else {
			snapshot.IndexBackfill.Completed = true
			snapshot.IndexBackfill.CompletedAt = time.Now().UTC()
		}
		if snapshot.SchemaVersion < model.SchemaVersionV3 {
			snapshot.SchemaVersion = model.SchemaVersionV3
		}
		return nil
	})
	return entries, err
}

// IndexBackfillStatus returns the persisted watermark and whether a backfill
// marker exists at all.
func (s *Store) IndexBackfillStatus() (model.IndexBackfill, bool, error) {
	snapshot, err := s.Load()
	if err != nil {
		return model.IndexBackfill{}, false, err
	}
	if snapshot.IndexBackfill == nil {
		return model.IndexBackfill{}, false, nil
	}
	return *snapshot.IndexBackfill, true, nil
}

// IndexSnapshotStats reports index coverage against the authoritative receipt
// count for diagnostics and the HTTP status endpoint.
type IndexStats struct {
	SchemaVersion  int  `json:"schema_version"`
	Receipts       int  `json:"receipts"`
	IndexEntries   int  `json:"index_entries"`
	Aggregates     int  `json:"aggregates"`
	BackfillMarker bool `json:"backfill_marker"`
	Completed      bool `json:"completed"`
}

func (s *Store) IndexStats() (IndexStats, error) {
	snapshot, err := s.Load()
	if err != nil {
		return IndexStats{}, err
	}
	stats := IndexStats{SchemaVersion: snapshot.SchemaVersion, Receipts: len(snapshot.Receipts), BackfillMarker: snapshot.IndexBackfill != nil}
	if snapshot.IndexBackfill != nil {
		stats.Completed = snapshot.IndexBackfill.Completed
	}
	if snapshot.ReceiptIndex != nil {
		stats.IndexEntries = snapshot.ReceiptIndex.Len()
		stats.Aggregates = len(snapshot.ReceiptIndex.Aggregates)
	}
	return stats, nil
}
