package receipt

import (
	"context"
	"sort"
	"time"

	"outletbus/model"
)

// DefaultBatchSize is the number of historical receipt IDs advanced per
// watermark batch when the caller does not specify a batch size.
const DefaultBatchSize = 256

// BatchReport describes one persisted watermark step.
type BatchReport struct {
	// BatchSize is the number of receipt IDs covered by the cursor step.
	BatchSize int `json:"batch_size"`
	// Added is the number of index entries newly inserted in this step
	// (including the idempotent verification pass).
	Added int `json:"added"`
	// Cursor is the durable watermark after the step.
	Cursor string `json:"cursor"`
	// Completed reports whether the completion marker was set by this step.
	Completed bool `json:"completed"`
	// Indexed is the total number of index entries in the snapshot.
	Indexed int `json:"indexed_entries"`
	// Receipts is the total number of authoritative receipts in the snapshot.
	Receipts int `json:"receipts"`
}

// Report is the aggregate result of a full online backfill run.
type Report struct {
	Batches   int           `json:"batches"`
	Scanned   int           `json:"scanned"`
	Added     int           `json:"added"`
	Completed bool          `json:"completed"`
	Cursor    string        `json:"cursor"`
	Indexed   int           `json:"indexed_entries"`
	Receipts  int           `json:"receipts"`
	Steps     []BatchReport `json:"steps,omitempty"`
}

// SnapshotUpdater is the persistence transaction boundary implemented by
// *storage.Store. The backfill engine only mutates the snapshot passed to
// Update; the store loads the latest committed state and atomically persists
// the returned snapshot, so each watermark step is a durable transaction.
type SnapshotUpdater interface {
	Update(func(*model.Snapshot) error) error
}

// EnsureIndex initializes the v3 target index on s when absent.
func EnsureIndex(s *model.Snapshot) *model.ReceiptIndex {
	if s.ReceiptIndex == nil {
		s.ReceiptIndex = model.NewReceiptIndex()
	}
	return s.ReceiptIndex
}

// IndexReceipt merges one committed receipt into the target index. It is the
// incremental write path used by Ledger.Commit, so receipts delivered or
// retracted while a backfill is in flight enter the correct
// (aggregate, target) bucket in the same atomic snapshot as the receipt.
// It returns true when a new index entry was created.
func IndexReceipt(s *model.Snapshot, r model.Receipt) bool {
	return EnsureIndex(s).Add(r)
}

// IndexReady reports whether aggregate/target queries may be served entirely
// from the persisted target index. A missing index, an unfinished backfill
// watermark, or an index whose entry count does not cover the authoritative
// receipt set (for example a snapshot assembled outside the commit/backfill
// paths) means the index can be partial; callers must then use the
// authoritative full scan so neither the delivered nor the retracted side
// and neither old nor concurrent receipts can be missed.
func IndexReady(s model.Snapshot) bool {
	if s.ReceiptIndex == nil {
		return false
	}
	if s.IndexBackfill != nil && !s.IndexBackfill.Completed {
		return false
	}
	// Index entries are de-duplicated and each receipt belongs to exactly
	// one (aggregate, target) bucket, so equal coverage is the cheap
	// completeness invariant.
	if s.ReceiptIndex.Len() < len(s.Receipts) {
		return false
	}
	return true
}

// RebuildIndex reconstructs the target index wholesale from
// Snapshot.Receipts. The receipt map is the rebuildable basis and is never
// modified or discarded. Rebuild is idempotent and returns the index entry
// count.
func RebuildIndex(s *model.Snapshot) int {
	idx := model.NewReceiptIndex()
	for _, r := range s.Receipts {
		idx.Add(r)
	}
	s.ReceiptIndex = idx
	return idx.Len()
}

// ReceiptsForAggregate returns every receipt belonging to key, resolved via
// the target index when it is complete and via an authoritative scan
// otherwise. The returned slice is not sorted; callers apply their own
// ordering/selection.
func ReceiptsForAggregate(s model.Snapshot, key string) []model.Receipt {
	if IndexReady(s) {
		return indexedReceipts(s, key)
	}
	return ScanReceipts(s, key)
}

// ScanReceipts returns all receipts for key by scanning the authoritative
// receipt map. It is the correctness fallback used during backfill and for
// snapshots that never carried a v3 index.
func ScanReceipts(s model.Snapshot, key string) []model.Receipt {
	out := make([]model.Receipt, 0)
	for _, r := range s.Receipts {
		if r.AggregateKey == key {
			out = append(out, r)
		}
	}
	return out
}

// indexedReceipts resolves the receipt IDs in the complete target index back
// to receipt values. IDs that no longer have a backing receipt are skipped;
// receipts are never deleted by this store.
func indexedReceipts(s model.Snapshot, key string) []model.Receipt {
	ids := s.ReceiptIndex.ReceiptIDs(key, "")
	out := make([]model.Receipt, 0, len(ids))
	for _, id := range ids {
		if r, ok := s.Receipts[id]; ok {
			out = append(out, r)
		}
	}
	return out
}

func sortedReceiptIDs(receipts map[string]model.Receipt) []string {
	ids := make([]string, 0, len(receipts))
	for id := range receipts {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

// BackfillBatch advances the persistent watermark by one batch of at most
// batchSize receipt IDs in deterministic sorted-ID order and merges them into
// the target index. The cursor resumes after the last fully processed ID;
// because index insertion is keyed by receipt ID, replaying an already
// committed range (after a crash between the last durable commit and the
// caller observing it) never creates duplicate entries.
//
// When the cursor reaches the end of the current receipt id space the step
// runs an idempotent verification pass over every receipt — covering receipts
// whose IDs sort below the cursor (for example retraction receipts committed
// concurrently) and any other drift — and then sets the completion marker.
// The caller persists s atomically; the watermark, index batch and marker
// therefore commit as one transaction.
func BackfillBatch(s *model.Snapshot, batchSize int, now time.Time) BatchReport {
	if batchSize <= 0 {
		batchSize = DefaultBatchSize
	}
	now = now.UTC()
	idx := EnsureIndex(s)
	bf := s.IndexBackfill
	if bf == nil {
		bf = &model.IndexBackfill{StartedAt: now, SourceSchema: s.SchemaVersion}
		s.IndexBackfill = bf
	}
	report := BatchReport{Receipts: len(s.Receipts)}

	if bf.Completed {
		report.Completed = true
		report.Cursor = bf.Cursor
		report.Indexed = idx.Len()
		return report
	}

	ids := sortedReceiptIDs(s.Receipts)
	start := cursorStart(ids, bf.Cursor)
	end := start + batchSize
	if end > len(ids) {
		end = len(ids)
	}
	batch := ids[start:end]

	added := 0
	for _, id := range batch {
		if idx.Add(s.Receipts[id]) {
			added++
		}
	}
	if len(batch) > 0 {
		bf.Cursor = batch[len(batch)-1]
	}
	bf.Batches++
	bf.LastBatch = len(batch)
	bf.UpdatedAt = now

	report.BatchSize = len(batch)
	report.Cursor = bf.Cursor

	if end >= len(ids) {
		// Final verification reconcile: make the index a complete mirror of
		// the authoritative receipt map before the completion marker is set.
		for _, id := range ids {
			if idx.Add(s.Receipts[id]) {
				added++
			}
		}
		bf.Completed = true
		bf.CompletedAt = now
		if len(ids) == 0 {
			bf.Cursor = ""
		} else {
			bf.Cursor = ids[len(ids)-1]
		}
		report.Completed = true
	}

	report.Added = added
	report.Indexed = idx.Len()
	return report
}

// cursorStart returns the first sorted index strictly after the durable
// cursor. A cursor that disappeared from the receipt set (never expected,
// since receipts are retained) resolves to the insertion position so progress
// still converges.
func cursorStart(ids []string, cursor string) int {
	if cursor == "" {
		return 0
	}
	pos := sort.SearchStrings(ids, cursor)
	if pos < len(ids) && ids[pos] == cursor {
		return pos + 1
	}
	return pos
}

// BackfillAll runs watermark batches until the completion marker is durable
// or ctx is canceled. Each batch executes as its own store transaction via
// tx.Update, so interruption (process exit, injected save fault, canceled
// context) leaves the last committed watermark on disk; the next run resumes
// from it and replayed ranges remain idempotent.
func BackfillAll(ctx context.Context, tx SnapshotUpdater, batchSize int) (Report, error) {
	if batchSize <= 0 {
		batchSize = DefaultBatchSize
	}
	total := Report{}
	for {
		if err := ctx.Err(); err != nil {
			return total, err
		}
		var step BatchReport
		err := tx.Update(func(s *model.Snapshot) error {
			step = BackfillBatch(s, batchSize, time.Now().UTC())
			if s.SchemaVersion < model.SchemaVersionV3 {
				s.SchemaVersion = model.SchemaVersionV3
			}
			return nil
		})
		if err != nil {
			return total, err
		}
		total.Batches++
		total.Scanned += step.BatchSize
		total.Added += step.Added
		total.Cursor = step.Cursor
		total.Completed = step.Completed
		total.Indexed = step.Indexed
		total.Receipts = step.Receipts
		total.Steps = append(total.Steps, step)
		if step.Completed {
			return total, nil
		}
	}
}
