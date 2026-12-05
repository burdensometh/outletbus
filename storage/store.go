package storage

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"outletbus/fault"
	"outletbus/model"
)

type Store struct {
	mu     sync.Mutex
	path   string
	faults *fault.Controller
}

func Open(path string, faults *fault.Controller) (*Store, error) {
	if faults == nil {
		faults = fault.New()
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	s := &Store{path: path, faults: faults}
	if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
		if err := s.Save(model.NewSnapshot()); err != nil {
			return nil, err
		}
	} else if err != nil {
		return nil, err
	} else {
		// Preserve the exact pre-v3 bytes as the file-level rebuildable
		// basis before any upgrade rewrite. The copy is never overwritten
		// and is retained regardless of backfill completion.
		if err := preserveLegacyBasis(path); err != nil {
			return nil, err
		}
	}
	_, err := s.Load()
	return s, err
}

// preserveLegacyBasis copies a v1/v2 state file to path+".pre-v3.bak" when
// no backup exists yet. It is best-effort with respect to decoding: a file
// that is not JSON is left for Load to report the real error.
func preserveLegacyBasis(path string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var head struct {
		SchemaVersion int `json:"schema_version"`
	}
	if err := json.Unmarshal(data, &head); err != nil {
		return nil
	}
	if head.SchemaVersion >= model.SchemaVersionV3 {
		return nil
	}
	backup := path + ".pre-v3.bak"
	if _, err := os.Stat(backup); err == nil {
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	tmp := backup + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return err
	}
	if err := os.Rename(tmp, backup); err != nil {
		return err
	}
	return nil
}

func (s *Store) Load() (model.Snapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.loadLocked()
}

func (s *Store) loadLocked() (model.Snapshot, error) {
	f, err := os.Open(s.path)
	if err != nil {
		return model.Snapshot{}, err
	}
	defer f.Close()
	data, err := io.ReadAll(f)
	if err != nil {
		return model.Snapshot{}, err
	}
	var snapshot model.Snapshot
	if err := json.Unmarshal(data, &snapshot); err != nil {
		return model.Snapshot{}, fmt.Errorf("decode snapshot: %w", err)
	}
	if snapshot.SchemaVersion == model.SchemaVersionV1 {
		migrateV1(&snapshot)
	}
	switch snapshot.SchemaVersion {
	case model.SchemaVersionV2, model.SchemaVersionV3:
	default:
		return model.Snapshot{}, fmt.Errorf("unsupported schema version %d", snapshot.SchemaVersion)
	}
	normalize(&snapshot)
	return snapshot, nil
}

func (s *Store) Save(snapshot model.Snapshot) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.saveLocked(snapshot)
}

func (s *Store) saveLocked(snapshot model.Snapshot) error {
	normalize(&snapshot)
	prepareV3(&snapshot)
	data, err := json.MarshalIndent(snapshot, "", "  ")
	if err != nil {
		return err
	}
	tmp := s.path + ".tmp"
	if err := os.WriteFile(tmp, append(data, '\n'), 0o644); err != nil {
		return err
	}
	if err := s.faults.Check("store.after-write-before-sync"); err != nil {
		return err
	}
	f, err := os.OpenFile(tmp, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := s.faults.Check("store.after-sync-before-rename"); err != nil {
		return err
	}
	if err := os.Rename(tmp, s.path); err != nil {
		return err
	}
	d, err := os.Open(filepath.Dir(s.path))
	if err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
	return s.faults.Check("store.after-rename")
}

func (s *Store) Update(fn func(*model.Snapshot) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	snapshot, err := s.loadLocked()
	if err != nil {
		return err
	}
	if err := fn(&snapshot); err != nil {
		return err
	}
	return s.saveLocked(snapshot)
}

func normalize(s *model.Snapshot) {
	if s.Notices == nil {
		s.Notices = map[string]model.SourceNotice{}
	}
	if s.Aggregates == nil {
		s.Aggregates = map[string]model.Aggregate{}
	}
	if s.Deliveries == nil {
		s.Deliveries = map[string]model.Delivery{}
	}
	if s.Receipts == nil {
		s.Receipts = map[string]model.Receipt{}
	}
	if s.Targets == nil {
		s.Targets = map[string][]model.Target{}
	}
	if s.History == nil {
		s.History = []model.HistoryEvent{}
	}
}

// prepareV3 puts a snapshot about to be persisted into the canonical v3 shape.
// The target index is additive derived state; the authoritative Receipts map
// (the rebuildable basis) is always retained. A snapshot decoded from a v1/v2
// file that still contains receipts but has no backfill watermark gets a
// pending watermark marker: query paths keep scanning until the persistent
// completion marker is written by the backfill.
func prepareV3(s *model.Snapshot) {
	if s.ReceiptIndex == nil {
		s.ReceiptIndex = model.NewReceiptIndex()
	}
	if s.SchemaVersion < model.SchemaVersionV3 {
		source := s.SchemaVersion
		s.SchemaVersion = model.SchemaVersionV3
		if s.IndexBackfill == nil && len(s.Receipts) > 0 {
			s.IndexBackfill = &model.IndexBackfill{
				StartedAt:    time.Now().UTC(),
				SourceSchema: source,
			}
		}
	}
}

func migrateV1(s *model.Snapshot) {
	s.SchemaVersion = 2
	for id, delivery := range s.Deliveries {
		if delivery.State == "sent" {
			delivery.State = model.DeliveryDelivered
			s.Deliveries[id] = delivery
		}
	}
}
