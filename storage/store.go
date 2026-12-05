package storage

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"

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
	}
	_, err := s.Load()
	return s, err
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
	if snapshot.SchemaVersion == 1 {
		migrateV1(&snapshot)
	}
	if snapshot.SchemaVersion != 2 {
		return model.Snapshot{}, fmt.Errorf("unsupported schema version %d", snapshot.SchemaVersion)
	}
	normalize(&snapshot)
	seedTargetVersions(&snapshot)
	return snapshot, nil
}

func (s *Store) Save(snapshot model.Snapshot) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.saveLocked(snapshot)
}

func (s *Store) saveLocked(snapshot model.Snapshot) error {
	normalize(&snapshot)
	seedTargetVersions(&snapshot)
	snapshot.SchemaVersion = 2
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
	if s.TargetVersions == nil {
		s.TargetVersions = map[string]model.TargetVersion{}
	}
	if s.Publishes == nil {
		s.Publishes = map[string]model.PublishRecord{}
	}
	if s.History == nil {
		s.History = []model.HistoryEvent{}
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

// seedTargetVersions gives any audience that only has legacy Targets a bound
// version 1, so a pre-versioning snapshot stays publishable and every publish
// still reads one coherent target set.
func seedTargetVersions(s *model.Snapshot) {
	for audience, targets := range s.Targets {
		if _, ok := s.TargetVersions[audience]; ok {
			continue
		}
		s.TargetVersions[audience] = model.TargetVersion{Audience: audience, Version: 1, Targets: append([]model.Target(nil), targets...)}
	}
	for audience, version := range s.TargetVersions {
		s.Targets[audience] = append([]model.Target(nil), version.Targets...)
	}
}
