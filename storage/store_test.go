package storage_test

import (
	"os"
	"path/filepath"
	"testing"

	"outletbus/fault"
	"outletbus/model"
	"outletbus/storage"
)

func TestAtomicSaveLeavesOldSnapshotOnPreRenameFailure(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	fc := fault.New()
	store, err := storage.Open(path, fc)
	if err != nil {
		t.Fatal(err)
	}
	fc.Arm("store.after-sync-before-rename", 1)
	s := model.NewSnapshot()
	s.Sequence = 99
	if err := store.Save(s); err == nil {
		t.Fatal("expected injected fault")
	}
	got, err := store.Load()
	if err != nil {
		t.Fatal(err)
	}
	if got.Sequence == 99 {
		t.Fatal("uncommitted snapshot became visible")
	}
	if _, err := os.Stat(path + ".tmp"); err != nil {
		t.Fatal("expected recoverable temp snapshot")
	}
}

func TestReadsRepresentativeV1Sample(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	raw := `{"schema_version":1,"sequence":1,"notices":{},"aggregates":{},"deliveries":{"d":{"id":"d","state":"sent","target":{},"payload":{}}},"receipts":{},"targets":{},"history":[]}`
	if err := os.WriteFile(path, []byte(raw), 0o644); err != nil {
		t.Fatal(err)
	}
	store, err := storage.Open(path, fault.New())
	if err != nil {
		t.Fatal(err)
	}
	s, err := store.Load()
	if err != nil {
		t.Fatal(err)
	}
	if s.SchemaVersion != 2 || s.Deliveries["d"].State != model.DeliveryDelivered {
		t.Fatalf("migration failed: %#v", s.Deliveries["d"])
	}
}
