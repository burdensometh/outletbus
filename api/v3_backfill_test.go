package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"outletbus/api"
	"outletbus/channel"
	"outletbus/clock"
	"outletbus/fault"
	"outletbus/model"
	"outletbus/service"
	"outletbus/storage"
)

func TestV3HTTPBackfillEndpoints(t *testing.T) {
	root := t.TempDir()
	db := filepath.Join(root, "state.json")
	receipts := map[string]model.Receipt{}
	for i := 0; i < 6; i++ {
		id := "rcpt-http-" + string(rune('a'+i))
		state := model.DeliveryDelivered
		if i == 5 {
			state = model.DeliveryRetracted
		}
		receipts[id] = model.Receipt{
			ID: id, DeliveryID: "del-" + id, AggregateKey: "k", TargetID: "t1",
			Kind: model.ChannelEmail, State: state, CommittedAt: clock.Real{}.Now(),
		}
	}
	snap := model.NewSnapshot()
	snap.SchemaVersion = model.SchemaVersionV2
	snap.Receipts = receipts
	data, err := json.Marshal(snap)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(db, data, 0o644); err != nil {
		t.Fatal(err)
	}

	store, err := storage.Open(db, fault.New())
	if err != nil {
		t.Fatal(err)
	}
	svc := service.New(store, channel.NewRegistry(), clock.Real{})
	srv := api.Server{Service: svc}
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// POST /v1/backfill with a small batch runs the watermark to completion.
	resp, err := http.Post(ts.URL+"/v1/backfill", "application/json", bytes.NewReader([]byte(`{"batch":2}`)))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("backfill status=%d", resp.StatusCode)
	}
	var report map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&report); err != nil {
		t.Fatal(err)
	}
	if report["completed"] != true {
		t.Fatalf("backfill report not completed: %#v", report)
	}
	if report["receipts"] != float64(6) || report["indexed_entries"] != float64(6) {
		t.Fatalf("unexpected report counts: %#v", report)
	}

	// GET /v1/backfill exposes the persistent marker and coverage stats.
	resp2, err := http.Get(ts.URL + "/v1/backfill")
	if err != nil {
		t.Fatal(err)
	}
	defer resp2.Body.Close()
	var status map[string]any
	if err := json.NewDecoder(resp2.Body).Decode(&status); err != nil {
		t.Fatal(err)
	}
	if status["marker_present"] != true {
		t.Fatalf("marker not present: %#v", status)
	}
	index, _ := status["index"].(map[string]any)
	if index["completed"] != true || index["index_entries"] != float64(6) {
		t.Fatalf("index stats wrong: %#v", index)
	}

	// /v1/state now serves the v3 snapshot carrying the target index.
	resp3, err := http.Get(ts.URL + "/v1/state")
	if err != nil {
		t.Fatal(err)
	}
	defer resp3.Body.Close()
	var state map[string]any
	if err := json.NewDecoder(resp3.Body).Decode(&state); err != nil {
		t.Fatal(err)
	}
	if state["schema_version"] != float64(3) {
		t.Fatalf("state schema_version=%v want 3", state["schema_version"])
	}
	if state["receipt_index"] == nil {
		t.Fatal("v3 state missing receipt_index")
	}

	// Empty body is accepted (default batch size) and is idempotent.
	req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, ts.URL+"/v1/backfill", nil)
	resp4, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp4.Body.Close()
	if resp4.StatusCode != http.StatusOK {
		t.Fatalf("empty-body backfill status=%d", resp4.StatusCode)
	}
}
