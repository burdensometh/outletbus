package service_test

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"outletbus/channel"
	"outletbus/clock"
	"outletbus/fault"
	"outletbus/model"
	"outletbus/service"
	"outletbus/storage"
)

type fixture struct {
	svc    *service.Service
	manual *clock.Manual
	sink   *channel.FileSink
	db     string
}

func setup(t *testing.T) fixture {
	t.Helper()
	root := t.TempDir()
	db := filepath.Join(root, "state.json")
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
	return fixture{service.New(store, channels, manual), manual, sink, db}
}
func targets() []model.Target {
	return []model.Target{{ID: "mail-a", Kind: model.ChannelEmail, Address: "a@example.test", Locale: "zh", Enabled: true}, {ID: "hook-a", Kind: model.ChannelWebhook, Address: "http://127.0.0.1.invalid", Locale: "en", Enabled: true}}
}
func notice() model.SourceNotice {
	return model.SourceNotice{ID: "n-1", AggregateKey: "incident/42", Revision: 1, Audience: "ops", Priority: 5, Locales: map[string]model.Content{"en": {Subject: "Disk alert", Body: "disk is full"}, "zh": {Subject: "磁盘告警", Body: "磁盘已满"}}, Media: map[string]string{"card": "card://incident/42"}, OccurredAt: time.Date(2026, 11, 30, 9, 59, 0, 0, time.UTC), State: model.NoticeOpen}
}

func TestIndependentChannelReceiptsAndRetry(t *testing.T) {
	f := setup(t)
	if err := f.svc.ConfigureTargets("ops", targets()); err != nil {
		t.Fatal(err)
	}
	f.sink.Fail("hook-a", 1)
	if _, err := f.svc.Publish(notice()); err != nil {
		t.Fatal(err)
	}
	if n, err := f.svc.Dispatch(context.Background(), 8); err != nil || n != 1 {
		t.Fatalf("first dispatch n=%d err=%v", n, err)
	}
	snap, _ := f.svc.Snapshot()
	if snap.Deliveries["send-incident/42-v1-mail-a"].State != model.DeliveryDelivered {
		t.Fatal("email was not delivered")
	}
	if snap.Deliveries["send-incident/42-v1-hook-a"].State != model.DeliveryRetry {
		t.Fatal("webhook did not retain independent retry")
	}
	f.manual.Advance(2 * time.Second)
	if n, err := f.svc.Dispatch(context.Background(), 8); err != nil || n != 1 {
		t.Fatalf("retry n=%d err=%v", n, err)
	}
}

func TestRetractionCancelsPendingAndRetractsDelivered(t *testing.T) {
	f := setup(t)
	if err := f.svc.ConfigureTargets("ops", targets()); err != nil {
		t.Fatal(err)
	}
	f.sink.Fail("hook-a", 2)
	if _, err := f.svc.Publish(notice()); err != nil {
		t.Fatal(err)
	}
	_, _ = f.svc.Dispatch(context.Background(), 8)
	if _, err := f.svc.Retract("n-1", "resolved"); err != nil {
		t.Fatal(err)
	}
	f.manual.Advance(2 * time.Second)
	if _, err := f.svc.Dispatch(context.Background(), 8); err != nil {
		t.Fatal(err)
	}
	snap, _ := f.svc.Snapshot()
	if snap.Deliveries["send-incident/42-v1-hook-a"].State != model.DeliveryCancelled {
		t.Fatalf("pending delivery not cancelled: %s", snap.Deliveries["send-incident/42-v1-hook-a"].State)
	}
	found := false
	for _, r := range snap.Receipts {
		if r.State == model.DeliveryRetracted && r.TargetID == "mail-a" {
			found = true
			if r.RetractsReceipt == "" {
				t.Fatal("retraction lacks original receipt relation")
			}
		}
	}
	if !found {
		t.Fatal("delivered target did not receive retraction")
	}
}

func TestRestartReconcilesExpiredLeaseWithoutDuplicate(t *testing.T) {
	f := setup(t)
	if err := f.svc.ConfigureTargets("ops", targets()[:1]); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.Publish(notice()); err != nil {
		t.Fatal(err)
	}
	// A fresh service sees the same durable queue. Dispatching twice remains idempotent at the sink and ledger.
	store2, err := storage.Open(f.db, fault.New())
	if err != nil {
		t.Fatal(err)
	}
	channels := channel.NewRegistry()
	channels.Register(model.ChannelEmail, f.sink)
	svc2 := service.New(store2, channels, f.manual)
	if n, err := svc2.Dispatch(context.Background(), 8); err != nil || n != 1 {
		t.Fatalf("restart dispatch n=%d err=%v", n, err)
	}
	if n, err := svc2.Dispatch(context.Background(), 8); err != nil || n != 0 {
		t.Fatalf("duplicate dispatch n=%d err=%v", n, err)
	}
	snap, _ := svc2.Snapshot()
	count := 0
	for _, r := range snap.Receipts {
		if r.State == model.DeliveryDelivered {
			count++
		}
	}
	if count != 1 {
		t.Fatalf("want one receipt, got %d", count)
	}
}

func TestLocaleFallbackAndSuppression(t *testing.T) {
	f := setup(t)
	ts := []model.Target{{ID: "mail-fr", Kind: model.ChannelEmail, Address: "fr@example.test", Locale: "fr", Enabled: true, MinLevel: 9}, {ID: "disabled", Kind: model.ChannelInbox, Address: "u-1", Locale: "en", Enabled: false}}
	if err := f.svc.ConfigureTargets("ops", ts); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.Publish(notice()); err != nil {
		t.Fatal(err)
	}
	snap, _ := f.svc.Snapshot()
	for _, d := range snap.Deliveries {
		if d.State != model.DeliverySuppressed {
			t.Fatalf("delivery %s not suppressed", d.ID)
		}
		if d.Payload.Locale != "en" {
			t.Fatalf("fallback locale=%s", d.Payload.Locale)
		}
	}
}
