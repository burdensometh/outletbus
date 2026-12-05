package service_test

import (
	"context"
	"fmt"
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
	faults *fault.Controller
}

func setup(t *testing.T) fixture {
	t.Helper()
	root := t.TempDir()
	db := filepath.Join(root, "state.json")
	fc := fault.New()
	store, err := storage.Open(db, fc)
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
	svc.ConfigureWindow(0)
	return fixture{svc, manual, sink, db, fc}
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
	svc2.ConfigureWindow(0)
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

func windowedService(t *testing.T, f fixture, d time.Duration) *service.Service {
	t.Helper()
	f.svc.ConfigureWindow(d)
	return f.svc
}

func revision(id, key string, rev int64, locales map[string]model.Content, media map[string]string) model.SourceNotice {
	return model.SourceNotice{ID: id, AggregateKey: key, Revision: rev, Audience: "ops", Priority: 5, Locales: locales, Media: media, OccurredAt: time.Date(2026, 11, 30, 9, 59, 0, 0, time.UTC), State: model.NoticeOpen}
}

func TestWindowCollapsesRevisionsIntoOneFinalDelivery(t *testing.T) {
	f := setup(t)
	if err := f.svc.ConfigureTargets("ops", targets()); err != nil {
		t.Fatal(err)
	}
	f.svc.ConfigureWindow(time.Minute)
	for rev := int64(1); rev <= 3; rev++ {
		if _, err := f.svc.Publish(revision("n-1", "incident/42", rev, map[string]model.Content{"en": {Subject: "subject", Body: fmt.Sprintf("body v%d", rev)}}, nil)); err != nil {
			t.Fatal(err)
		}
	}
	// Window still open: dispatch must not release any of the revisions.
	if n, err := f.svc.Dispatch(context.Background(), 8); err != nil || n != 0 {
		t.Fatalf("dispatch before deadline n=%d err=%v", n, err)
	}
	snap, _ := f.svc.Snapshot()
	if len(snap.Deliveries) != 0 {
		t.Fatalf("window leaked %d deliveries", len(snap.Deliveries))
	}
	f.manual.Advance(time.Minute + time.Second)
	if n, err := f.svc.Dispatch(context.Background(), 8); err != nil || n != 2 {
		t.Fatalf("flush dispatch n=%d err=%v", n, err)
	}
	snap, _ = f.svc.Snapshot()
	var versions []int64
	for _, d := range snap.Deliveries {
		versions = append(versions, d.AggregateVersion)
		if d.Payload.Body != "body v3" {
			t.Fatalf("delivered stale body %q", d.Payload.Body)
		}
	}
	if len(versions) != 2 || versions[0] != versions[1] {
		t.Fatalf("targets saw different versions: %v", versions)
	}
	if _, open := snap.Windows["incident/42"]; open {
		t.Fatal("window not sealed after flush")
	}
}

func TestWindowComposesLocalesAndMediaByLatestRevision(t *testing.T) {
	f := setup(t)
	ts := []model.Target{
		{ID: "mail-en", Kind: model.ChannelEmail, Address: "en@example.test", Locale: "en", Enabled: true},
		{ID: "mail-zh", Kind: model.ChannelEmail, Address: "zh@example.test", Locale: "zh", Enabled: true},
	}
	if err := f.svc.ConfigureTargets("ops", ts); err != nil {
		t.Fatal(err)
	}
	f.svc.ConfigureWindow(time.Minute)
	// Revision 2 updates only English and the "card" media; Chinese and the
	// "poster" media must remain at revision 1's content.
	if _, err := f.svc.Publish(revision("n-1", "k", 1, map[string]model.Content{"en": {Body: "en v1"}, "zh": {Body: "zh v1"}}, map[string]string{"card": "card-v1", "poster": "poster-v1"})); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.Publish(revision("n-2", "k", 2, map[string]model.Content{"en": {Body: "en v2"}, "zh": {Body: "zh v1"}}, map[string]string{"card": "card-v2"})); err != nil {
		t.Fatal(err)
	}
	f.manual.Advance(time.Minute + time.Second)
	if _, err := f.svc.Dispatch(context.Background(), 8); err != nil {
		t.Fatal(err)
	}
	snap, _ := f.svc.Snapshot()
	if got := snap.Aggregates["k"].Media["card"]; got != "card-v2" {
		t.Fatalf("card media=%q", got)
	}
	if got := snap.Aggregates["k"].Media["poster"]; got != "poster-v1" {
		t.Fatalf("poster media=%q", got)
	}
	for _, d := range snap.Deliveries {
		switch d.Target.ID {
		case "mail-en":
			if d.Payload.Body != "en v2" {
				t.Fatalf("english body=%q", d.Payload.Body)
			}
		case "mail-zh":
			if d.Payload.Body != "zh v1" {
				t.Fatalf("chinese body=%q", d.Payload.Body)
			}
		}
		if d.Payload.Media["card"] != "card-v2" || d.Payload.Media["poster"] != "poster-v1" {
			t.Fatalf("media not composed: %#v", d.Payload.Media)
		}
	}
}

func TestWindowSurvivesRestartAndFlushIsDeterministic(t *testing.T) {
	f := setup(t)
	if err := f.svc.ConfigureTargets("ops", targets()[:1]); err != nil {
		t.Fatal(err)
	}
	f.svc.ConfigureWindow(time.Minute)
	if _, err := f.svc.Publish(revision("n-1", "k", 1, map[string]model.Content{"en": {Body: "v1"}}, nil)); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.Publish(revision("n-1", "k", 2, map[string]model.Content{"en": {Body: "v2"}}, nil)); err != nil {
		t.Fatal(err)
	}
	// Simulate a crash before any dispatch, then restart on the same durable
	// snapshot. The window must still be pending and flush exactly once.
	store2, err := storage.Open(f.db, fault.New())
	if err != nil {
		t.Fatal(err)
	}
	channels := channel.NewRegistry()
	channels.Register(model.ChannelEmail, f.sink)
	svc2 := service.New(store2, channels, f.manual)
	svc2.ConfigureWindow(time.Minute)
	if n, err := svc2.Dispatch(context.Background(), 8); err != nil || n != 0 {
		t.Fatalf("restart before deadline n=%d err=%v", n, err)
	}
	f.manual.Advance(time.Minute + time.Second)
	if n, err := svc2.Dispatch(context.Background(), 8); err != nil || n != 1 {
		t.Fatalf("restart flush n=%d err=%v", n, err)
	}
	if n, err := svc2.Dispatch(context.Background(), 8); err != nil || n != 0 {
		t.Fatalf("second flush n=%d err=%v", n, err)
	}
	snap, _ := svc2.Snapshot()
	if len(snap.Deliveries) != 1 {
		t.Fatalf("want one delivery, got %d", len(snap.Deliveries))
	}
	for _, d := range snap.Deliveries {
		if d.Payload.Body != "v2" {
			t.Fatalf("flushed body=%q", d.Payload.Body)
		}
	}
}

func TestRetractionDiscardsOpenWindowContent(t *testing.T) {
	f := setup(t)
	if err := f.svc.ConfigureTargets("ops", targets()[:1]); err != nil {
		t.Fatal(err)
	}
	f.svc.ConfigureWindow(time.Minute)
	if _, err := f.svc.Publish(revision("n-1", "k", 1, map[string]model.Content{"en": {Body: "v1"}}, nil)); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.Retract("n-1", "resolved"); err != nil {
		t.Fatal(err)
	}
	f.manual.Advance(time.Minute + time.Second)
	if n, err := f.svc.Dispatch(context.Background(), 8); err != nil || n != 0 {
		t.Fatalf("retracted window released content n=%d err=%v", n, err)
	}
	snap, _ := f.svc.Snapshot()
	if len(snap.Deliveries) != 0 {
		t.Fatalf("retracted window produced %d deliveries", len(snap.Deliveries))
	}
	if _, open := snap.Windows["k"]; open {
		t.Fatal("retraction left a window open")
	}
	// A late revision cannot reopen the retracted aggregate.
	if _, err := f.svc.Publish(revision("n-1", "k", 2, map[string]model.Content{"en": {Body: "v2"}}, nil)); err == nil {
		t.Fatal("late revision reopened a retracted aggregate")
	}
}

func TestAlreadyDeliveredRevisionIsNotPretendUndelivered(t *testing.T) {
	f := setup(t)
	if err := f.svc.ConfigureTargets("ops", targets()[:1]); err != nil {
		t.Fatal(err)
	}
	f.svc.ConfigureWindow(time.Minute)
	if _, err := f.svc.Publish(revision("n-1", "k", 1, map[string]model.Content{"en": {Body: "v1"}}, nil)); err != nil {
		t.Fatal(err)
	}
	f.manual.Advance(time.Minute + time.Second)
	if _, err := f.svc.Dispatch(context.Background(), 8); err != nil {
		t.Fatal(err)
	}
	snap, _ := f.svc.Snapshot()
	var deliveredReceipt string
	for id, r := range snap.Receipts {
		if r.State == model.DeliveryDelivered {
			deliveredReceipt = id
		}
	}
	if deliveredReceipt == "" {
		t.Fatal("first revision was not delivered")
	}
	// A new window for revision 2 is opened; the delivered v1 receipt must
	// remain an immutable fact, and the retraction must reference it rather
	// than fabricate that v1 was never sent.
	if _, err := f.svc.Publish(revision("n-1", "k", 2, map[string]model.Content{"en": {Body: "v2"}}, nil)); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.Retract("n-1", "resolved"); err != nil {
		t.Fatal(err)
	}
	f.manual.Advance(time.Minute + time.Second)
	if _, err := f.svc.Dispatch(context.Background(), 8); err != nil {
		t.Fatal(err)
	}
	snap, _ = f.svc.Snapshot()
	if r := snap.Receipts[deliveredReceipt]; r.State != model.DeliveryDelivered {
		t.Fatalf("delivered receipt mutated to %s", r.State)
	}
	found := false
	for _, r := range snap.Receipts {
		if r.State == model.DeliveryRetracted && r.RetractsReceipt == deliveredReceipt {
			found = true
		}
	}
	if !found {
		t.Fatal("retraction did not reference the original delivered receipt")
	}
}

func TestFlushCrashBeforeCommitLeavesOneDeterministicVersion(t *testing.T) {
	f := setup(t)
	if err := f.svc.ConfigureTargets("ops", targets()[:1]); err != nil {
		t.Fatal(err)
	}
	f.svc.ConfigureWindow(time.Minute)
	if _, err := f.svc.Publish(revision("n-1", "k", 1, map[string]model.Content{"en": {Body: "v1"}}, nil)); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.Publish(revision("n-1", "k", 2, map[string]model.Content{"en": {Body: "v2"}}, nil)); err != nil {
		t.Fatal(err)
	}
	f.manual.Advance(time.Minute + time.Second)
	// Crash the flush after the temp file is written but before the atomic
	// rename: the previous snapshot (window still open) survives.
	f.faults.Arm("store.after-sync-before-rename", 1)
	if _, err := f.svc.Dispatch(context.Background(), 8); err == nil {
		t.Fatal("expected injected flush fault")
	}
	// Restart and let the recovered window flush once.
	store2, err := storage.Open(f.db, fault.New())
	if err != nil {
		t.Fatal(err)
	}
	channels := channel.NewRegistry()
	channels.Register(model.ChannelEmail, f.sink)
	svc2 := service.New(store2, channels, f.manual)
	svc2.ConfigureWindow(time.Minute)
	if _, err := svc2.Dispatch(context.Background(), 8); err != nil {
		t.Fatal(err)
	}
	if _, err := svc2.Dispatch(context.Background(), 8); err != nil {
		t.Fatal(err)
	}
	snap, _ := svc2.Snapshot()
	if len(snap.Deliveries) != 1 {
		t.Fatalf("want exactly one delivery, got %d", len(snap.Deliveries))
	}
	for _, d := range snap.Deliveries {
		if d.AggregateVersion != snap.Aggregates["k"].Version {
			t.Fatalf("delivery version %d != aggregate version %d", d.AggregateVersion, snap.Aggregates["k"].Version)
		}
		if d.Payload.Body != "v2" {
			t.Fatalf("body=%q", d.Payload.Body)
		}
	}
}

func TestFlushFaultAfterRenameStillYieldsOneVersion(t *testing.T) {
	f := setup(t)
	if err := f.svc.ConfigureTargets("ops", targets()[:1]); err != nil {
		t.Fatal(err)
	}
	f.svc.ConfigureWindow(time.Minute)
	if _, err := f.svc.Publish(revision("n-1", "k", 1, map[string]model.Content{"en": {Body: "v1"}}, nil)); err != nil {
		t.Fatal(err)
	}
	f.svc.ConfigureWindow(time.Minute)
	if _, err := f.svc.Publish(revision("n-1", "k", 2, map[string]model.Content{"en": {Body: "v2"}}, nil)); err != nil {
		t.Fatal(err)
	}
	f.manual.Advance(time.Minute + time.Second)
	// Fault after the rename commits the flushed snapshot but the caller
	// still sees an error. A restart must not flush a second version.
	f.faults.Arm("store.after-rename", 1)
	if _, err := f.svc.Dispatch(context.Background(), 8); err == nil {
		t.Fatal("expected injected post-commit fault")
	}
	store2, err := storage.Open(f.db, fault.New())
	if err != nil {
		t.Fatal(err)
	}
	channels := channel.NewRegistry()
	channels.Register(model.ChannelEmail, f.sink)
	svc2 := service.New(store2, channels, f.manual)
	// The post-rename commit already leased the flushed delivery in the same
	// snapshot write, so it is not available to a fresh dispatcher yet. After
	// the lease lapses it is retried exactly once and delivers the single
	// flushed version.
	if n, err := svc2.Dispatch(context.Background(), 8); err != nil || n != 0 {
		t.Fatalf("fresh dispatch before lease expiry n=%d err=%v", n, err)
	}
	f.manual.Advance(31 * time.Second)
	if n, err := svc2.Dispatch(context.Background(), 8); err != nil || n != 1 {
		t.Fatalf("recovered dispatch n=%d err=%v", n, err)
	}
	if n, err := svc2.Dispatch(context.Background(), 8); err != nil || n != 0 {
		t.Fatalf("repeat dispatch n=%d err=%v", n, err)
	}
	snap, _ := svc2.Snapshot()
	if len(snap.Deliveries) != 1 {
		t.Fatalf("want one delivery, got %d", len(snap.Deliveries))
	}
	for _, d := range snap.Deliveries {
		if d.Payload.Body != "v2" || d.AggregateVersion != snap.Aggregates["k"].Version {
			t.Fatalf("unexpected flushed delivery %#v", d.Payload)
		}
	}
}
