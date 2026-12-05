package service_test

import (
	"context"
	"fmt"
	"path/filepath"
	"sort"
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

func dependent(id, key string, deps ...string) model.SourceNotice {
	n := notice()
	n.ID = id
	n.AggregateKey = key
	n.DependsOn = deps
	return n
}

func TestDependencyWaitsForSameTargetConfirmation(t *testing.T) {
	f := setup(t)
	if err := f.svc.ConfigureTargets("ops", targets()); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.Publish(notice()); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.Publish(dependent("n-2", "incident/43", "n-1")); err != nil {
		t.Fatal(err)
	}
	snap, _ := f.svc.Snapshot()
	for _, id := range []string{"send-incident/43-v1-mail-a", "send-incident/43-v1-hook-a"} {
		if snap.Deliveries[id].State != model.DeliveryWaiting {
			t.Fatalf("dependent %s should wait, got %s", id, snap.Deliveries[id].State)
		}
	}
	if n, err := f.svc.Dispatch(context.Background(), 8); err != nil || n != 2 {
		t.Fatalf("prerequisite dispatch n=%d err=%v", n, err)
	}
	snap, _ = f.svc.Snapshot()
	if snap.Deliveries["send-incident/43-v1-mail-a"].State != model.DeliveryQueued {
		t.Fatalf("confirmed dependent not released: %s", snap.Deliveries["send-incident/43-v1-mail-a"].State)
	}
	if n, err := f.svc.Dispatch(context.Background(), 8); err != nil || n != 2 {
		t.Fatalf("dependent dispatch n=%d err=%v", n, err)
	}
	snap, _ = f.svc.Snapshot()
	if snap.Deliveries["send-incident/43-v1-hook-a"].State != model.DeliveryDelivered {
		t.Fatal("dependent was not delivered after confirmation")
	}
}

func TestDependencyNotUnlockedByOtherTargetReceipt(t *testing.T) {
	f := setup(t)
	if err := f.svc.ConfigureTargets("ops", targets()); err != nil {
		t.Fatal(err)
	}
	f.sink.Fail("hook-a", 1)
	if _, err := f.svc.Publish(notice()); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.Publish(dependent("n-2", "incident/43", "n-1")); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.Dispatch(context.Background(), 8); err != nil {
		t.Fatal(err)
	}
	snap, _ := f.svc.Snapshot()
	if snap.Deliveries["send-incident/43-v1-mail-a"].State != model.DeliveryQueued {
		t.Fatalf("same-target confirmation did not release: %s", snap.Deliveries["send-incident/43-v1-mail-a"].State)
	}
	d := snap.Deliveries["send-incident/43-v1-hook-a"]
	if d.State != model.DeliveryWaiting {
		t.Fatalf("mail-a receipt unlocked hook-a delivery: %s", d.State)
	}
	if len(d.WaitsFor) != 1 || d.WaitsFor[0].NoticeID != "n-1" || d.WaitsFor[0].AggregateKey != "incident/42" {
		t.Fatalf("waiting causality not preserved: %#v", d.WaitsFor)
	}
}

func TestDependencyBlockedWhenPrerequisiteRetracted(t *testing.T) {
	f := setup(t)
	if err := f.svc.ConfigureTargets("ops", targets()); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.Publish(notice()); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.Publish(dependent("n-2", "incident/43", "n-1")); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.Retract("n-1", "withdrawn"); err != nil {
		t.Fatal(err)
	}
	snap, _ := f.svc.Snapshot()
	for _, id := range []string{"send-incident/43-v1-mail-a", "send-incident/43-v1-hook-a"} {
		d := snap.Deliveries[id]
		if d.State != model.DeliveryBlocked || d.BlockedCause != "dependency-retracted:n-1" {
			t.Fatalf("dependent %s not blocked with cause: %s %q", id, d.State, d.BlockedCause)
		}
	}
	if snap.Deliveries["send-incident/42-v1-mail-a"].State != model.DeliveryCancelled {
		t.Fatal("prerequisite own pending delivery not cancelled")
	}
	found := false
	for _, e := range snap.History {
		if e.Kind == "delivery-blocked" && e.DeliveryID == "send-incident/43-v1-mail-a" {
			found = true
		}
	}
	if !found {
		t.Fatal("blocked verdict missing from history")
	}
}

func TestDependencyBlockedWhenPrerequisiteDead(t *testing.T) {
	f := setup(t)
	if err := f.svc.ConfigureTargets("ops", targets()); err != nil {
		t.Fatal(err)
	}
	f.sink.Fail("hook-a", 4)
	if _, err := f.svc.Publish(notice()); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.Publish(dependent("n-2", "incident/43", "n-1")); err != nil {
		t.Fatal(err)
	}
	for _, wait := range []time.Duration{0, 2 * time.Second, 3 * time.Second, 5 * time.Second} {
		f.manual.Advance(wait)
		if _, err := f.svc.Dispatch(context.Background(), 8); err != nil {
			t.Fatal(err)
		}
	}
	snap, _ := f.svc.Snapshot()
	if snap.Deliveries["send-incident/42-v1-hook-a"].State != model.DeliveryDead {
		t.Fatalf("prerequisite not dead: %s", snap.Deliveries["send-incident/42-v1-hook-a"].State)
	}
	d := snap.Deliveries["send-incident/43-v1-hook-a"]
	if d.State != model.DeliveryBlocked || d.BlockedCause != "dependency-dead:n-1" {
		t.Fatalf("dependent not blocked on dead prerequisite: %s %q", d.State, d.BlockedCause)
	}
	if snap.Deliveries["send-incident/43-v1-mail-a"].State != model.DeliveryDelivered {
		t.Fatal("independent target did not continue while hook-a was blocked")
	}
}

func TestCyclicDependencyRejectedBeforeEnqueue(t *testing.T) {
	f := setup(t)
	if err := f.svc.ConfigureTargets("ops", targets()); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.Publish(notice()); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.Publish(dependent("n-2", "incident/43", "n-1")); err != nil {
		t.Fatal(err)
	}
	loop := notice()
	loop.Revision = 2
	loop.DependsOn = []string{"n-2"}
	if _, err := f.svc.Publish(loop); err == nil {
		t.Fatal("cyclic dependency accepted")
	}
	if _, err := f.svc.Publish(dependent("n-3", "incident/44", "n-3")); err == nil {
		t.Fatal("self dependency accepted")
	}
	if _, err := f.svc.Publish(dependent("n-4", "incident/45", "missing")); err == nil {
		t.Fatal("unknown prerequisite accepted")
	}
	snap, _ := f.svc.Snapshot()
	if _, ok := snap.Deliveries["send-incident/42-v2-mail-a"]; ok {
		t.Fatal("rejected notice enqueued deliveries")
	}
	if snap.Aggregates["incident/42"].Version != 1 || snap.Notices["n-1"].Revision != 1 {
		t.Fatal("rejected notice mutated aggregate state")
	}
}

func TestRestartPreservesDependencyWaiting(t *testing.T) {
	f := setup(t)
	if err := f.svc.ConfigureTargets("ops", targets()[:1]); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.Publish(notice()); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.Publish(dependent("n-2", "incident/43", "n-1")); err != nil {
		t.Fatal(err)
	}
	store2, err := storage.Open(f.db, fault.New())
	if err != nil {
		t.Fatal(err)
	}
	channels := channel.NewRegistry()
	channels.Register(model.ChannelEmail, f.sink)
	svc2 := service.New(store2, channels, f.manual)
	snap, _ := svc2.Snapshot()
	d := snap.Deliveries["send-incident/43-v1-mail-a"]
	if d.State != model.DeliveryWaiting || len(d.WaitsFor) != 1 {
		t.Fatalf("restart lost waiting causality: %s %#v", d.State, d.WaitsFor)
	}
	if n, err := svc2.Dispatch(context.Background(), 8); err != nil || n != 1 {
		t.Fatalf("restart dispatch n=%d err=%v", n, err)
	}
	if n, err := svc2.Dispatch(context.Background(), 8); err != nil || n != 1 {
		t.Fatalf("dependent dispatch n=%d err=%v", n, err)
	}
	snap, _ = svc2.Snapshot()
	if snap.Deliveries["send-incident/43-v1-mail-a"].State != model.DeliveryDelivered {
		t.Fatal("dependent not delivered after restart")
	}
	count := 0
	for _, r := range snap.Receipts {
		if r.State == model.DeliveryDelivered {
			count++
		}
	}
	if count != 2 {
		t.Fatalf("want two receipts, got %d", count)
	}
}

func TestTopicChainDeliversInOrder(t *testing.T) {
	f := setup(t)
	if err := f.svc.ConfigureTargets("ops", targets()[:1]); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.Publish(notice()); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.Publish(dependent("n-2", "incident/42", "n-1")); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.Publish(dependent("n-3", "incident/42", "n-2")); err != nil {
		t.Fatal(err)
	}
	snap, _ := f.svc.Snapshot()
	if snap.Deliveries["send-incident/42-v2-mail-a"].State != model.DeliveryWaiting || snap.Deliveries["send-incident/42-v3-mail-a"].State != model.DeliveryWaiting {
		t.Fatal("chain links should wait for their predecessors")
	}
	for version := int64(1); version <= 3; version++ {
		if n, err := f.svc.Dispatch(context.Background(), 8); err != nil || n != 1 {
			t.Fatalf("dispatch for v%d n=%d err=%v", version, n, err)
		}
		snap, _ = f.svc.Snapshot()
		id := fmt.Sprintf("send-incident/42-v%d-mail-a", version)
		if snap.Deliveries[id].State != model.DeliveryDelivered {
			t.Fatalf("delivery %s state=%s", id, snap.Deliveries[id].State)
		}
	}
	snap, _ = f.svc.Snapshot()
	versions := []int64{}
	for _, r := range snap.Receipts {
		if r.State == model.DeliveryDelivered {
			versions = append(versions, r.AggregateVersion)
		}
	}
	sort.Slice(versions, func(i, j int) bool { return versions[i] < versions[j] })
	if len(versions) != 3 || versions[0] != 1 || versions[1] != 2 || versions[2] != 3 {
		t.Fatalf("topic deliveries out of order: %v", versions)
	}
}
