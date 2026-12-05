package service_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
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

func addrOf(t *testing.T, sink *channel.FileSink, targetID string) []string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(sink.Root, targetID+".jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	var lines []map[string]any
	for _, raw := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		var rec map[string]any
		if err := json.Unmarshal([]byte(raw), &rec); err != nil {
			t.Fatal(err)
		}
		lines = append(lines, rec)
	}
	seen := []string{}
	for _, rec := range lines {
		target, _ := rec["target"].(map[string]any)
		seen = append(seen, target["address"].(string))
	}
	return seen
}

func TestPublishBindsOneTargetConfigVersion(t *testing.T) {
	f := setup(t)
	old := []model.Target{
		{ID: "mail-a", Kind: model.ChannelEmail, Address: "old-a@example.test", Locale: "zh", Enabled: true},
		{ID: "hook-a", Kind: model.ChannelWebhook, Address: "old-hook", Locale: "en", Enabled: true},
	}
	if err := f.svc.ConfigureTargets("ops", old); err != nil {
		t.Fatal(err)
	}
	res, err := f.svc.Publish(notice())
	if err != nil {
		t.Fatal(err)
	}
	if res.TargetConfigVersion != 1 {
		t.Fatalf("first publish bound config version %d, want 1", res.TargetConfigVersion)
	}
	if res.TargetConfigVersion != res.Aggregate.TargetConfigVersion {
		t.Fatal("publish result and aggregate disagree on bound config version")
	}
	if err := f.svc.ConfigureTargets("ops", []model.Target{{ID: "mail-a", Kind: model.ChannelEmail, Address: "new-a@example.test", Locale: "en", Enabled: true}}); err != nil {
		t.Fatal(err)
	}
	snap, _ := f.svc.Snapshot()
	for _, d := range snap.Deliveries {
		if d.TargetConfigVersion != 1 {
			t.Fatalf("delivery %s bound config version %d, want 1", d.ID, d.TargetConfigVersion)
		}
		if d.Target.Address == "new-a@example.test" {
			t.Fatalf("delivery %s used post-publish address", d.ID)
		}
	}
}

func TestRetryAndRetractReuseBoundTargetFacts(t *testing.T) {
	f := setup(t)
	old := []model.Target{{ID: "mail-a", Kind: model.ChannelEmail, Address: "old-a@example.test", Locale: "en", Enabled: true}}
	if err := f.svc.ConfigureTargets("ops", old); err != nil {
		t.Fatal(err)
	}
	f.sink.Fail("mail-a", 1)
	if _, err := f.svc.Publish(notice()); err != nil {
		t.Fatal(err)
	}
	if n, err := f.svc.Dispatch(context.Background(), 8); err != nil || n != 0 {
		t.Fatalf("expected failed first attempt n=%d err=%v", n, err)
	}
	// Replace the whole audience before the retry. Retry must still use the bound facts.
	if err := f.svc.ConfigureTargets("ops", []model.Target{{ID: "mail-a", Kind: model.ChannelEmail, Address: "new-a@example.test", Locale: "fr", Enabled: true}}); err != nil {
		t.Fatal(err)
	}
	f.manual.Advance(2 * time.Second)
	if n, err := f.svc.Dispatch(context.Background(), 8); err != nil || n != 1 {
		t.Fatalf("retry n=%d err=%v", n, err)
	}
	addrs := addrOf(t, f.sink, "mail-a")
	for _, a := range addrs {
		if a != "old-a@example.test" {
			t.Fatalf("retry used rewritten target address %q", a)
		}
	}
	// Retraction must also reuse the frozen target, not the replacement.
	if _, err := f.svc.Retract("n-1", "resolved"); err != nil {
		t.Fatal(err)
	}
	if n, err := f.svc.Dispatch(context.Background(), 8); err != nil || n != 1 {
		t.Fatalf("retract dispatch n=%d err=%v", n, err)
	}
	snap, _ := f.svc.Snapshot()
	for _, d := range snap.Deliveries {
		if strings.HasPrefix(d.ID, "retract-") {
			if d.Target.Address != "old-a@example.test" || d.Target.Locale != "en" {
				t.Fatalf("retraction used rewritten target %#v", d.Target)
			}
		}
	}
}

func TestRepeatedPublishReturnsSameDecisionsAndSet(t *testing.T) {
	f := setup(t)
	if err := f.svc.ConfigureTargets("ops", targets()); err != nil {
		t.Fatal(err)
	}
	first, err := f.svc.Publish(notice())
	if err != nil {
		t.Fatal(err)
	}
	before, _ := f.svc.Snapshot()
	second, err := f.svc.Publish(notice())
	if err != nil {
		t.Fatalf("duplicate publish errored: %v", err)
	}
	if second.TargetConfigVersion != first.TargetConfigVersion || second.Version != first.Version {
		t.Fatalf("duplicate publish changed binding: %#v vs %#v", first, second)
	}
	if len(second.Decisions) != len(first.Decisions) {
		t.Fatalf("decision count changed: %d vs %d", len(first.Decisions), len(second.Decisions))
	}
	for i := range first.Decisions {
		if first.Decisions[i] != second.Decisions[i] {
			t.Fatalf("decision %d changed: %#v vs %#v", i, first.Decisions[i], second.Decisions[i])
		}
	}
	after, _ := f.svc.Snapshot()
	if len(after.Deliveries) != len(before.Deliveries) {
		t.Fatal("duplicate publish created new deliveries")
	}
}

func TestConcurrentPublishAndReplacementUseWholeVersion(t *testing.T) {
	f := setup(t)
	alpha := []model.Target{
		{ID: "a", Kind: model.ChannelEmail, Address: "alpha-a", Locale: "en", Enabled: true},
		{ID: "b", Kind: model.ChannelInbox, Address: "alpha-b", Locale: "en", Enabled: true},
	}
	beta := []model.Target{
		{ID: "a", Kind: model.ChannelEmail, Address: "beta-a", Locale: "zh", Enabled: true},
		{ID: "b", Kind: model.ChannelInbox, Address: "beta-b", Locale: "zh", Enabled: true},
	}
	if err := f.svc.ConfigureTargets("ops", alpha); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(2)
		ts := alpha
		if i%2 == 0 {
			ts = beta
		}
		go func(i int) {
			defer wg.Done()
			_ = f.svc.ConfigureTargets("ops", ts)
		}(i)
		go func(i int) {
			defer wg.Done()
			n := notice()
			n.ID = fmt.Sprintf("n-%d", i)
			n.Revision = int64(i + 1)
			if _, err := f.svc.Publish(n); err != nil {
				t.Errorf("publish %d: %v", i, err)
			}
		}(i)
	}
	wg.Wait()
	snap, _ := f.svc.Snapshot()
	byVersion := map[int64][]model.Delivery{}
	for _, d := range snap.Deliveries {
		if strings.HasPrefix(d.ID, "send-") {
			byVersion[d.AggregateVersion] = append(byVersion[d.AggregateVersion], d)
		}
	}
	for version, ds := range byVersion {
		addrs := map[string]bool{}
		for _, d := range ds {
			addrs[d.Target.Address] = true
		}
		if len(ds) != 2 {
			t.Fatalf("aggregate version %d produced %d deliveries", version, len(ds))
		}
		if !(addrs["alpha-a"] && addrs["alpha-b"]) && !(addrs["beta-a"] && addrs["beta-b"]) {
			t.Fatalf("aggregate version %d mixed target sets: %v", version, addrs)
		}
	}
}
