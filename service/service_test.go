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

func retractID(targetID string) string {
	return "retract-incident/42-v2-" + targetID
}

func retractedReceipts(snap model.Snapshot) map[string]model.Receipt {
	out := map[string]model.Receipt{}
	for _, r := range snap.Receipts {
		if r.State == model.DeliveryRetracted {
			out[r.TargetID] = r
		}
	}
	return out
}

// 撤回后新增的目标从未收到原内容，重复撤回不得向其发送撤回；
// 已送达目标仍只收到一次撤回，重复撤回复用原计划与回执。
func TestRetractIgnoresNewTargetsAndReusesPlan(t *testing.T) {
	f := setup(t)
	if err := f.svc.ConfigureTargets("ops", targets()[:1]); err != nil { // 只保留 mail-a
		t.Fatal(err)
	}
	if _, err := f.svc.Publish(notice()); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.Dispatch(context.Background(), 8); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.Retract("n-1", "resolved"); err != nil {
		t.Fatal(err)
	}
	f.manual.Advance(time.Second)
	if _, err := f.svc.Dispatch(context.Background(), 8); err != nil {
		t.Fatal(err)
	}

	// 撤回之后才加入受众的新目标。
	withNew := append(targets()[:1], model.Target{ID: "mail-late", Kind: model.ChannelEmail, Address: "late@example.test", Locale: "zh", Enabled: true})
	if err := f.svc.ConfigureTargets("ops", withNew); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.Retract("n-1", "resolved-again"); err != nil {
		t.Fatal(err)
	}
	f.manual.Advance(time.Second)
	if n, err := f.svc.Dispatch(context.Background(), 8); err != nil || n != 0 {
		t.Fatalf("repeat retract must not send anything new, n=%d err=%v", n, err)
	}

	snap, _ := f.svc.Snapshot()
	retractions := retractedReceipts(snap)
	if len(retractions) != 1 {
		t.Fatalf("want exactly one retraction receipt, got %d", len(retractions))
	}
	r, ok := retractions["mail-a"]
	if !ok {
		t.Fatal("original delivered target was not retracted")
	}
	if r.RetractsReceipt == "" {
		t.Fatal("retraction receipt must reference original delivery receipt")
	}
	if _, exists := snap.Deliveries[retractID("mail-late")]; exists {
		t.Fatal("a target that never received the original content must not get a retraction")
	}
	// 计划记录只有一条且已终态，没有重复 delivery。
	if d := snap.Deliveries[retractID("mail-a")]; d.State != model.DeliveryRetracted {
		t.Fatalf("retraction delivery not terminal: %s", d.State)
	}
}

// 受众配置删除了已送达目标：撤回补偿仍须送达该目标，且不依赖当前受众配置。
func TestRetractCompensatesDeletedTarget(t *testing.T) {
	f := setup(t)
	if err := f.svc.ConfigureTargets("ops", targets()[:1]); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.Publish(notice()); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.Dispatch(context.Background(), 8); err != nil {
		t.Fatal(err)
	}
	// 送达后把目标从受众配置中删除。
	if err := f.svc.ConfigureTargets("ops", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.Retract("n-1", "resolved"); err != nil {
		t.Fatal(err)
	}
	f.manual.Advance(time.Second)
	if n, err := f.svc.Dispatch(context.Background(), 8); err != nil || n != 1 {
		t.Fatalf("deleted delivered target still needs retraction, n=%d err=%v", n, err)
	}
	snap, _ := f.svc.Snapshot()
	r := retractedReceipts(snap)
	if len(r) != 1 || r["mail-a"].RetractsReceipt == "" {
		t.Fatalf("deleted target was not compensated: %#v", r)
	}
}

// 部分目标撤回失败：成功目标保持完成，失败目标独立重试，重复撤回不影响已完成目标。
func TestPartialRetractFailureIsolatesTargets(t *testing.T) {
	f := setup(t)
	ts := []model.Target{
		{ID: "mail-a", Kind: model.ChannelEmail, Address: "a@example.test", Locale: "zh", Enabled: true},
		{ID: "mail-b", Kind: model.ChannelEmail, Address: "b@example.test", Locale: "zh", Enabled: true},
	}
	if err := f.svc.ConfigureTargets("ops", ts); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.Publish(notice()); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.Dispatch(context.Background(), 8); err != nil {
		t.Fatal(err)
	}
	// mail-b 的撤回持续失败到超过最大尝试次数，进入 dead。
	f.sink.Fail("mail-b", 10)
	if _, err := f.svc.Retract("n-1", "resolved"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 6; i++ {
		f.manual.Advance(10 * time.Second)
		_, _ = f.svc.Dispatch(context.Background(), 8)
	}

	snap, _ := f.svc.Snapshot()
	if snap.Deliveries[retractID("mail-a")].State != model.DeliveryRetracted {
		t.Fatal("successful target must remain completed")
	}
	failed := snap.Deliveries[retractID("mail-b")]
	if failed.State != model.DeliveryDead {
		t.Fatalf("failing target must end dead independently, got %s", failed.State)
	}
	if len(retractedReceipts(snap)) != 1 {
		t.Fatal("only the successful target may hold a retraction receipt")
	}

	// 再次撤回：已完成的 mail-a 不产生新动作；mail-b 已 dead，计划仍只指向同一条记录。
	if _, err := f.svc.Retract("n-1", "resolved"); err != nil {
		t.Fatal(err)
	}
	snap2, _ := f.svc.Snapshot()
	if len(retractedReceipts(snap2)) != 1 {
		t.Fatal("repeat retract must not add receipts for completed targets")
	}
	if snap2.Deliveries[retractID("mail-b")].ID != failed.ID {
		t.Fatal("failing target must reuse the original retraction delivery")
	}
}

// 重启后从持久快照继续：已完成的撤回不重复，停在 retry 的撤回只继续未完成部分。
func TestRestartResumesOnlyUnfinishedRetractions(t *testing.T) {
	f := setup(t)
	ts := []model.Target{
		{ID: "mail-a", Kind: model.ChannelEmail, Address: "a@example.test", Locale: "zh", Enabled: true},
		{ID: "mail-b", Kind: model.ChannelEmail, Address: "b@example.test", Locale: "zh", Enabled: true},
	}
	if err := f.svc.ConfigureTargets("ops", ts); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.Publish(notice()); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.Dispatch(context.Background(), 8); err != nil {
		t.Fatal(err)
	}
	// mail-b 先失败一次进入 retry，mail-a 的撤回成功。
	f.sink.Fail("mail-b", 1)
	if _, err := f.svc.Retract("n-1", "resolved"); err != nil {
		t.Fatal(err)
	}
	f.manual.Advance(time.Second)
	if _, err := f.svc.Dispatch(context.Background(), 8); err != nil {
		t.Fatal(err)
	}
	snap, _ := f.svc.Snapshot()
	if snap.Deliveries[retractID("mail-a")].State != model.DeliveryRetracted {
		t.Fatal("precondition: mail-a retraction completed")
	}
	if snap.Deliveries[retractID("mail-b")].State != model.DeliveryRetry {
		t.Fatalf("precondition: mail-b retraction retrying, got %s", snap.Deliveries[retractID("mail-b")].State)
	}

	// 用同一数据文件启动新进程，重新触发撤回计划并继续派发。
	store2, err := storage.Open(f.db, fault.New())
	if err != nil {
		t.Fatal(err)
	}
	channels := channel.NewRegistry()
	channels.Register(model.ChannelEmail, f.sink)
	svc2 := service.New(store2, channels, f.manual)
	if _, err := svc2.Retract("n-1", "resolved"); err != nil {
		t.Fatal(err)
	}
	f.manual.Advance(10 * time.Second)
	if n, err := svc2.Dispatch(context.Background(), 8); err != nil || n != 1 {
		t.Fatalf("restart must resume only the unfinished retraction, n=%d err=%v", n, err)
	}
	final, _ := svc2.Snapshot()
	if final.Deliveries[retractID("mail-a")].State != model.DeliveryRetracted ||
		final.Deliveries[retractID("mail-b")].State != model.DeliveryRetracted {
		t.Fatalf("restart did not converge both retractions: %s %s",
			final.Deliveries[retractID("mail-a")].State, final.Deliveries[retractID("mail-b")].State)
	}
	if len(retractedReceipts(final)) != 2 {
		t.Fatalf("want two retraction receipts after resume, got %d", len(retractedReceipts(final)))
	}
	// 再次派发必须为空，全部终态。
	if n, err := svc2.Dispatch(context.Background(), 8); err != nil || n != 0 {
		t.Fatalf("terminal state must be stable, n=%d err=%v", n, err)
	}
}
