package retract_test

import (
	"testing"
	"time"

	"outletbus/model"
	"outletbus/retract"
)

var now = time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)

func agg() model.Aggregate {
	return model.Aggregate{Key: "incident/1", Version: 2, Retracted: true}
}

func sendDelivery(id string, target model.Target, state model.DeliveryState) model.Delivery {
	return model.Delivery{
		ID:               id,
		AggregateKey:     "incident/1",
		AggregateVersion: 1,
		Target:           target,
		State:            state,
		Payload:          model.Payload{AggregateKey: "incident/1", Version: 1, Digest: "digest-" + target.ID},
	}
}

func deliveredReceipt(d model.Delivery) model.Receipt {
	return model.Receipt{
		ID:               "rcpt-" + d.ID,
		DeliveryID:       d.ID,
		AggregateKey:     d.AggregateKey,
		AggregateVersion: d.AggregateVersion,
		TargetID:         d.Target.ID,
		Kind:             d.Target.Kind,
		State:            model.DeliveryDelivered,
		PayloadDigest:    d.Payload.Digest,
		CommittedAt:      now.Add(-time.Minute),
	}
}

func retractDeliveryID(targetID string) string {
	return "retract-incident/1-v2-" + targetID
}

// 只有真实送达（存在 delivered 回执）的目标才进入撤回；新增但从未收到内容的目标不进入。
func TestBuildOnlyCoversDeliveredTargets(t *testing.T) {
	snap := model.NewSnapshot()
	oldTarget := model.Target{ID: "mail-a", Kind: model.ChannelEmail, Address: "a@example.test", Locale: "zh", Enabled: true}
	newTarget := model.Target{ID: "mail-new", Kind: model.ChannelEmail, Address: "new@example.test", Locale: "zh", Enabled: true}

	delivered := sendDelivery("send-incident/1-v1-mail-a", oldTarget, model.DeliveryDelivered)
	snap.Deliveries[delivered.ID] = delivered
	snap.Receipts["rcpt-"+delivered.ID] = deliveredReceipt(delivered)
	// mail-new 是撤回后才加入受众的目标：既无 delivery 也无回执。
	snap.Targets["ops"] = []model.Target{oldTarget, newTarget}

	plan := retract.Build(snap, agg(), "resolved", now)
	if len(plan.Retract) != 1 {
		t.Fatalf("want exactly one retraction, got %d", len(plan.Retract))
	}
	if plan.Retract[0].Target.ID != "mail-a" {
		t.Fatalf("unexpected target %s", plan.Retract[0].Target.ID)
	}
	if plan.Retract[0].Supersedes != "rcpt-"+delivered.ID {
		t.Fatalf("retraction must reference original receipt, got %q", plan.Retract[0].Supersedes)
	}
	if plan.Retract[0].Payload.Digest != "digest-mail-a" {
		t.Fatalf("retraction must carry original payload digest, got %q", plan.Retract[0].Payload.Digest)
	}
}

// 已成功撤回（存在 retracted 回执指回原回执）的目标不会再次进入计划。
func TestBuildExcludesAlreadyRetractedTargets(t *testing.T) {
	snap := model.NewSnapshot()
	target := model.Target{ID: "mail-a", Kind: model.ChannelEmail}
	delivered := sendDelivery("send-1", target, model.DeliveryDelivered)
	originReceipt := deliveredReceipt(delivered)
	retractID := retractDeliveryID("mail-a")
	retraction := model.Delivery{ID: retractID, AggregateKey: "incident/1", AggregateVersion: 2, Target: target, State: model.DeliveryRetracted, Supersedes: originReceipt.ID}
	snap.Deliveries[delivered.ID] = delivered
	snap.Deliveries[retractID] = retraction
	snap.Receipts[originReceipt.ID] = originReceipt
	snap.Receipts["rcpt-retract"] = model.Receipt{
		ID: "rcpt-retract", DeliveryID: retractID, AggregateKey: "incident/1", AggregateVersion: 2,
		TargetID: "mail-a", State: model.DeliveryRetracted, RetractsReceipt: originReceipt.ID, CommittedAt: now,
	}

	plan := retract.Build(snap, agg(), "resolved", now)
	if len(plan.Retract) != 0 {
		t.Fatalf("already-retracted target must be excluded, got %d", len(plan.Retract))
	}
}

// 受众配置删除了已送达目标：送达回执仍在，撤回补偿仍须覆盖该目标。
func TestBuildStillCoversDeletedAudienceTarget(t *testing.T) {
	snap := model.NewSnapshot()
	target := model.Target{ID: "mail-gone", Kind: model.ChannelEmail, Address: "gone@example.test"}
	delivered := sendDelivery("send-gone", target, model.DeliveryDelivered)
	origin := deliveredReceipt(delivered)
	snap.Deliveries[delivered.ID] = delivered
	snap.Receipts[origin.ID] = origin
	// 受众当前配置已不含该目标。
	snap.Targets["ops"] = []model.Target{{ID: "other", Kind: model.ChannelInbox, Address: "u-1"}}

	plan := retract.Build(snap, agg(), "resolved", now)
	if len(plan.Retract) != 1 || plan.Retract[0].Target.ID != "mail-gone" {
		t.Fatalf("deleted delivered target still needs retraction, got %#v", plan.Retract)
	}
	if plan.Retract[0].Target.Address != "gone@example.test" {
		t.Fatalf("retraction must retain frozen target address, got %#v", plan.Retract[0].Target)
	}
}

// 原 delivery 记录缺失时，仍能依据回执重建目标身份，不发生零值/崩溃。
func TestBuildRebuildsTargetFromReceiptWhenDeliveryMissing(t *testing.T) {
	snap := model.NewSnapshot()
	origin := model.Receipt{
		ID: "rcpt-lost", DeliveryID: "send-lost", AggregateKey: "incident/1", AggregateVersion: 1,
		TargetID: "mail-gone", Kind: model.ChannelEmail, State: model.DeliveryDelivered,
		PayloadDigest: "digest-x", CommittedAt: now.Add(-time.Minute),
	}
	snap.Receipts[origin.ID] = origin

	plan := retract.Build(snap, agg(), "resolved", now)
	if len(plan.Retract) != 1 {
		t.Fatalf("want retraction rebuilt from receipt, got %d", len(plan.Retract))
	}
	got := plan.Retract[0]
	if got.Target.ID != "mail-gone" || got.Target.Kind != model.ChannelEmail {
		t.Fatalf("target not rebuilt from receipt: %#v", got.Target)
	}
	if got.Supersedes != origin.ID || got.Payload.Digest != "digest-x" {
		t.Fatalf("retraction must bind original receipt and digest: %#v", got)
	}
}

// 重复撤回复用同一计划：ID 稳定，且已存在的进行中撤回 delivery 保留 attempt/退避/错误状态。
func TestBuildReusesInFlightRetraction(t *testing.T) {
	snap := model.NewSnapshot()
	target := model.Target{ID: "mail-a", Kind: model.ChannelEmail}
	delivered := sendDelivery("send-1", target, model.DeliveryDelivered)
	origin := deliveredReceipt(delivered)
	retractID := retractDeliveryID("mail-a")
	existing := model.Delivery{
		ID: retractID, AggregateKey: "incident/1", AggregateVersion: 2, Target: target,
		State: model.DeliveryRetry, Attempt: 3, NextAttemptAt: now.Add(time.Minute),
		LastError: "boom", Supersedes: origin.ID,
	}
	snap.Deliveries[delivered.ID] = delivered
	snap.Deliveries[retractID] = existing
	snap.Receipts[origin.ID] = origin

	plan := retract.Build(snap, agg(), "resolved", now)
	if len(plan.Retract) != 1 {
		t.Fatalf("want single reused retraction, got %d", len(plan.Retract))
	}
	got := plan.Retract[0]
	if got.ID != retractID || got.Attempt != 3 || got.State != model.DeliveryRetry || got.LastError != "boom" {
		t.Fatalf("in-flight retraction progress was reset: %#v", got)
	}
}

// 途中的原投递进入取消列表；撤回 delivery 自身不会被当作原投递取消。
func TestBuildCancelsPendingButNotRetractions(t *testing.T) {
	snap := model.NewSnapshot()
	queued := sendDelivery("send-q", model.Target{ID: "q"}, model.DeliveryQueued)
	retrying := sendDelivery("send-r", model.Target{ID: "r"}, model.DeliveryRetry)
	finished := sendDelivery("send-f", model.Target{ID: "f"}, model.DeliveryDelivered)
	snap.Deliveries[queued.ID] = queued
	snap.Deliveries[retrying.ID] = retrying
	snap.Deliveries[finished.ID] = finished
	origin := deliveredReceipt(finished)
	snap.Receipts[origin.ID] = origin
	retraction := model.Delivery{ID: retractDeliveryID("f"), AggregateKey: "incident/1", Target: finished.Target, State: model.DeliveryRetracting, Supersedes: origin.ID}
	snap.Deliveries[retraction.ID] = retraction

	plan := retract.Build(snap, agg(), "resolved", now)
	if len(plan.Cancel) != 2 {
		t.Fatalf("want two pending cancels, got %v", plan.Cancel)
	}
	want := map[string]bool{"send-q": true, "send-r": true}
	for _, id := range plan.Cancel {
		if !want[id] {
			t.Fatalf("unexpected cancel %s", id)
		}
	}
}

// 同一目标有多个版本的送达回执时，撤回绑定最新版本的回执；旧版本已被取代不重复撤回。
func TestBuildBindsLatestDeliveredVersion(t *testing.T) {
	snap := model.NewSnapshot()
	target := model.Target{ID: "mail-a", Kind: model.ChannelEmail}
	v1 := sendDelivery("send-v1", target, model.DeliveryDelivered)
	v1.AggregateVersion = 1
	v2 := sendDelivery("send-v2", target, model.DeliveryDelivered)
	v2.AggregateVersion = 2
	snap.Deliveries[v1.ID] = v1
	snap.Deliveries[v2.ID] = v2
	r1 := deliveredReceipt(v1)
	r2 := deliveredReceipt(v2)
	r2.AggregateVersion = 2
	r2.CommittedAt = now.Add(-30 * time.Second)
	snap.Receipts[r1.ID] = r1
	snap.Receipts[r2.ID] = r2

	plan := retract.Build(snap, agg(), "resolved", now)
	if len(plan.Retract) != 1 {
		t.Fatalf("want one retraction for target, got %d", len(plan.Retract))
	}
	if plan.Retract[0].Supersedes != r2.ID {
		t.Fatalf("retraction must bind latest receipt %s, got %s", r2.ID, plan.Retract[0].Supersedes)
	}
}

// 其它聚合的送达回执与队列不得混入本聚合的撤回计划。
func TestBuildScopedToAggregate(t *testing.T) {
	snap := model.NewSnapshot()
	other := sendDelivery("send-other", model.Target{ID: "mail-x"}, model.DeliveryDelivered)
	other.AggregateKey = "incident/2"
	origin := deliveredReceipt(other)
	origin.AggregateKey = "incident/2"
	snap.Deliveries[other.ID] = other
	snap.Receipts[origin.ID] = origin

	plan := retract.Build(snap, agg(), "resolved", now)
	if len(plan.Retract) != 0 || len(plan.Cancel) != 0 {
		t.Fatalf("foreign aggregate leaked into plan: %#v", plan)
	}
}
