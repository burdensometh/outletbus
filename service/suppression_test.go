package service_test

import (
	"context"
	"testing"
	"time"

	"outletbus/channel"
	"outletbus/fault"
	"outletbus/model"
	"outletbus/service"
	"outletbus/storage"
)

func suppressedFixture(t *testing.T) fixture {
	f := setup(t)
	if err := f.svc.ConfigureTargets("ops", targets()); err != nil {
		t.Fatal(err)
	}
	now := f.manual.Now()
	rules := model.RuleSet{
		Severity:     model.SeverityRule{Minimum: 9},
		BlockedKinds: []model.ChannelKind{model.ChannelWebhook},
		Silences: []model.Silence{
			{ID: "sil-global", AggregatePrefix: "incident/", Until: now.Add(2 * time.Hour), Reason: "maintenance"},
			{ID: "sil-mail", AggregatePrefix: "incident/", TargetID: "mail-a", Until: now.Add(time.Hour), Reason: "owner quiet"},
		},
	}
	if _, err := f.svc.UpdateRules(rules); err != nil {
		t.Fatal(err)
	}
	return f
}

// 发布时每个目标记录完整裁决：多个规则共同命中全部可查，硬/软原因可区分。
func TestPublishPersistsVersionedVerdictWithAllCauses(t *testing.T) {
	f := suppressedFixture(t)
	if _, err := f.svc.Publish(notice()); err != nil {
		t.Fatal(err)
	}
	snap, _ := f.svc.Snapshot()
	if snap.Rules.Version != 2 {
		t.Fatalf("rule version=%d", snap.Rules.Version)
	}
	mailID := "send-incident/42-v1-mail-a"
	d := snap.Deliveries[mailID]
	if d.State != model.DeliverySuppressed {
		t.Fatalf("mail state=%s", d.State)
	}
	explanation, err := f.svc.ExplainSuppression(mailID)
	if err != nil {
		t.Fatal(err)
	}
	if !explanation.HardBlocked || explanation.RuleVersion != 2 {
		t.Fatalf("explanation=%#v", explanation)
	}
	codes := map[string]bool{}
	for _, c := range explanation.Causes {
		code := c.Code
		if c.RuleID != "" {
			code += ":" + c.RuleID
		}
		codes[code] = true
	}
	for _, want := range []string{"below-minimum", "silenced:sil-global", "silenced:sil-mail"} {
		if !codes[want] {
			t.Fatalf("missing cause %s in %#v", want, codes)
		}
	}
	if explanation.Notice.Priority != 5 || explanation.Target.ID != "mail-a" {
		t.Fatal("verdict must snapshot notice and target facts")
	}

	// hook 目标同时命中通道封禁（硬）与全局静默（软）。
	hookExplanation, err := f.svc.ExplainSuppression("send-incident/42-v1-hook-a")
	if err != nil {
		t.Fatal(err)
	}
	hookCodes := map[string]bool{}
	for _, c := range hookExplanation.Causes {
		code := c.Code
		if c.RuleID != "" {
			code += ":" + c.RuleID
		}
		hookCodes[code] = true
	}
	if !hookCodes["kind-blocked"] || !hookCodes["silenced:sil-global"] {
		t.Fatalf("hook causes=%#v", hookCodes)
	}
}

// 只有静默（无硬禁止）的目标：到期后由 dispatch 惰性放行，以原载荷入队并投递，
// 裁决上留下放行轨迹，解释得清“后来为何放行”。
func TestSilenceExpiryReleasesWithOriginalPayload(t *testing.T) {
	f := setup(t)
	if err := f.svc.ConfigureTargets("ops", targets()[:1]); err != nil {
		t.Fatal(err)
	}
	now := f.manual.Now()
	if _, err := f.svc.UpdateRules(model.RuleSet{Silences: []model.Silence{{ID: "sil-1", AggregatePrefix: "incident/", Until: now.Add(time.Hour), Reason: "mute"}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.Publish(notice()); err != nil {
		t.Fatal(err)
	}
	mailID := "send-incident/42-v1-mail-a"
	snap, _ := f.svc.Snapshot()
	before := snap.Deliveries[mailID]
	if before.State != model.DeliverySuppressed || before.Payload.Digest == "" {
		t.Fatalf("precondition: %#v", before)
	}
	originalDigest := before.Payload.Digest

	// 静默期间 dispatch 不应投递它。
	if n, err := f.svc.Dispatch(context.Background(), 8); err != nil || n != 0 {
		t.Fatalf("dispatch during silence n=%d err=%v", n, err)
	}

	// 主动 reap 在到期前也不放行。
	res, err := f.svc.ReapSilences()
	if err != nil || len(res.Released) != 0 {
		t.Fatalf("early reap=%#v err=%v", res, err)
	}

	f.manual.Advance(2 * time.Hour)
	res, err = f.svc.ReapSilences()
	if err != nil || len(res.Released) != 1 || res.Released[0] != mailID {
		t.Fatalf("reap=%#v err=%v", res, err)
	}
	snap, _ = f.svc.Snapshot()
	after := snap.Deliveries[mailID]
	if after.State != model.DeliveryQueued || after.Payload.Digest != originalDigest {
		t.Fatalf("payload changed or not requeued: %#v", after)
	}
	explanation, _ := f.svc.ExplainSuppression(mailID)
	if explanation.ReleasedAt.IsZero() || len(explanation.ReleasedCauses) != 1 || explanation.ReleasedCauses[0] != "silenced:sil-1" {
		t.Fatalf("release trail=%#v", explanation)
	}

	// 放行后正常投递，回执载荷摘要与原载荷一致。
	if n, err := f.svc.Dispatch(context.Background(), 8); err != nil || n != 1 {
		t.Fatalf("dispatch after release n=%d err=%v", n, err)
	}
	snap, _ = f.svc.Snapshot()
	if snap.Deliveries[mailID].State != model.DeliveryDelivered {
		t.Fatalf("state=%s", snap.Deliveries[mailID].State)
	}
	for _, r := range snap.Receipts {
		if r.DeliveryID == mailID && r.PayloadDigest != originalDigest {
			t.Fatalf("receipt digest %s != original %s", r.PayloadDigest, originalDigest)
		}
	}
}

// 硬禁止 + 静默共同命中时，静默到期也不能放行。
func TestHardBlockSurvivesSilenceExpiry(t *testing.T) {
	f := suppressedFixture(t)
	if _, err := f.svc.Publish(notice()); err != nil {
		t.Fatal(err)
	}
	f.manual.Advance(3 * time.Hour)
	res, err := f.svc.ReapSilences()
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Released) != 0 || len(res.Retained) != 2 {
		t.Fatalf("reap=%#v", res)
	}
	snap, _ := f.svc.Snapshot()
	for _, d := range snap.Deliveries {
		if d.State != model.DeliverySuppressed {
			t.Fatalf("hard-blocked delivery changed state: %s", d.State)
		}
	}
}

// 规则更新只影响新裁决：旧 delivery 的历史裁决不被追溯改写，也不会因新规则放行。
func TestRuleUpdateDoesNotRewriteHistory(t *testing.T) {
	f := suppressedFixture(t)
	if _, err := f.svc.Publish(notice()); err != nil {
		t.Fatal(err)
	}
	mailID := "send-incident/42-v1-mail-a"
	before, _ := f.svc.ExplainSuppression(mailID)

	// 运维放宽规则到版本 2：无严重度门槛、清空静默与封禁。
	if _, err := f.svc.UpdateRules(model.RuleSet{}); err != nil {
		t.Fatal(err)
	}
	rules, _ := f.svc.CurrentRules()
	if rules.Version != 3 {
		t.Fatalf("new rule version=%d", rules.Version)
	}
	f.manual.Advance(3 * time.Hour)
	res, err := f.svc.ReapSilences()
	if err != nil {
		t.Fatal(err)
	}
	// 旧裁决含硬禁止 below-minimum，规则更新不能让它放行。
	if len(res.Released) != 0 {
		t.Fatalf("historical hard block leaked through rule update: %#v", res.Released)
	}
	after, _ := f.svc.ExplainSuppression(mailID)
	if after.RuleVersion != before.RuleVersion || len(after.Causes) != len(before.Causes) {
		t.Fatalf("historical verdict rewritten: before=%#v after=%#v", before, after)
	}

	// 同键新修订在新规则下产生新裁决并正常入队。
	next := notice()
	next.Revision = 2
	next.Locales = map[string]model.Content{"en": {Subject: "Disk alert updated", Body: "disk is full again"}}
	if _, err := f.svc.Publish(next); err != nil {
		t.Fatal(err)
	}
	snap, _ := f.svc.Snapshot()
	newID := "send-incident/42-v2-mail-a"
	if snap.Deliveries[newID].State != model.DeliveryQueued {
		t.Fatalf("new revision under relaxed rules state=%s", snap.Deliveries[newID].State)
	}
}

// 重启后到期处理与持续运行一致：用新服务实例重开同一快照，到期静默照样放行，
// 且不会产生重复裁决或重复投递。
func TestRestartReapsExpiredSilenceIdentically(t *testing.T) {
	f := setup(t)
	if err := f.svc.ConfigureTargets("ops", targets()[:1]); err != nil {
		t.Fatal(err)
	}
	now := f.manual.Now()
	if _, err := f.svc.UpdateRules(model.RuleSet{Silences: []model.Silence{{ID: "sil-1", AggregatePrefix: "incident/", Until: now.Add(time.Hour), Reason: "mute"}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.Publish(notice()); err != nil {
		t.Fatal(err)
	}
	mailID := "send-incident/42-v1-mail-a"

	f.manual.Advance(2 * time.Hour)
	store2, err := storage.Open(f.db, fault.New())
	if err != nil {
		t.Fatal(err)
	}
	channels := channel.NewRegistry()
	channels.Register(model.ChannelEmail, f.sink)
	svc2 := service.New(store2, channels, f.manual)

	// 新实例在 dispatch 内部完成与持续运行完全相同的到期扫描并投递。
	if n, err := svc2.Dispatch(context.Background(), 8); err != nil || n != 1 {
		t.Fatalf("restart dispatch n=%d err=%v", n, err)
	}
	snap, _ := svc2.Snapshot()
	if snap.Deliveries[mailID].State != model.DeliveryDelivered {
		t.Fatalf("state=%s", snap.Deliveries[mailID].State)
	}
	verdictCount := 0
	for _, v := range snap.Verdicts {
		if v.DeliveryID == mailID {
			verdictCount++
			if v.ReleasedAt.IsZero() {
				t.Fatal("release trail missing after restart")
			}
		}
	}
	if verdictCount != 1 {
		t.Fatalf("duplicate verdicts: %d", verdictCount)
	}
	// 再 dispatch 一次必须为空，回执只有一条。
	if n, err := svc2.Dispatch(context.Background(), 8); err != nil || n != 0 {
		t.Fatalf("duplicate dispatch n=%d err=%v", n, err)
	}
	receipts := 0
	for _, r := range snap.Receipts {
		if r.DeliveryID == mailID {
			receipts++
		}
	}
	if receipts != 1 {
		t.Fatalf("receipts=%d", receipts)
	}

	// 重启后再 reap 必须幂等：没有新的放行。
	res, err := svc2.ReapSilences()
	if err != nil || len(res.Released) != 0 {
		t.Fatalf("post-restart reap not idempotent: %#v err=%v", res, err)
	}
}

// 历史事件同时留下“为何未送”和“后来为何放行”的可审计轨迹。
func TestHistoryRecordsAdjudicationAndRelease(t *testing.T) {
	f := setup(t)
	if err := f.svc.ConfigureTargets("ops", targets()[:1]); err != nil {
		t.Fatal(err)
	}
	now := f.manual.Now()
	if _, err := f.svc.UpdateRules(model.RuleSet{Silences: []model.Silence{{ID: "sil-1", AggregatePrefix: "incident/", Until: now.Add(time.Hour), Reason: "mute"}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.Publish(notice()); err != nil {
		t.Fatal(err)
	}
	f.manual.Advance(2 * time.Hour)
	if _, err := f.svc.ReapSilences(); err != nil {
		t.Fatal(err)
	}
	events, err := f.svc.Timeline("incident/42")
	if err != nil {
		t.Fatal(err)
	}
	kinds := map[string]bool{}
	for _, e := range events {
		kinds[e.Kind] = true
	}
	if !kinds["suppression-adjudicated"] || !kinds["suppression-released"] {
		t.Fatalf("history kinds=%#v", kinds)
	}
}

func TestRejectInvalidSilenceRules(t *testing.T) {
	f := setup(t)
	now := f.manual.Now()
	if _, err := f.svc.UpdateRules(model.RuleSet{Silences: []model.Silence{{ID: "s1", AggregatePrefix: "incident/", Until: now.Add(-time.Hour), Reason: "past"}}}); err == nil {
		t.Fatal("expired silence must be rejected")
	}
	if _, err := f.svc.UpdateRules(model.RuleSet{Silences: []model.Silence{{ID: "s1", AggregatePrefix: "incident/", Until: now.Add(time.Hour)}, {ID: "s1", AggregatePrefix: "incident/", Until: now.Add(time.Hour)}}}); err == nil {
		t.Fatal("duplicate silence id must be rejected")
	}
}
