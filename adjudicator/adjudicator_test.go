package adjudicator_test

import (
	"testing"
	"time"

	"outletbus/adjudicator"
	"outletbus/model"
)

func baseNotice() model.SourceNotice {
	return model.SourceNotice{ID: "n-1", AggregateKey: "incident/42", Revision: 1, Audience: "ops", Priority: 5, RequestedKinds: []model.ChannelKind{model.ChannelEmail, model.ChannelWebhook}, OccurredAt: time.Date(2026, 11, 30, 9, 0, 0, 0, time.UTC), State: model.NoticeOpen}
}

func baseTarget() model.Target {
	return model.Target{ID: "mail-a", Kind: model.ChannelEmail, Address: "a@example.test", Locale: "zh", Enabled: true, MinLevel: 0}
}

func rules(now time.Time) model.RuleSet {
	return model.RuleSet{
		Version:      7,
		Severity:     model.SeverityRule{Minimum: 8},
		BlockedKinds: []model.ChannelKind{model.ChannelWebhook},
		Silences: []model.Silence{
			{ID: "sil-global", AggregatePrefix: "incident/", Until: now.Add(time.Hour), Reason: "maintenance window"},
			{ID: "sil-mail", AggregatePrefix: "incident/", TargetID: "mail-a", Until: now.Add(30 * time.Minute), Reason: "owner quiet hours"},
		},
	}
}

// 裁决必须记录同时命中的全部规则（硬禁止 + 可过期静默）以及所用事实和规则版本。
func TestAdjudicateRecordsAllHitsAndFacts(t *testing.T) {
	now := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	a := adjudicator.New()
	v := a.Adjudicate(rules(now), baseNotice(), baseTarget(), "send-incident/42-v1-mail-a", now)

	if !v.Suppressed || v.RuleVersion != 7 {
		t.Fatalf("verdict=%#v", v)
	}
	if v.HardBlocked != true {
		t.Fatal("severity minimum must be a hard block")
	}
	wantCodes := map[string]bool{"below-minimum": false, "silenced:sil-global": false, "silenced:sil-mail": false}
	hard, soft := 0, 0
	for _, c := range v.Causes {
		code := c.Code
		if c.RuleID != "" {
			code += ":" + c.RuleID
		}
		if _, ok := wantCodes[code]; !ok {
			t.Fatalf("unexpected cause %s", code)
		}
		wantCodes[code] = true
		if c.Hard {
			hard++
		} else {
			soft++
			if c.ExpiresAt.IsZero() {
				t.Fatalf("soft cause %s must carry expiry", code)
			}
		}
	}
	for code, seen := range wantCodes {
		if !seen {
			t.Fatalf("missing cause %s", code)
		}
	}
	if hard != 1 || soft != 2 {
		t.Fatalf("want 1 hard and 2 soft causes, got %d/%d", hard, soft)
	}
	if !v.ReevaluateAt.Equal(now.Add(30 * time.Minute)) {
		t.Fatalf("reevaluate at %v", v.ReevaluateAt)
	}
	if v.Notice.NoticeID != "n-1" || v.Notice.Priority != 5 || v.Target.ID != "mail-a" {
		t.Fatalf("facts not snapshotted: %#v %#v", v.Notice, v.Target)
	}
	if v.DecidedAt != now {
		t.Fatalf("decided at %v", v.DecidedAt)
	}
}

// 路由层的目标事实原因同样进入裁决，并且是硬禁止。
func TestAdjudicateIncludesTargetFactHardCauses(t *testing.T) {
	now := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	a := adjudicator.New()
	disabled := baseTarget()
	disabled.Enabled = false
	v := a.Adjudicate(model.RuleSet{Version: 1}, baseNotice(), disabled, "d1", now)
	if !v.HardBlocked || len(v.Causes) != 1 || v.Causes[0].Code != "target-disabled" {
		t.Fatalf("verdict=%#v", v)
	}

	highMin := baseTarget()
	highMin.MinLevel = 9
	v = a.Adjudicate(model.RuleSet{Version: 1}, baseNotice(), highMin, "d2", now)
	if len(v.Causes) != 1 || v.Causes[0].Code != "below-target-minimum" || !v.Causes[0].Hard {
		t.Fatalf("verdict=%#v", v)
	}

	hook := model.Target{ID: "hook-a", Kind: model.ChannelWebhook, Address: "http://127.0.0.1/hook", Enabled: true}
	notice := baseNotice()
	notice.RequestedKinds = []model.ChannelKind{model.ChannelEmail}
	v = a.Adjudicate(model.RuleSet{Version: 1}, notice, hook, "d3", now)
	if len(v.Causes) != 1 || v.Causes[0].Code != "channel-not-requested" {
		t.Fatalf("verdict=%#v", v)
	}
}

// 纯静默（无硬禁止）到期后放行；放行不重算载荷，只把原 delivery 重新入队。
func TestReapReleasesWhenOnlySilencesExpireAndKeepsPayload(t *testing.T) {
	t0 := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	a := adjudicator.New()
	softRules := model.RuleSet{Version: 2, Silences: []model.Silence{{ID: "sil-1", AggregatePrefix: "incident/", Until: t0.Add(time.Hour), Reason: "mute"}}}
	v := a.Adjudicate(softRules, baseNotice(), baseTarget(), "send-incident/42-v1-mail-a", t0)
	if v.HardBlocked {
		t.Fatal("silence-only verdict must not be hard blocked")
	}
	digest := "payload-digest-xyz"
	snap := model.NewSnapshot()
	snap.Verdicts[v.ID] = v
	snap.Deliveries[v.DeliveryID] = model.Delivery{ID: v.DeliveryID, AggregateKey: "incident/42", AggregateVersion: 1, Target: baseTarget(), State: model.DeliverySuppressed, Payload: model.Payload{AggregateKey: "incident/42", Version: 1, Digest: digest}, CreatedAt: t0, UpdatedAt: t0, LastError: "silenced:sil-1"}

	// 到期前扫描：继续抑制。
	before := a.Reap(&snap, t0.Add(30*time.Minute))
	if len(before.Released) != 0 || snap.Deliveries[v.DeliveryID].State != model.DeliverySuppressed {
		t.Fatalf("premature release: %#v", before)
	}

	// 到期后扫描：以原载荷重新入队。
	after := a.Reap(&snap, t0.Add(2*time.Hour))
	if len(after.Released) != 1 || after.Released[0] != v.DeliveryID {
		t.Fatalf("release result=%#v", after)
	}
	d := snap.Deliveries[v.DeliveryID]
	if d.State != model.DeliveryQueued {
		t.Fatalf("state=%s", d.State)
	}
	if d.Payload.Digest != digest || d.Payload.Version != 1 {
		t.Fatalf("payload was recomputed: %#v", d.Payload)
	}
	if !d.NextAttemptAt.IsZero() || d.LeaseToken != "" {
		t.Fatal("released delivery must be a clean queue entry")
	}
	got := snap.Verdicts[v.ID]
	if got.ReleasedAt.IsZero() || got.ReleaseReason == "" || len(got.ReleasedCauses) != 1 || got.ReleasedCauses[0] != "silenced:sil-1" {
		t.Fatalf("release trail missing: %#v", got)
	}
	// 原始原因列表必须保持不变，规则历史不被改写。
	if len(got.Causes) != 1 || got.Causes[0].RuleID != "sil-1" {
		t.Fatalf("historical causes rewritten: %#v", got.Causes)
	}
}

// 同时命中硬禁止和静默：静默到期后仍被硬禁止挡住，绝不放行。
func TestReapRetainsHardBlockAfterSilenceExpiry(t *testing.T) {
	t0 := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	a := adjudicator.New()
	v := a.Adjudicate(rules(t0), baseNotice(), baseTarget(), "send-incident/42-v1-mail-a", t0)
	snap := model.NewSnapshot()
	snap.Verdicts[v.ID] = v
	snap.Deliveries[v.DeliveryID] = model.Delivery{ID: v.DeliveryID, State: model.DeliverySuppressed, Payload: model.Payload{Digest: "dig"}, Target: baseTarget()}

	res := a.Reap(&snap, t0.Add(2*time.Hour))
	if len(res.Released) != 0 {
		t.Fatalf("hard block must not be released: %#v", res.Released)
	}
	if d := snap.Deliveries[v.DeliveryID]; d.State != model.DeliverySuppressed {
		t.Fatalf("state changed to %s", d.State)
	}
	retained, ok := res.Retained[v.DeliveryID]
	if !ok {
		t.Fatal("retained reason missing")
	}
	foundHard := false
	for _, code := range retained {
		if code == "below-minimum" {
			foundHard = true
		}
	}
	if !foundHard {
		t.Fatalf("retained reasons lack hard cause: %#v", retained)
	}
	if !snap.Verdicts[v.ID].ReleasedAt.IsZero() {
		t.Fatal("hard-blocked verdict must never carry a release trail")
	}
}

// 多条静默错期到期：只到期一条时仍抑制，ReevaluateAt 跟随最近未到期时刻；
// 全部到期才放行。
func TestReapHandlesStaggeredSilenceExpiry(t *testing.T) {
	t0 := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	a := adjudicator.New()
	softRules := model.RuleSet{Version: 1, Silences: []model.Silence{
		{ID: "short", AggregatePrefix: "incident/", Until: t0.Add(30 * time.Minute), Reason: "r1"},
		{ID: "long", AggregatePrefix: "incident/", Until: t0.Add(2 * time.Hour), Reason: "r2"},
	}}
	v := a.Adjudicate(softRules, baseNotice(), baseTarget(), "d1", t0)
	snap := model.NewSnapshot()
	snap.Verdicts[v.ID] = v
	snap.Deliveries[v.DeliveryID] = model.Delivery{ID: v.DeliveryID, State: model.DeliverySuppressed, Target: baseTarget()}

	first := a.Reap(&snap, t0.Add(time.Hour))
	if len(first.Released) != 0 {
		t.Fatal("long silence still active")
	}
	if got := snap.Verdicts[v.ID].ReevaluateAt; !got.Equal(t0.Add(2 * time.Hour)) {
		t.Fatalf("reevaluate=%v", got)
	}
	second := a.Reap(&snap, t0.Add(3*time.Hour))
	if len(second.Released) != 1 {
		t.Fatalf("want release after all silences expire: %#v", second)
	}
}

// Reap 是纯函数：对同一快照重复执行幂等，重启后重跑与持续运行一致。
func TestReapIsIdempotentAndDeterministic(t *testing.T) {
	t0 := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	a := adjudicator.New()
	softRules := model.RuleSet{Version: 1, Silences: []model.Silence{{ID: "sil-1", AggregatePrefix: "incident/", Until: t0.Add(time.Hour), Reason: "mute"}}}
	v := a.Adjudicate(softRules, baseNotice(), baseTarget(), "d1", t0)
	snap := model.NewSnapshot()
	snap.Verdicts[v.ID] = v
	snap.Deliveries[v.DeliveryID] = model.Delivery{ID: v.DeliveryID, State: model.DeliverySuppressed, Target: baseTarget()}

	first := a.Reap(&snap, t0.Add(2*time.Hour))
	second := a.Reap(&snap, t0.Add(3*time.Hour))
	if len(first.Released) != 1 || len(second.Released) != 0 {
		t.Fatalf("repeat reap not idempotent: %#v %#v", first, second)
	}
	// 已放行（非 suppressed）的 delivery 不会被再次处理。
	if snap.Deliveries[v.DeliveryID].State != model.DeliveryQueued {
		t.Fatalf("state=%s", snap.Deliveries[v.DeliveryID].State)
	}
}

// 规则更新不改写历史裁决：用新版本规则重新构造的场景里，旧裁决仍按旧事实解释。
func TestHistoricalVerdictSurvivesRuleChange(t *testing.T) {
	t0 := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	a := adjudicator.New()
	oldRules := model.RuleSet{Version: 1, Severity: model.SeverityRule{Minimum: 8}}
	old := a.Adjudicate(oldRules, baseNotice(), baseTarget(), "d-old", t0)
	newRules := model.RuleSet{Version: 2, Severity: model.SeverityRule{Minimum: 1}}
	fresh := a.Adjudicate(newRules, baseNotice(), baseTarget(), "d-new", t0)

	if old.RuleVersion != 1 || !old.HardBlocked {
		t.Fatalf("old verdict mutated semantics: %#v", old)
	}
	if fresh.RuleVersion != 2 || fresh.Suppressed {
		t.Fatalf("new verdict should pass under v2 rules: %#v", fresh)
	}
}

func TestExplainReportsWhyBlockedAndWhyReleased(t *testing.T) {
	t0 := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	a := adjudicator.New()
	softRules := model.RuleSet{Version: 4, Silences: []model.Silence{{ID: "sil-1", AggregatePrefix: "incident/", Until: t0.Add(time.Hour), Reason: "mute"}}}
	v := a.Adjudicate(softRules, baseNotice(), baseTarget(), "d1", t0)
	snap := model.NewSnapshot()
	snap.Verdicts[v.ID] = v
	snap.Deliveries[v.DeliveryID] = model.Delivery{ID: v.DeliveryID, State: model.DeliverySuppressed, Target: baseTarget()}

	blocked, ok := adjudicator.Explain(snap, "d1")
	if !ok || !blocked.Suppressed || blocked.HardBlocked || blocked.RuleVersion != 4 || len(blocked.Causes) != 1 {
		t.Fatalf("blocked explanation=%#v ok=%v", blocked, ok)
	}
	if blocked.Notice.AggregateKey != "incident/42" || blocked.Target.ID != "mail-a" {
		t.Fatal("explanation must carry the facts used at adjudication")
	}

	a.Reap(&snap, t0.Add(2*time.Hour))
	released, ok := adjudicator.Explain(snap, "d1")
	if !ok || released.State != model.DeliveryQueued || released.ReleasedAt.IsZero() {
		t.Fatalf("released explanation=%#v", released)
	}
	if len(released.ReleasedCauses) != 1 || released.ReleasedCauses[0] != "silenced:sil-1" {
		t.Fatalf("release causes=%#v", released.ReleasedCauses)
	}
	if _, ok := adjudicator.Explain(snap, "missing"); ok {
		t.Fatal("unknown delivery must not produce an explanation")
	}

	list := adjudicator.ExplainAggregate(snap, "incident/42")
	if len(list) != 1 || list[0].DeliveryID != "d1" {
		t.Fatalf("aggregate explanations=%#v", list)
	}
}
