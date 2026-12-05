package policy_test

import (
	"outletbus/model"
	"outletbus/policy"
	"testing"
	"time"
)

func TestCollectsAllCausesAndExpiry(t *testing.T) {
	now := time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC)
	rules := model.RuleSet{Version: 3, Severity: model.SeverityRule{Minimum: 8}, BlockedKinds: []model.ChannelKind{model.ChannelEmail}, Silences: []model.Silence{{ID: "s2", AggregatePrefix: "incident/", Until: now.Add(time.Hour), Reason: "maintenance"}, {ID: "s1", AggregatePrefix: "incident/", TargetID: "mail", Until: now.Add(30 * time.Minute), Reason: "owner"}}}
	d := policy.Evaluate(rules, model.SourceNotice{AggregateKey: "incident/1", Priority: 5}, model.Target{ID: "mail", Kind: model.ChannelEmail}, now)
	if !d.Suppressed || len(d.Causes) != 4 {
		t.Fatalf("decision=%#v", d)
	}
	if !d.ReevaluateAt.Equal(now.Add(30 * time.Minute)) {
		t.Fatal(d.ReevaluateAt)
	}
}

func TestExpiredSilenceDropsOffAndHardCausesRemain(t *testing.T) {
	now := time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC)
	rules := model.RuleSet{Version: 1, Severity: model.SeverityRule{Minimum: 8}, Silences: []model.Silence{{ID: "s1", AggregatePrefix: "incident/", Until: now.Add(-time.Minute), Reason: "maintenance"}}}
	d := policy.Evaluate(rules, model.SourceNotice{AggregateKey: "incident/1", Priority: 5}, model.Target{ID: "mail", Kind: model.ChannelEmail}, now)
	if !d.Suppressed || len(d.Causes) != 1 || !d.Causes[0].Hard {
		t.Fatalf("want only hard cause, got %#v", d)
	}
	if !d.ReevaluateAt.IsZero() {
		t.Fatalf("no live silence should schedule reevaluation: %#v", d.ReevaluateAt)
	}
}
