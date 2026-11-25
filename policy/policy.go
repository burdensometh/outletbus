package policy

import (
	"fmt"
	"sort"
	"strings"
	"time"

	"outletbus/model"
)

type SeverityRule struct {
	Minimum int `json:"minimum"`
}
type Silence struct {
	ID              string    `json:"id"`
	AggregatePrefix string    `json:"aggregate_prefix"`
	TargetID        string    `json:"target_id,omitempty"`
	Until           time.Time `json:"until"`
	Reason          string    `json:"reason"`
}
type RuleSet struct {
	Version      int64               `json:"version"`
	Severity     SeverityRule        `json:"severity"`
	Silences     []Silence           `json:"silences,omitempty"`
	BlockedKinds []model.ChannelKind `json:"blocked_kinds,omitempty"`
}
type Cause struct {
	Code      string    `json:"code"`
	RuleID    string    `json:"rule_id,omitempty"`
	Detail    string    `json:"detail"`
	ExpiresAt time.Time `json:"expires_at,omitempty"`
	Hard      bool      `json:"hard"`
}
type Decision struct {
	RuleVersion  int64     `json:"rule_version"`
	Suppressed   bool      `json:"suppressed"`
	Causes       []Cause   `json:"causes,omitempty"`
	ReevaluateAt time.Time `json:"reevaluate_at,omitempty"`
}

func Evaluate(rules RuleSet, notice model.SourceNotice, target model.Target, now time.Time) Decision {
	d := Decision{RuleVersion: rules.Version}
	if notice.Priority < rules.Severity.Minimum {
		d.Causes = append(d.Causes, Cause{Code: "below-minimum", Detail: fmt.Sprintf("priority %d is below %d", notice.Priority, rules.Severity.Minimum), Hard: true})
	}
	for _, kind := range rules.BlockedKinds {
		if kind == target.Kind {
			d.Causes = append(d.Causes, Cause{Code: "kind-blocked", Detail: string(kind), Hard: true})
		}
	}
	for _, silence := range rules.Silences {
		if !strings.HasPrefix(notice.AggregateKey, silence.AggregatePrefix) || silence.TargetID != "" && silence.TargetID != target.ID || !silence.Until.After(now) {
			continue
		}
		d.Causes = append(d.Causes, Cause{Code: "silenced", RuleID: silence.ID, Detail: silence.Reason, ExpiresAt: silence.Until})
		if d.ReevaluateAt.IsZero() || silence.Until.Before(d.ReevaluateAt) {
			d.ReevaluateAt = silence.Until
		}
	}
	sort.Slice(d.Causes, func(i, j int) bool {
		if d.Causes[i].Code == d.Causes[j].Code {
			return d.Causes[i].RuleID < d.Causes[j].RuleID
		}
		return d.Causes[i].Code < d.Causes[j].Code
	})
	d.Suppressed = len(d.Causes) > 0
	return d
}
