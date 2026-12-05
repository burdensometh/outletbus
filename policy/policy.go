package policy

import (
	"fmt"
	"sort"
	"strings"
	"time"

	"outletbus/model"
)

// Decision 是规则集对单个（通知，目标）组合的评估结果，只描述规则集自身
// （严重度、封禁通道、静默）命中的原因；路由层的目标事实原因在 adjudicator 中补充。
type Decision struct {
	RuleVersion  int64         `json:"rule_version"`
	Suppressed   bool          `json:"suppressed"`
	Causes       []model.Cause `json:"causes,omitempty"`
	ReevaluateAt time.Time     `json:"reevaluate_at,omitempty"`
}

// Evaluate 依据给定版本的规则集评估。评估是纯函数：同样的规则与事实必然得到
// 同样的原因列表，因此历史裁决可以脱离后续规则更新独立解释。
func Evaluate(rules model.RuleSet, notice model.SourceNotice, target model.Target, now time.Time) Decision {
	d := Decision{RuleVersion: rules.Version}
	if notice.Priority < rules.Severity.Minimum {
		d.Causes = append(d.Causes, model.Cause{Code: "below-minimum", Detail: fmt.Sprintf("priority %d is below %d", notice.Priority, rules.Severity.Minimum), Hard: true})
	}
	for _, kind := range rules.BlockedKinds {
		if kind == target.Kind {
			d.Causes = append(d.Causes, model.Cause{Code: "kind-blocked", Detail: string(kind), Hard: true})
		}
	}
	for _, silence := range rules.Silences {
		if !strings.HasPrefix(notice.AggregateKey, silence.AggregatePrefix) || silence.TargetID != "" && silence.TargetID != target.ID || !silence.Until.After(now) {
			continue
		}
		d.Causes = append(d.Causes, model.Cause{Code: "silenced", RuleID: silence.ID, Detail: silence.Reason, ExpiresAt: silence.Until, Hard: false})
		if d.ReevaluateAt.IsZero() || silence.Until.Before(d.ReevaluateAt) {
			d.ReevaluateAt = silence.Until
		}
	}
	sort.SliceStable(d.Causes, func(i, j int) bool {
		if d.Causes[i].Code == d.Causes[j].Code {
			return d.Causes[i].RuleID < d.Causes[j].RuleID
		}
		return d.Causes[i].Code < d.Causes[j].Code
	})
	d.Suppressed = len(d.Causes) > 0
	return d
}
