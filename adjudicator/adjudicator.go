// Package adjudicator 产出并持久化版本化的抑制裁决。
//
// 裁决（Verdict）是针对单条 delivery 的不可变事实：记录命中的全部规则、
// 裁决时刻的规则版本、通知事实与目标事实。硬禁止（Hard）只能由新通知产生的
// 新裁决解除；可过期静默（非 Hard）到期后由 Reap 放行。放行只在原裁决上
// 追加释放轨迹，绝不重算载荷，也不被后续规则更新追溯改写。
package adjudicator

import (
	"fmt"
	"sort"
	"time"

	"outletbus/model"
	"outletbus/policy"
)

type Adjudicator struct{}

func New() *Adjudicator { return &Adjudicator{} }

// Adjudicate 为一条待建 delivery 生成裁决。rules 是当前生效的规则集（带版本）；
// 评估只读取传入的规则与事实快照，不依赖任何可变外部状态。
// 裁决与 delivery 一一对应，ID 直接由 delivery ID 派生。
func (a *Adjudicator) Adjudicate(rules model.RuleSet, notice model.SourceNotice, target model.Target, deliveryID string, now time.Time) model.Verdict {
	now = now.UTC()
	v := model.Verdict{
		ID:          verdictID(deliveryID),
		DeliveryID:  deliveryID,
		RuleVersion: rules.Version,
		Notice: model.NoticeFacts{
			NoticeID:       notice.ID,
			AggregateKey:   notice.AggregateKey,
			Revision:       notice.Revision,
			Priority:       notice.Priority,
			RequestedKinds: append([]model.ChannelKind(nil), notice.RequestedKinds...),
			OccurredAt:     notice.OccurredAt,
		},
		Target:    target,
		DecidedAt: now,
	}

	// 目标事实产生的硬禁止原因（目标停用、级别不足、通道未请求在此结构化）。
	requested := map[model.ChannelKind]bool{}
	for _, kind := range notice.RequestedKinds {
		requested[kind] = true
	}
	switch {
	case !target.Enabled:
		v.Causes = append(v.Causes, model.Cause{Code: "target-disabled", Detail: fmt.Sprintf("target %s is disabled", target.ID), Hard: true})
	case notice.Priority < target.MinLevel:
		v.Causes = append(v.Causes, model.Cause{Code: "below-target-minimum", Detail: fmt.Sprintf("priority %d is below target minimum %d", notice.Priority, target.MinLevel), Hard: true})
	case len(requested) > 0 && !requested[target.Kind]:
		v.Causes = append(v.Causes, model.Cause{Code: "channel-not-requested", Detail: string(target.Kind), Hard: true})
	}

	// 规则集原因：严重度、封禁通道为硬禁止，静默为可过期软原因。
	d := policy.Evaluate(rules, notice, target, now)
	v.Causes = append(v.Causes, d.Causes...)
	v.ReevaluateAt = d.ReevaluateAt

	sort.SliceStable(v.Causes, func(i, j int) bool {
		if v.Causes[i].Hard != v.Causes[j].Hard {
			return v.Causes[i].Hard // 硬禁止排在前面，便于运维先看阻断项
		}
		if v.Causes[i].Code == v.Causes[j].Code {
			return v.Causes[i].RuleID < v.Causes[j].RuleID
		}
		return v.Causes[i].Code < v.Causes[j].Code
	})
	v.Suppressed = len(v.Causes) > 0
	for _, c := range v.Causes {
		if c.Hard {
			v.HardBlocked = true
			break
		}
	}
	return v
}

// ReapResult 描述一次到期扫描的结果。Released 是本次放行的 delivery ID 列表，
// Retained 是仍被抑制的 delivery ID 及其继续抑制的原因。
type ReapResult struct {
	Released []string            `json:"released"`
	Retained map[string][]string `json:"retained"`
}

// Reap 扫描所有处于 suppressed 且仍持有裁决的 delivery。
//
// 放行判据完全来自持久化的历史裁决，不重新套用当前规则：
//   - 裁决含任一仍成立的硬禁止：继续抑制；
//   - 存在未到期的可过期静默：继续抑制，ReevaluateAt 保持为最近的到期时刻；
//   - 没有硬禁止、且所有软原因都已到期：放行，原 delivery 以原载荷重新入队。
//
// 因此规则更新不会追溯历史裁决，重启后重跑本函数与持续运行的结果逐字节一致。
func (a *Adjudicator) Reap(snapshot *model.Snapshot, now time.Time) ReapResult {
	now = now.UTC()
	res := ReapResult{Retained: map[string][]string{}}
	ids := make([]string, 0, len(snapshot.Verdicts))
	for id := range snapshot.Verdicts {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		v := snapshot.Verdicts[id]
		d, ok := snapshot.Deliveries[v.DeliveryID]
		if !ok || d.State != model.DeliverySuppressed || !v.ReleasedAt.IsZero() {
			continue
		}
		activeHard := []string{}
		activeSoft := []model.Cause{}
		for _, c := range v.Causes {
			if c.Hard {
				activeHard = append(activeHard, causeCode(c))
				continue
			}
			if c.ExpiresAt.After(now) {
				activeSoft = append(activeSoft, c)
			}
		}
		if len(activeHard) > 0 {
			res.Retained[d.ID] = append(activeHard, softCodes(activeSoft)...)
			continue
		}
		if len(activeSoft) > 0 {
			res.Retained[d.ID] = softCodes(activeSoft)
			earliest := activeSoft[0].ExpiresAt
			for _, c := range activeSoft[1:] {
				if c.ExpiresAt.Before(earliest) {
					earliest = c.ExpiresAt
				}
			}
			v.ReevaluateAt = earliest
			snapshot.Verdicts[id] = v
			continue
		}
		// 所有软原因均已到期且无硬禁止：用原载荷重新入队，绝不重算新载荷。
		expired := []string{}
		for _, c := range v.Causes {
			expired = append(expired, causeCode(c))
		}
		sort.Strings(expired)
		v.ReleasedAt = now
		v.ReleaseReason = "all expirable silences elapsed without an active hard block"
		v.ReleasedCauses = expired
		v.ReevaluateAt = time.Time{}
		snapshot.Verdicts[id] = v

		d.State = model.DeliveryQueued
		d.LeaseToken = ""
		d.LeaseUntil = time.Time{}
		d.NextAttemptAt = time.Time{}
		d.UpdatedAt = now
		d.LastError = ""
		snapshot.Deliveries[d.ID] = d
		res.Released = append(res.Released, d.ID)
	}
	sort.Strings(res.Released)
	return res
}

// SuppressionExplanation 解释一个目标为何未送、以及后来为何放行。
type SuppressionExplanation struct {
	DeliveryID     string            `json:"delivery_id"`
	TargetID       string            `json:"target_id"`
	State          DeliveryState     `json:"state"`
	RuleVersion    int64             `json:"rule_version"`
	Suppressed     bool              `json:"suppressed"`
	HardBlocked    bool              `json:"hard_blocked"`
	Causes         []model.Cause     `json:"causes"`
	ReevaluateAt   time.Time         `json:"reevaluate_at,omitempty"`
	DecidedAt      time.Time         `json:"decided_at"`
	ReleasedAt     time.Time         `json:"released_at,omitempty"`
	ReleaseReason  string            `json:"release_reason,omitempty"`
	ReleasedCauses []string          `json:"released_causes,omitempty"`
	Notice         model.NoticeFacts `json:"notice"`
	Target         model.Target      `json:"target"`
}

// DeliveryState 复用 model 的投递状态枚举，避免解释结构与队列状态分叉。
type DeliveryState = model.DeliveryState

// Explain 返回一条 delivery 的完整抑制解释；没有裁决的 delivery 返回 false。
func Explain(snapshot model.Snapshot, deliveryID string) (SuppressionExplanation, bool) {
	v, ok := findVerdict(snapshot, deliveryID)
	if !ok {
		return SuppressionExplanation{}, false
	}
	d := snapshot.Deliveries[deliveryID]
	return SuppressionExplanation{
		DeliveryID:     deliveryID,
		TargetID:       v.Target.ID,
		State:          d.State,
		RuleVersion:    v.RuleVersion,
		Suppressed:     v.Suppressed,
		HardBlocked:    v.HardBlocked,
		Causes:         append([]model.Cause(nil), v.Causes...),
		ReevaluateAt:   v.ReevaluateAt,
		DecidedAt:      v.DecidedAt,
		ReleasedAt:     v.ReleasedAt,
		ReleaseReason:  v.ReleaseReason,
		ReleasedCauses: append([]string(nil), v.ReleasedCauses...),
		Notice:         v.Notice,
		Target:         v.Target,
	}, true
}

// ExplainAggregate 返回某聚合下全部抑制裁决的解释，按 delivery ID 排序。
// 只返回真正被抑制过的 delivery（含已放行的），普通未抑制投递不产生裁决。
func ExplainAggregate(snapshot model.Snapshot, aggregateKey string) []SuppressionExplanation {
	ids := make([]string, 0, len(snapshot.Verdicts))
	for _, v := range snapshot.Verdicts {
		if v.Notice.AggregateKey == aggregateKey {
			ids = append(ids, v.DeliveryID)
		}
	}
	sort.Strings(ids)
	out := make([]SuppressionExplanation, 0, len(ids))
	for _, id := range ids {
		if e, ok := Explain(snapshot, id); ok {
			out = append(out, e)
		}
	}
	return out
}

func findVerdict(snapshot model.Snapshot, deliveryID string) (model.Verdict, bool) {
	for _, v := range snapshot.Verdicts {
		if v.DeliveryID == deliveryID {
			return v, true
		}
	}
	return model.Verdict{}, false
}

func verdictID(deliveryID string) string {
	return fmt.Sprintf("verdict-%s", deliveryID)
}

func causeCode(c model.Cause) string {
	if c.RuleID != "" {
		return c.Code + ":" + c.RuleID
	}
	return c.Code
}

func softCodes(causes []model.Cause) []string {
	out := make([]string, 0, len(causes))
	for _, c := range causes {
		out = append(out, causeCode(c))
	}
	return out
}
