package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"time"

	"outletbus/adjudicator"
	"outletbus/aggregate"
	"outletbus/channel"
	"outletbus/clock"
	"outletbus/delivery"
	"outletbus/history"
	"outletbus/model"
	"outletbus/receipt"
	"outletbus/reconcile"
	"outletbus/retract"
	"outletbus/storage"
)

type Service struct {
	store       *storage.Store
	aggregates  *aggregate.Engine
	adjudicator *adjudicator.Adjudicator
	queue       *delivery.Queue
	ledger      *receipt.Ledger
	channels    *channel.Registry
	clock       clock.Clock
}

func New(store *storage.Store, channels *channel.Registry, c clock.Clock) *Service {
	if c == nil {
		c = clock.Real{}
	}
	return &Service{store: store, aggregates: aggregate.New(aggregate.Policy{DefaultLocale: "en", MaxNotices: 100}), adjudicator: adjudicator.New(), queue: delivery.New(), ledger: receipt.New(), channels: channels, clock: c}
}

func (s *Service) ConfigureTargets(audience string, targets []model.Target) error {
	return s.store.Update(func(snapshot *model.Snapshot) error {
		seen := map[string]bool{}
		for _, target := range targets {
			if target.ID == "" || target.Address == "" {
				return fmt.Errorf("target id and address are required")
			}
			if seen[target.ID] {
				return fmt.Errorf("duplicate target %s", target.ID)
			}
			seen[target.ID] = true
		}
		snapshot.Targets[audience] = append([]model.Target(nil), targets...)
		return nil
	})
}

// UpdateRules 用新规则集替换当前规则，并单调递增规则版本。新版本只影响此后
// 产生的裁决；已持久化的历史裁决保留各自命中时的规则版本与原因，不被改写。
func (s *Service) UpdateRules(rules model.RuleSet) (model.RuleSet, error) {
	now := s.clock.Now()
	var result model.RuleSet
	err := s.store.Update(func(snapshot *model.Snapshot) error {
		if len(rules.Silences) > 0 {
			seen := map[string]bool{}
			for _, silence := range rules.Silences {
				if silence.ID == "" || silence.AggregatePrefix == "" {
					return fmt.Errorf("silence requires id and aggregate_prefix")
				}
				if seen[silence.ID] {
					return fmt.Errorf("duplicate silence id %s", silence.ID)
				}
				seen[silence.ID] = true
				if !silence.Until.After(now) {
					return fmt.Errorf("silence %s must expire in the future", silence.ID)
				}
			}
		}
		rules.Version = snapshot.Rules.Version + 1
		rules.UpdatedAt = now
		snapshot.Rules = rules
		history.Append(snapshot, model.HistoryEvent{Kind: "rules-updated", At: now, Attributes: map[string]string{"version": fmt.Sprint(rules.Version), "silences": fmt.Sprint(len(rules.Silences)), "blocked_kinds": fmt.Sprint(len(rules.BlockedKinds)), "severity_minimum": fmt.Sprint(rules.Severity.Minimum)}})
		result = rules
		return nil
	})
	return result, err
}

func (s *Service) CurrentRules() (model.RuleSet, error) {
	snapshot, err := s.store.Load()
	if err != nil {
		return model.RuleSet{}, err
	}
	return snapshot.Rules, nil
}

func (s *Service) Publish(notice model.SourceNotice) (model.Aggregate, error) {
	now := s.clock.Now()
	var result model.Aggregate
	err := s.store.Update(func(snapshot *model.Snapshot) error {
		if old, ok := snapshot.Notices[notice.ID]; ok && old.Revision >= notice.Revision {
			return fmt.Errorf("stale notice revision")
		}
		current := snapshot.Aggregates[notice.AggregateKey]
		next, err := s.aggregates.Merge(current, notice, now)
		if err != nil {
			return err
		}
		targets := snapshot.Targets[notice.Audience]
		snapshot.Notices[notice.ID] = notice
		snapshot.Aggregates[next.Key] = next
		for _, target := range targets {
			id := deliveryID(next.Key, next.Version, target.ID, "send")
			content, locale, renderErr := s.aggregates.Render(next, target.Locale)
			if renderErr != nil {
				return renderErr
			}
			payload := model.Payload{AggregateKey: next.Key, Version: next.Version, Locale: locale, Subject: content.Subject, Body: content.Body, Media: clone(next.Media)}
			payload.Digest = payloadDigest(payload)

			verdict := s.adjudicator.Adjudicate(snapshot.Rules, notice, target, id, now)
			d := model.Delivery{ID: id, AggregateKey: next.Key, AggregateVersion: next.Version, Target: target, Payload: payload, CreatedAt: now, UpdatedAt: now}
			if verdict.Suppressed {
				d.State = model.DeliverySuppressed
				d.LastError = joinReasons(verdict.Reasons())
			} else {
				d.State = model.DeliveryQueued
			}
			if _, err = s.queue.Enqueue(snapshot, d); err != nil {
				return err
			}
			snapshot.Verdicts[verdict.ID] = verdict
			if verdict.Suppressed {
				attrs := map[string]string{"version": fmt.Sprint(verdict.RuleVersion), "hard": fmt.Sprint(verdict.HardBlocked), "causes": joinReasons(verdict.Reasons())}
				if !verdict.ReevaluateAt.IsZero() {
					attrs["reevaluate_at"] = verdict.ReevaluateAt.UTC().Format(time.RFC3339)
				}
				history.Append(snapshot, model.HistoryEvent{Kind: "suppression-adjudicated", AggregateKey: next.Key, DeliveryID: id, At: now, Attributes: attrs})
			}
		}
		history.Append(snapshot, model.HistoryEvent{Kind: "notice-published", NoticeID: notice.ID, AggregateKey: next.Key, At: now, Attributes: map[string]string{"version": fmt.Sprint(next.Version)}})
		result = next
		return nil
	})
	return result, err
}

func (s *Service) Retract(noticeID, reason string) (model.Aggregate, error) {
	now := s.clock.Now()
	var result model.Aggregate
	err := s.store.Update(func(snapshot *model.Snapshot) error {
		notice, ok := snapshot.Notices[noticeID]
		if !ok {
			return fmt.Errorf("unknown notice")
		}
		next, err := s.aggregates.Retract(snapshot.Aggregates[notice.AggregateKey], noticeID, reason, now)
		if err != nil {
			return err
		}
		notice.State = model.NoticeRetracted
		notice.RetractReason = reason
		snapshot.Notices[noticeID] = notice
		snapshot.Aggregates[next.Key] = next
		plan := retract.Build(*snapshot, next, reason, now)
		for _, id := range plan.Cancel {
			_, _ = s.queue.Cancel(snapshot, id, now)
		}
		for _, d := range plan.Retract {
			if _, err = s.queue.Enqueue(snapshot, d); err != nil {
				return err
			}
		}
		history.Append(snapshot, model.HistoryEvent{Kind: "notice-retracted", NoticeID: noticeID, AggregateKey: next.Key, At: now, Attributes: map[string]string{"reason": reason, "cancelled": fmt.Sprint(len(plan.Cancel)), "retractions": fmt.Sprint(len(plan.Retract))}})
		result = next
		return nil
	})
	return result, err
}

// ReapSilences 主动执行一次静默到期扫描，返回放行与继续抑制的 delivery。
// 它与 Dispatch 内部的扫描调用同一个纯函数，因此手动触发、调度触发和重启后
// 触发对同一快照状态产生完全一致的结果。
func (s *Service) ReapSilences() (adjudicator.ReapResult, error) {
	now := s.clock.Now()
	res := adjudicator.ReapResult{}
	err := s.store.Update(func(snapshot *model.Snapshot) error {
		res = s.adjudicator.Reap(snapshot, now)
		for _, id := range res.Released {
			d := snapshot.Deliveries[id]
			history.Append(snapshot, model.HistoryEvent{Kind: "suppression-released", AggregateKey: d.AggregateKey, DeliveryID: id, At: now, Attributes: map[string]string{"reason": "silence-elapsed", "rule_version": fmt.Sprint(verdictOf(snapshot, id).RuleVersion)}})
		}
		return nil
	})
	return res, err
}

func (s *Service) Dispatch(ctx context.Context, limit int) (int, error) {
	if limit <= 0 {
		limit = 16
	}
	now := s.clock.Now()
	claimed := []model.Delivery{}
	if err := s.store.Update(func(snapshot *model.Snapshot) error {
		// 到期扫描在同一原子事务内先于租约领取：到期且无硬禁止的 suppressed
		// delivery 在本次 dispatch 即可被领取，重启后重跑顺序不变。
		reaped := s.adjudicator.Reap(snapshot, now)
		for _, id := range reaped.Released {
			d := snapshot.Deliveries[id]
			history.Append(snapshot, model.HistoryEvent{Kind: "suppression-released", AggregateKey: d.AggregateKey, DeliveryID: id, At: now, Attributes: map[string]string{"reason": "silence-elapsed", "rule_version": fmt.Sprint(verdictOf(snapshot, id).RuleVersion)}})
		}
		s.queue.Reconcile(snapshot, now)
		claimed = s.queue.Claim(snapshot, limit, now)
		return nil
	}); err != nil {
		return 0, err
	}
	processed := 0
	for _, claim := range claimed {
		driver, err := s.channels.Driver(claim.Target.Kind)
		if err != nil {
			s.fail(claim, err)
			continue
		}
		isRetract := claim.Supersedes != ""
		var out channel.Result
		if isRetract {
			snapshot, _ := s.store.Load()
			origin := snapshot.Receipts[claim.Supersedes]
			out, err = driver.Retract(ctx, claim.Target, origin, snapshot.Aggregates[claim.AggregateKey].SuppressionCause, claim.ID)
		} else {
			out, err = driver.Deliver(ctx, claim.Target, claim.Payload, claim.ID)
		}
		if err != nil {
			s.fail(claim, err)
			continue
		}
		err = s.store.Update(func(snapshot *model.Snapshot) error {
			d, err := s.queue.Succeed(snapshot, claim.ID, claim.LeaseToken, isRetract, s.clock.Now())
			if err != nil {
				return err
			}
			state := model.DeliveryDelivered
			if isRetract {
				state = model.DeliveryRetracted
			}
			r, err := s.ledger.Commit(snapshot, d, state, out.RemoteID, claim.Supersedes, s.clock.Now())
			if err != nil {
				return err
			}
			history.Append(snapshot, model.HistoryEvent{Kind: string(state), AggregateKey: d.AggregateKey, DeliveryID: d.ID, ReceiptID: r.ID, At: s.clock.Now()})
			return nil
		})
		if err != nil {
			return processed, err
		}
		processed++
	}
	return processed, nil
}

func (s *Service) fail(claim model.Delivery, cause error) {
	_ = s.store.Update(func(snapshot *model.Snapshot) error {
		d, err := s.queue.Fail(snapshot, claim.ID, claim.LeaseToken, cause.Error(), s.clock.Now())
		if err == nil {
			history.Append(snapshot, model.HistoryEvent{Kind: "delivery-failed", AggregateKey: d.AggregateKey, DeliveryID: d.ID, At: s.clock.Now(), Attributes: map[string]string{"error": cause.Error(), "state": string(d.State)}})
		}
		return err
	})
}
func (s *Service) Snapshot() (model.Snapshot, error) { return s.store.Load() }
func (s *Service) Audit() ([]reconcile.Issue, error) {
	snapshot, err := s.store.Load()
	if err != nil {
		return nil, err
	}
	return reconcile.Audit(snapshot, s.clock.Now()), nil
}
func (s *Service) Timeline(key string) ([]model.HistoryEvent, error) {
	snapshot, err := s.store.Load()
	if err != nil {
		return nil, err
	}
	return history.ForAggregate(snapshot, key), nil
}

// ExplainSuppression 解释单条 delivery 为何未送、后来为何放行。
func (s *Service) ExplainSuppression(deliveryID string) (adjudicator.SuppressionExplanation, error) {
	snapshot, err := s.store.Load()
	if err != nil {
		return adjudicator.SuppressionExplanation{}, err
	}
	explanation, ok := adjudicator.Explain(snapshot, deliveryID)
	if !ok {
		return adjudicator.SuppressionExplanation{}, fmt.Errorf("unknown suppression verdict for delivery %s", deliveryID)
	}
	return explanation, nil
}

// ExplainAggregateSuppression 列出某聚合下所有抑制裁决的解释。
func (s *Service) ExplainAggregateSuppression(aggregateKey string) ([]adjudicator.SuppressionExplanation, error) {
	snapshot, err := s.store.Load()
	if err != nil {
		return nil, err
	}
	return adjudicator.ExplainAggregate(snapshot, aggregateKey), nil
}

func verdictOf(snapshot *model.Snapshot, deliveryID string) model.Verdict {
	for _, v := range snapshot.Verdicts {
		if v.DeliveryID == deliveryID {
			return v
		}
	}
	return model.Verdict{}
}

func joinReasons(reasons []string) string {
	joined := ""
	for i, r := range reasons {
		if i > 0 {
			joined += ";"
		}
		joined += r
	}
	return joined
}

func deliveryID(key string, version int64, target, verb string) string {
	return fmt.Sprintf("%s-%s-v%d-%s", verb, key, version, target)
}
func payloadDigest(p model.Payload) string {
	h := sha256.New()
	parts := []string{p.AggregateKey, fmt.Sprint(p.Version), p.Locale, p.Subject, p.Body}
	sort.Strings(parts[5:])
	for _, v := range parts {
		h.Write([]byte(v))
		h.Write([]byte{0})
	}
	keys := make([]string, 0, len(p.Media))
	for k := range p.Media {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		h.Write([]byte(k))
		h.Write([]byte{0})
		h.Write([]byte(p.Media[k]))
	}
	return hex.EncodeToString(h.Sum(nil))
}
func clone(in map[string]string) map[string]string {
	out := map[string]string{}
	for k, v := range in {
		out[k] = v
	}
	return out
}
