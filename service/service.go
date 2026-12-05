package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"

	"outletbus/aggregate"
	"outletbus/channel"
	"outletbus/clock"
	"outletbus/delivery"
	"outletbus/history"
	"outletbus/model"
	"outletbus/receipt"
	"outletbus/reconcile"
	"outletbus/retract"
	"outletbus/route"
	"outletbus/storage"
)

type Service struct {
	store      *storage.Store
	aggregates *aggregate.Engine
	router     *route.Router
	queue      *delivery.Queue
	ledger     *receipt.Ledger
	channels   *channel.Registry
	clock      clock.Clock
}

func New(store *storage.Store, channels *channel.Registry, c clock.Clock) *Service {
	if c == nil {
		c = clock.Real{}
	}
	return &Service{store: store, aggregates: aggregate.New(aggregate.Policy{DefaultLocale: "en", MaxNotices: 100}), router: route.New(), queue: delivery.New(), ledger: receipt.New(), channels: channels, clock: c}
}

func (s *Service) ConfigureTargets(audience string, targets []model.Target) error {
	return s.store.Update(func(snapshot *model.Snapshot) error {
		snapshot.Targets[audience] = append([]model.Target(nil), targets...)
		return nil
	})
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
		decisions, err := s.router.Resolve(notice, snapshot.Targets[notice.Audience])
		if err != nil {
			return err
		}
		snapshot.Notices[notice.ID] = notice
		snapshot.Aggregates[next.Key] = next
		for _, decision := range decisions {
			id := deliveryID(next.Key, next.Version, decision.Target.ID, "send")
			content, locale, renderErr := s.aggregates.Render(next, decision.Target.Locale)
			if renderErr != nil {
				return renderErr
			}
			payload := model.Payload{AggregateKey: next.Key, Version: next.Version, Locale: locale, Subject: content.Subject, Body: content.Body, Media: clone(next.Media)}
			payload.Digest = payloadDigest(payload)
			state := model.DeliveryQueued
			if decision.Suppressed || next.Suppressed {
				state = model.DeliverySuppressed
			}
			d := model.Delivery{ID: id, AggregateKey: next.Key, AggregateVersion: next.Version, Target: decision.Target, Payload: payload, State: state, CreatedAt: now, UpdatedAt: now, LastError: decision.Reason}
			if _, err = s.queue.Enqueue(snapshot, d); err != nil {
				return err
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

func (s *Service) Dispatch(ctx context.Context, limit int) (int, error) {
	if limit <= 0 {
		limit = 16
	}
	now := s.clock.Now()
	claimed := []model.Delivery{}
	if err := s.store.Update(func(snapshot *model.Snapshot) error {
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

type RetryRequest struct {
	OperationID string `json:"operation_id"`
	Reason      string `json:"reason,omitempty"`
	Attempts    int    `json:"attempts,omitempty"`
}

type RetryResult struct {
	OperationID    string         `json:"operation_id"`
	Delivery       model.Delivery `json:"delivery"`
	Replayed       bool           `json:"replayed"`
	CompensationID string         `json:"compensation_id,omitempty"`
}

// RetryDelivery reopens one dead delivery under a caller supplied operation
// ID. The operation is target-scoped: sibling deliveries of the same aggregate
// are never touched. Replaying the operation ID with the same content returns
// the first recorded result; reusing it with different content is rejected.
// When the source notice was retracted the original content is never resent:
// the delivery is cancelled and withdrawal compensation is ensured instead.
func (s *Service) RetryDelivery(deliveryID string, req RetryRequest) (RetryResult, error) {
	if strings.TrimSpace(req.OperationID) == "" {
		return RetryResult{}, fmt.Errorf("operation id is required")
	}
	now := s.clock.Now()
	hash := retryHash(deliveryID, req)
	result := RetryResult{}
	err := s.store.Update(func(snapshot *model.Snapshot) error {
		if op, ok := snapshot.Operations[req.OperationID]; ok {
			if op.Kind != "delivery-retry" || op.RequestHash != hash {
				return fmt.Errorf("operation identifier conflict")
			}
			result = RetryResult{OperationID: op.ID, Delivery: op.Delivery, Replayed: true, CompensationID: op.CompensationID}
			return nil
		}
		d, ok := snapshot.Deliveries[deliveryID]
		if !ok {
			return fmt.Errorf("unknown delivery")
		}
		if d.State != model.DeliveryDead {
			return fmt.Errorf("delivery %s is not dead", deliveryID)
		}
		attrs := map[string]string{"operation": req.OperationID}
		if req.Reason != "" {
			attrs["reason"] = req.Reason
		}
		compensationID := ""
		switch {
		case d.Supersedes != "":
			// A dead retraction carries no original content; reopening it is
			// itself the withdrawal compensation.
			var err error
			if d, err = s.queue.Reopen(snapshot, deliveryID, req.Attempts, now); err != nil {
				return err
			}
			attrs["outcome"] = "compensation-reopened"
			attrs["attempt_ceiling"] = fmt.Sprint(d.AttemptCeiling)
		case snapshot.Aggregates[d.AggregateKey].Retracted:
			// The source notice was withdrawn: never resend the original
			// content. Cancel the dead send and make sure the target's
			// withdrawal compensation exists.
			var err error
			if d, err = s.queue.Cancel(snapshot, deliveryID, now); err != nil {
				return err
			}
			attrs["outcome"] = "cancelled-retracted"
			if comp, ok := retract.CompensationFor(*snapshot, snapshot.Aggregates[d.AggregateKey], d.Target.ID, now); ok {
				if _, err = s.queue.Enqueue(snapshot, comp); err != nil {
					return err
				}
				compensationID = comp.ID
				attrs["compensation"] = comp.ID
			}
		default:
			var err error
			if d, err = s.queue.Reopen(snapshot, deliveryID, req.Attempts, now); err != nil {
				return err
			}
			attrs["outcome"] = "reopened"
			attrs["attempt_ceiling"] = fmt.Sprint(d.AttemptCeiling)
		}
		history.Append(snapshot, model.HistoryEvent{Kind: "delivery-retried", AggregateKey: d.AggregateKey, DeliveryID: d.ID, At: now, Attributes: attrs})
		snapshot.Operations[req.OperationID] = model.Operation{ID: req.OperationID, Kind: "delivery-retry", DeliveryID: deliveryID, RequestHash: hash, Delivery: d, CompensationID: compensationID, CreatedAt: now}
		result = RetryResult{OperationID: req.OperationID, Delivery: d, CompensationID: compensationID}
		return nil
	})
	return result, err
}

func retryHash(deliveryID string, req RetryRequest) string {
	h := sha256.New()
	for _, part := range []string{"delivery-retry", deliveryID, fmt.Sprint(req.Attempts), req.Reason} {
		h.Write([]byte(part))
		h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))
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
