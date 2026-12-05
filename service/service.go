package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"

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

// BackfillIndex runs the online v2 -> v3 target-index backfill to completion
// in durable batches. New deliveries and retractions committed while it runs
// are indexed by the ledger commit path; the persistent watermark allows a
// later call (or a process restart) to resume after interruption without
// duplicating index entries. A batchSize <= 0 selects the engine default.
func (s *Service) BackfillIndex(ctx context.Context, batchSize int) (receipt.Report, error) {
	if batchSize <= 0 {
		batchSize = receipt.DefaultBatchSize
	}
	return s.store.BackfillIndex(ctx, batchSize)
}

// Backfill is the concise service entry point; an optional first argument
// overrides the watermark batch size.
func (s *Service) Backfill(ctx context.Context, batchSize ...int) (receipt.Report, error) {
	n := 0
	if len(batchSize) > 0 {
		n = batchSize[0]
	}
	return s.BackfillIndex(ctx, n)
}

// BackfillIndexBatch runs a single watermark batch, exposing stepwise
// control for interleaving writes and interruption tests.
func (s *Service) BackfillIndexBatch(ctx context.Context, batchSize int) (receipt.BatchReport, error) {
	return s.store.BackfillIndexBatch(ctx, batchSize)
}

// IndexBackfillStatus returns the persisted backfill watermark. The boolean
// is false when no backfill marker exists (native v3 state).
func (s *Service) IndexBackfillStatus() (model.IndexBackfill, bool, error) {
	return s.store.IndexBackfillStatus()
}

// IndexStats reports index coverage versus the authoritative receipt count.
func (s *Service) IndexStats() (storage.IndexStats, error) { return s.store.IndexStats() }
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
