package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"time"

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

// DefaultAggregationWindow is how long revisions of the same aggregate key
// are coalesced before a single delivery is emitted.
const DefaultAggregationWindow = 2 * time.Second

type Service struct {
	store          *storage.Store
	aggregates     *aggregate.Engine
	router         *route.Router
	queue          *delivery.Queue
	ledger         *receipt.Ledger
	channels       *channel.Registry
	clock          clock.Clock
	windowDuration time.Duration
}

func New(store *storage.Store, channels *channel.Registry, c clock.Clock) *Service {
	if c == nil {
		c = clock.Real{}
	}
	return &Service{store: store, aggregates: aggregate.New(aggregate.Policy{DefaultLocale: "en", MaxNotices: 100}), router: route.New(), queue: delivery.New(), ledger: receipt.New(), channels: channels, clock: c, windowDuration: DefaultAggregationWindow}
}

// ConfigureWindow overrides the aggregation window. A zero duration makes a
// window due immediately, so the next Dispatch flushes it.
func (s *Service) ConfigureWindow(d time.Duration) {
	if d < 0 {
		d = 0
	}
	s.windowDuration = d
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
		if a, ok := snapshot.Aggregates[notice.AggregateKey]; ok && a.Retracted {
			// A retracted aggregate is terminal: neither a late revision nor
			// a retraction-marked publish may reopen it and release buffered
			// content to receivers.
			return fmt.Errorf("aggregate is retracted")
		}
		current := snapshot.Aggregates[notice.AggregateKey]
		next, err := s.aggregates.Merge(current, notice, now)
		if err != nil {
			return err
		}
		snapshot.Notices[notice.ID] = notice
		snapshot.Aggregates[next.Key] = next

		window, open := snapshot.Windows[next.Key]
		if !open {
			window = model.Window{AggregateKey: next.Key, OpenedAt: now, Deadline: now.Add(s.windowDuration), Version: next.Version, Audience: notice.Audience, Priority: notice.Priority, RequestedKinds: append([]model.ChannelKind(nil), notice.RequestedKinds...)}
			history.Append(snapshot, model.HistoryEvent{Kind: "window-opened", NoticeID: notice.ID, AggregateKey: next.Key, At: now, Attributes: map[string]string{"deadline": window.Deadline.Format(time.RFC3339Nano), "version": fmt.Sprint(window.Version)}})
		} else {
			window.Version = next.Version
		}
		window.Audience = notice.Audience
		window.Priority = notice.Priority
		window.RequestedKinds = append([]model.ChannelKind(nil), notice.RequestedKinds...)
		snapshot.Windows[next.Key] = window
		history.Append(snapshot, model.HistoryEvent{Kind: "notice-published", NoticeID: notice.ID, AggregateKey: next.Key, At: now, Attributes: map[string]string{"version": fmt.Sprint(next.Version), "window_deadline": window.Deadline.Format(time.RFC3339Nano)}})
		result = next
		return nil
	})
	return result, err
}

// flushDue atomically seals every window whose deadline has passed into one
// deterministic delivery set. It runs inside the snapshot update that also
// reconciles leases, so a restart that interleaves with a deadline cannot emit
// a second aggregate version.
func (s *Service) flushDue(snapshot *model.Snapshot, now time.Time) []string {
	keys := make([]string, 0, len(snapshot.Windows))
	for key := range snapshot.Windows {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	flushed := []string{}
	for _, key := range keys {
		window := snapshot.Windows[key]
		if window.Deadline.After(now) {
			continue
		}
		agg := snapshot.Aggregates[key]
		if agg.Key == "" || agg.Retracted {
			delete(snapshot.Windows, key)
			continue
		}
		audience := window.Audience
		priority := window.Priority
		// Window routing fields track the most recent publish event, so the
		// flushed payload is routed exactly as its latest revision requested.
		pseudo := model.SourceNotice{ID: "flush-" + key, AggregateKey: key, Revision: window.Version, Audience: audience, Priority: priority, RequestedKinds: window.RequestedKinds}
		decisions, err := s.router.Resolve(pseudo, snapshot.Targets[audience])
		if err != nil {
			history.Append(snapshot, model.HistoryEvent{Kind: "window-flush-deferred", AggregateKey: key, At: now, Attributes: map[string]string{"error": err.Error()}})
			continue
		}
		for _, decision := range decisions {
			id := deliveryID(key, agg.Version, decision.Target.ID, "send")
			content, locale, renderErr := s.aggregates.Render(agg, decision.Target.Locale)
			if renderErr != nil {
				return flushed
			}
			payload := model.Payload{AggregateKey: key, Version: agg.Version, Locale: locale, Subject: content.Subject, Body: content.Body, Media: clone(agg.Media)}
			payload.Digest = payloadDigest(payload)
			state := model.DeliveryQueued
			if decision.Suppressed || agg.Suppressed {
				state = model.DeliverySuppressed
			}
			d := model.Delivery{ID: id, AggregateKey: key, AggregateVersion: agg.Version, Target: decision.Target, Payload: payload, State: state, CreatedAt: now, UpdatedAt: now, LastError: decision.Reason}
			if _, err = s.queue.Enqueue(snapshot, d); err != nil {
				return flushed
			}
		}
		delete(snapshot.Windows, key)
		flushed = append(flushed, key)
		history.Append(snapshot, model.HistoryEvent{Kind: "window-flushed", AggregateKey: key, At: now, Attributes: map[string]string{"version": fmt.Sprint(agg.Version), "deliveries": fmt.Sprint(len(decisions))}})
	}
	return flushed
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

		// Leaving a window open across a retraction would let its buffered
		// content reach receivers after the aggregate is retracted. Seal it
		// with no delivery, then cancel anything still undelivered.
		discarded := false
		if _, open := snapshot.Windows[next.Key]; open {
			delete(snapshot.Windows, next.Key)
			discarded = true
		}
		plan := retract.Build(*snapshot, next, reason, now)
		for _, id := range plan.Cancel {
			_, _ = s.queue.Cancel(snapshot, id, now)
		}
		for _, d := range plan.Retract {
			if _, err = s.queue.Enqueue(snapshot, d); err != nil {
				return err
			}
		}
		history.Append(snapshot, model.HistoryEvent{Kind: "notice-retracted", NoticeID: noticeID, AggregateKey: next.Key, At: now, Attributes: map[string]string{"reason": reason, "cancelled": fmt.Sprint(len(plan.Cancel)), "retractions": fmt.Sprint(len(plan.Retract)), "window_discarded": fmt.Sprint(discarded)}})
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
		s.flushDue(snapshot, now)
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
