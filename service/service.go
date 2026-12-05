package service

import (
	"context"
	"fmt"
	"sort"
	"strconv"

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
			payload.Digest = payload.ComputeDigest()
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
		key := notice.AggregateKey
		current := snapshot.Aggregates[key]

		// A repeated withdrawal (e.g. the client retries after the commit was
		// durable but the response was lost) is idempotent: the recomputed
		// aggregate and its plan are already persisted.
		if notice.State == model.NoticeRetracted {
			result = current
			return nil
		}

		// Mark the source withdrawn before recomposition so its latest
		// revision no longer contributes locales or media.
		notice.State = model.NoticeRetracted
		notice.RetractReason = reason
		snapshot.Notices[noticeID] = notice

		active := make([]model.SourceNotice, 0)
		retractedIDs := make([]string, 0)
		for id, candidate := range snapshot.Notices {
			if candidate.AggregateKey != key {
				continue
			}
			if candidate.State == model.NoticeRetracted {
				retractedIDs = append(retractedIDs, id)
			} else {
				active = append(active, candidate)
			}
		}
		sort.Strings(retractedIDs)
		// Fold remaining sources in the order their latest revision was
		// accepted, which is the deterministic last-writer-wins order used
		// by incremental Publish merges and stays identical after restart.
		lastPublishSequence := map[string]int64{}
		for _, event := range snapshot.History {
			if event.Kind != "notice-published" || event.AggregateKey != key || event.NoticeID == "" {
				continue
			}
			if event.Sequence > lastPublishSequence[event.NoticeID] {
				lastPublishSequence[event.NoticeID] = event.Sequence
			}
		}
		sort.SliceStable(active, func(i, j int) bool {
			si, sj := lastPublishSequence[active[i].ID], lastPublishSequence[active[j].ID]
			if si != sj {
				return si < sj
			}
			return active[i].ID < active[j].ID
		})

		next, err := s.aggregates.Recompose(current, active, reason, now)
		if err != nil {
			return err
		}
		next.RetractedNoticeIDs = retractedIDs
		snapshot.Aggregates[key] = next

		plan, err := retract.BuildSource(*snapshot, next, now, func(a model.Aggregate, target model.Target) (model.Payload, error) {
			content, locale, renderErr := s.aggregates.Render(a, target.Locale)
			if renderErr != nil {
				return model.Payload{}, renderErr
			}
			payload := model.Payload{
				AggregateKey: a.Key,
				Version:      a.Version,
				Locale:       locale,
				Subject:      content.Subject,
				Body:         content.Body,
				Media:        clone(a.Media),
			}
			payload.Digest = payload.ComputeDigest()
			return payload, nil
		})
		if err != nil {
			return err
		}

		// Cancel stale revisions first; the correction/withdrawal deliveries
		// below are fresh versioned IDs and are never in Plan.Cancel.
		for _, id := range plan.Cancel {
			if _, cancelErr := s.queue.Cancel(snapshot, id, now); cancelErr != nil {
				return cancelErr
			}
		}
		for _, d := range plan.Correct {
			if _, enqueueErr := s.queue.Enqueue(snapshot, d); enqueueErr != nil {
				return enqueueErr
			}
		}
		for _, d := range plan.Retract {
			if _, enqueueErr := s.queue.Enqueue(snapshot, d); enqueueErr != nil {
				return enqueueErr
			}
		}

		history.Append(snapshot, model.HistoryEvent{
			Kind:         "notice-retracted",
			NoticeID:     noticeID,
			AggregateKey: key,
			At:           now,
			Attributes: map[string]string{
				"reason":      reason,
				"mode":        string(plan.Mode),
				"cancelled":   strconv.Itoa(len(plan.Cancel)),
				"corrections": strconv.Itoa(len(plan.Correct)),
				"retractions": strconv.Itoa(len(plan.Retract)),
				"remaining":   strconv.Itoa(len(active)),
			},
		})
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

func clone(in map[string]string) map[string]string {
	out := map[string]string{}
	for k, v := range in {
		out[k] = v
	}
	return out
}
