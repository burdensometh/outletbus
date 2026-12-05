package retract

import (
	"fmt"
	"sort"
	"time"

	"outletbus/model"
)

// Mode describes the target-facing effect of a source retraction plan.
type Mode string

const (
	// ModeCorrect means the recomputed aggregate still has content from
	// remaining sources: reached targets receive versioned correction sends.
	ModeCorrect Mode = "correction"
	// ModeWithdraw means no content remains: reached targets receive the
	// classic linked withdrawal delivery.
	ModeWithdraw Mode = "withdrawal"
)

// Plan is the durable delivery plan generated for one source retraction.
// Cancel lists pending/in-flight deliveries that must not reach a channel
// (so stale versions cannot overtake the correction). Correct holds
// versioned correction sends for targets that already received the
// aggregate; Retract holds withdrawal deliveries linked to the latest
// delivered receipt when the aggregate is empty. Corrections is an alias
// of Correct for callers that prefer the plural name.
type Plan struct {
	Mode        Mode
	Cancel      []string
	Correct     []model.Delivery
	Corrections []model.Delivery
	Retract     []model.Delivery
}

// PayloadRenderer renders the fully populated correction payload for a
// target using the recomputed aggregate and the target's locale policy.
type PayloadRenderer func(aggregate model.Aggregate, target model.Target) (model.Payload, error)

// HasContent reports whether the aggregate still carries at least one
// renderable locale payload.
func HasContent(a model.Aggregate) bool {
	for _, c := range a.Locales {
		if c.Subject != "" || c.Body != "" || len(c.Fields) > 0 {
			return true
		}
	}
	return false
}

// Build plans a retraction from an already-recomputed aggregate. It is the
// signature preserved from the baseline planner: when the aggregate is
// marked retracted (or has no content) it produces the classic linked
// withdrawal plan; otherwise it produces versioned correction deliveries
// using the built-in "target locale -> en -> first sorted locale" fallback,
// matching the service engine's default policy. Service code that needs the
// configured engine renderer uses BuildSource directly.
func Build(snapshot model.Snapshot, aggregate model.Aggregate, _ string, now time.Time) Plan {
	plan, _ := BuildSource(snapshot, aggregate, now, defaultRender)
	return plan
}

// defaultRender mirrors aggregate.Engine.Render with DefaultLocale "en".
func defaultRender(a model.Aggregate, target model.Target) (model.Payload, error) {
	content, locale, err := renderLocale(a, target.Locale)
	if err != nil {
		return model.Payload{}, err
	}
	media := make(map[string]string, len(a.Media))
	for k, v := range a.Media {
		media[k] = v
	}
	payload := model.Payload{
		AggregateKey: a.Key,
		Version:      a.Version,
		Locale:       locale,
		Subject:      content.Subject,
		Body:         content.Body,
		Media:        media,
	}
	payload.Digest = payload.ComputeDigest()
	return payload, nil
}

func renderLocale(a model.Aggregate, locale string) (model.Content, string, error) {
	if content, ok := a.Locales[locale]; ok {
		return content, locale, nil
	}
	if content, ok := a.Locales["en"]; ok {
		return content, "en", nil
	}
	keys := make([]string, 0, len(a.Locales))
	for key := range a.Locales {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	if len(keys) == 0 {
		return model.Content{}, "", fmt.Errorf("aggregate has no payload")
	}
	return a.Locales[keys[0]], keys[0], nil
}

// BuildSource plans the retraction of a single source notice. aggregate is
// the aggregate recomputed from the still-active sources. When it still has
// renderable content the plan is ModeCorrect and every target with a latest
// delivered receipt gets a new versioned send carrying the corrected
// payload (linked to that receipt via CorrectsReceipt). When no content
// remains the plan is ModeWithdraw and targets get the usual retraction
// delivery whose Supersedes points at the original delivered receipt.
//
// In both modes all non-terminal deliveries of the aggregate
// (queued/retry/leased) are cancelled by the caller applying Plan.Cancel,
// which guarantees an undelivered old revision can never be sent after the
// correction.
func BuildSource(snapshot model.Snapshot, aggregate model.Aggregate, now time.Time, render PayloadRenderer) (Plan, error) {
	withdraw := aggregate.Retracted || !HasContent(aggregate)
	return build(snapshot, aggregate, now, render, withdraw)
}

func build(snapshot model.Snapshot, aggregate model.Aggregate, now time.Time, render PayloadRenderer, withdraw bool) (Plan, error) {
	plan := Plan{Mode: ModeCorrect, Cancel: []string{}, Correct: []model.Delivery{}, Corrections: []model.Delivery{}, Retract: []model.Delivery{}}
	if withdraw {
		plan.Mode = ModeWithdraw
	}

	// Latest delivered receipt per target for this aggregate.
	latestReceipt := map[string]model.Receipt{}
	for _, r := range snapshot.Receipts {
		if r.AggregateKey != aggregate.Key || r.State != model.DeliveryDelivered {
			continue
		}
		old, ok := latestReceipt[r.TargetID]
		if !ok || old.AggregateVersion < r.AggregateVersion ||
			(old.AggregateVersion == r.AggregateVersion && old.CommittedAt.Before(r.CommittedAt)) {
			latestReceipt[r.TargetID] = r
		}
	}

	// Every not-yet-terminal delivery of the aggregate is stale relative to
	// the retraction decision and must be cancelled. Delivered/retracted
	// deliveries are immutable facts; dead/suppressed deliveries can never
	// be claimed.
	for id, d := range snapshot.Deliveries {
		if d.AggregateKey != aggregate.Key {
			continue
		}
		switch d.State {
		case model.DeliveryQueued, model.DeliveryRetry, model.DeliveryLeased:
			plan.Cancel = append(plan.Cancel, id)
		}
	}

	targetIDs := make([]string, 0, len(latestReceipt))
	for targetID := range latestReceipt {
		targetIDs = append(targetIDs, targetID)
	}
	sort.Strings(targetIDs)

	for _, targetID := range targetIDs {
		r := latestReceipt[targetID]
		origin, ok := snapshot.Deliveries[r.DeliveryID]
		if !ok {
			// Orphan receipt (audited separately); there is no target
			// configuration to deliver against.
			continue
		}
		target := origin.Target
		if withdraw {
			id := fmt.Sprintf("retract-%s-v%d-%s", aggregate.Key, aggregate.Version, targetID)
			plan.Retract = append(plan.Retract, model.Delivery{
				ID:               id,
				AggregateKey:     aggregate.Key,
				AggregateVersion: aggregate.Version,
				Target:           target,
				State:            model.DeliveryRetracting,
				Supersedes:       r.ID,
				CreatedAt:        now,
				UpdatedAt:        now,
				Payload: model.Payload{
					AggregateKey: aggregate.Key,
					Version:      aggregate.Version,
					Digest:       r.PayloadDigest,
				},
			})
			continue
		}

		if render == nil {
			return plan, fmt.Errorf("correction planner requires a payload renderer")
		}
		payload, err := render(aggregate, target)
		if err != nil {
			return plan, err
		}
		if payload.Digest == "" {
			payload.Digest = payload.ComputeDigest()
		}
		id := fmt.Sprintf("send-%s-v%d-%s", aggregate.Key, aggregate.Version, targetID)
		plan.Correct = append(plan.Correct, model.Delivery{
			ID:               id,
			AggregateKey:     aggregate.Key,
			AggregateVersion: aggregate.Version,
			Target:           target,
			Payload:          payload,
			State:            model.DeliveryQueued,
			CorrectsReceipt:  r.ID,
			CreatedAt:        now,
			UpdatedAt:        now,
		})
	}

	sort.Strings(plan.Cancel)
	sort.Slice(plan.Correct, func(i, j int) bool { return plan.Correct[i].Target.ID < plan.Correct[j].Target.ID })
	sort.Slice(plan.Retract, func(i, j int) bool { return plan.Retract[i].Target.ID < plan.Retract[j].Target.ID })
	plan.Corrections = plan.Correct
	return plan, nil
}
