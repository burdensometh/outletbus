package retract

import (
	"fmt"
	"sort"
	"time"

	"outletbus/model"
)

type Plan struct {
	Cancel  []string
	Retract []model.Delivery
}

func Build(snapshot model.Snapshot, aggregate model.Aggregate, reason string, now time.Time) Plan {
	plan := Plan{}
	latestReceipt := map[string]model.Receipt{}
	for _, r := range snapshot.Receipts {
		if r.AggregateKey != aggregate.Key || r.State != model.DeliveryDelivered {
			continue
		}
		old, ok := latestReceipt[r.TargetID]
		if !ok || old.AggregateVersion < r.AggregateVersion {
			latestReceipt[r.TargetID] = r
		}
	}
	for id, d := range snapshot.Deliveries {
		if d.AggregateKey != aggregate.Key {
			continue
		}
		switch d.State {
		case model.DeliveryQueued, model.DeliveryRetry, model.DeliveryLeased:
			plan.Cancel = append(plan.Cancel, id)
		}
	}
	for targetID, r := range latestReceipt {
		id := fmt.Sprintf("retract-%s-v%d-%s", aggregate.Key, aggregate.Version, targetID)
		plan.Retract = append(plan.Retract, model.Delivery{ID: id, AggregateKey: aggregate.Key, AggregateVersion: aggregate.Version, Target: snapshot.Deliveries[r.DeliveryID].Target, State: model.DeliveryRetracting, Supersedes: r.ID, CreatedAt: now, UpdatedAt: now, Payload: model.Payload{AggregateKey: aggregate.Key, Version: aggregate.Version, Digest: r.PayloadDigest}})
	}
	sort.Strings(plan.Cancel)
	sort.Slice(plan.Retract, func(i, j int) bool { return plan.Retract[i].Target.ID < plan.Retract[j].Target.ID })
	return plan
}

// CompensationFor builds the withdrawal compensation delivery for a single
// target: the retraction of the target's latest delivered receipt. It returns
// false when the target was never delivered or the latest delivery is already
// compensated by a committed retraction receipt.
func CompensationFor(snapshot model.Snapshot, aggregate model.Aggregate, targetID string, now time.Time) (model.Delivery, bool) {
	var latest *model.Receipt
	for _, r := range snapshot.Receipts {
		if r.AggregateKey != aggregate.Key || r.TargetID != targetID || r.State != model.DeliveryDelivered {
			continue
		}
		if latest == nil || latest.AggregateVersion < r.AggregateVersion {
			copy := r
			latest = &copy
		}
	}
	if latest == nil {
		return model.Delivery{}, false
	}
	for _, r := range snapshot.Receipts {
		if r.State == model.DeliveryRetracted && r.RetractsReceipt == latest.ID {
			return model.Delivery{}, false
		}
	}
	id := fmt.Sprintf("retract-%s-v%d-%s", aggregate.Key, aggregate.Version, targetID)
	return model.Delivery{ID: id, AggregateKey: aggregate.Key, AggregateVersion: aggregate.Version, Target: snapshot.Deliveries[latest.DeliveryID].Target, State: model.DeliveryRetracting, Supersedes: latest.ID, CreatedAt: now, UpdatedAt: now, Payload: model.Payload{AggregateKey: aggregate.Key, Version: aggregate.Version, Digest: latest.PayloadDigest}}, true
}
