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
		original, ok := snapshot.Deliveries[r.DeliveryID]
		if !ok {
			continue
		}
		id := fmt.Sprintf("retract-%s-v%d-%s", aggregate.Key, aggregate.Version, targetID)
		// The retraction targets the same frozen target facts and config version
		// that the original delivery was bound to, never the current audience.
		plan.Retract = append(plan.Retract, model.Delivery{ID: id, AggregateKey: aggregate.Key, AggregateVersion: aggregate.Version, TargetConfigVersion: original.TargetConfigVersion, Target: original.Target, State: model.DeliveryRetracting, Supersedes: r.ID, CreatedAt: now, UpdatedAt: now, Payload: model.Payload{AggregateKey: aggregate.Key, Version: aggregate.Version, Digest: r.PayloadDigest}})
	}
	sort.Strings(plan.Cancel)
	sort.Slice(plan.Retract, func(i, j int) bool { return plan.Retract[i].Target.ID < plan.Retract[j].Target.ID })
	return plan
}
