package retract

import (
	"fmt"
	"sort"
	"time"

	"outletbus/model"
	"outletbus/receipt"
)

type Plan struct {
	Cancel  []string
	Retract []model.Delivery
}

func Build(snapshot model.Snapshot, aggregate model.Aggregate, reason string, now time.Time) Plan {
	plan := Plan{}
	latestReceipt := map[string]model.Receipt{}
	// Index-backed when the v3 target index is complete; scans the
	// authoritative receipt map during an online v2 backfill. Either way the
	// latest delivered receipt per target is found without a full-table
	// aggregation scan once v3 is complete.
	for _, r := range receipt.ReceiptsForAggregate(snapshot, aggregate.Key) {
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
