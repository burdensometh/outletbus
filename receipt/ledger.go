package receipt

import (
	"fmt"
	"sort"
	"time"

	"outletbus/model"
)

type Ledger struct{}

func New() *Ledger { return &Ledger{} }

func (l *Ledger) Commit(snapshot *model.Snapshot, delivery model.Delivery, state model.DeliveryState, remoteID, retracts string, now time.Time) (model.Receipt, error) {
	id := fmt.Sprintf("rcpt-%s-%d-%s", delivery.ID, delivery.Attempt, state)
	if old, ok := snapshot.Receipts[id]; ok {
		// Already committed (e.g. a retried dispatch after a crash). The
		// receipt and its index entry are durable; never create a second one.
		IndexReceipt(snapshot, old)
		return old, nil
	}
	receipt := model.Receipt{ID: id, DeliveryID: delivery.ID, AggregateKey: delivery.AggregateKey, AggregateVersion: delivery.AggregateVersion, TargetID: delivery.Target.ID, Kind: delivery.Target.Kind, State: state, RemoteID: remoteID, PayloadDigest: delivery.Payload.Digest, Attempt: delivery.Attempt, CommittedAt: now.UTC(), RetractsReceipt: retracts}
	snapshot.Receipts[id] = receipt
	// Maintain the v3 target index in the same snapshot/transaction as the
	// receipt, so new deliveries and retractions during an online backfill
	// are immediately reachable through the target index.
	IndexReceipt(snapshot, receipt)
	return receipt, nil
}

// DeliveredFor returns the delivered receipts of an aggregate, ordered by
// (target id, commit time). It uses the v3 target index when the backfill is
// complete and otherwise scans the authoritative receipt map.
func (l *Ledger) DeliveredFor(snapshot model.Snapshot, aggregateKey string) []model.Receipt {
	return DeliveredFor(snapshot, aggregateKey)
}

// DeliveredFor is the package-level index-aware implementation behind
// Ledger.DeliveredFor.
func DeliveredFor(snapshot model.Snapshot, aggregateKey string) []model.Receipt {
	receipts := ReceiptsForAggregate(snapshot, aggregateKey)
	out := []model.Receipt{}
	for _, r := range receipts {
		if r.State == model.DeliveryDelivered {
			out = append(out, r)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].TargetID == out[j].TargetID {
			return out[i].CommittedAt.Before(out[j].CommittedAt)
		}
		return out[i].TargetID < out[j].TargetID
	})
	return out
}

// LatestByTarget returns the latest receipt (by commit time) per target for
// an aggregate. Index-backed when the v3 index is complete; scan fallback
// otherwise.
func (l *Ledger) LatestByTarget(snapshot model.Snapshot, aggregateKey string) map[string]model.Receipt {
	return LatestByTarget(snapshot, aggregateKey)
}

// LatestByTarget is the package-level index-aware implementation behind
// Ledger.LatestByTarget.
func LatestByTarget(snapshot model.Snapshot, aggregateKey string) map[string]model.Receipt {
	out := map[string]model.Receipt{}
	for _, r := range ReceiptsForAggregate(snapshot, aggregateKey) {
		old, ok := out[r.TargetID]
		if !ok || old.CommittedAt.Before(r.CommittedAt) {
			out[r.TargetID] = r
		}
	}
	return out
}
