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
		return old, nil
	}
	receipt := model.Receipt{ID: id, DeliveryID: delivery.ID, AggregateKey: delivery.AggregateKey, AggregateVersion: delivery.AggregateVersion, TargetID: delivery.Target.ID, Kind: delivery.Target.Kind, State: state, RemoteID: remoteID, PayloadDigest: delivery.Payload.Digest, Attempt: delivery.Attempt, CommittedAt: now.UTC(), RetractsReceipt: retracts, CorrectsReceipt: delivery.CorrectsReceipt}
	snapshot.Receipts[id] = receipt
	return receipt, nil
}

func (l *Ledger) DeliveredFor(snapshot model.Snapshot, aggregateKey string) []model.Receipt {
	out := []model.Receipt{}
	for _, r := range snapshot.Receipts {
		if r.AggregateKey == aggregateKey && r.State == model.DeliveryDelivered {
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

func (l *Ledger) LatestByTarget(snapshot model.Snapshot, aggregateKey string) map[string]model.Receipt {
	out := map[string]model.Receipt{}
	for _, r := range snapshot.Receipts {
		if r.AggregateKey != aggregateKey {
			continue
		}
		old, ok := out[r.TargetID]
		if !ok || old.CommittedAt.Before(r.CommittedAt) {
			out[r.TargetID] = r
		}
	}
	return out
}
