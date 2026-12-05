package receipt

import (
	"outletbus/model"
	"sort"
)

type TargetHistory struct {
	TargetID         string          `json:"target_id"`
	Delivered        []model.Receipt `json:"delivered"`
	Retracted        []model.Receipt `json:"retracted"`
	LatestDelivery   *model.Receipt  `json:"latest_delivery,omitempty"`
	LatestRetraction *model.Receipt  `json:"latest_retraction,omitempty"`
}

// GroupByTarget groups every receipt of an aggregate by its target, keeping
// the delivered and retracted sides separate and exposing the latest fact on
// each side. When the v3 target index is complete the groups are built from
// index buckets (touching only this aggregate's receipts); while a v2
// backfill is in progress or the snapshot has no index it scans the
// authoritative receipt map, so no receipt from either side or from the
// backfill window is missed.
func GroupByTarget(snapshot model.Snapshot, key string) []TargetHistory {
	return groupReceipts(key, ReceiptsForAggregate(snapshot, key))
}

// groupReceipts contains the shared grouping semantics for both the index
// and scan sources.
func groupReceipts(key string, receipts []model.Receipt) []TargetHistory {
	group := map[string]*TargetHistory{}
	for _, r := range receipts {
		if r.AggregateKey != key {
			continue
		}
		h := group[r.TargetID]
		if h == nil {
			h = &TargetHistory{TargetID: r.TargetID}
			group[r.TargetID] = h
		}
		copy := r
		switch r.State {
		case model.DeliveryDelivered:
			h.Delivered = append(h.Delivered, r)
			if h.LatestDelivery == nil || h.LatestDelivery.CommittedAt.Before(r.CommittedAt) {
				h.LatestDelivery = &copy
			}
		case model.DeliveryRetracted:
			h.Retracted = append(h.Retracted, r)
			if h.LatestRetraction == nil || h.LatestRetraction.CommittedAt.Before(r.CommittedAt) {
				h.LatestRetraction = &copy
			}
		}
	}
	out := make([]TargetHistory, 0, len(group))
	for _, h := range group {
		sort.SliceStable(h.Delivered, func(i, j int) bool { return h.Delivered[i].CommittedAt.Before(h.Delivered[j].CommittedAt) })
		sort.SliceStable(h.Retracted, func(i, j int) bool { return h.Retracted[i].CommittedAt.Before(h.Retracted[j].CommittedAt) })
		out = append(out, *h)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].TargetID < out[j].TargetID })
	return out
}
