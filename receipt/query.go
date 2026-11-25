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

func GroupByTarget(snapshot model.Snapshot, key string) []TargetHistory {
	group := map[string]*TargetHistory{}
	for _, r := range snapshot.Receipts {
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
		sort.Slice(h.Delivered, func(i, j int) bool { return h.Delivered[i].CommittedAt.Before(h.Delivered[j].CommittedAt) })
		sort.Slice(h.Retracted, func(i, j int) bool { return h.Retracted[i].CommittedAt.Before(h.Retracted[j].CommittedAt) })
		out = append(out, *h)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].TargetID < out[j].TargetID })
	return out
}
