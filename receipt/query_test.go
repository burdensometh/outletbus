package receipt_test

import (
	"outletbus/model"
	"outletbus/receipt"
	"testing"
	"time"
)

func TestGroupsLatestFacts(t *testing.T) {
	s := model.NewSnapshot()
	base := time.Now()
	s.Receipts["a"] = model.Receipt{ID: "a", AggregateKey: "k", TargetID: "t", State: model.DeliveryDelivered, CommittedAt: base}
	s.Receipts["b"] = model.Receipt{ID: "b", AggregateKey: "k", TargetID: "t", State: model.DeliveryRetracted, CommittedAt: base.Add(time.Second)}
	g := receipt.GroupByTarget(s, "k")
	if len(g) != 1 || g[0].LatestDelivery.ID != "a" || g[0].LatestRetraction.ID != "b" {
		t.Fatalf("group=%#v", g)
	}
}
