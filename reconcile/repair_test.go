package reconcile_test

import (
	"outletbus/model"
	"outletbus/reconcile"
	"testing"
	"time"
)

func TestOnlyExpiredLeaseIsAutomatic(t *testing.T) {
	s := model.NewSnapshot()
	now := time.Now()
	s.Deliveries["x"] = model.Delivery{ID: "x", State: model.DeliveryLeased, LeaseUntil: now.Add(-time.Second)}
	s.Deliveries["y"] = model.Delivery{ID: "y", State: model.DeliveryDelivered}
	p := reconcile.Plan(s, now)
	if len(p) != 2 {
		t.Fatalf("plan=%#v", p)
	}
	safe := 0
	for _, r := range p {
		if r.Safe {
			safe++
		}
	}
	if safe != 1 {
		t.Fatalf("safe=%d", safe)
	}
}
