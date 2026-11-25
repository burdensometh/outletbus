package delivery_test

import (
	"outletbus/delivery"
	"outletbus/model"
	"testing"
	"time"
)

func TestReconcileKeepsUnexpiredLease(t *testing.T) {
	q := delivery.New()
	now := time.Now()
	s := model.NewSnapshot()
	s.Deliveries["d"] = model.Delivery{ID: "d", State: model.DeliveryLeased, LeaseToken: "old", LeaseUntil: now.Add(time.Minute)}
	q.Reconcile(&s, now)
	if s.Deliveries["d"].State != model.DeliveryLeased || s.Deliveries["d"].LeaseToken != "old" {
		t.Fatalf("unexpired lease released: %#v", s.Deliveries["d"])
	}
	if got := q.Claim(&s, 1, now); len(got) != 0 {
		t.Fatalf("unexpired lease was reclaimed: %#v", got)
	}
}
