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

func TestSuppressedDeliveryWithoutVerdictIsFlagged(t *testing.T) {
	s := model.NewSnapshot()
	now := time.Now()
	s.Deliveries["orphaned-suppression"] = model.Delivery{ID: "orphaned-suppression", State: model.DeliverySuppressed}
	s.Deliveries["adjudicated"] = model.Delivery{ID: "adjudicated", State: model.DeliverySuppressed}
	s.Verdicts["v1"] = model.Verdict{ID: "v1", DeliveryID: "adjudicated", Suppressed: true}
	issues := reconcile.Audit(s, now)
	found := false
	for _, issue := range issues {
		if issue.Code == "suppression-without-verdict" && issue.DeliveryID == "orphaned-suppression" {
			found = true
		}
		if issue.DeliveryID == "adjudicated" {
			t.Fatalf("adjudicated suppression must not be flagged: %#v", issue)
		}
	}
	if !found {
		t.Fatalf("issues=%#v", issues)
	}
}
