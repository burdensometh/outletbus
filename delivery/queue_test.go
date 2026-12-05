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

func TestReopenKeepsHistoryAndSetsNewAttemptCeiling(t *testing.T) {
	q := delivery.New()
	now := time.Now()
	s := model.NewSnapshot()
	s.Deliveries["d"] = model.Delivery{ID: "d", State: model.DeliveryDead, Attempt: 4, LastError: "boom", Payload: model.Payload{Digest: "p"}, Target: model.Target{ID: "t"}}
	d, err := q.Reopen(&s, "d", 2, now)
	if err != nil {
		t.Fatal(err)
	}
	if d.State != model.DeliveryQueued || d.Attempt != 4 || d.AttemptCeiling != 6 || d.LastError != "boom" || d.Payload.Digest != "p" {
		t.Fatalf("reopen lost history or budget: %#v", d)
	}
	if _, err := q.Reopen(&s, "d", 2, now); err == nil {
		t.Fatal("reopen of a non-dead delivery succeeded")
	}
	claimed := q.Claim(&s, 1, now)
	if len(claimed) != 1 {
		t.Fatal("reopened delivery was not claimable")
	}
	failed, err := q.Fail(&s, "d", claimed[0].LeaseToken, "again", now)
	if err != nil {
		t.Fatal(err)
	}
	if failed.State != model.DeliveryRetry || failed.Attempt != 5 {
		t.Fatalf("attempt below new ceiling died early: %#v", failed)
	}
	later := now.Add(20 * time.Second)
	claimed = q.Claim(&s, 1, later)
	if len(claimed) != 1 {
		t.Fatal("retry was not claimable")
	}
	failed, err = q.Fail(&s, "d", claimed[0].LeaseToken, "again", later)
	if err != nil {
		t.Fatal(err)
	}
	if failed.State != model.DeliveryDead || failed.Attempt != 6 {
		t.Fatalf("delivery did not die at its new ceiling: %#v", failed)
	}
}
