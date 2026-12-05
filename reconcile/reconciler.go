package reconcile

import (
	"fmt"
	"time"

	"outletbus/model"
)

type Issue struct {
	Code       string `json:"code"`
	DeliveryID string `json:"delivery_id,omitempty"`
	ReceiptID  string `json:"receipt_id,omitempty"`
	Detail     string `json:"detail"`
}

func Audit(s model.Snapshot, now time.Time) []Issue {
	issues := []Issue{}
	verdicted := map[string]bool{}
	for _, v := range s.Verdicts {
		verdicted[v.DeliveryID] = true
	}
	for id, d := range s.Deliveries {
		if d.State == model.DeliveryLeased && !d.LeaseUntil.After(now) {
			issues = append(issues, Issue{Code: "expired-lease", DeliveryID: id, Detail: "delivery lease expired without queue reconciliation"})
		}
		if d.State == model.DeliverySuppressed && !verdicted[id] {
			issues = append(issues, Issue{Code: "suppression-without-verdict", DeliveryID: id, Detail: "suppressed delivery has no versioned verdict and cannot be reaped automatically"})
		}
		if d.State == model.DeliveryDelivered && !hasReceipt(s, id, model.DeliveryDelivered) {
			issues = append(issues, Issue{Code: "missing-delivery-receipt", DeliveryID: id, Detail: "delivered state has no committed receipt"})
		}
		if d.State == model.DeliveryRetracted && !hasReceipt(s, id, model.DeliveryRetracted) {
			issues = append(issues, Issue{Code: "missing-retract-receipt", DeliveryID: id, Detail: "retracted state has no committed receipt"})
		}
	}
	for id, r := range s.Receipts {
		if _, ok := s.Deliveries[r.DeliveryID]; !ok {
			issues = append(issues, Issue{Code: "orphan-receipt", ReceiptID: id, Detail: fmt.Sprintf("delivery %s does not exist", r.DeliveryID)})
		}
	}
	return issues
}
func hasReceipt(s model.Snapshot, id string, state model.DeliveryState) bool {
	for _, r := range s.Receipts {
		if r.DeliveryID == id && r.State == state {
			return true
		}
	}
	return false
}
