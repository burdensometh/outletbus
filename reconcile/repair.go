package reconcile

import (
	"fmt"
	"outletbus/model"
	"sort"
	"time"
)

type Repair struct {
	Code       string `json:"code"`
	DeliveryID string `json:"delivery_id"`
	Safe       bool   `json:"safe"`
	Detail     string `json:"detail"`
}

func Plan(snapshot model.Snapshot, now time.Time) []Repair {
	issues := Audit(snapshot, now)
	out := make([]Repair, 0, len(issues))
	for _, issue := range issues {
		r := Repair{Code: issue.Code, DeliveryID: issue.DeliveryID, Detail: issue.Detail}
		switch issue.Code {
		case "expired-lease":
			r.Safe = true
			r.Detail = "return expired lease to retry without incrementing attempt"
		case "orphan-receipt":
			r.Safe = false
			r.Detail = "retain receipt and require operator to restore or explain delivery"
		case "missing-delivery-receipt", "missing-retract-receipt":
			r.Safe = false
			r.Detail = "query channel by idempotency identity before changing terminal state"
		default:
			r.Detail = fmt.Sprintf("no automatic repair for %s", issue.Code)
		}
		out = append(out, r)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Code == out[j].Code {
			return out[i].DeliveryID < out[j].DeliveryID
		}
		return out[i].Code < out[j].Code
	})
	return out
}
