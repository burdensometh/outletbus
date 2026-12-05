package delivery

import (
	"fmt"
	"sort"
	"time"

	"outletbus/model"
)

type Queue struct {
	LeaseDuration time.Duration
	BaseBackoff   time.Duration
	MaxAttempts   int
}

func New() *Queue {
	return &Queue{LeaseDuration: 30 * time.Second, BaseBackoff: time.Second, MaxAttempts: 4}
}

func (q *Queue) Enqueue(snapshot *model.Snapshot, d model.Delivery) (model.Delivery, error) {
	if old, ok := snapshot.Deliveries[d.ID]; ok {
		if old.Payload.Digest != d.Payload.Digest || old.Target.ID != d.Target.ID {
			return old, fmt.Errorf("delivery identity conflict")
		}
		return old, nil
	}
	if d.State == "" {
		d.State = model.DeliveryQueued
	}
	snapshot.Deliveries[d.ID] = d
	return d, nil
}

func (q *Queue) Claim(snapshot *model.Snapshot, limit int, now time.Time) []model.Delivery {
	ids := make([]string, 0, len(snapshot.Deliveries))
	for id := range snapshot.Deliveries {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	out := []model.Delivery{}
	for _, id := range ids {
		d := snapshot.Deliveries[id]
		eligible := d.State == model.DeliveryQueued || d.State == model.DeliveryRetry || d.State == model.DeliveryRetracting || (d.State == model.DeliveryLeased && !d.LeaseUntil.After(now))
		if !eligible || d.NextAttemptAt.After(now) {
			continue
		}
		d.State = model.DeliveryLeased
		d.LeaseToken = fmt.Sprintf("lease-%s-%d", d.ID, d.Attempt+1)
		d.LeaseUntil = now.Add(q.LeaseDuration)
		d.UpdatedAt = now
		snapshot.Deliveries[id] = d
		out = append(out, d)
		if len(out) >= limit {
			return out
		}
	}
	return out
}

func (q *Queue) Succeed(snapshot *model.Snapshot, id, token string, retraction bool, now time.Time) (model.Delivery, error) {
	d, ok := snapshot.Deliveries[id]
	if !ok {
		return d, fmt.Errorf("unknown delivery")
	}
	if d.State != model.DeliveryLeased || d.LeaseToken != token {
		return d, fmt.Errorf("lease mismatch")
	}
	d.Attempt++
	if retraction {
		d.State = model.DeliveryRetracted
	} else {
		d.State = model.DeliveryDelivered
	}
	d.LeaseToken = ""
	d.LeaseUntil = time.Time{}
	d.UpdatedAt = now
	snapshot.Deliveries[id] = d
	return d, nil
}

func (q *Queue) Fail(snapshot *model.Snapshot, id, token, reason string, now time.Time) (model.Delivery, error) {
	d, ok := snapshot.Deliveries[id]
	if !ok {
		return d, fmt.Errorf("unknown delivery")
	}
	if d.State != model.DeliveryLeased || d.LeaseToken != token {
		return d, fmt.Errorf("lease mismatch")
	}
	d.Attempt++
	d.LastError = reason
	d.LeaseToken = ""
	d.LeaseUntil = time.Time{}
	d.UpdatedAt = now
	ceiling := d.AttemptCeiling
	if ceiling <= 0 {
		ceiling = q.MaxAttempts
	}
	if d.Attempt >= ceiling {
		d.State = model.DeliveryDead
	} else {
		d.State = model.DeliveryRetry
		shift := d.Attempt - 1
		if shift > 8 {
			shift = 8
		}
		d.NextAttemptAt = now.Add(q.BaseBackoff * time.Duration(1<<shift))
	}
	snapshot.Deliveries[id] = d
	return d, nil
}

// Reopen returns one dead delivery to the claimable pool with a fresh attempt
// budget. The payload, target facts, attempt count and last error are kept as
// failure history; AttemptCeiling records the new attempt limit for this round.
func (q *Queue) Reopen(snapshot *model.Snapshot, id string, budget int, now time.Time) (model.Delivery, error) {
	d, ok := snapshot.Deliveries[id]
	if !ok {
		return d, fmt.Errorf("unknown delivery")
	}
	if d.State != model.DeliveryDead {
		return d, fmt.Errorf("delivery %s is not dead", id)
	}
	if budget <= 0 {
		budget = q.MaxAttempts
	}
	if d.Supersedes != "" {
		d.State = model.DeliveryRetracting
	} else {
		d.State = model.DeliveryQueued
	}
	d.AttemptCeiling = d.Attempt + budget
	d.NextAttemptAt = time.Time{}
	d.LeaseToken = ""
	d.LeaseUntil = time.Time{}
	d.UpdatedAt = now
	snapshot.Deliveries[id] = d
	return d, nil
}

func (q *Queue) Cancel(snapshot *model.Snapshot, id string, now time.Time) (model.Delivery, error) {
	d, ok := snapshot.Deliveries[id]
	if !ok {
		return d, fmt.Errorf("unknown delivery")
	}
	if d.State == model.DeliveryDelivered || d.State == model.DeliveryRetracted {
		return d, nil
	}
	d.State = model.DeliveryCancelled
	d.LeaseToken = ""
	d.LeaseUntil = time.Time{}
	d.UpdatedAt = now
	snapshot.Deliveries[id] = d
	return d, nil
}

func (q *Queue) Reconcile(snapshot *model.Snapshot, now time.Time) {
	for id, d := range snapshot.Deliveries {
		if d.State == model.DeliveryLeased && !d.LeaseUntil.After(now) {
			d.State = model.DeliveryRetry
			d.LeaseToken = ""
			d.LeaseUntil = time.Time{}
			d.NextAttemptAt = now
			d.UpdatedAt = now
			snapshot.Deliveries[id] = d
		}
	}
}
