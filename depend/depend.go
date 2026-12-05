// Package depend tracks per-target notification dependencies. A notice may
// declare that it depends on the successful delivery of other notices; each
// resulting delivery then waits until the same target confirms every
// prerequisite, and receives a terminal blocked verdict once a prerequisite
// is retracted or determined undeliverable.
package depend

import (
	"fmt"
	"sort"
	"time"

	"outletbus/model"
)

// Transition records a dependency-driven state change applied to a delivery.
type Transition struct {
	DeliveryID string
	From       model.DeliveryState
	To         model.DeliveryState
	Cause      string
}

// Resolve validates the dependency declaration of a notice about to be
// published and pins every prerequisite to the current version of its
// aggregate. It must run before any delivery is enqueued: unknown
// prerequisites and dependency cycles are rejected here.
func Resolve(s model.Snapshot, notice model.SourceNotice) ([]model.DependencyEdge, error) {
	if len(notice.DependsOn) == 0 {
		return nil, nil
	}
	seen := map[string]bool{}
	edges := make([]model.DependencyEdge, 0, len(notice.DependsOn))
	for _, id := range notice.DependsOn {
		if seen[id] {
			continue
		}
		seen[id] = true
		dep, ok := s.Notices[id]
		if !ok {
			return nil, fmt.Errorf("unknown dependency notice %s", id)
		}
		edges = append(edges, model.DependencyEdge{NoticeID: id, AggregateKey: dep.AggregateKey, Version: s.Aggregates[dep.AggregateKey].Version})
	}
	sort.Slice(edges, func(i, j int) bool { return edges[i].NoticeID < edges[j].NoticeID })
	if reaches(s, notice, notice.ID) {
		return nil, fmt.Errorf("cyclic dependency involving notice %s", notice.ID)
	}
	return edges, nil
}

// reaches reports whether the dependency graph walks from the notice's
// declared prerequisites back to the target notice id.
func reaches(s model.Snapshot, notice model.SourceNotice, target string) bool {
	visited := map[string]bool{}
	stack := append([]string(nil), notice.DependsOn...)
	for len(stack) > 0 {
		id := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if id == target {
			return true
		}
		if visited[id] {
			continue
		}
		visited[id] = true
		if dep, ok := s.Notices[id]; ok {
			stack = append(stack, dep.DependsOn...)
		}
	}
	return false
}

// Evaluate reports whether every prerequisite of the delivery is confirmed by
// a same-target receipt, or impossible with a non-empty cause.
func Evaluate(s model.Snapshot, d model.Delivery) (bool, string) {
	for _, edge := range d.WaitsFor {
		if aggregate, ok := s.Aggregates[edge.AggregateKey]; ok && aggregate.Retracted {
			return false, "dependency-retracted:" + edge.NoticeID
		}
		if confirmed(s, edge, d.Target.ID) {
			continue
		}
		if undeliverable(s, edge.AggregateKey, d.Target.ID) {
			return false, "dependency-dead:" + edge.NoticeID
		}
		return false, ""
	}
	return true, ""
}

// confirmed reports whether a delivered receipt covers the edge for this
// target. Receipts committed for other targets never satisfy the edge.
func confirmed(s model.Snapshot, edge model.DependencyEdge, targetID string) bool {
	for _, r := range s.Receipts {
		if r.State == model.DeliveryDelivered && r.AggregateKey == edge.AggregateKey && r.TargetID == targetID && r.AggregateVersion >= edge.Version {
			return true
		}
	}
	return false
}

// undeliverable reports whether the newest send delivery of the prerequisite
// aggregate to this target exhausted its retries.
func undeliverable(s model.Snapshot, key, targetID string) bool {
	var latest model.Delivery
	found := false
	for _, d := range s.Deliveries {
		if d.AggregateKey != key || d.Target.ID != targetID || d.Supersedes != "" {
			continue
		}
		if !found || d.AggregateVersion > latest.AggregateVersion {
			latest, found = d, true
		}
	}
	return found && latest.State == model.DeliveryDead
}

// Reevaluate applies dependency verdicts to every delivery still waiting on a
// prerequisite or queued but not yet sent: satisfied prerequisites release a
// waiting delivery back to queued, while retracted or undeliverable
// prerequisites block it for good. Blocked and queued deliveries keep their
// original WaitsFor causality so restarts resume the same wait.
func Reevaluate(s *model.Snapshot, now time.Time) []Transition {
	ids := make([]string, 0, len(s.Deliveries))
	for id := range s.Deliveries {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	var out []Transition
	for _, id := range ids {
		d := s.Deliveries[id]
		if len(d.WaitsFor) == 0 || (d.State != model.DeliveryWaiting && d.State != model.DeliveryQueued) {
			continue
		}
		satisfied, cause := Evaluate(*s, d)
		switch {
		case cause != "":
			from := d.State
			d.State = model.DeliveryBlocked
			d.BlockedCause = cause
			d.LeaseToken = ""
			d.LeaseUntil = time.Time{}
			d.UpdatedAt = now
			s.Deliveries[id] = d
			out = append(out, Transition{DeliveryID: id, From: from, To: model.DeliveryBlocked, Cause: cause})
		case satisfied && d.State == model.DeliveryWaiting:
			d.State = model.DeliveryQueued
			d.UpdatedAt = now
			s.Deliveries[id] = d
			out = append(out, Transition{DeliveryID: id, From: model.DeliveryWaiting, To: model.DeliveryQueued})
		}
	}
	return out
}
